package service

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/caiflower/common-tools/pkg/basic"
	"github.com/caiflower/dagflow/internal/converter"
	"github.com/caiflower/dagflow/internal/dao/model"
	taskxModel "github.com/caiflower/dagflow/taskx/dao/model"
	"github.com/caiflower/dagflow/taskx/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type countingTaskQuery struct {
	getTasksCalls atomic.Int32
	enterCh       chan struct{}
	releaseCh     chan struct{}
	details       []types.TaskDetail
	err           error
}

func (c *countingTaskQuery) GetTasks(_ context.Context, _ []string) ([]types.TaskDetail, error) {
	c.getTasksCalls.Add(1)
	if c.enterCh != nil {
		select {
		case c.enterCh <- struct{}{}:
		default:
		}
	}
	if c.releaseCh != nil {
		<-c.releaseCh
	}
	if c.err != nil {
		return nil, c.err
	}
	return c.details, nil
}

func (c *countingTaskQuery) GetTaskSummaries(_ context.Context, _ []string) ([]taskxModel.Task, error) {
	return nil, c.err
}

func TestSingleFlight_CoalescesConcurrentCalls(t *testing.T) {
	var sf singleFlight[int]
	var calls atomic.Int32
	entered := make(chan struct{}, 1)
	release := make(chan struct{})

	const n = 8
	var wg sync.WaitGroup
	results := make([]int, n)
	errs := make([]error, n)

	// Start leader first and wait until it is inside fn, then launch waiters deterministically.
	wg.Add(1)
	go func() {
		defer wg.Done()
		results[0], errs[0] = sf.Do(context.Background(), "hot-key", func(_ context.Context) (int, error) {
			calls.Add(1)
			entered <- struct{}{}
			<-release
			return 42, nil
		})
	}()
	<-entered

	for i := 1; i < n; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			results[idx], errs[idx] = sf.Do(context.Background(), "hot-key", func(_ context.Context) (int, error) {
				calls.Add(1)
				return 99, nil
			})
		}(i)
	}

	// Give waiters a brief moment to attach to the in-flight call, then release.
	time.Sleep(10 * time.Millisecond)
	close(release)
	wg.Wait()

	assert.Equal(t, int32(1), calls.Load())
	for i := 0; i < n; i++ {
		assert.NoError(t, errs[i])
		assert.Equal(t, 42, results[i])
	}
}

func TestSingleFlight_CallerCancelDoesNotAbortPeers(t *testing.T) {
	var sf singleFlight[string]
	entered := make(chan struct{}, 1)
	release := make(chan struct{})

	leaderCtx, cancelLeader := context.WithCancel(context.Background())
	waiterCtx, cancelWaiter := context.WithCancel(context.Background())

	leaderDone := make(chan error, 1)
	go func() {
		_, err := sf.Do(leaderCtx, "shared-key", func(loadCtx context.Context) (string, error) {
			entered <- struct{}{}
			<-release
			// Shared loadCtx must remain alive even after leaderCtx was canceled.
			if err := loadCtx.Err(); err != nil {
				return "", err
			}
			return "ok", nil
		})
		leaderDone <- err
	}()
	<-entered

	healthyVal := make(chan string, 1)
	healthyErr := make(chan error, 1)
	go func() {
		v, err := sf.Do(context.Background(), "shared-key", func(_ context.Context) (string, error) {
			return "unexpected", nil
		})
		healthyVal <- v
		healthyErr <- err
	}()

	waiterErr := make(chan error, 1)
	go func() {
		_, err := sf.Do(waiterCtx, "shared-key", func(_ context.Context) (string, error) {
			return "unexpected", nil
		})
		waiterErr <- err
	}()

	time.Sleep(10 * time.Millisecond)
	cancelLeader()
	cancelWaiter()

	assert.ErrorIs(t, <-leaderDone, context.Canceled)
	assert.ErrorIs(t, <-waiterErr, context.Canceled)

	close(release)
	assert.NoError(t, <-healthyErr)
	assert.Equal(t, "ok", <-healthyVal)
}

func TestSingleFlight_PanicConvertedToError(t *testing.T) {
	var sf singleFlight[*Execution]
	val, err := sf.Do(context.Background(), "panic-key", func(_ context.Context) (*Execution, error) {
		panic("boom")
	})
	assert.Nil(t, val)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "singleflight panic: boom")
}

func TestExecutionService_GetStatus_UsesCachesAndSingleFlight(t *testing.T) {
	ResetExecutionCaches()
	defer ResetExecutionCaches()

	now := time.Now()
	defaultExecCache.setRecord(&model.ExecutionRecord{
		ID:        "exec_cached_1",
		FlowID:    "flow_cached_1",
		FlowName:  "Cached Flow",
		TaskID:    "task_cached_1",
		CreatedAt: now,
	})
	defaultExecCache.setFlowTopo("flow_cached_1", []converter.FlowNode{
		{ID: "start", Name: "Start", Type: "start"},
		{ID: "n1", Name: "Step1", Type: "task", Protocol: "local"},
		{ID: "end", Name: "End", Type: "end"},
	}, nil)

	q := &countingTaskQuery{
		enterCh:   make(chan struct{}, 1),
		releaseCh: make(chan struct{}),
		details: []types.TaskDetail{
			{
				Task: taskxModel.Task{
					ID:          "task_cached_1",
					State:       string(types.TaskSucceeded),
					LastRunTime: basic.NewFromTime(now.Add(time.Second)),
				},
				Subtasks: []taskxModel.Subtask{
					{TaskName: "n1", State: string(types.TaskSucceeded)},
				},
			},
		},
	}

	svc := &ExecutionService{TaskQuery: q}

	const callers = 6
	var wg sync.WaitGroup
	errs := make([]error, callers)
	states := make([]string, callers)

	wg.Add(1)
	go func() {
		defer wg.Done()
		exec, err := svc.GetStatus(context.Background(), "exec_cached_1")
		errs[0] = err
		if exec != nil {
			states[0] = exec.State
			exec.Nodes[0].State = "mutated"
		}
	}()
	<-q.enterCh

	for i := 1; i < callers; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			exec, err := svc.GetStatus(context.Background(), "exec_cached_1")
			errs[idx] = err
			if exec != nil {
				states[idx] = exec.State
				exec.Nodes[0].State = "mutated"
			}
		}(i)
	}
	time.Sleep(10 * time.Millisecond)
	close(q.releaseCh)
	wg.Wait()

	for i := 0; i < callers; i++ {
		assert.NoError(t, errs[i])
		assert.Equal(t, "succeeded", states[i])
	}
	assert.Equal(t, int32(1), q.getTasksCalls.Load())

	// Subsequent call hits terminal cache with zero TaskQuery calls and intact node states.
	exec, err := svc.GetStatus(context.Background(), "exec_cached_1")
	require.NoError(t, err)
	assert.Equal(t, "succeeded", exec.Nodes[0].State)
	assert.Equal(t, int32(1), q.getTasksCalls.Load())
}

func TestExecutionService_GetStatus_FailedNotCachedAndErrorsPropagate(t *testing.T) {
	ResetExecutionCaches()
	defer ResetExecutionCaches()

	now := time.Now()
	defaultExecCache.setRecord(&model.ExecutionRecord{
		ID: "exec_fail_1", FlowID: "flow_f1", FlowName: "F1", TaskID: "task_fail_1", CreatedAt: now,
	})
	defaultExecCache.setFlowTopo("flow_f1", []converter.FlowNode{
		{ID: "n1", Name: "Step1", Type: "task", Protocol: "local"},
	}, nil)

	// 1. Failed executions must not be cached because Retry can reset them.
	q := &countingTaskQuery{
		details: []types.TaskDetail{{
			Task:     taskxModel.Task{ID: "task_fail_1", State: string(types.TaskFailed)},
			Subtasks: []taskxModel.Subtask{{TaskName: "n1", State: string(types.TaskFailed)}},
		}},
	}
	svc := &ExecutionService{TaskQuery: q}

	exec, err := svc.GetStatus(context.Background(), "exec_fail_1")
	require.NoError(t, err)
	assert.Equal(t, "failed", exec.State)
	_, err = svc.GetStatus(context.Background(), "exec_fail_1")
	require.NoError(t, err)
	assert.Equal(t, int32(2), q.getTasksCalls.Load())

	// 2. Storage errors from TaskQuery must return error instead of faking "archived" or caching.
	q.err = errors.New("subtask storage unavailable")
	exec, err = svc.GetStatus(context.Background(), "exec_fail_1")
	assert.Nil(t, exec)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "failed to query task")
}

func TestInvalidateFlowTopoCache(t *testing.T) {
	ResetExecutionCaches()
	defer ResetExecutionCaches()

	defaultExecCache.setFlowTopo("flow_inv_1", []converter.FlowNode{{ID: "n1", Name: "N1"}}, nil)
	_, ok := defaultExecCache.getFlowTopo("flow_inv_1")
	assert.True(t, ok)

	InvalidateFlowTopoCache("flow_inv_1")
	_, ok = defaultExecCache.getFlowTopo("flow_inv_1")
	assert.False(t, ok)
}
