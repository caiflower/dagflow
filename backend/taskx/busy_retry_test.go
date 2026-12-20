package taskx

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/caiflower/dagflow/taskx/executor"
	"github.com/caiflower/dagflow/taskx/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestErrWorkerBusyPreservesRetryAndBacksOff verifies ErrWorkerBusy requeues without consuming retry budget even when retry=0.
func TestErrWorkerBusyPreservesRetryAndBacksOff(t *testing.T) {
	ClearAllProviders()
	tc := setupCancelTestCluster(t)
	d := tc.dispatchers[0]

	origBase, origMax := busyBackoffBase, busyBackoffMax
	busyBackoffBase = 50 * time.Millisecond
	busyBackoffMax = 150 * time.Millisecond
	defer func() {
		busyBackoffBase = origBase
		busyBackoffMax = origMax
	}()

	var attempts atomic.Int32
	stepExec := executor.NewLocalExecutor(func(ctx context.Context, _ map[string]any) (map[string]any, error) {
		n := attempts.Add(1)
		if n <= 3 {
			return nil, fmt.Errorf("%w: saturated attempt %d", ErrWorkerBusy, n)
		}
		return map[string]any{"status": "done-after-busy"}, nil
	})

	taskName := "test_worker_busy_preserve_retry"
	task := NewTask(taskName).SetRequestID("req-busy-preserve").SetUrgent()
	// Retry is explicitly 0: normal errors would fail immediately, but ErrWorkerBusy must not burn retry budget.
	s1 := NewSubtask("step1", stepExec).SetRetry(0).SetTimeout(10 * time.Second).SetInput(map[string]any{"k": "v"})
	require.NoError(t, task.AddSubtask(s1))
	_, err := task.Compile()
	require.NoError(t, err)
	registerTaskProviders(task)

	require.NoError(t, d.SubmitTask(context.Background(), task))

	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		dbTask, err := d.TaskDao.GetByID(context.Background(), task.GetID())
		if err == nil && dbTask != nil && isFinished(dbTask.State) {
			assert.Equal(t, string(types.TaskSucceeded), dbTask.State)
			assert.Equal(t, int32(4), attempts.Load())
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("task %s did not succeed after worker busy backoff (attempts=%d)", task.GetID(), attempts.Load())
}

// TestErrWorkerBusyRespectsSubtaskTimeout verifies a permanently busy worker fails the subtask once Timeout elapses.
func TestErrWorkerBusyRespectsSubtaskTimeout(t *testing.T) {
	ClearAllProviders()
	tc := setupCancelTestCluster(t)
	d := tc.dispatchers[0]

	origBase, origMax := busyBackoffBase, busyBackoffMax
	busyBackoffBase = 50 * time.Millisecond
	busyBackoffMax = 100 * time.Millisecond
	defer func() {
		busyBackoffBase = origBase
		busyBackoffMax = origMax
	}()

	stepExec := executor.NewLocalExecutor(func(ctx context.Context, _ map[string]any) (map[string]any, error) {
		return nil, fmt.Errorf("%w: always saturated", ErrWorkerBusy)
	})

	taskName := "test_worker_busy_timeout"
	task := NewTask(taskName).SetRequestID("req-busy-timeout").SetUrgent()
	s1 := NewSubtask("step1", stepExec).SetRetry(0).SetTimeout(1 * time.Second).SetInput(map[string]any{"k": "v"})
	require.NoError(t, task.AddSubtask(s1))
	_, err := task.Compile()
	require.NoError(t, err)
	registerTaskProviders(task)

	require.NoError(t, d.SubmitTask(context.Background(), task))

	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		dbTask, err := d.TaskDao.GetByID(context.Background(), task.GetID())
		if err == nil && dbTask != nil && isFinished(dbTask.State) {
			assert.Equal(t, string(types.TaskFailed), dbTask.State)
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("task %s did not fail after busy timeout", task.GetID())
}
