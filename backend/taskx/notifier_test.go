package taskx

import (
	"context"
	"fmt"
	"sort"
	"sync"
	"testing"
	"time"

	"github.com/caiflower/common-tools/pkg/basic"
	"github.com/caiflower/dagflow/taskx/dao/model"
	"github.com/caiflower/dagflow/taskx/proto"
	"github.com/caiflower/dagflow/taskx/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestOwnerNotifier_CoalesceAndDeduplicate verifies per-node batching and task ID deduplication.
func TestOwnerNotifier_CoalesceAndDeduplicate(t *testing.T) {
	var (
		mu       sync.Mutex
		received = make(map[string][]string)
		calls    int
		doneCh   = make(chan struct{}, 4)
	)

	n := newOwnerNotifier(func(_ context.Context, targetNode string, taskIDs []string) error {
		mu.Lock()
		calls++
		cp := append([]string(nil), taskIDs...)
		sort.Strings(cp)
		received[targetNode] = append(received[targetNode], cp...)
		mu.Unlock()
		doneCh <- struct{}{}
		return nil
	}, func() time.Duration { return time.Second }, 15*time.Millisecond)
	defer n.Stop()

	assert.True(t, n.Notify("node-a", "t1"))
	assert.True(t, n.Notify("node-a", "t1"))
	assert.True(t, n.Notify("node-a", "t2"))
	assert.True(t, n.Notify("node-b", "t3"))

	for i := 0; i < 2; i++ {
		select {
		case <-doneCh:
		case <-time.After(time.Second):
			t.Fatal("timed out waiting for coalesced notifications")
		}
	}

	mu.Lock()
	defer mu.Unlock()
	assert.Equal(t, 2, calls)
	assert.Equal(t, []string{"t1", "t2"}, received["node-a"])
	assert.Equal(t, []string{"t3"}, received["node-b"])
}

// TestOwnerNotifier_BatchThresholdImmediateFlush verifies immediate flush once a node reaches notifyMaxBatchSize.
func TestOwnerNotifier_BatchThresholdImmediateFlush(t *testing.T) {
	flushed := make(chan int, 2)
	n := newOwnerNotifier(func(_ context.Context, _ string, taskIDs []string) error {
		flushed <- len(taskIDs)
		return nil
	}, func() time.Duration { return time.Second }, 5*time.Second)
	defer n.Stop()

	start := time.Now()
	for i := 0; i < notifyMaxBatchSize; i++ {
		require.True(t, n.Notify("node-a", fmt.Sprintf("t-%d", i)))
	}

	select {
	case cnt := <-flushed:
		assert.Equal(t, notifyMaxBatchSize, cnt)
		assert.Less(t, time.Since(start), time.Second)
	case <-time.After(time.Second):
		t.Fatal("expected immediate flush when batch size threshold is reached")
	}
}

// TestOwnerNotifier_StopRejectsFurtherNotifications verifies Stop is idempotent and rejects new notifications.
func TestOwnerNotifier_StopRejectsFurtherNotifications(t *testing.T) {
	n := newOwnerNotifier(func(_ context.Context, _ string, _ []string) error {
		return nil
	}, nil, 10*time.Millisecond)
	n.Stop()
	n.Stop()
	assert.False(t, n.Notify("node-a", "t1"))
}

// TestProtoSubtaskBagRoundTrip verifies inline SubtaskPayload serialization preserves execution fields.
func TestProtoSubtaskBagRoundTrip(t *testing.T) {
	runAt := time.Now().Truncate(time.Second)
	orig := &SubtaskBag{
		subtask: &model.Subtask{
			ID:            "st-1",
			TaskID:        "t-1",
			TaskName:      "step-a",
			Input:         `{"k":"v"}`,
			Output:        `{"out":"ok"}`,
			Settings:      `{"protocol":"local"}`,
			State:         string(types.TaskRunning),
			Rollback:      string(types.RollbackPending),
			Worker:        "node-1",
			Retry:         3,
			RetryInterval: 5,
			Timeout:       30,
			LastRunTime:   basic.NewFromTime(runAt),
		},
		task: &model.Task{
			ID:        "t-1",
			TaskName:  "workflow-1",
			RequestID: "req-42",
			Urgent:    true,
		},
	}

	payload := subtaskBagToProto(orig)
	bags := protoToSubtaskBags([]*proto.SubtaskPayload{payload})
	require.Len(t, bags, 1)

	got := bags[0]
	assert.Equal(t, orig.subtask.ID, got.subtask.ID)
	assert.Equal(t, orig.subtask.TaskID, got.subtask.TaskID)
	assert.Equal(t, orig.subtask.TaskName, got.subtask.TaskName)
	assert.Equal(t, orig.subtask.Input, got.subtask.Input)
	assert.Equal(t, orig.subtask.Output, got.subtask.Output)
	assert.Equal(t, orig.subtask.Settings, got.subtask.Settings)
	assert.Equal(t, orig.subtask.State, got.subtask.State)
	assert.Equal(t, orig.subtask.Rollback, got.subtask.Rollback)
	assert.Equal(t, orig.subtask.Worker, got.subtask.Worker)
	assert.Equal(t, orig.subtask.Retry, got.subtask.Retry)
	assert.Equal(t, orig.subtask.RetryInterval, got.subtask.RetryInterval)
	assert.Equal(t, orig.subtask.Timeout, got.subtask.Timeout)
	assert.Equal(t, runAt.Unix(), got.subtask.LastRunTime.Time().Unix())
	assert.Equal(t, orig.task.TaskName, got.task.TaskName)
	assert.Equal(t, orig.task.RequestID, got.task.RequestID)
	assert.Equal(t, orig.task.Urgent, got.task.Urgent)
}

// TestDispatcher_ShouldIncludeRunningScan verifies cold/hot split scanning cadence, topology epoch triggers, and failure safety.
func TestDispatcher_ShouldIncludeRunningScan(t *testing.T) {
	d := &taskDispatcher{cfg: &Config{RunningScanInterval: 30 * time.Second}}
	t0 := time.Now()

	assert.True(t, d.shouldIncludeRunningScan(t0, 1), "first scan should include running tasks")
	// Without markRunningScanDone (e.g. DB query failed), running scan must still be retried.
	assert.True(t, d.shouldIncludeRunningScan(t0.Add(5*time.Second), 1), "failed scan must not advance lastRunningScanTime")

	d.markRunningScanDone(t0, 1)
	assert.False(t, d.shouldIncludeRunningScan(t0.Add(5*time.Second), 1), "within interval and same epoch should scan pending only")
	assert.True(t, d.shouldIncludeRunningScan(t0.Add(10*time.Second), 2), "bumped topology epoch should force running scan even if LocalShards changed was consumed")

	d.markRunningScanDone(t0.Add(10*time.Second), 2)
	assert.False(t, d.shouldIncludeRunningScan(t0.Add(20*time.Second), 2), "within interval after epoch scan")
	assert.True(t, d.shouldIncludeRunningScan(t0.Add(45*time.Second), 2), "after interval should include running again")
}

// TestDispatcher_ScheduleTaskAtDoesNotSuppressImmediateEnqueue verifies a future retry timer never blocks immediate wakeups.
func TestDispatcher_ScheduleTaskAtDoesNotSuppressImmediateEnqueue(t *testing.T) {
	d := &taskDispatcher{delayQueue: basic.NewDelayQueue()}

	// Schedule a long future retry (60s).
	d.scheduleTaskAt("task-parallel", time.Now().Add(60*time.Second))

	// A sibling subtask finishes and triggers immediate wakeup; it must not be suppressed.
	d.enqueueTaskIDs([]string{"task-parallel"})

	stopCh := make(chan struct{})
	defer close(stopCh)
	gotCh := make(chan []string, 1)
	go func() {
		if item := d.delayQueue.TakeWithStop(stopCh); item != nil {
			gotCh <- item.([]string)
		}
	}()

	select {
	case ids := <-gotCh:
		assert.Equal(t, []string{"task-parallel"}, ids)
	case <-time.After(500 * time.Millisecond):
		t.Fatal("immediate enqueue was suppressed by future retry schedule")
	}
}

// TestDispatcher_ComputeInputDoesNotMutateCacheBeforePersist verifies computeInput leaves cached Input untouched until persistence succeeds.
func TestDispatcher_ComputeInputDoesNotMutateCacheBeforePersist(t *testing.T) {
	d := &taskDispatcher{}
	task := NewTask("wf")
	pred := NewSubtask("pred", nil)
	pred.subtask.State = string(types.TaskSucceeded)
	pred.subtask.Output = `{"output":"hello"}`
	succ := NewSubtask("succ", nil)
	succ.subtask.Input = "orig"
	require.NoError(t, task.AddSubtask(pred))
	require.NoError(t, task.AddSubtask(succ))
	require.NoError(t, task.AddDataEdge(pred, succ))

	pending := make(map[string]string)
	d.computeInput(task, []*model.Subtask{succ.getModel()}, pending)

	assert.Equal(t, "hello", pending[succ.GetID()])
	assert.Equal(t, "orig", succ.subtask.Input, "cached subtask input must not mutate before persistence")

	// refreshSubtaskStates should sync Input from DB.
	d.refreshSubtaskStates(task, []model.Subtask{{ID: succ.GetID(), Input: "persisted", State: string(types.TaskPending)}})
	assert.Equal(t, "persisted", succ.subtask.Input)
}

// TestOwnerNotifier_SlowNodeDoesNotBlockHealthyNode verifies per-node isolation eliminates head-of-line blocking.
func TestOwnerNotifier_SlowNodeDoesNotBlockHealthyNode(t *testing.T) {
	healthyDone := make(chan []string, 1)
	unblockSlow := make(chan struct{})
	defer close(unblockSlow)

	n := newOwnerNotifier(func(ctx context.Context, targetNode string, taskIDs []string) error {
		if targetNode == "slow-node" {
			select {
			case <-unblockSlow:
			case <-ctx.Done():
			}
			return ctx.Err()
		}
		healthyDone <- taskIDs
		return nil
	}, func() time.Duration { return 2 * time.Second }, 5*time.Millisecond)
	n.drainWindow = 50 * time.Millisecond
	defer n.Stop()

	require.True(t, n.Notify("slow-node", "t-slow"))
	require.True(t, n.Notify("healthy-node", "t-fast"))

	select {
	case ids := <-healthyDone:
		assert.Equal(t, []string{"t-fast"}, ids)
	case <-time.After(300 * time.Millisecond):
		t.Fatal("healthy node notification was blocked by slow node")
	}
}

// TestOwnerNotifier_StopFlushesPendingAndCancelsStalled verifies Stop drains buffered items and cancels stalled RPCs promptly.
func TestOwnerNotifier_StopFlushesPendingAndCancelsStalled(t *testing.T) {
	flushed := make(chan []string, 1)
	n := newOwnerNotifier(func(ctx context.Context, targetNode string, taskIDs []string) error {
		if targetNode == "stalled" {
			<-ctx.Done()
			return ctx.Err()
		}
		flushed <- taskIDs
		return nil
	}, func() time.Duration { return 5 * time.Second }, 5*time.Second)
	n.drainWindow = 80 * time.Millisecond

	require.True(t, n.Notify("fast", "t-last"))
	require.True(t, n.Notify("stalled", "t-stuck"))

	start := time.Now()
	n.Stop()
	elapsed := time.Since(start)

	assert.Less(t, elapsed, time.Second, "Stop should cancel stalled RPC after drain window")
	select {
	case ids := <-flushed:
		assert.Equal(t, []string{"t-last"}, ids)
	default:
		t.Fatal("expected buffered notification to flush during Stop")
	}
}

// TestDispatcher_CanExecuteSubtaskReturnsNextRetryAt verifies exact retry wakeup timestamp computation.
func TestDispatcher_CanExecuteSubtaskReturnsNextRetryAt(t *testing.T) {
	d := &taskDispatcher{}
	now := time.Now()

	waiting := &Subtask{
		subtask: model.Subtask{
			State:         string(types.TaskPending),
			RetryInterval: 10,
			LastRunTime:   basic.NewFromTime(now),
		},
	}
	canExec, retryAt := d.canExecuteSubtask(waiting, false)
	assert.False(t, canExec)
	assert.False(t, retryAt.IsZero())
	assert.WithinDuration(t, now.Add(10*time.Second), retryAt, time.Second)

	finished := &Subtask{
		subtask: model.Subtask{
			State:         string(types.TaskSucceeded),
			RetryInterval: 10,
			LastRunTime:   basic.NewFromTime(now),
		},
	}
	canExec, retryAt = d.canExecuteSubtask(finished, false)
	assert.False(t, canExec)
	assert.True(t, retryAt.IsZero())
}
