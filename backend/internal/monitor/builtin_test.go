package monitor

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	dbv1 "github.com/caiflower/common-tools/db/v1"
	"github.com/caiflower/dagflow/internal/config"
	"github.com/caiflower/dagflow/pkg/metrics"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func newTestSQLiteDB(t *testing.T) *dbv1.Client {
	t.Helper()
	client, err := dbv1.NewDBClient(dbv1.Config{
		Dialect: "sqlite",
		Url:     filepath.Join(t.TempDir(), "monitor_test.db"),
	})
	require.NoError(t, err)
	t.Cleanup(func() { client.Close() })
	require.NoError(t, EnsureBuiltinTables(context.Background(), client.GetDB()))
	return client
}

// TestBuiltInRecorderAndQueryProviderEndToEnd verifies recording, idempotent flushing, multi-node aggregation, and quantile calculation.
func TestBuiltInRecorderAndQueryProviderEndToEnd(t *testing.T) {
	ctx := context.Background()
	client := newTestSQLiteDB(t)
	db := client.GetDB()

	fixedNow := time.Unix((time.Now().Unix()/60)*60+10, 0)

	recA := NewBuiltInRecorder(db, "engine-a", time.Minute, 7)
	recA.nowFunc = func() time.Time { return fixedNow }
	recB := NewBuiltInRecorder(db, "engine-b", time.Minute, 7)
	recB.nowFunc = func() time.Time { return fixedNow }

	// Record task metrics on both instances.
	recA.ObserveTaskQueue("video-flow", false, 200*time.Millisecond)
	recA.ObserveTaskExec("video-flow", "succeeded", 2*time.Second)
	recA.IncTaskTotal("video-flow", "succeeded")
	recA.ReplaceTaskConcurrency([]metrics.TaskConcurrencySnapshot{
		{TaskName: "video-flow", State: "running", Count: 4},
		{TaskName: "video-flow", State: "pending_overdue", Count: 3},
	})

	recB.ObserveTaskQueue("video-flow", true, 800*time.Millisecond)
	recB.ObserveTaskExec("video-flow", "failed", 8*time.Second)
	recB.IncTaskTotal("video-flow", "failed")
	recB.ReplaceTaskConcurrency([]metrics.TaskConcurrencySnapshot{
		{TaskName: "video-flow", State: "running", Count: 2},
	})

	// Record subtask metrics.
	recA.ObserveSubtaskQueue("video-flow", "transcode", "remoteFunc", 150*time.Millisecond)
	recA.ObserveSubtaskExec("video-flow", "transcode", "remoteFunc", "async_wait", "succeeded", 3*time.Second)
	recA.AddSubtaskConcurrency("video-flow", "transcode", "running", 3)
	recA.AddSubtaskConcurrency("video-flow", "transcode", "waiting", 5)
	recA.IncSubtaskBusyRequeue("video-flow", "transcode", "gpu_transcode")
	recA.SetReceiverQueue("subtask", 12, 200)

	// Record remoteFunc worker metrics.
	recA.ObserveRemoteFuncCall("worker-1", "gpu_transcode", "async", "ok", 100*time.Millisecond)
	recA.ObserveRemoteFuncCall("worker-1", "gpu_transcode", "async", "error", 400*time.Millisecond)
	recA.IncRemoteFuncFailover("gpu_transcode", "busy_retry")
	recA.ReplaceWorkerSnapshots([]metrics.WorkerSnapshot{
		{
			NodeID:             "worker-1",
			Address:            "10.0.0.1:50052",
			Online:             true,
			ActiveCount:        6,
			MaxConcurrency:     8,
			FuncActiveCounts:   map[string]float64{"gpu_transcode": 6},
			FuncMaxConcurrency: map[string]float64{"gpu_transcode": 8},
		},
	})

	// Flush twice to verify idempotent upsert.
	require.NoError(t, recA.Flush(ctx))
	require.NoError(t, recA.Flush(ctx))
	require.NoError(t, recB.Flush(ctx))

	provider := NewQueryProvider(config.MonitorConfig{Provider: "builtin"}, db)
	assert.Equal(t, "builtin", provider.Name())
	assert.True(t, provider.Configured())

	params := QueryParams{
		From: fixedNow.Add(-5 * time.Minute),
		To:   fixedNow,
		Step: time.Minute,
	}

	taskRes, err := provider.QueryTasks(ctx, params)
	require.NoError(t, err)
	assert.True(t, taskRes.Configured)
	assert.InDelta(t, 6.0, taskRes.Summary.ActiveConcurrency, 0.001)
	assert.InDelta(t, 3.0, taskRes.Summary.PendingOverdue, 0.001)
	assert.InDelta(t, 2.0, taskRes.Summary.TotalCompleted, 0.001)
	assert.InDelta(t, 50.0, taskRes.Summary.SuccessRate, 0.001)
	assert.Greater(t, taskRes.Summary.QueueP95Sec, 0.0)
	assert.Greater(t, taskRes.Summary.ExecP95Sec, 0.0)

	subRes, err := provider.QuerySubtasks(ctx, params)
	require.NoError(t, err)
	assert.True(t, subRes.Configured)
	assert.InDelta(t, 3.0, subRes.Summary.RunningConcurrency, 0.001)
	assert.InDelta(t, 5.0, subRes.Summary.WaitingConcurrency, 0.001)
	assert.InDelta(t, 12.0, subRes.Summary.ReceiverQueueDepth, 0.001)
	require.Len(t, subRes.TopSubtasks, 1)
	assert.Equal(t, "transcode", subRes.TopSubtasks[0].SubtaskName)
	assert.InDelta(t, 1.0, subRes.TopSubtasks[0].BusyCount, 0.001)

	workerRes, err := provider.QueryWorkers(ctx, params)
	require.NoError(t, err)
	assert.True(t, workerRes.Configured)
	assert.Greater(t, workerRes.Summary.CallP95Sec, 0.0)
	assert.InDelta(t, 50.0, workerRes.Summary.CallErrorRate, 0.001)
	require.Len(t, workerRes.FuncSaturation, 1)
	assert.Equal(t, "gpu_transcode", workerRes.FuncSaturation[0].Name)
	assert.InDelta(t, 75.0, latestPointValue(workerRes.FuncSaturation[0].Points), 0.001)
}

// TestBuiltInMonitorCustomTablePrefix verifies rollup tables respect custom table names/prefixes.
func TestBuiltInMonitorCustomTablePrefix(t *testing.T) {
	client, err := dbv1.NewDBClient(dbv1.Config{
		Dialect: "sqlite",
		Url:     filepath.Join(t.TempDir(), "monitor_prefix_test.db"),
	})
	require.NoError(t, err)
	t.Cleanup(func() { client.Close() })

	db := client.GetDB()
	ctx := context.Background()

	customTables := BuiltinTableConfig{
		TaskBucket:    "pref_monitor_task_bucket",
		SubtaskBucket: "pref_monitor_subtask_bucket",
		WorkerBucket:  "pref_monitor_worker_bucket",
	}
	require.NoError(t, EnsureBuiltinTables(ctx, db, customTables))

	fixedNow := time.Date(2026, 12, 21, 14, 0, 0, 0, time.UTC)
	rec := NewBuiltInRecorderWithTables(db, "node-pref", time.Minute, 7, customTables)
	rec.nowFunc = func() time.Time { return fixedNow }
	rec.IncTaskTotal("flow_pref", "succeeded")
	rec.ReplaceTaskConcurrency([]metrics.TaskConcurrencySnapshot{
		{TaskName: "flow_pref", State: "running", Count: 2},
	})
	rec.AddSubtaskConcurrency("flow_pref", "step_a", "running", 1)
	rec.ObserveRemoteFuncCall("worker-1", "fn_a", "sync", "ok", 200*time.Millisecond)
	require.NoError(t, rec.Flush(ctx))

	provider := NewQueryProvider(config.MonitorConfig{Provider: "builtin"}, db, customTables)
	params := QueryParams{
		From: fixedNow.Add(-5 * time.Minute),
		To:   fixedNow,
		Step: time.Minute,
	}
	taskRes, err := provider.QueryTasks(ctx, params)
	require.NoError(t, err)
	assert.InDelta(t, 1.0, taskRes.Summary.TotalCompleted, 0.001)
	assert.InDelta(t, 2.0, taskRes.Summary.ActiveConcurrency, 0.001)

	subRes, err := provider.QuerySubtasks(ctx, params)
	require.NoError(t, err)
	assert.InDelta(t, 1.0, subRes.Summary.RunningConcurrency, 0.001)

	workerRes, err := provider.QueryWorkers(ctx, params)
	require.NoError(t, err)
	assert.Greater(t, workerRes.Summary.CallP95Sec, 0.0)

	// When the query window advances past the last active bucket, live concurrency gauges must decay to 0.
	idleParams := QueryParams{
		From: fixedNow.Add(-5 * time.Minute),
		To:   fixedNow.Add(3 * time.Minute),
		Step: time.Minute,
	}
	idleTaskRes, err := provider.QueryTasks(ctx, idleParams)
	require.NoError(t, err)
	assert.InDelta(t, 0.0, idleTaskRes.Summary.ActiveConcurrency, 0.001)
	assert.InDelta(t, 1.0, idleTaskRes.Summary.TotalCompleted, 0.001)

	idleSubRes, err := provider.QuerySubtasks(ctx, idleParams)
	require.NoError(t, err)
	assert.InDelta(t, 0.0, idleSubRes.Summary.RunningConcurrency, 0.001)
	assert.InDelta(t, 0.0, idleSubRes.Summary.WaitingConcurrency, 0.001)
	assert.InDelta(t, 0.0, idleSubRes.Summary.ReceiverQueueDepth, 0.001)
}
