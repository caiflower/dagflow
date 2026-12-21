package metrics

import (
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestPrometheusRecorderRecordsAllDimensions verifies task, subtask, and worker metrics export cleanly.
func TestPrometheusRecorderRecordsAllDimensions(t *testing.T) {
	reg := prometheus.NewRegistry()
	rec := NewPrometheusRecorder(reg)

	rec.ObserveTaskQueue("video-pipeline", true, 250*time.Millisecond)
	rec.ObserveTaskExec("video-pipeline", "succeeded", 5*time.Second)
	rec.IncTaskTotal("video-pipeline", "succeeded")
	rec.ReplaceTaskConcurrency([]TaskConcurrencySnapshot{
		{TaskName: "video-pipeline", State: "running", Count: 3},
		{TaskName: "video-pipeline", State: "pending_overdue", Count: 2},
	})

	rec.ObserveSubtaskQueue("video-pipeline", "transcode", "remoteFunc", 100*time.Millisecond)
	rec.ObserveSubtaskExec("video-pipeline", "transcode", "remoteFunc", "async_wait", "succeeded", 4*time.Second)
	rec.AddSubtaskConcurrency("video-pipeline", "transcode", "running", 1)
	rec.IncSubtaskBusyRequeue("video-pipeline", "transcode", "gpu_transcode")
	rec.SetReceiverQueue("subtask", 5, 200)

	rec.ObserveRemoteFuncCall("node-1", "gpu_transcode", "async", "ok", 50*time.Millisecond)
	rec.IncRemoteFuncFailover("gpu_transcode", "busy_retry")
	rec.ReplaceWorkerSnapshots([]WorkerSnapshot{
		{
			NodeID:             "node-1",
			Address:            "127.0.0.1:50052",
			Online:             true,
			HeartbeatAgeSec:    2,
			ActiveCount:        4,
			MaxConcurrency:     8,
			FuncActiveCounts:   map[string]float64{"gpu_transcode": 4},
			FuncMaxConcurrency: map[string]float64{"gpu_transcode": 8},
		},
	})

	families, err := reg.Gather()
	require.NoError(t, err)

	names := make(map[string]bool, len(families))
	for _, f := range families {
		names[f.GetName()] = true
	}

	expected := []string{
		"dagflow_task_queue_duration_seconds",
		"dagflow_task_exec_duration_seconds",
		"dagflow_task_total",
		"dagflow_task_concurrency",
		"dagflow_subtask_queue_duration_seconds",
		"dagflow_subtask_exec_duration_seconds",
		"dagflow_subtask_concurrency",
		"dagflow_subtask_busy_requeue_total",
		"dagflow_receiver_queue_depth",
		"dagflow_receiver_queue_capacity",
		"dagflow_worker_online",
		"dagflow_worker_heartbeat_age_seconds",
		"dagflow_worker_concurrency_active",
		"dagflow_worker_concurrency_max",
		"dagflow_worker_func_concurrency_active",
		"dagflow_worker_func_concurrency_max",
		"dagflow_remote_func_call_duration_seconds",
		"dagflow_remote_func_failover_total",
	}
	for _, name := range expected {
		assert.True(t, names[name], "expected metric %s to be gathered", name)
	}
}
