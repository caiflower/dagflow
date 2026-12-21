package metrics

import (
	"errors"
	"strconv"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

var (
	queueDurationBuckets = []float64{0.01, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 15, 30, 60, 180, 600}
	execDurationBuckets  = []float64{0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 15, 30, 60, 180, 600, 1800, 3600}
)

// PrometheusRecorder exports DAGFlow task, subtask, and remoteFunc worker metrics to Prometheus.
type PrometheusRecorder struct {
	taskQueueDuration *prometheus.HistogramVec
	taskExecDuration  *prometheus.HistogramVec
	taskTotal         *prometheus.CounterVec
	taskConcurrency   *prometheus.GaugeVec

	subtaskQueueDuration *prometheus.HistogramVec
	subtaskExecDuration  *prometheus.HistogramVec
	subtaskConcurrency   *prometheus.GaugeVec
	subtaskBusyRequeue   *prometheus.CounterVec
	receiverQueueDepth   *prometheus.GaugeVec
	receiverQueueCap     *prometheus.GaugeVec

	workerOnline          *prometheus.GaugeVec
	workerHeartbeatAge    *prometheus.GaugeVec
	workerConcActive      *prometheus.GaugeVec
	workerConcMax         *prometheus.GaugeVec
	workerFuncConcActive  *prometheus.GaugeVec
	workerFuncConcMax     *prometheus.GaugeVec
	remoteFuncCallDur     *prometheus.HistogramVec
	remoteFuncFailover    *prometheus.CounterVec

	snapshotMu sync.Mutex
}

// NewPrometheusRecorder registers all dagflow_* metrics on reg (defaults to prometheus.DefaultRegisterer).
func NewPrometheusRecorder(reg prometheus.Registerer) *PrometheusRecorder {
	if reg == nil {
		reg = prometheus.DefaultRegisterer
	}

	r := &PrometheusRecorder{
		taskQueueDuration: registerCollector(reg, prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "dagflow_task_queue_duration_seconds",
			Help:    "Task queue wait time from max(create_time, execute_time) to first running.",
			Buckets: queueDurationBuckets,
		}, []string{"task_name", "urgent"})),

		taskExecDuration: registerCollector(reg, prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "dagflow_task_exec_duration_seconds",
			Help:    "Task execution duration from first running to terminal state.",
			Buckets: execDurationBuckets,
		}, []string{"task_name", "state"})),

		taskTotal: registerCollector(reg, prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "dagflow_task_total",
			Help: "Total number of tasks reaching a terminal state.",
		}, []string{"task_name", "state"})),

		taskConcurrency: registerCollector(reg, prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "dagflow_task_concurrency",
			Help: "Current number of active/queued tasks by state.",
		}, []string{"task_name", "state"})),

		subtaskQueueDuration: registerCollector(reg, prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "dagflow_subtask_queue_duration_seconds",
			Help:    "Subtask queue wait time from ready_time to execution start.",
			Buckets: queueDurationBuckets,
		}, []string{"task_name", "subtask_name", "protocol"})),

		subtaskExecDuration: registerCollector(reg, prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "dagflow_subtask_exec_duration_seconds",
			Help:    "Subtask execution duration by protocol and execution mode.",
			Buckets: execDurationBuckets,
		}, []string{"task_name", "subtask_name", "protocol", "exec_mode", "state"})),

		subtaskConcurrency: registerCollector(reg, prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "dagflow_subtask_concurrency",
			Help: "Current in-flight subtasks by state (running or waiting).",
		}, []string{"task_name", "subtask_name", "state"})),

		subtaskBusyRequeue: registerCollector(reg, prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "dagflow_subtask_busy_requeue_total",
			Help: "Total number of subtasks requeued due to remoteFunc worker busy backpressure.",
		}, []string{"task_name", "subtask_name", "func_name"})),

		receiverQueueDepth: registerCollector(reg, prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "dagflow_receiver_queue_depth",
			Help: "Current depth of taskReceiver internal worker channels.",
		}, []string{"queue"})),

		receiverQueueCap: registerCollector(reg, prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "dagflow_receiver_queue_capacity",
			Help: "Configured capacity of taskReceiver internal worker channels.",
		}, []string{"queue"})),

		workerOnline: registerCollector(reg, prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "dagflow_worker_online",
			Help: "RemoteFunc worker online status (1=online, 0=offline).",
		}, []string{"node_id", "address"})),

		workerHeartbeatAge: registerCollector(reg, prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "dagflow_worker_heartbeat_age_seconds",
			Help: "Seconds elapsed since the remoteFunc worker's last heartbeat.",
		}, []string{"node_id", "address"})),

		workerConcActive: registerCollector(reg, prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "dagflow_worker_concurrency_active",
			Help: "Current active executions reported by remoteFunc worker node.",
		}, []string{"node_id"})),

		workerConcMax: registerCollector(reg, prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "dagflow_worker_concurrency_max",
			Help: "Configured max concurrency of remoteFunc worker node.",
		}, []string{"node_id"})),

		workerFuncConcActive: registerCollector(reg, prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "dagflow_worker_func_concurrency_active",
			Help: "Current active executions per remoteFunc worker and function.",
		}, []string{"node_id", "func_name"})),

		workerFuncConcMax: registerCollector(reg, prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "dagflow_worker_func_concurrency_max",
			Help: "Configured max concurrency per remoteFunc worker and function.",
		}, []string{"node_id", "func_name"})),

		remoteFuncCallDur: registerCollector(reg, prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "dagflow_remote_func_call_duration_seconds",
			Help:    "Duration of RPC calls from DAGFlow engine to remoteFunc workers.",
			Buckets: execDurationBuckets,
		}, []string{"node_id", "func_name", "exec_mode", "status"})),

		remoteFuncFailover: registerCollector(reg, prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "dagflow_remote_func_failover_total",
			Help: "Total number of remoteFunc P2C failover / busy / exhausted events.",
		}, []string{"func_name", "outcome"})),
	}

	return r
}

func registerCollector[T prometheus.Collector](reg prometheus.Registerer, c T) T {
	if err := reg.Register(c); err != nil {
		var are prometheus.AlreadyRegisteredError
		if errors.As(err, &are) {
			if existing, ok := are.ExistingCollector.(T); ok {
				return existing
			}
		}
		panic(err)
	}
	return c
}

func clampDurationSec(d time.Duration) float64 {
	if d < 0 {
		return 0
	}
	return d.Seconds()
}

func (r *PrometheusRecorder) ObserveTaskQueue(taskName string, urgent bool, d time.Duration) {
	r.taskQueueDuration.WithLabelValues(taskName, strconv.FormatBool(urgent)).Observe(clampDurationSec(d))
}

func (r *PrometheusRecorder) ObserveTaskExec(taskName, state string, d time.Duration) {
	r.taskExecDuration.WithLabelValues(taskName, state).Observe(clampDurationSec(d))
}

func (r *PrometheusRecorder) IncTaskTotal(taskName, state string) {
	r.taskTotal.WithLabelValues(taskName, state).Inc()
}

func (r *PrometheusRecorder) ReplaceTaskConcurrency(snapshots []TaskConcurrencySnapshot) {
	r.snapshotMu.Lock()
	defer r.snapshotMu.Unlock()
	r.taskConcurrency.Reset()
	for _, s := range snapshots {
		r.taskConcurrency.WithLabelValues(s.TaskName, s.State).Set(s.Count)
	}
}

func (r *PrometheusRecorder) ObserveSubtaskQueue(taskName, subtaskName, protocol string, d time.Duration) {
	r.subtaskQueueDuration.WithLabelValues(taskName, subtaskName, protocol).Observe(clampDurationSec(d))
}

func (r *PrometheusRecorder) ObserveSubtaskExec(taskName, subtaskName, protocol, execMode, state string, d time.Duration) {
	r.subtaskExecDuration.WithLabelValues(taskName, subtaskName, protocol, execMode, state).Observe(clampDurationSec(d))
}

func (r *PrometheusRecorder) AddSubtaskConcurrency(taskName, subtaskName, state string, delta float64) {
	r.subtaskConcurrency.WithLabelValues(taskName, subtaskName, state).Add(delta)
}

func (r *PrometheusRecorder) IncSubtaskBusyRequeue(taskName, subtaskName, funcName string) {
	r.subtaskBusyRequeue.WithLabelValues(taskName, subtaskName, funcName).Inc()
}

func (r *PrometheusRecorder) SetReceiverQueue(queue string, depth, capacity float64) {
	r.receiverQueueDepth.WithLabelValues(queue).Set(depth)
	r.receiverQueueCap.WithLabelValues(queue).Set(capacity)
}

func (r *PrometheusRecorder) ObserveRemoteFuncCall(nodeID, funcName, execMode, status string, d time.Duration) {
	r.remoteFuncCallDur.WithLabelValues(nodeID, funcName, execMode, status).Observe(clampDurationSec(d))
}

func (r *PrometheusRecorder) IncRemoteFuncFailover(funcName, outcome string) {
	r.remoteFuncFailover.WithLabelValues(funcName, outcome).Inc()
}

func (r *PrometheusRecorder) ReplaceWorkerSnapshots(snapshots []WorkerSnapshot) {
	r.snapshotMu.Lock()
	defer r.snapshotMu.Unlock()
	r.workerOnline.Reset()
	r.workerHeartbeatAge.Reset()
	r.workerConcActive.Reset()
	r.workerConcMax.Reset()
	r.workerFuncConcActive.Reset()
	r.workerFuncConcMax.Reset()

	for _, w := range snapshots {
		onlineVal := 0.0
		if w.Online {
			onlineVal = 1.0
		}
		r.workerOnline.WithLabelValues(w.NodeID, w.Address).Set(onlineVal)
		r.workerHeartbeatAge.WithLabelValues(w.NodeID, w.Address).Set(w.HeartbeatAgeSec)
		r.workerConcActive.WithLabelValues(w.NodeID).Set(w.ActiveCount)
		r.workerConcMax.WithLabelValues(w.NodeID).Set(w.MaxConcurrency)

		seenFuncs := make(map[string]struct{}, len(w.FuncActiveCounts)+len(w.FuncMaxConcurrency))
		for fn := range w.FuncActiveCounts {
			seenFuncs[fn] = struct{}{}
		}
		for fn := range w.FuncMaxConcurrency {
			seenFuncs[fn] = struct{}{}
		}
		for fn := range seenFuncs {
			r.workerFuncConcActive.WithLabelValues(w.NodeID, fn).Set(w.FuncActiveCounts[fn])
			r.workerFuncConcMax.WithLabelValues(w.NodeID, fn).Set(w.FuncMaxConcurrency[fn])
		}
	}
}
