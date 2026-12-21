package metrics

import (
	"sync/atomic"
	"time"
)

// TaskConcurrencySnapshot represents a point-in-time task concurrency count for a (taskName, state) pair.
type TaskConcurrencySnapshot struct {
	TaskName string
	State    string // "running" | "pending_overdue" | "pending_scheduled"
	Count    float64
}

// WorkerSnapshot represents a point-in-time load and health snapshot for a remoteFunc worker node.
type WorkerSnapshot struct {
	NodeID             string
	Address            string
	Online             bool
	HeartbeatAgeSec    float64
	ActiveCount        float64
	MaxConcurrency     float64
	FuncActiveCounts   map[string]float64
	FuncMaxConcurrency map[string]float64
}

// MetricsRecorder defines the pluggable observability sink for DAGFlow.
// PrometheusRecorder is the primary implementation; future built-in (non-TSDB)
// recorders can implement this same interface without modifying engine call sites.
type MetricsRecorder interface {
	ObserveTaskQueue(taskName string, urgent bool, d time.Duration)
	ObserveTaskExec(taskName, state string, d time.Duration)
	IncTaskTotal(taskName, state string)
	ReplaceTaskConcurrency(snapshots []TaskConcurrencySnapshot)

	ObserveSubtaskQueue(taskName, subtaskName, protocol string, d time.Duration)
	ObserveSubtaskExec(taskName, subtaskName, protocol, execMode, state string, d time.Duration)
	AddSubtaskConcurrency(taskName, subtaskName, state string, delta float64)
	IncSubtaskBusyRequeue(taskName, subtaskName, funcName string)
	SetReceiverQueue(queue string, depth, capacity float64)

	ObserveRemoteFuncCall(nodeID, funcName, execMode, status string, d time.Duration)
	IncRemoteFuncFailover(funcName, outcome string)
	ReplaceWorkerSnapshots(snapshots []WorkerSnapshot)
}

type recorderHolder struct {
	r MetricsRecorder
}

var defaultRecorder atomic.Value

func init() {
	defaultRecorder.Store(recorderHolder{r: NoopRecorder{}})
}

// Default returns the active global MetricsRecorder (never nil).
func Default() MetricsRecorder {
	if v := defaultRecorder.Load(); v != nil {
		if h, ok := v.(recorderHolder); ok && h.r != nil {
			return h.r
		}
	}
	return NoopRecorder{}
}

// SetDefault replaces the active global MetricsRecorder.
func SetDefault(r MetricsRecorder) {
	if r == nil {
		r = NoopRecorder{}
	}
	defaultRecorder.Store(recorderHolder{r: r})
}

// NoopRecorder discards all metrics with zero overhead.
type NoopRecorder struct{}

func (NoopRecorder) ObserveTaskQueue(string, bool, time.Duration)                  {}
func (NoopRecorder) ObserveTaskExec(string, string, time.Duration)                 {}
func (NoopRecorder) IncTaskTotal(string, string)                                   {}
func (NoopRecorder) ReplaceTaskConcurrency([]TaskConcurrencySnapshot)              {}
func (NoopRecorder) ObserveSubtaskQueue(string, string, string, time.Duration)     {}
func (NoopRecorder) ObserveSubtaskExec(string, string, string, string, string, time.Duration) {
}
func (NoopRecorder) AddSubtaskConcurrency(string, string, string, float64)         {}
func (NoopRecorder) IncSubtaskBusyRequeue(string, string, string)                  {}
func (NoopRecorder) SetReceiverQueue(string, float64, float64)                     {}
func (NoopRecorder) ObserveRemoteFuncCall(string, string, string, string, time.Duration) {
}
func (NoopRecorder) IncRemoteFuncFailover(string, string)                          {}
func (NoopRecorder) ReplaceWorkerSnapshots([]WorkerSnapshot)                       {}

// MultiRecorder fans out metric writes to multiple recorders (e.g. Prometheus + future BuiltIn).
type MultiRecorder struct {
	recorders []MetricsRecorder
}

// NewMultiRecorder creates a fan-out recorder ignoring nil entries.
func NewMultiRecorder(recorders ...MetricsRecorder) *MultiRecorder {
	out := make([]MetricsRecorder, 0, len(recorders))
	for _, r := range recorders {
		if r != nil {
			out = append(out, r)
		}
	}
	return &MultiRecorder{recorders: out}
}

func (m *MultiRecorder) ObserveTaskQueue(taskName string, urgent bool, d time.Duration) {
	for _, r := range m.recorders {
		r.ObserveTaskQueue(taskName, urgent, d)
	}
}

func (m *MultiRecorder) ObserveTaskExec(taskName, state string, d time.Duration) {
	for _, r := range m.recorders {
		r.ObserveTaskExec(taskName, state, d)
	}
}

func (m *MultiRecorder) IncTaskTotal(taskName, state string) {
	for _, r := range m.recorders {
		r.IncTaskTotal(taskName, state)
	}
}

func (m *MultiRecorder) ReplaceTaskConcurrency(snapshots []TaskConcurrencySnapshot) {
	for _, r := range m.recorders {
		r.ReplaceTaskConcurrency(snapshots)
	}
}

func (m *MultiRecorder) ObserveSubtaskQueue(taskName, subtaskName, protocol string, d time.Duration) {
	for _, r := range m.recorders {
		r.ObserveSubtaskQueue(taskName, subtaskName, protocol, d)
	}
}

func (m *MultiRecorder) ObserveSubtaskExec(taskName, subtaskName, protocol, execMode, state string, d time.Duration) {
	for _, r := range m.recorders {
		r.ObserveSubtaskExec(taskName, subtaskName, protocol, execMode, state, d)
	}
}

func (m *MultiRecorder) AddSubtaskConcurrency(taskName, subtaskName, state string, delta float64) {
	for _, r := range m.recorders {
		r.AddSubtaskConcurrency(taskName, subtaskName, state, delta)
	}
}

func (m *MultiRecorder) IncSubtaskBusyRequeue(taskName, subtaskName, funcName string) {
	for _, r := range m.recorders {
		r.IncSubtaskBusyRequeue(taskName, subtaskName, funcName)
	}
}

func (m *MultiRecorder) SetReceiverQueue(queue string, depth, capacity float64) {
	for _, r := range m.recorders {
		r.SetReceiverQueue(queue, depth, capacity)
	}
}

func (m *MultiRecorder) ObserveRemoteFuncCall(nodeID, funcName, execMode, status string, d time.Duration) {
	for _, r := range m.recorders {
		r.ObserveRemoteFuncCall(nodeID, funcName, execMode, status, d)
	}
}

func (m *MultiRecorder) IncRemoteFuncFailover(funcName, outcome string) {
	for _, r := range m.recorders {
		r.IncRemoteFuncFailover(funcName, outcome)
	}
}

func (m *MultiRecorder) ReplaceWorkerSnapshots(snapshots []WorkerSnapshot) {
	for _, r := range m.recorders {
		r.ReplaceWorkerSnapshots(snapshots)
	}
}
