package monitor

import "time"

// QueryParams holds validated, server-controlled query parameters for monitor APIs.
type QueryParams struct {
	From        time.Time
	To          time.Time
	Step        time.Duration
	FlowName    string
	SubtaskName string
	Protocol    string
	FuncName    string
	NodeID      string
}

// TimeSeriesPoint is a single (timestamp_ms, value) data point for ECharts rendering.
type TimeSeriesPoint struct {
	Ts    int64   `json:"ts"`
	Value float64 `json:"value"`
}

// TimeSeries represents a named metric series over time.
type TimeSeries struct {
	Name   string            `json:"name"`
	Labels map[string]string `json:"labels,omitempty"`
	Points []TimeSeriesPoint `json:"points"`
}

// MonitorConfigResponse describes monitor backend capabilities and available filter options.
type MonitorConfigResponse struct {
	Enabled    bool     `json:"enabled"`
	Provider   string   `json:"provider"`
	Configured bool     `json:"configured"`
	Message    string   `json:"message,omitempty"`
	Flows      []string `json:"flows"`
	Funcs      []string `json:"funcs"`
	Nodes      []string `json:"nodes"`
}

// TaskSummary aggregates headline KPI metrics for the Task dimension.
type TaskSummary struct {
	ActiveConcurrency float64 `json:"activeConcurrency"`
	PendingOverdue    float64 `json:"pendingOverdue"`
	PendingScheduled  float64 `json:"pendingScheduled"`
	QueueP95Sec       float64 `json:"queueP95Sec"`
	ExecP95Sec        float64 `json:"execP95Sec"`
	TotalCompleted    float64 `json:"totalCompleted"`
	SuccessRate       float64 `json:"successRate"`
}

// TaskMetricsResponse is returned by GET /api/v1/monitor/tasks.
type TaskMetricsResponse struct {
	Configured    bool         `json:"configured"`
	Provider      string       `json:"provider"`
	Warning       string       `json:"warning,omitempty"`
	FromMs        int64        `json:"fromMs"`
	ToMs          int64        `json:"toMs"`
	Summary       TaskSummary  `json:"summary"`
	QueueDuration []TimeSeries `json:"queueDuration"`
	ExecDuration  []TimeSeries `json:"execDuration"`
	Concurrency   []TimeSeries `json:"concurrency"`
	Throughput    []TimeSeries `json:"throughput"`
}

// SubtaskSummary aggregates headline KPI metrics for the Subtask dimension.
type SubtaskSummary struct {
	RunningConcurrency float64 `json:"runningConcurrency"`
	WaitingConcurrency float64 `json:"waitingConcurrency"`
	QueueP95Sec        float64 `json:"queueP95Sec"`
	ExecP95Sec         float64 `json:"execP95Sec"`
	BusyRequeueRate    float64 `json:"busyRequeueRate"`
	ReceiverQueueDepth float64 `json:"receiverQueueDepth"`
}

// SubtaskRankItem summarizes latency and backpressure for a specific (task, subtask) pair.
type SubtaskRankItem struct {
	TaskName    string  `json:"taskName"`
	SubtaskName string  `json:"subtaskName"`
	QueueP95Sec float64 `json:"queueP95Sec"`
	ExecP95Sec  float64 `json:"execP95Sec"`
	BusyCount   float64 `json:"busyCount"`
}

// SubtaskMetricsResponse is returned by GET /api/v1/monitor/subtasks.
type SubtaskMetricsResponse struct {
	Configured    bool              `json:"configured"`
	Provider      string            `json:"provider"`
	Warning       string            `json:"warning,omitempty"`
	FromMs        int64             `json:"fromMs"`
	ToMs          int64             `json:"toMs"`
	Summary       SubtaskSummary    `json:"summary"`
	QueueDuration []TimeSeries      `json:"queueDuration"`
	ExecDuration  []TimeSeries      `json:"execDuration"`
	Concurrency   []TimeSeries      `json:"concurrency"`
	BusyRequeue   []TimeSeries      `json:"busyRequeue"`
	ReceiverQueue []TimeSeries      `json:"receiverQueue"`
	TopSubtasks   []SubtaskRankItem `json:"topSubtasks"`
}

// WorkerSummary aggregates headline KPI metrics for the RemoteFunc Worker dimension.
type WorkerSummary struct {
	TotalNodes    int     `json:"totalNodes"`
	OnlineNodes   int     `json:"onlineNodes"`
	OfflineNodes  int     `json:"offlineNodes"`
	TotalActive   int32   `json:"totalActive"`
	TotalMax      int32   `json:"totalMax"`
	SaturationPct float64 `json:"saturationPct"`
	CallP95Sec    float64 `json:"callP95Sec"`
	CallErrorRate float64 `json:"callErrorRate"`
}

// WorkerNodeStatus represents a live remoteFunc worker node from NodeRegistry.
type WorkerNodeStatus struct {
	NodeID             string           `json:"nodeId"`
	Address            string           `json:"address"`
	Status             string           `json:"status"`
	LastHeartbeat      int64            `json:"lastHeartbeat"`
	Functions          []string         `json:"functions"`
	ActiveCount        int32            `json:"activeCount"`
	MaxConcurrency     int32            `json:"maxConcurrency"`
	FuncActiveCounts   map[string]int32 `json:"funcActiveCounts,omitempty"`
	FuncMaxConcurrency map[string]int32 `json:"funcMaxConcurrency,omitempty"`
}

// WorkerMetricsResponse is returned by GET /api/v1/monitor/workers.
type WorkerMetricsResponse struct {
	Configured     bool               `json:"configured"`
	Provider       string             `json:"provider"`
	Warning        string             `json:"warning,omitempty"`
	FromMs         int64              `json:"fromMs"`
	ToMs           int64              `json:"toMs"`
	Summary        WorkerSummary      `json:"summary"`
	FuncSaturation []TimeSeries       `json:"funcSaturation"`
	CallDuration   []TimeSeries       `json:"callDuration"`
	CallRate       []TimeSeries       `json:"callRate"`
	FailoverRate   []TimeSeries       `json:"failoverRate"`
	Nodes          []WorkerNodeStatus `json:"nodes"`
}
