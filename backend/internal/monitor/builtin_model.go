package monitor

import (
	"context"
	"encoding/json"
	"fmt"
	"math"

	"github.com/caiflower/dagflow/pkg/dbutil"
	"github.com/uptrace/bun"
	"github.com/uptrace/bun/dialect"
)

var (
	builtinQueueBounds = []float64{0.01, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 15, 30, 60, 180, 600}
	builtinExecBounds  = []float64{0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 15, 30, 60, 180, 600, 1800, 3600}
)

// MonitorTaskBucket stores 1-minute aggregated task metrics per node and task name.
type MonitorTaskBucket struct {
	bun.BaseModel       `bun:"table:monitor_task_bucket"`
	BucketTs            int64   `bun:"bucket_ts,pk,notnull" json:"bucketTs"`
	InstanceID          string  `bun:"instance_id,pk,notnull,type:varchar(64)" json:"instanceId"`
	TaskName            string  `bun:"task_name,pk,notnull,type:varchar(128)" json:"taskName"`
	SucceededCount      int64   `bun:"succeeded_count,notnull" json:"succeededCount"`
	FailedCount         int64   `bun:"failed_count,notnull" json:"failedCount"`
	CancelledCount      int64   `bun:"cancelled_count,notnull" json:"cancelledCount"`
	RunningMax          float64 `bun:"running_max,notnull" json:"runningMax"`
	PendingOverdueMax   float64 `bun:"pending_overdue_max,notnull" json:"pendingOverdueMax"`
	PendingScheduledMax float64 `bun:"pending_scheduled_max,notnull" json:"pendingScheduledMax"`
	QueueBuckets        string  `bun:"queue_buckets,type:text" json:"queueBuckets"`
	ExecBuckets         string  `bun:"exec_buckets,type:text" json:"execBuckets"`
}

// MonitorSubtaskBucket stores 1-minute aggregated subtask metrics per node, task, subtask, and protocol.
type MonitorSubtaskBucket struct {
	bun.BaseModel    `bun:"table:monitor_subtask_bucket"`
	BucketTs         int64   `bun:"bucket_ts,pk,notnull" json:"bucketTs"`
	InstanceID       string  `bun:"instance_id,pk,notnull,type:varchar(64)" json:"instanceId"`
	TaskName         string  `bun:"task_name,pk,notnull,type:varchar(128)" json:"taskName"`
	SubtaskName      string  `bun:"subtask_name,pk,notnull,type:varchar(128)" json:"subtaskName"`
	Protocol         string  `bun:"protocol,pk,notnull,type:varchar(32)" json:"protocol"`
	RunningMax       float64 `bun:"running_max,notnull" json:"runningMax"`
	WaitingMax       float64 `bun:"waiting_max,notnull" json:"waitingMax"`
	BusyRequeueCount int64   `bun:"busy_requeue_count,notnull" json:"busyRequeueCount"`
	ReceiverDepthMax float64 `bun:"receiver_depth_max,notnull" json:"receiverDepthMax"`
	QueueBuckets     string  `bun:"queue_buckets,type:text" json:"queueBuckets"`
	ExecBuckets      string  `bun:"exec_buckets,type:text" json:"execBuckets"`
}

// MonitorWorkerBucket stores 1-minute aggregated remoteFunc worker metrics per node and function.
type MonitorWorkerBucket struct {
	bun.BaseModel     `bun:"table:monitor_worker_bucket"`
	BucketTs          int64   `bun:"bucket_ts,pk,notnull" json:"bucketTs"`
	InstanceID        string  `bun:"instance_id,pk,notnull,type:varchar(64)" json:"instanceId"`
	NodeID            string  `bun:"node_id,pk,notnull,type:varchar(128)" json:"nodeId"`
	FuncName          string  `bun:"func_name,pk,notnull,type:varchar(128)" json:"funcName"`
	CallOkCount       int64   `bun:"call_ok_count,notnull" json:"callOkCount"`
	CallBusyCount     int64   `bun:"call_busy_count,notnull" json:"callBusyCount"`
	CallErrorCount    int64   `bun:"call_error_count,notnull" json:"callErrorCount"`
	FailoverBusyRetry int64   `bun:"failover_busy_retry,notnull" json:"failoverBusyRetry"`
	FailoverOk        int64   `bun:"failover_ok,notnull" json:"failoverOk"`
	FailoverExhausted int64   `bun:"failover_exhausted,notnull" json:"failoverExhausted"`
	ActiveMax         float64 `bun:"active_max,notnull" json:"activeMax"`
	MaxConc           float64 `bun:"max_conc,notnull" json:"maxConc"`
	CallBuckets       string  `bun:"call_buckets,type:text" json:"callBuckets"`
}

const (
	DefaultMonitorTaskBucketTable    = "monitor_task_bucket"
	DefaultMonitorSubtaskBucketTable = "monitor_subtask_bucket"
	DefaultMonitorWorkerBucketTable  = "monitor_worker_bucket"
)

// BuiltinTableConfig configures the physical SQL table names for built-in monitor rollup tables.
type BuiltinTableConfig struct {
	TaskBucket    string
	SubtaskBucket string
	WorkerBucket  string
}

// Normalize populates empty table names with their defaults.
func (c BuiltinTableConfig) Normalize() BuiltinTableConfig {
	res := c
	if res.TaskBucket == "" {
		res.TaskBucket = DefaultMonitorTaskBucketTable
	}
	if res.SubtaskBucket == "" {
		res.SubtaskBucket = DefaultMonitorSubtaskBucketTable
	}
	if res.WorkerBucket == "" {
		res.WorkerBucket = DefaultMonitorWorkerBucketTable
	}
	return res
}

// EnsureBuiltinTables creates the 3 built-in monitor rollup tables and their secondary indexes if they do not exist.
func EnsureBuiltinTables(ctx context.Context, db *bun.DB, tableCfg ...BuiltinTableConfig) error {
	if db == nil {
		return nil
	}
	var cfg BuiltinTableConfig
	if len(tableCfg) > 0 {
		cfg = tableCfg[0]
	}
	cfg = cfg.Normalize()
	// MySQL index names are table-scoped; SQLite index names are schema-global.
	idxName := func(table, defaultTable, defaultIdx, sqliteSuffix string) string {
		if isMySQL(db) || table == defaultTable {
			return defaultIdx
		}
		return "idx_" + table + "_" + sqliteSuffix
	}
	specs := []struct {
		model   any
		table   string
		indexes []dbutil.IndexSpec
	}{
		{
			model: (*MonitorTaskBucket)(nil),
			table: cfg.TaskBucket,
			indexes: []dbutil.IndexSpec{
				{Name: idxName(cfg.TaskBucket, DefaultMonitorTaskBucketTable, "idx_mtb_task_ts", "task_ts"), Columns: []string{"task_name", "bucket_ts"}},
			},
		},
		{
			model: (*MonitorSubtaskBucket)(nil),
			table: cfg.SubtaskBucket,
			indexes: []dbutil.IndexSpec{
				{Name: idxName(cfg.SubtaskBucket, DefaultMonitorSubtaskBucketTable, "idx_msb_task_sub_ts", "task_sub_ts"), Columns: []string{"task_name", "subtask_name", "bucket_ts"}},
			},
		},
		{
			model: (*MonitorWorkerBucket)(nil),
			table: cfg.WorkerBucket,
			indexes: []dbutil.IndexSpec{
				{Name: idxName(cfg.WorkerBucket, DefaultMonitorWorkerBucketTable, "idx_mwb_func_ts", "func_ts"), Columns: []string{"func_name", "bucket_ts"}},
				{Name: idxName(cfg.WorkerBucket, DefaultMonitorWorkerBucketTable, "idx_mwb_node_ts", "node_ts"), Columns: []string{"node_id", "bucket_ts"}},
			},
		},
	}
	for _, s := range specs {
		if _, err := db.NewCreateTable().Model(s.model).ModelTableExpr(s.table).IfNotExists().Exec(ctx); err != nil {
			return fmt.Errorf("create builtin monitor table %s: %w", s.table, err)
		}
		if err := dbutil.EnsureIndexes(ctx, db, s.table, s.indexes); err != nil {
			return err
		}
	}
	return nil
}

func isMySQL(db *bun.DB) bool {
	return db != nil && db.Dialect().Name() == dialect.MySQL
}

// observeBucket increments the single matching bucket index (non-cumulative storage; len = len(bounds)+1).
func observeBucket(counts []int64, bounds []float64, val float64) {
	if val < 0 {
		val = 0
	}
	for i, b := range bounds {
		if val <= b {
			counts[i]++
			return
		}
	}
	counts[len(bounds)]++
}

func encodeBuckets(counts []int64) string {
	b, _ := json.Marshal(counts)
	return string(b)
}

func decodeBuckets(raw string, expectedLen int) []int64 {
	out := make([]int64, expectedLen)
	if raw == "" {
		return out
	}
	var parsed []int64
	if err := json.Unmarshal([]byte(raw), &parsed); err != nil {
		return out
	}
	copy(out, parsed)
	return out
}

func mergeBuckets(dst, src []int64) {
	n := len(dst)
	if len(src) < n {
		n = len(src)
	}
	for i := 0; i < n; i++ {
		dst[i] += src[i]
	}
}

// histogramQuantile computes linear-interpolated quantile q in [0, 1] from non-cumulative bucket counts.
func histogramQuantile(counts []int64, bounds []float64, q float64) float64 {
	if len(counts) != len(bounds)+1 {
		return 0
	}
	var total int64
	for _, c := range counts {
		total += c
	}
	if total <= 0 {
		return 0
	}
	if q <= 0 {
		return 0
	}
	if q > 1 {
		q = 1
	}

	rank := q * float64(total)
	var cum int64
	prevBound := 0.0
	for i, b := range bounds {
		prevCum := cum
		cum += counts[i]
		if float64(cum) >= rank {
			bucketCount := float64(counts[i])
			if bucketCount <= 0 {
				return b
			}
			fraction := (rank - float64(prevCum)) / bucketCount
			val := prevBound + (b-prevBound)*fraction
			if math.IsNaN(val) || math.IsInf(val, 0) {
				return b
			}
			return val
		}
		prevBound = b
	}
	return bounds[len(bounds)-1]
}
