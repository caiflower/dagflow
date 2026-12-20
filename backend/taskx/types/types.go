package types

import (
	"context"
	"time"

	"github.com/caiflower/dagflow/taskx/dao/model"
)

// PartitionTable identifies an additional MySQL table managed by daily RANGE COLUMNS partitioning.
type PartitionTable struct {
	TableName  string
	ColumnName string
}

// BackupConfig configures cold-data archiving and archive table partitioning.
type BackupConfig struct {
	Age                    time.Duration    // Archive threshold; defaults to 24h
	BatchSize              int              // Max tasks archived per batch; defaults to 100
	FinalStates            []string         // Terminal states eligible for archiving
	PartitionEnabled       bool             // Enable daily MySQL RANGE COLUMNS partitioning on archive tables
	PartitionRetentionDays int              // Drop archive partitions older than this many days (default 30; <=0 disables auto-drop)
	PartitionPreCreateDays int              // Number of future daily partitions to pre-create (default 7)
	ExtraPartitionTables   []PartitionTable // Additional tables (e.g. execution_record) sharing the same partition lifecycle
}

// BackupManager 冷数据备份接口，由 MySQL 和 Redis 分别实现
type BackupManager interface {
	BackupTasks(ctx context.Context, cfg BackupConfig) (int, error)
}

// TaskDetail holds a task along with its subtasks.
type TaskDetail struct {
	Task     model.Task
	Subtasks []model.Subtask
}

// TaskQueryService queries task details from primary storage with optional archive fallback.
// Result order is not guaranteed to match the input taskIDs order.
type TaskQueryService interface {
	// GetTasks returns task and subtask details without loading task edges.
	GetTasks(ctx context.Context, taskIDs []string) ([]TaskDetail, error)
	// GetTaskSummaries returns task-level records without loading subtasks.
	GetTaskSummaries(ctx context.Context, taskIDs []string) ([]model.Task, error)
}

type TaskState string

const (
	TaskPending   TaskState = "pending"
	TaskRunning   TaskState = "running"
	TaskWaiting   TaskState = "waiting"
	TaskSucceeded TaskState = "succeeded"
	TaskFailed    TaskState = "failed"
	TaskSkipped   TaskState = "skipped"
	TaskCancelled TaskState = "cancelled"
)

// IsTerminalState reports whether state is succeeded, failed, or cancelled.
func IsTerminalState(state string) bool {
	return state == string(TaskSucceeded) || state == string(TaskFailed) || state == string(TaskCancelled)
}

type TaskRollbackState string

const (
	RollbackPending   TaskRollbackState = "rollback_pending"
	RollingBack       TaskRollbackState = "rolling_back"
	RollbackSucceeded TaskRollbackState = "rollback_succeeded"
	RollbackFailed    TaskRollbackState = "rollback_failed"
	NoneRollback      TaskRollbackState = "none_rollback"
)

type TaskAffinityType string

const (
	AffinityRandom         TaskAffinityType = "random"
	AffinityForceSameNode  TaskAffinityType = "force_same_node"
	AffinityPreferSameNode TaskAffinityType = "prefer_same_node"
)

const (
	DefaultRetryCount    int8  = 3
	DefaultRetryInterval int32 = 0
)

const (
	TriggerModeAllPredecessor = "all_predecessor"
	TriggerModeAnyPredecessor = "any_predecessor"
)

const (
	EdgeTypeControl        = "control"
	EdgeTypeData           = "data"
	EdgeTypeControlAndData = "control+data"
)

const (
	RollbackStrategyAll    = "rollback_all"
	RollbackStrategyFailed = "rollback_failed"
	RollbackStrategyCustom = "rollback_custom"
)
