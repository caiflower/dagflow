package dao

import (
	"context"

	"github.com/caiflower/dagflow/taskx/dao/model"
)

// TaskEdgeDAO defines the storage-agnostic interface for task edge persistence.
// Only methods actually called by the dispatcher/receiver are included.
type TaskEdgeDAO interface {
	// BatchInsert persists the complete edge list for each taskID (Redis implementations replace per-task edge snapshots).
	BatchInsert(ctx context.Context, data []model.TaskEdge) (int64, error)
	GetByTaskID(ctx context.Context, taskID string) ([]model.TaskEdge, error)
	GetByTaskIDs(ctx context.Context, taskIDs []string) ([]model.TaskEdge, error)
}
