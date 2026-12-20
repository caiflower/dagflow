package model

import (
	"time"

	"github.com/uptrace/bun"
)

// TaskEdgeArchive represents a row in the partitioned task_edge_archive table.
type TaskEdgeArchive struct {
	bun.BaseModel `bun:"table:task_edge_archive"`
	ID            string    `bun:"id,pk,notnull" json:"id"`
	TaskID        string    `bun:"task_id,notnull" json:"taskID"`
	FromSubtaskID string    `bun:"from_subtask_id,notnull" json:"fromSubtaskID"`
	ToSubtaskID   string    `bun:"to_subtask_id,notnull" json:"toSubtaskID"`
	EdgeType      string    `bun:"edge_type,notnull,default:'control+data'" json:"edgeType"`
	FieldMappings string    `bun:"field_mappings" json:"fieldMappings"`
	ArchiveTime   time.Time `bun:"archive_time,pk,notnull,type:datetime" json:"archiveTime"`
}
