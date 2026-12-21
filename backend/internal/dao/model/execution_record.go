package model

import (
	"time"

	"github.com/uptrace/bun"
)

// ExecutionRecord maps an execution ID to its taskx task ID (partitioned daily by created_at in MySQL).
type ExecutionRecord struct {
	bun.BaseModel  `bun:"table:execution_record"`
	ID             string    `bun:"id,pk,notnull" json:"id"`
	GroupID        string    `bun:"group_id,notnull,default:'default'" json:"groupID"`
	FlowID         string    `bun:"flow_id,notnull" json:"flowID"`
	FlowName       string    `bun:"flow_name,notnull" json:"flowName"`
	TaskID         string    `bun:"task_id,notnull" json:"taskID"`
	IdempotencyKey *string   `bun:"idempotency_key" json:"idempotencyKey,omitempty"`
	CreatedAt      time.Time `bun:"created_at,pk,notnull,type:datetime" json:"createdAt"`
}
