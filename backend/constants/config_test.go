package constants

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

// TestTablesConfigNormalizedDefaults verifies empty TablesConfig resolves to default table names.
func TestTablesConfigNormalizedDefaults(t *testing.T) {
	cfg := (TablesConfig{}).Normalized()
	assert.Equal(t, "flow", cfg.Flow)
	assert.Equal(t, "execution_record", cfg.ExecutionRecord)
	assert.Equal(t, "task", cfg.Task)
	assert.Equal(t, "subtask", cfg.Subtask)
	assert.Equal(t, "task_archive", cfg.TaskBak)
	assert.Equal(t, "subtask_archive", cfg.SubtaskBak)
	assert.Equal(t, "task_edge", cfg.TaskEdge)
	assert.Equal(t, "task_edge_archive", cfg.TaskEdgeArchive)
}

// TestTablesConfigNormalizedPrefixAndOverride verifies Prefix applies to empty fields while explicit overrides win.
func TestTablesConfigNormalizedPrefixAndOverride(t *testing.T) {
	cfg := (TablesConfig{
		Prefix: "dagflow_",
		Task:   "custom_tasks",
		Flow:   "custom_flows",
	}).Normalized()

	assert.Equal(t, "custom_flows", cfg.Flow)
	assert.Equal(t, "dagflow_execution_record", cfg.ExecutionRecord)
	assert.Equal(t, "custom_tasks", cfg.Task)
	assert.Equal(t, "dagflow_subtask", cfg.Subtask)
	assert.Equal(t, "dagflow_task_archive", cfg.TaskBak)
	assert.Equal(t, "dagflow_subtask_archive", cfg.SubtaskBak)
	assert.Equal(t, "dagflow_task_edge", cfg.TaskEdge)
	assert.Equal(t, "dagflow_task_edge_archive", cfg.TaskEdgeArchive)
}
