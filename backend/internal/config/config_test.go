package config

import (
	"testing"
	"time"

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

// TestBackupConfigDefaultsAndExplicitZeroRetention verifies 24h default age and explicit 0 retention disables auto-drop.
func TestBackupConfigDefaultsAndExplicitZeroRetention(t *testing.T) {
	def := (BackupConfig{}).TaskxBackupConfig()
	assert.Equal(t, 24*time.Hour, def.Age)
	assert.Equal(t, 100, def.BatchSize)
	assert.True(t, def.PartitionEnabled)
	assert.Equal(t, 30, def.PartitionRetentionDays)
	assert.Equal(t, 7, def.PartitionPreCreateDays)

	zero := 0
	disabled := false
	custom := (BackupConfig{
		Age:                    12 * time.Hour,
		PartitionEnabled:       &disabled,
		PartitionRetentionDays: &zero,
		PartitionPreCreateDays: 3,
	}).TaskxBackupConfig()
	assert.Equal(t, 12*time.Hour, custom.Age)
	assert.False(t, custom.PartitionEnabled)
	assert.Equal(t, 0, custom.PartitionRetentionDays)
	assert.Equal(t, 3, custom.PartitionPreCreateDays)
}
