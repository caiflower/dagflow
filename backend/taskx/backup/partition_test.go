package backup

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/caiflower/dagflow/taskx/dao/sqld"
	"github.com/caiflower/dagflow/taskx/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestBuildDailyPartitionSpecs(t *testing.T) {
	now := time.Date(2026, 12, 20, 15, 30, 0, 0, time.UTC)
	specs := buildDailyPartitionSpecs(now, 3)

	require.Len(t, specs, 4)
	assert.Equal(t, "p20261220", specs[0].Name)
	assert.Equal(t, time.Date(2026, 12, 21, 0, 0, 0, 0, time.UTC), specs[0].Bound)
	assert.Equal(t, "p20261223", specs[3].Name)
	assert.Equal(t, time.Date(2026, 12, 24, 0, 0, 0, 0, time.UTC), specs[3].Bound)
}

func TestPlanPartitionsToAdd(t *testing.T) {
	now := time.Date(2026, 12, 20, 8, 0, 0, 0, time.UTC)
	desired := buildDailyPartitionSpecs(now, 3)

	existing := []PartitionInfo{
		{Name: "p_init", Description: "'2026-01-01 00:00:00'", Bound: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC), HasBound: true},
		{Name: "p20261220", Description: "'2026-12-21 00:00:00'", Bound: time.Date(2026, 12, 21, 0, 0, 0, 0, time.UTC), HasBound: true},
		{Name: "p20261221", Description: "'2026-12-22 00:00:00'", Bound: time.Date(2026, 12, 22, 0, 0, 0, 0, time.UTC), HasBound: true},
	}

	toAdd, hasMax := planPartitionsToAdd(existing, desired)
	assert.False(t, hasMax)
	require.Len(t, toAdd, 2)
	assert.Equal(t, "p20261222", toAdd[0].Name)
	assert.Equal(t, "p20261223", toAdd[1].Name)

	ddl := buildAddPartitionsSQL("task_archive", toAdd)
	assert.Equal(t,
		"ALTER TABLE `task_archive` ADD PARTITION (PARTITION `p20261222` VALUES LESS THAN ('2026-12-23 00:00:00'), PARTITION `p20261223` VALUES LESS THAN ('2026-12-24 00:00:00'))",
		ddl,
	)
}

func TestPlanPartitionsToAdd_SkipsWhenMaxValuePresent(t *testing.T) {
	now := time.Date(2026, 12, 20, 8, 0, 0, 0, time.UTC)
	desired := buildDailyPartitionSpecs(now, 2)
	existing := []PartitionInfo{
		{Name: "pmax", Description: "MAXVALUE", HasBound: false},
	}
	toAdd, hasMax := planPartitionsToAdd(existing, desired)
	assert.True(t, hasMax)
	assert.Empty(t, toAdd)
}

func TestPlanPartitionsToDrop(t *testing.T) {
	now := time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)
	// retentionDays = 7 => cutoff = 2026-12-13 00:00:00
	// partitions with bound <= 2026-12-13 00:00:00 are expired (p_init, p20261211, p20261212).
	existing := []PartitionInfo{
		{Name: "p_init", Bound: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC), HasBound: true},
		{Name: "p20261211", Bound: time.Date(2026, 12, 12, 0, 0, 0, 0, time.UTC), HasBound: true},
		{Name: "p20261212", Bound: time.Date(2026, 12, 13, 0, 0, 0, 0, time.UTC), HasBound: true},
		{Name: "p20261213", Bound: time.Date(2026, 12, 14, 0, 0, 0, 0, time.UTC), HasBound: true},
		{Name: "p20261220", Bound: time.Date(2026, 12, 21, 0, 0, 0, 0, time.UTC), HasBound: true},
	}

	toDrop := planPartitionsToDrop(existing, now, 7)
	assert.Equal(t, []string{"p_init", "p20261211", "p20261212"}, toDrop)

	ddl, err := buildDropPartitionsSQL("subtask_archive", toDrop)
	require.NoError(t, err)
	assert.Equal(t, "ALTER TABLE `subtask_archive` DROP PARTITION `p_init`, `p20261211`, `p20261212`", ddl)

	_, err = buildDropPartitionsSQL("subtask_archive", []string{"p20261211; DROP TABLE task"})
	require.Error(t, err)
}

func TestPlanPartitionsToDrop_AlwaysKeepsAtLeastOnePartition(t *testing.T) {
	now := time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)
	existing := []PartitionInfo{
		{Name: "p20261101", Bound: time.Date(2026, 11, 2, 0, 0, 0, 0, time.UTC), HasBound: true},
		{Name: "p20261102", Bound: time.Date(2026, 11, 3, 0, 0, 0, 0, time.UTC), HasBound: true},
	}

	toDrop := planPartitionsToDrop(existing, now, 7)
	assert.Equal(t, []string{"p20261101"}, toDrop)
}

func TestParsePartitionBound(t *testing.T) {
	ts, ok := parsePartitionBound("'2026-12-21 00:00:00'")
	require.True(t, ok)
	assert.Equal(t, time.Date(2026, 12, 21, 0, 0, 0, 0, time.UTC), ts)

	_, ok = parsePartitionBound("MAXVALUE")
	assert.False(t, ok)
}

func TestIsIgnorablePartitionErr(t *testing.T) {
	assert.True(t, isIgnorablePartitionErr(errors.New("Error 1517 (HY000): Duplicate partition name p20261220")))
	assert.True(t, isIgnorablePartitionErr(errors.New("Error 1507 (HY000): Error in list of partitions to DROP")))
	assert.True(t, isIgnorablePartitionErr(errors.New("Error 1493 (HY000): VALUES LESS THAN value must be strictly increasing")))
	assert.False(t, isIgnorablePartitionErr(errors.New("Error 1045: Access denied")))
}

func TestBuildInitPartitionSQL_CustomColumn(t *testing.T) {
	now := time.Date(2026, 12, 20, 8, 0, 0, 0, time.UTC)
	specs := buildDailyPartitionSpecs(now, 1)
	ddl := buildInitPartitionSQL("execution_record", "created_at", specs)
	assert.Equal(t,
		"ALTER TABLE `execution_record` PARTITION BY RANGE COLUMNS (`created_at`) (PARTITION `p20261220` VALUES LESS THAN ('2026-12-21 00:00:00'), PARTITION `p20261221` VALUES LESS THAN ('2026-12-22 00:00:00'))",
		ddl,
	)
}

func TestArchivePartitionManager_NoOpOnSQLite(t *testing.T) {
	client := createTestDB(t)
	defer client.Close()
	mgr := NewArchivePartitionManager(client, sqld.DefaultTableConfig())
	err := mgr.MaintainPartitions(context.Background(), types.BackupConfig{
		PartitionEnabled:       true,
		PartitionRetentionDays: 30,
		PartitionPreCreateDays: 7,
		ExtraPartitionTables: []types.PartitionTable{
			{TableName: "execution_record", ColumnName: "created_at"},
		},
	}, time.Now())
	require.NoError(t, err)
}
