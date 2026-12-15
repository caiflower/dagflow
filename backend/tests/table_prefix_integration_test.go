package tests

import (
	"context"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	dbv1 "github.com/caiflower/common-tools/db/v1"
	"github.com/caiflower/common-tools/pkg/basic"
	"github.com/caiflower/dagflow/internal/config"
	"github.com/caiflower/dagflow/internal/dao"
	"github.com/caiflower/dagflow/internal/dao/model"
	taskxModel "github.com/caiflower/dagflow/taskx/dao/model"
	"github.com/caiflower/dagflow/taskx/dao/sqld"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestPrefixedTablesEndToEndSQLite verifies all 8 tables work under a unified prefix in SQLite.
func TestPrefixedTablesEndToEndSQLite(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "prefixed_test.db")

	client, err := dbv1.NewDBClient(dbv1.Config{
		Name:    "dagflow-prefixed-test",
		Dialect: "sqlite",
		Url:     fmt.Sprintf("file:%s?cache=shared&_fk=1&mode=rwc&_journal_mode=WAL", dbPath),
		MaxOpen: 1,
		MaxIdle: 1,
	})
	require.NoError(t, err)
	t.Cleanup(client.Close)

	tables := (config.TablesConfig{Prefix: "dagflow_"}).Normalized()
	specs := []struct {
		model interface{}
		name  string
	}{
		{(*model.Flow)(nil), tables.Flow},
		{(*model.ExecutionRecord)(nil), tables.ExecutionRecord},
		{(*taskxModel.Task)(nil), tables.Task},
		{(*taskxModel.Subtask)(nil), tables.Subtask},
		{(*taskxModel.TaskEdge)(nil), tables.TaskEdge},
		{(*taskxModel.TaskBak)(nil), tables.TaskBak},
		{(*taskxModel.SubtaskBak)(nil), tables.SubtaskBak},
		{(*taskxModel.TaskEdgeArchive)(nil), tables.TaskEdgeArchive},
	}
	for _, s := range specs {
		_, err := client.DB.NewCreateTable().Model(s.model).ModelTableExpr(s.name).IfNotExists().Exec(ctx)
		require.NoError(t, err)
	}

	var existingTables []string
	err = client.DB.NewSelect().
		TableExpr("sqlite_master").
		Column("name").
		Where("type = ?", "table").
		Scan(ctx, &existingTables)
	require.NoError(t, err)
	for _, s := range specs {
		assert.Contains(t, existingTables, s.name)
	}
	assert.NotContains(t, existingTables, "flow")
	assert.NotContains(t, existingTables, "task")

	// Exercise FlowDAO against dagflow_flow.
	flowDAO := dao.NewFlowDAO(client, tables.Flow)
	now := basic.NewFromTime(time.Now())
	_, err = flowDAO.Insert(ctx, &model.Flow{
		ID:         "f-prefixed-1",
		Name:       "prefixed-flow",
		NodesJSON:  "[]",
		EdgesJSON:  "[]",
		Version:    1,
		Status:     1,
		CreateTime: now,
		UpdateTime: now,
	})
	require.NoError(t, err)

	gotFlow, err := flowDAO.GetByID(ctx, "f-prefixed-1")
	require.NoError(t, err)
	assert.Equal(t, "prefixed-flow", gotFlow.Name)

	flows, total, err := flowDAO.List(ctx, &model.FlowFilter{Page: 1, PageSize: 10, Name: "prefixed"})
	require.NoError(t, err)
	assert.Equal(t, 1, total)
	require.Len(t, flows, 1)

	gotFlow.Name = "prefixed-flow-v2"
	require.NoError(t, flowDAO.Update(ctx, gotFlow))
	require.NoError(t, flowDAO.Delete(ctx, "f-prefixed-1"))

	flowsAfterDel, totalAfterDel, err := flowDAO.List(ctx, &model.FlowFilter{Page: 1, PageSize: 10})
	require.NoError(t, err)
	assert.Equal(t, 0, totalAfterDel)
	assert.Empty(t, flowsAfterDel)

	// Exercise ExecutionRecordDAO against dagflow_execution_record.
	execDAO := dao.NewExecutionRecordDAO(client, tables.ExecutionRecord)
	require.NoError(t, execDAO.Insert(ctx, &model.ExecutionRecord{
		ID:        "exec-prefixed-1",
		FlowID:    "f-prefixed-1",
		FlowName:  "prefixed-flow",
		TaskID:    "t-prefixed-1",
		CreatedAt: time.Now(),
	}))
	gotExec, err := execDAO.GetByID(ctx, "exec-prefixed-1")
	require.NoError(t, err)
	assert.Equal(t, "t-prefixed-1", gotExec.TaskID)

	execList, execTotal, err := execDAO.List(ctx, 1, 10, "f-prefixed-1")
	require.NoError(t, err)
	assert.Equal(t, 1, execTotal)
	require.Len(t, execList, 1)

	// Exercise sqld.TaskDAO against dagflow_task.
	taskDAO := sqld.NewTaskDAOWithConfig(client, tables.Task)
	_, err = taskDAO.Insert(ctx, &taskxModel.Task{
		ID:       "t-prefixed-1",
		TaskName: "prefixed-task",
		State:    "pending",
		Status:   1,
	})
	require.NoError(t, err)
	gotTask, err := taskDAO.GetByID(ctx, "t-prefixed-1")
	require.NoError(t, err)
	assert.Equal(t, "prefixed-task", gotTask.TaskName)
}
