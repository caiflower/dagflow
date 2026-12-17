package sqld

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	dbv1 "github.com/caiflower/common-tools/db/v1"
	"github.com/caiflower/common-tools/pkg/basic"
	"github.com/caiflower/dagflow/taskx/dao/model"
	"github.com/stretchr/testify/assert"
)

func createTestDB(t *testing.T) *dbv1.Client {
	t.Helper()
	dir := t.TempDir()
	cfg := dbv1.Config{
		Dialect: "sqlite",
		Url:     filepath.Join(dir, "test.db"),
	}
	client, err := dbv1.NewDBClient(cfg)
	if err != nil {
		t.Fatalf("create db client: %v", err)
	}

	wd, _ := os.Getwd()
	schemaPath := filepath.Join(wd, "ddl", "table-sqlite.sql")
	data, err := os.ReadFile(schemaPath)
	if err != nil {
		t.Fatalf("read schema: %v", err)
	}
	if _, err := client.DB.ExecContext(context.Background(), string(data)); err != nil {
		t.Fatalf("exec schema: %v", err)
	}
	return client
}

func cloneTableSchema(t *testing.T, client *dbv1.Client, src, dst string) {
	t.Helper()
	ctx := context.Background()
	stmt := "CREATE TABLE " + dst + " AS SELECT * FROM " + src + " WHERE 0"
	if _, err := client.DB.ExecContext(ctx, stmt); err != nil {
		t.Fatalf("clone table %s -> %s: %v", src, dst, err)
	}
	if _, err := client.DB.ExecContext(ctx, "CREATE UNIQUE INDEX IF NOT EXISTS idx_"+dst+"_id ON "+dst+"(id)"); err != nil {
		t.Fatalf("create pk index for %s: %v", dst, err)
	}
}

func TestTableConfig_DefaultValues(t *testing.T) {
	cfg := DefaultTableConfig()
	assert.Equal(t, "task", cfg.Task)
	assert.Equal(t, "subtask", cfg.Subtask)
	assert.Equal(t, "task_archive", cfg.TaskBak)
	assert.Equal(t, "subtask_archive", cfg.SubtaskBak)
	assert.Equal(t, "task_edge", cfg.TaskEdge)
}

func TestTableConfig_NormalizeFillsEmpty(t *testing.T) {
	cfg := &TableConfig{Task: "custom_task"}
	out := cfg.Normalize()
	assert.Equal(t, "custom_task", out.Task)
	assert.Equal(t, "subtask", out.Subtask)
	assert.Equal(t, "task_archive", out.TaskBak)
	assert.Equal(t, "subtask_archive", out.SubtaskBak)
	assert.Equal(t, "task_edge", out.TaskEdge)
}

func TestTableConfig_NormalizeNilReceiver(t *testing.T) {
	var cfg *TableConfig
	out := cfg.Normalize()
	assert.Equal(t, "task", out.Task)
	assert.Equal(t, "task_edge", out.TaskEdge)
}

// TestTableConfig_NormalizeWithPrefix verifies Prefix applies to empty fields while explicit overrides win.
func TestTableConfig_NormalizeWithPrefix(t *testing.T) {
	cfg := &TableConfig{
		Prefix: "app_",
		Task:   "explicit_task",
	}
	out := cfg.Normalize()
	assert.Equal(t, "explicit_task", out.Task)
	assert.Equal(t, "app_subtask", out.Subtask)
	assert.Equal(t, "app_task_archive", out.TaskBak)
	assert.Equal(t, "app_subtask_archive", out.SubtaskBak)
	assert.Equal(t, "app_task_edge", out.TaskEdge)
	assert.Equal(t, "app_task_edge_archive", out.TaskEdgeArchive)
}

func TestTaskDAO_DefaultTableName(t *testing.T) {
	client := createTestDB(t)
	defer client.Close()
	dao := NewTaskDAOWithClient(client)

	bean := &model.Task{ID: "t-default", TaskName: "demo", State: "pending", Status: 1}
	_, err := dao.Insert(context.Background(), bean)
	assert.NoError(t, err)

	got, err := dao.GetByID(context.Background(), "t-default")
	assert.NoError(t, err)
	if assert.NotNil(t, got) {
		assert.Equal(t, "demo", got.TaskName)
	}
}

func TestTaskDAO_CustomTableName(t *testing.T) {
	client := createTestDB(t)
	defer client.Close()
	ctx := context.Background()
	cloneTableSchema(t, client, "task", "task_custom")

	defaultDAO := NewTaskDAOWithClient(client)
	customDAO := NewTaskDAOWithConfig(client, "task_custom")

	_, err := customDAO.Insert(ctx, &model.Task{ID: "t-custom", TaskName: "custom", State: "pending", Status: 1})
	assert.NoError(t, err)

	got, err := defaultDAO.GetByID(ctx, "t-custom")
	assert.NoError(t, err)
	assert.Nil(t, got, "default DAO should not see row in task_custom")

	got, err = customDAO.GetByID(ctx, "t-custom")
	assert.NoError(t, err)
	if assert.NotNil(t, got) {
		assert.Equal(t, "custom", got.TaskName)
	}

	tasks, err := customDAO.GetByIDs(ctx, []string{"t-custom"})
	assert.NoError(t, err)
	assert.Len(t, tasks, 1)
	assert.Equal(t, "t-custom", tasks[0].ID)
}

func TestTaskDAO_CustomTableName_EmptyFallsBackToDefault(t *testing.T) {
	client := createTestDB(t)
	defer client.Close()

	dao := NewTaskDAOWithConfig(client, "")
	bean := &model.Task{ID: "t-fallback", TaskName: "fallback", State: "pending", Status: 1}
	_, err := dao.Insert(context.Background(), bean)
	assert.NoError(t, err)

	got, err := dao.GetByID(context.Background(), "t-fallback")
	assert.NoError(t, err)
	if assert.NotNil(t, got) {
		assert.Equal(t, "fallback", got.TaskName)
	}
}

func TestSubtaskDAO_CustomTableName(t *testing.T) {
	client := createTestDB(t)
	defer client.Close()
	ctx := context.Background()
	cloneTableSchema(t, client, "subtask", "subtask_custom")

	dao := NewSubtaskDAOWithConfig(client, "subtask_custom")
	bean := model.Subtask{ID: "s-custom", TaskID: "t1", TaskName: "demo", State: "pending", Status: 1}
	_, err := dao.BatchInsert(ctx, []model.Subtask{bean})
	assert.NoError(t, err)

	got, err := dao.GetByID(ctx, "s-custom")
	assert.NoError(t, err)
	if assert.NotNil(t, got) {
		assert.Equal(t, "demo", got.TaskName)
	}

	list, err := dao.GetByTaskID(ctx, "t1")
	assert.NoError(t, err)
	assert.Len(t, list, 1)
	assert.Equal(t, "s-custom", list[0].ID)

	err = dao.SetInput(ctx, "s-custom", `{"x":1}`)
	assert.NoError(t, err)
	got, err = dao.GetByID(ctx, "s-custom")
	assert.NoError(t, err)
	if assert.NotNil(t, got) {
		assert.Equal(t, `{"x":1}`, got.Input)
	}
}

func TestTaskEdgeDAO_CustomTableName(t *testing.T) {
	client := createTestDB(t)
	defer client.Close()
	ctx := context.Background()
	cloneTableSchema(t, client, "task_edge", "task_edge_custom")

	dao := NewTaskEdgeDAOWithConfig(client, "task_edge_custom")
	bean := model.TaskEdge{
		ID:            "e1",
		TaskID:        "t1",
		FromSubtaskID: "a",
		ToSubtaskID:   "b",
		EdgeType:      "control+data",
	}
	_, err := dao.BatchInsert(ctx, []model.TaskEdge{bean})
	assert.NoError(t, err)

	edges, err := dao.GetByTaskID(ctx, "t1")
	assert.NoError(t, err)
	assert.Len(t, edges, 1)
	assert.Equal(t, "e1", edges[0].ID)

	defaultDAO := NewTaskEdgeDAOWithClient(client)
	edges, err = defaultDAO.GetByTaskID(ctx, "t1")
	assert.NoError(t, err)
	assert.Empty(t, edges)
}

// TestTaskDAO_GetTodoTaskByShards verifies shard-scoped queries and limit enforcement on SQL backend.
func TestTaskDAO_GetTodoTaskByShards(t *testing.T) {
	client := createTestDB(t)
	defer client.Close()
	ctx := context.Background()
	dao := NewTaskDAOWithClient(client)

	now := basic.NewFromTime(time.Now().Add(time.Minute))
	samples := []*model.Task{
		{ID: "t-s0-a", TaskName: "a", State: "pending", Status: 1, ShardID: 0},
		{ID: "t-s0-b", TaskName: "b", State: "running", Status: 1, ShardID: 0},
		{ID: "t-s1-a", TaskName: "c", State: "pending", Status: 1, ShardID: 1},
		{ID: "t-s2-a", TaskName: "d", State: "pending", Status: 1, ShardID: 2},
		{ID: "t-s1-done", TaskName: "e", State: "succeeded", Status: 1, ShardID: 1},
	}
	for _, s := range samples {
		_, err := dao.Insert(ctx, s)
		assert.NoError(t, err)
	}

	got, err := dao.GetTodoTaskByShards(ctx, []int32{0, 1}, []string{"pending", "running"}, now, 0)
	assert.NoError(t, err)
	assert.Len(t, got, 3)
	for _, item := range got {
		assert.Contains(t, []int32{0, 1}, item.ShardID)
		assert.NotEqual(t, "t-s1-done", item.ID)
	}

	limited, err := dao.GetTodoTaskByShards(ctx, []int32{0, 1}, []string{"pending", "running"}, now, 2)
	assert.NoError(t, err)
	assert.Len(t, limited, 2)

	empty, err := dao.GetTodoTaskByShards(ctx, nil, []string{"pending"}, now, 10)
	assert.NoError(t, err)
	assert.Empty(t, empty)
}

// TestBatchReadsMergedCASAndExecCheck verifies GetByTaskIDs, CASWorkerStateAndInput, and GetExecCheckByID on SQL backend.
func TestBatchReadsMergedCASAndExecCheck(t *testing.T) {
	client := createTestDB(t)
	defer client.Close()
	ctx := context.Background()

	subDAO := NewSubtaskDAOWithClient(client)
	edgeDAO := NewTaskEdgeDAOWithClient(client)

	_, err := subDAO.BatchInsert(ctx, []model.Subtask{
		{ID: "s1", TaskID: "t1", TaskName: "a", State: "pending", Input: "old", Retry: 2, RetryInterval: 5, Status: 1},
		{ID: "s2", TaskID: "t2", TaskName: "b", State: "pending", Input: "big-input", Output: "big-output", Settings: `{"x":1}`, Retry: 3, RetryInterval: 7, Status: 1},
	})
	assert.NoError(t, err)
	_, err = edgeDAO.BatchInsert(ctx, []model.TaskEdge{
		{ID: "e1", TaskID: "t1", FromSubtaskID: "a", ToSubtaskID: "b", EdgeType: "control"},
		{ID: "e2", TaskID: "t2", FromSubtaskID: "c", ToSubtaskID: "d", EdgeType: "data"},
	})
	assert.NoError(t, err)

	subs, err := subDAO.GetByTaskIDs(ctx, []string{"t1", "t2"})
	assert.NoError(t, err)
	assert.Len(t, subs, 2)

	edges, err := edgeDAO.GetByTaskIDs(ctx, []string{"t1", "t2"})
	assert.NoError(t, err)
	assert.Len(t, edges, 2)

	rows, err := subDAO.CASWorkerStateAndInput(ctx, "s1", "node-1", "running", `{"merged":true}`, "")
	assert.NoError(t, err)
	assert.Equal(t, int64(1), rows)

	full, err := subDAO.GetByID(ctx, "s1")
	assert.NoError(t, err)
	if assert.NotNil(t, full) {
		assert.Equal(t, "node-1", full.Worker)
		assert.Equal(t, "running", full.State)
		assert.Equal(t, `{"merged":true}`, full.Input)
	}

	check, err := subDAO.GetExecCheckByID(ctx, "s2")
	assert.NoError(t, err)
	if assert.NotNil(t, check) {
		assert.Equal(t, "s2", check.ID)
		assert.Equal(t, int8(3), check.Retry)
		assert.Equal(t, int32(7), check.RetryInterval)
		assert.Empty(t, check.Input)
		assert.Empty(t, check.Output)
		assert.Empty(t, check.Settings)
	}
}

// TestTaskDAO_CASCancelRejectsWhenSubtaskNeedsRollback verifies CASCancel refuses tasks whose active subtasks failed or are rolling back.
func TestTaskDAO_CASCancelRejectsWhenSubtaskNeedsRollback(t *testing.T) {
	cases := []struct {
		name     string
		subtask  model.Subtask
		wantRows int64
	}{
		{"running subtask allows cancel", model.Subtask{State: "running", Rollback: "rollback_pending", Status: 1}, 1},
		{"failed subtask blocks cancel", model.Subtask{State: "failed", Rollback: "rollback_pending", Status: 1}, 0},
		{"rolling back subtask blocks cancel", model.Subtask{State: "succeeded", Rollback: "rolling_back", Status: 1}, 0},
		{"disabled failed subtask is ignored", model.Subtask{State: "failed", Rollback: "rollback_pending", Status: 0}, 1},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			client := createTestDB(t)
			defer client.Close()
			ctx := context.Background()
			taskDAO := NewTaskDAOWithClient(client)
			subtaskDAO := NewSubtaskDAOWithClient(client)

			_, err := taskDAO.Insert(ctx, &model.Task{ID: "t1", TaskName: "demo", State: "running", Status: 1})
			assert.NoError(t, err)
			sub := tc.subtask
			sub.ID, sub.TaskID, sub.TaskName = "s1", "t1", "node"
			_, err = subtaskDAO.BatchInsert(ctx, []model.Subtask{sub})
			assert.NoError(t, err)

			rows, err := taskDAO.CASCancel(ctx, "t1")
			assert.NoError(t, err)
			assert.Equal(t, tc.wantRows, rows)
		})
	}
}

// TestTaskDAO_CASCancelUsesCustomSubtaskTable verifies the CASCancel guard reads the configured subtask table.
func TestTaskDAO_CASCancelUsesCustomSubtaskTable(t *testing.T) {
	client := createTestDB(t)
	defer client.Close()
	ctx := context.Background()
	cloneTableSchema(t, client, "subtask", "custom_subtask")

	taskDAO := NewTaskDAOWithTables(client, "", "custom_subtask")
	subtaskDAO := NewSubtaskDAOWithConfig(client, "custom_subtask")

	_, err := taskDAO.Insert(ctx, &model.Task{ID: "t1", TaskName: "demo", State: "running", Status: 1})
	assert.NoError(t, err)
	_, err = subtaskDAO.BatchInsert(ctx, []model.Subtask{{ID: "s1", TaskID: "t1", TaskName: "node", State: "failed", Status: 1}})
	assert.NoError(t, err)

	rows, err := taskDAO.CASCancel(ctx, "t1")
	assert.NoError(t, err)
	assert.Equal(t, int64(0), rows)
}
