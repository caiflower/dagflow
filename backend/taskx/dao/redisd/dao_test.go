package redisd

import (
	"context"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/caiflower/common-tools/pkg/basic"
	v2 "github.com/caiflower/common-tools/redis/v2"
	"github.com/caiflower/dagflow/taskx/dao/model"
	"github.com/caiflower/dagflow/taskx/types"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// createTestRedis creates a miniredis instance and returns a RedisClient wrapping it.
func createTestRedis(t *testing.T) (v2.RedisClient, *miniredis.Miniredis) {
	t.Helper()
	mr, err := miniredis.Run()
	require.NoError(t, err)

	client := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	// Wrap in our v2.RedisClient interface
	rc := &testRedisClient{client: client}
	t.Cleanup(func() {
		client.Close()
		mr.Close()
	})
	return rc, mr
}

// testRedisClient is a minimal v2.RedisClient adapter for testing.
type testRedisClient struct {
	client *redis.Client
}

func (c *testRedisClient) Cmd() v2.Cmdable {
	return &testCmd{Cmdable: c.client}
}
func (c *testRedisClient) GetRedis() redis.Cmdable { return c.client }
func (c *testRedisClient) AddHook(hook redis.Hook) {}
func (c *testRedisClient) Close()                  { c.client.Close() }

type testCmd struct {
	redis.Cmdable
}

func (c *testCmd) Key(key string) string { return key } // no prefix in tests

// --- TaskDAO Tests ---

func TestTaskDAO_InsertAndGetByID(t *testing.T) {
	rc, _ := createTestRedis(t)
	dao := NewTaskDAOWithClient(rc)
	ctx := context.Background()

	task := &model.Task{
		ID:       "task-1",
		TaskName: "demo",
		State:    "pending",
		Worker:   "",
		Status:   1,
	}

	n, err := dao.Insert(ctx, task)
	require.NoError(t, err)
	assert.Equal(t, int64(1), n)

	got, err := dao.GetByID(ctx, "task-1")
	require.NoError(t, err)
	require.NotNil(t, got)
	assert.Equal(t, "demo", got.TaskName)
	assert.Equal(t, "pending", got.State)
	assert.Equal(t, int8(1), got.Status)
}

func TestTaskDAO_GetByID_NotFound(t *testing.T) {
	rc, _ := createTestRedis(t)
	dao := NewTaskDAOWithClient(rc)
	ctx := context.Background()

	got, err := dao.GetByID(ctx, "nonexistent")
	require.NoError(t, err)
	assert.Nil(t, got)
}

func TestTaskDAO_GetByID_SoftDeleted(t *testing.T) {
	rc, _ := createTestRedis(t)
	dao := NewTaskDAOWithClient(rc)
	ctx := context.Background()

	task := &model.Task{ID: "task-del", TaskName: "deleted", State: "failed", Status: -1}
	_, err := dao.Insert(ctx, task)
	require.NoError(t, err)

	got, err := dao.GetByID(ctx, "task-del")
	require.NoError(t, err)
	assert.Nil(t, got, "soft-deleted task should return nil")
}

func TestTaskDAO_GetByIDs(t *testing.T) {
	rc, _ := createTestRedis(t)
	dao := NewTaskDAOWithClient(rc)
	ctx := context.Background()

	for i, id := range []string{"t1", "t2", "t3"} {
		_, err := dao.Insert(ctx, &model.Task{ID: id, TaskName: id, State: "pending", Status: 1})
		require.NoError(t, err, "insert %d", i)
	}

	tasks, err := dao.GetByIDs(ctx, []string{"t1", "t3", "t-missing"})
	require.NoError(t, err)
	assert.Len(t, tasks, 2)

	ids := map[string]bool{}
	for _, t := range tasks {
		ids[t.ID] = true
	}
	assert.True(t, ids["t1"])
	assert.True(t, ids["t3"])
}

func TestTaskDAO_CASWorkerAndState_Success(t *testing.T) {
	rc, _ := createTestRedis(t)
	dao := NewTaskDAOWithClient(rc)
	ctx := context.Background()

	_, err := dao.Insert(ctx, &model.Task{ID: "cas-1", TaskName: "cas", State: "pending", Worker: "node-a", Status: 1})
	require.NoError(t, err)

	n, err := dao.CASWorkerAndState(ctx, "cas-1", "node-b", "running", "node-a")
	require.NoError(t, err)
	assert.Equal(t, int64(1), n)

	got, _ := dao.GetByID(ctx, "cas-1")
	assert.Equal(t, "node-b", got.Worker)
	assert.Equal(t, "running", got.State)
}

func TestTaskDAO_CASWorkerAndState_Failure(t *testing.T) {
	rc, _ := createTestRedis(t)
	dao := NewTaskDAOWithClient(rc)
	ctx := context.Background()

	_, err := dao.Insert(ctx, &model.Task{ID: "cas-2", TaskName: "cas", State: "pending", Worker: "node-a", Status: 1})
	require.NoError(t, err)

	n, err := dao.CASWorkerAndState(ctx, "cas-2", "node-b", "running", "node-WRONG")
	require.NoError(t, err)
	assert.Equal(t, int64(0), n, "CAS should fail when oldWorker doesn't match")

	got, _ := dao.GetByID(ctx, "cas-2")
	assert.Equal(t, "node-a", got.Worker)
	assert.Equal(t, "pending", got.State)
}

func TestTaskDAO_SetState(t *testing.T) {
	rc, _ := createTestRedis(t)
	dao := NewTaskDAOWithClient(rc)
	ctx := context.Background()

	_, err := dao.Insert(ctx, &model.Task{ID: "ss-1", TaskName: "ss", State: "running", Status: 1})
	require.NoError(t, err)

	n, err := dao.SetState(ctx, "ss-1", "succeeded")
	require.NoError(t, err)
	assert.Equal(t, int64(1), n)

	got, _ := dao.GetByID(ctx, "ss-1")
	assert.Equal(t, "succeeded", got.State)
}

func TestTaskDAO_GetTodoTask(t *testing.T) {
	rc, _ := createTestRedis(t)
	dao := NewTaskDAOWithClient(rc)
	ctx := context.Background()

	// Insert tasks with different states
	_, _ = dao.Insert(ctx, &model.Task{ID: "todo-1", TaskName: "t1", State: "pending", Status: 1})
	_, _ = dao.Insert(ctx, &model.Task{ID: "todo-2", TaskName: "t2", State: "running", Status: 1})
	_, _ = dao.Insert(ctx, &model.Task{ID: "todo-3", TaskName: "t3", State: "succeeded", Status: 1})

	// Use a future time to ensure all tasks (score=0) are within range
	futureTime := basic.NewFromTime(time.Now().Add(time.Hour))
	tasks, err := dao.GetTodoTask(ctx, []string{"pending", "running"}, futureTime)
	require.NoError(t, err)
	// Only pending and running should pass state filter
	assert.GreaterOrEqual(t, len(tasks), 2)
}

// --- SubtaskDAO Tests ---

func TestSubtaskDAO_BatchInsertAndGetByTaskID(t *testing.T) {
	rc, _ := createTestRedis(t)
	dao := NewSubtaskDAOWithClient(rc)
	ctx := context.Background()

	subtasks := []model.Subtask{
		{ID: "s1", TaskID: "t1", TaskName: "step-1", State: "pending", Status: 1},
		{ID: "s2", TaskID: "t1", TaskName: "step-2", State: "pending", Status: 1},
		{ID: "s3", TaskID: "t2", TaskName: "other", State: "pending", Status: 1},
	}

	n, err := dao.BatchInsert(ctx, subtasks)
	require.NoError(t, err)
	assert.Equal(t, int64(3), n)

	got, err := dao.GetByTaskID(ctx, "t1")
	require.NoError(t, err)
	assert.Len(t, got, 2)
}

func TestSubtaskDAO_GetByID(t *testing.T) {
	rc, _ := createTestRedis(t)
	dao := NewSubtaskDAOWithClient(rc)
	ctx := context.Background()

	_, _ = dao.BatchInsert(ctx, []model.Subtask{
		{ID: "s-get", TaskID: "t1", TaskName: "findme", State: "running", Status: 1},
	})

	got, err := dao.GetByID(ctx, "s-get")
	require.NoError(t, err)
	require.NotNil(t, got)
	assert.Equal(t, "findme", got.TaskName)
}

func TestSubtaskDAO_CASWorkerAndState(t *testing.T) {
	rc, _ := createTestRedis(t)
	dao := NewSubtaskDAOWithClient(rc)
	ctx := context.Background()

	_, _ = dao.BatchInsert(ctx, []model.Subtask{
		{ID: "scas", TaskID: "t1", TaskName: "cas", State: "pending", Worker: "w1", Status: 1},
	})

	n, err := dao.CASWorkerAndState(ctx, "scas", "w2", "running", "w1")
	require.NoError(t, err)
	assert.Equal(t, int64(1), n)

	got, _ := dao.GetByID(ctx, "scas")
	assert.Equal(t, "w2", got.Worker)
	assert.Equal(t, "running", got.State)
}

func TestSubtaskDAO_CASWorkerAndRollback(t *testing.T) {
	rc, _ := createTestRedis(t)
	dao := NewSubtaskDAOWithClient(rc)
	ctx := context.Background()

	_, _ = dao.BatchInsert(ctx, []model.Subtask{
		{ID: "srb", TaskID: "t1", TaskName: "rb", State: "running", Worker: "w1", Status: 1},
	})

	n, err := dao.CASWorkerAndRollback(ctx, "srb", "w2", "rollback_all", "w1")
	require.NoError(t, err)
	assert.Equal(t, int64(1), n)

	got, _ := dao.GetByID(ctx, "srb")
	assert.Equal(t, "w2", got.Worker)
	assert.Equal(t, "rollback_all", got.Rollback)
}

func TestSubtaskDAO_SetOutputAndState(t *testing.T) {
	rc, _ := createTestRedis(t)
	dao := NewSubtaskDAOWithClient(rc)
	ctx := context.Background()

	_, _ = dao.BatchInsert(ctx, []model.Subtask{
		{ID: "sout", TaskID: "t1", TaskName: "out", State: "running", Status: 1},
	})

	err := dao.SetOutputAndState(ctx, "sout", `result-ok`, "succeeded")
	require.NoError(t, err)

	got, err := dao.GetByID(ctx, "sout")
	require.NoError(t, err)
	require.NotNil(t, got)
	assert.Equal(t, "succeeded", got.State)
}

func TestSubtaskDAO_SetRetry(t *testing.T) {
	rc, _ := createTestRedis(t)
	dao := NewSubtaskDAOWithClient(rc)
	ctx := context.Background()

	_, _ = dao.BatchInsert(ctx, []model.Subtask{
		{ID: "sretry", TaskID: "t1", TaskName: "retry", State: "failed", Status: 1, Retry: 3},
	})

	err := dao.SetRetry(ctx, "sretry", 2)
	require.NoError(t, err)

	got, _ := dao.GetByID(ctx, "sretry")
	assert.Equal(t, "pending", got.State)
}

func TestSubtaskDAO_SetInput(t *testing.T) {
	rc, _ := createTestRedis(t)
	dao := NewSubtaskDAOWithClient(rc)
	ctx := context.Background()

	_, _ = dao.BatchInsert(ctx, []model.Subtask{
		{ID: "sin", TaskID: "t1", TaskName: "inp", State: "pending", Status: 1},
	})

	err := dao.SetInput(ctx, "sin", `{"key":"value"}`)
	require.NoError(t, err)
}

// TestSubtaskDAO_CancelledGuardBlocksWrites verifies non-terminal writes do not overwrite a cancelled subtask in Redis-only mode.
func TestSubtaskDAO_CancelledGuardBlocksWrites(t *testing.T) {
	rc, _ := createTestRedis(t)
	dao := NewSubtaskDAOWithClient(rc)
	ctx := context.Background()

	_, err := dao.BatchInsert(ctx, []model.Subtask{
		{ID: "scancel-guard", TaskID: "t1", TaskName: "guard", State: "pending", Status: 1},
	})
	require.NoError(t, err)
	rows, err := dao.CASCancelPending(ctx, "scancel-guard", `{"err":"task cancelled"}`)
	require.NoError(t, err)
	assert.Equal(t, int64(1), rows)

	require.NoError(t, dao.SetOutputAndState(ctx, "scancel-guard", "", "skipped"))
	require.NoError(t, dao.SetOutputAndState(ctx, "scancel-guard", `{"late":true}`, "succeeded"))
	require.NoError(t, dao.SetInput(ctx, "scancel-guard", `{"late":true}`))
	require.NoError(t, dao.SetRollbackAndState(ctx, "scancel-guard", string(types.RollbackSucceeded), `{"late":true}`))

	got, err := dao.GetByID(ctx, "scancel-guard")
	require.NoError(t, err)
	require.NotNil(t, got)
	assert.Equal(t, "cancelled", got.State)
	assert.Equal(t, `{"err":"task cancelled"}`, got.Output)
	assert.Empty(t, got.Input)
	assert.NotEqual(t, string(types.RollbackSucceeded), got.Rollback)
}

// TestTaskDAO_CASCancelRevertRestoresState verifies the cancel state change can be rolled back when the todo ZREM fails.
func TestTaskDAO_CASCancelRevertRestoresState(t *testing.T) {
	rc, _ := createTestRedis(t)
	taskDAO := NewTaskDAOWithClient(rc)
	scripts := GetScriptExecutor(rc)
	kb := newKeyBuilder(DefaultKeyConfig())
	ctx := context.Background()

	task := &model.Task{ID: "task-cancel-revert", TaskName: "demo", State: "pending", Status: 1, ShardID: 2}
	_, err := taskDAO.Insert(ctx, task)
	require.NoError(t, err)

	key := kb.taskKey("task-cancel-revert")
	lastRunTime := NowTime()
	updated, shardID, prevState, prevLastRunTime, err := scripts.CASCancelTask(ctx, key, lastRunTime)
	require.NoError(t, err)
	assert.True(t, updated)
	assert.Equal(t, int32(2), shardID)
	assert.Equal(t, "pending", prevState)

	got, err := taskDAO.GetByID(ctx, "task-cancel-revert")
	require.NoError(t, err)
	assert.Equal(t, "cancelled", got.State)

	rows, err := scripts.CASRevertTaskCancel(ctx, key, "different-last-run-time", prevState, prevLastRunTime)
	require.NoError(t, err)
	assert.Equal(t, int64(0), rows, "revert must not match a different cancel attempt")

	rows, err = scripts.CASRevertTaskCancel(ctx, key, lastRunTime, prevState, prevLastRunTime)
	require.NoError(t, err)
	assert.Equal(t, int64(1), rows)

	got, err = taskDAO.GetByID(ctx, "task-cancel-revert")
	require.NoError(t, err)
	assert.Equal(t, "pending", got.State)
}

// --- TaskEdgeDAO Tests ---

func TestTaskEdgeDAO_BatchInsertAndGetByTaskID(t *testing.T) {
	rc, _ := createTestRedis(t)
	dao := NewTaskEdgeDAOWithClient(rc)
	ctx := context.Background()

	now := basic.NewFromTime(time.Now().Truncate(time.Second))
	edges := []model.TaskEdge{
		{
			ID:            "e1",
			TaskID:        "t1",
			FromSubtaskID: "s1",
			ToSubtaskID:   "s2",
			EdgeType:      "control",
			CreateTime:    now,
		},
		{
			ID:            "e2",
			TaskID:        "t1",
			FromSubtaskID: "s2",
			ToSubtaskID:   "s3",
			EdgeType:      "data",
			FieldMappings: `[{"source":"out.url","target":"in.fileUrl"}]`,
			CreateTime:    now,
		},
	}

	n, err := dao.BatchInsert(ctx, edges)
	require.NoError(t, err)
	assert.Equal(t, int64(2), n)

	got, err := dao.GetByTaskID(ctx, "t1")
	require.NoError(t, err)
	require.Len(t, got, 2)
	assert.Equal(t, "e1", got[0].ID)
	assert.Equal(t, "control", got[0].EdgeType)
	assert.Equal(t, now.String(), got[0].CreateTime.String())
	assert.Equal(t, "e2", got[1].ID)
	assert.Equal(t, `[{"source":"out.url","target":"in.fileUrl"}]`, got[1].FieldMappings)
	assert.Equal(t, now.String(), got[1].CreateTime.String())
}

func TestTaskEdgeDAO_GetByTaskID_Empty(t *testing.T) {
	rc, _ := createTestRedis(t)
	dao := NewTaskEdgeDAOWithClient(rc)
	ctx := context.Background()

	got, err := dao.GetByTaskID(ctx, "nonexistent")
	require.NoError(t, err)
	assert.Nil(t, got)
}

// --- TaskBakDAO Tests ---

func TestTaskBakDAO_GetByID_NotFound(t *testing.T) {
	rc, _ := createTestRedis(t)
	dao := NewTaskBakDAOWithClient(rc)
	ctx := context.Background()

	got, err := dao.GetByID(ctx, "nonexistent")
	require.NoError(t, err)
	assert.Nil(t, got)
}

// --- SubtaskBakDAO Tests ---

func TestSubtaskBakDAO_GetByTaskID_Empty(t *testing.T) {
	rc, _ := createTestRedis(t)
	dao := NewSubtaskBakDAOWithClient(rc)
	ctx := context.Background()

	got, err := dao.GetByTaskID(ctx, "nonexistent")
	require.NoError(t, err)
	assert.Nil(t, got)
}

// --- Store Tests ---

func TestStore_RunInTx(t *testing.T) {
	rc, _ := createTestRedis(t)
	store := NewStore(rc)
	ctx := context.Background()

	taskDao := NewTaskDAOWithClient(rc)

	err := store.RunInTx(ctx, func(ctx context.Context) error {
		_, err := taskDao.Insert(ctx, &model.Task{ID: "tx-1", TaskName: "tx-task", State: "pending", Status: 1})
		if err != nil {
			return err
		}
		_, err = taskDao.Insert(ctx, &model.Task{ID: "tx-2", TaskName: "tx-task-2", State: "pending", Status: 1})
		return err
	})
	require.NoError(t, err)

	// Verify both tasks were inserted
	got1, _ := taskDao.GetByID(ctx, "tx-1")
	got2, _ := taskDao.GetByID(ctx, "tx-2")
	assert.NotNil(t, got1)
	assert.NotNil(t, got2)
}

// --- BatchInsert Empty ---

func TestSubtaskDAO_BatchInsert_Empty(t *testing.T) {
	rc, _ := createTestRedis(t)
	dao := NewSubtaskDAOWithClient(rc)
	ctx := context.Background()

	n, err := dao.BatchInsert(ctx, nil)
	require.NoError(t, err)
	assert.Equal(t, int64(0), n)
}

func TestTaskEdgeDAO_BatchInsert_Empty(t *testing.T) {
	rc, _ := createTestRedis(t)
	dao := NewTaskEdgeDAOWithClient(rc)
	ctx := context.Background()

	n, err := dao.BatchInsert(ctx, []model.TaskEdge{})
	require.NoError(t, err)
	assert.Equal(t, int64(0), n)
}

// --- Hash Tag Tests (2.5.3) ---

func TestKeyBuilder_HashTagConsistency(t *testing.T) {
	kb := newKeyBuilder(nil)
	taskID := "abc-123"

	// All keys for the same task must contain {taskID} hash tag
	taskKey := kb.taskKey(taskID)
	subtaskIdx := kb.subtaskIndexKey(taskID)
	edgeIdx := kb.edgeIndexKey(taskID)

	tag := "{" + taskID + "}"
	assert.Contains(t, taskKey, tag, "task key must contain hash tag")
	assert.Contains(t, subtaskIdx, tag, "subtask index key must contain hash tag")
	assert.Contains(t, edgeIdx, tag, "edge index key must contain hash tag")
}

func TestKeyBuilder_HashTagExtractedCorrectly(t *testing.T) {
	kb := newKeyBuilder(nil)

	// Subtask keys use {subtaskID} for independent per-subtask CAS updates, while
	// the task's edges key uses {taskID} to co-locate with the parent task hash.
	subKey := kb.subtaskKey("sub-1")
	assert.Contains(t, subKey, "{sub-1}")

	edgeKey := kb.edgeIndexKey("task-1")
	assert.Contains(t, edgeKey, "{task-1}")
}

// --- Lua Script Tests (2.5.2) ---

func TestLuaScript_CASWorkerAndState_ConcurrentSimulation(t *testing.T) {
	rc, _ := createTestRedis(t)
	dao := NewTaskDAOWithClient(rc)
	ctx := context.Background()

	// Insert a task
	_, _ = dao.Insert(ctx, &model.Task{ID: "lua-1", TaskName: "lua", State: "pending", Worker: "w1", Status: 1})

	// First CAS succeeds
	n1, _ := dao.CASWorkerAndState(ctx, "lua-1", "w2", "running", "w1")
	assert.Equal(t, int64(1), n1)

	// Second CAS with old worker fails (already changed to w2)
	n2, _ := dao.CASWorkerAndState(ctx, "lua-1", "w3", "failed", "w1")
	assert.Equal(t, int64(0), n2)

	// Third CAS with correct current worker succeeds
	n3, _ := dao.CASWorkerAndState(ctx, "lua-1", "w3", "succeeded", "w2")
	assert.Equal(t, int64(1), n3)

	// Verify final state
	got, _ := dao.GetByID(ctx, "lua-1")
	assert.Equal(t, "w3", got.Worker)
	assert.Equal(t, "succeeded", got.State)
}

func TestLuaScript_CASWorkerAndRollback_ConcurrentSimulation(t *testing.T) {
	rc, _ := createTestRedis(t)
	dao := NewSubtaskDAOWithClient(rc)
	ctx := context.Background()

	_, _ = dao.BatchInsert(ctx, []model.Subtask{
		{ID: "lua-rb", TaskID: "t1", TaskName: "rb", State: "running", Worker: "w1", Status: 1},
	})

	// First CAS succeeds
	n1, _ := dao.CASWorkerAndRollback(ctx, "lua-rb", "w2", "rollback_all", "w1")
	assert.Equal(t, int64(1), n1)

	// Second CAS fails (worker already changed)
	n2, _ := dao.CASWorkerAndRollback(ctx, "lua-rb", "w3", "none", "w1")
	assert.Equal(t, int64(0), n2)

	got, _ := dao.GetByID(ctx, "lua-rb")
	assert.Equal(t, "w2", got.Worker)
	assert.Equal(t, "rollback_all", got.Rollback)
}

func TestStore_RunInTx_AtomicBatch(t *testing.T) {
	rc, _ := createTestRedis(t)
	store := NewStore(rc)
	taskDao := NewTaskDAOWithClient(rc)
	subDao := NewSubtaskDAOWithClient(rc)
	edgeDao := NewTaskEdgeDAOWithClient(rc)
	ctx := context.Background()

	// Simulate SubmitTask: insert task + subtasks + edges atomically
	err := store.RunInTx(ctx, func(ctx context.Context) error {
		if _, err := taskDao.Insert(ctx, &model.Task{ID: "atomic-1", TaskName: "atomic", State: "pending", Status: 1}); err != nil {
			return err
		}
		if _, err := subDao.BatchInsert(ctx, []model.Subtask{
			{ID: "as-1", TaskID: "atomic-1", TaskName: "s1", State: "pending", Status: 1},
			{ID: "as-2", TaskID: "atomic-1", TaskName: "s2", State: "pending", Status: 1},
		}); err != nil {
			return err
		}
		if _, err := edgeDao.BatchInsert(ctx, []model.TaskEdge{
			{ID: "ae-1", TaskID: "atomic-1", FromSubtaskID: "as-1", ToSubtaskID: "as-2", EdgeType: "control"},
		}); err != nil {
			return err
		}
		return nil
	})
	require.NoError(t, err)

	// Verify all data was written
	task, _ := taskDao.GetByID(ctx, "atomic-1")
	require.NotNil(t, task)
	assert.Equal(t, "atomic", task.TaskName)

	subs, _ := subDao.GetByTaskID(ctx, "atomic-1")
	assert.Len(t, subs, 2)

	edges, _ := edgeDao.GetByTaskID(ctx, "atomic-1")
	assert.Len(t, edges, 1)
}

// TestTaskDAO_GetTodoTaskByShards verifies shard-scoped Redis ZSet scanning.
func TestTaskDAO_GetTodoTaskByShards(t *testing.T) {
	rc, _ := createTestRedis(t)
	dao := NewTaskDAOWithConfig(rc, &KeyConfig{Prefix: "taskx", ShardCount: 16})
	ctx := context.Background()

	tasks := []*model.Task{
		{ID: "rt-s0", TaskName: "s0", State: "pending", Status: 1, ShardID: 0},
		{ID: "rt-s3", TaskName: "s3", State: "pending", Status: 1, ShardID: 3},
		{ID: "rt-s7", TaskName: "s7", State: "running", Status: 1, ShardID: 7},
	}
	for _, item := range tasks {
		_, err := dao.Insert(ctx, item)
		require.NoError(t, err)
	}

	endTime := basic.NewFromTime(time.Now().Add(time.Minute))

	// Scanning shard 3 only returns rt-s3.
	s3, err := dao.GetTodoTaskByShards(ctx, []int32{3}, []string{"pending", "running"}, endTime, 10)
	require.NoError(t, err)
	require.Len(t, s3, 1)
	assert.Equal(t, "rt-s3", s3[0].ID)

	// Scanning shard 0 returns rt-s0.
	s0, err := dao.GetTodoTaskByShards(ctx, []int32{0}, []string{"pending", "running"}, endTime, 10)
	require.NoError(t, err)
	require.Len(t, s0, 1)
	assert.Equal(t, "rt-s0", s0[0].ID)

	// Master-mode GetTodoTask sees all tasks across shards.
	all, err := dao.GetTodoTask(ctx, []string{"pending", "running"}, endTime)
	require.NoError(t, err)
	assert.Len(t, all, 3)

	// Terminal SetState removes the task from its shard ZSet.
	_, err = dao.SetState(ctx, "rt-s3", "succeeded")
	require.NoError(t, err)
	s3After, err := dao.GetTodoTaskByShards(ctx, []int32{3}, []string{"pending", "running"}, endTime, 10)
	require.NoError(t, err)
	assert.Empty(t, s3After)
}

// TestTaskDAO_SetState_RetryReaddsToShardZSet verifies resetting a failed task to pending restores it to its shard ZSet.
func TestTaskDAO_SetState_RetryReaddsToShardZSet(t *testing.T) {
	rc, _ := createTestRedis(t)
	dao := NewTaskDAOWithConfig(rc, &KeyConfig{Prefix: "taskx", ShardCount: 16})
	ctx := context.Background()

	_, err := dao.Insert(ctx, &model.Task{ID: "rt-retry", TaskName: "retry", State: "pending", Status: 1, ShardID: 5})
	require.NoError(t, err)

	endTime := basic.NewFromTime(time.Now().Add(time.Minute))

	// Mark failed -> removed from shard ZSet.
	_, err = dao.SetState(ctx, "rt-retry", "failed")
	require.NoError(t, err)
	got, err := dao.GetTodoTaskByShards(ctx, []int32{5}, []string{"pending", "running"}, endTime, 10)
	require.NoError(t, err)
	assert.Empty(t, got)

	// Reset to pending (RetryTask) -> re-added to shard 5 ZSet.
	_, err = dao.SetState(ctx, "rt-retry", "pending")
	require.NoError(t, err)
	got, err = dao.GetTodoTaskByShards(ctx, []int32{5}, []string{"pending", "running"}, endTime, 10)
	require.NoError(t, err)
	require.Len(t, got, 1)
	assert.Equal(t, "rt-retry", got[0].ID)
}

// TestTaskDAO_GetTodoTaskByShards_RoundRobinFairness verifies a busy low shard cannot starve higher shards under limit.
func TestTaskDAO_GetTodoTaskByShards_RoundRobinFairness(t *testing.T) {
	rc, _ := createTestRedis(t)
	dao := NewTaskDAOWithConfig(rc, &KeyConfig{Prefix: "taskx", ShardCount: 16})
	ctx := context.Background()

	for i := 0; i < 30; i++ {
		_, err := dao.Insert(ctx, &model.Task{
			ID:       "s1-" + string(rune('a'+i%26)) + string(rune('0'+i/26)),
			TaskName: "busy",
			State:    "pending",
			Status:   1,
			ShardID:  1,
		})
		require.NoError(t, err)
	}
	for i := 0; i < 5; i++ {
		_, err := dao.Insert(ctx, &model.Task{
			ID:       "s9-" + string(rune('0'+i)),
			TaskName: "high",
			State:    "pending",
			Status:   1,
			ShardID:  9,
		})
		require.NoError(t, err)
	}

	endTime := basic.NewFromTime(time.Now().Add(time.Minute))
	got, err := dao.GetTodoTaskByShards(ctx, []int32{1, 9}, []string{"pending"}, endTime, 10)
	require.NoError(t, err)
	require.Len(t, got, 10)

	shardCounts := map[int32]int{}
	for _, item := range got {
		shardCounts[item.ShardID]++
	}
	assert.Equal(t, 5, shardCounts[1])
	assert.Equal(t, 5, shardCounts[9])
}

// TestRedisDAO_BatchReadsMergedCASAndExecCheck verifies GetByTaskIDs, CASWorkerStateAndInput, and GetExecCheckByID on Redis backend.
func TestRedisDAO_BatchReadsMergedCASAndExecCheck(t *testing.T) {
	rc, _ := createTestRedis(t)
	ctx := context.Background()

	subDAO := NewSubtaskDAOWithClient(rc)
	edgeDAO := NewTaskEdgeDAOWithClient(rc)

	_, err := subDAO.BatchInsert(ctx, []model.Subtask{
		{ID: "rs1", TaskID: "rt1", TaskName: "a", State: "pending", Input: "old", Retry: 2, RetryInterval: 4, Status: 1},
		{ID: "rs2", TaskID: "rt2", TaskName: "b", State: "pending", Input: "big-input", Output: "big-output", Settings: `{"k":"v"}`, Retry: 3, RetryInterval: 6, Status: 1},
	})
	require.NoError(t, err)
	_, err = edgeDAO.BatchInsert(ctx, []model.TaskEdge{
		{ID: "re1", TaskID: "rt1", FromSubtaskID: "a", ToSubtaskID: "b", EdgeType: "control"},
		{ID: "re2", TaskID: "rt2", FromSubtaskID: "c", ToSubtaskID: "d", EdgeType: "data"},
	})
	require.NoError(t, err)

	subs, err := subDAO.GetByTaskIDs(ctx, []string{"rt1", "rt2", "rt-miss"})
	require.NoError(t, err)
	assert.Len(t, subs, 2)

	edges, err := edgeDAO.GetByTaskIDs(ctx, []string{"rt1", "rt2", "rt-miss"})
	require.NoError(t, err)
	assert.Len(t, edges, 2)

	n, err := subDAO.CASWorkerStateAndInput(ctx, "rs1", "node-1", "running", `{"merged":1}`, "")
	require.NoError(t, err)
	assert.Equal(t, int64(1), n)

	n, err = subDAO.CASWorkerStateAndInput(ctx, "rs1", "node-2", "running", `{"merged":2}`, "")
	require.NoError(t, err)
	assert.Equal(t, int64(0), n)

	full, err := subDAO.GetByID(ctx, "rs1")
	require.NoError(t, err)
	require.NotNil(t, full)
	assert.Equal(t, "node-1", full.Worker)
	assert.Equal(t, "running", full.State)
	assert.Equal(t, `{"merged":1}`, full.Input)

	check, err := subDAO.GetExecCheckByID(ctx, "rs2")
	require.NoError(t, err)
	require.NotNil(t, check)
	assert.Equal(t, "rs2", check.ID)
	assert.Equal(t, int8(3), check.Retry)
	assert.Equal(t, int32(6), check.RetryInterval)
	assert.Empty(t, check.Input)
	assert.Empty(t, check.Output)
	assert.Empty(t, check.Settings)
}
