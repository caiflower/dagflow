package query

import (
	"context"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	dbv1 "github.com/caiflower/common-tools/db/v1"
	"github.com/caiflower/common-tools/pkg/basic"
	v2 "github.com/caiflower/common-tools/redis/v2"
	"github.com/caiflower/dagflow/taskx/dao/cached"
	"github.com/caiflower/dagflow/taskx/dao/model"
	"github.com/caiflower/dagflow/taskx/dao/redisd"
	"github.com/caiflower/dagflow/taskx/dao/sqld"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func setupBothQueryEnv(t *testing.T) (*DefaultTaskQueryService, *cached.Bundle, *miniredis.Miniredis, *redisd.KeyConfig) {
	t.Helper()
	ctx := context.Background()

	dbPath := filepath.Join(t.TempDir(), "both_query_test.db")
	dbClient, err := dbv1.NewDBClient(dbv1.Config{
		Name:    "both-query-test",
		Dialect: "sqlite",
		Url:     fmt.Sprintf("file:%s?cache=shared&_fk=1&mode=rwc&_journal_mode=WAL", dbPath),
		MaxOpen: 1,
		MaxIdle: 1,
	})
	require.NoError(t, err)
	t.Cleanup(dbClient.Close)

	tables := (&sqld.TableConfig{}).Normalize()
	for _, m := range []interface{}{
		(*model.Task)(nil),
		(*model.Subtask)(nil),
		(*model.TaskEdge)(nil),
		(*model.TaskBak)(nil),
		(*model.SubtaskBak)(nil),
		(*model.TaskEdgeArchive)(nil),
	} {
		_, err := dbClient.DB.NewCreateTable().Model(m).IfNotExists().Exec(ctx)
		require.NoError(t, err)
	}

	mr := miniredis.RunT(t)
	redisClient, err := v2.NewRedisClient(v2.Config{
		Name:  "both-query-redis",
		Addrs: []string{mr.Addr()},
	})
	require.NoError(t, err)
	t.Cleanup(func() {
		redisd.EvictScriptExecutor(redisClient)
		redisClient.Close()
	})

	keyCfg := (&redisd.KeyConfig{Prefix: "both_query", ShardCount: 16}).Normalize()
	cacheCfg := (&cached.CacheConfig{
		TerminalTTL:     15 * time.Minute,
		DegradeCooldown: 100 * time.Millisecond,
		WarmupLockTTL:   5 * time.Second,
		WarmupBatchSize: 100,
	}).Normalize()

	bundle := cached.NewBundle(dbClient, tables, redisClient, keyCfg, cacheCfg)
	require.NoError(t, bundle.Coordinator.Warmup(ctx))

	svc := &DefaultTaskQueryService{
		TaskDao:       bundle.TaskDAO,
		TaskBakDao:    sqld.NewTaskBakDAOWithClient(dbClient),
		SubtaskDao:    bundle.SubtaskDAO,
		SubtaskBakDao: sqld.NewSubtaskBakDAOWithClient(dbClient),
	}
	return svc, bundle, mr, keyCfg
}

func TestBothTaskQuery_ActiveAndArchiveQueries(t *testing.T) {
	svc, bundle, mr, keyCfg := setupBothQueryEnv(t)
	ctx := context.Background()
	now := basic.NewFromTime(time.Now())

	// Seed active task in cached bundle (Redis + SQL).
	_, err := bundle.TaskDAO.Insert(ctx, &model.Task{
		ID: "bt-active", TaskName: "active-flow", State: "running", Status: 1, ShardID: 1, CreateTime: now, ExecuteTime: now,
	})
	require.NoError(t, err)
	_, err = bundle.SubtaskDAO.BatchInsert(ctx, []model.Subtask{
		{ID: "bs-1", TaskID: "bt-active", TaskName: "step1", State: "succeeded", Status: 1},
		{ID: "bs-2", TaskID: "bt-active", TaskName: "step2", State: "running", Status: 1},
	})
	require.NoError(t, err)
	_, err = bundle.TaskEdgeDAO.BatchInsert(ctx, []model.TaskEdge{
		{ID: "be-1", TaskID: "bt-active", FromSubtaskID: "bs-1", ToSubtaskID: "bs-2", EdgeType: "control"},
	})
	require.NoError(t, err)
	assert.True(t, mr.Exists(redisd.TaskKey(keyCfg.Prefix, "bt-active")))

	// Seed archived task only in SQL archive tables.
	_, err = svc.TaskBakDao.BatchInsert(ctx, []model.TaskBak{
		{ID: "bt-archived", TaskName: "archived-flow", State: "succeeded", Status: 1},
	})
	require.NoError(t, err)
	_, err = svc.SubtaskBakDao.BatchInsert(ctx, []model.SubtaskBak{
		{ID: "bs-arch-1", TaskID: "bt-archived", TaskName: "step1", State: "succeeded", Status: 1},
	})
	require.NoError(t, err)

	// 1. GetTaskSummaries returns both active and archived tasks with expected states.
	summaries, err := svc.GetTaskSummaries(ctx, []string{"bt-active", "bt-archived"})
	require.NoError(t, err)
	require.Len(t, summaries, 2)
	summaryStates := map[string]string{}
	for _, s := range summaries {
		summaryStates[s.ID] = s.State
	}
	assert.Equal(t, "running", summaryStates["bt-active"])
	assert.Equal(t, "succeeded", summaryStates["bt-archived"])

	// 2. GetTasks returns task and subtask details for both active and archived tasks.
	full, err := svc.GetTasks(ctx, []string{"bt-active", "bt-archived"})
	require.NoError(t, err)
	require.Len(t, full, 2)
	byID := make(map[string]int, 2)
	for _, d := range full {
		byID[d.Task.ID] = len(d.Subtasks)
	}
	assert.Equal(t, 2, byID["bt-active"])
	assert.Equal(t, 1, byID["bt-archived"])
}

func TestBothTaskQuery_CacheMissBackfillAndRedisOutageDegrade(t *testing.T) {
	svc, bundle, mr, keyCfg := setupBothQueryEnv(t)
	ctx := context.Background()
	now := basic.NewFromTime(time.Now())

	_, err := bundle.TaskDAO.Insert(ctx, &model.Task{
		ID: "bt-miss", TaskName: "miss-flow", State: "running", Status: 1, ShardID: 1, CreateTime: now, ExecuteTime: now,
	})
	require.NoError(t, err)
	_, err = bundle.SubtaskDAO.BatchInsert(ctx, []model.Subtask{
		{ID: "bs-miss-1", TaskID: "bt-miss", TaskName: "step1", State: "running", Status: 1},
	})
	require.NoError(t, err)

	// Evict both task and subtask index from Redis (keeping sentinel intact) to verify SQL fallback + backfill.
	mr.Del(redisd.TaskKey(keyCfg.Prefix, "bt-miss"))
	mr.Del(redisd.SubtaskIndexKey(keyCfg.Prefix, "bt-miss"))
	assert.False(t, mr.Exists(redisd.TaskKey(keyCfg.Prefix, "bt-miss")))
	assert.False(t, mr.Exists(redisd.SubtaskIndexKey(keyCfg.Prefix, "bt-miss")))

	details, err := svc.GetTasks(ctx, []string{"bt-miss"})
	require.NoError(t, err)
	require.Len(t, details, 1)
	assert.Equal(t, "bt-miss", details[0].Task.ID)
	assert.Len(t, details[0].Subtasks, 1)
	assert.True(t, mr.Exists(redisd.TaskKey(keyCfg.Prefix, "bt-miss")))
	assert.True(t, mr.Exists(redisd.SubtaskIndexKey(keyCfg.Prefix, "bt-miss")))

	// Simulate Redis outage: queries must degrade cleanly to SQL without error.
	mr.SetError("ERR redis unavailable")
	summaries, err := svc.GetTaskSummaries(ctx, []string{"bt-miss"})
	require.NoError(t, err)
	require.Len(t, summaries, 1)
	assert.Equal(t, "bt-miss", summaries[0].ID)

	details, err = svc.GetTasks(ctx, []string{"bt-miss"})
	require.NoError(t, err)
	require.Len(t, details, 1)
	assert.Len(t, details[0].Subtasks, 1)
}
