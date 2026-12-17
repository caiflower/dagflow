package cached

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	dbv1 "github.com/caiflower/common-tools/db/v1"
	"github.com/caiflower/common-tools/pkg/basic"
	v2 "github.com/caiflower/common-tools/redis/v2"
	"github.com/caiflower/dagflow/taskx/dao"
	"github.com/caiflower/dagflow/taskx/dao/model"
	"github.com/caiflower/dagflow/taskx/dao/redisd"
	"github.com/caiflower/dagflow/taskx/dao/sqld"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func setupCachedEnv(t *testing.T, cacheCfg *CacheConfig) (*dbv1.Client, *miniredis.Miniredis, v2.RedisClient, *Bundle) {
	t.Helper()

	dir := t.TempDir()
	dbClient, err := dbv1.NewDBClient(dbv1.Config{
		Dialect: "sqlite",
		Url:     filepath.Join(dir, "test.db"),
	})
	require.NoError(t, err)
	t.Cleanup(func() { dbClient.Close() })

	wd, err := os.Getwd()
	require.NoError(t, err)
	schemaPath := filepath.Join(wd, "..", "sqld", "ddl", "table-sqlite.sql")
	schemaBytes, err := os.ReadFile(schemaPath)
	require.NoError(t, err)
	_, err = dbClient.DB.ExecContext(context.Background(), string(schemaBytes))
	require.NoError(t, err)

	mr := miniredis.RunT(t)
	redisClient, err := v2.NewRedisClient(v2.Config{Addrs: []string{mr.Addr()}})
	require.NoError(t, err)
	t.Cleanup(func() { redisClient.Close() })

	keyCfg := &redisd.KeyConfig{Prefix: "taskx_test", ShardCount: 16}
	bundle := NewBundle(dbClient, sqld.DefaultTableConfig(), redisClient, keyCfg, cacheCfg)
	return dbClient, mr, redisClient, bundle
}

// TestCachedDAO_WriteThroughAndReadHit verifies SQL persistence, post-commit Redis sync, and cache reads.
func TestCachedDAO_WriteThroughAndReadHit(t *testing.T) {
	_, mr, _, bundle := setupCachedEnv(t, nil)
	ctx := context.Background()
	now := basic.NewFromTime(time.Now().Add(-time.Minute))

	task := &model.Task{
		ID: "task-wt-1", RequestID: "req-1", TaskName: "flowA",
		State: "pending", Status: 1, ShardID: 2,
		CreateTime: now, ExecuteTime: now,
	}
	subs := []model.Subtask{
		{ID: "sub-wt-1", TaskID: "task-wt-1", TaskName: "node1", State: "pending", Status: 1},
		{ID: "sub-wt-2", TaskID: "task-wt-1", TaskName: "node2", State: "pending", Status: 1},
	}
	edges := []model.TaskEdge{
		{ID: "edge-wt-1", TaskID: "task-wt-1", FromSubtaskID: "sub-wt-1", ToSubtaskID: "sub-wt-2"},
	}

	err := bundle.Store.RunInTx(ctx, func(txCtx context.Context) error {
		if _, err := bundle.TaskDAO.Insert(txCtx, task); err != nil {
			return err
		}
		if _, err := bundle.SubtaskDAO.BatchInsert(txCtx, subs); err != nil {
			return err
		}
		_, err := bundle.TaskEdgeDAO.BatchInsert(txCtx, edges)
		return err
	})
	require.NoError(t, err)

	assert.True(t, mr.Exists(redisd.TaskKey("taskx_test", "task-wt-1")))
	assert.True(t, mr.Exists(redisd.SubtaskKey("taskx_test", "sub-wt-1")))
	assert.True(t, mr.Exists(redisd.EdgeIndexKey("taskx_test", "task-wt-1")))

	gotTask, err := bundle.TaskDAO.GetByID(ctx, "task-wt-1")
	require.NoError(t, err)
	require.NotNil(t, gotTask)
	assert.Equal(t, "flowA", gotTask.TaskName)

	gotSubs, err := bundle.SubtaskDAO.GetByTaskID(ctx, "task-wt-1")
	require.NoError(t, err)
	assert.Len(t, gotSubs, 2)

	gotEdges, err := bundle.TaskEdgeDAO.GetByTaskID(ctx, "task-wt-1")
	require.NoError(t, err)
	assert.Len(t, gotEdges, 1)

	require.NoError(t, bundle.SubtaskDAO.SetOutputAndState(ctx, "sub-wt-1", `{"ok":true}`, "succeeded"))
	gotSub, err := bundle.SubtaskDAO.GetByID(ctx, "sub-wt-1")
	require.NoError(t, err)
	require.NotNil(t, gotSub)
	assert.Equal(t, "succeeded", gotSub.State)
	assert.Equal(t, `{"ok":true}`, gotSub.Output)
}

// TestCachedDAO_RunInTxRollback_NoDirtyRedis verifies Redis is untouched when a SQL transaction rolls back.
func TestCachedDAO_RunInTxRollback_NoDirtyRedis(t *testing.T) {
	_, mr, _, bundle := setupCachedEnv(t, nil)
	ctx := context.Background()
	now := basic.NewFromTime(time.Now())

	err := bundle.Store.RunInTx(ctx, func(txCtx context.Context) error {
		_, err := bundle.TaskDAO.Insert(txCtx, &model.Task{
			ID: "task-rb-1", TaskName: "flowRB", State: "pending", Status: 1, ShardID: 1,
			CreateTime: now, ExecuteTime: now,
		})
		if err != nil {
			return err
		}
		return errors.New("forced rollback")
	})
	require.Error(t, err)

	assert.False(t, mr.Exists(redisd.TaskKey("taskx_test", "task-rb-1")))
	got, err := bundle.TaskDAO.GetByID(ctx, "task-rb-1")
	require.NoError(t, err)
	assert.Nil(t, got)
}

// TestCachedDAO_ExternalTxAndSyncTask verifies external SQL transactions do not pollute Redis before commit.
func TestCachedDAO_ExternalTxAndSyncTask(t *testing.T) {
	dbClient, mr, _, bundle := setupCachedEnv(t, nil)
	ctx := context.Background()
	now := basic.NewFromTime(time.Now())

	tx, cancel, err := dbClient.Begin(ctx)
	require.NoError(t, err)
	defer cancel()

	txCtx := dao.WithTxContext(ctx, tx)
	_, err = bundle.TaskDAO.Insert(txCtx, &model.Task{
		ID: "task-ext-1", TaskName: "flowExt", State: "pending", Status: 1, ShardID: 1,
		CreateTime: now, ExecuteTime: now,
	})
	require.NoError(t, err)

	// Uncommitted external tx must not write to Redis.
	assert.False(t, mr.Exists(redisd.TaskKey("taskx_test", "task-ext-1")))

	require.NoError(t, tx.Commit())
	require.NoError(t, bundle.Coordinator.SyncTask(ctx, "task-ext-1"))
	assert.True(t, mr.Exists(redisd.TaskKey("taskx_test", "task-ext-1")))
}

// TestCachedDAO_CASConcurrencyAndNoPartialHash verifies SQL CAS arbitration and anti-partial-hash protection.
func TestCachedDAO_CASConcurrencyAndNoPartialHash(t *testing.T) {
	_, mr, _, bundle := setupCachedEnv(t, nil)
	ctx := context.Background()
	now := basic.NewFromTime(time.Now())

	_, err := bundle.TaskDAO.Insert(ctx, &model.Task{
		ID: "task-cas-1", TaskName: "flowCAS", State: "pending", Worker: "", Status: 1, ShardID: 0,
		CreateTime: now, ExecuteTime: now,
	})
	require.NoError(t, err)

	var wins atomic.Int64
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		worker := "worker-" + string(rune('a'+i))
		go func(w string) {
			defer wg.Done()
			n, err := bundle.TaskDAO.CASWorkerAndState(ctx, "task-cas-1", w, "running", "")
			if err == nil && n == 1 {
				wins.Add(1)
			}
		}(worker)
	}
	wg.Wait()
	assert.Equal(t, int64(1), wins.Load())

	// Evict key from Redis, then CAS in SQL: Redis must NOT create a partial hash.
	mr.Del(redisd.TaskKey("taskx_test", "task-cas-1"))
	got, err := bundle.TaskDAO.GetByID(ctx, "task-cas-1")
	require.NoError(t, err)
	require.NotNil(t, got)
	winner := got.Worker

	mr.Del(redisd.TaskKey("taskx_test", "task-cas-1"))
	n, err := bundle.TaskDAO.CASWorkerAndState(ctx, "task-cas-1", "worker-next", "running", winner)
	require.NoError(t, err)
	assert.Equal(t, int64(1), n)
	assert.False(t, mr.Exists(redisd.TaskKey("taskx_test", "task-cas-1")))

	// Subsequent read backfills the full hash from SQL with the new worker.
	got, err = bundle.TaskDAO.GetByID(ctx, "task-cas-1")
	require.NoError(t, err)
	assert.Equal(t, "worker-next", got.Worker)
	assert.Equal(t, "flowCAS", got.TaskName)
}

// TestCachedDAO_WarmupAndSentinelScan verifies warmup loads active tasks only and sets the sentinel key.
func TestCachedDAO_WarmupAndSentinelScan(t *testing.T) {
	dbClient, mr, _, bundle := setupCachedEnv(t, nil)
	ctx := context.Background()
	now := basic.NewFromTime(time.Now().Add(-time.Minute))

	// Seed SQL directly (simulating cold Redis start).
	rawSQLTask := sqld.NewTaskDAOWithConfig(dbClient, sqld.DefaultTableConfig().Task)
	rawSQLSub := sqld.NewSubtaskDAOWithConfig(dbClient, sqld.DefaultTableConfig().Subtask)
	_, err := rawSQLTask.Insert(ctx, &model.Task{
		ID: "task-active-1", TaskName: "active", State: "pending", Status: 1, ShardID: 1,
		CreateTime: now, ExecuteTime: now,
	})
	require.NoError(t, err)
	_, err = rawSQLSub.BatchInsert(ctx, []model.Subtask{
		{ID: "sub-active-1", TaskID: "task-active-1", TaskName: "s1", State: "pending", Status: 1},
	})
	require.NoError(t, err)
	_, err = rawSQLTask.Insert(ctx, &model.Task{
		ID: "task-done-1", TaskName: "done", State: "succeeded", Status: 1, ShardID: 1,
		CreateTime: now, ExecuteTime: now,
	})
	require.NoError(t, err)

	// Before warmup sentinel exists, GetTodoTaskByShards falls back to SQL and still returns active task.
	todo, err := bundle.TaskDAO.GetTodoTaskByShards(ctx, []int32{1}, []string{"pending"}, basic.NewFromTime(time.Now()), 10)
	require.NoError(t, err)
	require.Len(t, todo, 1)
	assert.Equal(t, "task-active-1", todo[0].ID)

	// Wait briefly or run explicit Warmup to verify Redis contents.
	require.Eventually(t, func() bool {
		return mr.Exists(bundle.Coordinator.SentinelKey())
	}, 2*time.Second, 20*time.Millisecond)

	assert.True(t, mr.Exists(redisd.TaskKey("taskx_test", "task-active-1")))
	assert.True(t, mr.Exists(redisd.SubtaskKey("taskx_test", "sub-active-1")))
	assert.False(t, mr.Exists(redisd.TaskKey("taskx_test", "task-done-1")))

	// Edges key should store "[]" for the 0-edge task so GetByTaskID hits cache cleanly.
	hit, edges, err := redisd.GetEdgesByTaskIDWithHit(ctx, bundle.Coordinator.client, bundle.Coordinator.keyCfg, "task-active-1")
	require.NoError(t, err)
	assert.True(t, hit)
	assert.Empty(t, edges)
}

// TestCachedDAO_DegradeCooldownAndRewarmRecovery verifies automatic fallback to SQL when Redis fails and re-warmup on recovery.
func TestCachedDAO_DegradeCooldownAndRewarmRecovery(t *testing.T) {
	_, mr, _, bundle := setupCachedEnv(t, &CacheConfig{
		TerminalTTL:     time.Hour,
		DegradeCooldown: 100 * time.Millisecond,
		WarmupLockTTL:   5 * time.Second,
		WarmupBatchSize: 100,
	})
	ctx := context.Background()
	now := basic.NewFromTime(time.Now().Add(-time.Minute))

	require.NoError(t, bundle.Coordinator.Warmup(ctx))
	_, err := bundle.TaskDAO.Insert(ctx, &model.Task{
		ID: "task-deg-1", TaskName: "deg1", State: "pending", Status: 1, ShardID: 0,
		CreateTime: now, ExecuteTime: now,
	})
	require.NoError(t, err)

	// Simulate Redis outage by forcing a Redis error via miniredis.SetError.
	mr.SetError("ERR simulated outage")

	// Writes and reads still succeed via SQL fallback.
	_, err = bundle.TaskDAO.Insert(ctx, &model.Task{
		ID: "task-deg-2", TaskName: "deg2", State: "pending", Status: 1, ShardID: 0,
		CreateTime: now, ExecuteTime: now,
	})
	require.NoError(t, err)
	assert.True(t, bundle.Coordinator.IsDegraded())

	got, err := bundle.TaskDAO.GetByID(ctx, "task-deg-2")
	require.NoError(t, err)
	require.NotNil(t, got)
	assert.Equal(t, "deg2", got.TaskName)

	// Restore Redis and clear keys to simulate a restart.
	mr.SetError("")
	mr.FlushAll()

	// After cooldown elapses, CanUseCache probes PING and triggers re-warmup.
	time.Sleep(150 * time.Millisecond)
	_ = bundle.Coordinator.CanUseCache(ctx)

	require.Eventually(t, func() bool {
		return mr.Exists(bundle.Coordinator.SentinelKey()) &&
			mr.Exists(redisd.TaskKey("taskx_test", "task-deg-1")) &&
			mr.Exists(redisd.TaskKey("taskx_test", "task-deg-2"))
	}, 2*time.Second, 20*time.Millisecond)
}

// TestCachedDAO_TerminalTTLAndRetryPersist verifies terminal TTL expiration and retry re-hydration/persist.
func TestCachedDAO_TerminalTTLAndRetryPersist(t *testing.T) {
	_, mr, _, bundle := setupCachedEnv(t, &CacheConfig{
		TerminalTTL:     10 * time.Minute,
		DegradeCooldown: time.Second,
		WarmupLockTTL:   5 * time.Second,
		WarmupBatchSize: 100,
	})
	ctx := context.Background()
	now := basic.NewFromTime(time.Now().Add(-time.Minute))

	err := bundle.Store.RunInTx(ctx, func(txCtx context.Context) error {
		if _, err := bundle.TaskDAO.Insert(txCtx, &model.Task{
			ID: "task-ttl-1", TaskName: "ttlFlow", State: "pending", Status: 1, ShardID: 4,
			CreateTime: now, ExecuteTime: now,
		}); err != nil {
			return err
		}
		_, err := bundle.SubtaskDAO.BatchInsert(txCtx, []model.Subtask{
			{ID: "sub-ttl-1", TaskID: "task-ttl-1", TaskName: "s1", State: "pending", Status: 1},
		})
		return err
	})
	require.NoError(t, err)

	// Transition to terminal state sets TTL on task + subtask keys.
	_, err = bundle.TaskDAO.SetState(ctx, "task-ttl-1", "failed")
	require.NoError(t, err)
	assert.True(t, mr.TTL(redisd.TaskKey("taskx_test", "task-ttl-1")) > 0)
	assert.True(t, mr.TTL(redisd.SubtaskKey("taskx_test", "sub-ttl-1")) > 0)

	// Retry before expiry removes TTL via PERSIST.
	_, err = bundle.TaskDAO.SetState(ctx, "task-ttl-1", "pending")
	require.NoError(t, err)
	assert.Equal(t, time.Duration(0), mr.TTL(redisd.TaskKey("taskx_test", "task-ttl-1")))
	assert.Equal(t, time.Duration(0), mr.TTL(redisd.SubtaskKey("taskx_test", "sub-ttl-1")))

	// Mark failed again and fast-forward past TerminalTTL.
	_, err = bundle.TaskDAO.SetState(ctx, "task-ttl-1", "failed")
	require.NoError(t, err)
	mr.FastForward(15 * time.Minute)
	assert.False(t, mr.Exists(redisd.TaskKey("taskx_test", "task-ttl-1")))

	// Retrying an already-expired task re-hydrates it from SQL back into Redis with no TTL.
	_, err = bundle.TaskDAO.SetState(ctx, "task-ttl-1", "pending")
	require.NoError(t, err)
	assert.True(t, mr.Exists(redisd.TaskKey("taskx_test", "task-ttl-1")))
	assert.Equal(t, time.Duration(0), mr.TTL(redisd.TaskKey("taskx_test", "task-ttl-1")))
}

// TestCachedDAO_RunInTx_FIFOOrdering verifies Insert + CAS + Subtask mutations + SetState execute in FIFO order after SQL commit.
func TestCachedDAO_RunInTx_FIFOOrdering(t *testing.T) {
	_, mr, _, bundle := setupCachedEnv(t, &CacheConfig{
		TerminalTTL:     10 * time.Minute,
		DegradeCooldown: time.Second,
		WarmupLockTTL:   5 * time.Second,
		WarmupBatchSize: 100,
	})
	ctx := context.Background()
	now := basic.NewFromTime(time.Now().Add(-time.Minute))

	err := bundle.Store.RunInTx(ctx, func(txCtx context.Context) error {
		if _, err := bundle.TaskDAO.Insert(txCtx, &model.Task{
			ID: "task-fifo-1", TaskName: "fifo", State: "pending", Worker: "", Status: 1, ShardID: 3,
			CreateTime: now, ExecuteTime: now,
		}); err != nil {
			return err
		}
		if _, err := bundle.SubtaskDAO.BatchInsert(txCtx, []model.Subtask{
			{ID: "sub-fifo-1", TaskID: "task-fifo-1", TaskName: "s1", State: "pending", Worker: "", Status: 1},
		}); err != nil {
			return err
		}
		if n, err := bundle.TaskDAO.CASWorkerAndState(txCtx, "task-fifo-1", "w1", "running", ""); err != nil || n != 1 {
			return errors.New("task CAS failed")
		}
		if err := bundle.SubtaskDAO.SetInput(txCtx, "sub-fifo-1", `{"in":1}`); err != nil {
			return err
		}
		if err := bundle.SubtaskDAO.SetOutputAndState(txCtx, "sub-fifo-1", `{"out":2}`, "succeeded"); err != nil {
			return err
		}
		_, err := bundle.TaskDAO.SetState(txCtx, "task-fifo-1", "succeeded")
		return err
	})
	require.NoError(t, err)

	assert.Equal(t, "w1", mr.HGet(redisd.TaskKey("taskx_test", "task-fifo-1"), "worker"))
	assert.Equal(t, "succeeded", mr.HGet(redisd.TaskKey("taskx_test", "task-fifo-1"), "state"))
	assert.Equal(t, `{"in":1}`, mr.HGet(redisd.SubtaskKey("taskx_test", "sub-fifo-1"), "input"))
	assert.Equal(t, `{"out":2}`, mr.HGet(redisd.SubtaskKey("taskx_test", "sub-fifo-1"), "output"))
	assert.Equal(t, "succeeded", mr.HGet(redisd.SubtaskKey("taskx_test", "sub-fifo-1"), "state"))
	assert.True(t, mr.TTL(redisd.TaskKey("taskx_test", "task-fifo-1")) > 0)
	assert.True(t, mr.TTL(redisd.SubtaskKey("taskx_test", "sub-fifo-1")) > 0)
}

// TestCachedDAO_RunInTxRollback_MutationsNoDirtyRedis verifies CAS and subtask updates inside a rolled-back tx do not mutate Redis.
func TestCachedDAO_RunInTxRollback_MutationsNoDirtyRedis(t *testing.T) {
	_, mr, _, bundle := setupCachedEnv(t, nil)
	ctx := context.Background()
	now := basic.NewFromTime(time.Now().Add(-time.Minute))

	require.NoError(t, bundle.Store.RunInTx(ctx, func(txCtx context.Context) error {
		if _, err := bundle.TaskDAO.Insert(txCtx, &model.Task{
			ID: "task-rbm-1", TaskName: "rbm", State: "pending", Worker: "", Status: 1, ShardID: 1,
			CreateTime: now, ExecuteTime: now,
		}); err != nil {
			return err
		}
		_, err := bundle.SubtaskDAO.BatchInsert(txCtx, []model.Subtask{
			{ID: "sub-rbm-1", TaskID: "task-rbm-1", TaskName: "s1", State: "pending", Input: "orig", Output: "", Status: 1},
		})
		return err
	}))

	err := bundle.Store.RunInTx(ctx, func(txCtx context.Context) error {
		if _, err := bundle.TaskDAO.CASWorkerAndState(txCtx, "task-rbm-1", "w-dirty", "running", ""); err != nil {
			return err
		}
		if err := bundle.SubtaskDAO.SetInput(txCtx, "sub-rbm-1", "dirty-in"); err != nil {
			return err
		}
		if err := bundle.SubtaskDAO.SetOutputAndState(txCtx, "sub-rbm-1", "dirty-out", "failed"); err != nil {
			return err
		}
		if _, err := bundle.TaskDAO.SetState(txCtx, "task-rbm-1", "failed"); err != nil {
			return err
		}
		return errors.New("abort tx")
	})
	require.Error(t, err)

	// Redis must retain original pre-transaction values.
	assert.Equal(t, "", mr.HGet(redisd.TaskKey("taskx_test", "task-rbm-1"), "worker"))
	assert.Equal(t, "pending", mr.HGet(redisd.TaskKey("taskx_test", "task-rbm-1"), "state"))
	assert.Equal(t, "orig", mr.HGet(redisd.SubtaskKey("taskx_test", "sub-rbm-1"), "input"))
	assert.Equal(t, "pending", mr.HGet(redisd.SubtaskKey("taskx_test", "sub-rbm-1"), "state"))
}

// TestCachedDAO_TerminalSubtaskAndEdgeBackfill_SetsTTL verifies historical reads of expired terminal tasks backfill with TTL.
func TestCachedDAO_TerminalSubtaskAndEdgeBackfill_SetsTTL(t *testing.T) {
	_, mr, _, bundle := setupCachedEnv(t, &CacheConfig{
		TerminalTTL:     5 * time.Minute,
		DegradeCooldown: time.Second,
		WarmupLockTTL:   5 * time.Second,
		WarmupBatchSize: 100,
	})
	ctx := context.Background()
	now := basic.NewFromTime(time.Now().Add(-time.Minute))

	require.NoError(t, bundle.Store.RunInTx(ctx, func(txCtx context.Context) error {
		if _, err := bundle.TaskDAO.Insert(txCtx, &model.Task{
			ID: "task-hist-1", TaskName: "hist", State: "pending", Status: 1, ShardID: 1,
			CreateTime: now, ExecuteTime: now,
		}); err != nil {
			return err
		}
		if _, err := bundle.SubtaskDAO.BatchInsert(txCtx, []model.Subtask{
			{ID: "sub-hist-1", TaskID: "task-hist-1", TaskName: "s1", State: "succeeded", Status: 1},
		}); err != nil {
			return err
		}
		_, err := bundle.TaskEdgeDAO.BatchInsert(txCtx, []model.TaskEdge{
			{ID: "edge-hist-1", TaskID: "task-hist-1", FromSubtaskID: "sub-hist-1", ToSubtaskID: "sub-hist-2"},
		})
		return err
	}))

	_, err := bundle.TaskDAO.SetState(ctx, "task-hist-1", "succeeded")
	require.NoError(t, err)
	mr.FastForward(10 * time.Minute)
	assert.False(t, mr.Exists(redisd.TaskKey("taskx_test", "task-hist-1")))
	assert.False(t, mr.Exists(redisd.SubtaskKey("taskx_test", "sub-hist-1")))
	assert.False(t, mr.Exists(redisd.EdgeIndexKey("taskx_test", "task-hist-1")))

	subs, err := bundle.SubtaskDAO.GetByTaskID(ctx, "task-hist-1")
	require.NoError(t, err)
	require.Len(t, subs, 1)
	assert.True(t, mr.TTL(redisd.SubtaskKey("taskx_test", "sub-hist-1")) > 0)
	assert.True(t, mr.TTL(redisd.SubtaskIndexKey("taskx_test", "task-hist-1")) > 0)

	edges, err := bundle.TaskEdgeDAO.GetByTaskID(ctx, "task-hist-1")
	require.NoError(t, err)
	require.Len(t, edges, 1)
	assert.True(t, mr.TTL(redisd.EdgeIndexKey("taskx_test", "task-hist-1")) > 0)
}

// TestCachedDAO_MultiNodeWarmup_SkipsRedundantRewarm verifies a node skips warmup when sentinel timestamp is newer than its dirty time.
func TestCachedDAO_MultiNodeWarmup_SkipsRedundantRewarm(t *testing.T) {
	_, mr, _, bundle := setupCachedEnv(t, nil)
	ctx := context.Background()

	bundle.Coordinator.MarkDirty()
	futureTS := time.Now().Add(time.Second).UnixNano()
	mr.Set(bundle.Coordinator.SentinelKey(), strconv.FormatInt(futureTS, 10))

	require.NoError(t, bundle.Coordinator.Warmup(ctx))
	assert.False(t, bundle.Coordinator.needRewarm.Load())
}

// TestCachedDAO_ConcurrentWarmupAndDegradeRace exercises concurrent CanUseCache, MarkDegraded, and Warmup under -race.
func TestCachedDAO_ConcurrentWarmupAndDegradeRace(t *testing.T) {
	_, _, _, bundle := setupCachedEnv(t, &CacheConfig{
		TerminalTTL:     time.Minute,
		DegradeCooldown: 20 * time.Millisecond,
		WarmupLockTTL:   5 * time.Second,
		WarmupBatchSize: 10,
	})
	ctx := context.Background()
	now := basic.NewFromTime(time.Now().Add(-time.Minute))

	var wg sync.WaitGroup
	for i := 0; i < 6; i++ {
		wg.Add(1)
		id := "000-race-" + strconv.Itoa(i)
		go func(tid string) {
			defer wg.Done()
			_, _ = bundle.TaskDAO.Insert(ctx, &model.Task{
				ID: tid, TaskName: "race", State: "pending", Status: 1, ShardID: 0,
				CreateTime: now, ExecuteTime: now,
			})
			_ = bundle.Coordinator.CanUseCache(ctx)
			bundle.Coordinator.MarkDirty()
			_ = bundle.Coordinator.Warmup(ctx)
		}(id)
	}
	wg.Wait()

	require.NoError(t, bundle.Coordinator.Warmup(ctx))
	todo, err := bundle.TaskDAO.GetTodoTaskByShards(ctx, []int32{0}, []string{"pending"}, basic.NewFromTime(time.Now()), 100)
	require.NoError(t, err)
	assert.Len(t, todo, 6)
}

// TestCachedDAO_BatchReadsMergedCASAndExecCheck verifies cache-hit/miss batch reads, merged CAS sync, and narrow exec check.
func TestCachedDAO_BatchReadsMergedCASAndExecCheck(t *testing.T) {
	_, mr, _, bundle := setupCachedEnv(t, nil)
	ctx := context.Background()

	_, err := bundle.SubtaskDAO.BatchInsert(ctx, []model.Subtask{
		{ID: "cs1", TaskID: "ct1", TaskName: "a", State: "pending", Input: "old", Retry: 2, RetryInterval: 5, Status: 1},
		{ID: "cs2", TaskID: "ct2", TaskName: "b", State: "pending", Input: "big-in", Output: "big-out", Retry: 4, RetryInterval: 8, Status: 1},
	})
	require.NoError(t, err)
	_, err = bundle.TaskEdgeDAO.BatchInsert(ctx, []model.TaskEdge{
		{ID: "ce1", TaskID: "ct1", FromSubtaskID: "a", ToSubtaskID: "b", EdgeType: "control"},
		{ID: "ce2", TaskID: "ct2", FromSubtaskID: "c", ToSubtaskID: "d", EdgeType: "data"},
	})
	require.NoError(t, err)

	// Evict ct2 from Redis to exercise partial cache-hit + SQL batch fallback.
	mr.Del(redisd.SubtaskIndexKey("taskx_test", "ct2"))
	mr.Del(redisd.EdgeIndexKey("taskx_test", "ct2"))

	subs, err := bundle.SubtaskDAO.GetByTaskIDs(ctx, []string{"ct1", "ct2"})
	require.NoError(t, err)
	assert.Len(t, subs, 2)
	assert.True(t, mr.Exists(redisd.SubtaskIndexKey("taskx_test", "ct2")))

	edges, err := bundle.TaskEdgeDAO.GetByTaskIDs(ctx, []string{"ct1", "ct2"})
	require.NoError(t, err)
	assert.Len(t, edges, 2)
	assert.True(t, mr.Exists(redisd.EdgeIndexKey("taskx_test", "ct2")))

	n, err := bundle.SubtaskDAO.CASWorkerStateAndInput(ctx, "cs1", "node-9", "running", `{"merged":true}`, "")
	require.NoError(t, err)
	assert.Equal(t, int64(1), n)
	assert.Equal(t, "node-9", mr.HGet(redisd.SubtaskKey("taskx_test", "cs1"), "worker"))
	assert.Equal(t, `{"merged":true}`, mr.HGet(redisd.SubtaskKey("taskx_test", "cs1"), "input"))

	check, err := bundle.SubtaskDAO.GetExecCheckByID(ctx, "cs2")
	require.NoError(t, err)
	require.NotNil(t, check)
	assert.Equal(t, int8(4), check.Retry)
	assert.Empty(t, check.Input)
}

// TestCachedDAO_CancelledTerminalZSetTTLAndGuards verifies cancelled tasks are removed from todo ZSET, receive TerminalTTL, and reject stale CAS overwrites.
func TestCachedDAO_CancelledTerminalZSetTTLAndGuards(t *testing.T) {
	_, mr, _, bundle := setupCachedEnv(t, &CacheConfig{TerminalTTL: 5 * time.Minute})
	ctx := context.Background()
	now := basic.NewFromTime(time.Now().Add(-time.Minute))

	task := &model.Task{
		ID: "task-cancel-1", RequestID: "req-cancel", TaskName: "flowCancel",
		State: "pending", Status: 1, ShardID: 3,
		CreateTime: now, ExecuteTime: now,
	}
	subs := []model.Subtask{
		{ID: "sub-cancel-1", TaskID: "task-cancel-1", TaskName: "n1", State: "pending", Status: 1},
	}

	require.NoError(t, bundle.Store.RunInTx(ctx, func(txCtx context.Context) error {
		if _, err := bundle.TaskDAO.Insert(txCtx, task); err != nil {
			return err
		}
		_, err := bundle.SubtaskDAO.BatchInsert(txCtx, subs)
		return err
	}))

	todoKey := redisd.TodoShardSetKey("taskx_test", 3)
	_, err := mr.ZScore(todoKey, "task-cancel-1")
	require.NoError(t, err, "active task must be in todo ZSET")

	// Atomic cancel transitions pending -> cancelled, removes from todo ZSET, and sets TerminalTTL.
	rows, err := bundle.TaskDAO.CASCancel(ctx, "task-cancel-1")
	require.NoError(t, err)
	assert.Equal(t, int64(1), rows)

	_, err = mr.ZScore(todoKey, "task-cancel-1")
	assert.Error(t, err, "cancelled task must be removed from todo ZSET")
	assert.Greater(t, mr.TTL(redisd.TaskKey("taskx_test", "task-cancel-1")), time.Duration(0), "cancelled task must have TerminalTTL")

	// Subsequent CASWorkerAndState / SetState must not overwrite cancelled task.
	rows, err = bundle.TaskDAO.CASWorkerAndState(ctx, "task-cancel-1", "worker-1", "running", "")
	require.NoError(t, err)
	assert.Equal(t, int64(0), rows)
	rows, err = bundle.TaskDAO.SetState(ctx, "task-cancel-1", "succeeded")
	require.NoError(t, err)
	assert.Equal(t, int64(0), rows)
	assert.Equal(t, "cancelled", mr.HGet(redisd.TaskKey("taskx_test", "task-cancel-1"), "state"))

	// Backfilling a cancelled task from SQL after eviction must not re-add it to todo ZSET.
	mr.Del(redisd.TaskKey("taskx_test", "task-cancel-1"))
	got, err := bundle.TaskDAO.GetByID(ctx, "task-cancel-1")
	require.NoError(t, err)
	require.NotNil(t, got)
	assert.Equal(t, "cancelled", got.State)
	_, err = mr.ZScore(todoKey, "task-cancel-1")
	assert.Error(t, err, "backfilling cancelled task must not re-add to todo ZSET")

	// Subtask CASCancelPending + SetCallbackToken guard must prevent overwriting cancelled subtask.
	rows, err = bundle.SubtaskDAO.CASCancelPending(ctx, "sub-cancel-1", `{"err":"task cancelled"}`)
	require.NoError(t, err)
	assert.Equal(t, int64(1), rows)

	rows, err = bundle.SubtaskDAO.SetCallbackToken(ctx, "sub-cancel-1", "tok-late")
	require.NoError(t, err)
	assert.Equal(t, int64(0), rows)
	assert.Equal(t, "cancelled", mr.HGet(redisd.SubtaskKey("taskx_test", "sub-cancel-1"), "state"))

	require.NoError(t, bundle.SubtaskDAO.SetOutputAndState(ctx, "sub-cancel-1", `{"output":"late"}`, "succeeded"))
	assert.Equal(t, "cancelled", mr.HGet(redisd.SubtaskKey("taskx_test", "sub-cancel-1"), "state"))
}

// TestCachedDAO_RedisCancelledGuardBlocksStaleWriteBack verifies write-through updates cannot overwrite a cached cancelled state.
func TestCachedDAO_RedisCancelledGuardBlocksStaleWriteBack(t *testing.T) {
	_, mr, _, bundle := setupCachedEnv(t, nil)
	ctx := context.Background()
	now := basic.NewFromTime(time.Now())

	task := &model.Task{
		ID: "task-guard-1", RequestID: "req-guard", TaskName: "flowGuard",
		State: "running", Status: 1, ShardID: 1,
		CreateTime: now, ExecuteTime: now,
	}
	subs := []model.Subtask{
		{ID: "sub-guard-pending", TaskID: "task-guard-1", TaskName: "n1", State: "pending", Status: 1},
		{ID: "sub-guard-waiting", TaskID: "task-guard-1", TaskName: "n2", State: "running", CallbackToken: "tok-1", Status: 1},
	}
	require.NoError(t, bundle.Store.RunInTx(ctx, func(txCtx context.Context) error {
		if _, err := bundle.TaskDAO.Insert(txCtx, task); err != nil {
			return err
		}
		_, err := bundle.SubtaskDAO.BatchInsert(txCtx, subs)
		return err
	}))

	// Simulate a concurrent cancel winning the Redis write before the SQL CAS write-back lands.
	mr.HSet(redisd.SubtaskKey("taskx_test", "sub-guard-pending"), "state", "cancelled")
	mr.HSet(redisd.SubtaskKey("taskx_test", "sub-guard-waiting"), "state", "cancelled")

	rows, err := bundle.SubtaskDAO.SetCallbackToken(ctx, "sub-guard-pending", "tok-late")
	require.NoError(t, err)
	assert.Equal(t, int64(1), rows)
	assert.Equal(t, "cancelled", mr.HGet(redisd.SubtaskKey("taskx_test", "sub-guard-pending"), "state"))

	rows, err = bundle.SubtaskDAO.SetWaiting(ctx, "sub-guard-waiting", "tok-1")
	require.NoError(t, err)
	assert.Equal(t, int64(1), rows)
	assert.Equal(t, "cancelled", mr.HGet(redisd.SubtaskKey("taskx_test", "sub-guard-waiting"), "state"))

	rows, err = bundle.SubtaskDAO.CASCompleteAsync(ctx, "sub-guard-waiting", "tok-1", `{"ok":true}`, "succeeded")
	require.NoError(t, err)
	assert.Equal(t, int64(1), rows)
	assert.Equal(t, "cancelled", mr.HGet(redisd.SubtaskKey("taskx_test", "sub-guard-waiting"), "state"))

	require.NoError(t, bundle.SubtaskDAO.SetOutputAndState(ctx, "sub-guard-pending", "", "skipped"))
	assert.Equal(t, "cancelled", mr.HGet(redisd.SubtaskKey("taskx_test", "sub-guard-pending"), "state"))

	rows, err = bundle.SubtaskDAO.CASWorkerAndState(ctx, "sub-guard-pending", "w1", "running", "")
	require.NoError(t, err)
	assert.Equal(t, int64(1), rows)
	assert.Equal(t, "cancelled", mr.HGet(redisd.SubtaskKey("taskx_test", "sub-guard-pending"), "state"))
}
