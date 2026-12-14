package taskx

import (
	"context"
	"math/rand"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/caiflower/common-tools/cluster"
	dbv1 "github.com/caiflower/common-tools/db/v1"
	"github.com/caiflower/common-tools/pkg/basic"
	"github.com/caiflower/common-tools/pkg/inflight"
	"github.com/caiflower/dagflow/taskx/backup"
	"github.com/caiflower/dagflow/taskx/dao/cached"
	"github.com/caiflower/dagflow/taskx/dao/redisd"
	"github.com/caiflower/dagflow/taskx/dao/sqld"
	"github.com/caiflower/dagflow/taskx/executor"
	"github.com/caiflower/dagflow/taskx/query"
	"github.com/caiflower/dagflow/taskx/types"
	gocache "github.com/patrickmn/go-cache"
	goredis "github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestBothBackend_EndToEndDispatchDegradeAndBackup verifies full DAG execution, Redis outage fallback, recovery warmup, query, and hybrid archive in StorageBackend="both" mode.
func TestBothBackend_EndToEndDispatchDegradeAndBackup(t *testing.T) {
	ctx := context.Background()

	dir := t.TempDir()
	dbClient, err := dbv1.NewDBClient(dbv1.Config{
		Dialect: "sqlite",
		Url:     filepath.Join(dir, "both_e2e.db"),
	})
	require.NoError(t, err)
	defer dbClient.Close()

	wd, err := os.Getwd()
	require.NoError(t, err)
	schemaBytes, err := os.ReadFile(filepath.Join(wd, "dao", "sqld", "ddl", "table-sqlite.sql"))
	require.NoError(t, err)
	_, err = dbClient.DB.ExecContext(ctx, string(schemaBytes))
	require.NoError(t, err)

	mr, err := miniredis.Run()
	require.NoError(t, err)
	defer mr.Close()

	gclient := goredis.NewClient(&goredis.Options{Addr: mr.Addr()})
	rc := &miniredisRedisClient{client: gclient, mr: mr}
	defer func() {
		redisd.EvictScriptExecutor(rc)
		_ = gclient.Close()
	}()

	const shardCount = 16
	tables := sqld.DefaultTableConfig()
	keyCfg := &redisd.KeyConfig{Prefix: "both_e2e", ShardCount: shardCount}
	cacheCfg := &cached.CacheConfig{
		TerminalTTL:     10 * time.Minute,
		DegradeCooldown: 100 * time.Millisecond,
		WarmupLockTTL:   5 * time.Second,
		WarmupBatchSize: 100,
	}

	bundle := cached.NewBundle(dbClient, tables, rc, keyCfg, cacheCfg)
	require.NoError(t, bundle.Coordinator.Warmup(ctx))

	taskBakDao := sqld.NewTaskBakDAOWithConfig(dbClient, tables.TaskBak)
	subtaskBakDao := sqld.NewSubtaskBakDAOWithConfig(dbClient, tables.SubtaskBak)
	edgeArchiveDao := sqld.NewTaskEdgeArchiveDAOWithConfig(dbClient, tables.TaskEdgeArchive)

	backupMgr := &backup.HybridBackupManager{
		DBClient:       dbClient,
		TaskDao:        bundle.TaskDAO,
		TaskBakDao:     taskBakDao,
		SubtaskDao:     bundle.SubtaskDAO,
		SubtaskBakDao:  subtaskBakDao,
		TaskEdgeDao:    bundle.TaskEdgeDAO,
		TaskEdgeBakDao: edgeArchiveDao,
		Tables:         tables,
		RedisClient:    rc,
		KeyPrefix:      keyCfg.Prefix,
	}
	querySvc := &query.SQLTaskQueryService{
		TaskDao:        bundle.TaskDAO,
		TaskBakDao:     taskBakDao,
		SubtaskDao:     bundle.SubtaskDAO,
		SubtaskBakDao:  subtaskBakDao,
		TaskEdgeDao:    bundle.TaskEdgeDAO,
		TaskEdgeBakDao: edgeArchiveDao,
	}

	cfg := &Config{
		RemoteCallTimeout: 3 * time.Second,
		StorageBackend:    "both",
		RedisClient:       rc,
		Tables:            tables,
		RedisKeys:         keyCfg,
		CacheConfig:       cacheCfg,
		DispatchMode:      DispatchModeSharded,
		ShardCount:        shardCount,
		DispatchWorker:    4,
		ScanBatchLimit:    500,
		BackUpConfig: BackupConfig{
			Age:       24 * time.Hour,
			BatchSize: 100,
		},
	}

	c1, c2, c3 := commonCluster(t)
	clusters := [3]*cluster.Cluster{c1, c2, c3}
	var dispatchers [3]*taskDispatcher
	var receivers [3]*taskReceiver

	for i := 0; i < 3; i++ {
		r := &taskReceiver{
			Cluster:                  clusters[i],
			TaskDao:                  bundle.TaskDAO,
			SubtaskDao:               bundle.SubtaskDAO,
			subtaskInflight:          inflight.NewInFlight(),
			taskInflight:             inflight.NewInFlight(),
			subtaskWorker:            20,
			taskWorker:               4,
			subtaskRollbackWorker:    5,
			taskQueueSize:            200,
			subtaskQueueSize:         500,
			subtaskRollbackQueueSize: 100,
			cfg:                      cfg,
		}
		d := &taskDispatcher{
			Cluster:                clusters[i],
			TaskDao:                bundle.TaskDAO,
			TaskBakDao:             taskBakDao,
			SubtaskDao:             bundle.SubtaskDAO,
			SubtaskBakDao:          subtaskBakDao,
			TaskEdgeDao:            bundle.TaskEdgeDAO,
			DBClient:               dbClient,
			BackupManager:          backupMgr,
			TaskReceiver:           r,
			cfg:                    cfg,
			delayQueue:             basic.NewDelayQueue(),
			randSource:             rand.New(rand.NewSource(time.Now().UnixNano() + int64(i))),
			allocateWorkerInflight: inflight.NewInFlight(),
			taskCache:              gocache.New(30*time.Second, 60*time.Second),
			cacheCoordinator:       bundle.Coordinator,
		}
		r.TaskDispatcher = d
		dispatchers[i] = d
		receivers[i] = r

		require.NoError(t, r.Start())
		require.NoError(t, clusters[i].AddJobTracker(cluster.NewDefaultJobTracker(1, d)))
		require.NoError(t, clusters[i].Start())
	}
	defer func() {
		for i := 0; i < 3; i++ {
			clusters[i].Close()
			dispatchers[i].shutdown(true)
			receivers[i].Close()
		}
	}()

	require.Eventually(t, func() bool {
		return clusters[0].IsReady() && clusters[1].IsReady() && clusters[2].IsReady()
	}, 10*time.Second, 100*time.Millisecond)

	const flowName = "both_e2e_flow"
	stepA := executor.NewLocalExecutor(func(_ context.Context, _ map[string]any) (map[string]any, error) {
		return map[string]any{"a": "ok"}, nil
	})
	stepB := executor.NewLocalExecutor(func(_ context.Context, _ map[string]any) (map[string]any, error) {
		return map[string]any{"b": "ok"}, nil
	})
	registerProvider(flowName, "step_a", stepA)
	registerProvider(flowName, "step_b", stepB)

	// 1. Normal "both" mode execution: A -> B.
	buildDAG := func(reqID string) *Task {
		task := NewTask(flowName)
		task.SetRequestID(reqID).SetUrgent()
		a := NewSubtask("step_a", stepA).SetInput(map[string]any{"v": 1})
		b := NewSubtask("step_b", stepB).SetInput(map[string]any{"v": 2})
		require.NoError(t, task.AddSubtask(a))
		require.NoError(t, task.AddSubtask(b))
		require.NoError(t, task.AddEdge(a, b))
		return task
	}

	t1 := buildDAG("both-req-1")
	require.NoError(t, dispatchers[0].SubmitTask(ctx, t1))
	t1ID := t1.GetID()

	require.Eventually(t, func() bool {
		got, err := bundle.TaskDAO.GetByID(ctx, t1ID)
		return err == nil && got != nil && got.State == string(types.TaskSucceeded)
	}, 10*time.Second, 100*time.Millisecond)

	// Verify Redis has TerminalTTL set on completed task bundle and SQLQueryService reads it cleanly.
	assert.True(t, mr.TTL(redisd.TaskKey(keyCfg.Prefix, t1ID)) > 0)
	details, err := querySvc.GetTasks(ctx, []string{t1ID})
	require.NoError(t, err)
	require.Len(t, details, 1)
	assert.Equal(t, string(types.TaskSucceeded), details[0].Task.State)
	assert.Len(t, details[0].Subtasks, 2)
	assert.Len(t, details[0].Edges, 1)

	// 2. Simulate Redis outage: submit & execute t2 via automatic SQL fallback.
	mr.SetError("ERR simulated redis outage")
	t2 := buildDAG("both-req-2")
	require.NoError(t, dispatchers[0].SubmitTask(ctx, t2))
	t2ID := t2.GetID()

	require.Eventually(t, func() bool {
		got, err := bundle.TaskDAO.GetByID(ctx, t2ID)
		return err == nil && got != nil && got.State == string(types.TaskSucceeded)
	}, 10*time.Second, 100*time.Millisecond)

	// 3. Restore Redis and verify recovery re-warmup restores sentinel key.
	mr.SetError("")
	mr.FlushAll()
	time.Sleep(150 * time.Millisecond)
	_ = bundle.Coordinator.CanUseCache(ctx)
	require.Eventually(t, func() bool {
		return mr.Exists(bundle.Coordinator.SentinelKey())
	}, 5*time.Second, 50*time.Millisecond)

	// 4. Archive completed tasks via HybridBackupManager and verify SQL archive + Redis cleanup + fallback query.
	// Backdate create_time in SQL so t1 qualifies for archival.
	oldTime := basic.NewFromTime(time.Now().Add(-48 * time.Hour)).DBString()
	_, err = dbClient.DB.NewUpdate().Table(tables.Task).Set("create_time = ?", oldTime).Where("id = ?", t1ID).Exec(ctx)
	require.NoError(t, err)
	require.NoError(t, bundle.Coordinator.SyncTask(ctx, t1ID))
	assert.True(t, mr.Exists(redisd.TaskKey(keyCfg.Prefix, t1ID)))

	archived, err := backupMgr.BackupTasks(ctx, types.BackupConfig{Age: 24 * time.Hour, BatchSize: 10})
	require.NoError(t, err)
	assert.Equal(t, 1, archived)
	assert.False(t, mr.Exists(redisd.TaskKey(keyCfg.Prefix, t1ID)))

	// SQLTaskQueryService still serves t1 from SQL archive tables after main table + Redis deletion.
	archivedDetails, err := querySvc.GetTasks(ctx, []string{t1ID})
	require.NoError(t, err)
	require.Len(t, archivedDetails, 1)
	assert.Equal(t, t1ID, archivedDetails[0].Task.ID)
	assert.Len(t, archivedDetails[0].Subtasks, 2)
	assert.Len(t, archivedDetails[0].Edges, 1)
}
