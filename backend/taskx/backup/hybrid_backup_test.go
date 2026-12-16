package backup

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	dbv1 "github.com/caiflower/common-tools/db/v1"
	"github.com/caiflower/common-tools/pkg/basic"
	"github.com/caiflower/common-tools/pkg/bean"
	v2 "github.com/caiflower/common-tools/redis/v2"
	"github.com/caiflower/dagflow/taskx/dao/cached"
	"github.com/caiflower/dagflow/taskx/dao/model"
	"github.com/caiflower/dagflow/taskx/dao/redisd"
	"github.com/caiflower/dagflow/taskx/dao/sqld"
	"github.com/caiflower/dagflow/taskx/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func setupHybridBackupDB(t *testing.T, tables *sqld.TableConfig) *dbv1.Client {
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
	schemaBytes, err := os.ReadFile(filepath.Join(wd, "..", "dao", "sqld", "ddl", "table-sqlite.sql"))
	require.NoError(t, err)
	_, err = dbClient.DB.ExecContext(context.Background(), string(schemaBytes))
	require.NoError(t, err)

	norm := tables.Normalize()
	def := sqld.DefaultTableConfig()
	pairs := [][2]string{
		{def.Task, norm.Task},
		{def.Subtask, norm.Subtask},
		{def.TaskEdge, norm.TaskEdge},
		{def.TaskBak, norm.TaskBak},
		{def.SubtaskBak, norm.SubtaskBak},
		{def.TaskEdgeArchive, norm.TaskEdgeArchive},
	}
	for _, p := range pairs {
		if p[0] != p[1] {
			_, err := dbClient.DB.ExecContext(context.Background(), "CREATE TABLE "+p[1]+" AS SELECT * FROM "+p[0]+" WHERE 0")
			require.NoError(t, err)
		}
	}
	return dbClient
}

// TestHybridBackupManager_ArchivesSQLAndCleansRedis verifies archived tasks are moved to SQL bak tables and deleted from Redis.
func TestHybridBackupManager_ArchivesSQLAndCleansRedis(t *testing.T) {
	tables := sqld.DefaultTableConfig()
	dbClient := setupHybridBackupDB(t, tables)

	mr := miniredis.RunT(t)
	redisClient, err := v2.NewRedisClient(v2.Config{Addrs: []string{mr.Addr()}})
	require.NoError(t, err)
	defer func() {
		redisd.EvictScriptExecutor(redisClient)
		redisClient.Close()
	}()

	keyCfg := &redisd.KeyConfig{Prefix: "taskx_hybrid", ShardCount: 16}
	bundle := cached.NewBundle(dbClient, tables, redisClient, keyCfg, nil)

	ctx := context.Background()
	oldTime := basic.NewFromTime(time.Now().Add(-48 * time.Hour))
	recentTime := basic.NewFromTime(time.Now().Add(-time.Minute))

	require.NoError(t, bundle.Store.RunInTx(ctx, func(txCtx context.Context) error {
		if _, err := bundle.TaskDAO.Insert(txCtx, &model.Task{
			ID: "task-old-1", TaskName: "oldFlow", State: "succeeded", Status: 1, ShardID: 1,
			CreateTime: oldTime, ExecuteTime: oldTime,
		}); err != nil {
			return err
		}
		if _, err := bundle.SubtaskDAO.BatchInsert(txCtx, []model.Subtask{
			{ID: "sub-old-1", TaskID: "task-old-1", TaskName: "s1", State: "succeeded", Status: 1},
		}); err != nil {
			return err
		}
		if _, err := bundle.TaskEdgeDAO.BatchInsert(txCtx, []model.TaskEdge{
			{ID: "edge-old-1", TaskID: "task-old-1", FromSubtaskID: "sub-old-1", ToSubtaskID: "sub-old-2"},
		}); err != nil {
			return err
		}
		_, err := bundle.TaskDAO.Insert(txCtx, &model.Task{
			ID: "task-recent-1", TaskName: "recentFlow", State: "pending", Status: 1, ShardID: 1,
			CreateTime: recentTime, ExecuteTime: recentTime,
		})
		return err
	}))

	mgr := &HybridBackupManager{
		DBClient:       dbClient,
		TaskDao:        bundle.TaskDAO,
		TaskBakDao:     sqld.NewTaskBakDAOWithConfig(dbClient, tables.TaskBak),
		SubtaskDao:     bundle.SubtaskDAO,
		SubtaskBakDao:  sqld.NewSubtaskBakDAOWithConfig(dbClient, tables.SubtaskBak),
		TaskEdgeDao:    bundle.TaskEdgeDAO,
		TaskEdgeBakDao: sqld.NewTaskEdgeArchiveDAOWithConfig(dbClient, tables.TaskEdgeArchive),
		Tables:         tables,
		RedisClient:    redisClient,
		KeyPrefix:      keyCfg.Prefix,
	}

	n, err := mgr.BackupTasks(ctx, types.BackupConfig{Age: 24 * time.Hour, BatchSize: 10})
	require.NoError(t, err)
	assert.Equal(t, 1, n)

	bakTask, err := mgr.TaskBakDao.GetByID(ctx, "task-old-1")
	require.NoError(t, err)
	require.NotNil(t, bakTask)
	assert.False(t, mr.Exists(redisd.TaskKey(keyCfg.Prefix, "task-old-1")))
	assert.False(t, mr.Exists(redisd.SubtaskKey(keyCfg.Prefix, "sub-old-1")))
	assert.False(t, mr.Exists(redisd.EdgeIndexKey(keyCfg.Prefix, "task-old-1")))

	assert.True(t, mr.Exists(redisd.TaskKey(keyCfg.Prefix, "task-recent-1")))
	recent, err := bundle.TaskDAO.GetByID(ctx, "task-recent-1")
	require.NoError(t, err)
	require.NotNil(t, recent)
}

// TestHybridBackupManager_ZeroEdgesCustomPrefixAndManySubtasks verifies empty edge slices, table prefix, and >100 subtasks archiving.
func TestHybridBackupManager_ZeroEdgesCustomPrefixAndManySubtasks(t *testing.T) {
	tables := (&sqld.TableConfig{Prefix: "pfx_"}).Normalize()
	dbClient := setupHybridBackupDB(t, tables)

	mr := miniredis.RunT(t)
	redisClient, err := v2.NewRedisClient(v2.Config{Addrs: []string{mr.Addr()}})
	require.NoError(t, err)
	defer func() {
		redisd.EvictScriptExecutor(redisClient)
		redisClient.Close()
	}()

	keyCfg := &redisd.KeyConfig{Prefix: "taskx_pfx", ShardCount: 8}
	bundle := cached.NewBundle(dbClient, tables, redisClient, keyCfg, nil)

	ctx := context.Background()
	oldTime := basic.NewFromTime(time.Now().Add(-48 * time.Hour))

	subs := make([]model.Subtask, 115)
	for i := range subs {
		subs[i] = model.Subtask{
			ID: fmt.Sprintf("sub-many-%03d", i), TaskID: "task-many-1",
			TaskName: "s", State: "succeeded", Status: 1,
		}
	}
	require.NoError(t, bundle.Store.RunInTx(ctx, func(txCtx context.Context) error {
		if _, err := bundle.TaskDAO.Insert(txCtx, &model.Task{
			ID: "task-many-1", TaskName: "manyFlow", State: "succeeded", Status: 1, ShardID: 0,
			CreateTime: oldTime, ExecuteTime: oldTime,
		}); err != nil {
			return err
		}
		_, err := bundle.SubtaskDAO.BatchInsert(txCtx, subs)
		return err
	}))

	subBakDAO := sqld.NewSubtaskBakDAOWithConfig(dbClient, tables.SubtaskBak)
	mgr := &HybridBackupManager{
		DBClient:       dbClient,
		TaskDao:        bundle.TaskDAO,
		TaskBakDao:     sqld.NewTaskBakDAOWithConfig(dbClient, tables.TaskBak),
		SubtaskDao:     bundle.SubtaskDAO,
		SubtaskBakDao:  subBakDAO,
		TaskEdgeDao:    bundle.TaskEdgeDAO,
		TaskEdgeBakDao: sqld.NewTaskEdgeArchiveDAOWithConfig(dbClient, tables.TaskEdgeArchive),
		Tables:         tables,
		RedisClient:    redisClient,
		KeyPrefix:      keyCfg.Prefix,
	}

	n, err := mgr.BackupTasks(ctx, types.BackupConfig{Age: 24 * time.Hour, BatchSize: 10})
	require.NoError(t, err)
	assert.Equal(t, 1, n)

	// All 115 subtasks must be archived without truncation at 100.
	archivedSubs, err := subBakDAO.GetByTaskID(ctx, "task-many-1")
	require.NoError(t, err)
	assert.Len(t, archivedSubs, 115)
	assert.False(t, mr.Exists(redisd.TaskKey(keyCfg.Prefix, "task-many-1")))
}

// TestHybridBackupManager_BeanIocAutowiring verifies bean.Ioc() injects all autowired fields on HybridBackupManager.
func TestHybridBackupManager_BeanIocAutowiring(t *testing.T) {
	tables := sqld.DefaultTableConfig()
	dbClient := setupHybridBackupDB(t, tables)

	mr := miniredis.RunT(t)
	redisClient, err := v2.NewRedisClient(v2.Config{Addrs: []string{mr.Addr()}})
	require.NoError(t, err)
	defer func() {
		redisd.EvictScriptExecutor(redisClient)
		redisClient.Close()
	}()

	keyCfg := &redisd.KeyConfig{Prefix: "taskx_ioc", ShardCount: 8}
	bundle := cached.NewBundle(dbClient, tables, redisClient, keyCfg, nil)

	mgr := &HybridBackupManager{
		Tables:      tables,
		RedisClient: redisClient,
		KeyPrefix:   keyCfg.Prefix,
	}

	bean.AddBean(dbClient)
	bean.AddBean(bundle.TaskDAO)
	bean.AddBean(sqld.NewTaskBakDAOWithConfig(dbClient, tables.TaskBak))
	bean.AddBean(bundle.SubtaskDAO)
	bean.AddBean(sqld.NewSubtaskBakDAOWithConfig(dbClient, tables.SubtaskBak))
	bean.AddBean(bundle.TaskEdgeDAO)
	bean.AddBean(sqld.NewTaskEdgeArchiveDAOWithConfig(dbClient, tables.TaskEdgeArchive))
	bean.AddBean(mgr)
	bean.Ioc()

	require.NotNil(t, mgr.DBClient)
	require.NotNil(t, mgr.TaskDao)
	require.NotNil(t, mgr.TaskBakDao)
	require.NotNil(t, mgr.SubtaskDao)
	require.NotNil(t, mgr.SubtaskBakDao)
	require.NotNil(t, mgr.TaskEdgeDao)
	require.NotNil(t, mgr.TaskEdgeBakDao)

	n, err := mgr.BackupTasks(context.Background(), types.BackupConfig{Age: time.Hour, BatchSize: 10})
	require.NoError(t, err)
	assert.Equal(t, 0, n)
}
