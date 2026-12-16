package tests

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	dbv1 "github.com/caiflower/common-tools/db/v1"
	"github.com/caiflower/common-tools/pkg/basic"
	v2 "github.com/caiflower/common-tools/redis/v2"
	"github.com/caiflower/dagflow/internal/config"
	grpctransport "github.com/caiflower/dagflow/internal/transport/grpc"
	"github.com/caiflower/dagflow/internal/dao"
	"github.com/caiflower/dagflow/internal/dao/model"
	pb "github.com/caiflower/dagflow/api/proto/dagflow"
	"github.com/caiflower/dagflow/internal/service"
	"github.com/caiflower/dagflow/taskx/backup"
	"github.com/caiflower/dagflow/taskx/dao/cached"
	taskxModel "github.com/caiflower/dagflow/taskx/dao/model"
	"github.com/caiflower/dagflow/taskx/dao/redisd"
	"github.com/caiflower/dagflow/taskx/dao/sqld"
	"github.com/caiflower/dagflow/taskx/query"
	"github.com/caiflower/dagflow/taskx/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func setupBothModeTestInfra(t *testing.T, tablePrefix string, storageCfg config.StorageConfig, shardCount int) (
	*dbv1.Client,
	*miniredis.Miniredis,
	v2.RedisClient,
	*sqld.TableConfig,
	*redisd.KeyConfig,
	*cached.Bundle,
) {
	t.Helper()
	ctx := context.Background()

	dbPath := filepath.Join(t.TempDir(), "both_integration.db")
	dbClient, err := dbv1.NewDBClient(dbv1.Config{
		Name:    "dagflow-both-test",
		Dialect: "sqlite",
		Url:     fmt.Sprintf("file:%s?cache=shared&_fk=1&mode=rwc&_journal_mode=WAL", dbPath),
		MaxOpen: 1,
		MaxIdle: 1,
	})
	require.NoError(t, err)
	t.Cleanup(dbClient.Close)

	tables := (config.TablesConfig{Prefix: tablePrefix}).TaskxTables()
	specs := []struct {
		model interface{}
		name  string
	}{
		{(*taskxModel.Task)(nil), tables.Task},
		{(*taskxModel.Subtask)(nil), tables.Subtask},
		{(*taskxModel.TaskEdge)(nil), tables.TaskEdge},
		{(*taskxModel.TaskBak)(nil), tables.TaskBak},
		{(*taskxModel.SubtaskBak)(nil), tables.SubtaskBak},
		{(*taskxModel.TaskEdgeArchive)(nil), tables.TaskEdgeArchive},
	}
	for _, s := range specs {
		_, err := dbClient.DB.NewCreateTable().Model(s.model).ModelTableExpr(s.name).IfNotExists().Exec(ctx)
		require.NoError(t, err)
	}

	mr := miniredis.RunT(t)
	redisClient, err := v2.NewRedisClient(v2.Config{
		Name:  "dagflow-both-redis",
		Addrs: []string{mr.Addr()},
	})
	require.NoError(t, err)
	t.Cleanup(func() {
		redisd.EvictScriptExecutor(redisClient)
		redisClient.Close()
	})

	keyCfg := storageCfg.TaskxRedisKeys(shardCount)
	cacheCfg := storageCfg.TaskxCacheConfig()
	bundle := cached.NewBundle(dbClient, tables, redisClient, keyCfg, cacheCfg)
	return dbClient, mr, redisClient, tables, keyCfg, bundle
}

// TestStorageBoth_FullLifecycleWithQueryAndHybridBackup verifies Write-Through persistence, Redis Lua cache, terminal TTL, retry persist, hybrid backup, and archive query fallback with prefixed tables.
func TestStorageBoth_FullLifecycleWithQueryAndHybridBackup(t *testing.T) {
	ctx := context.Background()
	storageCfg := config.StorageConfig{
		Backend:         "both",
		RedisKeyPrefix:  "dagflow_both",
		TerminalTTL:     15 * time.Minute,
		DegradeCooldown: 100 * time.Millisecond,
		WarmupLockTTL:   5 * time.Second,
		WarmupBatchSize: 100,
	}

	dbClient, mr, redisClient, tables, keyCfg, bundle := setupBothModeTestInfra(t, "both_", storageCfg, 16)
	require.NoError(t, bundle.Coordinator.Warmup(ctx))

	taskBakDAO := sqld.NewTaskBakDAOWithConfig(dbClient, tables.TaskBak)
	subtaskBakDAO := sqld.NewSubtaskBakDAOWithConfig(dbClient, tables.SubtaskBak)
	edgeArchiveDAO := sqld.NewTaskEdgeArchiveDAOWithConfig(dbClient, tables.TaskEdgeArchive)

	querySvc := &query.DefaultTaskQueryService{
		TaskDao:       bundle.TaskDAO,
		TaskBakDao:    taskBakDAO,
		SubtaskDao:    bundle.SubtaskDAO,
		SubtaskBakDao: subtaskBakDAO,
	}
	backupMgr := &backup.HybridBackupManager{
		DBClient:       dbClient,
		TaskDao:        bundle.TaskDAO,
		TaskBakDao:     taskBakDAO,
		SubtaskDao:     bundle.SubtaskDAO,
		SubtaskBakDao:  subtaskBakDAO,
		TaskEdgeDao:    bundle.TaskEdgeDAO,
		TaskEdgeBakDao: edgeArchiveDAO,
		Tables:         tables,
		RedisClient:    redisClient,
		KeyPrefix:      keyCfg.Prefix,
	}

	oldTime := basic.NewFromTime(time.Now().Add(-48 * time.Hour))

	// 1. Submit DAG atomically via cachedStore.RunInTx.
	require.NoError(t, bundle.Store.RunInTx(ctx, func(txCtx context.Context) error {
		if _, err := bundle.TaskDAO.Insert(txCtx, &taskxModel.Task{
			ID: "both-t-1", RequestID: "req-both-1", TaskName: "demo_flow",
			State: "pending", Worker: "", Status: 1, ShardID: 3,
			CreateTime: oldTime, ExecuteTime: oldTime,
		}); err != nil {
			return err
		}
		if _, err := bundle.SubtaskDAO.BatchInsert(txCtx, []taskxModel.Subtask{
			{ID: "both-s-1", TaskID: "both-t-1", TaskName: "step1", State: "pending", Worker: "", Status: 1},
			{ID: "both-s-2", TaskID: "both-t-1", TaskName: "step2", State: "pending", Worker: "", Status: 1},
		}); err != nil {
			return err
		}
		_, err := bundle.TaskEdgeDAO.BatchInsert(txCtx, []taskxModel.TaskEdge{
			{ID: "both-e-1", TaskID: "both-t-1", FromSubtaskID: "both-s-1", ToSubtaskID: "both-s-2"},
		})
		return err
	}))

	// 2. Verify rolled-back transaction leaves zero dirty keys in Redis.
	err := bundle.Store.RunInTx(ctx, func(txCtx context.Context) error {
		if _, err := bundle.TaskDAO.Insert(txCtx, &taskxModel.Task{
			ID: "both-t-rollback", TaskName: "rb_flow", State: "pending", Status: 1, ShardID: 3,
			CreateTime: oldTime, ExecuteTime: oldTime,
		}); err != nil {
			return err
		}
		return errors.New("intentional rollback")
	})
	require.Error(t, err)
	assert.False(t, mr.Exists(redisd.TaskKey(keyCfg.Prefix, "both-t-rollback")))

	// 3. Scan todo from Redis shard ZSET, CAS claim, execute subtasks, and transition to failed -> retry -> succeeded.
	todo, err := bundle.TaskDAO.GetTodoTaskByShards(ctx, []int32{3}, []string{"pending"}, basic.NewFromTime(time.Now()), 10)
	require.NoError(t, err)
	require.Len(t, todo, 1)
	assert.Equal(t, "both-t-1", todo[0].ID)

	claimed, err := bundle.TaskDAO.CASWorkerAndState(ctx, "both-t-1", "node-1", "running", "")
	require.NoError(t, err)
	assert.Equal(t, int64(1), claimed)

	require.NoError(t, bundle.SubtaskDAO.SetOutputAndState(ctx, "both-s-1", `{"step":1}`, "succeeded"))
	require.NoError(t, bundle.SubtaskDAO.SetOutputAndState(ctx, "both-s-2", `{"err":"boom"}`, "failed"))
	_, err = bundle.TaskDAO.SetState(ctx, "both-t-1", "failed")
	require.NoError(t, err)
	assert.True(t, mr.TTL(redisd.TaskKey(keyCfg.Prefix, "both-t-1")) > 0)
	assert.True(t, mr.TTL(redisd.SubtaskKey(keyCfg.Prefix, "both-s-1")) > 0)

	// Retry clears TTL via PERSIST and re-adds to shard ZSET.
	_, err = bundle.TaskDAO.SetState(ctx, "both-t-1", "pending")
	require.NoError(t, err)
	assert.Equal(t, time.Duration(0), mr.TTL(redisd.TaskKey(keyCfg.Prefix, "both-t-1")))

	require.NoError(t, bundle.SubtaskDAO.SetOutputAndState(ctx, "both-s-2", `{"step":2}`, "succeeded"))
	_, err = bundle.TaskDAO.SetState(ctx, "both-t-1", "succeeded")
	require.NoError(t, err)
	assert.True(t, mr.TTL(redisd.TaskKey(keyCfg.Prefix, "both-t-1")) > 0)

	// Query active completed task via DefaultTaskQueryService.
	details, err := querySvc.GetTasks(ctx, []string{"both-t-1"})
	require.NoError(t, err)
	require.Len(t, details, 1)
	assert.Equal(t, "succeeded", details[0].Task.State)
	assert.Len(t, details[0].Subtasks, 2)

	// 4. Archive via HybridBackupManager: SQL moves to prefixed archive tables, Redis keys deleted, QueryService falls back to archive.
	archivedCount, err := backupMgr.BackupTasks(ctx, types.BackupConfig{Age: 24 * time.Hour, BatchSize: 10})
	require.NoError(t, err)
	assert.Equal(t, 1, archivedCount)
	assert.False(t, mr.Exists(redisd.TaskKey(keyCfg.Prefix, "both-t-1")))
	assert.False(t, mr.Exists(redisd.SubtaskKey(keyCfg.Prefix, "both-s-1")))
	assert.False(t, mr.Exists(redisd.EdgeIndexKey(keyCfg.Prefix, "both-t-1")))

	archivedDetails, err := querySvc.GetTasks(ctx, []string{"both-t-1"})
	require.NoError(t, err)
	require.Len(t, archivedDetails, 1)
	assert.Equal(t, "both-t-1", archivedDetails[0].Task.ID)
	assert.Len(t, archivedDetails[0].Subtasks, 2)
}

// TestStorageBoth_RedisOutageDegradeAndWarmupRecovery verifies seamless SQL fallback during Redis outages and automatic re-warmup upon recovery.
func TestStorageBoth_RedisOutageDegradeAndWarmupRecovery(t *testing.T) {
	ctx := context.Background()
	storageCfg := config.StorageConfig{
		Backend:         "both",
		RedisKeyPrefix:  "dagflow_degrade",
		TerminalTTL:     10 * time.Minute,
		DegradeCooldown: 100 * time.Millisecond,
		WarmupLockTTL:   5 * time.Second,
		WarmupBatchSize: 50,
	}

	_, mr, _, _, keyCfg, bundle := setupBothModeTestInfra(t, "deg_", storageCfg, 8)
	require.NoError(t, bundle.Coordinator.Warmup(ctx))

	now := basic.NewFromTime(time.Now().Add(-time.Minute))

	// Insert task-1 while Redis is healthy.
	_, err := bundle.TaskDAO.Insert(ctx, &taskxModel.Task{
		ID: "deg-t-1", TaskName: "f1", State: "pending", Status: 1, ShardID: 1,
		CreateTime: now, ExecuteTime: now,
	})
	require.NoError(t, err)
	assert.True(t, mr.Exists(redisd.TaskKey(keyCfg.Prefix, "deg-t-1")))

	// Trigger Redis outage: writes and todo scans must succeed via SQL fallback.
	mr.SetError("ERR redis unavailable")
	_, err = bundle.TaskDAO.Insert(ctx, &taskxModel.Task{
		ID: "deg-t-2", TaskName: "f2", State: "pending", Status: 1, ShardID: 1,
		CreateTime: now, ExecuteTime: now,
	})
	require.NoError(t, err)
	assert.True(t, bundle.Coordinator.IsDegraded())

	todoDuringOutage, err := bundle.TaskDAO.GetTodoTaskByShards(ctx, []int32{1}, []string{"pending"}, basic.NewFromTime(time.Now()), 10)
	require.NoError(t, err)
	assert.Len(t, todoDuringOutage, 2)

	// Simulate Redis restart (empty cache) + restore connectivity.
	mr.SetError("")
	mr.FlushAll()
	time.Sleep(150 * time.Millisecond)

	// Trigger recovery probe and wait for async re-warmup to reload both active tasks.
	_ = bundle.Coordinator.CanUseCache(ctx)
	require.Eventually(t, func() bool {
		return mr.Exists(bundle.Coordinator.SentinelKey()) &&
			mr.Exists(redisd.TaskKey(keyCfg.Prefix, "deg-t-1")) &&
			mr.Exists(redisd.TaskKey(keyCfg.Prefix, "deg-t-2"))
	}, 3*time.Second, 25*time.Millisecond)

	todoAfterRecovery, err := bundle.TaskDAO.GetTodoTaskByShards(ctx, []int32{1}, []string{"pending"}, basic.NewFromTime(time.Now()), 10)
	require.NoError(t, err)
	assert.Len(t, todoAfterRecovery, 2)
}

// TestStorageBoth_ExecutionGrpcGetAndList verifies ExecutionGrpcService Get and List under storage both mode,
// covering both active cached tasks and archived SQL fallback tasks.
func TestStorageBoth_ExecutionGrpcGetAndList(t *testing.T) {
	service.ResetExecutionCaches()
	defer service.ResetExecutionCaches()

	ctx := context.Background()
	storageCfg := config.StorageConfig{
		Backend:         "both",
		RedisKeyPrefix:  "dagflow_both_grpc",
		TerminalTTL:     15 * time.Minute,
		DegradeCooldown: 100 * time.Millisecond,
		WarmupLockTTL:   5 * time.Second,
		WarmupBatchSize: 100,
	}

	dbClient, _, _, tables, _, bundle := setupBothModeTestInfra(t, "bothgrpc_", storageCfg, 16)
	require.NoError(t, bundle.Coordinator.Warmup(ctx))

	// Create flow and execution_record tables in the isolated test DB.
	_, err := dbClient.DB.NewCreateTable().Model((*model.Flow)(nil)).ModelTableExpr("flow").IfNotExists().Exec(ctx)
	require.NoError(t, err)
	_, err = dbClient.DB.NewCreateTable().Model((*model.ExecutionRecord)(nil)).ModelTableExpr("execution_record").IfNotExists().Exec(ctx)
	require.NoError(t, err)

	flowDAO := dao.NewFlowDAO(dbClient, "flow")
	execRecDAO := dao.NewExecutionRecordDAO(dbClient, "execution_record")

	now := time.Now()
	_, err = flowDAO.Insert(ctx, &model.Flow{
		ID:         "flow-both-1",
		Name:       "Both Mode Flow",
		NodesJSON:  `[{"id":"start","name":"Start","type":"start"},{"id":"n1","name":"Step1","type":"task","protocol":"local"},{"id":"end","name":"End","type":"end"}]`,
		EdgesJSON:  `[{"id":"e1","source":"start","target":"n1","type":"control"},{"id":"e2","source":"n1","target":"end","type":"control"}]`,
		Version:    1,
		Status:     1,
		CreateTime: basic.NewFromTime(now),
		UpdateTime: basic.NewFromTime(now),
	})
	require.NoError(t, err)

	// Active task stored in cached DAO (Redis + SQL).
	_, err = bundle.TaskDAO.Insert(ctx, &taskxModel.Task{
		ID: "task-both-active", TaskName: "Both Mode Flow", State: string(types.TaskRunning),
		Status: 1, ShardID: 1, CreateTime: basic.NewFromTime(now), ExecuteTime: basic.NewFromTime(now),
	})
	require.NoError(t, err)
	_, err = bundle.SubtaskDAO.BatchInsert(ctx, []taskxModel.Subtask{{
		ID: "st-both-1", TaskID: "task-both-active", TaskName: "n1", State: string(types.TaskRunning), Status: 1,
	}})
	require.NoError(t, err)
	require.NoError(t, execRecDAO.Insert(ctx, &model.ExecutionRecord{
		ID: "exec-both-active", FlowID: "flow-both-1", FlowName: "Both Mode Flow", TaskID: "task-both-active", CreatedAt: now,
	}))

	// Archived task stored only in SQL archive tables.
	taskBakDAO := sqld.NewTaskBakDAOWithConfig(dbClient, tables.TaskBak)
	subtaskBakDAO := sqld.NewSubtaskBakDAOWithConfig(dbClient, tables.SubtaskBak)
	_, err = taskBakDAO.BatchInsert(ctx, []taskxModel.TaskBak{{
		ID: "task-both-archived", TaskName: "Both Mode Flow", State: string(types.TaskSucceeded),
		Status: 1, LastRunTime: basic.NewFromTime(now),
	}})
	require.NoError(t, err)
	_, err = subtaskBakDAO.BatchInsert(ctx, []taskxModel.SubtaskBak{{
		ID: "st-both-arch-1", TaskID: "task-both-archived", TaskName: "n1", State: string(types.TaskSucceeded), Status: 1,
	}})
	require.NoError(t, err)
	require.NoError(t, execRecDAO.Insert(ctx, &model.ExecutionRecord{
		ID: "exec-both-archived", FlowID: "flow-both-1", FlowName: "Both Mode Flow", TaskID: "task-both-archived", CreatedAt: now.Add(-time.Minute),
	}))

	querySvc := &query.DefaultTaskQueryService{
		TaskDao:       bundle.TaskDAO,
		TaskBakDao:    taskBakDAO,
		SubtaskDao:    bundle.SubtaskDAO,
		SubtaskBakDao: subtaskBakDAO,
	}
	execSvc := &service.ExecutionService{
		FlowDAO:            flowDAO,
		ExecutionRecordDAO: execRecDAO,
		TaskQuery:          querySvc,
	}
	grpcSvc := grpctransport.NewExecutionGrpcService(execSvc)

	// Verify Get on active task and archived task.
	activeResp, err := grpcSvc.Get(ctx, &pb.GetExecutionRequest{Id: "exec-both-active"})
	require.NoError(t, err)
	assert.Equal(t, "running", activeResp.Execution.State)
	assert.Len(t, activeResp.Execution.Nodes, 3)

	archResp, err := grpcSvc.Get(ctx, &pb.GetExecutionRequest{Id: "exec-both-archived"})
	require.NoError(t, err)
	assert.Equal(t, "succeeded", archResp.Execution.State)
	assert.Len(t, archResp.Execution.Nodes, 3)

	// Verify List returns both active and archived executions via GetTaskSummaries.
	listResp, err := grpcSvc.List(ctx, &pb.ListExecutionRequest{Page: 1, PageSize: 10, FlowId: "flow-both-1"})
	require.NoError(t, err)
	assert.Equal(t, int32(2), listResp.Total)
	require.Len(t, listResp.Items, 2)
	assert.Equal(t, "running", listResp.Items[0].State)
	assert.Equal(t, "succeeded", listResp.Items[1].State)
}
