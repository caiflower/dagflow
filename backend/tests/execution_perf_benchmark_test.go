package tests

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
	"github.com/caiflower/dagflow/constants"
	"github.com/caiflower/dagflow/internal/converter"
	"github.com/caiflower/dagflow/internal/dao"
	"github.com/caiflower/dagflow/internal/dao/model"
	"github.com/caiflower/dagflow/internal/service"
	"github.com/caiflower/dagflow/taskx/dao/cached"
	taskxModel "github.com/caiflower/dagflow/taskx/dao/model"
	"github.com/caiflower/dagflow/taskx/dao/redisd"
	"github.com/caiflower/dagflow/taskx/dao/sqld"
	"github.com/caiflower/dagflow/taskx/query"
	"github.com/caiflower/dagflow/taskx/types"
)

type benchBothEnv struct {
	flowDAO    *dao.FlowDAO
	execRecDAO *dao.ExecutionRecordDAO
	bundle     *cached.Bundle
	querySvc   *query.DefaultTaskQueryService
	execSvc    *service.ExecutionService
	flowID     string
	runningID  string
	doneID     string
}

func setupBothBenchEnv(b *testing.B, listCount int) *benchBothEnv {
	b.Helper()
	service.ResetExecutionCaches()
	b.Cleanup(service.ResetExecutionCaches)

	ctx := context.Background()
	dbPath := filepath.Join(b.TempDir(), "bench_both.db")
	dbClient, err := dbv1.NewDBClient(dbv1.Config{
		Name:    "dagflow-bench",
		Dialect: "sqlite",
		Url:     fmt.Sprintf("file:%s?cache=shared&_fk=1&mode=rwc&_journal_mode=WAL", dbPath),
		MaxOpen: 1,
		MaxIdle: 1,
	})
	if err != nil {
		b.Fatalf("create sqlite client: %v", err)
	}
	b.Cleanup(dbClient.Close)

	tables := (constants.TablesConfig{Prefix: "bench_"}).TaskxTables()
	for _, spec := range []struct {
		m    interface{}
		name string
	}{
		{(*model.Flow)(nil), "flow"},
		{(*model.ExecutionRecord)(nil), "execution_record"},
		{(*taskxModel.Task)(nil), tables.Task},
		{(*taskxModel.Subtask)(nil), tables.Subtask},
		{(*taskxModel.TaskEdge)(nil), tables.TaskEdge},
		{(*taskxModel.TaskBak)(nil), tables.TaskBak},
		{(*taskxModel.SubtaskBak)(nil), tables.SubtaskBak},
		{(*taskxModel.TaskEdgeArchive)(nil), tables.TaskEdgeArchive},
	} {
		if _, err := dbClient.DB.NewCreateTable().Model(spec.m).ModelTableExpr(spec.name).IfNotExists().Exec(ctx); err != nil {
			b.Fatalf("create table %s: %v", spec.name, err)
		}
	}
	_, _ = dbClient.DB.ExecContext(ctx, `CREATE INDEX IF NOT EXISTS idx_er_flow_created ON "execution_record" ("flow_id", "created_at" DESC)`)

	mr := miniredis.RunT(b)
	redisClient, err := v2.NewRedisClient(v2.Config{
		Name:  "dagflow-bench-redis",
		Addrs: []string{mr.Addr()},
	})
	if err != nil {
		b.Fatalf("create redis client: %v", err)
	}
	b.Cleanup(func() {
		redisd.EvictScriptExecutor(redisClient)
		redisClient.Close()
	})

	storageCfg := constants.StorageConfig{
		Backend:         "both",
		RedisKeyPrefix:  "dagflow_bench",
		TerminalTTL:     15 * time.Minute,
		DegradeCooldown: 5 * time.Second,
		WarmupLockTTL:   30 * time.Second,
		WarmupBatchSize: 500,
	}
	bundle := cached.NewBundle(dbClient, tables, redisClient, storageCfg.TaskxRedisKeys(16), storageCfg.TaskxCacheConfig())
	if err := bundle.Coordinator.Warmup(ctx); err != nil {
		b.Fatalf("warmup: %v", err)
	}

	flowDAO := dao.NewFlowDAO(dbClient, "flow")
	execRecDAO := dao.NewExecutionRecordDAO(dbClient, "execution_record")

	now := time.Now()
	flowID := "flow-bench-1"
	_, err = flowDAO.Insert(ctx, &model.Flow{
		ID:         flowID,
		Name:       "Bench Flow",
		NodesJSON:  `[{"id":"start","name":"Start","type":"start"},{"id":"n1","name":"Step1","type":"task","protocol":"local"},{"id":"n2","name":"Step2","type":"task","protocol":"local"},{"id":"n3","name":"Step3","type":"task","protocol":"local"},{"id":"end","name":"End","type":"end"}]`,
		EdgesJSON:  `[{"id":"e1","source":"start","target":"n1","type":"control"},{"id":"e2","source":"n1","target":"n2","type":"control"},{"id":"e3","source":"n2","target":"n3","type":"control"},{"id":"e4","source":"n3","target":"end","type":"control"}]`,
		Version:    1,
		Status:     1,
		CreateTime: basic.NewFromTime(now),
		UpdateTime: basic.NewFromTime(now),
	})
	if err != nil {
		b.Fatalf("insert flow: %v", err)
	}

	seedTask := func(execID, taskID, state string, created time.Time) {
		if _, err := bundle.TaskDAO.Insert(ctx, &taskxModel.Task{
			ID: taskID, TaskName: "Bench Flow", State: state, Status: 1, ShardID: 1,
			CreateTime: basic.NewFromTime(created), ExecuteTime: basic.NewFromTime(created),
			LastRunTime: basic.NewFromTime(created.Add(time.Second)),
		}); err != nil {
			b.Fatalf("insert task: %v", err)
		}
		if _, err := bundle.SubtaskDAO.BatchInsert(ctx, []taskxModel.Subtask{
			{ID: taskID + "-s1", TaskID: taskID, TaskName: "n1", State: state, Status: 1},
			{ID: taskID + "-s2", TaskID: taskID, TaskName: "n2", State: state, Status: 1},
			{ID: taskID + "-s3", TaskID: taskID, TaskName: "n3", State: state, Status: 1},
		}); err != nil {
			b.Fatalf("insert subtasks: %v", err)
		}
		if _, err := bundle.TaskEdgeDAO.BatchInsert(ctx, []taskxModel.TaskEdge{
			{ID: taskID + "-e1", TaskID: taskID, FromSubtaskID: taskID + "-s1", ToSubtaskID: taskID + "-s2"},
			{ID: taskID + "-e2", TaskID: taskID, FromSubtaskID: taskID + "-s2", ToSubtaskID: taskID + "-s3"},
		}); err != nil {
			b.Fatalf("insert edges: %v", err)
		}
		if err := execRecDAO.Insert(ctx, &model.ExecutionRecord{
			ID: execID, FlowID: flowID, FlowName: "Bench Flow", TaskID: taskID, CreatedAt: created,
		}); err != nil {
			b.Fatalf("insert exec record: %v", err)
		}
	}

	runningID := "exec-bench-running"
	doneID := "exec-bench-done"
	seedTask(runningID, "task-bench-running", string(types.TaskRunning), now)
	seedTask(doneID, "task-bench-done", string(types.TaskSucceeded), now.Add(-time.Second))
	for i := 2; i < listCount; i++ {
		seedTask(
			fmt.Sprintf("exec-bench-%02d", i),
			fmt.Sprintf("task-bench-%02d", i),
			string(types.TaskSucceeded),
			now.Add(-time.Duration(i)*time.Second),
		)
	}

	querySvc := &query.DefaultTaskQueryService{
		TaskDao:       bundle.TaskDAO,
		TaskBakDao:    sqld.NewTaskBakDAOWithConfig(dbClient, tables.TaskBak),
		SubtaskDao:    bundle.SubtaskDAO,
		SubtaskBakDao: sqld.NewSubtaskBakDAOWithConfig(dbClient, tables.SubtaskBak),
	}
	execSvc := &service.ExecutionService{
		FlowDAO:            flowDAO,
		ExecutionRecordDAO: execRecDAO,
		TaskQuery:          querySvc,
	}

	return &benchBothEnv{
		flowDAO:    flowDAO,
		execRecDAO: execRecDAO,
		bundle:     bundle,
		querySvc:   querySvc,
		execSvc:    execSvc,
		flowID:     flowID,
		runningID:  runningID,
		doneID:     doneID,
	}
}

// legacyGetStatus reproduces the pre-optimization GetStatus path:
// SQL execution_record + SQL flow + JSON parse + GetTasks (including edges).
func legacyGetStatus(ctx context.Context, be *benchBothEnv, execID string) error {
	rec, err := be.execRecDAO.GetByID(ctx, execID)
	if err != nil {
		return err
	}
	flow, err := be.flowDAO.GetByID(ctx, rec.FlowID)
	if err != nil {
		return err
	}
	_, _, _ = converter.ParseFlowJSON(flow)
	tasks, err := be.bundle.TaskDAO.GetByIDs(ctx, []string{rec.TaskID})
	if err != nil {
		return err
	}
	if len(tasks) == 0 {
		return fmt.Errorf("task %s not found", rec.TaskID)
	}
	_, _ = be.bundle.SubtaskDAO.GetByTaskID(ctx, tasks[0].ID)
	_, _ = be.bundle.TaskEdgeDAO.GetByTaskID(ctx, tasks[0].ID)
	return nil
}

// legacyListExecutions reproduces the pre-optimization ListExecutions path:
// SQL list + GetByIDs + N+1 Subtask GetByTaskID + N+1 Edge GetByTaskID.
func legacyListExecutions(ctx context.Context, be *benchBothEnv) error {
	records, _, err := be.execRecDAO.List(ctx, 1, 20, be.flowID)
	if err != nil {
		return err
	}
	taskIDs := make([]string, len(records))
	for i, r := range records {
		taskIDs[i] = r.TaskID
	}
	tasks, err := be.bundle.TaskDAO.GetByIDs(ctx, taskIDs)
	if err != nil {
		return err
	}
	for _, t := range tasks {
		_, _ = be.bundle.SubtaskDAO.GetByTaskID(ctx, t.ID)
		_, _ = be.bundle.TaskEdgeDAO.GetByTaskID(ctx, t.ID)
	}
	return nil
}

func BenchmarkExecutionGet_Before_BothMode(b *testing.B) {
	be := setupBothBenchEnv(b, 2)
	ctx := context.Background()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := legacyGetStatus(ctx, be, be.runningID); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkExecutionGet_After_Running_BothMode(b *testing.B) {
	be := setupBothBenchEnv(b, 2)
	ctx := context.Background()
	// Warm up immutable record & flow topo caches.
	if _, err := be.execSvc.GetStatus(ctx, be.runningID); err != nil {
		b.Fatal(err)
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := be.execSvc.GetStatus(ctx, be.runningID); err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkExecutionGet_After_Running_Parallel_BothMode measures hot-key singleflight coalescing throughput.
func BenchmarkExecutionGet_After_Running_Parallel_BothMode(b *testing.B) {
	be := setupBothBenchEnv(b, 2)
	ctx := context.Background()
	if _, err := be.execSvc.GetStatus(ctx, be.runningID); err != nil {
		b.Fatal(err)
	}
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			if _, err := be.execSvc.GetStatus(ctx, be.runningID); err != nil {
				b.Fatal(err)
			}
		}
	})
}

func BenchmarkExecutionGet_After_Succeeded_BothMode(b *testing.B) {
	be := setupBothBenchEnv(b, 2)
	ctx := context.Background()
	// Warm up terminal cache.
	if _, err := be.execSvc.GetStatus(ctx, be.doneID); err != nil {
		b.Fatal(err)
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := be.execSvc.GetStatus(ctx, be.doneID); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkExecutionList20_Before_BothMode(b *testing.B) {
	be := setupBothBenchEnv(b, 20)
	ctx := context.Background()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := legacyListExecutions(ctx, be); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkExecutionList20_After_BothMode(b *testing.B) {
	be := setupBothBenchEnv(b, 20)
	ctx := context.Background()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, _, err := be.execSvc.ListExecutions(ctx, 1, 20, be.flowID); err != nil {
			b.Fatal(err)
		}
	}
}
