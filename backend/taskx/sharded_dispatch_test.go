package taskx

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/caiflower/common-tools/cluster"
	dbv1 "github.com/caiflower/common-tools/db/v1"
	"github.com/caiflower/common-tools/pkg/basic"
	"github.com/caiflower/common-tools/pkg/inflight"
	"github.com/caiflower/dagflow/taskx/backup"
	"github.com/caiflower/dagflow/taskx/dao/redisd"
	"github.com/caiflower/dagflow/taskx/dao/sqld"
	"github.com/caiflower/dagflow/taskx/executor"
	"github.com/caiflower/dagflow/taskx/types"
	gocache "github.com/patrickmn/go-cache"
	goredis "github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func setupShardedRedisCluster(t *testing.T, mode string, shardCount int) (
	clusters [3]*cluster.Cluster,
	dispatchers [3]*taskDispatcher,
	receivers [3]*taskReceiver,
	cleanup func(),
) {
	t.Helper()

	mr, err := miniredis.Run()
	require.NoError(t, err)

	gclient := goredis.NewClient(&goredis.Options{Addr: mr.Addr()})
	rc := &miniredisRedisClient{client: gclient, mr: mr}

	keyCfg := &redisd.KeyConfig{Prefix: "sharded_test", ShardCount: shardCount}
	taskDao := redisd.NewTaskDAOWithConfig(rc, keyCfg)
	taskBakDao := redisd.NewTaskBakDAOWithConfig(rc, keyCfg)
	subtaskDao := redisd.NewSubtaskDAOWithConfig(rc, keyCfg)
	subtaskBakDao := redisd.NewSubtaskBakDAOWithConfig(rc, keyCfg)
	taskEdgeDao := redisd.NewTaskEdgeDAOWithConfig(rc, keyCfg)

	cfg := &Config{
		RemoteCallTimeout: 3 * time.Second,
		StorageBackend:    "redis",
		RedisClient:       rc,
		RedisKeys:         keyCfg,
		DispatchMode:      mode,
		ShardCount:        shardCount,
		DispatchWorker:    4,
		ScanBatchLimit:    500,
		BackUpConfig: BackupConfig{
			Age:       24 * time.Hour,
			BatchSize: 100,
		},
	}

	c1, c2, c3 := commonCluster(t)
	clusters = [3]*cluster.Cluster{c1, c2, c3}

	for i := 0; i < 3; i++ {
		r := &taskReceiver{
			Cluster:                  clusters[i],
			TaskDao:                  taskDao,
			SubtaskDao:               subtaskDao,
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
			TaskDao:                taskDao,
			TaskBakDao:             taskBakDao,
			SubtaskDao:             subtaskDao,
			SubtaskBakDao:          subtaskBakDao,
			TaskEdgeDao:            taskEdgeDao,
			BackupManager:          &backup.RedisBackupManager{RedisClient: rc, TaskDao: taskDao},
			TaskReceiver:           r,
			cfg:                    cfg,
			delayQueue:             basic.NewDelayQueue(),
			randSource:             rand.New(rand.NewSource(time.Now().UnixNano() + int64(i))),
			allocateWorkerInflight: inflight.NewInFlight(),
			taskCache:              gocache.New(30*time.Second, 60*time.Second),
		}
		r.TaskDispatcher = d
		dispatchers[i] = d
		receivers[i] = r

		require.NoError(t, clusters[i].AddJobTracker(cluster.NewDefaultJobTracker(1, d)))
		require.NoError(t, r.Start())
		require.NoError(t, clusters[i].Start())
	}

	// Wait until all 3 cluster nodes see each other and elect a leader.
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		allReady := true
		for i := 0; i < 3; i++ {
			if !clusters[i].IsReady() || clusters[i].GetLeaderName() == "" || len(clusters[i].GetAliveNodeNames()) < 3 {
				allReady = false
				break
			}
		}
		if allReady {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	for i := 0; i < 3; i++ {
		require.True(t, clusters[i].IsReady(), "node %d not ready", i)
		require.GreaterOrEqual(t, len(clusters[i].GetAliveNodeNames()), 3, "node %d alive count < 3", i)
	}

	cleanup = func() {
		for i := 0; i < 3; i++ {
			dispatchers[i].stopDispatchLoop(true)
			receivers[i].Close()
			clusters[i].Close()
		}
		_ = gclient.Close()
		mr.Close()
	}
	return clusters, dispatchers, receivers, cleanup
}

// TestShardedDispatch_MultiNodeEndToEnd verifies follower nodes actively dispatch their owned shards without funneling through the leader.
func TestShardedDispatch_MultiNodeEndToEnd(t *testing.T) {
	clusters, dispatchers, _, cleanup := setupShardedRedisCluster(t, DispatchModeSharded, 64)
	defer cleanup()

	const flowName = "sharded_e2e_flow"
	step1Provider := executor.NewLocalExecutor(func(ctx context.Context, input map[string]any) (map[string]any, error) {
		return map[string]any{"step1": fmt.Sprintf("ok:%v", input["taskID"])}, nil
	})
	step2Provider := executor.NewLocalExecutor(func(ctx context.Context, input map[string]any) (map[string]any, error) {
		return map[string]any{"step2": fmt.Sprintf("from(%v)", input["step1"])}, nil
	})
	registerProvider(flowName, "step1", step1Provider)
	registerProvider(flowName, "step2", step2Provider)

	// Ensure at least one task is owned by a non-leader node.
	leaderName := clusters[0].GetLeaderName()
	router := dispatchers[0].getRouter()
	const totalTasks = 15
	taskIDs := make([]string, 0, totalTasks)
	ownerCounts := make(map[string]int)

	for i := 0; i < totalTasks; i++ {
		task := NewTask(flowName)
		task.SetRequestID(fmt.Sprintf("req-sharded-%d", i)).SetUrgent()
		s1 := NewSubtask("step1", step1Provider).SetInput(map[string]any{"taskID": task.GetID()})
		s2 := NewSubtask("step2", step2Provider)
		require.NoError(t, task.AddSubtask(s1))
		require.NoError(t, task.AddSubtask(s2))
		require.NoError(t, task.AddEdge(s1, s2))

		owner := router.OwnerByTaskID(task.GetID())
		ownerCounts[owner]++

		// Submit from rotating nodes to exercise both local and remote owner routing.
		err := dispatchers[i%3].SubmitTask(context.Background(), task)
		require.NoError(t, err)
		taskIDs = append(taskIDs, task.GetID())
	}

	// Verify ownership is distributed beyond the single leader.
	followerOwned := 0
	for node, cnt := range ownerCounts {
		if node != leaderName {
			followerOwned += cnt
		}
	}
	require.Greater(t, followerOwned, 0, "expected follower nodes to own tasks, ownerCounts=%v", ownerCounts)

	// Wait for all tasks to finish.
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		done := 0
		for _, id := range taskIDs {
			got, err := dispatchers[0].TaskDao.GetByID(context.Background(), id)
			if err == nil && got != nil && got.State == string(types.TaskSucceeded) {
				done++
			}
		}
		if done == totalTasks {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}

	for _, id := range taskIDs {
		got, err := dispatchers[0].TaskDao.GetByID(context.Background(), id)
		require.NoError(t, err)
		require.NotNil(t, got)
		assert.Equal(t, string(types.TaskSucceeded), got.State, "task %s did not succeed", id)

		outputs, err := dispatchers[0].GetTaskOutput(context.Background(), id)
		require.NoError(t, err)
		assert.Contains(t, outputs["step2"].Output, fmt.Sprintf("from(ok:%s)", id))
	}
}

// TestShardedDispatch_NodeFailoverTakeover verifies surviving nodes take over shards when an owner node stops.
func TestShardedDispatch_NodeFailoverTakeover(t *testing.T) {
	clusters, dispatchers, receivers, cleanup := setupShardedRedisCluster(t, DispatchModeSharded, 64)
	defer cleanup()

	const flowName = "sharded_failover_flow"
	stepProvider := executor.NewLocalExecutor(func(ctx context.Context, input string) (string, error) {
		return "failover_done", nil
	})
	registerProvider(flowName, "step1", stepProvider)

	// Pick a follower node to shut down.
	leaderName := clusters[0].GetLeaderName()
	victimIdx := -1
	survivorIdx := -1
	for i := 0; i < 3; i++ {
		if clusters[i].GetMyName() != leaderName && victimIdx == -1 {
			victimIdx = i
		} else {
			survivorIdx = i
		}
	}
	require.NotEqual(t, -1, victimIdx)
	victimName := clusters[victimIdx].GetMyName()

	// Construct a non-urgent task whose shard is currently owned by the victim node.
	var targetTask *Task
	router := dispatchers[survivorIdx].getRouter()
	for attempt := 0; attempt < 200; attempt++ {
		candidate := NewTask(flowName)
		if router.OwnerByTaskID(candidate.GetID()) == victimName {
			targetTask = candidate
			break
		}
	}
	require.NotNil(t, targetTask, "failed to find task owned by victim node %s", victimName)
	s1 := NewSubtask("step1", stepProvider)
	require.NoError(t, targetTask.AddSubtask(s1))

	// Stop the victim node before submitting, then submit non-urgent task so cold-path takeover must pick it up.
	dispatchers[victimIdx].stopDispatchLoop(true)
	receivers[victimIdx].Close()
	clusters[victimIdx].Close()

	require.NoError(t, dispatchers[survivorIdx].SubmitTask(context.Background(), targetTask))

	// Wait for cluster membership to detect victim loss and surviving owner to scan & complete the task.
	deadline := time.Now().Add(20 * time.Second)
	for time.Now().Before(deadline) {
		got, err := dispatchers[survivorIdx].TaskDao.GetByID(context.Background(), targetTask.GetID())
		if err == nil && got != nil && got.State == string(types.TaskSucceeded) {
			break
		}
		time.Sleep(200 * time.Millisecond)
	}

	got, err := dispatchers[survivorIdx].TaskDao.GetByID(context.Background(), targetTask.GetID())
	require.NoError(t, err)
	require.NotNil(t, got)
	assert.Equal(t, string(types.TaskSucceeded), got.State)
}

// TestDispatchPool_StartStopIdempotent verifies bucketed dispatch pool starts and stops cleanly without leaks.
func TestDispatchPool_StartStopIdempotent(t *testing.T) {
	c := &mockRouterCluster{myName: "node-1", leader: "node-1", alive: []string{"node-1"}}
	d := &taskDispatcher{
		Cluster:    c,
		cfg:        &Config{DispatchMode: DispatchModeSharded, ShardCount: 16, DispatchWorker: 4},
		delayQueue: basic.NewDelayQueue(),
		taskCache:  gocache.New(30*time.Second, 60*time.Second),
	}

	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			d.startDispatchLoop()
		}()
	}
	wg.Wait()
	assert.True(t, d.dispatchRunning)

	d.stopDispatchLoop(true)
	assert.False(t, d.dispatchRunning)

	// Calling stop again is a no-op.
	d.stopDispatchLoop(true)
	assert.False(t, d.dispatchRunning)

	// Permanent shutdown prevents subsequent restarts from late cluster callbacks.
	d.shutdown(true)
	d.startDispatchLoop()
	assert.False(t, d.dispatchRunning)
}

func setupShardedSQLiteCluster(t *testing.T, shardCount int) (
	clusters [3]*cluster.Cluster,
	dispatchers [3]*taskDispatcher,
	receivers [3]*taskReceiver,
	cleanup func(),
) {
	t.Helper()

	dbPath := filepath.Join(t.TempDir(), "sharded.db")
	client, err := dbv1.NewDBClient(dbv1.Config{
		Dialect: "sqlite",
		Url:     "file:" + dbPath + "?cache=shared&_fk=1&mode=rwc&journal_mode=WAL&_busy_timeout=5000",
	})
	require.NoError(t, err)

	schemaBytes, err := os.ReadFile("./dao/sqld/ddl/table-sqlite.sql")
	require.NoError(t, err)
	_, err = client.DB.ExecContext(context.Background(), string(schemaBytes))
	require.NoError(t, err)

	taskDao := sqld.NewTaskDAOWithClient(client)
	taskBakDao := sqld.NewTaskBakDAOWithClient(client)
	subtaskDao := sqld.NewSubtaskDAOWithClient(client)
	subtaskBakDao := sqld.NewSubtaskBakDAOWithClient(client)
	taskEdgeDao := sqld.NewTaskEdgeDAOWithClient(client)

	cfg := &Config{
		RemoteCallTimeout: 3 * time.Second,
		StorageBackend:    "sql",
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
	clusters = [3]*cluster.Cluster{c1, c2, c3}

	for i := 0; i < 3; i++ {
		r := &taskReceiver{
			Cluster:                  clusters[i],
			TaskDao:                  taskDao,
			SubtaskDao:               subtaskDao,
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
			TaskDao:                taskDao,
			TaskBakDao:             taskBakDao,
			SubtaskDao:             subtaskDao,
			SubtaskBakDao:          subtaskBakDao,
			TaskEdgeDao:            taskEdgeDao,
			DBClient:               client,
			BackupManager:          &backup.SQLBackupManager{DBClient: client, TaskDao: taskDao, TaskBakDao: taskBakDao, SubtaskDao: subtaskDao, SubtaskBakDao: subtaskBakDao, TaskEdgeDao: taskEdgeDao, TaskEdgeBakDao: sqld.NewTaskEdgeArchiveDAOWithClient(client)},
			TaskReceiver:           r,
			cfg:                    cfg,
			delayQueue:             basic.NewDelayQueue(),
			randSource:             rand.New(rand.NewSource(time.Now().UnixNano() + int64(i))),
			allocateWorkerInflight: inflight.NewInFlight(),
		}
		d.taskCache = d.newTaskCache()
		r.TaskDispatcher = d
		dispatchers[i] = d
		receivers[i] = r

		require.NoError(t, clusters[i].AddJobTracker(cluster.NewDefaultJobTracker(1, d)))
		require.NoError(t, r.Start())
		require.NoError(t, clusters[i].Start())
	}

	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		allReady := true
		for i := 0; i < 3; i++ {
			if !clusters[i].IsReady() || clusters[i].GetLeaderName() == "" || len(clusters[i].GetAliveNodeNames()) < 3 {
				allReady = false
				break
			}
		}
		if allReady {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	for i := 0; i < 3; i++ {
		require.True(t, clusters[i].IsReady())
	}

	cleanup = func() {
		for i := 0; i < 3; i++ {
			clusters[i].Close()
			dispatchers[i].shutdown(true)
			receivers[i].Close()
		}
		client.Close()
	}
	return clusters, dispatchers, receivers, cleanup
}

// TestShardedDispatch_SQLiteMultiNodeEndToEnd verifies sharded multi-node dispatching on SQL backend.
func TestShardedDispatch_SQLiteMultiNodeEndToEnd(t *testing.T) {
	clusters, dispatchers, _, cleanup := setupShardedSQLiteCluster(t, 64)
	defer cleanup()

	const flowName = "sharded_sqlite_e2e_flow"
	step1Provider := executor.NewLocalExecutor(func(ctx context.Context, input map[string]any) (map[string]any, error) {
		return map[string]any{"v": fmt.Sprintf("sql:%v", input["k"])}, nil
	})
	step2Provider := executor.NewLocalExecutor(func(ctx context.Context, input map[string]any) (map[string]any, error) {
		return map[string]any{"out": fmt.Sprintf("done(%v)", input["v"])}, nil
	})
	registerProvider(flowName, "step1", step1Provider)
	registerProvider(flowName, "step2", step2Provider)

	leaderName := clusters[0].GetLeaderName()
	router := dispatchers[0].getRouter()
	const totalTasks = 12
	taskIDs := make([]string, 0, totalTasks)
	followerOwned := 0

	for i := 0; i < totalTasks; i++ {
		task := NewTask(flowName)
		task.SetRequestID(fmt.Sprintf("req-sql-%d", i)).SetUrgent()
		s1 := NewSubtask("step1", step1Provider).SetInput(map[string]any{"k": i})
		s2 := NewSubtask("step2", step2Provider)
		require.NoError(t, task.AddSubtask(s1))
		require.NoError(t, task.AddSubtask(s2))
		require.NoError(t, task.AddEdge(s1, s2))

		if router.OwnerByTaskID(task.GetID()) != leaderName {
			followerOwned++
		}
		require.NoError(t, dispatchers[i%3].SubmitTask(context.Background(), task))
		taskIDs = append(taskIDs, task.GetID())
	}
	require.Greater(t, followerOwned, 0)

	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		done := 0
		for _, id := range taskIDs {
			got, err := dispatchers[0].TaskDao.GetByID(context.Background(), id)
			if err == nil && got != nil && got.State == string(types.TaskSucceeded) {
				done++
			}
		}
		if done == totalTasks {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}

	for i, id := range taskIDs {
		got, err := dispatchers[0].TaskDao.GetByID(context.Background(), id)
		require.NoError(t, err)
		require.NotNil(t, got)
		assert.Equal(t, string(types.TaskSucceeded), got.State)
		assert.Equal(t, ComputeShardID(id, 64), got.ShardID)

		outputs, err := dispatchers[0].GetTaskOutput(context.Background(), id)
		require.NoError(t, err)
		assert.Contains(t, outputs["step2"].Output, fmt.Sprintf("done(sql:%d)", i))
	}
}

// TestShardedDispatch_LegacyShardZeroHotPathAndRetry verifies legacy shard_id=0 hot-path single-hop forwarding and Redis RetryTask recovery.
func TestShardedDispatch_LegacyShardZeroHotPathAndRetry(t *testing.T) {
	_, dispatchers, _, cleanup := setupShardedRedisCluster(t, DispatchModeSharded, 64)
	defer cleanup()

	const flowName = "sharded_legacy_retry_flow"
	var attempts atomic.Int32
	stepProvider := executor.NewLocalExecutor(func(ctx context.Context, input map[string]any) (map[string]any, error) {
		if attempts.Add(1) == 1 {
			return nil, errors.New("transient failure on first run")
		}
		return map[string]any{"ok": true}, nil
	})
	registerProvider(flowName, "step1", stepProvider)

	router := dispatchers[0].getRouter()
	shard0Owner := router.Owner(0)

	// Find a task whose hash(id) maps to a different node than shard 0 owner to test legacy shard_id=0 forwarding.
	var task *Task
	for i := 0; i < 200; i++ {
		cand := NewTask(flowName)
		if ComputeShardID(cand.GetID(), 64) != 0 && router.OwnerByTaskID(cand.GetID()) != shard0Owner {
			task = cand
			break
		}
	}
	require.NotNil(t, task)
	s1 := NewSubtask("step1", stepProvider).SetRetry(0).SetInput(map[string]any{"x": 1})
	require.NoError(t, task.AddSubtask(s1))

	// Persist task with legacy ShardID=0 directly via DAO (simulating pre-upgrade data).
	taskBean, subtaskBeans, edgeBeans := task.convert2Bean()
	taskBean.ShardID = 0
	for i := range subtaskBeans {
		subtaskBeans[i].Rollback = string(types.NoneRollback)
	}
	ctx := context.Background()
	require.NoError(t, dispatchers[0].TaskDao.GetStore().RunInTx(ctx, func(txCtx context.Context) error {
		if _, err := dispatchers[0].TaskDao.Insert(txCtx, taskBean); err != nil {
			return err
		}
		if _, err := dispatchers[0].SubtaskDao.BatchInsert(txCtx, subtaskBeans); err != nil {
			return err
		}
		if len(edgeBeans) > 0 {
			if _, err := dispatchers[0].TaskEdgeDao.BatchInsert(txCtx, edgeBeans); err != nil {
				return err
			}
		}
		return nil
	}))

	// Trigger hot path via hash-based routing; the hash owner should single-hop forward to shard 0 owner quickly (<3s).
	start := time.Now()
	dispatchers[0].notifyOwnerHandleTaskImmediately(ctx, taskBean.ID)

	deadline := time.Now().Add(4 * time.Second)
	for time.Now().Before(deadline) {
		got, err := dispatchers[0].TaskDao.GetByID(ctx, taskBean.ID)
		if err == nil && got != nil && got.State == string(types.TaskFailed) {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	got, err := dispatchers[0].TaskDao.GetByID(ctx, taskBean.ID)
	require.NoError(t, err)
	require.Equal(t, string(types.TaskFailed), got.State, "legacy task did not fail via fast single-hop forwarding in %v", time.Since(start))

	// Now retry via RetryTask; SetState("pending") must re-add to shard 0 ZSet and notify shard 0 owner directly.
	resetCount, err := dispatchers[1].RetryTask(ctx, taskBean.ID)
	require.NoError(t, err)
	assert.Equal(t, 1, resetCount)

	deadline = time.Now().Add(8 * time.Second)
	for time.Now().Before(deadline) {
		got, err = dispatchers[0].TaskDao.GetByID(ctx, taskBean.ID)
		if err == nil && got != nil && got.State == string(types.TaskSucceeded) {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	got, err = dispatchers[0].TaskDao.GetByID(ctx, taskBean.ID)
	require.NoError(t, err)
	assert.Equal(t, string(types.TaskSucceeded), got.State)
}
