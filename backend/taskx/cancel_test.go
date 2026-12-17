package taskx

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/caiflower/common-tools/cluster"
	dbv1 "github.com/caiflower/common-tools/db/v1"
	"github.com/caiflower/common-tools/pkg/basic"
	"github.com/caiflower/common-tools/pkg/inflight"
	v2 "github.com/caiflower/common-tools/redis/v2"
	"github.com/caiflower/dagflow/taskx/backup"
	"github.com/caiflower/dagflow/taskx/dao"
	"github.com/caiflower/dagflow/taskx/dao/model"
	"github.com/caiflower/dagflow/taskx/dao/redisd"
	"github.com/caiflower/dagflow/taskx/dao/sqld"
	"github.com/caiflower/dagflow/taskx/executor"
	"github.com/caiflower/dagflow/taskx/types"
	gocache "github.com/patrickmn/go-cache"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
)

type cancelTestCluster struct {
	dispatchers []*taskDispatcher
	receivers   []*taskReceiver
	clusters    []*cluster.Cluster
	dbClient    dbv1.DB
}

func setupCancelTestCluster(t *testing.T) *cancelTestCluster {
	t.Helper()

	c1, c2, c3 := commonCluster(t)
	dbPath := filepath.Join(t.TempDir(), "cancel_test.db")
	dbCfg := dbv1.Config{
		Dialect: "sqlite",
		Url:     fmt.Sprintf("file:%s?cache=shared&_fk=1&mode=rwc&journal_mode=WAL", dbPath),
	}
	client, err := dbv1.NewDBClient(dbCfg)
	require.NoError(t, err)

	sqlFile, err := os.Open("./dao/sqld/ddl/table-sqlite.sql")
	require.NoError(t, err)
	ddl, err := io.ReadAll(sqlFile)
	_ = sqlFile.Close()
	require.NoError(t, err)
	_, err = client.DB.ExecContext(context.Background(), string(ddl))
	require.NoError(t, err)

	taskDao := sqld.NewTaskDAOWithClient(client)
	taskBakDao := sqld.NewTaskBakDAOWithClient(client)
	subtaskDao := sqld.NewSubtaskDAOWithClient(client)
	subtaskBakDao := sqld.NewSubtaskBakDAOWithClient(client)
	taskEdgeDao := sqld.NewTaskEdgeDAOWithClient(client)

	cfg := &Config{
		RemoteCallTimeout: 3 * time.Second,
	}

	makeNode := func(c cluster.ICluster) (*taskDispatcher, *taskReceiver) {
		r := &taskReceiver{
			Cluster:                  c,
			SubtaskDao:               subtaskDao,
			subtaskInflight:          inflight.NewInFlight(),
			subtaskWorker:            16,
			subtaskRollbackWorker:    4,
			subtaskQueueSize:         100,
			subtaskRollbackQueueSize: 20,
			cfg:                      cfg,
		}
		d := &taskDispatcher{
			Cluster:       c,
			TaskDao:       taskDao,
			TaskBakDao:    taskBakDao,
			SubtaskDao:    subtaskDao,
			SubtaskBakDao: subtaskBakDao,
			TaskEdgeDao:   taskEdgeDao,
			DBClient:      client,
			BackupManager: &backup.SQLBackupManager{
				DBClient:       client,
				TaskDao:        taskDao,
				TaskBakDao:     taskBakDao,
				SubtaskDao:     subtaskDao,
				SubtaskBakDao:  subtaskBakDao,
				TaskEdgeDao:    taskEdgeDao,
				TaskEdgeBakDao: sqld.NewTaskEdgeArchiveDAOWithClient(client),
			},
			cfg:                    cfg,
			TaskReceiver:           r,
			allocateWorkerInflight: inflight.NewInFlight(),
			delayQueue:             basic.NewDelayQueue(),
			randSource:             rand.New(rand.NewSource(time.Now().UnixNano())),
			taskCache:              gocache.New(30*time.Second, 60*time.Second),
		}
		r.TaskDispatcher = d
		return d, r
	}

	d1, r1 := makeNode(c1)
	d2, r2 := makeNode(c2)
	d3, r3 := makeNode(c3)

	require.NoError(t, c1.AddJobTracker(cluster.NewDefaultJobTracker(1, d1)))
	require.NoError(t, c2.AddJobTracker(cluster.NewDefaultJobTracker(1, d2)))
	require.NoError(t, c3.AddJobTracker(cluster.NewDefaultJobTracker(1, d3)))

	for _, r := range []*taskReceiver{r1, r2, r3} {
		require.NoError(t, r.Start())
	}
	for _, c := range []*cluster.Cluster{c1, c2, c3} {
		require.NoError(t, c.Start())
	}

	// Wait for leader election.
	require.Eventually(t, func() bool {
		return c1.IsLeader() || c2.IsLeader() || c3.IsLeader()
	}, 10*time.Second, 50*time.Millisecond, "cluster failed to elect leader")

	tc := &cancelTestCluster{
		dispatchers: []*taskDispatcher{d1, d2, d3},
		receivers:   []*taskReceiver{r1, r2, r3},
		clusters:    []*cluster.Cluster{c1, c2, c3},
		dbClient:    client,
	}
	t.Cleanup(func() {
		for _, c := range tc.clusters {
			c.Close()
		}
		for _, d := range tc.dispatchers {
			d.stopDispatchLoop(true)
		}
		for _, r := range tc.receivers {
			r.Close()
		}
	})
	return tc
}

func (tc *cancelTestCluster) leaderDispatcher() *taskDispatcher {
	for i, c := range tc.clusters {
		if c.IsLeader() {
			return tc.dispatchers[i]
		}
	}
	return tc.dispatchers[0]
}

// TestCancelTask_SyncHTTPNodeCancelledAndNoRollback verifies cancelling a running HTTP subtask interrupts the in-flight request, transitions to cancelled, and skips rollback.
func TestCancelTask_SyncHTTPNodeCancelledAndNoRollback(t *testing.T) {
	tc := setupCancelTestCluster(t)
	d := tc.leaderDispatcher()

	httpStarted := make(chan struct{}, 1)
	httpCancelled := make(chan struct{}, 1)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		select {
		case httpStarted <- struct{}{}:
		default:
		}
		select {
		case <-r.Context().Done():
			select {
			case httpCancelled <- struct{}{}:
			default:
			}
		case <-time.After(10 * time.Second):
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"ok":true}`))
		}
	}))
	defer srv.Close()

	var rollbackCalled atomic.Int32
	taskName := "cancel_http_no_rollback_" + fmt.Sprintf("%d", time.Now().UnixNano())
	task := NewTask(taskName)
	task.SetUrgent()

	step1 := NewSubtask("step1", executor.NewLocalExecutor(func(ctx context.Context, in map[string]any) (map[string]any, error) {
		return map[string]any{"done": true}, nil
	})).SetRollbackExecutor(executor.NewLocalExecutor(func(ctx context.Context, in map[string]any) (map[string]any, error) {
		rollbackCalled.Add(1)
		return map[string]any{"rolledBack": true}, nil
	}))
	step2 := NewSubtask("step2_http", executor.NewHTTPExecutor[map[string]any, map[string]any](
		srv.URL, http.MethodPost, executor.WithHTTPTimeout(15*time.Second),
	)).SetRetry(2)
	step3 := NewSubtask("step3_downstream", executor.NewLocalExecutor(func(ctx context.Context, in map[string]any) (map[string]any, error) {
		return map[string]any{"unreachable": true}, nil
	}))

	require.NoError(t, task.AddSubtask(step1))
	require.NoError(t, task.AddSubtask(step2))
	require.NoError(t, task.AddSubtask(step3))
	require.NoError(t, task.AddEdge(step1, step2))
	require.NoError(t, task.AddEdge(step2, step3))
	_, err := task.Compile()
	require.NoError(t, err)
	registerTaskProviders(task)
	registerRollbackProvider(taskName, "step1", step1.rollbackProvider)

	require.NoError(t, d.SubmitTask(context.Background(), task))

	// Wait until HTTP server receives the in-flight request.
	select {
	case <-httpStarted:
	case <-time.After(8 * time.Second):
		t.Fatal("timed out waiting for HTTP subtask to start")
	}

	// Cancel from any cluster dispatcher (tests cross-node CancelSubtasks RPC when worker != leader).
	res, err := d.CancelTask(context.Background(), task.GetID())
	require.NoError(t, err)
	assert.False(t, res.AlreadyCancelled)
	assert.Equal(t, 2, res.CancelledSubtasksCount)

	// Verify the in-flight HTTP request was cancelled promptly.
	select {
	case <-httpCancelled:
	case <-time.After(3 * time.Second):
		t.Fatal("expected in-flight HTTP request context to be cancelled")
	}

	// Verify final DB states and that rollback never runs.
	require.Eventually(t, func() bool {
		dbTask, err := d.TaskDao.GetByID(context.Background(), task.GetID())
		return err == nil && dbTask != nil && dbTask.State == string(types.TaskCancelled)
	}, 3*time.Second, 20*time.Millisecond)

	subs, err := d.SubtaskDao.GetByTaskID(context.Background(), task.GetID())
	require.NoError(t, err)
	stateByName := make(map[string]string, len(subs))
	for _, s := range subs {
		stateByName[s.TaskName] = s.State
	}
	assert.Equal(t, string(types.TaskSucceeded), stateByName["step1"])
	assert.Equal(t, string(types.TaskCancelled), stateByName["step2_http"])
	assert.Equal(t, string(types.TaskCancelled), stateByName["step3_downstream"])
	assert.Equal(t, int32(0), rollbackCalled.Load(), "cancel must not trigger rollback")

	// Idempotent second cancel.
	res2, err := d.CancelTask(context.Background(), task.GetID())
	require.NoError(t, err)
	assert.True(t, res2.AlreadyCancelled)
}

type slowGRPCService interface{}

// TestCancelTask_SyncGRPCNodeCancelled verifies cancelling a running gRPC subtask interrupts the in-flight RPC.
func TestCancelTask_SyncGRPCNodeCancelled(t *testing.T) {
	tc := setupCancelTestCluster(t)
	d := tc.leaderDispatcher()

	grpcStarted := make(chan struct{}, 1)
	grpcCancelled := make(chan struct{}, 1)

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	gs := grpc.NewServer()
	gs.RegisterService(&grpc.ServiceDesc{
		ServiceName: "test.SlowService",
		HandlerType: (*slowGRPCService)(nil),
		Methods: []grpc.MethodDesc{
			{
				MethodName: "Wait",
				Handler: func(srv any, ctx context.Context, dec func(any) error, interceptor grpc.UnaryServerInterceptor) (any, error) {
					select {
					case grpcStarted <- struct{}{}:
					default:
					}
					select {
					case <-ctx.Done():
						select {
						case grpcCancelled <- struct{}{}:
						default:
						}
						return nil, ctx.Err()
					case <-time.After(10 * time.Second):
						return map[string]any{"ok": true}, nil
					}
				},
			},
		},
	}, struct{}{})
	go func() { _ = gs.Serve(lis) }()
	defer gs.Stop()

	taskName := "cancel_grpc_" + fmt.Sprintf("%d", time.Now().UnixNano())
	task := NewTask(taskName)
	task.SetUrgent()

	grpcExec := executor.NewGRPCExecutor[map[string]any, map[string]any](
		lis.Addr().String(), "test.SlowService", "Wait", executor.WithGRPCTimeout(15*time.Second),
	)
	defer func() { _ = grpcExec.Close() }()

	step := NewSubtask("grpc_step", grpcExec).SetRetry(1)
	require.NoError(t, task.AddSubtask(step))
	_, err = task.Compile()
	require.NoError(t, err)
	registerTaskProviders(task)

	require.NoError(t, d.SubmitTask(context.Background(), task))

	select {
	case <-grpcStarted:
	case <-time.After(8 * time.Second):
		t.Fatal("timed out waiting for gRPC subtask to start")
	}

	res, err := d.CancelTask(context.Background(), task.GetID())
	require.NoError(t, err)
	assert.Equal(t, 1, res.CancelledSubtasksCount)

	select {
	case <-grpcCancelled:
	case <-time.After(3 * time.Second):
		t.Fatal("expected in-flight gRPC call context to be cancelled")
	}

	dbTask, err := d.TaskDao.GetByID(context.Background(), task.GetID())
	require.NoError(t, err)
	assert.Equal(t, string(types.TaskCancelled), dbTask.State)
}

// TestCancelTask_UncancellablePolicy verifies uncancellable subtasks allow cancel while pending and block cancel once running or succeeded.
func TestCancelTask_UncancellablePolicy(t *testing.T) {
	tc := setupCancelTestCluster(t)
	d := tc.leaderDispatcher()

	t.Run("pending uncancellable subtask allows cancel", func(t *testing.T) {
		var step2Executed atomic.Int32
		step1Started := make(chan struct{}, 1)
		taskName := "uncancel_pending_" + fmt.Sprintf("%d", time.Now().UnixNano())
		task := NewTask(taskName)
		task.SetUrgent()

		step1 := NewSubtask("step1", executor.NewLocalExecutor(func(ctx context.Context, in map[string]any) (map[string]any, error) {
			select {
			case step1Started <- struct{}{}:
			default:
			}
			<-ctx.Done()
			return nil, ctx.Err()
		}))
		step2 := NewSubtask("step2_uncancellable", executor.NewLocalExecutor(func(ctx context.Context, in map[string]any) (map[string]any, error) {
			step2Executed.Add(1)
			return map[string]any{"ok": true}, nil
		})).SetUncancellable(true)

		require.NoError(t, task.AddSubtask(step1))
		require.NoError(t, task.AddSubtask(step2))
		require.NoError(t, task.AddEdge(step1, step2))
		_, err := task.Compile()
		require.NoError(t, err)
		registerTaskProviders(task)

		require.NoError(t, d.SubmitTask(context.Background(), task))
		select {
		case <-step1Started:
		case <-time.After(8 * time.Second):
			t.Fatal("timed out waiting for step1 to start")
		}

		res, err := d.CancelTask(context.Background(), task.GetID())
		require.NoError(t, err)
		assert.Equal(t, 2, res.CancelledSubtasksCount)

		dbTask, err := d.TaskDao.GetByID(context.Background(), task.GetID())
		require.NoError(t, err)
		assert.Equal(t, string(types.TaskCancelled), dbTask.State)
		assert.Equal(t, int32(0), step2Executed.Load())
	})

	t.Run("running uncancellable subtask blocks cancel", func(t *testing.T) {
		stepStarted := make(chan struct{}, 1)
		releaseStep := make(chan struct{})
		defer close(releaseStep)

		taskName := "uncancel_running_" + fmt.Sprintf("%d", time.Now().UnixNano())
		task := NewTask(taskName)
		task.SetUrgent()

		step1 := NewSubtask("step1_uncancellable", executor.NewLocalExecutor(func(ctx context.Context, in map[string]any) (map[string]any, error) {
			select {
			case stepStarted <- struct{}{}:
			default:
			}
			select {
			case <-releaseStep:
				return map[string]any{"ok": true}, nil
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		})).SetUncancellable(true)

		require.NoError(t, task.AddSubtask(step1))
		_, err := task.Compile()
		require.NoError(t, err)
		registerTaskProviders(task)

		require.NoError(t, d.SubmitTask(context.Background(), task))
		select {
		case <-stepStarted:
		case <-time.After(8 * time.Second):
			t.Fatal("timed out waiting for uncancellable step1 to start")
		}

		_, err = d.CancelTask(context.Background(), task.GetID())
		require.Error(t, err)
		assert.ErrorIs(t, err, ErrTaskNotCancellable)
	})

	t.Run("succeeded uncancellable subtask blocks cancel", func(t *testing.T) {
		step2Started := make(chan struct{}, 1)
		releaseStep2 := make(chan struct{})
		defer close(releaseStep2)

		taskName := "uncancel_succeeded_" + fmt.Sprintf("%d", time.Now().UnixNano())
		task := NewTask(taskName)
		task.SetUrgent()

		step1 := NewSubtask("step1_uncancellable", executor.NewLocalExecutor(func(ctx context.Context, in map[string]any) (map[string]any, error) {
			return map[string]any{"paid": true}, nil
		})).SetUncancellable(true)
		step2 := NewSubtask("step2_slow", executor.NewLocalExecutor(func(ctx context.Context, in map[string]any) (map[string]any, error) {
			select {
			case step2Started <- struct{}{}:
			default:
			}
			select {
			case <-releaseStep2:
				return map[string]any{"done": true}, nil
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}))

		require.NoError(t, task.AddSubtask(step1))
		require.NoError(t, task.AddSubtask(step2))
		require.NoError(t, task.AddEdge(step1, step2))
		_, err := task.Compile()
		require.NoError(t, err)
		registerTaskProviders(task)

		require.NoError(t, d.SubmitTask(context.Background(), task))
		select {
		case <-step2Started:
		case <-time.After(8 * time.Second):
			t.Fatal("timed out waiting for step2 to start")
		}

		_, err = d.CancelTask(context.Background(), task.GetID())
		require.Error(t, err)
		assert.ErrorIs(t, err, ErrTaskNotCancellable)
	})
}

// TestCancelTask_WaitingAsyncSubtaskNotified verifies cancelling a waiting async subtask sets cancelled=true on progress and ignores late results.
func TestCancelTask_WaitingAsyncSubtaskNotified(t *testing.T) {
	tc := setupCancelTestCluster(t)
	d := tc.leaderDispatcher()

	mr := miniredis.RunT(t)
	rc, err := v2.NewRedisClient(v2.Config{
		Name:  "cancel-async-test",
		Addrs: []string{mr.Addr()},
	})
	require.NoError(t, err)
	defer rc.Close()

	prevStore := getAsyncLeaseStore()
	store := NewAsyncLeaseStore(rc, "test_cancel_async")
	asyncLeaseMu.Lock()
	asyncLeaseStore = store
	asyncLeaseMu.Unlock()
	defer func() {
		asyncLeaseMu.Lock()
		asyncLeaseStore = prevStore
		asyncLeaseMu.Unlock()
	}()

	ctx := context.Background()
	taskID := fmt.Sprintf("t_cancel_async_%d", time.Now().UnixNano())
	subtaskID := fmt.Sprintf("st_cancel_async_%d", time.Now().UnixNano())
	taskModel := &model.Task{
		ID:       taskID,
		TaskName: "cancel_async_task",
		State:    string(types.TaskRunning),
		Status:   1,
	}
	subtaskModels := []model.Subtask{
		{
			ID:            subtaskID,
			TaskID:        taskID,
			TaskName:      "async_step",
			State:         string(types.TaskWaiting),
			CallbackToken: "tok-cancel-1",
			Status:        1,
		},
	}
	_, err = d.TaskDao.Insert(ctx, taskModel)
	require.NoError(t, err)
	_, err = d.SubtaskDao.BatchInsert(ctx, subtaskModels)
	require.NoError(t, err)
	now := time.Now()
	require.NoError(t, store.Register(ctx, taskModel.ID, subtaskModels[0].ID, "tok-cancel-1", 30*time.Second, now.Add(5*time.Minute), now.Add(30*time.Second)))

	res, err := d.CancelTask(ctx, taskModel.ID)
	require.NoError(t, err)
	assert.Equal(t, 1, res.CancelledSubtasksCount)

	// Wrong callback token must be rejected even on cancelled subtasks.
	_, err = d.ReportProgress(ctx, ProgressReport{
		TaskID:        taskModel.ID,
		SubtaskID:     subtaskModels[0].ID,
		CallbackToken: "wrong-token",
	})
	assert.ErrorIs(t, err, ErrInvalidCallbackToken)

	err = d.ReportResult(ctx, AsyncResultReport{
		TaskID:        taskModel.ID,
		SubtaskID:     subtaskModels[0].ID,
		CallbackToken: "wrong-token",
		State:         string(types.TaskSucceeded),
		Output:        `{"late":true}`,
	})
	assert.ErrorIs(t, err, ErrInvalidCallbackToken)

	// Next progress report notifies remote worker of cancellation.
	progRes, err := d.ReportProgress(ctx, ProgressReport{
		TaskID:        taskModel.ID,
		SubtaskID:     subtaskModels[0].ID,
		CallbackToken: "tok-cancel-1",
		Progress:      50,
		HasProgress:   true,
	})
	require.NoError(t, err)
	assert.True(t, progRes.Cancelled)

	// Late ReportResult must not overwrite cancelled state.
	err = d.ReportResult(ctx, AsyncResultReport{
		TaskID:        taskModel.ID,
		SubtaskID:     subtaskModels[0].ID,
		CallbackToken: "tok-cancel-1",
		State:         string(types.TaskSucceeded),
		Output:        `{"late":true}`,
	})
	require.NoError(t, err)

	sub, err := d.SubtaskDao.GetByID(ctx, subtaskModels[0].ID)
	require.NoError(t, err)
	assert.Equal(t, string(types.TaskCancelled), sub.State)
}

// TestCancelTask_RejectsWhenRollbackInProgress verifies cancellation is rejected once a subtask failed or is rolling back.
func TestCancelTask_RejectsWhenRollbackInProgress(t *testing.T) {
	tc := setupCancelTestCluster(t)
	d := tc.leaderDispatcher()
	ctx := context.Background()

	cases := []struct {
		name          string
		subtaskState  string
		rollbackState string
	}{
		{name: "failed subtask with pending rollback", subtaskState: string(types.TaskFailed), rollbackState: string(types.RollbackPending)},
		{name: "subtask rolling back", subtaskState: string(types.TaskSucceeded), rollbackState: string(types.RollingBack)},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			taskID := fmt.Sprintf("t_rb_%d", time.Now().UnixNano())
			_, err := d.TaskDao.Insert(ctx, &model.Task{
				ID: taskID, TaskName: "rb_task", State: string(types.TaskRunning), Status: 1,
			})
			require.NoError(t, err)
			_, err = d.SubtaskDao.BatchInsert(ctx, []model.Subtask{{
				ID:       "st_" + taskID,
				TaskID:   taskID,
				TaskName: "step1",
				State:    c.subtaskState,
				Rollback: c.rollbackState,
				Status:   1,
			}})
			require.NoError(t, err)

			_, err = d.CancelTask(ctx, taskID)
			require.Error(t, err)
			assert.ErrorIs(t, err, ErrTaskNotCancellable)

			dbTask, err := d.TaskDao.GetByID(ctx, taskID)
			require.NoError(t, err)
			assert.Equal(t, string(types.TaskRunning), dbTask.State)
		})
	}
}

// staleSnapshotSubtaskDAO returns a stale snapshot for GetByTaskID to simulate a state transition racing with CancelTask.
type staleSnapshotSubtaskDAO struct {
	dao.SubtaskDAO
	stale []model.Subtask
}

func (s *staleSnapshotSubtaskDAO) GetByTaskID(context.Context, string) ([]model.Subtask, error) {
	return s.stale, nil
}

// TestCancelTask_StaleSnapshotStillNotifiesWaitingAsyncSubtask verifies a subtask that transitioned to waiting
// after the snapshot read still gets MarkCancelled once CASCancelActive succeeds.
func TestCancelTask_StaleSnapshotStillNotifiesWaitingAsyncSubtask(t *testing.T) {
	tc := setupCancelTestCluster(t)
	d := tc.leaderDispatcher()

	mr := miniredis.RunT(t)
	rc, err := v2.NewRedisClient(v2.Config{
		Name:  "cancel-stale-async-test",
		Addrs: []string{mr.Addr()},
	})
	require.NoError(t, err)
	defer rc.Close()

	prevStore := getAsyncLeaseStore()
	store := NewAsyncLeaseStore(rc, "test_cancel_stale_async")
	asyncLeaseMu.Lock()
	asyncLeaseStore = store
	asyncLeaseMu.Unlock()
	defer func() {
		asyncLeaseMu.Lock()
		asyncLeaseStore = prevStore
		asyncLeaseMu.Unlock()
	}()

	ctx := context.Background()
	taskID := fmt.Sprintf("t_stale_async_%d", time.Now().UnixNano())
	subtaskID := fmt.Sprintf("st_stale_async_%d", time.Now().UnixNano())
	taskModel := &model.Task{
		ID:       taskID,
		TaskName: "stale_async_task",
		State:    string(types.TaskRunning),
		Status:   1,
	}
	subtaskModels := []model.Subtask{
		{
			ID:            subtaskID,
			TaskID:        taskID,
			TaskName:      "async_step",
			State:         string(types.TaskWaiting),
			CallbackToken: "tok-stale-1",
			Status:        1,
		},
	}
	_, err = d.TaskDao.Insert(ctx, taskModel)
	require.NoError(t, err)
	_, err = d.SubtaskDao.BatchInsert(ctx, subtaskModels)
	require.NoError(t, err)
	now := time.Now()
	require.NoError(t, store.Register(ctx, taskModel.ID, subtaskModels[0].ID, "tok-stale-1", 30*time.Second, now.Add(5*time.Minute), now.Add(30*time.Second)))

	// Simulate a stale read: CancelTask sees pending even though storage already holds waiting.
	d.SubtaskDao = &staleSnapshotSubtaskDAO{
		SubtaskDAO: d.SubtaskDao,
		stale: []model.Subtask{{
			ID:       subtaskID,
			TaskID:   taskID,
			TaskName: "async_step",
			State:    string(types.TaskPending),
			Status:   1,
		}},
	}

	res, err := d.CancelTask(ctx, taskID)
	require.NoError(t, err)
	assert.Equal(t, 1, res.CancelledSubtasksCount)

	progRes, err := d.ReportProgress(ctx, ProgressReport{
		TaskID:        taskModel.ID,
		SubtaskID:     subtaskModels[0].ID,
		CallbackToken: "tok-stale-1",
		Progress:      50,
		HasProgress:   true,
	})
	require.NoError(t, err)
	assert.True(t, progRes.Cancelled, "waiting async subtask must be notified even when the snapshot was stale")
}

// TestCancelTask_CASGuardPreventsDispatchRace verifies CASCancelPending and CASWorker* mutual exclusion on both SQL and Redis DAOs.
func TestCancelTask_CASGuardPreventsDispatchRace(t *testing.T) {
	ctx := context.Background()

	checkDAO := func(t *testing.T, name string, subDAO interface {
		BatchInsert(context.Context, []model.Subtask) (int64, error)
		CASWorkerAndState(context.Context, string, string, string, string) (int64, error)
		CASWorkerStateAndInput(context.Context, string, string, string, string, string) (int64, error)
		CASCancelPending(context.Context, string, string) (int64, error)
	}) {
		t.Run(name, func(t *testing.T) {
			// Case 1: Cancel wins first -> dispatcher CAS cannot transition cancelled subtask to running.
			s1 := model.Subtask{ID: "st-cas-1-" + name, TaskID: "t-cas-" + name, TaskName: "n1", State: string(types.TaskPending), Status: 1}
			_, err := subDAO.BatchInsert(ctx, []model.Subtask{s1})
			require.NoError(t, err)

			rows, err := subDAO.CASCancelPending(ctx, s1.ID, `{"err":"task cancelled"}`)
			require.NoError(t, err)
			assert.Equal(t, int64(1), rows)

			rows, err = subDAO.CASWorkerAndState(ctx, s1.ID, "worker-1", string(types.TaskRunning), "")
			require.NoError(t, err)
			assert.Equal(t, int64(0), rows, "CASWorkerAndState must reject cancelled subtask")

			rows, err = subDAO.CASWorkerStateAndInput(ctx, s1.ID, "worker-1", string(types.TaskRunning), `{"k":"v"}`, "")
			require.NoError(t, err)
			assert.Equal(t, int64(0), rows, "CASWorkerStateAndInput must reject cancelled subtask")

			// Case 2: Dispatcher wins first -> CASCancelPending returns 0.
			s2 := model.Subtask{ID: "st-cas-2-" + name, TaskID: "t-cas-" + name, TaskName: "n2", State: string(types.TaskPending), Status: 1}
			_, err = subDAO.BatchInsert(ctx, []model.Subtask{s2})
			require.NoError(t, err)

			rows, err = subDAO.CASWorkerAndState(ctx, s2.ID, "worker-1", string(types.TaskRunning), "")
			require.NoError(t, err)
			assert.Equal(t, int64(1), rows)

			rows, err = subDAO.CASCancelPending(ctx, s2.ID, `{"err":"task cancelled"}`)
			require.NoError(t, err)
			assert.Equal(t, int64(0), rows, "CASCancelPending must reject running subtask")
		})
	}

	// SQLite DAO
	tc := setupCancelTestCluster(t)
	checkDAO(t, "sqld", tc.leaderDispatcher().SubtaskDao)

	// Redis DAO
	mr := miniredis.RunT(t)
	rc, err := v2.NewRedisClient(v2.Config{Name: "cas-guard-redis", Addrs: []string{mr.Addr()}})
	require.NoError(t, err)
	defer rc.Close()
	redisSubDAO := redisd.NewSubtaskDAOWithConfig(rc, redisd.DefaultKeyConfig())
	checkDAO(t, "redisd", redisSubDAO)
}

// TestCancelTask_ConcurrentDispatchAndCancelMutualExclusion hammers the boundary between step1 completion and uncancellable step2 dispatch.
func TestCancelTask_ConcurrentDispatchAndCancelMutualExclusion(t *testing.T) {
	tc := setupCancelTestCluster(t)
	d := tc.leaderDispatcher()
	ctx := context.Background()

	const rounds = 15
	for i := 0; i < rounds; i++ {
		var step2Executed atomic.Int32
		step1Done := make(chan struct{}, 1)

		taskName := fmt.Sprintf("race_uncancel_%d_%d", i, time.Now().UnixNano())
		task := NewTask(taskName)
		task.SetUrgent()

		step1 := NewSubtask("step1", executor.NewLocalExecutor(func(ctx context.Context, in map[string]any) (map[string]any, error) {
			select {
			case step1Done <- struct{}{}:
			default:
			}
			return map[string]any{"ok": true}, nil
		}))
		step2 := NewSubtask("step2_uncancellable", executor.NewLocalExecutor(func(ctx context.Context, in map[string]any) (map[string]any, error) {
			step2Executed.Add(1)
			return map[string]any{"committed": true}, nil
		})).SetUncancellable(true)

		require.NoError(t, task.AddSubtask(step1))
		require.NoError(t, task.AddSubtask(step2))
		require.NoError(t, task.AddEdge(step1, step2))
		_, err := task.Compile()
		require.NoError(t, err)
		registerTaskProviders(task)

		require.NoError(t, d.SubmitTask(ctx, task))

		select {
		case <-step1Done:
		case <-time.After(5 * time.Second):
			t.Fatalf("round %d: timed out waiting for step1", i)
		}

		// Race CancelTask right as step1 finishes and dispatcher schedules uncancellable step2.
		_, cancelErr := d.CancelTask(ctx, task.GetID())

		// Wait for terminal state.
		var finalState string
		require.Eventually(t, func() bool {
			dbTask, err := d.TaskDao.GetByID(ctx, task.GetID())
			if err != nil || dbTask == nil {
				return false
			}
			if isFinished(dbTask.State) {
				finalState = dbTask.State
				return true
			}
			return false
		}, 5*time.Second, 20*time.Millisecond)

		if cancelErr == nil {
			// Cancel won: uncancellable step2 must never have executed.
			assert.Equal(t, string(types.TaskCancelled), finalState, "round %d", i)
			assert.Equal(t, int32(0), step2Executed.Load(), "round %d: uncancellable step2 executed despite CancelTask succeeding", i)
		} else {
			// Dispatch won or the task finished first: cancel must report a known rejection reason and the task must complete cleanly.
			assert.True(t, errors.Is(cancelErr, ErrTaskNotCancellable) || errors.Is(cancelErr, ErrTaskAlreadyFinished),
				"round %d: unexpected cancel error: %v", i, cancelErr)
			assert.True(t, finalState == string(types.TaskSucceeded), "round %d: expected succeeded when cancel rejected (%v), got %s", i, cancelErr, finalState)
			assert.Equal(t, int32(1), step2Executed.Load(), "round %d: step2 should have executed once", i)
		}
	}
}

// TestCancelTask_FollowerCancelsAndNotifiesLeader verifies cancelling from a non-leader follower cancels the task and clears leader cache.
func TestCancelTask_FollowerCancelsAndNotifiesLeader(t *testing.T) {
	tc := setupCancelTestCluster(t)
	leader := tc.leaderDispatcher()
	var follower *taskDispatcher
	for i, c := range tc.clusters {
		if !c.IsLeader() {
			follower = tc.dispatchers[i]
			break
		}
	}
	require.NotNil(t, follower)

	started := make(chan struct{}, 1)
	var downstreamCalled atomic.Int32
	taskName := "follower_cancel_" + fmt.Sprintf("%d", time.Now().UnixNano())
	task := NewTask(taskName)
	task.SetUrgent()

	step1 := NewSubtask("step1", executor.NewLocalExecutor(func(ctx context.Context, in map[string]any) (map[string]any, error) {
		select {
		case started <- struct{}{}:
		default:
		}
		<-ctx.Done()
		return nil, ctx.Err()
	}))
	step2 := NewSubtask("step2", executor.NewLocalExecutor(func(ctx context.Context, in map[string]any) (map[string]any, error) {
		downstreamCalled.Add(1)
		return map[string]any{"ok": true}, nil
	}))
	require.NoError(t, task.AddSubtask(step1))
	require.NoError(t, task.AddSubtask(step2))
	require.NoError(t, task.AddEdge(step1, step2))
	_, err := task.Compile()
	require.NoError(t, err)
	registerTaskProviders(task)

	require.NoError(t, leader.SubmitTask(context.Background(), task))
	select {
	case <-started:
	case <-time.After(8 * time.Second):
		t.Fatal("timed out waiting for step1")
	}

	res, err := follower.CancelTask(context.Background(), task.GetID())
	require.NoError(t, err)
	assert.Equal(t, 2, res.CancelledSubtasksCount)

	require.Eventually(t, func() bool {
		_, ok := leader.taskCache.Get(task.GetID())
		return !ok
	}, 3*time.Second, 20*time.Millisecond, "leader taskCache should be evicted after follower cancel")
	assert.Equal(t, int32(0), downstreamCalled.Load())
}
