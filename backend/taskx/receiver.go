/*
 * Copyright 2024 caiflower Authors
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package taskx

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/caiflower/common-tools/cluster"
	golocalv1 "github.com/caiflower/common-tools/pkg/golocal/v1"
	"github.com/caiflower/common-tools/pkg/inflight"
	"github.com/caiflower/common-tools/pkg/logger"
	"github.com/caiflower/common-tools/pkg/tools"
	"github.com/caiflower/dagflow/pkg/metrics"
	"github.com/caiflower/dagflow/taskx/dao"
	"github.com/caiflower/dagflow/taskx/dao/model"
	"github.com/caiflower/dagflow/taskx/executor"
	"github.com/caiflower/dagflow/taskx/proto"
	"github.com/caiflower/dagflow/taskx/types"
)

const (
	deliverSubtask         = "github.caiflower.common.taskx.deliverSubtask"
	deliverSubtaskRollback = "github.caiflower.common.taskx.deliverSubtaskRollback"
)

var _tr = &taskReceiver{}

type SubtaskBag struct {
	subtask *model.Subtask
	task    *model.Task
}

type Output struct {
	Output         string `json:"output,omitempty"`
	Err            string `json:"err,omitempty"`
	RollbackErr    string `json:"rollbackErr,omitempty"`
	RollbackOutput string `json:"rollbackOutput,omitempty"`
}

func (o Output) String() string {
	return tools.ToJson(o)
}

type taskReceiver struct {
	Cluster        cluster.ICluster `autowired:""`
	SubtaskDao     dao.SubtaskDAO   `autowired:""`
	TaskDispatcher *taskDispatcher  `autowired:""`
	cfg            *Config

	running                  atomic.Value
	grpcRegisterOnce         sync.Once
	grpcRegisterErr          error
	subtaskWorker            int
	subtaskQueueSize         int
	subtaskInflight          *inflight.InFlight
	subtaskQueue             chan *SubtaskBag
	subtaskRollbackWorker    int
	subtaskRollbackQueueSize int
	subtaskRollbackQueue     chan *SubtaskBag
	stopChan                 chan struct{}
	wg                       sync.WaitGroup

	cancelMu        sync.Mutex
	inflightCancels map[string]context.CancelFunc
	preCancelled    map[string]time.Time

	busyMu       sync.Mutex
	busyAttempts map[string]busyState
}

func (t *taskReceiver) RegisterGRPCService() error {
	t.grpcRegisterOnce.Do(func() {
		t.grpcRegisterErr = t.Cluster.RegisterGRPCService(&proto.TaskXService_ServiceDesc, newTaskXServiceServer(t))
	})
	return t.grpcRegisterErr
}

func (t *taskReceiver) Start() error {
	if t.isRunning() {
		logger.Warnf("[taskReceiver] already running, skip start")
		return nil
	}

	if err := t.RegisterGRPCService(); err != nil {
		return err
	}

	// stopChan must be created before the workers are started so that
	// Close() can interrupt their inner select{} even if Start fails later.
	t.stopChan = make(chan struct{})

	t.subtaskQueue = make(chan *SubtaskBag, t.subtaskQueueSize)
	t.subtaskRollbackQueue = make(chan *SubtaskBag, t.subtaskRollbackQueueSize)

	t.startSubtaskWorkers()
	t.startRollbackWorkers()
	t.running.Store(true)

	logger.Infof("[taskReceiver] started (subtaskWorkers=%d rollbackWorkers=%d)",
		t.subtaskWorker, t.subtaskRollbackWorker)
	return nil
}

func (t *taskReceiver) Close() {
	if !t.isRunning() {
		logger.Warnf("[taskReceiver] not running, skip close")
		return
	}

	t.running.Store(false)
	close(t.stopChan)

	t.wg.Wait()
	if t.TaskDispatcher != nil {
		t.TaskDispatcher.stopOwnerNotifier()
	}
	logger.Infof("[taskReceiver] closed")
}

// deliverSubtaskBags enqueues preloaded subtask bags directly without re-querying storage.
func (t *taskReceiver) deliverSubtaskBags(bags []*SubtaskBag, rollback bool) error {
	for _, bag := range bags {
		if bag == nil || bag.subtask == nil || bag.task == nil {
			continue
		}
		if skip, _ := t.shouldSkipSubtask(bag.subtask, rollback); skip {
			continue
		}
		if err := t.enqueueSubtask(bag, rollback); err != nil {
			return err
		}
	}
	return nil
}

// startWorkerPool launches n goroutines that drain queue until stopChan is
// closed. handle is invoked once per dequeued item; it is expected to be
// safe to call concurrently.
func (t *taskReceiver) startWorkerPool(name string, n int, queue <-chan *SubtaskBag, handle func(*SubtaskBag)) {
	runOne := func(i int) {
		defer t.wg.Done()
		for {
			select {
			case <-t.stopChan:
				return
			case v := <-queue:
				if v == nil {
					return
				}
				handle(v)
			}
		}
	}
	t.wg.Add(n)
	for i := 1; i <= n; i++ {
		go runOne(i)
	}
}

func (t *taskReceiver) startSubtaskWorkers() {
	t.startWorkerPool("subtaskWorker", t.subtaskWorker, t.subtaskQueue, t.execSubtask)
}

func (t *taskReceiver) startRollbackWorkers() {
	t.startWorkerPool("subtaskRollbackWorker", t.subtaskRollbackWorker, t.subtaskRollbackQueue, t.execSubtaskRollback)
}

// execSubtask runs the user-supplied executor for a single subtask. The
// function is responsible for the full lifecycle: re-validating ownership
// in the DB, persisting the result, and re-notifying the leader so that
// downstream subtasks can be scheduled.
func (t *taskReceiver) execSubtask(bag *SubtaskBag) {
	defer t.subtaskInflight.DeleteString(bag.subtask.ID)

	golocalv1.PutTraceID(bag.task.RequestID)
	defer golocalv1.Clean()
	ctx := golocalv1.GetContext()

	subtaskID := bag.subtask.ID
	taskID := bag.task.ID
	metrics.Default().SetReceiverQueue("subtask", float64(len(t.subtaskQueue)), float64(cap(t.subtaskQueue)))

	if !t.prepareSubtaskRun(ctx, bag, false, subtaskID, taskID) {
		return
	}

	// Check if this is a branch subtask
	var settings SubtaskSettings
	isBranch := false
	if bag.subtask.Settings != "" {
		if err := tools.Unmarshal([]byte(bag.subtask.Settings), &settings); err == nil && settings.BranchConfig != nil {
			isBranch = true
		}
	}

	if isBranch {
		// Execute branch condition on this worker node
		selectedKey, err := executeBranchCondition(
			bag.task.TaskName,
			bag.subtask.TaskName,
			bag.subtask.ID,
			bag.subtask.Settings,
			bag.subtask.Input,
		)
		if err != nil {
			t.persistSubtaskOutcome(ctx, bag, "", err)
		} else {
			t.persistSubtaskOutcome(ctx, bag, selectedKey, nil)
		}
		t.notifyLeader(taskID)
		return
	}

	provider := getProvider(bag.task.TaskName, bag.subtask.TaskName)
	if provider == nil {
		t.handleExecutorMissing(ctx, bag.task, bag.subtask)
		return
	}

	protoName := string(provider.Protocol())
	if protoName == "" {
		protoName = "unknown"
	}
	readyAt := bag.subtask.ReadyTime.Time()
	if readyAt.IsZero() {
		readyAt = bag.task.ExecuteTime.Time()
	}
	if readyAt.IsZero() {
		readyAt = bag.task.CreateTime.Time()
	}
	if !readyAt.IsZero() {
		metrics.Default().ObserveSubtaskQueue(bag.task.TaskName, bag.subtask.TaskName, protoName, time.Since(readyAt))
	}
	metrics.Default().AddSubtaskConcurrency(bag.task.TaskName, bag.subtask.TaskName, "running", 1)
	defer metrics.Default().AddSubtaskConcurrency(bag.task.TaskName, bag.subtask.TaskName, "running", -1)

	callbackToken := ""
	if ap, ok := provider.(executor.AsyncCapableProvider); ok && ap.IsAsync() {
		callbackToken = generateCallbackToken()
		// Pre-persist callback token before Submit so an immediate callback never races ahead of SetWaiting.
		rows, err := t.SubtaskDao.SetCallbackToken(ctx, subtaskID, callbackToken)
		if err != nil {
			logger.Errorf("[execSubtask] subtask %s SetCallbackToken failed: %v", subtaskID, err)
			t.persistSubtaskOutcome(ctx, bag, nil, fmt.Errorf("set callback token failed: %w", err))
			t.notifyLeader(taskID)
			return
		}
		if rows == 0 {
			logger.Debugf("[execSubtask] subtask %s no longer active before SetCallbackToken, skipping", subtaskID)
			return
		}
	}

	execCtx, timeoutCancel := withSubtaskTimeout(ctx, bag.subtask)
	runCtx, runCancel := context.WithCancel(execCtx)
	if t.registerCancel(subtaskID, runCancel) {
		runCancel()
		timeoutCancel()
		logger.Debugf("[execSubtask] subtask %s was pre-cancelled before execution", subtaskID)
		return
	}
	execStart := time.Now()
	output, err := t.runExecutor(runCtx, provider,
		bag.task.TaskName, bag.subtask.TaskName,
		taskID, subtaskID, bag.task.RequestID, bag.subtask.Input, callbackToken)
	execDur := time.Since(execStart)
	wasCancelled := runCtx.Err() == context.Canceled && execCtx.Err() == nil
	t.unregisterCancel(subtaskID)
	runCancel()
	timeoutCancel()

	if wasCancelled {
		logger.Debugf("[execSubtask] subtask %s execution interrupted by cancel signal", subtaskID)
		return
	}

	if err == nil {
		t.clearBusyState(subtaskID)
		if receipt, ok := output.(*executor.AsyncReceipt); ok && receipt != nil {
			metrics.Default().ObserveSubtaskExec(bag.task.TaskName, bag.subtask.TaskName, protoName, "async_submit", "waiting", execDur)
			t.enterAsyncWaiting(ctx, bag, receipt, callbackToken)
			return
		}
		metrics.Default().ObserveSubtaskExec(bag.task.TaskName, bag.subtask.TaskName, protoName, "sync", string(types.TaskSucceeded), execDur)
	}

	if errors.Is(err, ErrWorkerBusy) {
		funcName := extractRemoteFuncName(bag.subtask.Settings, bag.subtask.TaskName)
		metrics.Default().IncSubtaskBusyRequeue(bag.task.TaskName, bag.subtask.TaskName, funcName)
		if t.requeueBusySubtask(ctx, bag, false, err) {
			return
		}
		metrics.Default().ObserveSubtaskExec(bag.task.TaskName, bag.subtask.TaskName, protoName, "sync", string(types.TaskFailed), execDur)
	} else {
		if err != nil {
			metrics.Default().ObserveSubtaskExec(bag.task.TaskName, bag.subtask.TaskName, protoName, "sync", string(types.TaskFailed), execDur)
		}
		t.clearBusyState(subtaskID)
	}

	t.persistSubtaskOutcome(ctx, bag, output, err)
	t.notifyLeader(taskID)
}

func (t *taskReceiver) enterAsyncWaiting(ctx context.Context, bag *SubtaskBag, receipt *executor.AsyncReceipt, prePersistedToken string) {
	subtaskID := bag.subtask.ID
	taskID := bag.task.ID

	token := receipt.CallbackToken
	if token == "" {
		token = prePersistedToken
	}
	if token == "" {
		token = generateCallbackToken()
	}
	// If the provider did not implement AsyncCapableProvider, persist token now before CAS SetWaiting.
	if prePersistedToken == "" || token != prePersistedToken {
		rows, err := t.SubtaskDao.SetCallbackToken(ctx, subtaskID, token)
		if err != nil {
			logger.Errorf("[execSubtask] subtask %s SetCallbackToken failed: %v", subtaskID, err)
			t.persistSubtaskOutcome(ctx, bag, nil, fmt.Errorf("set callback token failed: %w", err))
			t.notifyLeader(taskID)
			return
		}
		if rows == 0 {
			logger.Debugf("[execSubtask] subtask %s already converged before SetCallbackToken", subtaskID)
			return
		}
	}

	hbTimeout := receipt.HeartbeatTimeout
	totalTimeout := receipt.Timeout
	if totalTimeout <= 0 && bag.subtask.Timeout > 0 {
		totalTimeout = time.Duration(bag.subtask.Timeout) * time.Second
	}
	now := time.Now()
	deadline, leaseExpireAt := computeAsyncDeadlines(now, hbTimeout, totalTimeout)

	rows, err := t.SubtaskDao.SetWaiting(ctx, subtaskID, token)
	if err != nil {
		logger.Errorf("[execSubtask] subtask %s SetWaiting failed: %v", subtaskID, err)
		t.persistSubtaskOutcome(ctx, bag, nil, fmt.Errorf("set waiting state failed: %w", err))
		t.notifyLeader(taskID)
		return
	}
	if rows == 0 {
		// An immediate ReportResult already converged this subtask to terminal state; skip registering a zombie lease.
		logger.Debugf("[execSubtask] subtask %s already converged before SetWaiting", subtaskID)
		return
	}
	metrics.Default().AddSubtaskConcurrency(bag.task.TaskName, bag.subtask.TaskName, "waiting", 1)

	if store := getAsyncLeaseStore(); store != nil {
		if err := store.Register(ctx, taskID, subtaskID, token, hbTimeout, deadline, leaseExpireAt); err != nil {
			logger.Warnf("[execSubtask] subtask %s register Redis async lease failed: %v", subtaskID, err)
		} else if fresh := t.loadFreshSubtask(ctx, subtaskID); fresh != nil && fresh.State == string(types.TaskCancelled) {
			// Guard against CancelTask racing between SetWaiting and store.Register.
			store.MarkCancelled(ctx, subtaskID)
		}
	}
	logger.Debugf("[execSubtask] subtask %s entered async waiting (leaseExpireAt=%s)", subtaskID, leaseExpireAt.Format(time.RFC3339))
}

// execSubtaskRollback mirrors execSubtask for the rollback path. The
// pre-checks differ (Rollback state machine, not State) and the failure
// path writes RollbackPending instead of SetRetry.
func (t *taskReceiver) execSubtaskRollback(bag *SubtaskBag) {
	defer t.subtaskInflight.DeleteString(bag.subtask.ID)

	golocalv1.PutTraceID(bag.task.RequestID)
	defer golocalv1.Clean()
	ctx := golocalv1.GetContext()

	subtaskID := bag.subtask.ID
	taskID := bag.task.ID
	metrics.Default().SetReceiverQueue("subtaskRollback", float64(len(t.subtaskRollbackQueue)), float64(cap(t.subtaskRollbackQueue)))

	if !t.prepareSubtaskRun(ctx, bag, true, subtaskID, taskID) {
		return
	}

	provider := getRollbackProvider(bag.task.TaskName, bag.subtask.TaskName)
	if provider == nil {
		t.handleRollbackExecutorMissing(ctx, bag.task, bag.subtask)
		return
	}

	execCtx, cancel := withSubtaskTimeout(ctx, bag.subtask)
	output, err := t.runExecutor(execCtx, provider,
		bag.task.TaskName, bag.subtask.TaskName,
		taskID, subtaskID, bag.task.RequestID, bag.subtask.Input, "")
	cancel()

	if errors.Is(err, ErrWorkerBusy) {
		if t.requeueBusySubtask(ctx, bag, true, err) {
			return
		}
	} else {
		t.clearBusyState(subtaskID)
	}

	t.persistRollbackOutcome(ctx, bag, output, err)
	t.notifyLeader(taskID)
}

// prepareSubtaskRun performs the second-line checks (fresh state from the
// DB, ownership, retry interval) and short-circuits with a log line if
// the subtask is no longer eligible to run. Returns true if execution can
// proceed.
func (t *taskReceiver) prepareSubtaskRun(ctx context.Context, bag *SubtaskBag, rollback bool, subtaskID, taskID string) bool {
	fresh := t.loadFreshSubtask(ctx, subtaskID)
	if fresh == nil {
		return false
	}
	if skip, reason := t.shouldSkipSubtask(fresh, rollback); skip {
		logger.Debugf("[execSubtask] subtask %s skipped: %s", subtaskID, reason)
		return false
	}
	// Sync live scheduling fields from DB so outcome persistence (e.g. Retry decrement) uses fresh state.
	bag.subtask.Worker = fresh.Worker
	bag.subtask.State = fresh.State
	bag.subtask.Rollback = fresh.Rollback
	bag.subtask.Retry = fresh.Retry
	bag.subtask.RetryInterval = fresh.RetryInterval
	bag.subtask.LastRunTime = fresh.LastRunTime
	return true
}

// handleExecutorMissing records an executor-not-found error against the
// subtask. Used by execSubtask only.
func (t *taskReceiver) handleExecutorMissing(ctx context.Context, task *model.Task, subtask *model.Subtask) {
	subtaskID := subtask.ID
	logger.Errorf("[execSubtask] subtask %s executor not found (%s/%s)", subtaskID, task.TaskName, subtask.TaskName)
	output := &Output{Err: fmt.Sprintf("executor for task %s/%s not found", task.TaskName, subtask.TaskName)}
	if err := t.SubtaskDao.SetOutputAndState(ctx, subtaskID, tools.ToJson(output), string(types.TaskFailed)); err != nil {
		logger.Errorf("[execSubtask] subtask %s SetOutputAndState failed: %v", subtaskID, err)
	}
}

// handleRollbackExecutorMissing records an executor-not-found error
// against the subtask's rollback state. Used by execSubtaskRollback only.
func (t *taskReceiver) handleRollbackExecutorMissing(ctx context.Context, task *model.Task, subtask *model.Subtask) {
	subtaskID := subtask.ID
	logger.Errorf("[execSubtaskRollback] subtask %s rollback executor not found (%s/%s)", subtaskID, task.TaskName, subtask.TaskName)
	output := &Output{RollbackErr: fmt.Sprintf("rollback executor for task %s/%s not found", task.TaskName, subtask.TaskName)}
	if err := t.SubtaskDao.SetRollbackAndState(ctx, subtaskID, string(types.RollbackFailed), tools.ToJson(output)); err != nil {
		logger.Errorf("[execSubtaskRollback] subtask %s SetRollbackAndState failed: %v", subtaskID, err)
	}
}

// persistSubtaskOutcome writes the result of a forward execution back to
// the DB. The retry/failure split mirrors the previous behaviour:
//
//   - retryable error with retry budget left: SetRetry and leave state alone
//     (caller notifies leader)
//   - non-retryable error or retry budget exhausted: write Output.Err and
//     state=TaskFailed
//   - success: write Output.Output and state=TaskSucceeded
func (t *taskReceiver) persistSubtaskOutcome(ctx context.Context, bag *SubtaskBag, output any, execErr error) {
	subtaskID := bag.subtask.ID

	// Guard against overwriting a subtask that was cancelled concurrently during execution.
	if fresh := t.loadFreshSubtask(ctx, subtaskID); fresh != nil && fresh.State == string(types.TaskCancelled) {
		logger.Debugf("[execSubtask] subtask %s already cancelled, skipping outcome persistence", subtaskID)
		return
	}

	_output := &Output{}
	_ = tools.Unmarshal([]byte(bag.subtask.Output), _output)

	if execErr != nil {
		logger.Debugf("[execSubtask] subtask=%s exec failed: %v (retry=%d nonRetryable=%v)",
			subtaskID, execErr, bag.subtask.Retry, errors.Is(execErr, ErrNonRetryable))

		if bag.subtask.Retry > 0 && !errors.Is(execErr, ErrNonRetryable) {
			if err := t.SubtaskDao.SetRetry(ctx, subtaskID, bag.subtask.Retry-1); err != nil {
				logger.Errorf("[execSubtask] subtask %s SetRetry failed, falling through to TaskFailed: %v", subtaskID, err)
				// fall through to TaskFailed below — dispatcher timeout detection will catch
				// this if SetOutputAndState also fails.
			} else {
				return
			}
		}

		_output.Err = execErr.Error()
		if err := t.SubtaskDao.SetOutputAndState(ctx, subtaskID, tools.ToJson(_output), string(types.TaskFailed)); err != nil {
			logger.Errorf("[execSubtask] subtask %s SetOutputAndState failed: %v", subtaskID, err)
		}
		return
	}

	bytes, _ := tools.ToByte(output)
	_output.Output = string(bytes)
	if err := t.SubtaskDao.SetOutputAndState(ctx, subtaskID, tools.ToJson(_output), string(types.TaskSucceeded)); err != nil {
		logger.Errorf("[execSubtask] subtask %s SetOutputAndState failed: %v", subtaskID, err)
	}
}

// persistRollbackOutcome is the rollback-path counterpart of
// persistSubtaskOutcome. The only meaningful difference is that on the
// retry path we record RollbackPending (not just "pending") so the
// dispatcher can distinguish a forward retry from a rollback retry.
func (t *taskReceiver) persistRollbackOutcome(ctx context.Context, bag *SubtaskBag, output any, execErr error) {
	subtaskID := bag.subtask.ID

	_output := &Output{}
	_ = tools.Unmarshal([]byte(bag.subtask.Output), _output)

	if execErr != nil {
		if bag.subtask.Retry > 0 && !errors.Is(execErr, ErrNonRetryable) {
			if err := t.SubtaskDao.SetRollbackAndState(ctx, subtaskID, string(types.RollbackPending), tools.ToJson(_output)); err != nil {
				logger.Errorf("[execSubtaskRollback] subtask %s SetRollbackAndState failed: %v", subtaskID, err)
			}
			if err := t.SubtaskDao.SetRetry(ctx, subtaskID, bag.subtask.Retry-1); err != nil {
				logger.Errorf("[execSubtaskRollback] subtask %s SetRetry failed, marking RollbackFailed: %v", subtaskID, err)
				_output.RollbackErr = fmt.Sprintf("SetRetry failed: %v", err)
				if err2 := t.SubtaskDao.SetRollbackAndState(ctx, subtaskID, string(types.RollbackFailed), tools.ToJson(_output)); err2 != nil {
					logger.Errorf("[execSubtaskRollback] subtask %s SetRollbackAndState(failed) also failed: %v", subtaskID, err2)
				}
				return
			}
			return
		}

		_output.RollbackErr = execErr.Error()
		if err := t.SubtaskDao.SetRollbackAndState(ctx, subtaskID, string(types.RollbackFailed), tools.ToJson(_output)); err != nil {
			logger.Errorf("[execSubtaskRollback] subtask %s SetRollbackAndState failed: %v", subtaskID, err)
		}
		return
	}

	bytes, _ := tools.ToByte(output)
	_output.RollbackOutput = string(bytes)
	if err := t.SubtaskDao.SetRollbackAndState(ctx, subtaskID, string(types.RollbackSucceeded), tools.ToJson(_output)); err != nil {
		logger.Errorf("[execSubtaskRollback] subtask %s SetRollbackAndState failed: %v", subtaskID, err)
	}
}
