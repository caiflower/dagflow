package taskx

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"sync"

	golocalv1 "github.com/caiflower/common-tools/pkg/golocal/v1"
	"github.com/caiflower/common-tools/pkg/logger"
	"github.com/caiflower/common-tools/pkg/tools"
	"github.com/caiflower/dagflow/pkg/metrics"
	"github.com/caiflower/dagflow/taskx/dao/model"
	"github.com/caiflower/dagflow/taskx/proto"
	"github.com/caiflower/dagflow/taskx/types"
)

var (
	// ErrTaskNotFound is returned when the target task does not exist.
	ErrTaskNotFound = errors.New("task not found")
	// ErrTaskAlreadyFinished is returned when attempting to cancel a succeeded or failed task.
	ErrTaskAlreadyFinished = errors.New("task already finished")
	// ErrTaskNotCancellable is returned when an uncancellable subtask has already started or completed.
	ErrTaskNotCancellable = errors.New("task cannot be cancelled due to uncancellable subtask")
)

// CancelResult summarizes the outcome of a CancelTask call.
type CancelResult struct {
	TaskID                 string
	CancelledSubtasksCount int
	AlreadyCancelled       bool
	// UnconfirmedNodes lists cluster nodes that did not acknowledge the cancel signal for in-flight subtasks.
	UnconfirmedNodes []string
}

func isSubtaskUncancellable(subtask *model.Subtask) bool {
	if subtask == nil || subtask.Settings == "" {
		return false
	}
	var settings SubtaskSettings
	if err := tools.Unmarshal([]byte(subtask.Settings), &settings); err != nil {
		return false
	}
	return settings.Uncancellable
}

func isUncancellableBlockingState(state string) bool {
	switch state {
	case string(types.TaskRunning),
		string(types.TaskWaiting),
		string(types.TaskSucceeded),
		string(types.TaskFailed):
		return true
	default:
		return false
	}
}

// isRollbackInProgress reports whether a subtask has failed or is actively rolling back,
// in which case cancelling the task would abandon the rollback and lose its outcome.
func isRollbackInProgress(subtask *model.Subtask) bool {
	if subtask == nil {
		return false
	}
	if subtask.Rollback == string(types.RollingBack) {
		return true
	}
	return subtask.State == string(types.TaskFailed)
}

// CancelTask cancels an active DAG task without triggering rollback, notifies waiting async workers,
// and synchronously cancels in-flight HTTP/gRPC/RemoteFunc subtasks across cluster nodes.
func (t *taskDispatcher) CancelTask(ctx context.Context, taskID string) (*CancelResult, error) {
	task, err := t.TaskDao.GetByID(ctx, taskID)
	if err != nil {
		logger.Errorf("[CancelTask] failed to get task %s: %v", taskID, err)
		return nil, fmt.Errorf("%w: %v", ErrTaskNotFound, err)
	}
	if task == nil {
		return nil, fmt.Errorf("%w: %s", ErrTaskNotFound, taskID)
	}
	if task.State == string(types.TaskCancelled) {
		return &CancelResult{TaskID: taskID, AlreadyCancelled: true}, nil
	}
	if task.State == string(types.TaskSucceeded) || task.State == string(types.TaskFailed) {
		return nil, fmt.Errorf("%w: task %s is in %s state", ErrTaskAlreadyFinished, taskID, task.State)
	}

	subtasks, err := t.SubtaskDao.GetByTaskID(ctx, taskID)
	if err != nil {
		logger.Errorf("[CancelTask] failed to get subtasks for task %s: %v", taskID, err)
		return nil, fmt.Errorf("failed to get subtasks: %w", err)
	}

	// Reject cancellation once a subtask has failed or rollback is running; cancelling would
	// abandon the rollback and discard its outcome.
	for i := range subtasks {
		st := &subtasks[i]
		if isRollbackInProgress(st) {
			return nil, fmt.Errorf("%w: task %s has subtask %s (%s) failed or rolling back",
				ErrTaskNotCancellable, taskID, st.TaskName, st.ID)
		}
	}

	// Phase 1: check blocking uncancellable subtasks and atomically reserve pending uncancellable subtasks
	// so the dispatcher cannot race and transition any of them to running.
	var pendingUncancellable []*model.Subtask
	for i := range subtasks {
		st := &subtasks[i]
		if !isSubtaskUncancellable(st) {
			continue
		}
		if isUncancellableBlockingState(st.State) {
			return nil, fmt.Errorf("%w: subtask %s (%s) is already %s",
				ErrTaskNotCancellable, st.TaskName, st.ID, st.State)
		}
		if st.State == string(types.TaskPending) {
			pendingUncancellable = append(pendingUncancellable, st)
		}
	}

	reservedIDs := make(map[string]struct{}, len(pendingUncancellable))
	reservedSubs := make([]*model.Subtask, 0, len(pendingUncancellable))
	rollbackReserved := func() {
		for _, r := range reservedSubs {
			if _, err := t.SubtaskDao.CASRevertCancelledToPending(ctx, r.ID, r.Output); err != nil {
				logger.Errorf("[CancelTask] failed to rollback reserved uncancellable subtask %s: %v", r.ID, err)
			}
		}
	}
	for _, st := range pendingUncancellable {
		out := &Output{}
		if st.Output != "" {
			_ = tools.Unmarshal([]byte(st.Output), out)
		}
		out.Err = "task cancelled"
		rows, err := t.SubtaskDao.CASCancelPending(ctx, st.ID, tools.ToJson(out))
		if err != nil {
			rollbackReserved()
			return nil, fmt.Errorf("failed to reserve uncancellable subtask %s: %w", st.ID, err)
		}
		if rows == 0 {
			// State changed concurrently (e.g., dispatcher transitioned it to running or skipped).
			latest, _ := t.SubtaskDao.GetByID(ctx, st.ID)
			if latest != nil && isUncancellableBlockingState(latest.State) {
				rollbackReserved()
				return nil, fmt.Errorf("%w: subtask %s (%s) transitioned to %s concurrently",
					ErrTaskNotCancellable, st.TaskName, st.ID, latest.State)
			}
			// If it became skipped or cancelled concurrently, it does not block cancellation.
			continue
		}
		reservedIDs[st.ID] = struct{}{}
		reservedSubs = append(reservedSubs, st)
	}

	// Phase 2: atomically mark active task cancelled so dispatchers stop scheduling downstream subtasks.
	rows, err := t.TaskDao.CASCancel(ctx, taskID)
	if err != nil {
		rollbackReserved()
		logger.Errorf("[CancelTask] failed to mark task %s cancelled: %v", taskID, err)
		return nil, fmt.Errorf("failed to mark task cancelled: %w", err)
	}
	if rows == 0 {
		rollbackReserved()
		latestTask, _ := t.TaskDao.GetByID(ctx, taskID)
		if latestTask != nil && latestTask.State == string(types.TaskCancelled) {
			return &CancelResult{TaskID: taskID, AlreadyCancelled: true}, nil
		}
		if latestTask != nil && !isFinished(latestTask.State) {
			// Still active: CASCancel rejected it because a subtask failed or started rolling back after the snapshot.
			return nil, fmt.Errorf("%w: task %s has a subtask that failed or is rolling back", ErrTaskNotCancellable, taskID)
		}
		stateStr := "finished"
		if latestTask != nil && latestTask.State != "" {
			stateStr = latestTask.State
		}
		return nil, fmt.Errorf("%w: task %s is in %s state", ErrTaskAlreadyFinished, taskID, stateStr)
	}
	t.deleteTaskCache(taskID)
	task.State = string(types.TaskCancelled)
	recordTaskFinishedMetric(task)
	if t.Cluster != nil {
		router := t.getRouter()
		if !router.IsOwner(task.ShardID) {
			t.notifyOwnerByShard(ctx, taskID, task.ShardID)
		}
	}

	// Re-read fresh subtasks after task state transitioned to cancelled to capture any concurrent
	// worker assignments or completions and avoid overwriting terminal subtasks.
	freshSubtasks, err := t.SubtaskDao.GetByTaskID(ctx, taskID)
	if err != nil {
		logger.Warnf("[CancelTask] re-fetch subtasks for task %s failed, falling back to snapshot: %v", taskID, err)
		freshSubtasks = subtasks
	}

	runningByWorker := make(map[string][]string)
	cancelledCount := len(reservedIDs)
	store := getAsyncLeaseStore()

	for i := range freshSubtasks {
		st := &freshSubtasks[i]
		if _, alreadyReserved := reservedIDs[st.ID]; alreadyReserved {
			continue
		}
		switch st.State {
		case string(types.TaskPending), string(types.TaskRunning), string(types.TaskWaiting):
			out := &Output{}
			if st.Output != "" {
				_ = tools.Unmarshal([]byte(st.Output), out)
			}
			out.Err = "task cancelled"
			updated, err := t.SubtaskDao.CASCancelActive(ctx, st.ID, tools.ToJson(out))
			if err != nil {
				logger.Errorf("[CancelTask] failed to mark subtask %s cancelled: %v", st.ID, err)
				continue
			}
			if updated == 0 {
				continue
			}
			cancelledCount++
			if st.State == string(types.TaskWaiting) {
				metrics.Default().AddSubtaskConcurrency(task.TaskName, st.TaskName, "waiting", -1)
			}
			// Worker and callbackToken are frozen once the subtask is cancelled, so re-reading after the CAS
			// reveals whether it transitioned to running/waiting concurrently with the update.
			after, readErr := t.SubtaskDao.GetByID(ctx, st.ID)
			if readErr != nil || after == nil {
				logger.Warnf("[CancelTask] re-read subtask %s after cancel failed, using snapshot: %v", st.ID, readErr)
				after = st
			}
			if after.CallbackToken != "" && store != nil {
				store.MarkCancelled(ctx, st.ID)
			}
			if after.Worker != "" {
				runningByWorker[after.Worker] = append(runningByWorker[after.Worker], st.ID)
			}
		}
	}

	var unconfirmedNodes []string
	if len(runningByWorker) > 0 {
		unconfirmedNodes = t.cancelRunningSubtasksOnCluster(ctx, runningByWorker)
	}

	logger.Infof("[CancelTask] task %s cancelled, %d subtasks cancelled, %d nodes unconfirmed", taskID, cancelledCount, len(unconfirmedNodes))
	return &CancelResult{
		TaskID:                 taskID,
		CancelledSubtasksCount: cancelledCount,
		UnconfirmedNodes:       unconfirmedNodes,
	}, nil
}

// cancelRunningSubtasksOnCluster signals workers to abort in-flight subtasks and returns nodes that did not confirm.
func (t *taskDispatcher) cancelRunningSubtasksOnCluster(ctx context.Context, runningByWorker map[string][]string) []string {
	myName := ""
	if t.Cluster != nil {
		myName = t.Cluster.GetMyName()
	}

	var (
		wg               sync.WaitGroup
		failedMu         sync.Mutex
		unconfirmedNodes []string
	)
	for worker, ids := range runningByWorker {
		if len(ids) == 0 {
			continue
		}
		if worker == "" || worker == myName || t.Cluster == nil {
			receiver := t.TaskReceiver
			if receiver == nil {
				receiver = _tr
			}
			if receiver != nil {
				receiver.cancelSubtasks(ids)
			}
			continue
		}

		wg.Add(1)
		go func(nodeName string, subtaskIDs []string) {
			defer wg.Done()

			conn, err := t.Cluster.GetGRPCClient(nodeName)
			if err != nil {
				logger.Errorf("[cancelRunningSubtasksOnCluster] get gRPC client for node %q failed: %v", nodeName, err)
				failedMu.Lock()
				unconfirmedNodes = append(unconfirmedNodes, nodeName)
				failedMu.Unlock()
				return
			}
			client := proto.NewTaskXServiceClient(conn)
			callCtx, cancel := context.WithTimeout(ctx, t.remoteCallTimeout())
			defer cancel()

			_, err = client.CancelSubtasks(callCtx, &proto.CancelSubtasksRequest{
				SubtaskIds: subtaskIDs,
				TraceId:    golocalv1.GetTraceID(),
			})
			if err != nil {
				logger.Errorf("[cancelRunningSubtasksOnCluster] CancelSubtasks to node %q failed: %v", nodeName, err)
				failedMu.Lock()
				unconfirmedNodes = append(unconfirmedNodes, nodeName)
				failedMu.Unlock()
			}
		}(worker, ids)
	}
	wg.Wait()
	sort.Strings(unconfirmedNodes)
	return unconfirmedNodes
}

// CancelTask is the public API to cancel a running or pending DAG task.
func CancelTask(ctx context.Context, taskID string) (*CancelResult, error) {
	return SingletonTaskDispatcher.CancelTask(ctx, taskID)
}
