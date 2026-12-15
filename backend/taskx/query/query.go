package query

import (
	"context"
	"errors"

	"github.com/caiflower/common-tools/pkg/logger"
	"github.com/caiflower/dagflow/taskx/dao"
	"github.com/caiflower/dagflow/taskx/dao/model"
	"github.com/caiflower/dagflow/taskx/types"
)

// DefaultTaskQueryService aggregates taskx DAOs (SQL, Redis, or cached/both) to serve task queries
// with optional fallback to archive tables when DisableArchiveFallback is false.
type DefaultTaskQueryService struct {
	TaskDao                dao.TaskDAO       `autowired:""`
	TaskBakDao             dao.TaskBakDAO    `autowired:""`
	SubtaskDao             dao.SubtaskDAO    `autowired:""`
	SubtaskBakDao          dao.SubtaskBakDAO `autowired:""`
	DisableArchiveFallback bool
}

// GetTaskSummaries fetches task-level records from primary storage (and archive tables if enabled)
// without loading subtasks.
func (s *DefaultTaskQueryService) GetTaskSummaries(ctx context.Context, taskIDs []string) ([]model.Task, error) {
	active, archived, err := s.fetchTasksSplit(ctx, taskIDs)
	if err != nil {
		return nil, err
	}
	if len(active) == 0 && len(archived) == 0 {
		return nil, nil
	}
	tasks := make([]model.Task, 0, len(active)+len(archived))
	tasks = append(tasks, active...)
	tasks = append(tasks, archived...)
	return tasks, nil
}

// GetTasks returns task and subtask details using batch loading with optional archive fallback.
func (s *DefaultTaskQueryService) GetTasks(ctx context.Context, taskIDs []string) ([]types.TaskDetail, error) {
	activeTasks, archivedTasks, err := s.fetchTasksSplit(ctx, taskIDs)
	if err != nil || (len(activeTasks) == 0 && len(archivedTasks) == 0) {
		return nil, err
	}

	details := make([]types.TaskDetail, 0, len(activeTasks)+len(archivedTasks))

	// Load subtasks for primary-table tasks in a single batch call.
	if len(activeTasks) > 0 {
		activeIDs := make([]string, len(activeTasks))
		for i, task := range activeTasks {
			activeIDs[i] = task.ID
		}

		subtaskByTask := make(map[string][]model.Subtask, len(activeTasks))
		if s.SubtaskDao != nil {
			allSubs, err := s.SubtaskDao.GetByTaskIDs(ctx, activeIDs)
			if err != nil {
				logger.Error("[TaskQuery] query primary subtasks failed. err: %v", err)
				return nil, err
			}
			for _, st := range allSubs {
				subtaskByTask[st.TaskID] = append(subtaskByTask[st.TaskID], st)
			}
		}

		for _, task := range activeTasks {
			detail := types.TaskDetail{Task: task}
			if subs := subtaskByTask[task.ID]; len(subs) > 0 {
				detail.Subtasks = subs
			} else if !s.DisableArchiveFallback && s.SubtaskBakDao != nil {
				bakSubtasks, err := s.SubtaskBakDao.GetByTaskID(ctx, task.ID)
				if err != nil {
					logger.Error("[TaskQuery] query archive subtasks failed [taskID=%s]. err: %v", task.ID, err)
					return nil, err
				}
				if len(bakSubtasks) > 0 {
					detail.Subtasks = convertSubtaskBaks(bakSubtasks)
				}
			}
			details = append(details, detail)
		}
	}

	// Archived tasks skip primary SubtaskDao to avoid redundant cache misses and main-table queries.
	for _, task := range archivedTasks {
		detail := types.TaskDetail{Task: task}
		if s.SubtaskBakDao != nil {
			bakSubtasks, err := s.SubtaskBakDao.GetByTaskID(ctx, task.ID)
			if err != nil {
				logger.Error("[TaskQuery] query archive subtasks failed [taskID=%s]. err: %v", task.ID, err)
				return nil, err
			}
			if len(bakSubtasks) > 0 {
				detail.Subtasks = convertSubtaskBaks(bakSubtasks)
			}
		}
		details = append(details, detail)
	}

	return details, nil
}

func (s *DefaultTaskQueryService) fetchTasksSplit(ctx context.Context, taskIDs []string) ([]model.Task, []model.Task, error) {
	if len(taskIDs) == 0 {
		return nil, nil, nil
	}
	if s.TaskDao == nil {
		return nil, nil, errors.New("task query service: TaskDao is nil")
	}

	activeTasks, err := s.TaskDao.GetByIDs(ctx, taskIDs)
	if err != nil {
		logger.Error("[TaskQuery] query primary task storage failed. err: %v", err)
		return nil, nil, err
	}

	if s.DisableArchiveFallback || s.TaskBakDao == nil {
		return activeTasks, nil, nil
	}

	foundIDs := make(map[string]struct{}, len(activeTasks))
	for _, t := range activeTasks {
		foundIDs[t.ID] = struct{}{}
	}
	seenMissing := make(map[string]struct{}, len(taskIDs))
	var missingIDs []string
	for _, id := range taskIDs {
		if _, ok := foundIDs[id]; ok {
			continue
		}
		if _, dup := seenMissing[id]; dup {
			continue
		}
		seenMissing[id] = struct{}{}
		missingIDs = append(missingIDs, id)
	}

	var archivedTasks []model.Task
	if len(missingIDs) > 0 {
		bakTasks, err := s.TaskBakDao.GetByIDs(ctx, missingIDs)
		if err != nil {
			logger.Error("[TaskQuery] query archive table failed. err: %v", err)
			return nil, nil, err
		}
		archivedTasks = make([]model.Task, 0, len(bakTasks))
		for i := range bakTasks {
			archivedTasks = append(archivedTasks, taskBakToTask(&bakTasks[i]))
		}
	}
	return activeTasks, archivedTasks, nil
}

func convertSubtaskBaks(bakSubtasks []model.SubtaskBak) []model.Subtask {
	res := make([]model.Subtask, 0, len(bakSubtasks))
	for i := range bakSubtasks {
		res = append(res, subtaskBakToSubtask(&bakSubtasks[i]))
	}
	return res
}

func taskBakToTask(bak *model.TaskBak) model.Task {
	return model.Task{
		ID: bak.ID, RequestID: bak.RequestID, TaskName: bak.TaskName,
		Input: bak.Input, Output: bak.Output, Worker: bak.Worker,
		Retry: bak.Retry, RetryInterval: bak.RetryInterval,
		Urgent: bak.Urgent, State: bak.State, Description: bak.Description,
		CreateTime: bak.CreateTime, LastRunTime: bak.LastRunTime,
		ExecuteTime: bak.ExecuteTime, Status: bak.Status,
		AffinityType: bak.AffinityType, PrimaryWorker: bak.PrimaryWorker,
		RollbackStrategy: bak.RollbackStrategy,
	}
}

func subtaskBakToSubtask(bak *model.SubtaskBak) model.Subtask {
	return model.Subtask{
		ID: bak.ID, TaskID: bak.TaskID, PreSubtaskID: bak.PreSubtaskID,
		TaskName: bak.TaskName, TriggerMode: bak.TriggerMode,
		Priority: bak.Priority, Timeout: bak.Timeout,
		Input: bak.Input, Output: bak.Output, State: bak.State,
		Worker: bak.Worker, Retry: bak.Retry, RetryInterval: bak.RetryInterval,
		Rollback: bak.Rollback, LastRunTime: bak.LastRunTime,
		Status: bak.Status, Settings: bak.Settings,
	}
}
