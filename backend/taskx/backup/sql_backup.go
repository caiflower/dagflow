package backup

import (
	"context"
	"fmt"
	"sync"
	"time"

	dbv1 "github.com/caiflower/common-tools/db/v1"
	"github.com/caiflower/common-tools/pkg/basic"
	"github.com/caiflower/common-tools/pkg/logger"
	"github.com/caiflower/dagflow/taskx/dao"
	taskmodel "github.com/caiflower/dagflow/taskx/dao/model"
	"github.com/caiflower/dagflow/taskx/dao/sqld"
	"github.com/caiflower/dagflow/taskx/types"
	"github.com/uptrace/bun"
)

type SQLBackupManager struct {
	DBClient       dbv1.DB                `autowired:""`
	TaskDao        dao.TaskDAO            `autowired:""`
	TaskBakDao     dao.TaskBakDAO         `autowired:""`
	SubtaskDao     dao.SubtaskDAO         `autowired:""`
	SubtaskBakDao  dao.SubtaskBakDAO      `autowired:""`
	TaskEdgeDao    dao.TaskEdgeDAO        `autowired:""`
	TaskEdgeBakDao dao.TaskEdgeArchiveDAO `autowired:""`
	Tables         *sqld.TableConfig

	partOnce sync.Once
	partMgr  *ArchivePartitionManager
}

func (m *SQLBackupManager) getPartitionManager(tables *sqld.TableConfig) *ArchivePartitionManager {
	m.partOnce.Do(func() {
		m.partMgr = NewArchivePartitionManager(m.DBClient, tables)
	})
	return m.partMgr
}

func (m *SQLBackupManager) BackupTasks(ctx context.Context, cfg types.BackupConfig) (int, error) {
	tasks, err := m.backupTasksReturning(ctx, cfg)
	if err != nil {
		return 0, err
	}
	return len(tasks), nil
}

func (m *SQLBackupManager) backupTasksReturning(ctx context.Context, cfg types.BackupConfig) ([]taskmodel.Task, error) {
	if cfg.BatchSize <= 0 {
		cfg.BatchSize = 100
	}
	if len(cfg.FinalStates) == 0 {
		cfg.FinalStates = []string{string(types.TaskFailed), string(types.TaskSucceeded), string(types.TaskCancelled)}
	}

	tables := m.Tables.Normalize()
	nowUTC := time.Now().UTC().Truncate(time.Second)

	if cfg.PartitionEnabled {
		partMgr := m.getPartitionManager(tables)
		if err := partMgr.MaintainPartitionsIfDue(ctx, cfg, nowUTC); err != nil {
			// Log and continue archiving so a failure on one partition table (e.g. execution_record)
			// does not block archiving of task tables whose partitions are already ready.
			logger.Errorf("[SQLBackupManager] maintain archive partitions failed: %v", err)
		}
	}

	tasks, err := m.TaskDao.GetOldTasks(ctx, cfg.FinalStates, basic.NewFromTime(time.Now().Add(-cfg.Age)))
	if err != nil {
		logger.Errorf("[SQLBackupManager] query tasks for backup failed: %v", err)
		return nil, err
	}
	if len(tasks) == 0 {
		return nil, nil
	}
	if len(tasks) > cfg.BatchSize {
		tasks = tasks[:cfg.BatchSize]
	}

	taskIDs := make([]string, len(tasks))
	for i, task := range tasks {
		taskIDs[i] = task.ID
	}

	tx := dbv1.NewBatchTx(m.DBClient.GetDB())

	taskArchives := make([]taskmodel.TaskBak, len(tasks))
	for i, task := range tasks {
		taskArchives[i] = taskmodel.TaskBak{
			ID: task.ID, RequestID: task.RequestID, TaskName: task.TaskName,
			Worker: task.Worker, Urgent: task.Urgent, State: task.State,
			CreateTime: task.CreateTime, LastRunTime: task.LastRunTime,
			ExecuteTime: task.ExecuteTime, FirstRunTime: task.FirstRunTime,
			FinishTime: task.FinishTime, AffinityType: task.AffinityType,
			PrimaryWorker: task.PrimaryWorker, RollbackStrategy: task.RollbackStrategy,
			ShardID: task.ShardID, ArchiveTime: nowUTC,
		}
	}
	tx.Add(func(tx *bun.Tx) error {
		_, err := tx.NewInsert().Model(&taskArchives).ModelTableExpr(tables.TaskBak).Exec(ctx)
		if err != nil {
			return fmt.Errorf("insert task archive: %w", err)
		}
		return nil
	})

	var subtasks []taskmodel.Subtask
	tx.Add(func(tx *bun.Tx) error {
		return tx.NewSelect().Table(tables.Subtask).Where("task_id IN (?)", bun.In(taskIDs)).Order("id").Scan(ctx, &subtasks)
	})
	var subtaskArchives []taskmodel.SubtaskBak
	tx.Add(func(tx *bun.Tx) error {
		subtaskArchives = make([]taskmodel.SubtaskBak, len(subtasks))
		for i, s := range subtasks {
			subtaskArchives[i] = taskmodel.SubtaskBak{
				ID: s.ID, TaskID: s.TaskID, TaskName: s.TaskName,
				TriggerMode: s.TriggerMode, Priority: s.Priority, Timeout: s.Timeout,
				Input: s.Input, Output: s.Output, State: s.State, Worker: s.Worker,
				Retry: s.Retry, RetryInterval: s.RetryInterval, Rollback: s.Rollback,
				LastRunTime: s.LastRunTime, ReadyTime: s.ReadyTime,
				StartTime: s.StartTime, FinishTime: s.FinishTime, Settings: s.Settings,
				CallbackToken: s.CallbackToken, ArchiveTime: nowUTC,
			}
		}
		return nil
	})
	tx.Add(func(tx *bun.Tx) error {
		if len(subtaskArchives) == 0 {
			return nil
		}
		_, err := tx.NewInsert().Model(&subtaskArchives).ModelTableExpr(tables.SubtaskBak).Exec(ctx)
		if err != nil {
			return fmt.Errorf("insert subtask archive: %w", err)
		}
		return nil
	})

	var taskEdges []taskmodel.TaskEdge
	tx.Add(func(tx *bun.Tx) error {
		return tx.NewSelect().Table(tables.TaskEdge).Where("task_id IN (?)", bun.In(taskIDs)).Scan(ctx, &taskEdges)
	})
	var edgeArchives []taskmodel.TaskEdgeArchive
	tx.Add(func(tx *bun.Tx) error {
		edgeArchives = make([]taskmodel.TaskEdgeArchive, len(taskEdges))
		for i, e := range taskEdges {
			edgeArchives[i] = taskmodel.TaskEdgeArchive{
				ID: e.ID, TaskID: e.TaskID, FromSubtaskID: e.FromSubtaskID,
				ToSubtaskID: e.ToSubtaskID, EdgeType: e.EdgeType,
				FieldMappings: e.FieldMappings, ArchiveTime: nowUTC,
			}
		}
		return nil
	})
	tx.Add(func(tx *bun.Tx) error {
		if len(edgeArchives) == 0 {
			return nil
		}
		_, err := tx.NewInsert().Model(&edgeArchives).ModelTableExpr(tables.TaskEdgeArchive).Exec(ctx)
		if err != nil {
			return fmt.Errorf("insert task edge archive: %w", err)
		}
		return nil
	})

	tx.Add(func(tx *bun.Tx) error {
		if _, err := tx.NewDelete().Table(tables.Subtask).Where("task_id IN (?)", bun.In(taskIDs)).Exec(ctx); err != nil {
			return fmt.Errorf("delete subtasks: %w", err)
		}
		return nil
	})
	tx.Add(func(tx *bun.Tx) error {
		if _, err := tx.NewDelete().Table(tables.TaskEdge).Where("task_id IN (?)", bun.In(taskIDs)).Exec(ctx); err != nil {
			return fmt.Errorf("delete task_edges: %w", err)
		}
		return nil
	})
	tx.Add(func(tx *bun.Tx) error {
		if _, err := tx.NewDelete().Table(tables.Task).Where("id IN (?)", bun.In(taskIDs)).Exec(ctx); err != nil {
			return fmt.Errorf("delete tasks: %w", err)
		}
		return nil
	})

	if err := tx.Submit(); err != nil {
		logger.Errorf("[SQLBackupManager] archive %d tasks failed: %v", len(taskIDs), err)
		return nil, fmt.Errorf("SQLBackupManager tx submit: %w", err)
	}

	logger.Debugf("[SQLBackupManager] archived %d tasks", len(taskIDs))
	return tasks, nil
}
