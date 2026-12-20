package backup

import (
	"context"
	"sync"

	dbv1 "github.com/caiflower/common-tools/db/v1"
	"github.com/caiflower/common-tools/pkg/logger"
	v2 "github.com/caiflower/common-tools/redis/v2"
	"github.com/caiflower/dagflow/taskx/dao"
	"github.com/caiflower/dagflow/taskx/dao/redisd"
	"github.com/caiflower/dagflow/taskx/dao/sqld"
	"github.com/caiflower/dagflow/taskx/types"
)

// HybridBackupManager archives expired tasks in SQL and cleans up any remaining Redis cache keys.
// Top-level autowired fields are declared directly because bean.Ioc() does not recurse into embedded structs.
type HybridBackupManager struct {
	DBClient       dbv1.DB                `autowired:""`
	TaskDao        dao.TaskDAO            `autowired:""`
	TaskBakDao     dao.TaskBakDAO         `autowired:""`
	SubtaskDao     dao.SubtaskDAO         `autowired:""`
	SubtaskBakDao  dao.SubtaskBakDAO      `autowired:""`
	TaskEdgeDao    dao.TaskEdgeDAO        `autowired:""`
	TaskEdgeBakDao dao.TaskEdgeArchiveDAO `autowired:""`
	Tables         *sqld.TableConfig
	RedisClient    v2.RedisClient
	KeyPrefix      string

	sqlOnce sync.Once
	sqlMgr  *SQLBackupManager
}

// BackupTasks archives old terminal tasks via SQLBackupManager and best-effort deletes their Redis keys.
func (m *HybridBackupManager) BackupTasks(ctx context.Context, cfg types.BackupConfig) (int, error) {
	m.sqlOnce.Do(func() {
		m.sqlMgr = &SQLBackupManager{
			DBClient:       m.DBClient,
			TaskDao:        m.TaskDao,
			TaskBakDao:     m.TaskBakDao,
			SubtaskDao:     m.SubtaskDao,
			SubtaskBakDao:  m.SubtaskBakDao,
			TaskEdgeDao:    m.TaskEdgeDao,
			TaskEdgeBakDao: m.TaskEdgeBakDao,
			Tables:         m.Tables,
		}
	})
	tasks, err := m.sqlMgr.backupTasksReturning(ctx, cfg)
	if err != nil {
		return 0, err
	}
	if len(tasks) == 0 {
		return 0, nil
	}

	if m.RedisClient != nil {
		prefix := m.KeyPrefix
		if prefix == "" {
			prefix = redisd.DefaultKeyConfig().Prefix
		}
		scripts := redisd.GetScriptExecutor(m.RedisClient)
		for _, task := range tasks {
			if err := scripts.DeleteTaskBundle(ctx, prefix, task.ID, task.ShardID); err != nil {
				logger.Warnf("[HybridBackupManager] cleanup Redis keys for archived task %s failed: %v", task.ID, err)
			}
		}
	}
	return len(tasks), nil
}
