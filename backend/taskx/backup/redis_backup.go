package backup

import (
	"context"
	"time"

	"github.com/caiflower/common-tools/pkg/basic"
	"github.com/caiflower/common-tools/pkg/logger"
	v2 "github.com/caiflower/common-tools/redis/v2"
	"github.com/caiflower/dagflow/taskx/dao"
	"github.com/caiflower/dagflow/taskx/dao/redisd"
	"github.com/caiflower/dagflow/taskx/types"
)

type RedisBackupManager struct {
	RedisClient v2.RedisClient `autowired:""`
	TaskDao     dao.TaskDAO    `autowired:""`
	KeyPrefix   string
}

func (m *RedisBackupManager) BackupTasks(ctx context.Context, cfg types.BackupConfig) (int, error) {
	if cfg.BatchSize <= 0 {
		cfg.BatchSize = 100
	}
	if len(cfg.FinalStates) == 0 {
		cfg.FinalStates = []string{string(types.TaskFailed), string(types.TaskSucceeded), string(types.TaskCancelled)}
	}

	tasks, err := m.TaskDao.GetOldTasks(ctx, cfg.FinalStates, basic.NewFromTime(time.Now().Add(-cfg.Age)))
	if err != nil {
		logger.Errorf("[RedisBackupManager] query tasks for cleanup failed: %v", err)
		return 0, err
	}
	if len(tasks) == 0 {
		return 0, nil
	}
	if len(tasks) > cfg.BatchSize {
		tasks = tasks[:cfg.BatchSize]
	}

	prefix := m.KeyPrefix
	if prefix == "" {
		prefix = redisd.DefaultKeyConfig().Prefix
	}
	scripts := redisd.GetScriptExecutor(m.RedisClient)
	for _, task := range tasks {
		if err := scripts.DeleteTaskBundle(ctx, prefix, task.ID, task.ShardID); err != nil {
			logger.Errorf("[RedisBackupManager] delete task bundle %s failed: %v", task.ID, err)
			return 0, err
		}
	}

	logger.Debugf("[RedisBackupManager] cleaned up %d expired tasks", len(tasks))
	return len(tasks), nil
}
