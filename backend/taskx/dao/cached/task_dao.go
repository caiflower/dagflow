package cached

import (
	"context"

	"github.com/caiflower/common-tools/pkg/basic"
	"github.com/caiflower/common-tools/pkg/logger"
	v2 "github.com/caiflower/common-tools/redis/v2"
	"github.com/caiflower/dagflow/taskx/dao"
	"github.com/caiflower/dagflow/taskx/dao/model"
	"github.com/caiflower/dagflow/taskx/dao/redisd"
)

type cachedTaskDAO struct {
	sql     dao.TaskDAO
	redis   dao.TaskDAO
	client  v2.RedisClient
	scripts *redisd.ScriptExecutor
	keyCfg  *redisd.KeyConfig
	cfg     *CacheConfig
	store   dao.Store
	coord   *Coordinator
}

func (d *cachedTaskDAO) GetStore() dao.Store {
	return d.store
}

func (d *cachedTaskDAO) Insert(ctx context.Context, data *model.Task) (int64, error) {
	rows, err := d.sql.Insert(ctx, data)
	if err != nil {
		return rows, err
	}
	if isExternalTx(ctx) {
		return rows, nil
	}
	cmds, cmdErr := redisd.BuildTaskInsertCmds(d.keyCfg, data)
	if cmdErr != nil {
		logger.Warn("[cachedTaskDAO] Insert build cmds failed: %v", cmdErr)
		return rows, nil
	}
	if buf := txBufferFromContext(ctx); buf != nil {
		buf.addCmds(cmds...)
		return rows, nil
	}
	if !d.coord.CanUseCache(ctx) {
		d.coord.MarkDirty()
		return rows, nil
	}
	if err := d.scripts.ExecBatch(ctx, cmds); err != nil {
		d.coord.MarkDegraded(err)
	}
	return rows, nil
}

func (d *cachedTaskDAO) GetByID(ctx context.Context, id string) (*model.Task, error) {
	if d.coord.CanUseCache(ctx) {
		task, err := d.redis.GetByID(ctx, id)
		if err != nil {
			d.coord.MarkDegraded(err)
		} else if task != nil {
			return task, nil
		}
	}

	task, err := d.sql.GetByID(ctx, id)
	if err != nil || task == nil {
		return task, err
	}
	d.backfillTask(ctx, task)
	return task, nil
}

func (d *cachedTaskDAO) GetByIDs(ctx context.Context, taskIDs []string) ([]model.Task, error) {
	if len(taskIDs) == 0 {
		return nil, nil
	}
	if !d.coord.CanUseCache(ctx) {
		return d.sql.GetByIDs(ctx, taskIDs)
	}

	cachedTasks, err := d.redis.GetByIDs(ctx, taskIDs)
	if err != nil {
		d.coord.MarkDegraded(err)
		return d.sql.GetByIDs(ctx, taskIDs)
	}

	found := make(map[string]struct{}, len(cachedTasks))
	for _, t := range cachedTasks {
		found[t.ID] = struct{}{}
	}
	var missing []string
	for _, id := range taskIDs {
		if _, ok := found[id]; !ok {
			missing = append(missing, id)
		}
	}
	if len(missing) == 0 {
		return cachedTasks, nil
	}

	sqlTasks, err := d.sql.GetByIDs(ctx, missing)
	if err != nil {
		return nil, err
	}
	for i := range sqlTasks {
		d.backfillTask(ctx, &sqlTasks[i])
	}
	return append(cachedTasks, sqlTasks...), nil
}

func (d *cachedTaskDAO) GetTodoTask(ctx context.Context, taskState []string, t basic.Time) ([]model.Task, error) {
	allShards := make([]int32, d.keyCfg.ShardCount)
	for i := 0; i < d.keyCfg.ShardCount; i++ {
		allShards[i] = int32(i)
	}
	return d.GetTodoTaskByShards(ctx, allShards, taskState, t, 0)
}

func (d *cachedTaskDAO) GetTodoTaskByShards(ctx context.Context, shardIDs []int32, taskState []string, t basic.Time, limit int) ([]model.Task, error) {
	if len(shardIDs) == 0 || len(taskState) == 0 {
		return nil, nil
	}
	if !d.coord.CanUseCache(ctx) {
		return d.sql.GetTodoTaskByShards(ctx, shardIDs, taskState, t, limit)
	}

	warmed, tasks, err := redisd.GetTodoTasksByShardsWithSentinel(
		ctx, d.client, d.keyCfg, shardIDs, taskState, t, limit, d.coord.SentinelKey(),
	)
	if err != nil {
		d.coord.MarkDegraded(err)
		return d.sql.GetTodoTaskByShards(ctx, shardIDs, taskState, t, limit)
	}
	if !warmed {
		d.coord.TriggerWarmup()
		return d.sql.GetTodoTaskByShards(ctx, shardIDs, taskState, t, limit)
	}
	return tasks, nil
}

// GetOldTasks always queries SQL because archived/expired terminal tasks may have already been evicted from Redis.
func (d *cachedTaskDAO) GetOldTasks(ctx context.Context, taskState []string, beforeCreateTime basic.Time) ([]model.Task, error) {
	return d.sql.GetOldTasks(ctx, taskState, beforeCreateTime)
}

func (d *cachedTaskDAO) CASWorkerAndState(ctx context.Context, taskID string, worker, state string, oldWorker string) (int64, error) {
	rows, err := d.sql.CASWorkerAndState(ctx, taskID, worker, state, oldWorker)
	if err != nil || rows == 0 {
		return rows, err
	}
	if isExternalTx(ctx) {
		return rows, nil
	}
	syncOp := func(opCtx context.Context) error {
		key := redisd.TaskKey(d.keyCfg.Prefix, taskID)
		_, err := d.scripts.HSetIfExists(opCtx, key, "worker", worker, "state", state)
		return err
	}
	if buf := txBufferFromContext(ctx); buf != nil {
		buf.addImperative(syncOp)
		return rows, nil
	}
	if !d.coord.CanUseCache(ctx) {
		d.coord.MarkDirty()
		return rows, nil
	}
	if err := syncOp(ctx); err != nil {
		d.coord.MarkDegraded(err)
	}
	return rows, nil
}

func (d *cachedTaskDAO) SetState(ctx context.Context, id string, state string) (int64, error) {
	rows, err := d.sql.SetState(ctx, id, state)
	if err != nil {
		return rows, err
	}
	if isExternalTx(ctx) {
		return rows, nil
	}
	if buf := txBufferFromContext(ctx); buf != nil {
		buf.addImperative(func(opCtx context.Context) error {
			return d.syncSetState(opCtx, id, state)
		})
		return rows, nil
	}
	if !d.coord.CanUseCache(ctx) {
		d.coord.MarkDirty()
		return rows, nil
	}
	if err := d.syncSetState(ctx, id, state); err != nil {
		d.coord.MarkDegraded(err)
	}
	return rows, nil
}

func (d *cachedTaskDAO) syncSetState(ctx context.Context, id, state string) error {
	updated, err := redisd.SetTaskStateIfExists(ctx, d.client, d.keyCfg, id, state)
	if err != nil {
		return err
	}
	if isTerminalState(state) {
		if updated && d.cfg.TerminalTTL > 0 {
			if err := d.scripts.ExpireTaskBundle(ctx, d.keyCfg.Prefix, id, int64(d.cfg.TerminalTTL.Seconds())); err != nil {
				return err
			}
		}
		return nil
	}
	if state == "pending" || state == "running" {
		if updated {
			return d.scripts.PersistTaskBundle(ctx, d.keyCfg.Prefix, id)
		}
		// Re-hydrate retried tasks that may have already expired from Redis.
		return d.coord.SyncTask(ctx, id)
	}
	return nil
}

func (d *cachedTaskDAO) backfillTask(ctx context.Context, task *model.Task) {
	if !d.coord.CanUseCache(ctx) {
		return
	}
	cmds, err := redisd.BuildTaskInsertCmds(d.keyCfg, task)
	if err != nil {
		logger.Warn("[cachedTaskDAO] backfillTask build cmds failed: %v", err)
		return
	}
	if isTerminalState(task.State) && d.cfg.TerminalTTL > 0 {
		if ttlSec := int64(d.cfg.TerminalTTL.Seconds()); ttlSec > 0 {
			taskKey := redisd.TaskKey(d.keyCfg.Prefix, task.ID)
			cmds = append(cmds, redisd.RedisCmd{Key: taskKey, Args: []interface{}{"EXPIRE", taskKey, ttlSec}})
		}
	}
	if err := d.scripts.ExecBatch(ctx, cmds); err != nil {
		d.coord.MarkDegraded(err)
	}
}
