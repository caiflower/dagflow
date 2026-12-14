package cached

import (
	"context"

	"github.com/caiflower/common-tools/pkg/logger"
	v2 "github.com/caiflower/common-tools/redis/v2"
	"github.com/caiflower/dagflow/taskx/dao"
	"github.com/caiflower/dagflow/taskx/dao/model"
	"github.com/caiflower/dagflow/taskx/dao/redisd"
)

type cachedSubtaskDAO struct {
	sql     dao.SubtaskDAO
	redis   dao.SubtaskDAO
	client  v2.RedisClient
	scripts *redisd.ScriptExecutor
	keyCfg  *redisd.KeyConfig
	coord   *Coordinator
}

func (d *cachedSubtaskDAO) BatchInsert(ctx context.Context, data []model.Subtask) (int64, error) {
	rows, err := d.sql.BatchInsert(ctx, data)
	if err != nil || len(data) == 0 {
		return rows, err
	}
	if isExternalTx(ctx) {
		return rows, nil
	}
	cmds, cmdErr := redisd.BuildSubtaskInsertCmds(d.keyCfg, data)
	if cmdErr != nil {
		logger.Warn("[cachedSubtaskDAO] BatchInsert build cmds failed: %v", cmdErr)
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

func (d *cachedSubtaskDAO) GetByID(ctx context.Context, id string) (*model.Subtask, error) {
	if d.coord.CanUseCache(ctx) {
		s, err := d.redis.GetByID(ctx, id)
		if err != nil {
			d.coord.MarkDegraded(err)
		} else if s != nil {
			return s, nil
		}
	}

	s, err := d.sql.GetByID(ctx, id)
	if err != nil || s == nil {
		return s, err
	}
	d.backfillSubtasks(ctx, []model.Subtask{*s})
	return s, nil
}

func (d *cachedSubtaskDAO) GetByTaskID(ctx context.Context, taskID string) ([]model.Subtask, error) {
	if d.coord.CanUseCache(ctx) {
		hit, subtasks, err := redisd.GetSubtasksByTaskIDWithHit(ctx, d.client, d.keyCfg, taskID)
		if err != nil {
			d.coord.MarkDegraded(err)
		} else if hit && len(subtasks) > 0 {
			return subtasks, nil
		}
	}

	subtasks, err := d.sql.GetByTaskID(ctx, taskID)
	if err != nil || len(subtasks) == 0 {
		return subtasks, err
	}
	d.backfillSubtasks(ctx, subtasks)
	return subtasks, nil
}

func (d *cachedSubtaskDAO) GetByIDs(ctx context.Context, ids []string) ([]model.Subtask, error) {
	if len(ids) == 0 {
		return nil, nil
	}
	if !d.coord.CanUseCache(ctx) {
		return d.sql.GetByIDs(ctx, ids)
	}

	cachedSubs, err := d.redis.GetByIDs(ctx, ids)
	if err != nil {
		d.coord.MarkDegraded(err)
		return d.sql.GetByIDs(ctx, ids)
	}

	found := make(map[string]struct{}, len(cachedSubs))
	for _, s := range cachedSubs {
		found[s.ID] = struct{}{}
	}
	var missing []string
	for _, id := range ids {
		if _, ok := found[id]; !ok {
			missing = append(missing, id)
		}
	}
	if len(missing) == 0 {
		return cachedSubs, nil
	}

	sqlSubs, err := d.sql.GetByIDs(ctx, missing)
	if err != nil {
		return nil, err
	}
	if len(sqlSubs) > 0 {
		d.backfillSubtasks(ctx, sqlSubs)
	}
	return append(cachedSubs, sqlSubs...), nil
}

func (d *cachedSubtaskDAO) CASWorkerAndState(ctx context.Context, id string, worker, state string, oldWorker string) (int64, error) {
	rows, err := d.sql.CASWorkerAndState(ctx, id, worker, state, oldWorker)
	if err != nil || rows == 0 {
		return rows, err
	}
	if isExternalTx(ctx) {
		return rows, nil
	}
	d.syncFieldsIfExists(ctx, id, "worker", worker, "state", state)
	return rows, nil
}

func (d *cachedSubtaskDAO) CASWorkerAndRollback(ctx context.Context, id string, worker, rollback string, oldWorker string) (int64, error) {
	rows, err := d.sql.CASWorkerAndRollback(ctx, id, worker, rollback, oldWorker)
	if err != nil || rows == 0 {
		return rows, err
	}
	if isExternalTx(ctx) {
		return rows, nil
	}
	d.syncFieldsIfExists(ctx, id, "worker", worker, "rollback", rollback)
	return rows, nil
}

func (d *cachedSubtaskDAO) SetOutputAndState(ctx context.Context, id string, output, state string) error {
	if err := d.sql.SetOutputAndState(ctx, id, output, state); err != nil {
		return err
	}
	if isExternalTx(ctx) {
		return nil
	}
	d.syncFieldsIfExists(ctx, id, "output", output, "state", state, "lastRunTime", redisd.NowTime())
	return nil
}

func (d *cachedSubtaskDAO) SetRollbackAndState(ctx context.Context, id, rollback, output string) error {
	if err := d.sql.SetRollbackAndState(ctx, id, rollback, output); err != nil {
		return err
	}
	if isExternalTx(ctx) {
		return nil
	}
	d.syncFieldsIfExists(ctx, id, "rollback", rollback, "output", output, "lastRunTime", redisd.NowTime())
	return nil
}

func (d *cachedSubtaskDAO) SetInput(ctx context.Context, id, input string) error {
	if err := d.sql.SetInput(ctx, id, input); err != nil {
		return err
	}
	if isExternalTx(ctx) {
		return nil
	}
	d.syncFieldsIfExists(ctx, id, "input", input)
	return nil
}

func (d *cachedSubtaskDAO) SetRetry(ctx context.Context, id string, retry int8) error {
	if err := d.sql.SetRetry(ctx, id, retry); err != nil {
		return err
	}
	if isExternalTx(ctx) {
		return nil
	}
	d.syncFieldsIfExists(ctx, id, "retry", retry, "state", "pending", "lastRunTime", redisd.NowTime())
	return nil
}

func (d *cachedSubtaskDAO) syncFieldsIfExists(ctx context.Context, id string, kvPairs ...interface{}) {
	pairsCopy := make([]interface{}, len(kvPairs))
	copy(pairsCopy, kvPairs)
	syncOp := func(opCtx context.Context) error {
		key := redisd.SubtaskKey(d.keyCfg.Prefix, id)
		_, err := d.scripts.HSetIfExists(opCtx, key, pairsCopy...)
		return err
	}
	if buf := txBufferFromContext(ctx); buf != nil {
		buf.addImperative(syncOp)
		return
	}
	if !d.coord.CanUseCache(ctx) {
		d.coord.MarkDirty()
		return
	}
	if err := syncOp(ctx); err != nil {
		d.coord.MarkDegraded(err)
	}
}

func (d *cachedSubtaskDAO) backfillSubtasks(ctx context.Context, subtasks []model.Subtask) {
	if !d.coord.CanUseCache(ctx) || len(subtasks) == 0 {
		return
	}
	cmds, err := redisd.BuildSubtaskInsertCmds(d.keyCfg, subtasks)
	if err != nil {
		logger.Warn("[cachedSubtaskDAO] backfillSubtasks build cmds failed: %v", err)
		return
	}
	ttlByTask := make(map[string]int64)
	for i := range subtasks {
		s := &subtasks[i]
		ttlSec, seen := ttlByTask[s.TaskID]
		if !seen {
			ttlSec = d.coord.BackfillTTLForTask(ctx, s.TaskID)
			ttlByTask[s.TaskID] = ttlSec
			if ttlSec > 0 {
				idxKey := redisd.SubtaskIndexKey(d.keyCfg.Prefix, s.TaskID)
				cmds = append(cmds, redisd.RedisCmd{Key: idxKey, Args: []interface{}{"EXPIRE", idxKey, ttlSec}})
			}
		}
		if ttlSec > 0 {
			subKey := redisd.SubtaskKey(d.keyCfg.Prefix, s.ID)
			cmds = append(cmds, redisd.RedisCmd{Key: subKey, Args: []interface{}{"EXPIRE", subKey, ttlSec}})
		}
	}
	if err := d.scripts.ExecBatch(ctx, cmds); err != nil {
		d.coord.MarkDegraded(err)
	}
}
