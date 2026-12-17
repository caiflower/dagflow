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
		logger.Warnf("[cachedSubtaskDAO] BatchInsert build cmds failed: %v", cmdErr)
		return rows, nil
	}
	syncCmds(ctx, d.scripts, d.coord, cmds)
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

func (d *cachedSubtaskDAO) GetExecCheckByID(ctx context.Context, id string) (*model.Subtask, error) {
	if d.coord.CanUseCache(ctx) {
		s, err := d.redis.GetExecCheckByID(ctx, id)
		if err != nil {
			d.coord.MarkDegraded(err)
		} else if s != nil {
			return s, nil
		}
	}
	return d.sql.GetExecCheckByID(ctx, id)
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

func (d *cachedSubtaskDAO) GetByTaskIDs(ctx context.Context, taskIDs []string) ([]model.Subtask, error) {
	if len(taskIDs) == 0 {
		return nil, nil
	}
	if !d.coord.CanUseCache(ctx) {
		return d.sql.GetByTaskIDs(ctx, taskIDs)
	}

	hits, groups, err := redisd.GetSubtasksByTaskIDsWithHits(ctx, d.client, d.keyCfg, taskIDs)
	if err != nil {
		d.coord.MarkDegraded(err)
		return d.sql.GetByTaskIDs(ctx, taskIDs)
	}

	var result []model.Subtask
	var missing []string
	for i, tid := range taskIDs {
		if hits[i] && len(groups[i]) > 0 {
			result = append(result, groups[i]...)
		} else {
			missing = append(missing, tid)
		}
	}
	if len(missing) == 0 {
		return result, nil
	}

	sqlSubs, err := d.sql.GetByTaskIDs(ctx, missing)
	if err != nil {
		return nil, err
	}
	if len(sqlSubs) > 0 {
		d.backfillSubtasks(ctx, sqlSubs)
	}
	return append(result, sqlSubs...), nil
}

func (d *cachedSubtaskDAO) CASWorkerAndState(ctx context.Context, id string, worker, state string, oldWorker string) (int64, error) {
	rows, err := d.sql.CASWorkerAndState(ctx, id, worker, state, oldWorker)
	if err != nil || rows == 0 {
		return rows, err
	}
	if isExternalTx(ctx) {
		return rows, nil
	}
	d.syncFieldsIfExistsNotCancelled(ctx, id, "worker", worker, "state", state)
	return rows, nil
}

func (d *cachedSubtaskDAO) CASWorkerStateAndInput(ctx context.Context, id string, worker, state, input string, oldWorker string) (int64, error) {
	rows, err := d.sql.CASWorkerStateAndInput(ctx, id, worker, state, input, oldWorker)
	if err != nil || rows == 0 {
		return rows, err
	}
	if isExternalTx(ctx) {
		return rows, nil
	}
	d.syncFieldsIfExistsNotCancelled(ctx, id, "worker", worker, "state", state, "input", input)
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
	d.syncFieldsIfExistsNotCancelled(ctx, id, "worker", worker, "rollback", rollback)
	return rows, nil
}

func (d *cachedSubtaskDAO) SetOutputAndState(ctx context.Context, id string, output, state string) error {
	if err := d.sql.SetOutputAndState(ctx, id, output, state); err != nil {
		return err
	}
	if isExternalTx(ctx) {
		return nil
	}
	if state == "succeeded" || state == "failed" {
		syncOp(ctx, d.coord, func(opCtx context.Context) error {
			key := redisd.SubtaskKey(d.keyCfg.Prefix, id)
			_, err := d.scripts.SetOutputAndStateNotCancelled(opCtx, key, output, state, redisd.NowTime())
			return err
		})
		return nil
	}
	d.syncFieldsIfExistsNotCancelled(ctx, id, "output", output, "state", state, "lastRunTime", redisd.NowTime())
	return nil
}

func (d *cachedSubtaskDAO) SetRollbackAndState(ctx context.Context, id, rollback, output string) error {
	if err := d.sql.SetRollbackAndState(ctx, id, rollback, output); err != nil {
		return err
	}
	if isExternalTx(ctx) {
		return nil
	}
	d.syncFieldsIfExistsNotCancelled(ctx, id, "rollback", rollback, "output", output, "lastRunTime", redisd.NowTime())
	return nil
}

func (d *cachedSubtaskDAO) SetInput(ctx context.Context, id, input string) error {
	if err := d.sql.SetInput(ctx, id, input); err != nil {
		return err
	}
	if isExternalTx(ctx) {
		return nil
	}
	d.syncFieldsIfExistsNotCancelled(ctx, id, "input", input)
	return nil
}

func (d *cachedSubtaskDAO) SetRetry(ctx context.Context, id string, retry int8) error {
	if err := d.sql.SetRetry(ctx, id, retry); err != nil {
		return err
	}
	if isExternalTx(ctx) {
		return nil
	}
	syncOp(ctx, d.coord, func(opCtx context.Context) error {
		key := redisd.SubtaskKey(d.keyCfg.Prefix, id)
		_, err := d.scripts.SetRetryNotCancelled(opCtx, key, retry, redisd.NowTime())
		return err
	})
	return nil
}

func (d *cachedSubtaskDAO) SetCallbackToken(ctx context.Context, id, callbackToken string) (int64, error) {
	rows, err := d.sql.SetCallbackToken(ctx, id, callbackToken)
	if err != nil || rows == 0 {
		return rows, err
	}
	if isExternalTx(ctx) {
		return rows, nil
	}
	d.syncFieldsIfExistsNotCancelled(ctx, id, "state", "running", "callbackToken", callbackToken, "lastRunTime", redisd.NowTime())
	return rows, nil
}

func (d *cachedSubtaskDAO) SetWaiting(ctx context.Context, id, callbackToken string) (int64, error) {
	rows, err := d.sql.SetWaiting(ctx, id, callbackToken)
	if err != nil || rows == 0 {
		return rows, err
	}
	if isExternalTx(ctx) {
		return rows, nil
	}
	d.syncFieldsIfExistsNotCancelled(ctx, id,
		"state", "waiting",
		"callbackToken", callbackToken,
		"lastRunTime", redisd.NowTime(),
	)
	return rows, nil
}

func (d *cachedSubtaskDAO) CASCompleteAsync(ctx context.Context, id, callbackToken, output, state string) (int64, error) {
	rows, err := d.sql.CASCompleteAsync(ctx, id, callbackToken, output, state)
	if err != nil || rows == 0 {
		return rows, err
	}
	if isExternalTx(ctx) {
		return rows, nil
	}
	d.syncFieldsIfExistsNotCancelled(ctx, id,
		"output", output,
		"state", state,
		"callbackToken", "",
		"lastRunTime", redisd.NowTime(),
	)
	return rows, nil
}

func (d *cachedSubtaskDAO) CASRetryAsync(ctx context.Context, id, callbackToken, output string, newRetry int8) (int64, error) {
	rows, err := d.sql.CASRetryAsync(ctx, id, callbackToken, output, newRetry)
	if err != nil || rows == 0 {
		return rows, err
	}
	if isExternalTx(ctx) {
		return rows, nil
	}
	d.syncFieldsIfExistsNotCancelled(ctx, id,
		"output", output,
		"state", "pending",
		"retry", newRetry,
		"callbackToken", "",
		"lastRunTime", redisd.NowTime(),
	)
	return rows, nil
}

func (d *cachedSubtaskDAO) CASCancelPending(ctx context.Context, id, output string) (int64, error) {
	rows, err := d.sql.CASCancelPending(ctx, id, output)
	if err != nil || rows == 0 {
		return rows, err
	}
	if isExternalTx(ctx) {
		return rows, nil
	}
	d.syncFieldsIfExists(ctx, id,
		"output", output,
		"state", "cancelled",
		"lastRunTime", redisd.NowTime(),
	)
	return rows, nil
}

func (d *cachedSubtaskDAO) CASCancelActive(ctx context.Context, id, output string) (int64, error) {
	rows, err := d.sql.CASCancelActive(ctx, id, output)
	if err != nil || rows == 0 {
		return rows, err
	}
	if isExternalTx(ctx) {
		return rows, nil
	}
	d.syncFieldsIfExists(ctx, id,
		"output", output,
		"state", "cancelled",
		"lastRunTime", redisd.NowTime(),
	)
	return rows, nil
}

func (d *cachedSubtaskDAO) CASRevertCancelledToPending(ctx context.Context, id, output string) (int64, error) {
	rows, err := d.sql.CASRevertCancelledToPending(ctx, id, output)
	if err != nil || rows == 0 {
		return rows, err
	}
	if isExternalTx(ctx) {
		return rows, nil
	}
	d.syncFieldsIfExists(ctx, id,
		"output", output,
		"state", "pending",
		"lastRunTime", redisd.NowTime(),
	)
	return rows, nil
}

func (d *cachedSubtaskDAO) syncFieldsIfExists(ctx context.Context, id string, kvPairs ...interface{}) {
	pairsCopy := make([]interface{}, len(kvPairs))
	copy(pairsCopy, kvPairs)
	syncOp(ctx, d.coord, func(opCtx context.Context) error {
		key := redisd.SubtaskKey(d.keyCfg.Prefix, id)
		_, err := d.scripts.HSetIfExists(opCtx, key, pairsCopy...)
		return err
	})
}

// syncFieldsIfExistsNotCancelled writes fields to the cached subtask hash unless its state is already cancelled.
func (d *cachedSubtaskDAO) syncFieldsIfExistsNotCancelled(ctx context.Context, id string, kvPairs ...interface{}) {
	pairsCopy := make([]interface{}, len(kvPairs))
	copy(pairsCopy, kvPairs)
	syncOp(ctx, d.coord, func(opCtx context.Context) error {
		key := redisd.SubtaskKey(d.keyCfg.Prefix, id)
		_, err := d.scripts.HSetIfExistsNotCancelled(opCtx, key, pairsCopy...)
		return err
	})
}

func (d *cachedSubtaskDAO) backfillSubtasks(ctx context.Context, subtasks []model.Subtask) {
	if !d.coord.CanUseCache(ctx) || len(subtasks) == 0 {
		return
	}
	cmds, err := redisd.BuildSubtaskInsertCmds(d.keyCfg, subtasks)
	if err != nil {
		logger.Warnf("[cachedSubtaskDAO] backfillSubtasks build cmds failed: %v", err)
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
				cmds = append(cmds, expireCmd(redisd.SubtaskIndexKey(d.keyCfg.Prefix, s.TaskID), ttlSec))
			}
		}
		if ttlSec > 0 {
			cmds = append(cmds, expireCmd(redisd.SubtaskKey(d.keyCfg.Prefix, s.ID), ttlSec))
		}
	}
	if err := d.scripts.ExecBatch(ctx, cmds); err != nil {
		d.coord.MarkDegraded(err)
	}
}
