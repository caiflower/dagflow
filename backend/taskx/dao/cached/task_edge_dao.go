package cached

import (
	"context"

	"github.com/caiflower/common-tools/pkg/logger"
	v2 "github.com/caiflower/common-tools/redis/v2"
	"github.com/caiflower/dagflow/taskx/dao"
	"github.com/caiflower/dagflow/taskx/dao/model"
	"github.com/caiflower/dagflow/taskx/dao/redisd"
)

type cachedTaskEdgeDAO struct {
	sql     dao.TaskEdgeDAO
	client  v2.RedisClient
	scripts *redisd.ScriptExecutor
	keyCfg  *redisd.KeyConfig
	coord   *Coordinator
}

func (d *cachedTaskEdgeDAO) BatchInsert(ctx context.Context, data []model.TaskEdge) (int64, error) {
	rows, err := d.sql.BatchInsert(ctx, data)
	if err != nil || len(data) == 0 {
		return rows, err
	}
	if isExternalTx(ctx) {
		return rows, nil
	}
	cmds, cmdErr := redisd.BuildEdgeInsertCmds(d.keyCfg, "", data)
	if cmdErr != nil {
		logger.Warnf("[cachedTaskEdgeDAO] BatchInsert build cmds failed: %v", cmdErr)
		return rows, nil
	}
	syncCmds(ctx, d.scripts, d.coord, cmds)
	return rows, nil
}

func (d *cachedTaskEdgeDAO) GetByTaskID(ctx context.Context, taskID string) ([]model.TaskEdge, error) {
	if d.coord.CanUseCache(ctx) {
		hit, edges, err := redisd.GetEdgesByTaskIDWithHit(ctx, d.client, d.keyCfg, taskID)
		if err != nil {
			d.coord.MarkDegraded(err)
		} else if hit {
			return edges, nil
		}
	}

	edges, err := d.sql.GetByTaskID(ctx, taskID)
	if err != nil {
		return nil, err
	}
	d.backfillEdges(ctx, taskID, edges)
	return edges, nil
}

func (d *cachedTaskEdgeDAO) GetByTaskIDs(ctx context.Context, taskIDs []string) ([]model.TaskEdge, error) {
	if len(taskIDs) == 0 {
		return nil, nil
	}
	if !d.coord.CanUseCache(ctx) {
		return d.sql.GetByTaskIDs(ctx, taskIDs)
	}

	hits, groups, err := redisd.GetEdgesByTaskIDsWithHits(ctx, d.client, d.keyCfg, taskIDs)
	if err != nil {
		d.coord.MarkDegraded(err)
		return d.sql.GetByTaskIDs(ctx, taskIDs)
	}

	var result []model.TaskEdge
	var missing []string
	for i, tid := range taskIDs {
		if hits[i] {
			result = append(result, groups[i]...)
		} else {
			missing = append(missing, tid)
		}
	}
	if len(missing) == 0 {
		return result, nil
	}

	sqlEdges, err := d.sql.GetByTaskIDs(ctx, missing)
	if err != nil {
		return nil, err
	}
	byTask := make(map[string][]model.TaskEdge, len(missing))
	for _, e := range sqlEdges {
		byTask[e.TaskID] = append(byTask[e.TaskID], e)
	}
	for _, tid := range missing {
		d.backfillEdges(ctx, tid, byTask[tid])
	}
	return append(result, sqlEdges...), nil
}

func (d *cachedTaskEdgeDAO) backfillEdges(ctx context.Context, taskID string, edges []model.TaskEdge) {
	if !d.coord.CanUseCache(ctx) {
		return
	}
	cmds, err := redisd.BuildEdgeInsertCmds(d.keyCfg, taskID, edges)
	if err != nil {
		logger.Warnf("[cachedTaskEdgeDAO] backfillEdges build cmds failed: %v", err)
		return
	}
	if ttlSec := d.coord.BackfillTTLForTask(ctx, taskID); ttlSec > 0 {
		cmds = append(cmds, expireCmd(redisd.EdgeIndexKey(d.keyCfg.Prefix, taskID), ttlSec))
		for i := range edges {
			cmds = append(cmds, expireCmd(redisd.EdgeKey(d.keyCfg.Prefix, edges[i].ID), ttlSec))
		}
	}
	if err := d.scripts.ExecBatch(ctx, cmds); err != nil {
		d.coord.MarkDegraded(err)
	}
}
