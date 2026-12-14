package redisd

import (
	"context"
	"fmt"

	v2 "github.com/caiflower/common-tools/redis/v2"
	"github.com/caiflower/dagflow/taskx/dao"
	"github.com/caiflower/dagflow/taskx/dao/model"
)

type taskEdgeDAO struct {
	client  v2.RedisClient
	store   dao.Store
	keys    *keyBuilder
	scripts *ScriptExecutor
}

// NewTaskEdgeDAOWithClient creates a Redis-backed TaskEdgeDAO.
func NewTaskEdgeDAOWithClient(client v2.RedisClient) dao.TaskEdgeDAO {
	return NewTaskEdgeDAOWithConfig(client, nil)
}

// NewTaskEdgeDAOWithConfig creates a Redis-backed TaskEdgeDAO with custom key config.
func NewTaskEdgeDAOWithConfig(client v2.RedisClient, keyCfg *KeyConfig) dao.TaskEdgeDAO {
	return &taskEdgeDAO{
		client:  client,
		store:   NewStore(client),
		keys:    newKeyBuilder(keyCfg),
		scripts: GetScriptExecutor(client),
	}
}

// BuildEdgeInsertCmds builds Redis commands to insert/cache edges for taskID, storing EmptySentinel when data is empty.
func BuildEdgeInsertCmds(keyCfg *KeyConfig, taskID string, data []model.TaskEdge) ([]RedisCmd, error) {
	kb := newKeyBuilder(keyCfg)
	if len(data) == 0 {
		if taskID == "" {
			return nil, nil
		}
		idxKey := kb.edgeIndexKey(taskID)
		return []RedisCmd{{Key: idxKey, Args: []interface{}{"SADD", idxKey, EmptySentinel}}}, nil
	}
	cmds := make([]RedisCmd, 0, len(data)*2)
	for i := range data {
		e := &data[i]
		fields, err := toHash(e)
		if err != nil {
			return nil, fmt.Errorf("edge toHash: %w", err)
		}
		idxKey := kb.edgeIndexKey(e.TaskID)
		cmds = append(cmds,
			HSetCmd(kb.edgeKey(e.ID), fields),
			RedisCmd{Key: idxKey, Args: []interface{}{"SADD", idxKey, e.ID}},
		)
	}
	return cmds, nil
}

func (d *taskEdgeDAO) BatchInsert(ctx context.Context, data []model.TaskEdge) (int64, error) {
	if len(data) == 0 {
		return 0, nil
	}
	cmds := make([]RedisCmd, 0, len(data)*2)
	for i := range data {
		e := &data[i]
		fields, err := toHash(e)
		if err != nil {
			return 0, fmt.Errorf("edge BatchInsert toHash: %w", err)
		}
		idxKey := d.keys.edgeIndexKey(e.TaskID)
		cmds = append(cmds,
			HSetCmd(d.keys.edgeKey(e.ID), fields),
			RedisCmd{Key: idxKey, Args: []interface{}{"SADD", idxKey, e.ID}},
		)
	}
	if batch := BatchFromContext(ctx); batch != nil {
		batch.Add(cmds...)
		return int64(len(data)), nil
	}
	if err := d.scripts.ExecBatch(ctx, cmds); err != nil {
		return 0, fmt.Errorf("edge BatchInsert batch_exec: %w", err)
	}
	return int64(len(data)), nil
}

func (d *taskEdgeDAO) GetByTaskID(ctx context.Context, taskID string) ([]model.TaskEdge, error) {
	_, edges, err := getEdgesByTaskID(ctx, d.scripts, d.keys, taskID)
	return edges, err
}

// GetEdgesByTaskIDWithHit returns (indexExists, edges, err) for cache-aside hit detection.
func GetEdgesByTaskIDWithHit(ctx context.Context, client v2.RedisClient, keyCfg *KeyConfig, taskID string) (bool, []model.TaskEdge, error) {
	return getEdgesByTaskID(ctx, GetScriptExecutor(client), newKeyBuilder(keyCfg), taskID)
}

func getEdgesByTaskID(ctx context.Context, scripts *ScriptExecutor, kb *keyBuilder, taskID string) (bool, []model.TaskEdge, error) {
	hit, maps, err := scripts.GetByIndex(ctx, kb.edgeIndexKey(taskID), kb.prefix+":edge:{", "}")
	if err != nil {
		return false, nil, fmt.Errorf("edge GetByTaskID lua: %w", err)
	}
	if !hit {
		return false, nil, nil
	}
	var edges []model.TaskEdge
	for _, m := range maps {
		e := new(model.TaskEdge)
		if err := fromHash(m, e); err != nil {
			continue
		}
		edges = append(edges, *e)
	}
	return true, edges, nil
}
