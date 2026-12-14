package redisd

import (
	"context"
	"fmt"

	v2 "github.com/caiflower/common-tools/redis/v2"
	"github.com/caiflower/dagflow/taskx/dao"
	"github.com/caiflower/dagflow/taskx/dao/model"
)

type subtaskDAO struct {
	client  v2.RedisClient
	store   dao.Store
	keys    *keyBuilder
	scripts *ScriptExecutor
}

// NewSubtaskDAOWithClient creates a Redis-backed SubtaskDAO.
func NewSubtaskDAOWithClient(client v2.RedisClient) dao.SubtaskDAO {
	return NewSubtaskDAOWithConfig(client, nil)
}

// NewSubtaskDAOWithConfig creates a Redis-backed SubtaskDAO with custom key config.
func NewSubtaskDAOWithConfig(client v2.RedisClient, keyCfg *KeyConfig) dao.SubtaskDAO {
	return &subtaskDAO{
		client:  client,
		store:   NewStore(client),
		keys:    newKeyBuilder(keyCfg),
		scripts: GetScriptExecutor(client),
	}
}

// BuildSubtaskInsertCmds builds Redis commands to insert/cache subtasks and their task index entries.
func BuildSubtaskInsertCmds(keyCfg *KeyConfig, data []model.Subtask) ([]RedisCmd, error) {
	if len(data) == 0 {
		return nil, nil
	}
	kb := newKeyBuilder(keyCfg)
	cmds := make([]RedisCmd, 0, len(data)*2)
	for i := range data {
		s := &data[i]
		fields, err := toHash(s)
		if err != nil {
			return nil, fmt.Errorf("subtask toHash: %w", err)
		}
		cmds = append(cmds,
			HSetCmd(kb.subtaskKey(s.ID), fields),
			RedisCmd{Key: kb.subtaskIndexKey(s.TaskID), Args: []interface{}{"SADD", kb.subtaskIndexKey(s.TaskID), s.ID}},
		)
	}
	return cmds, nil
}

func (d *subtaskDAO) BatchInsert(ctx context.Context, data []model.Subtask) (int64, error) {
	if len(data) == 0 {
		return 0, nil
	}
	cmds := make([]RedisCmd, 0, len(data)*2)
	for i := range data {
		s := &data[i]
		fields, err := toHash(s)
		if err != nil {
			return 0, fmt.Errorf("subtask BatchInsert toHash: %w", err)
		}
		idxKey := d.keys.subtaskIndexKey(s.TaskID)
		cmds = append(cmds,
			HSetCmd(d.keys.subtaskKey(s.ID), fields),
			RedisCmd{Key: idxKey, Args: []interface{}{"SADD", idxKey, s.ID}},
		)
	}
	if batch := BatchFromContext(ctx); batch != nil {
		batch.Add(cmds...)
		return int64(len(data)), nil
	}
	if err := d.scripts.ExecBatch(ctx, cmds); err != nil {
		return 0, fmt.Errorf("subtask BatchInsert batch_exec: %w", err)
	}
	return int64(len(data)), nil
}

func (d *subtaskDAO) GetByID(ctx context.Context, id string) (*model.Subtask, error) {
	key := d.keys.subtaskKey(id)
	c := cmd(d.client)

	m, err := c.HGetAll(ctx, key).Result()
	if err != nil {
		return nil, fmt.Errorf("subtask GetByID HGetAll: %w", err)
	}
	if len(m) == 0 {
		return nil, nil
	}
	s := new(model.Subtask)
	if err := fromHash(m, s); err != nil {
		return nil, fmt.Errorf("subtask GetByID fromHash: %w", err)
	}
	if s.Status == -1 {
		return nil, nil
	}
	return s, nil
}

func (d *subtaskDAO) GetByTaskID(ctx context.Context, taskID string) ([]model.Subtask, error) {
	_, subtasks, err := getSubtasksByTaskID(ctx, d.scripts, d.keys, taskID)
	return subtasks, err
}

// GetSubtasksByTaskIDWithHit returns (indexExists, subtasks, err) for cache-aside hit detection.
func GetSubtasksByTaskIDWithHit(ctx context.Context, client v2.RedisClient, keyCfg *KeyConfig, taskID string) (bool, []model.Subtask, error) {
	return getSubtasksByTaskID(ctx, GetScriptExecutor(client), newKeyBuilder(keyCfg), taskID)
}

func getSubtasksByTaskID(ctx context.Context, scripts *ScriptExecutor, kb *keyBuilder, taskID string) (bool, []model.Subtask, error) {
	hit, maps, err := scripts.GetByIndex(ctx, kb.subtaskIndexKey(taskID), kb.prefix+":subtask:{", "}")
	if err != nil {
		return false, nil, fmt.Errorf("subtask GetByTaskID lua: %w", err)
	}
	if !hit {
		return false, nil, nil
	}
	var subtasks []model.Subtask
	for _, m := range maps {
		s := new(model.Subtask)
		if err := fromHash(m, s); err != nil {
			continue
		}
		if s.Status > 0 {
			subtasks = append(subtasks, *s)
		}
	}
	return true, subtasks, nil
}

func (d *subtaskDAO) CASWorkerAndState(ctx context.Context, id string, worker, state string, oldWorker string) (int64, error) {
	result, err := d.scripts.CASWorkerAndState(ctx, d.keys.subtaskKey(id), oldWorker, worker, state)
	if err != nil {
		return 0, fmt.Errorf("subtask CASWorkerAndState: %w", err)
	}
	return result, nil
}

func (d *subtaskDAO) CASWorkerAndRollback(ctx context.Context, id string, worker, rollback string, oldWorker string) (int64, error) {
	result, err := d.scripts.CASWorkerAndRollback(ctx, d.keys.subtaskKey(id), oldWorker, worker, rollback)
	if err != nil {
		return 0, fmt.Errorf("subtask CASWorkerAndRollback: %w", err)
	}
	return result, nil
}

func (d *subtaskDAO) GetByIDs(ctx context.Context, ids []string) ([]model.Subtask, error) {
	if len(ids) == 0 {
		return nil, nil
	}
	keys := make([]string, len(ids))
	for i, id := range ids {
		keys[i] = d.keys.subtaskKey(id)
	}
	maps, err := d.scripts.HGetAllBatch(ctx, keys)
	if err != nil {
		return nil, fmt.Errorf("subtask GetByIDs hgetall_batch: %w", err)
	}

	var subtasks []model.Subtask
	for _, m := range maps {
		if len(m) == 0 {
			continue
		}
		s := new(model.Subtask)
		if err := fromHash(m, s); err != nil {
			continue
		}
		if s.Status > 0 {
			subtasks = append(subtasks, *s)
		}
	}
	return subtasks, nil
}

func (d *subtaskDAO) SetOutputAndState(ctx context.Context, id string, output, state string) error {
	key := d.keys.subtaskKey(id)
	ts := nowTime()
	if batch := BatchFromContext(ctx); batch != nil {
		batch.Add(RedisCmd{Key: key, Args: []interface{}{"HSET", key, "output", output, "state", state, "lastRunTime", ts}})
		return nil
	}
	if err := cmd(d.client).HSet(ctx, key, map[string]interface{}{
		"output":      output,
		"state":       state,
		"lastRunTime": ts,
	}).Err(); err != nil {
		return fmt.Errorf("subtask SetOutputAndState HSet: %w", err)
	}
	return nil
}

func (d *subtaskDAO) SetRollbackAndState(ctx context.Context, id, rollback, output string) error {
	key := d.keys.subtaskKey(id)
	ts := nowTime()
	if batch := BatchFromContext(ctx); batch != nil {
		batch.Add(RedisCmd{Key: key, Args: []interface{}{"HSET", key, "rollback", rollback, "output", output, "lastRunTime", ts}})
		return nil
	}
	if err := cmd(d.client).HSet(ctx, key, map[string]interface{}{
		"rollback":    rollback,
		"output":      output,
		"lastRunTime": ts,
	}).Err(); err != nil {
		return fmt.Errorf("subtask SetRollbackAndState HSet: %w", err)
	}
	return nil
}

func (d *subtaskDAO) SetInput(ctx context.Context, id, input string) error {
	key := d.keys.subtaskKey(id)
	if batch := BatchFromContext(ctx); batch != nil {
		batch.Add(RedisCmd{Key: key, Args: []interface{}{"HSET", key, "input", input}})
		return nil
	}
	if err := cmd(d.client).HSet(ctx, key, "input", input).Err(); err != nil {
		return fmt.Errorf("subtask SetInput HSet: %w", err)
	}
	return nil
}

func (d *subtaskDAO) SetRetry(ctx context.Context, id string, retry int8) error {
	key := d.keys.subtaskKey(id)
	ts := nowTime()
	if batch := BatchFromContext(ctx); batch != nil {
		batch.Add(RedisCmd{Key: key, Args: []interface{}{"HSET", key, "retry", retry, "state", "pending", "lastRunTime", ts}})
		return nil
	}
	if err := cmd(d.client).HSet(ctx, key, map[string]interface{}{
		"retry":       retry,
		"state":       "pending",
		"lastRunTime": ts,
	}).Err(); err != nil {
		return fmt.Errorf("subtask SetRetry HSet: %w", err)
	}
	return nil
}
