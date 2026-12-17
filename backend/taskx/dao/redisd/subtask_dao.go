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
		keys:    newKeyBuilder(keyCfg),
		scripts: GetScriptExecutor(client),
	}
}

// BuildSubtaskInsertCmds builds Redis commands to insert/cache subtasks and their task index entries.
func BuildSubtaskInsertCmds(keyCfg *KeyConfig, data []model.Subtask) ([]RedisCmd, error) {
	return buildSubtaskInsertCmds(newKeyBuilder(keyCfg), data)
}

func buildSubtaskInsertCmds(kb *keyBuilder, data []model.Subtask) ([]RedisCmd, error) {
	if len(data) == 0 {
		return nil, nil
	}
	cmds := make([]RedisCmd, 0, len(data)*2)
	for i := range data {
		s := &data[i]
		fields, err := toHash(s)
		if err != nil {
			return nil, fmt.Errorf("subtask toHash: %w", err)
		}
		idxKey := kb.subtaskIndexKey(s.TaskID)
		cmds = append(cmds,
			HSetCmd(kb.subtaskKey(s.ID), fields),
			RedisCmd{Key: idxKey, Args: []interface{}{"SADD", idxKey, s.ID}},
		)
	}
	return cmds, nil
}

func (d *subtaskDAO) BatchInsert(ctx context.Context, data []model.Subtask) (int64, error) {
	if len(data) == 0 {
		return 0, nil
	}
	cmds, err := buildSubtaskInsertCmds(d.keys, data)
	if err != nil {
		return 0, fmt.Errorf("subtask BatchInsert: %w", err)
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
	if s.Status <= 0 {
		return nil, nil
	}
	return s, nil
}

var execCheckFields = []string{"id", "taskID", "worker", "state", "rollback", "retry", "retryInterval", "lastRunTime", "status"}

// GetExecCheckByID fetches only lightweight scheduling/idempotency fields via HMGET.
func (d *subtaskDAO) GetExecCheckByID(ctx context.Context, id string) (*model.Subtask, error) {
	key := d.keys.subtaskKey(id)
	vals, err := cmd(d.client).HMGet(ctx, key, execCheckFields...).Result()
	if err != nil {
		return nil, fmt.Errorf("subtask GetExecCheckByID HMGet: %w", err)
	}
	m := make(map[string]string, len(execCheckFields))
	for i, f := range execCheckFields {
		if i < len(vals) && vals[i] != nil {
			m[f] = toString(vals[i])
		}
	}
	if len(m) == 0 {
		return nil, nil
	}
	s := new(model.Subtask)
	if err := fromHash(m, s); err != nil {
		return nil, fmt.Errorf("subtask GetExecCheckByID fromHash: %w", err)
	}
	if s.Status <= 0 {
		return nil, nil
	}
	return s, nil
}

func (d *subtaskDAO) GetByTaskID(ctx context.Context, taskID string) ([]model.Subtask, error) {
	_, subtasks, err := getSubtasksByTaskID(ctx, d.scripts, d.keys, taskID)
	return subtasks, err
}

func (d *subtaskDAO) GetByTaskIDs(ctx context.Context, taskIDs []string) ([]model.Subtask, error) {
	_, grouped, err := getSubtasksByTaskIDs(ctx, d.scripts, d.keys, taskIDs)
	if err != nil {
		return nil, err
	}
	var out []model.Subtask
	for _, list := range grouped {
		out = append(out, list...)
	}
	return out, nil
}

// GetSubtasksByTaskIDWithHit returns (indexExists, subtasks, err) for cache-aside hit detection.
func GetSubtasksByTaskIDWithHit(ctx context.Context, client v2.RedisClient, keyCfg *KeyConfig, taskID string) (bool, []model.Subtask, error) {
	return getSubtasksByTaskID(ctx, GetScriptExecutor(client), newKeyBuilder(keyCfg), taskID)
}

// GetSubtasksByTaskIDsWithHits returns per-taskID cache hit flags and subtasks aligned with taskIDs.
func GetSubtasksByTaskIDsWithHits(ctx context.Context, client v2.RedisClient, keyCfg *KeyConfig, taskIDs []string) ([]bool, [][]model.Subtask, error) {
	return getSubtasksByTaskIDs(ctx, GetScriptExecutor(client), newKeyBuilder(keyCfg), taskIDs)
}

func getSubtasksByTaskID(ctx context.Context, scripts *ScriptExecutor, kb *keyBuilder, taskID string) (bool, []model.Subtask, error) {
	hit, maps, err := scripts.GetByIndex(ctx, kb.subtaskIndexKey(taskID), kb.prefix+":subtask:{", "}")
	if err != nil {
		return false, nil, fmt.Errorf("subtask GetByTaskID lua: %w", err)
	}
	if !hit {
		return false, nil, nil
	}
	return true, decodeActiveSubtasks(maps), nil
}

func getSubtasksByTaskIDs(ctx context.Context, scripts *ScriptExecutor, kb *keyBuilder, taskIDs []string) ([]bool, [][]model.Subtask, error) {
	if len(taskIDs) == 0 {
		return nil, nil, nil
	}
	indexKeys := make([]string, len(taskIDs))
	for i, tid := range taskIDs {
		indexKeys[i] = kb.subtaskIndexKey(tid)
	}
	hits, groups, err := scripts.GetByIndexes(ctx, indexKeys, kb.prefix+":subtask:{", "}")
	if err != nil {
		return nil, nil, fmt.Errorf("subtask GetByTaskIDs lua: %w", err)
	}
	out := make([][]model.Subtask, len(taskIDs))
	for i, maps := range groups {
		if hits[i] && len(maps) > 0 {
			out[i] = decodeActiveSubtasks(maps)
		}
	}
	return hits, out, nil
}

func decodeActiveSubtasks(maps []map[string]string) []model.Subtask {
	subtasks := make([]model.Subtask, 0, len(maps))
	for _, m := range maps {
		s := new(model.Subtask)
		if err := fromHash(m, s); err != nil {
			continue
		}
		if s.Status > 0 {
			subtasks = append(subtasks, *s)
		}
	}
	return subtasks
}

func (d *subtaskDAO) CASWorkerAndState(ctx context.Context, id string, worker, state string, oldWorker string) (int64, error) {
	result, err := d.scripts.CASWorkerAndState(ctx, d.keys.subtaskKey(id), oldWorker, worker, state)
	if err != nil {
		return 0, fmt.Errorf("subtask CASWorkerAndState: %w", err)
	}
	return result, nil
}

func (d *subtaskDAO) CASWorkerStateAndInput(ctx context.Context, id string, worker, state, input string, oldWorker string) (int64, error) {
	result, err := d.scripts.CASWorkerStateAndInput(ctx, d.keys.subtaskKey(id), oldWorker, worker, state, input)
	if err != nil {
		return 0, fmt.Errorf("subtask CASWorkerStateAndInput: %w", err)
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

func (d *subtaskDAO) setFields(ctx context.Context, id, op string, kvPairs ...interface{}) error {
	key := d.keys.subtaskKey(id)
	kvPairs = encodeHashPairs(kvPairs)
	if batch := BatchFromContext(ctx); batch != nil {
		args := make([]interface{}, 0, 2+len(kvPairs))
		args = append(args, "HSET", key)
		args = append(args, kvPairs...)
		batch.Add(RedisCmd{Key: key, Args: args})
		return nil
	}
	if err := cmd(d.client).HSet(ctx, key, kvPairs...).Err(); err != nil {
		return fmt.Errorf("subtask %s HSet: %w", op, err)
	}
	return nil
}

func (d *subtaskDAO) SetOutputAndState(ctx context.Context, id string, output, state string) error {
	if BatchFromContext(ctx) == nil {
		key := d.keys.subtaskKey(id)
		if state == "succeeded" || state == "failed" {
			if _, err := d.scripts.SetOutputAndStateNotCancelled(ctx, key, output, state, NowTime()); err != nil {
				return fmt.Errorf("subtask SetOutputAndState: %w", err)
			}
			return nil
		}
		if _, err := d.scripts.HSetIfExistsNotCancelled(ctx, key, "output", output, "state", state, "lastRunTime", NowTime()); err != nil {
			return fmt.Errorf("subtask SetOutputAndState: %w", err)
		}
		return nil
	}
	return d.setFields(ctx, id, "SetOutputAndState", "output", output, "state", state, "lastRunTime", NowTime())
}

func (d *subtaskDAO) SetRollbackAndState(ctx context.Context, id, rollback, output string) error {
	if BatchFromContext(ctx) == nil {
		if _, err := d.scripts.HSetIfExistsNotCancelled(ctx, d.keys.subtaskKey(id), "rollback", rollback, "output", output, "lastRunTime", NowTime()); err != nil {
			return fmt.Errorf("subtask SetRollbackAndState: %w", err)
		}
		return nil
	}
	return d.setFields(ctx, id, "SetRollbackAndState", "rollback", rollback, "output", output, "lastRunTime", NowTime())
}

func (d *subtaskDAO) SetInput(ctx context.Context, id, input string) error {
	if BatchFromContext(ctx) == nil {
		if _, err := d.scripts.HSetIfExistsNotCancelled(ctx, d.keys.subtaskKey(id), "input", input); err != nil {
			return fmt.Errorf("subtask SetInput: %w", err)
		}
		return nil
	}
	return d.setFields(ctx, id, "SetInput", "input", input)
}

func (d *subtaskDAO) SetRetry(ctx context.Context, id string, retry int8) error {
	if BatchFromContext(ctx) == nil {
		if _, err := d.scripts.SetRetryNotCancelled(ctx, d.keys.subtaskKey(id), retry, NowTime()); err != nil {
			return fmt.Errorf("subtask SetRetry: %w", err)
		}
		return nil
	}
	return d.setFields(ctx, id, "SetRetry", "retry", retry, "state", "pending", "callbackToken", "", "lastRunTime", NowTime())
}

func (d *subtaskDAO) SetCallbackToken(ctx context.Context, id, callbackToken string) (int64, error) {
	result, err := d.scripts.CASSetCallbackToken(ctx, d.keys.subtaskKey(id), callbackToken, NowTime())
	if err != nil {
		return 0, fmt.Errorf("subtask SetCallbackToken: %w", err)
	}
	return result, nil
}

func (d *subtaskDAO) SetWaiting(ctx context.Context, id, callbackToken string) (int64, error) {
	result, err := d.scripts.CASSetWaiting(ctx, d.keys.subtaskKey(id), callbackToken, NowTime())
	if err != nil {
		return 0, fmt.Errorf("subtask SetWaiting: %w", err)
	}
	return result, nil
}

func (d *subtaskDAO) CASCompleteAsync(ctx context.Context, id, callbackToken, output, state string) (int64, error) {
	result, err := d.scripts.CASCompleteAsync(ctx, d.keys.subtaskKey(id), callbackToken, output, state, NowTime())
	if err != nil {
		return 0, fmt.Errorf("subtask CASCompleteAsync: %w", err)
	}
	return result, nil
}

func (d *subtaskDAO) CASRetryAsync(ctx context.Context, id, callbackToken, output string, newRetry int8) (int64, error) {
	result, err := d.scripts.CASRetryAsync(ctx, d.keys.subtaskKey(id), callbackToken, output, newRetry, NowTime())
	if err != nil {
		return 0, fmt.Errorf("subtask CASRetryAsync: %w", err)
	}
	return result, nil
}

func (d *subtaskDAO) CASCancelPending(ctx context.Context, id, output string) (int64, error) {
	result, err := d.scripts.CASCancelPending(ctx, d.keys.subtaskKey(id), output, NowTime())
	if err != nil {
		return 0, fmt.Errorf("subtask CASCancelPending: %w", err)
	}
	return result, nil
}

func (d *subtaskDAO) CASCancelActive(ctx context.Context, id, output string) (int64, error) {
	result, err := d.scripts.CASCancelActive(ctx, d.keys.subtaskKey(id), output, NowTime())
	if err != nil {
		return 0, fmt.Errorf("subtask CASCancelActive: %w", err)
	}
	return result, nil
}

func (d *subtaskDAO) CASRevertCancelledToPending(ctx context.Context, id, output string) (int64, error) {
	result, err := d.scripts.CASRevertCancelledToPending(ctx, d.keys.subtaskKey(id), output, NowTime())
	if err != nil {
		return 0, fmt.Errorf("subtask CASRevertCancelledToPending: %w", err)
	}
	return result, nil
}
