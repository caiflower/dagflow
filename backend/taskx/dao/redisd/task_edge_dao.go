package redisd

import (
	"context"
	"errors"
	"fmt"

	"github.com/caiflower/common-tools/pkg/json"
	v2 "github.com/caiflower/common-tools/redis/v2"
	"github.com/caiflower/dagflow/taskx/dao"
	"github.com/caiflower/dagflow/taskx/dao/model"
	"github.com/redis/go-redis/v9"
)

type taskEdgeDAO struct {
	client  v2.RedisClient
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
		keys:    newKeyBuilder(keyCfg),
		scripts: GetScriptExecutor(client),
	}
}

// BuildEdgeInsertCmds builds Redis SET commands replacing each task's full edge list as a single JSON array String.
// Callers must pass the complete edge slice for each taskID. When data is empty and taskID is non-empty,
// it stores "[]" so cache hits on 0-edge DAGs are distinguished from misses.
func BuildEdgeInsertCmds(keyCfg *KeyConfig, taskID string, data []model.TaskEdge) ([]RedisCmd, error) {
	return buildEdgeInsertCmds(newKeyBuilder(keyCfg), taskID, data)
}

func buildEdgeInsertCmds(kb *keyBuilder, taskID string, data []model.TaskEdge) ([]RedisCmd, error) {
	if len(data) == 0 {
		if taskID == "" {
			return nil, nil
		}
		key := kb.edgeIndexKey(taskID)
		return []RedisCmd{{Key: key, Args: []interface{}{"SET", key, "[]"}}}, nil
	}

	order := make([]string, 0, 1)
	grouped := make(map[string][]model.TaskEdge)
	for i := range data {
		tid := data[i].TaskID
		if tid == "" {
			tid = taskID
		}
		if _, exists := grouped[tid]; !exists {
			order = append(order, tid)
		}
		grouped[tid] = append(grouped[tid], data[i])
	}

	cmds := make([]RedisCmd, 0, len(order))
	for _, tid := range order {
		raw, err := json.Marshal(grouped[tid])
		if err != nil {
			return nil, fmt.Errorf("edge marshal task %s: %w", tid, err)
		}
		key := kb.edgeIndexKey(tid)
		cmds = append(cmds, RedisCmd{Key: key, Args: []interface{}{"SET", key, encodeStoredValue(string(raw))}})
	}
	return cmds, nil
}

func (d *taskEdgeDAO) BatchInsert(ctx context.Context, data []model.TaskEdge) (int64, error) {
	if len(data) == 0 {
		return 0, nil
	}
	cmds, err := buildEdgeInsertCmds(d.keys, "", data)
	if err != nil {
		return 0, fmt.Errorf("edge BatchInsert: %w", err)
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
	_, edges, err := getEdgesByTaskID(ctx, d.client, d.keys, taskID)
	return edges, err
}

func (d *taskEdgeDAO) GetByTaskIDs(ctx context.Context, taskIDs []string) ([]model.TaskEdge, error) {
	_, grouped, err := getEdgesByTaskIDs(ctx, d.client, d.keys, taskIDs)
	if err != nil {
		return nil, err
	}
	var out []model.TaskEdge
	for _, list := range grouped {
		out = append(out, list...)
	}
	return out, nil
}

// GetEdgesByTaskIDWithHit returns (keyExists, edges, err) for cache-aside hit detection.
func GetEdgesByTaskIDWithHit(ctx context.Context, client v2.RedisClient, keyCfg *KeyConfig, taskID string) (bool, []model.TaskEdge, error) {
	return getEdgesByTaskID(ctx, client, newKeyBuilder(keyCfg), taskID)
}

// GetEdgesByTaskIDsWithHits returns per-taskID cache hit flags and edges aligned with taskIDs.
func GetEdgesByTaskIDsWithHits(ctx context.Context, client v2.RedisClient, keyCfg *KeyConfig, taskIDs []string) ([]bool, [][]model.TaskEdge, error) {
	return getEdgesByTaskIDs(ctx, client, newKeyBuilder(keyCfg), taskIDs)
}

func getEdgesByTaskID(ctx context.Context, client v2.RedisClient, kb *keyBuilder, taskID string) (bool, []model.TaskEdge, error) {
	raw, err := cmd(client).Get(ctx, kb.edgeIndexKey(taskID)).Result()
	if errors.Is(err, redis.Nil) {
		return false, nil, nil
	}
	if err != nil {
		return false, nil, fmt.Errorf("edge GetByTaskID: %w", err)
	}
	edges, err := decodeEdgesJSON(raw)
	if err != nil {
		return false, nil, err
	}
	return true, edges, nil
}

func getEdgesByTaskIDs(ctx context.Context, client v2.RedisClient, kb *keyBuilder, taskIDs []string) ([]bool, [][]model.TaskEdge, error) {
	if len(taskIDs) == 0 {
		return nil, nil, nil
	}
	pipe := cmd(client).Pipeline()
	cmds := make([]*redis.StringCmd, len(taskIDs))
	for i, tid := range taskIDs {
		cmds[i] = pipe.Get(ctx, kb.edgeIndexKey(tid))
	}
	_, err := pipe.Exec(ctx)
	if err != nil && !errors.Is(err, redis.Nil) {
		return nil, nil, fmt.Errorf("edge GetByTaskIDs pipeline: %w", err)
	}

	hits := make([]bool, len(taskIDs))
	out := make([][]model.TaskEdge, len(taskIDs))
	for i, c := range cmds {
		raw, cmdErr := c.Result()
		if errors.Is(cmdErr, redis.Nil) {
			continue
		}
		if cmdErr != nil {
			return nil, nil, fmt.Errorf("edge GetByTaskIDs[%d]: %w", i, cmdErr)
		}
		edges, decErr := decodeEdgesJSON(raw)
		if decErr != nil {
			return nil, nil, decErr
		}
		hits[i] = true
		out[i] = edges
	}
	return hits, out, nil
}

func decodeEdgesJSON(raw string) ([]model.TaskEdge, error) {
	raw = decodeStoredValue(raw)
	if raw == "" || raw == "[]" {
		return nil, nil
	}
	var edges []model.TaskEdge
	if err := json.Unmarshal([]byte(raw), &edges); err != nil {
		return nil, fmt.Errorf("edge unmarshal json: %w", err)
	}
	return edges, nil
}
