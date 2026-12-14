package redisd

import (
	"context"
	"fmt"
	"time"

	"github.com/caiflower/common-tools/pkg/basic"
	v2 "github.com/caiflower/common-tools/redis/v2"
	"github.com/caiflower/dagflow/taskx/dao"
	"github.com/caiflower/dagflow/taskx/dao/model"
	"github.com/redis/go-redis/v9"
)

type taskDAO struct {
	client v2.RedisClient
	store  dao.Store
	keys   *keyBuilder
}

// NewTaskDAOWithClient creates a Redis-backed TaskDAO.
func NewTaskDAOWithClient(client v2.RedisClient) dao.TaskDAO {
	return NewTaskDAOWithConfig(client, nil)
}

// NewTaskDAOWithConfig creates a Redis-backed TaskDAO with custom key config.
func NewTaskDAOWithConfig(client v2.RedisClient, keyCfg *KeyConfig) dao.TaskDAO {
	return &taskDAO{
		client: client,
		store:  NewStore(client),
		keys:   newKeyBuilder(keyCfg),
	}
}

func (d *taskDAO) GetStore() dao.Store { return d.store }

func (d *taskDAO) Insert(ctx context.Context, data *model.Task) (int64, error) {
	fields, err := toHash(data)
	if err != nil {
		return 0, fmt.Errorf("task Insert toHash: %w", err)
	}
	key := d.keys.taskKey(data.ID)
	c := cmd(d.client)

	pipe := getPipe(ctx)
	shardKey := d.keys.todoShardSetKey(data.ShardID)
	if pipe != nil {
		pipe.HSet(ctx, key, fields)
		pipe.ZAdd(ctx, shardKey, redis.Z{Score: taskScore(data), Member: data.ID})
		return 1, nil
	}
	c.HSet(ctx, key, fields)
	c.ZAdd(ctx, shardKey, redis.Z{Score: taskScore(data), Member: data.ID})
	return 1, nil
}

func (d *taskDAO) GetByID(ctx context.Context, id string) (*model.Task, error) {
	key := d.keys.taskKey(id)
	c := cmd(d.client)

	m, err := c.HGetAll(ctx, key).Result()
	if err != nil {
		return nil, fmt.Errorf("task GetByID HGetAll: %w", err)
	}
	if len(m) == 0 {
		return nil, nil
	}
	task := new(model.Task)
	if err := fromHash(m, task); err != nil {
		return nil, fmt.Errorf("task GetByID fromHash: %w", err)
	}
	if task.Status == -1 {
		return nil, nil
	}
	return task, nil
}

func (d *taskDAO) GetByIDs(ctx context.Context, taskIDs []string) ([]model.Task, error) {
	if len(taskIDs) == 0 {
		return nil, nil
	}
	c := cmd(d.client)
	pipe := c.Pipeline()
	cmds := make([]*redis.MapStringStringCmd, len(taskIDs))
	for i, id := range taskIDs {
		cmds[i] = pipe.HGetAll(ctx, d.keys.taskKey(id))
	}
	if _, err := pipe.Exec(ctx); err != nil && err != redis.Nil {
		return nil, fmt.Errorf("task GetByIDs pipeline: %w", err)
	}

	var tasks []model.Task
	for _, cmd := range cmds {
		m, err := cmd.Result()
		if err != nil || len(m) == 0 {
			continue
		}
		task := new(model.Task)
		if err := fromHash(m, task); err != nil {
			continue
		}
		if task.Status > 0 {
			tasks = append(tasks, *task)
		}
	}
	return tasks, nil
}

func (d *taskDAO) GetTodoTask(ctx context.Context, taskState []string, t basic.Time) ([]model.Task, error) {
	allShards := make([]int32, d.keys.shardCount)
	for i := 0; i < d.keys.shardCount; i++ {
		allShards[i] = int32(i)
	}
	return d.GetTodoTaskByShards(ctx, allShards, taskState, t, 0)
}

// GetTodoTaskByShards queries todo tasks from the specified Redis shard sorted sets.
func (d *taskDAO) GetTodoTaskByShards(ctx context.Context, shardIDs []int32, taskState []string, t basic.Time, limit int) ([]model.Task, error) {
	if len(shardIDs) == 0 || len(taskState) == 0 {
		return nil, nil
	}
	c := cmd(d.client)
	score := float64(t.Time().Unix())
	zRange := &redis.ZRangeBy{
		Min: "-inf",
		Max: fmt.Sprintf("%f", score),
	}

	keys := make([]string, 0, len(shardIDs)+1)
	includeLegacy := false
	for _, s := range shardIDs {
		keys = append(keys, d.keys.todoShardSetKey(s))
		if s == 0 {
			includeLegacy = true
		}
	}
	if includeLegacy {
		keys = append(keys, d.keys.todoSetKey())
	}

	if limit > 0 {
		perShard := limit
		if len(keys) > 1 {
			perShard = (limit/len(keys))*2 + 1
			if perShard < 16 {
				perShard = 16
			}
			if perShard > limit {
				perShard = limit
			}
		}
		zRange.Offset = 0
		zRange.Count = int64(perShard)
	}

	pipe := c.Pipeline()
	zCmds := make([]*redis.StringSliceCmd, len(keys))
	for i, k := range keys {
		zCmds[i] = pipe.ZRangeByScore(ctx, k, zRange)
	}
	if _, err := pipe.Exec(ctx); err != nil && err != redis.Nil {
		return nil, fmt.Errorf("task GetTodoTaskByShards ZRangeByScore pipeline: %w", err)
	}

	// Collect IDs round-robin across shards so no single shard starves others under limit.
	lists := make([][]string, 0, len(zCmds))
	maxLen := 0
	for _, zc := range zCmds {
		part, err := zc.Result()
		if err != nil || len(part) == 0 {
			continue
		}
		lists = append(lists, part)
		if len(part) > maxLen {
			maxLen = len(part)
		}
	}

	seen := make(map[string]struct{})
	ids := make([]string, 0)
	for pos := 0; pos < maxLen; pos++ {
		for _, part := range lists {
			if pos >= len(part) {
				continue
			}
			id := part[pos]
			if _, ok := seen[id]; ok {
				continue
			}
			seen[id] = struct{}{}
			ids = append(ids, id)
			if limit > 0 && len(ids) >= limit {
				break
			}
		}
		if limit > 0 && len(ids) >= limit {
			break
		}
	}
	if len(ids) == 0 {
		return nil, nil
	}

	return d.fetchTasksFiltered(ctx, ids, taskState)
}

func (d *taskDAO) fetchTasksFiltered(ctx context.Context, ids []string, taskState []string) ([]model.Task, error) {
	c := cmd(d.client)
	stateSet := make(map[string]bool, len(taskState))
	for _, s := range taskState {
		stateSet[s] = true
	}

	pipe := c.Pipeline()
	hashCmds := make([]*redis.MapStringStringCmd, len(ids))
	for i, id := range ids {
		hashCmds[i] = pipe.HGetAll(ctx, d.keys.taskKey(id))
	}
	if _, err := pipe.Exec(ctx); err != nil && err != redis.Nil {
		return nil, fmt.Errorf("task fetchTasksFiltered pipeline: %w", err)
	}

	var tasks []model.Task
	for _, hcmd := range hashCmds {
		m, err := hcmd.Result()
		if err != nil || len(m) == 0 {
			continue
		}
		task := new(model.Task)
		if err := fromHash(m, task); err != nil {
			continue
		}
		if task.Status > 0 && stateSet[task.State] {
			tasks = append(tasks, *task)
		}
	}
	return tasks, nil
}

func (d *taskDAO) GetOldTasks(ctx context.Context, taskState []string, beforeCreateTime basic.Time) ([]model.Task, error) {
	return d.GetTodoTask(ctx, taskState, beforeCreateTime)
}

func (d *taskDAO) CASWorkerAndState(ctx context.Context, taskID string, worker, state string, oldWorker string) (int64, error) {
	c := cmd(d.client)
	result, err := casWorkerAndState.Run(ctx, c, []string{d.keys.taskKey(taskID)}, oldWorker, worker, state).Int64()
	if err != nil {
		return 0, fmt.Errorf("task CASWorkerAndState: %w", err)
	}
	return result, nil
}

func (d *taskDAO) SetState(ctx context.Context, id string, state string) (int64, error) {
	key := d.keys.taskKey(id)
	c := cmd(d.client)

	pipe := getPipe(ctx)
	if pipe != nil {
		pipe.HSet(ctx, key, "state", state)
	} else {
		if err := c.HSet(ctx, key, "state", state).Err(); err != nil {
			return 0, fmt.Errorf("task SetState HSet: %w", err)
		}
	}

	// Maintain shard todo sorted set membership on terminal and retry transitions.
	switch state {
	case "succeeded", "failed":
		shardIDStr, err := c.HGet(ctx, key, "shardID").Result()
		if err != nil && err != redis.Nil {
			return 0, fmt.Errorf("task SetState HGet shardID: %w", err)
		}
		shardKey := d.keys.todoShardSetKey(parseInt32(shardIDStr))
		if pipe != nil {
			pipe.ZRem(ctx, shardKey, id)
			pipe.ZRem(ctx, d.keys.todoSetKey(), id)
		} else {
			if err := c.ZRem(ctx, shardKey, id).Err(); err != nil {
				return 0, fmt.Errorf("task SetState ZRem shard: %w", err)
			}
			if err := c.ZRem(ctx, d.keys.todoSetKey(), id).Err(); err != nil {
				return 0, fmt.Errorf("task SetState ZRem legacy: %w", err)
			}
		}
	case "pending", "running":
		vals, err := c.HMGet(ctx, key, "shardID", "executeTime").Result()
		if err != nil && err != redis.Nil {
			return 0, fmt.Errorf("task SetState HMGet shardID/executeTime: %w", err)
		}
		var shardID int32
		var score float64
		if len(vals) > 0 {
			if s, ok := vals[0].(string); ok {
				shardID = parseInt32(s)
			}
		}
		if len(vals) > 1 {
			if s, ok := vals[1].(string); ok && s != "" {
				tmp := &model.Task{}
				if err := fromHash(map[string]string{"executeTime": s}, tmp); err == nil && !tmp.ExecuteTime.IsZero() {
					score = float64(tmp.ExecuteTime.Time().Unix())
				}
			}
		}
		shardKey := d.keys.todoShardSetKey(shardID)
		member := redis.Z{Score: score, Member: id}
		if pipe != nil {
			pipe.ZAdd(ctx, shardKey, member)
		} else {
			if err := c.ZAdd(ctx, shardKey, member).Err(); err != nil {
				return 0, fmt.Errorf("task SetState ZAdd shard: %w", err)
			}
		}
	}
	return 1, nil
}

// taskScore returns the sorted set score for a task (execute_time as unix timestamp).
func taskScore(t *model.Task) float64 {
	if t.ExecuteTime.IsZero() {
		return 0
	}
	return float64(t.ExecuteTime.Time().Unix())
}

// nowTime returns the current time formatted for last_run_time field.
func nowTime() string {
	return time.Now().Format("2006-01-02 15:04:05")
}
