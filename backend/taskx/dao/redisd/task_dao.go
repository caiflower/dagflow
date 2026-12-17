package redisd

import (
	"context"
	"fmt"
	"strconv"
	"time"

	"github.com/caiflower/common-tools/pkg/basic"
	"github.com/caiflower/common-tools/pkg/logger"
	v2 "github.com/caiflower/common-tools/redis/v2"
	"github.com/caiflower/dagflow/taskx/dao"
	"github.com/caiflower/dagflow/taskx/dao/model"
)

type taskDAO struct {
	client  v2.RedisClient
	store   dao.Store
	keys    *keyBuilder
	scripts *ScriptExecutor
}

// NewTaskDAOWithClient creates a Redis-backed TaskDAO.
func NewTaskDAOWithClient(client v2.RedisClient) dao.TaskDAO {
	return NewTaskDAOWithConfig(client, nil)
}

// NewTaskDAOWithConfig creates a Redis-backed TaskDAO with custom key config.
func NewTaskDAOWithConfig(client v2.RedisClient, keyCfg *KeyConfig) dao.TaskDAO {
	return &taskDAO{
		client:  client,
		store:   NewStore(client),
		keys:    newKeyBuilder(keyCfg),
		scripts: GetScriptExecutor(client),
	}
}

func (d *taskDAO) GetStore() dao.Store { return d.store }

// BuildTaskInsertCmds builds Redis commands to insert/cache a task and its todo shard ZSET entry (when active).
func BuildTaskInsertCmds(keyCfg *KeyConfig, data *model.Task) ([]RedisCmd, error) {
	kb := newKeyBuilder(keyCfg)
	fields, err := toHash(data)
	if err != nil {
		return nil, fmt.Errorf("task toHash: %w", err)
	}
	key := kb.taskKey(data.ID)
	cmds := make([]RedisCmd, 0, 2)
	cmds = append(cmds, HSetCmd(key, fields))
	if data.State != "succeeded" && data.State != "failed" && data.State != "cancelled" {
		shardKey := kb.todoShardSetKey(data.ShardID)
		cmds = append(cmds, RedisCmd{
			Key:  shardKey,
			Args: []interface{}{"ZADD", shardKey, strconv.FormatFloat(taskScore(data), 'f', -1, 64), data.ID},
		})
	}
	return cmds, nil
}

func (d *taskDAO) Insert(ctx context.Context, data *model.Task) (int64, error) {
	fields, err := toHash(data)
	if err != nil {
		return 0, fmt.Errorf("task Insert toHash: %w", err)
	}
	key := d.keys.taskKey(data.ID)
	shardKey := d.keys.todoShardSetKey(data.ShardID)
	cmds := []RedisCmd{
		HSetCmd(key, fields),
		{Key: shardKey, Args: []interface{}{"ZADD", shardKey, strconv.FormatFloat(taskScore(data), 'f', -1, 64), data.ID}},
	}
	if batch := BatchFromContext(ctx); batch != nil {
		batch.Add(cmds...)
		return 1, nil
	}
	if err := d.scripts.ExecBatch(ctx, cmds); err != nil {
		return 0, fmt.Errorf("task Insert batch_exec: %w", err)
	}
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
	keys := make([]string, len(taskIDs))
	for i, id := range taskIDs {
		keys[i] = d.keys.taskKey(id)
	}
	maps, err := d.scripts.HGetAllBatch(ctx, keys)
	if err != nil {
		return nil, fmt.Errorf("task GetByIDs hgetall_batch: %w", err)
	}

	var tasks []model.Task
	for _, m := range maps {
		if len(m) == 0 {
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

// GetTodoTaskByShards queries todo tasks from the specified Redis shard sorted sets via Lua.
func (d *taskDAO) GetTodoTaskByShards(ctx context.Context, shardIDs []int32, taskState []string, t basic.Time, limit int) ([]model.Task, error) {
	_, tasks, err := getTodoTaskByShards(ctx, d.scripts, d.keys, shardIDs, taskState, t, limit, "")
	return tasks, err
}

// GetTodoTasksByShardsWithSentinel queries todo tasks and checks sentinelKey existence in the same Lua call.
func GetTodoTasksByShardsWithSentinel(ctx context.Context, client v2.RedisClient, keyCfg *KeyConfig, shardIDs []int32, taskState []string, t basic.Time, limit int, sentinelKey string) (bool, []model.Task, error) {
	return getTodoTaskByShards(ctx, GetScriptExecutor(client), newKeyBuilder(keyCfg), shardIDs, taskState, t, limit, sentinelKey)
}

func getTodoTaskByShards(ctx context.Context, scripts *ScriptExecutor, kb *keyBuilder, shardIDs []int32, taskState []string, t basic.Time, limit int, sentinelKey string) (bool, []model.Task, error) {
	if len(shardIDs) == 0 || len(taskState) == 0 {
		return true, nil, nil
	}
	score := float64(t.Time().Unix())

	keys := make([]string, 0, len(shardIDs))
	for _, s := range shardIDs {
		keys = append(keys, kb.todoShardSetKey(s))
	}

	perShard := 0
	if limit > 0 {
		perShard = limit
		if len(keys) > 1 {
			perShard = (limit/len(keys))*2 + 1
			if perShard < 16 {
				perShard = 16
			}
			if perShard > limit {
				perShard = limit
			}
		}
	}

	warmed, maps, err := scripts.GetTodoByShards(
		ctx, keys, score, perShard, limit,
		kb.prefix+":task:{", "}", sentinelKey, taskState,
	)
	if err != nil {
		return false, nil, fmt.Errorf("task GetTodoTaskByShards lua: %w", err)
	}
	if !warmed {
		return false, nil, nil
	}

	tasks := make([]model.Task, 0, len(maps))
	for _, m := range maps {
		task := new(model.Task)
		if err := fromHash(m, task); err != nil {
			continue
		}
		tasks = append(tasks, *task)
	}
	return true, tasks, nil
}

func (d *taskDAO) GetOldTasks(ctx context.Context, taskState []string, beforeCreateTime basic.Time) ([]model.Task, error) {
	return d.GetTodoTask(ctx, taskState, beforeCreateTime)
}

func (d *taskDAO) CASWorkerAndState(ctx context.Context, taskID string, worker, state string, oldWorker string) (int64, error) {
	result, err := d.scripts.CASWorkerAndState(ctx, d.keys.taskKey(taskID), oldWorker, worker, state)
	if err != nil {
		return 0, fmt.Errorf("task CASWorkerAndState: %w", err)
	}
	return result, nil
}

func (d *taskDAO) SetState(ctx context.Context, id string, state string) (int64, error) {
	return setTaskState(ctx, d.scripts, d.keys, id, state, false)
}

func (d *taskDAO) CASCancel(ctx context.Context, id string) (int64, error) {
	key := d.keys.taskKey(id)
	lastRunTime := NowTime()
	updated, shardID, prevState, prevLastRunTime, err := d.scripts.CASCancelTask(ctx, key, lastRunTime)
	if err != nil {
		return 0, fmt.Errorf("task CASCancel lua: %w", err)
	}
	if !updated {
		return 0, nil
	}
	shardKey := d.keys.todoShardSetKey(shardID)
	if err := cmd(d.client).ZRem(ctx, shardKey, id).Err(); err != nil {
		// Roll back the state change so the task is not left cancelled while still in the todo ZSET.
		if _, revertErr := d.scripts.CASRevertTaskCancel(ctx, key, lastRunTime, prevState, prevLastRunTime); revertErr != nil {
			logger.Errorf("[CASCancel] task %s ZREM failed and state revert failed: zremErr=%v revertErr=%v", id, err, revertErr)
		}
		return 0, fmt.Errorf("task CASCancel ZREM: %w", err)
	}
	return 1, nil
}

// SetTaskStateIfExists updates task state and todo shard ZSET only when the task hash already exists in Redis.
func SetTaskStateIfExists(ctx context.Context, client v2.RedisClient, keyCfg *KeyConfig, id, state string) (bool, error) {
	n, err := setTaskState(ctx, GetScriptExecutor(client), newKeyBuilder(keyCfg), id, state, true)
	return n > 0, err
}

func setTaskState(ctx context.Context, scripts *ScriptExecutor, kb *keyBuilder, id, state string, onlyIfExists bool) (int64, error) {
	key := kb.taskKey(id)
	batch := BatchFromContext(ctx)

	var shardID int32
	var execTimeStr string
	if batch != nil {
		// Queue state update and resolve shardID/executeTime from pending batch or Redis so todo ZSET stays in sync.
		batch.Add(RedisCmd{Key: key, Args: []interface{}{"HSET", key, "state", state}})
		foundInBatch := false
		for i := len(batch.Cmds) - 1; i >= 0; i-- {
			c := batch.Cmds[i]
			if c.Key == key && len(c.Args) >= 4 && toString(c.Args[0]) == "HSET" {
				for j := 2; j+1 < len(c.Args); j += 2 {
					switch toString(c.Args[j]) {
					case "shardID":
						shardID = parseInt32(toString(c.Args[j+1]))
						foundInBatch = true
					case "executeTime":
						execTimeStr = toString(c.Args[j+1])
					}
				}
				if foundInBatch {
					break
				}
			}
		}
		if !foundInBatch {
			vals, err := scripts.client.Cmd().HMGet(ctx, key, "shardID", "executeTime").Result()
			if err != nil {
				return 0, fmt.Errorf("task SetState HMGet: %w", err)
			}
			if len(vals) > 0 && vals[0] != nil {
				shardID = parseInt32(toString(vals[0]))
			}
			if len(vals) > 1 && vals[1] != nil {
				execTimeStr = toString(vals[1])
			}
		}
	} else {
		updated, sid, et, err := scripts.TaskSetStateSingle(ctx, key, state, onlyIfExists)
		if err != nil {
			return 0, fmt.Errorf("task SetState lua: %w", err)
		}
		if !updated {
			return 0, nil
		}
		shardID = sid
		execTimeStr = et
	}

	var zsetCmd RedisCmd
	var zsetOp string
	switch state {
	case "succeeded", "failed", "cancelled":
		shardKey := kb.todoShardSetKey(shardID)
		zsetOp = "ZREM"
		zsetCmd = RedisCmd{Key: shardKey, Args: []interface{}{"ZREM", shardKey, id}}
	case "pending", "running":
		var score float64
		if execTimeStr != "" {
			tmp := &model.Task{}
			if err := fromHash(map[string]string{"executeTime": execTimeStr}, tmp); err == nil && !tmp.ExecuteTime.IsZero() {
				score = float64(tmp.ExecuteTime.Time().Unix())
			}
		}
		shardKey := kb.todoShardSetKey(shardID)
		zsetOp = "ZADD"
		zsetCmd = RedisCmd{Key: shardKey, Args: []interface{}{"ZADD", shardKey, strconv.FormatFloat(score, 'f', -1, 64), id}}
	}
	if len(zsetCmd.Args) > 0 {
		if batch != nil {
			batch.Add(zsetCmd)
		} else if err := scripts.ExecBatch(ctx, []RedisCmd{zsetCmd}); err != nil {
			return 0, fmt.Errorf("task SetState %s: %w", zsetOp, err)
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

// NowTime returns the current time formatted for last_run_time field.
func NowTime() string {
	return time.Now().Format("2006-01-02 15:04:05")
}
