package redisd

import (
	"context"
	"fmt"
	"strconv"
	"sync"
	"time"

	"github.com/caiflower/common-tools/pkg/json"
	"github.com/caiflower/common-tools/pkg/logger"
	v2 "github.com/caiflower/common-tools/redis/v2"
	"github.com/redis/go-redis/v9"
)

const (
	// EmptySentinel is a legacy sentinel value skipped defensively when reading index sets.
	EmptySentinel = "__empty__"

	// maxBatchCmds caps commands per batch_exec Lua call to avoid lua-time-limit stalls or oversized payloads.
	maxBatchCmds = 200

	scriptPreloadTimeout = 5 * time.Second

	opBatchExec                 = "batch_exec"
	opCASWorkerAndState         = "cas_worker_and_state"
	opCASWorkerStateAndInput    = "cas_worker_state_and_input"
	opCASWorkerAndRollback      = "cas_worker_and_rollback"
	opHSetIfExists              = "hset_if_exists"
	opHSetIfExistsNotCancel     = "hset_if_exists_not_cancelled"
	opTaskSetStateSingle        = "task_set_state_single"
	opHGetAllBatch              = "hgetall_batch"
	opGetByIndex                = "get_by_index"
	opGetByIndexes              = "get_by_indexes"
	opGetTodoByShards           = "get_todo_by_shards"
	opTaskExpireBundle          = "task_expire_bundle"
	opTaskPersistBundle         = "task_persist_bundle"
	opTaskDeleteBundle          = "task_delete_bundle"
	opUnlockIfOwner             = "unlock_if_owner"
	opCASSetWaiting             = "cas_set_waiting"
	opCASCompleteAsync          = "cas_complete_async"
	opCASRetryAsync             = "cas_retry_async"
	opCASCancelPending          = "cas_cancel_pending"
	opCASCancelActive           = "cas_cancel_active"
	opCASRevertCancelledPending = "cas_revert_cancelled_pending"
	opCASSetCallbackToken       = "cas_set_callback_token"
	opCASCancelTask             = "cas_cancel_task"
	opCASRevertTaskCancel       = "cas_revert_task_cancel"
	opSetOutputStateNotCancel   = "set_output_state_not_cancelled"
	opSetRetryNotCancel         = "set_retry_not_cancelled"
)

const (
	scriptBatchExec = `
local unpack = table.unpack or unpack
local cmds = cjson.decode(ARGV[1])
for i = 1, #cmds do
	redis.call(unpack(cmds[i]))
end
return #cmds
`

	scriptCASWorkerAndState = `
if redis.call('HGET', KEYS[1], 'worker') == ARGV[1] and redis.call('HGET', KEYS[1], 'state') ~= 'cancelled' then
	redis.call('HSET', KEYS[1], 'worker', ARGV[2], 'state', ARGV[3])
	return 1
end
return 0
`

	scriptCASWorkerStateAndInput = `
if redis.call('HGET', KEYS[1], 'worker') == ARGV[1] and redis.call('HGET', KEYS[1], 'state') ~= 'cancelled' then
	redis.call('HSET', KEYS[1], 'worker', ARGV[2], 'state', ARGV[3], 'input', ARGV[4])
	return 1
end
return 0
`

	scriptCASWorkerAndRollback = `
if redis.call('HGET', KEYS[1], 'worker') == ARGV[1] then
	redis.call('HSET', KEYS[1], 'worker', ARGV[2], 'rollback', ARGV[3])
	return 1
end
return 0
`

	scriptHSetIfExists = `
local unpack = table.unpack or unpack
if redis.call('EXISTS', KEYS[1]) == 1 then
	if #ARGV > 0 then
		redis.call('HSET', KEYS[1], unpack(ARGV))
	end
	return 1
end
return 0
`

	scriptHSetIfExistsNotCancelled = `
local unpack = table.unpack or unpack
if redis.call('EXISTS', KEYS[1]) == 1 then
	if redis.call('HGET', KEYS[1], 'state') ~= 'cancelled' then
		if #ARGV > 0 then
			redis.call('HSET', KEYS[1], unpack(ARGV))
		end
	end
	return 1
end
return 0
`

	scriptTaskSetStateSingle = `
if ARGV[2] == '1' and redis.call('EXISTS', KEYS[1]) == 0 then
	return {0, '', ''}
end
if redis.call('HGET', KEYS[1], 'state') == 'cancelled' then
	return {0, '', ''}
end
redis.call('HSET', KEYS[1], 'state', ARGV[1])
local shardID = redis.call('HGET', KEYS[1], 'shardID') or '0'
local execTime = redis.call('HGET', KEYS[1], 'executeTime') or ''
return {1, shardID, execTime}
`

	scriptCASCancelTask = `
local st = redis.call('HGET', KEYS[1], 'state')
if st == 'pending' or st == 'running' then
	local prevLastRunTime = redis.call('HGET', KEYS[1], 'lastRunTime') or ''
	redis.call('HSET', KEYS[1], 'state', 'cancelled', 'lastRunTime', ARGV[1])
	local shardID = redis.call('HGET', KEYS[1], 'shardID') or '0'
	return {1, shardID, st, prevLastRunTime}
end
return {0, '', '', ''}
`

	scriptCASRevertTaskCancel = `
if redis.call('HGET', KEYS[1], 'state') == 'cancelled' and redis.call('HGET', KEYS[1], 'lastRunTime') == ARGV[1] then
	redis.call('HSET', KEYS[1], 'state', ARGV[2])
	if ARGV[3] ~= '' then
		redis.call('HSET', KEYS[1], 'lastRunTime', ARGV[3])
	else
		redis.call('HDEL', KEYS[1], 'lastRunTime')
	end
	return 1
end
return 0
`

	scriptHGetAllBatch = `
local res = {}
for i = 1, #KEYS do
	res[i] = redis.call('HGETALL', KEYS[i])
end
return res
`

	scriptGetByIndex = `
if redis.call('EXISTS', KEYS[1]) == 0 then
	return {0}
end
local ids = redis.call('SMEMBERS', KEYS[1])
local items = {}
for i = 1, #ids do
	if ids[i] ~= '__empty__' then
		local h = redis.call('HGETALL', ARGV[1] .. ids[i] .. ARGV[2])
		if #h > 0 then
			items[#items + 1] = h
		end
	end
end
return {1, items}
`

	scriptGetByIndexes = `
local out = {}
for k = 1, #KEYS do
	if redis.call('EXISTS', KEYS[k]) == 0 then
		out[k] = {0}
	else
		local ids = redis.call('SMEMBERS', KEYS[k])
		local items = {}
		for i = 1, #ids do
			if ids[i] ~= '__empty__' then
				local h = redis.call('HGETALL', ARGV[1] .. ids[i] .. ARGV[2])
				if #h > 0 then
					items[#items + 1] = h
				end
			end
		end
		out[k] = {1, items}
	end
end
return out
`

	// KEYS[1] is sentinelKey when ARGV[6] == '1'; shard ZSET keys start at shardStartIdx.
	scriptGetTodoByShards = `
local maxScore = ARGV[1]
local perShard = tonumber(ARGV[2]) or 0
local totalLimit = tonumber(ARGV[3]) or 0
local taskPrefix = ARGV[4]
local taskSuffix = ARGV[5]
local hasSentinel = ARGV[6] == '1'

local shardStartIdx = 1
if hasSentinel then
	if redis.call('EXISTS', KEYS[1]) == 0 then
		return {'NOT_WARMED'}
	end
	shardStartIdx = 2
end

local stateSet = {}
for i = 7, #ARGV do
	stateSet[ARGV[i]] = true
end

local lists = {}
local maxLen = 0
for i = shardStartIdx, #KEYS do
	local part
	if perShard > 0 then
		part = redis.call('ZRANGEBYSCORE', KEYS[i], '-inf', maxScore, 'LIMIT', 0, perShard)
	else
		part = redis.call('ZRANGEBYSCORE', KEYS[i], '-inf', maxScore)
	end
	if #part > 0 then
		lists[#lists + 1] = part
		if #part > maxLen then
			maxLen = #part
		end
	end
end

local seen = {}
local matched = {}
for pos = 1, maxLen do
	for j = 1, #lists do
		local part = lists[j]
		if pos <= #part then
			local id = part[pos]
			if not seen[id] then
				seen[id] = true
				local taskKey = taskPrefix .. id .. taskSuffix
				local meta = redis.call('HMGET', taskKey, 'state', 'status')
				local st = meta[1] or ''
				local status = tonumber(meta[2]) or 0
				if status > 0 and stateSet[st] then
					local h = redis.call('HGETALL', taskKey)
					if #h > 0 then
						matched[#matched + 1] = h
						if totalLimit > 0 and #matched >= totalLimit then
							return {'OK', matched}
						end
					end
				end
			end
		end
	end
end
return {'OK', matched}
`

	scriptTaskExpireBundle = `
local ttl = tonumber(ARGV[1])
local subPrefix = ARGV[2]
local subSuffix = ARGV[3]

local count = 0
if redis.call('EXISTS', KEYS[1]) == 1 then
	redis.call('EXPIRE', KEYS[1], ttl)
	count = count + 1
end
if redis.call('EXISTS', KEYS[2]) == 1 then
	local sids = redis.call('SMEMBERS', KEYS[2])
	for i = 1, #sids do
		if sids[i] ~= '__empty__' then
			redis.call('EXPIRE', subPrefix .. sids[i] .. subSuffix, ttl)
			count = count + 1
		end
	end
	redis.call('EXPIRE', KEYS[2], ttl)
	count = count + 1
end
if redis.call('EXISTS', KEYS[3]) == 1 then
	redis.call('EXPIRE', KEYS[3], ttl)
	count = count + 1
end
return count
`

	scriptTaskPersistBundle = `
local subPrefix = ARGV[1]
local subSuffix = ARGV[2]

local count = 0
if redis.call('EXISTS', KEYS[1]) == 1 then
	redis.call('PERSIST', KEYS[1])
	count = count + 1
end
if redis.call('EXISTS', KEYS[2]) == 1 then
	local sids = redis.call('SMEMBERS', KEYS[2])
	for i = 1, #sids do
		if sids[i] ~= '__empty__' then
			redis.call('PERSIST', subPrefix .. sids[i] .. subSuffix)
			count = count + 1
		end
	end
	redis.call('PERSIST', KEYS[2])
	count = count + 1
end
if redis.call('EXISTS', KEYS[3]) == 1 then
	redis.call('PERSIST', KEYS[3])
	count = count + 1
end
return count
`

	scriptTaskDeleteBundle = `
local taskID = ARGV[1]
local subPrefix = ARGV[2]
local subSuffix = ARGV[3]

local count = 0
local sids = redis.call('SMEMBERS', KEYS[2])
for i = 1, #sids do
	if sids[i] ~= '__empty__' then
		count = count + redis.call('DEL', subPrefix .. sids[i] .. subSuffix)
	end
end
count = count + redis.call('DEL', KEYS[1], KEYS[2], KEYS[3])
redis.call('ZREM', KEYS[4], taskID)
return count
`

	scriptUnlockIfOwner = `
if redis.call('GET', KEYS[1]) == ARGV[1] then
	return redis.call('DEL', KEYS[1])
end
return 0
`

	scriptCASSetWaiting = `
local st = redis.call('HGET', KEYS[1], 'state')
local tok = redis.call('HGET', KEYS[1], 'callbackToken')
if st == 'running' and tok == ARGV[1] then
	redis.call('HSET', KEYS[1], 'state', 'waiting', 'callbackToken', ARGV[1], 'lastRunTime', ARGV[2])
	return 1
end
return 0
`

	scriptCASCompleteAsync = `
local st = redis.call('HGET', KEYS[1], 'state')
local tok = redis.call('HGET', KEYS[1], 'callbackToken')
if (st == 'waiting' or st == 'running') and tok == ARGV[1] then
	redis.call('HSET', KEYS[1], 'output', ARGV[2], 'state', ARGV[3], 'callbackToken', '', 'lastRunTime', ARGV[4])
	return 1
end
return 0
`

	scriptCASRetryAsync = `
local st = redis.call('HGET', KEYS[1], 'state')
local tok = redis.call('HGET', KEYS[1], 'callbackToken')
if (st == 'waiting' or st == 'running') and tok == ARGV[1] then
	redis.call('HSET', KEYS[1], 'output', ARGV[2], 'state', 'pending', 'retry', ARGV[3], 'callbackToken', '', 'lastRunTime', ARGV[4])
	return 1
end
return 0
`

	scriptCASCancelPending = `
if redis.call('HGET', KEYS[1], 'state') == 'pending' then
	redis.call('HSET', KEYS[1], 'output', ARGV[1], 'state', 'cancelled', 'lastRunTime', ARGV[2])
	return 1
end
return 0
`

	scriptCASCancelActive = `
local st = redis.call('HGET', KEYS[1], 'state')
if st == 'pending' or st == 'running' or st == 'waiting' then
	redis.call('HSET', KEYS[1], 'output', ARGV[1], 'state', 'cancelled', 'lastRunTime', ARGV[2])
	return 1
end
return 0
`

	scriptCASRevertCancelledPending = `
if redis.call('HGET', KEYS[1], 'state') == 'cancelled' then
	redis.call('HSET', KEYS[1], 'output', ARGV[1], 'state', 'pending', 'lastRunTime', ARGV[2])
	return 1
end
return 0
`

	scriptCASSetCallbackToken = `
local st = redis.call('HGET', KEYS[1], 'state')
if st == 'pending' or st == 'running' then
	redis.call('HSET', KEYS[1], 'state', 'running', 'callbackToken', ARGV[1], 'lastRunTime', ARGV[2])
	return 1
end
return 0
`

	scriptSetOutputStateNotCancel = `
if redis.call('EXISTS', KEYS[1]) == 0 then
	return 0
end
if redis.call('HGET', KEYS[1], 'state') == 'cancelled' then
	return 0
end
redis.call('HSET', KEYS[1], 'output', ARGV[1], 'state', ARGV[2], 'lastRunTime', ARGV[3])
return 1
`

	scriptSetRetryNotCancel = `
if redis.call('EXISTS', KEYS[1]) == 0 then
	return 0
end
if redis.call('HGET', KEYS[1], 'state') == 'cancelled' then
	return 0
end
redis.call('HSET', KEYS[1], 'retry', ARGV[1], 'state', 'pending', 'callbackToken', '', 'lastRunTime', ARGV[2])
return 1
`
)

// RedisCmd represents a single Redis command queued for atomic Lua batch execution.
type RedisCmd struct {
	Key  string
	Args []interface{}
}

// ScriptExecutor wraps common-tools redis/v2 ScriptManager with Cluster-safe execution helpers.
type ScriptExecutor struct {
	client      v2.RedisClient
	manager     *v2.ScriptManager
	isCluster   bool
	preloadOnce sync.Once
	allScripts  map[string]string
}

var (
	scriptCacheMu sync.RWMutex
	scriptCache   = make(map[v2.RedisClient]*ScriptExecutor)
)

// GetScriptExecutor returns a shared ScriptExecutor for the given RedisClient, registering and preloading all Lua scripts.
func GetScriptExecutor(client v2.RedisClient) *ScriptExecutor {
	if client == nil {
		return nil
	}
	scriptCacheMu.RLock()
	if exec, ok := scriptCache[client]; ok {
		scriptCacheMu.RUnlock()
		return exec
	}
	scriptCacheMu.RUnlock()

	scriptCacheMu.Lock()
	exec, ok := scriptCache[client]
	if !ok {
		raw := client.GetRedis()
		_, isCluster := raw.(*redis.ClusterClient)
		sm := v2.NewScriptManager(raw)

		allScripts := map[string]string{
			opBatchExec:                 scriptBatchExec,
			opCASWorkerAndState:         scriptCASWorkerAndState,
			opCASWorkerStateAndInput:    scriptCASWorkerStateAndInput,
			opCASWorkerAndRollback:      scriptCASWorkerAndRollback,
			opHSetIfExists:              scriptHSetIfExists,
			opHSetIfExistsNotCancel:     scriptHSetIfExistsNotCancelled,
			opTaskSetStateSingle:        scriptTaskSetStateSingle,
			opHGetAllBatch:              scriptHGetAllBatch,
			opGetByIndex:                scriptGetByIndex,
			opGetByIndexes:              scriptGetByIndexes,
			opGetTodoByShards:           scriptGetTodoByShards,
			opTaskExpireBundle:          scriptTaskExpireBundle,
			opTaskPersistBundle:         scriptTaskPersistBundle,
			opTaskDeleteBundle:          scriptTaskDeleteBundle,
			opUnlockIfOwner:             scriptUnlockIfOwner,
			opCASSetWaiting:             scriptCASSetWaiting,
			opCASCompleteAsync:          scriptCASCompleteAsync,
			opCASRetryAsync:             scriptCASRetryAsync,
			opCASCancelPending:          scriptCASCancelPending,
			opCASCancelActive:           scriptCASCancelActive,
			opCASRevertCancelledPending: scriptCASRevertCancelledPending,
			opCASSetCallbackToken:       scriptCASSetCallbackToken,
			opCASCancelTask:             scriptCASCancelTask,
			opCASRevertTaskCancel:       scriptCASRevertTaskCancel,
			opSetOutputStateNotCancel:   scriptSetOutputStateNotCancel,
			opSetRetryNotCancel:         scriptSetRetryNotCancel,
		}
		for op, src := range allScripts {
			_ = sm.Register(op, src)
		}
		exec = &ScriptExecutor{
			client:     client,
			manager:    sm,
			isCluster:  isCluster,
			allScripts: allScripts,
		}
		scriptCache[client] = exec
	}
	scriptCacheMu.Unlock()

	// Preload scripts outside the global map lock with a bounded timeout.
	exec.preloadOnce.Do(func() {
		ctx, cancel := context.WithTimeout(context.Background(), scriptPreloadTimeout)
		defer cancel()
		raw := client.GetRedis()
		if cc, ok := raw.(*redis.ClusterClient); ok {
			if err := cc.ForEachMaster(ctx, func(ctx context.Context, master *redis.Client) error {
				for _, src := range exec.allScripts {
					if err := master.ScriptLoad(ctx, src).Err(); err != nil {
						return err
					}
				}
				return nil
			}); err != nil {
				logger.Warnf("[redisd] preload cluster scripts failed: %v", err)
			}
		}
		if err := exec.manager.LoadScripts(ctx); err != nil {
			logger.Warnf("[redisd] preload scripts failed (will fallback to EVAL): %v", err)
		}
	})

	return exec
}

// EvictScriptExecutor removes a closed RedisClient from the global executor cache.
func EvictScriptExecutor(client v2.RedisClient) {
	if client == nil {
		return
	}
	scriptCacheMu.Lock()
	delete(scriptCache, client)
	scriptCacheMu.Unlock()
}

// IsCluster reports whether the underlying Redis client is a ClusterClient.
func (e *ScriptExecutor) IsCluster() bool {
	return e.isCluster
}

// ExecBatch executes Redis commands via Lua, chunking large batches and bucketing by CRC16 slot in Cluster mode.
func (e *ScriptExecutor) ExecBatch(ctx context.Context, cmds []RedisCmd) error {
	if len(cmds) == 0 {
		return nil
	}
	if !e.isCluster {
		return e.execBatchChunked(ctx, cmds)
	}

	buckets := make(map[uint16][]RedisCmd)
	order := make([]uint16, 0)
	for _, c := range cmds {
		if len(c.Args) == 0 {
			continue
		}
		slot := HashSlot(c.Key)
		if _, exists := buckets[slot]; !exists {
			order = append(order, slot)
		}
		buckets[slot] = append(buckets[slot], c)
	}
	for _, slot := range order {
		if err := e.execBatchChunked(ctx, buckets[slot]); err != nil {
			return err
		}
	}
	return nil
}

func (e *ScriptExecutor) execBatchChunked(ctx context.Context, cmds []RedisCmd) error {
	for start := 0; start < len(cmds); start += maxBatchCmds {
		end := start + maxBatchCmds
		if end > len(cmds) {
			end = len(cmds)
		}
		if err := e.execBatchChunk(ctx, cmds[start:end]); err != nil {
			return err
		}
	}
	return nil
}

func (e *ScriptExecutor) execBatchChunk(ctx context.Context, cmds []RedisCmd) error {
	keys := make([]string, 0, len(cmds))
	seen := make(map[string]struct{}, len(cmds))
	payload := make([][]interface{}, 0, len(cmds))
	for _, c := range cmds {
		if len(c.Args) == 0 {
			continue
		}
		if c.Key != "" {
			if _, ok := seen[c.Key]; !ok {
				seen[c.Key] = struct{}{}
				keys = append(keys, c.Key)
			}
		}
		payload = append(payload, c.Args)
	}
	if len(payload) == 0 {
		return nil
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		return fmt.Errorf("batch_exec marshal: %w", err)
	}
	_, err = e.manager.EvalShaInt(ctx, opBatchExec, keys, string(raw))
	return err
}

// CASWorkerAndState atomically compares worker and updates worker + state.
func (e *ScriptExecutor) CASWorkerAndState(ctx context.Context, key, oldWorker, newWorker, newState string) (int64, error) {
	return e.manager.EvalShaInt(ctx, opCASWorkerAndState, []string{key}, oldWorker, newWorker, newState)
}

// CASWorkerStateAndInput atomically compares worker and updates worker + state + input.
func (e *ScriptExecutor) CASWorkerStateAndInput(ctx context.Context, key, oldWorker, newWorker, newState, input string) (int64, error) {
	return e.manager.EvalShaInt(ctx, opCASWorkerStateAndInput, []string{key}, oldWorker, newWorker, newState, encodeStoredValue(input))
}

// CASWorkerAndRollback atomically compares worker and updates worker + rollback.
func (e *ScriptExecutor) CASWorkerAndRollback(ctx context.Context, key, oldWorker, newWorker, rollback string) (int64, error) {
	return e.manager.EvalShaInt(ctx, opCASWorkerAndRollback, []string{key}, oldWorker, newWorker, rollback)
}

// HSetIfExists sets fields on key only when key already exists, preventing partial hashes.
func (e *ScriptExecutor) HSetIfExists(ctx context.Context, key string, kvPairs ...interface{}) (int64, error) {
	return e.manager.EvalShaInt(ctx, opHSetIfExists, []string{key}, encodeHashPairs(kvPairs)...)
}

// HSetIfExistsNotCancelled sets fields on key only when it exists and its state is not cancelled.
func (e *ScriptExecutor) HSetIfExistsNotCancelled(ctx context.Context, key string, kvPairs ...interface{}) (int64, error) {
	return e.manager.EvalShaInt(ctx, opHSetIfExistsNotCancel, []string{key}, encodeHashPairs(kvPairs)...)
}

// UnlockIfOwner atomically deletes lockKey only when its value matches owner.
func (e *ScriptExecutor) UnlockIfOwner(ctx context.Context, lockKey, owner string) (int64, error) {
	return e.manager.EvalShaInt(ctx, opUnlockIfOwner, []string{lockKey}, owner)
}

func (e *ScriptExecutor) CASSetWaiting(ctx context.Context, key, callbackToken, lastRunTime string) (int64, error) {
	return e.manager.EvalShaInt(ctx, opCASSetWaiting, []string{key}, callbackToken, lastRunTime)
}

func (e *ScriptExecutor) CASCompleteAsync(ctx context.Context, key, callbackToken, output, state, lastRunTime string) (int64, error) {
	return e.manager.EvalShaInt(ctx, opCASCompleteAsync, []string{key}, callbackToken, encodeStoredValue(output), state, lastRunTime)
}

func (e *ScriptExecutor) CASRetryAsync(ctx context.Context, key, callbackToken, output string, newRetry int8, lastRunTime string) (int64, error) {
	return e.manager.EvalShaInt(ctx, opCASRetryAsync, []string{key}, callbackToken, encodeStoredValue(output), newRetry, lastRunTime)
}

func (e *ScriptExecutor) CASCancelPending(ctx context.Context, key, output, lastRunTime string) (int64, error) {
	return e.manager.EvalShaInt(ctx, opCASCancelPending, []string{key}, encodeStoredValue(output), lastRunTime)
}

func (e *ScriptExecutor) CASCancelActive(ctx context.Context, key, output, lastRunTime string) (int64, error) {
	return e.manager.EvalShaInt(ctx, opCASCancelActive, []string{key}, encodeStoredValue(output), lastRunTime)
}

func (e *ScriptExecutor) CASRevertCancelledToPending(ctx context.Context, key, output, lastRunTime string) (int64, error) {
	return e.manager.EvalShaInt(ctx, opCASRevertCancelledPending, []string{key}, encodeStoredValue(output), lastRunTime)
}

func (e *ScriptExecutor) CASSetCallbackToken(ctx context.Context, key, callbackToken, lastRunTime string) (int64, error) {
	return e.manager.EvalShaInt(ctx, opCASSetCallbackToken, []string{key}, callbackToken, lastRunTime)
}

func (e *ScriptExecutor) SetOutputAndStateNotCancelled(ctx context.Context, key, output, state, lastRunTime string) (int64, error) {
	return e.manager.EvalShaInt(ctx, opSetOutputStateNotCancel, []string{key}, encodeStoredValue(output), state, lastRunTime)
}

func (e *ScriptExecutor) SetRetryNotCancelled(ctx context.Context, key string, retry int8, lastRunTime string) (int64, error) {
	return e.manager.EvalShaInt(ctx, opSetRetryNotCancel, []string{key}, retry, lastRunTime)
}

func (e *ScriptExecutor) CASCancelTask(ctx context.Context, key, lastRunTime string) (bool, int32, string, string, error) {
	res, err := e.manager.EvalSha(ctx, opCASCancelTask, []string{key}, lastRunTime)
	if err != nil {
		return false, 0, "", "", err
	}
	if len(res) < 4 {
		return false, 0, "", "", nil
	}
	updated := parseInt32(toString(res[0])) == 1
	shardID := parseInt32(toString(res[1]))
	prevState := toString(res[2])
	prevLastRunTime := toString(res[3])
	return updated, shardID, prevState, prevLastRunTime, nil
}

func (e *ScriptExecutor) CASRevertTaskCancel(ctx context.Context, key, lastRunTime, prevState, prevLastRunTime string) (int64, error) {
	return e.manager.EvalShaInt(ctx, opCASRevertTaskCancel, []string{key}, lastRunTime, prevState, prevLastRunTime)
}

// TaskSetStateSingle updates the task state hash field and returns (updated, shardID, executeTime).
func (e *ScriptExecutor) TaskSetStateSingle(ctx context.Context, key, state string, onlyIfExists bool) (bool, int32, string, error) {
	flag := "0"
	if onlyIfExists {
		flag = "1"
	}
	res, err := e.manager.EvalSha(ctx, opTaskSetStateSingle, []string{key}, state, flag)
	if err != nil {
		return false, 0, "", err
	}
	if len(res) < 3 {
		return false, 0, "", nil
	}
	updated := toInt64(res[0]) == 1
	shardID := parseInt32(toString(res[1]))
	execTime := toString(res[2])
	return updated, shardID, execTime, nil
}

// HGetAllBatch reads multiple hash keys, preserving input key order.
// Standalone uses a single Lua round-trip; Cluster uses a single go-redis pipeline routed per node.
func (e *ScriptExecutor) HGetAllBatch(ctx context.Context, keys []string) ([]map[string]string, error) {
	if len(keys) == 0 {
		return nil, nil
	}
	if !e.isCluster {
		return e.hgetAllBatchChunk(ctx, keys)
	}

	pipe := e.client.Cmd().Pipeline()
	cmds := make([]*redis.MapStringStringCmd, len(keys))
	for i, k := range keys {
		cmds[i] = pipe.HGetAll(ctx, k)
	}
	if _, err := pipe.Exec(ctx); err != nil && err != redis.Nil {
		return nil, err
	}

	out := make([]map[string]string, len(keys))
	for i, c := range cmds {
		m, err := c.Result()
		if err != nil && err != redis.Nil {
			return nil, err
		}
		if len(m) > 0 {
			out[i] = m
		}
	}
	return out, nil
}

func (e *ScriptExecutor) hgetAllBatchChunk(ctx context.Context, keys []string) ([]map[string]string, error) {
	res, err := e.manager.EvalSha(ctx, opHGetAllBatch, keys)
	if err != nil {
		return nil, err
	}
	out := make([]map[string]string, len(keys))
	for i := 0; i < len(res) && i < len(keys); i++ {
		out[i] = flatSliceToMap(res[i])
	}
	return out, nil
}

// GetByIndex reads all hashes referenced by an index set. Returns (indexExists, maps, err).
func (e *ScriptExecutor) GetByIndex(ctx context.Context, indexKey, entityPrefix, entitySuffix string) (bool, []map[string]string, error) {
	if !e.isCluster {
		res, err := e.manager.EvalSha(ctx, opGetByIndex, []string{indexKey}, entityPrefix, entitySuffix)
		if err != nil {
			return false, nil, err
		}
		if len(res) == 0 || toInt64(res[0]) == 0 {
			return false, nil, nil
		}
		if len(res) < 2 {
			return true, nil, nil
		}
		return true, parseHashList(res[1]), nil
	}

	c := e.client.Cmd()
	exists, err := c.Exists(ctx, indexKey).Result()
	if err != nil {
		return false, nil, err
	}
	if exists == 0 {
		return false, nil, nil
	}
	ids, err := c.SMembers(ctx, indexKey).Result()
	if err != nil && err != redis.Nil {
		return false, nil, err
	}
	entityKeys := make([]string, 0, len(ids))
	for _, id := range ids {
		if id == EmptySentinel {
			continue
		}
		entityKeys = append(entityKeys, entityPrefix+id+entitySuffix)
	}
	if len(entityKeys) == 0 {
		return true, nil, nil
	}
	maps, err := e.HGetAllBatch(ctx, entityKeys)
	if err != nil {
		return false, nil, err
	}
	out := make([]map[string]string, 0, len(maps))
	for _, m := range maps {
		if len(m) > 0 {
			out = append(out, m)
		}
	}
	return true, out, nil
}

// GetByIndexes reads all hashes referenced by multiple index sets in one round-trip (standalone) or pipelined batches (cluster).
// Returned hits and items align positionally with indexKeys.
func (e *ScriptExecutor) GetByIndexes(ctx context.Context, indexKeys []string, entityPrefix, entitySuffix string) ([]bool, [][]map[string]string, error) {
	if len(indexKeys) == 0 {
		return nil, nil, nil
	}
	if len(indexKeys) == 1 {
		hit, maps, err := e.GetByIndex(ctx, indexKeys[0], entityPrefix, entitySuffix)
		if err != nil {
			return nil, nil, err
		}
		return []bool{hit}, [][]map[string]string{maps}, nil
	}

	hits := make([]bool, len(indexKeys))
	groups := make([][]map[string]string, len(indexKeys))

	if !e.isCluster {
		res, err := e.manager.EvalSha(ctx, opGetByIndexes, indexKeys, entityPrefix, entitySuffix)
		if err != nil {
			return nil, nil, err
		}
		for i := 0; i < len(res) && i < len(indexKeys); i++ {
			entry, ok := res[i].([]interface{})
			if !ok || len(entry) == 0 || toInt64(entry[0]) == 0 {
				continue
			}
			hits[i] = true
			if len(entry) >= 2 {
				groups[i] = parseHashList(entry[1])
			}
		}
		return hits, groups, nil
	}

	c := e.client.Cmd()
	pipe := c.Pipeline()
	existsCmds := make([]*redis.IntCmd, len(indexKeys))
	membersCmds := make([]*redis.StringSliceCmd, len(indexKeys))
	for i, k := range indexKeys {
		existsCmds[i] = pipe.Exists(ctx, k)
		membersCmds[i] = pipe.SMembers(ctx, k)
	}
	if _, err := pipe.Exec(ctx); err != nil && err != redis.Nil {
		return nil, nil, err
	}

	type memberRef struct {
		groupIdx int
		key      string
	}
	refs := make([]memberRef, 0)
	entityKeys := make([]string, 0)
	for i := range indexKeys {
		exists, err := existsCmds[i].Result()
		if err != nil {
			return nil, nil, err
		}
		if exists == 0 {
			continue
		}
		hits[i] = true
		ids, err := membersCmds[i].Result()
		if err != nil && err != redis.Nil {
			return nil, nil, err
		}
		for _, id := range ids {
			if id == EmptySentinel {
				continue
			}
			ek := entityPrefix + id + entitySuffix
			refs = append(refs, memberRef{groupIdx: i, key: ek})
			entityKeys = append(entityKeys, ek)
		}
	}
	if len(entityKeys) == 0 {
		return hits, groups, nil
	}

	maps, err := e.HGetAllBatch(ctx, entityKeys)
	if err != nil {
		return nil, nil, err
	}
	for i, m := range maps {
		if len(m) > 0 {
			g := refs[i].groupIdx
			groups[g] = append(groups[g], m)
		}
	}
	return hits, groups, nil
}

// GetTodoByShards fetches due tasks across shard ZSETs. When sentinelKey is non-empty and missing, warmed is false.
func (e *ScriptExecutor) GetTodoByShards(ctx context.Context, shardKeys []string, maxScore float64, perShard, limit int, taskPrefix, taskSuffix, sentinelKey string, states []string) (warmed bool, items []map[string]string, err error) {
	if len(shardKeys) == 0 || len(states) == 0 {
		return true, nil, nil
	}
	maxScoreStr := strconv.FormatFloat(maxScore, 'f', -1, 64)

	if !e.isCluster {
		luaKeys := make([]string, 0, len(shardKeys)+1)
		hasSentinel := "0"
		if sentinelKey != "" {
			luaKeys = append(luaKeys, sentinelKey)
			hasSentinel = "1"
		}
		luaKeys = append(luaKeys, shardKeys...)

		args := make([]interface{}, 0, 6+len(states))
		args = append(args, maxScoreStr, perShard, limit, taskPrefix, taskSuffix, hasSentinel)
		for _, s := range states {
			args = append(args, s)
		}
		res, err := e.manager.EvalSha(ctx, opGetTodoByShards, luaKeys, args...)
		if err != nil {
			return false, nil, err
		}
		if len(res) == 0 {
			return true, nil, nil
		}
		if toString(res[0]) == "NOT_WARMED" {
			return false, nil, nil
		}
		if len(res) < 2 {
			return true, nil, nil
		}
		return true, parseHashList(res[1]), nil
	}

	c := e.client.Cmd()
	if sentinelKey != "" {
		exists, err := c.Exists(ctx, sentinelKey).Result()
		if err != nil {
			return false, nil, err
		}
		if exists == 0 {
			return false, nil, nil
		}
	}
	zRange := &redis.ZRangeBy{Min: "-inf", Max: maxScoreStr}
	if perShard > 0 {
		zRange.Offset = 0
		zRange.Count = int64(perShard)
	}
	lists := make([][]string, 0, len(shardKeys))
	maxLen := 0
	for _, k := range shardKeys {
		part, err := c.ZRangeByScore(ctx, k, zRange).Result()
		if err != nil && err != redis.Nil {
			return false, nil, err
		}
		if len(part) > 0 {
			lists = append(lists, part)
			if len(part) > maxLen {
				maxLen = len(part)
			}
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
		}
	}
	if len(ids) == 0 {
		return true, nil, nil
	}
	taskKeys := make([]string, len(ids))
	for i, id := range ids {
		taskKeys[i] = taskPrefix + id + taskSuffix
	}
	maps, err := e.HGetAllBatch(ctx, taskKeys)
	if err != nil {
		return false, nil, err
	}
	stateSet := make(map[string]bool, len(states))
	for _, s := range states {
		stateSet[s] = true
	}
	out := make([]map[string]string, 0, len(maps))
	for _, m := range maps {
		if len(m) == 0 {
			continue
		}
		if parseInt(m["status"]) > 0 && stateSet[m["state"]] {
			out = append(out, m)
			if limit > 0 && len(out) >= limit {
				break
			}
		}
	}
	return true, out, nil
}

type taskBundleKeys struct {
	prefix     string
	taskKey    string
	subIdxKey  string
	edgeIdxKey string
	subPrefix  string
	subSuffix  string
}

func newTaskBundleKeys(prefix, taskID string) taskBundleKeys {
	if prefix == "" {
		prefix = DefaultKeyPrefix
	}
	return taskBundleKeys{
		prefix:     prefix,
		taskKey:    TaskKey(prefix, taskID),
		subIdxKey:  SubtaskIndexKey(prefix, taskID),
		edgeIdxKey: EdgeIndexKey(prefix, taskID),
		subPrefix:  prefix + ":subtask:{",
		subSuffix:  "}",
	}
}

func (e *ScriptExecutor) loadBundleMemberKeys(ctx context.Context, opName string, bk taskBundleKeys) ([]string, error) {
	c := e.client.Cmd()
	sids, err := c.SMembers(ctx, bk.subIdxKey).Result()
	if err != nil && err != redis.Nil {
		return nil, fmt.Errorf("%s SMembers subtasks: %w", opName, err)
	}
	keys := make([]string, 0, len(sids))
	for _, sid := range sids {
		if sid != EmptySentinel {
			keys = append(keys, SubtaskKey(bk.prefix, sid))
		}
	}
	return keys, nil
}

// ExpireTaskBundle sets ttlSeconds on the task, its subtask index and edges key, and all associated subtask keys.
func (e *ScriptExecutor) ExpireTaskBundle(ctx context.Context, prefix, taskID string, ttlSeconds int64) error {
	if ttlSeconds <= 0 {
		return nil
	}
	bk := newTaskBundleKeys(prefix, taskID)
	if !e.isCluster {
		_, err := e.manager.EvalShaInt(ctx, opTaskExpireBundle,
			[]string{bk.taskKey, bk.subIdxKey, bk.edgeIdxKey},
			ttlSeconds, bk.subPrefix, bk.subSuffix,
		)
		return err
	}

	memberKeys, err := e.loadBundleMemberKeys(ctx, "ExpireTaskBundle", bk)
	if err != nil {
		return err
	}
	cmds := make([]RedisCmd, 0, 3+len(memberKeys))
	for _, k := range [3]string{bk.taskKey, bk.subIdxKey, bk.edgeIdxKey} {
		cmds = append(cmds, RedisCmd{Key: k, Args: []interface{}{"EXPIRE", k, ttlSeconds}})
	}
	for _, k := range memberKeys {
		cmds = append(cmds, RedisCmd{Key: k, Args: []interface{}{"EXPIRE", k, ttlSeconds}})
	}
	return e.ExecBatch(ctx, cmds)
}

// PersistTaskBundle removes expiration from the task, its subtask index and edges key, and all associated subtask keys.
func (e *ScriptExecutor) PersistTaskBundle(ctx context.Context, prefix, taskID string) error {
	bk := newTaskBundleKeys(prefix, taskID)
	if !e.isCluster {
		_, err := e.manager.EvalShaInt(ctx, opTaskPersistBundle,
			[]string{bk.taskKey, bk.subIdxKey, bk.edgeIdxKey},
			bk.subPrefix, bk.subSuffix,
		)
		return err
	}

	memberKeys, err := e.loadBundleMemberKeys(ctx, "PersistTaskBundle", bk)
	if err != nil {
		return err
	}
	cmds := make([]RedisCmd, 0, 3+len(memberKeys))
	for _, k := range [3]string{bk.taskKey, bk.subIdxKey, bk.edgeIdxKey} {
		cmds = append(cmds, RedisCmd{Key: k, Args: []interface{}{"PERSIST", k}})
	}
	for _, k := range memberKeys {
		cmds = append(cmds, RedisCmd{Key: k, Args: []interface{}{"PERSIST", k}})
	}
	return e.ExecBatch(ctx, cmds)
}

// DeleteTaskBundle removes the task, its subtasks, edges key, index set, and todo ZSET entry.
func (e *ScriptExecutor) DeleteTaskBundle(ctx context.Context, prefix, taskID string, shardID int32) error {
	bk := newTaskBundleKeys(prefix, taskID)
	shardKey := TodoShardSetKey(bk.prefix, shardID)
	if !e.isCluster {
		_, err := e.manager.EvalShaInt(ctx, opTaskDeleteBundle,
			[]string{bk.taskKey, bk.subIdxKey, bk.edgeIdxKey, shardKey},
			taskID, bk.subPrefix, bk.subSuffix,
		)
		return err
	}

	memberKeys, err := e.loadBundleMemberKeys(ctx, "DeleteTaskBundle", bk)
	if err != nil {
		return err
	}
	cmds := make([]RedisCmd, 0, 4+len(memberKeys))
	for _, k := range memberKeys {
		cmds = append(cmds, RedisCmd{Key: k, Args: []interface{}{"DEL", k}})
	}
	for _, k := range [3]string{bk.taskKey, bk.subIdxKey, bk.edgeIdxKey} {
		cmds = append(cmds, RedisCmd{Key: k, Args: []interface{}{"DEL", k}})
	}
	cmds = append(cmds, RedisCmd{Key: shardKey, Args: []interface{}{"ZREM", shardKey, taskID}})
	return e.ExecBatch(ctx, cmds)
}

// HSetCmd builds a RedisCmd for HSET from a non-empty field-value map.
func HSetCmd(key string, fields map[string]string) RedisCmd {
	if len(fields) == 0 {
		return RedisCmd{}
	}
	args := make([]interface{}, 0, 2+len(fields)*2)
	args = append(args, "HSET", key)
	for k, v := range fields {
		args = append(args, k, encodeStoredValue(v))
	}
	return RedisCmd{Key: key, Args: args}
}

func parseHashList(raw interface{}) []map[string]string {
	rawItems, ok := raw.([]interface{})
	if !ok {
		return nil
	}
	out := make([]map[string]string, 0, len(rawItems))
	for _, item := range rawItems {
		if m := flatSliceToMap(item); len(m) > 0 {
			out = append(out, m)
		}
	}
	return out
}

func flatSliceToMap(raw interface{}) map[string]string {
	arr, ok := raw.([]interface{})
	if !ok || len(arr) == 0 {
		return nil
	}
	m := make(map[string]string, len(arr)/2)
	for i := 0; i+1 < len(arr); i += 2 {
		m[toString(arr[i])] = toString(arr[i+1])
	}
	return m
}

func toString(v interface{}) string {
	switch x := v.(type) {
	case string:
		return x
	case []byte:
		return string(x)
	case int64:
		return strconv.FormatInt(x, 10)
	case float64:
		return strconv.FormatFloat(x, 'f', -1, 64)
	case nil:
		return ""
	default:
		return fmt.Sprint(x)
	}
}

func toInt64(v interface{}) int64 {
	switch x := v.(type) {
	case int64:
		return x
	case int:
		return int64(x)
	case float64:
		return int64(x)
	case string:
		n, _ := strconv.ParseInt(x, 10, 64)
		return n
	default:
		return 0
	}
}
