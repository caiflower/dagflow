package cached

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/caiflower/common-tools/pkg/basic"
	"github.com/caiflower/common-tools/pkg/logger"
	v2 "github.com/caiflower/common-tools/redis/v2"
	"github.com/caiflower/dagflow/taskx/dao"
	"github.com/caiflower/dagflow/taskx/dao/model"
	"github.com/caiflower/dagflow/taskx/dao/redisd"
	"github.com/caiflower/dagflow/taskx/types"
	"github.com/redis/go-redis/v9"
)

const maxWarmupPasses = 3

// ActiveTaskLister is an optional interface implemented by sqld.TaskDAO for paginated warmup queries.
type ActiveTaskLister interface {
	ListActiveTasksPage(ctx context.Context, states []string, afterID string, limit int) ([]model.Task, error)
}

// Coordinator manages Redis cache health, degrade cooldown, sentinel verification, and warmup.
type Coordinator struct {
	client     v2.RedisClient
	scripts    *redisd.ScriptExecutor
	keyCfg     *redisd.KeyConfig
	cfg        *CacheConfig
	sqlTask    dao.TaskDAO
	sqlSubtask dao.SubtaskDAO
	sqlEdge    dao.TaskEdgeDAO

	degradedUntil atomic.Int64
	dirtySince    atomic.Int64
	dirtyEpoch    atomic.Uint64
	needRewarm    atomic.Bool
	probing       atomic.Bool
	warming       atomic.Bool
}

// NewCoordinator creates a cache Coordinator for the given SQL and Redis backends.
func NewCoordinator(
	client v2.RedisClient,
	keyCfg *redisd.KeyConfig,
	cacheCfg *CacheConfig,
	sqlTask dao.TaskDAO,
	sqlSubtask dao.SubtaskDAO,
	sqlEdge dao.TaskEdgeDAO,
) *Coordinator {
	return &Coordinator{
		client:     client,
		scripts:    redisd.GetScriptExecutor(client),
		keyCfg:     keyCfg.Normalize(),
		cfg:        cacheCfg.Normalize(),
		sqlTask:    sqlTask,
		sqlSubtask: sqlSubtask,
		sqlEdge:    sqlEdge,
	}
}

// SentinelKey returns the Redis key indicating that active tasks have been warmed into cache.
func (c *Coordinator) SentinelKey() string {
	return c.keyCfg.Prefix + ":cache:warmed"
}

// WarmupLockKey returns the distributed lock key used to prevent thundering-herd warmups.
func (c *Coordinator) WarmupLockKey() string {
	return c.keyCfg.Prefix + ":cache:warmup:lock"
}

// CanUseCache reports whether Redis is healthy and ready for cache reads/writes.
func (c *Coordinator) CanUseCache(ctx context.Context) bool {
	now := time.Now().UnixNano()
	until := c.degradedUntil.Load()
	if until > 0 {
		if now < until {
			return false
		}
		if !c.probing.CompareAndSwap(false, true) {
			return false
		}
		err := c.client.Cmd().Ping(ctx).Err()
		if err != nil {
			c.probing.Store(false)
			c.MarkDegraded(err)
			return false
		}
		// Use CAS so a concurrent MarkDegraded call is never clobbered.
		c.degradedUntil.CompareAndSwap(until, 0)
		c.probing.Store(false)
	}
	if c.needRewarm.Load() {
		c.TriggerWarmup()
		return false
	}
	return true
}

// MarkDegraded enters degrade cooldown after a Redis failure and schedules re-warmup upon recovery.
func (c *Coordinator) MarkDegraded(err error) {
	now := time.Now()
	c.degradedUntil.Store(now.Add(c.cfg.DegradeCooldown).UnixNano())
	c.dirtySince.Store(now.UnixNano())
	c.dirtyEpoch.Add(1)
	c.needRewarm.Store(true)
	logger.Warnf("[cached] Redis degraded for %v due to error: %v", c.cfg.DegradeCooldown, err)
}

// MarkDirty marks the cache as out-of-sync so the next recovery triggers a re-warmup.
func (c *Coordinator) MarkDirty() {
	c.dirtySince.Store(time.Now().UnixNano())
	c.dirtyEpoch.Add(1)
	c.needRewarm.Store(true)
}

// IsDegraded reports whether the coordinator is currently inside a degrade cooldown window.
func (c *Coordinator) IsDegraded() bool {
	return time.Now().UnixNano() < c.degradedUntil.Load()
}

// TriggerWarmup starts an asynchronous single-flight warmup if one is not already running.
func (c *Coordinator) TriggerWarmup() {
	if !c.warming.CompareAndSwap(false, true) {
		return
	}
	go func() {
		defer c.warming.Store(false)
		if err := c.runWarmup(context.Background()); err != nil {
			logger.Warnf("[cached] async warmup failed: %v", err)
		}
	}()
}

// Warmup synchronously warms active (pending/running) tasks from SQL into Redis.
func (c *Coordinator) Warmup(ctx context.Context) error {
	if !c.warming.CompareAndSwap(false, true) {
		return nil
	}
	defer c.warming.Store(false)
	return c.runWarmup(ctx)
}

func (c *Coordinator) runWarmup(ctx context.Context) error {
	// If another node already finished warming after our last dirty event, avoid redundant cluster warmup storms.
	if c.needRewarm.Load() {
		if val, err := c.client.Cmd().Get(ctx, c.SentinelKey()).Result(); err == nil {
			if warmedAt, parseErr := strconv.ParseInt(val, 10, 64); parseErr == nil && warmedAt > c.dirtySince.Load() {
				c.needRewarm.Store(false)
				return nil
			}
		}
	}

	lockKey := c.WarmupLockKey()
	owner := newLockOwner()
	acquired, err := c.client.Cmd().SetNX(ctx, lockKey, owner, c.cfg.WarmupLockTTL).Result()
	if err != nil {
		c.MarkDegraded(err)
		return fmt.Errorf("warmup acquire lock: %w", err)
	}
	if !acquired {
		return nil
	}
	defer func() {
		_, _ = c.scripts.UnlockIfOwner(context.Background(), lockKey, owner)
	}()

	activeStates := []string{"pending", "running"}
	totalWarmed := 0

	// Repeat if concurrent writes bumped dirtyEpoch while scanning SQL, preventing silent task loss.
	for pass := 0; pass < maxWarmupPasses; pass++ {
		startEpoch := c.dirtyEpoch.Load()
		passCount, err := c.scanAndWarmActiveTasks(ctx, activeStates)
		if err != nil {
			return err
		}
		totalWarmed = passCount

		warmedAt := strconv.FormatInt(time.Now().UnixNano(), 10)
		if err := c.client.Cmd().Set(ctx, c.SentinelKey(), warmedAt, 0).Err(); err != nil {
			c.MarkDegraded(err)
			return fmt.Errorf("warmup set sentinel: %w", err)
		}

		if c.dirtyEpoch.Load() == startEpoch {
			c.needRewarm.Store(false)
			c.degradedUntil.Store(0)
			if totalWarmed > 0 {
				logger.Infof("[cached] warmup completed: %d active tasks loaded into Redis", totalWarmed)
			} else {
				logger.Debugf("[cached] warmup completed: 0 active tasks")
			}
			return nil
		}
	}

	logger.Warnf("[cached] warmup completed %d passes with concurrent writes still arriving; keeping needRewarm set", maxWarmupPasses)
	return nil
}

func (c *Coordinator) scanAndWarmActiveTasks(ctx context.Context, activeStates []string) (int, error) {
	totalWarmed := 0
	if lister, ok := c.sqlTask.(ActiveTaskLister); ok {
		var afterID string
		for {
			tasks, err := lister.ListActiveTasksPage(ctx, activeStates, afterID, c.cfg.WarmupBatchSize)
			if err != nil {
				return totalWarmed, fmt.Errorf("warmup list active tasks: %w", err)
			}
			if len(tasks) == 0 {
				break
			}
			if err := c.warmTaskBatch(ctx, tasks); err != nil {
				c.MarkDegraded(err)
				return totalWarmed, err
			}
			totalWarmed += len(tasks)
			afterID = tasks[len(tasks)-1].ID
			if len(tasks) < c.cfg.WarmupBatchSize {
				break
			}
		}
		return totalWarmed, nil
	}

	farFuture := basic.NewFromTime(time.Now().Add(100 * 365 * 24 * time.Hour))
	tasks, err := c.sqlTask.GetTodoTask(ctx, activeStates, farFuture)
	if err != nil {
		return 0, fmt.Errorf("warmup get todo tasks: %w", err)
	}
	if len(tasks) > 0 {
		if err := c.warmTaskBatch(ctx, tasks); err != nil {
			c.MarkDegraded(err)
			return 0, err
		}
		totalWarmed = len(tasks)
	}
	return totalWarmed, nil
}

func (c *Coordinator) warmTaskBatch(ctx context.Context, tasks []model.Task) error {
	taskIDs := make([]string, len(tasks))
	for i := range tasks {
		taskIDs[i] = tasks[i].ID
	}
	allSubtasks, err := c.sqlSubtask.GetByTaskIDs(ctx, taskIDs)
	if err != nil {
		return err
	}
	allEdges, err := c.sqlEdge.GetByTaskIDs(ctx, taskIDs)
	if err != nil {
		return err
	}
	subtasksByTask := make(map[string][]model.Subtask, len(tasks))
	for _, s := range allSubtasks {
		subtasksByTask[s.TaskID] = append(subtasksByTask[s.TaskID], s)
	}
	edgesByTask := make(map[string][]model.TaskEdge, len(tasks))
	for _, e := range allEdges {
		edgesByTask[e.TaskID] = append(edgesByTask[e.TaskID], e)
	}

	cmds := make([]redisd.RedisCmd, 0, len(tasks)*4)
	for i := range tasks {
		t := &tasks[i]
		taskCmds, err := redisd.BuildTaskInsertCmds(c.keyCfg, t)
		if err != nil {
			return err
		}
		cmds = append(cmds, taskCmds...)

		if subtasks := subtasksByTask[t.ID]; len(subtasks) > 0 {
			subCmds, err := redisd.BuildSubtaskInsertCmds(c.keyCfg, subtasks)
			if err != nil {
				return err
			}
			cmds = append(cmds, subCmds...)
		}

		edgeCmds, err := redisd.BuildEdgeInsertCmds(c.keyCfg, t.ID, edgesByTask[t.ID])
		if err != nil {
			return err
		}
		cmds = append(cmds, edgeCmds...)
	}
	return c.scripts.ExecBatch(ctx, cmds)
}

// SyncTask loads a single task, its subtasks, and its edges from SQL and writes them to Redis.
func (c *Coordinator) SyncTask(ctx context.Context, taskID string) error {
	if !c.CanUseCache(ctx) {
		c.MarkDirty()
		return nil
	}
	task, err := c.sqlTask.GetByID(ctx, taskID)
	if err != nil {
		return err
	}
	if task == nil {
		return nil
	}
	if err := c.warmTaskBatch(ctx, []model.Task{*task}); err != nil {
		c.MarkDegraded(err)
		return err
	}
	if types.IsTerminalState(task.State) {
		ttlSec := int64(c.cfg.TerminalTTL.Seconds())
		if ttlSec > 0 {
			if err := c.scripts.ExpireTaskBundle(ctx, c.keyCfg.Prefix, task.ID, ttlSec); err != nil {
				c.MarkDegraded(err)
				return err
			}
		}
	} else {
		if err := c.scripts.PersistTaskBundle(ctx, c.keyCfg.Prefix, task.ID); err != nil {
			c.MarkDegraded(err)
			return err
		}
	}
	return nil
}

// BackfillTTLForTask returns a bounded TTL (in seconds) when backfilling subtasks/edges of a terminal or expired task, or 0 for active tasks.
func (c *Coordinator) BackfillTTLForTask(ctx context.Context, taskID string) int64 {
	ttlSec := int64(c.cfg.TerminalTTL.Seconds())
	if ttlSec <= 0 || taskID == "" {
		return 0
	}
	state, err := c.client.Cmd().HGet(ctx, redisd.TaskKey(c.keyCfg.Prefix, taskID), "state").Result()
	if err == nil {
		if types.IsTerminalState(state) {
			return ttlSec
		}
		return 0
	}
	if err != redis.Nil {
		return ttlSec
	}
	task, sqlErr := c.sqlTask.GetByID(ctx, taskID)
	if sqlErr != nil || task == nil || types.IsTerminalState(task.State) {
		return ttlSec
	}
	return 0
}

func newLockOwner() string {
	var b [16]byte
	if _, err := rand.Read(b[:]); err == nil {
		return hex.EncodeToString(b[:])
	}
	return strconv.FormatInt(time.Now().UnixNano(), 10)
}
