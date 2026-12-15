/*
 * Copyright 2024 caiflower Authors
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package taskx

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"sync"
	"time"

	"sync/atomic"

	"github.com/caiflower/common-tools/pkg/basic"
	"github.com/caiflower/common-tools/pkg/inflight"
	"github.com/caiflower/dagflow/taskx/backup"
	"github.com/caiflower/dagflow/taskx/dao"
	"github.com/caiflower/dagflow/taskx/dao/cached"
	"github.com/caiflower/dagflow/taskx/dao/model"
	"github.com/caiflower/dagflow/taskx/dao/redisd"
	"github.com/caiflower/dagflow/taskx/dao/sqld"
	"github.com/caiflower/dagflow/taskx/executor"
	"github.com/caiflower/dagflow/taskx/proto"
	"github.com/caiflower/dagflow/taskx/query"
	"github.com/caiflower/dagflow/taskx/types"

	"github.com/caiflower/common-tools/cluster"
	dbv1 "github.com/caiflower/common-tools/db/v1"
	"github.com/caiflower/common-tools/pkg/bean"
	golocalv1 "github.com/caiflower/common-tools/pkg/golocal/v1"
	"github.com/caiflower/common-tools/pkg/logger"
	"github.com/caiflower/common-tools/pkg/tools"
	v2 "github.com/caiflower/common-tools/redis/v2"
	gocache "github.com/patrickmn/go-cache"
	"github.com/uptrace/bun"
)

var SingletonTaskDispatcher = &taskDispatcher{}

var initOnce sync.Once

type taskDispatcher struct {
	cluster.DefaultCaller
	Cluster       cluster.ICluster    `autowired:""`
	TaskDao       dao.TaskDAO         `autowired:""`
	TaskBakDao    dao.TaskBakDAO      `autowired:""`
	SubtaskDao    dao.SubtaskDAO      `autowired:""`
	SubtaskBakDao dao.SubtaskBakDAO   `autowired:""`
	TaskEdgeDao   dao.TaskEdgeDAO     `autowired:""`
	DBClient      dbv1.DB             `autowired:""`
	BackupManager types.BackupManager `autowired:""`
	TaskReceiver  *taskReceiver       `autowired:""`

	cfg                    *Config
	running                atomic.Value
	runningTick            atomic.Bool
	allocateWorkerInflight *inflight.InFlight
	inQueueTasks           sync.Map
	retryScheduled         sync.Map // taskID -> time.Time, tracks future delayed wakeups separately from immediate queue
	delayQueue             *basic.DelayQueue
	lastMasterCallTime     atomic.Value // last scan tick time, used for throttling
	lastRunningScanTime    atomic.Value // last successful scan tick time that included running tasks
	lastRunningScanEpoch   atomic.Uint64
	taskCache              *gocache.Cache // taskID -> *Task, caches compiled DAGs with automatic expiration cleanup
	taskCacheShard         sync.Map       // taskID -> int32 shardID
	randSource             *rand.Rand     // local random number generator to avoid global lock
	randMu                 sync.Mutex     // protects randSource from concurrent access

	routerMu         sync.Mutex
	router           *shardRouter
	dispatchMu       sync.Mutex
	dispatchRunning  bool
	dispatchStopChan chan struct{}
	dispatchBuckets  []chan string
	dispatchWG       sync.WaitGroup
	closed           atomic.Bool
	shardScanOffset  atomic.Uint64
	cacheCoordinator *cached.Coordinator
	notifierMu       sync.RWMutex
	ownerNotifier    *ownerNotifier
}

// Re-exported types for backward compatibility.
type (
	BackupConfig     = types.BackupConfig
	BackupManager    = types.BackupManager
	TaskDetail       = types.TaskDetail
	TaskQueryService = types.TaskQueryService
)

type Config struct {
	TaskWorker               int           `yaml:"taskWorker" default:"20"`
	TaskQueueSize            int           `yaml:"taskQueueSize" default:"100"`
	SubtaskWorker            int           `yaml:"subtaskWorker" default:"100"`
	SubtaskQueueSize         int           `yaml:"subtaskQueueSize" default:"200"`
	SubtaskRollbackWorker    int           `yaml:"subtaskRollbackWorker" default:"50"`
	SubtaskRollbackQueueSize int           `yaml:"subtaskRollbackQueueSize" default:"100"`
	RemoteCallTimeout        time.Duration `yaml:"remoteCallTimeout" default:"3s"`
	// DispatchMode selects task dispatching mode: "master" (default) or "sharded".
	DispatchMode string `yaml:"dispatchMode" default:"master"`
	// ShardCount is the fixed number of logical shards used in sharded mode.
	ShardCount int `yaml:"shardCount" default:"256"`
	// DispatchWorker is the number of per-node bucketed dispatch goroutines.
	DispatchWorker int `yaml:"dispatchWorker" default:"16"`
	// ScanBatchLimit caps the number of tasks fetched per scan tick in sharded mode.
	ScanBatchLimit int `yaml:"scanBatchLimit" default:"1000"`
	// RunningScanInterval controls how often the fallback scan includes running tasks (default 30s).
	RunningScanInterval time.Duration `yaml:"runningScanInterval" default:"30s"`
	BackUpConfig        types.BackupConfig
	// StorageBackend selects the persistence backend: "sql" (default), "redis", or "both".
	StorageBackend string `yaml:"storageBackend" default:"sql"`
	// RedisClient is required when StorageBackend is "redis" or "both".
	RedisClient v2.RedisClient `yaml:"-" json:"-"`
	// Tables overrides the physical table names used by the taskx DAO
	// models. Any field left empty falls back to the default value
	// (the same name used in the model's bun:"table:..." tag). When nil,
	// all tables use their default names. Used when StorageBackend is "sql" or "both".
	Tables *sqld.TableConfig `yaml:"tables" json:"tables"`
	// RedisKeys configures the key prefix for Redis storage. Used when StorageBackend is "redis" or "both".
	RedisKeys *redisd.KeyConfig `yaml:"redisKeys" json:"redisKeys"`
	// CacheConfig configures TTL, degrade cooldown, and warmup settings when StorageBackend is "both".
	CacheConfig *cached.CacheConfig `yaml:"cacheConfig" json:"cacheConfig"`
}

type affinity struct {
	Type   types.TaskAffinityType
	Worker string
}

// taskCache caches compiled Tasks to avoid rebuilding the DAG on every scheduling cycle, with 30s auto-expiration

// masterCallMinInterval is the minimum interval between MasterCall invocations to avoid frequent DB queries
const masterCallMinInterval = 5 * time.Second

// defaultRunningScanInterval is the default interval between fallback scans that include running tasks.
const defaultRunningScanInterval = 30 * time.Second

func normalizeDispatchConfig(cfg *Config) {
	switch cfg.DispatchMode {
	case "", DispatchModeMaster:
		cfg.DispatchMode = DispatchModeMaster
	case DispatchModeSharded:
	default:
		panic(fmt.Sprintf("taskx: invalid DispatchMode %q, valid values: master, sharded", cfg.DispatchMode))
	}
	if cfg.ShardCount <= 0 {
		cfg.ShardCount = DefaultShardCount
	}
	if cfg.ShardCount > MaxShardCount {
		panic(fmt.Sprintf("taskx: ShardCount %d exceeds max %d", cfg.ShardCount, MaxShardCount))
	}
	if cfg.DispatchWorker <= 0 {
		cfg.DispatchWorker = DefaultDispatchWorker
	}
	if cfg.DispatchWorker > MaxDispatchWorker {
		panic(fmt.Sprintf("taskx: DispatchWorker %d exceeds max %d", cfg.DispatchWorker, MaxDispatchWorker))
	}
	if cfg.ScanBatchLimit <= 0 {
		cfg.ScanBatchLimit = DefaultScanBatchLimit
	}
	if cfg.ScanBatchLimit > MaxScanBatchLimit {
		panic(fmt.Sprintf("taskx: ScanBatchLimit %d exceeds max %d", cfg.ScanBatchLimit, MaxScanBatchLimit))
	}
}

func InitTaskDispatcher(cfg *Config) {
	initTaskDispatcher(cfg, nil)
}

// InitTaskDispatcherWithDB initializes the taskx dispatcher with an existing DB client.
func InitTaskDispatcherWithDB(cfg *Config, client *dbv1.Client) {
	initTaskDispatcher(cfg, client)
}

func initTaskDispatcher(cfg *Config, dbClient *dbv1.Client) {
	initOnce.Do(func() {
		_ = tools.DoTagFunc(cfg, []tools.FnObj{{Fn: tools.SetDefaultValueIfNil}})
		normalizeDispatchConfig(cfg)

		switch cfg.StorageBackend {
		case "sql", "":
			cfg.StorageBackend = "sql"
		case "redis":
			if cfg.RedisClient == nil {
				panic("taskx: StorageBackend=redis requires Config.RedisClient to be set")
			}
		case "both":
			if dbClient == nil {
				panic("taskx: StorageBackend=both requires a non-nil SQL DB client (use InitTaskDispatcherWithDB)")
			}
			if cfg.RedisClient == nil {
				panic("taskx: StorageBackend=both requires Config.RedisClient to be set")
			}
		default:
			panic(fmt.Sprintf("taskx: invalid StorageBackend %q, valid values: sql, redis, both", cfg.StorageBackend))
		}

		_tr.subtaskWorker = cfg.SubtaskWorker
		_tr.subtaskRollbackWorker = cfg.SubtaskRollbackWorker
		_tr.subtaskQueueSize = cfg.SubtaskQueueSize
		_tr.subtaskRollbackQueueSize = cfg.SubtaskRollbackQueueSize
		_tr.cfg = cfg
		_tr.subtaskInflight = inflight.NewInFlight()
		SingletonTaskDispatcher.cfg = cfg
		if dbClient != nil {
			SingletonTaskDispatcher.DBClient = dbClient
		}
		SingletonTaskDispatcher.delayQueue = basic.NewDelayQueue()
		SingletonTaskDispatcher.randSource = rand.New(rand.NewSource(time.Now().UnixNano()))
		SingletonTaskDispatcher.allocateWorkerInflight = inflight.NewInFlight()
		SingletonTaskDispatcher.taskCache = SingletonTaskDispatcher.newTaskCache()

		normalizeRedisKeys := func() *redisd.KeyConfig {
			keyCfg := cfg.RedisKeys.Normalize()
			if cfg.RedisKeys == nil || cfg.RedisKeys.ShardCount <= 0 {
				keyCfg.ShardCount = cfg.ShardCount
			} else if keyCfg.ShardCount != cfg.ShardCount {
				panic(fmt.Sprintf("taskx: RedisKeys.ShardCount (%d) must match Config.ShardCount (%d)", keyCfg.ShardCount, cfg.ShardCount))
			}
			return keyCfg
		}

		normalizeTables := func() *sqld.TableConfig {
			tables := cfg.Tables.Normalize()
			if cfg.Tables != nil {
				cfg.Tables = tables
			}
			return tables
		}

		switch cfg.StorageBackend {
		case "redis":
			keyCfg := normalizeRedisKeys()
			bean.AddBean(redisd.NewTaskDAOWithConfig(cfg.RedisClient, keyCfg))
			bean.AddBean(redisd.NewTaskBakDAOWithConfig(cfg.RedisClient, keyCfg))
			bean.AddBean(redisd.NewSubtaskDAOWithConfig(cfg.RedisClient, keyCfg))
			bean.AddBean(redisd.NewSubtaskBakDAOWithConfig(cfg.RedisClient, keyCfg))
			bean.AddBean(redisd.NewTaskEdgeDAOWithConfig(cfg.RedisClient, keyCfg))
			if cfg.BackUpConfig.Age == 0 {
				cfg.BackUpConfig.Age = 24 * time.Hour
			}
			bean.AddBean(redisd.NewTaskEdgeArchiveDAOWithConfig(cfg.RedisClient, keyCfg))
			bean.AddBean(&backup.RedisBackupManager{RedisClient: cfg.RedisClient, KeyPrefix: keyCfg.Prefix})
			bean.AddBean(&query.DefaultTaskQueryService{DisableArchiveFallback: true})
		case "both":
			tables := normalizeTables()
			keyCfg := normalizeRedisKeys()
			bundle := cached.NewBundle(dbClient, tables, cfg.RedisClient, keyCfg, cfg.CacheConfig)
			SingletonTaskDispatcher.cacheCoordinator = bundle.Coordinator
			bean.AddBean(bundle.TaskDAO)
			bean.AddBean(bundle.SubtaskDAO)
			bean.AddBean(bundle.TaskEdgeDAO)
			bean.AddBean(sqld.NewTaskBakDAOWithConfig(dbClient, tables.TaskBak))
			bean.AddBean(sqld.NewSubtaskBakDAOWithConfig(dbClient, tables.SubtaskBak))
			bean.AddBean(sqld.NewTaskEdgeArchiveDAOWithConfig(dbClient, tables.TaskEdgeArchive))
			bean.AddBean(&backup.HybridBackupManager{
				DBClient:    dbClient,
				Tables:      tables,
				RedisClient: cfg.RedisClient,
				KeyPrefix:   keyCfg.Prefix,
			})
			bean.AddBean(&query.DefaultTaskQueryService{})
			bundle.Coordinator.TriggerWarmup()
		default:
			tables := normalizeTables()
			bean.AddBean(sqld.NewTaskDAOWithConfig(dbClient, tables.Task))
			bean.AddBean(sqld.NewTaskBakDAOWithConfig(dbClient, tables.TaskBak))
			bean.AddBean(sqld.NewSubtaskDAOWithConfig(dbClient, tables.Subtask))
			bean.AddBean(sqld.NewSubtaskBakDAOWithConfig(dbClient, tables.SubtaskBak))
			bean.AddBean(sqld.NewTaskEdgeDAOWithConfig(dbClient, tables.TaskEdge))
			bean.AddBean(sqld.NewTaskEdgeArchiveDAOWithConfig(dbClient, tables.TaskEdgeArchive))
			bean.AddBean(&backup.SQLBackupManager{Tables: tables})
			bean.AddBean(&query.DefaultTaskQueryService{})
		}

		bean.AddBean(SingletonTaskDispatcher)
		bean.AddBean(_tr)
	})
}

// SyncTaskToCache loads a committed task from SQL into Redis when running in "both" mode.
func SyncTaskToCache(ctx context.Context, taskID string) error {
	return SingletonTaskDispatcher.SyncTaskToCache(ctx, taskID)
}

// SyncTaskToCache loads a committed task from SQL into Redis when running in "both" mode.
func (t *taskDispatcher) SyncTaskToCache(ctx context.Context, taskID string) error {
	if t.cacheCoordinator == nil {
		return nil
	}
	return t.cacheCoordinator.SyncTask(ctx, taskID)
}

// StartReceiver 启动 taskx receiver 的 worker pool。
// 必须在 bean.Ioc() 完成之后调用（确保 Cluster/DAO 已注入）。
func StartReceiver() error {
	return _tr.Start()
}

// StopReceiver 停止 taskx receiver。
func StopReceiver() {
	_tr.Close()
}

// StopDispatcher stops the local task dispatcher loop and clears cached DAGs.
func StopDispatcher() {
	SingletonTaskDispatcher.shutdown(true)
}

func (t *taskDispatcher) MasterCall() {
	t.scheduleTick(true)
}

func (t *taskDispatcher) SlaverCall(_ string) {
	if !t.isSharded() {
		return
	}
	t.scheduleTick(false)
}

func (t *taskDispatcher) scheduleTick(includeBackup bool) {
	if t.closed.Load() {
		return
	}
	if t.Cluster == nil {
		logger.Trace("[scheduleTick] Cluster is nil, skip")
		return
	}
	if !t.Cluster.IsReady() {
		logger.Trace("[scheduleTick] Cluster not ready, skip")
		return
	}
	if t.isSharded() {
		t.startDispatchLoop()
	}

	// Throttle: skip if less than masterCallMinInterval since last call
	if lastCall := t.lastMasterCallTime.Load(); lastCall != nil {
		if time.Since(lastCall.(time.Time)) < masterCallMinInterval {
			logger.Trace("[scheduleTick] throttled, lastCall=%v, elapsed=%v", lastCall.(time.Time).Format("15:04:05.000"), time.Since(lastCall.(time.Time)))
			return
		}
	}

	if !t.runningTick.CompareAndSwap(false, true) {
		logger.Trace("[scheduleTick] already running, skip")
		return
	}

	logger.Debug("[scheduleTick] executing, mode=%s isLeader=%v isReady=%v", t.getRouter().Mode(), t.Cluster.IsLeader(), t.Cluster.IsReady())

	t.lastMasterCallTime.Store(time.Now())

	golocalv1.PutTraceID(tools.UUID())
	defer func() {
		golocalv1.Clean()
		t.runningTick.Store(false)
	}()

	// handle task
	t.handleTask(context.TODO())
	// backup task and broadcast authoritative alive-node view (leader only)
	if includeBackup {
		if t.isSharded() {
			t.broadcastAliveNodes(context.TODO())
		}
		t.backupTask()
	}
}

func (t *taskDispatcher) broadcastAliveNodes(ctx context.Context) {
	if t.closed.Load() || t.Cluster == nil || !t.Cluster.IsLeader() {
		return
	}
	aliveNodes := t.Cluster.GetAliveNodeNames()
	if len(aliveNodes) <= 1 {
		return
	}
	myName := t.Cluster.GetMyName()
	timeout := t.remoteCallTimeout()
	for _, nodeName := range aliveNodes {
		if nodeName == myName {
			continue
		}
		go func(target string, leader string, nodes []string) {
			if t.closed.Load() {
				return
			}
			conn, err := t.Cluster.GetGRPCClient(target)
			if err != nil {
				logger.Trace("[broadcastAliveNodes] get gRPC client for %s failed: %v", target, err)
				return
			}
			callCtx, cancel := context.WithTimeout(ctx, timeout)
			defer cancel()
			client := proto.NewTaskXServiceClient(conn)
			if _, err := client.SyncAliveNodes(callCtx, &proto.SyncAliveNodesRequest{
				AliveNodes: nodes,
				LeaderName: leader,
			}); err != nil {
				logger.Trace("[broadcastAliveNodes] sync alive nodes to %s failed: %v", target, err)
			}
		}(nodeName, myName, aliveNodes)
	}
}

// OnStartedLeading starts local task dispatching when becoming leader.
func (t *taskDispatcher) OnStartedLeading() {
	t.getRouter().ClearAuthoritativeAliveNodes()
	t.lastRunningScanTime.Store(time.Time{})
	t.startDispatchLoop()
}

func (t *taskDispatcher) OnStoppedLeading() {
	logger.Info("[taskDispatcher] node %s stopped leading", t.Cluster.GetMyName())
	t.lastRunningScanTime.Store(time.Time{})
	if t.isSharded() {
		t.evictNonOwnedTaskCache()
		return
	}
	t.stopDispatchLoop(true)
}

// OnStartedFollowing starts local shard dispatching in sharded mode.
func (t *taskDispatcher) OnStartedFollowing(_ string) {
	if t.isSharded() {
		t.lastRunningScanTime.Store(time.Time{})
		t.startDispatchLoop()
	}
}

func (t *taskDispatcher) OnStoppedFollowing() {
	t.getRouter().ClearAuthoritativeAliveNodes()
	t.lastRunningScanTime.Store(time.Time{})
	if t.isSharded() {
		t.evictNonOwnedTaskCache()
	}
}

func SubmitTask(ctx context.Context, task *Task) error {
	return SingletonTaskDispatcher.SubmitTask(ctx, task)
}

func (t *taskDispatcher) SubmitTask(ctx context.Context, task *Task) error {
	taskBean, subtaskBeans, edgeBeans := task.convert2Bean()
	taskBean.ShardID = t.getRouter().ShardIDForTask(taskBean.ID)

	if types.TaskAffinityType(taskBean.AffinityType) != types.AffinityRandom && taskBean.PrimaryWorker == "" {
		nodeName := t.selectNodeByAffinity(types.AffinityRandom, "", "")
		if nodeName == "" {
			return errors.New("task node name failed")
		}
		taskBean.PrimaryWorker = nodeName
	}

	// If no rollback executor, set rollback to NoneRollback
	for i, subtask := range subtaskBeans {
		if getRollbackProvider(taskBean.TaskName, subtask.TaskName) == nil {
			subtaskBeans[i].Rollback = string(types.NoneRollback)
		}
	}

	err := t.TaskDao.GetStore().RunInTx(ctx, func(ctx context.Context) error {
		if _, err := t.TaskDao.Insert(ctx, taskBean); err != nil {
			return err
		}
		if _, err := t.SubtaskDao.BatchInsert(ctx, subtaskBeans); err != nil {
			return err
		}
		if len(edgeBeans) > 0 {
			if _, err := t.TaskEdgeDao.BatchInsert(ctx, edgeBeans); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return err
	}

	if task.task.Urgent {
		taskID := taskBean.ID
		logger.Debug("[SubmitTask] urgent task %s (shard=%d), notifying owner (myName=%s)", taskID, taskBean.ShardID, t.Cluster.GetMyName())
		t.notifyOwnerHandleTaskImmediately(ctx, taskID)
	}

	return nil
}

func SubmitTaskWithTx(task *Task, tx *bun.Tx) error {
	return SingletonTaskDispatcher.SubmitTaskWithTx(golocalv1.GetContext(), task, tx)
}

// SubmitTaskWithTx submits a task within a caller-managed SQL transaction.
// In StorageBackend="both" mode, Redis is not updated until the caller commits tx;
// callers should invoke SyncTaskToCache(ctx, taskID) after tx.Commit() (or prefer SubmitTask).
func (t *taskDispatcher) SubmitTaskWithTx(ctx context.Context, task *Task, tx *bun.Tx) error {
	taskBean, subtaskBeans, edgeBeans := task.convert2Bean()
	taskBean.ShardID = t.getRouter().ShardIDForTask(taskBean.ID)

	// If no rollback executor, set rollback to NoneRollback (consistent with SubmitTask)
	for i, subtask := range subtaskBeans {
		if getRollbackProvider(taskBean.TaskName, subtask.TaskName) == nil {
			subtaskBeans[i].Rollback = string(types.NoneRollback)
		}
	}

	// Redis backend: ignore external tx, use Store.RunInTx for atomicity
	if t.cfg.StorageBackend == "redis" {
		return t.TaskDao.GetStore().RunInTx(ctx, func(ctx context.Context) error {
			if _, err := t.TaskDao.Insert(ctx, taskBean); err != nil {
				return err
			}
			if _, err := t.SubtaskDao.BatchInsert(ctx, subtaskBeans); err != nil {
				return err
			}
			if len(edgeBeans) > 0 {
				if _, err := t.TaskEdgeDao.BatchInsert(ctx, edgeBeans); err != nil {
					return err
				}
			}
			return nil
		})
	}

	// SQL backend: use context-based tx propagation
	txCtx := dao.WithTxContext(ctx, tx)

	_, err := t.TaskDao.Insert(txCtx, taskBean)
	if err != nil {
		return err
	}
	_, err = t.SubtaskDao.BatchInsert(txCtx, subtaskBeans)
	if err != nil {
		return err
	}

	if len(edgeBeans) > 0 {
		_, err = t.TaskEdgeDao.BatchInsert(txCtx, edgeBeans)
		if err != nil {
			return err
		}
	}
	return err
}

func (t *taskDispatcher) GetTaskOutput(ctx context.Context, taskID string) (outputs map[string]Output, err error) {
	outputs = make(map[string]Output)

	var (
		taskBak     *model.TaskBak
		subtaskBaks []model.SubtaskBak
		task        *model.Task
		subtasks    []model.Subtask
	)

	taskBak, err = t.TaskBakDao.GetByID(ctx, taskID)
	if err != nil {
		return
	}

	if taskBak != nil {
		output := Output{}
		_ = tools.Unmarshal([]byte(taskBak.Output), &output)
		outputs[taskBak.TaskName] = output
	} else {
		task, err = t.TaskDao.GetByID(ctx, taskID)
		if err != nil {
			return
		}
		output := Output{}
		_ = tools.Unmarshal([]byte(task.Output), &output)
		outputs[task.TaskName] = output
	}

	subtaskBaks, err = t.SubtaskBakDao.GetByTaskID(ctx, taskID)
	if err != nil {
		return
	}

	if len(subtaskBaks) > 0 {
		for _, subtask := range subtaskBaks {
			output := Output{}
			_ = tools.Unmarshal([]byte(subtask.Output), &output)
			outputs[subtask.TaskName] = output
		}
	} else {
		subtasks, err = t.SubtaskDao.GetByTaskID(ctx, taskID)
		if err != nil {
			return
		}
		for _, subtask := range subtasks {
			output := Output{}
			_ = tools.Unmarshal([]byte(subtask.Output), &output)
			outputs[subtask.TaskName] = output
		}
	}

	return
}

func (t *taskDispatcher) shouldIncludeRunningScan(now time.Time, topologyEpoch uint64) bool {
	if topologyEpoch > 0 && topologyEpoch != t.lastRunningScanEpoch.Load() {
		return true
	}
	last := t.lastRunningScanTime.Load()
	return last == nil || last.(time.Time).IsZero() || now.Sub(last.(time.Time)) >= t.runningScanInterval()
}

func (t *taskDispatcher) markRunningScanDone(now time.Time, topologyEpoch uint64) {
	t.lastRunningScanTime.Store(now)
	if topologyEpoch > 0 {
		t.lastRunningScanEpoch.Store(topologyEpoch)
	}
}

func (t *taskDispatcher) handleTask(ctx context.Context) {
	// Query tasks that need to be executed within the next 2 minutes
	now := time.Now()
	endTime := basic.NewFromTime(now.Add(2 * time.Minute))

	var (
		tasks          []model.Task
		err            error
		includeRunning bool
		topoEpoch      uint64
	)
	router := t.getRouter()
	if router.IsSharded() {
		localShards, changed := router.LocalShards()
		if changed {
			t.evictNonOwnedTaskCache()
		}
		if len(localShards) == 0 {
			return
		}
		topoEpoch = router.TopologyEpoch()
		states := []string{string(types.TaskPending)}
		if t.shouldIncludeRunningScan(now, topoEpoch) {
			includeRunning = true
			states = append(states, string(types.TaskRunning))
		}
		rotated := rotateShards(localShards, t.shardScanOffset.Add(1)-1)
		tasks, err = t.TaskDao.GetTodoTaskByShards(ctx, rotated, states, endTime, t.scanBatchLimit())
	} else {
		states := []string{string(types.TaskPending)}
		if t.shouldIncludeRunningScan(now, 0) {
			includeRunning = true
			states = append(states, string(types.TaskRunning))
		}
		tasks, err = t.TaskDao.GetTodoTask(ctx, states, endTime)
	}
	if err != nil {
		logger.Error("[handleTask] get tasks failed. err: %v", err)
		return
	}
	if includeRunning {
		t.markRunningScanDone(now, topoEpoch)
	}
	logger.Info("[handleTask] found %d todo tasks", len(tasks))
	if len(tasks) == 0 {
		return
	}

	// Add task IDs to delay queue in batches
	var immediateTasks []string
	var scheduledTasks []struct {
		taskID      string
		executeTime time.Time
	}

	for _, task := range tasks {
		if !task.ExecuteTime.IsZero() && task.ExecuteTime.Time().After(now) {
			// Future scheduled task uses retryScheduled dedup so immediate notifications are never suppressed.
			scheduledTasks = append(scheduledTasks, struct {
				taskID      string
				executeTime time.Time
			}{task.ID, task.ExecuteTime.Time()})
			continue
		}
		if _, loaded := t.inQueueTasks.LoadOrStore(task.ID, true); loaded {
			continue
		}
		immediateTasks = append(immediateTasks, task.ID)
	}

	// Add immediate tasks as batch
	if len(immediateTasks) > 0 {
		logger.Trace("[handleTask] add immediate tasks %v to delayQueue, executeTime = %s", immediateTasks, now.Format("2006-01-02 15:04:05.000"))
		t.delayQueue.Add(immediateTasks, now)
	}

	// Add scheduled tasks
	for _, task := range scheduledTasks {
		logger.Trace("[handleTask] add scheduled task %v, executeTime = %s", task.taskID, task.executeTime.Format("2006-01-02 15:04:05.000"))
		t.scheduleTaskAt(task.taskID, task.executeTime)
	}
}

func updateEarliestTime(current *time.Time, candidate time.Time) {
	if candidate.IsZero() {
		return
	}
	if current.IsZero() || candidate.Before(*current) {
		*current = candidate
	}
}

func (t *taskDispatcher) analysisTask(ctx context.Context, task *Task, subtaskMap map[string]*Subtask) (finished bool, runningSubtasks []*model.Subtask, rollbackSubtasks []*model.Subtask, nextRetryAt time.Time) {
	hasFailed := false
	for _, subtask := range subtaskMap {
		if subtask.GetState() == string(types.TaskFailed) {
			hasFailed = true
			break
		}
	}

	// sync task status to db
	if task.IsFinished() {
		logger.Trace("[analysisTask] task=%s all subtasks in terminal state, dbState=%s", task.GetID(), task.getState())

		// Check if rollback is triggered even though all subtasks are in terminal state.
		// A failed subtask with a rollback executor that hasn't completed rollback yet
		// means we must proceed to the rollback section instead of finishing.
		rollbackNeeded := false
		if hasFailed {
			for _, id := range task.GetRollbackableSubtasks() {
				if st := subtaskMap[id]; st != nil && st.hasRollbackExecutor() && !st.isRollbackFinished() {
					rollbackNeeded = true
					break
				}
			}
		}

		if !rollbackNeeded {
			// No pending rollbacks, sync DB state and finish
			finished = true
			if hasFailed {
				_, _ = t.TaskDao.SetState(ctx, task.GetID(), string(types.TaskFailed))
				task.task.State = string(types.TaskFailed)
			} else {
				_, _ = t.TaskDao.SetState(ctx, task.GetID(), string(types.TaskSucceeded))
				task.task.State = string(types.TaskSucceeded)
			}
			logger.Trace("[analysisTask] task=%s synced DB state to %s", task.GetID(), task.getState())
			// Task finished (rollback finished), remove from cache to prevent memory leaks
			t.deleteTaskCache(task.GetID())
			return
		}
		// Rollback is still pending, fall through to rollback section
		logger.Trace("[analysisTask] task=%s has pending rollbacks, proceeding to rollback section", task.GetID())
	}

	// Handle branch selection: check completed nodes for branches, execute conditions, and skip unselected branch targets
	// Legacy path: only for tasks without dedicated branch subtask rows
	if task.hasLegacyBranches() {
		t.processBranches(ctx, task)
	}

	// New path: process completed branch subtask results
	for _, subtask := range subtaskMap {
		if subtask.GetState() == string(types.TaskSucceeded) && subtask.subtask.Settings != "" {
			var settings SubtaskSettings
			if err := tools.Unmarshal([]byte(subtask.subtask.Settings), &settings); err == nil && settings.BranchConfig != nil {
				t.handleBranchResult(ctx, task, subtask)
			}
		}
	}

	// Only subtasks with state=failed indicate retries are exhausted and rollback is needed.
	if hasFailed {
		// Leaf-first rollback: Task computes leaves internally, dispatcher filters by canExecuteSubtask
		leafRollbacks := task.LeafRollbackSubtasks()
		for _, s := range leafRollbacks {
			subtaskFromDB := subtaskMap[s.ID]
			if subtaskFromDB != nil {
				canExec, retryAt := t.canExecuteSubtask(subtaskFromDB, true)
				if canExec {
					rollbackSubtasks = append(rollbackSubtasks, s)
				} else {
					updateEarliestTime(&nextRetryAt, retryAt)
				}
			}
		}

		if len(rollbackSubtasks) > 0 || !nextRetryAt.IsZero() {
			logger.Trace("[analysisTask] task=%s dispatching %d leaf rollback subtasks (nextRetryAt=%v)", task.GetID(), len(rollbackSubtasks), nextRetryAt)
			return
		}

		logger.Info("[analysisTask] task=%s all rollbacks done or no leaves, checking allDone", task.GetID())
		_, _ = t.TaskDao.SetState(ctx, task.GetID(), string(types.TaskFailed))
		task.task.State = string(types.TaskFailed)
		// Task completed (rollback finished), remove from cache to prevent memory leaks
		t.deleteTaskCache(task.GetID())
		return
	}

	// Re-dispatch running subtasks that still have retries (e.g. SetRetry failed
	// in the receiver due to a transient DB outage). These subtasks are stuck in
	// "running" state because the receiver couldn't persist the retry decrement.
	for _, subtask := range subtaskMap {
		if subtask.GetState() == string(types.TaskRunning) && subtask.subtask.Retry > 0 {
			canExec, retryAt := t.canExecuteSubtask(subtask, false)
			if canExec {
				logger.Info("[analysisTask] task=%s subtask=%s re-dispatching running subtask (retry=%d)",
					task.GetID(), subtask.GetID(), subtask.subtask.Retry)
				runningSubtasks = append(runningSubtasks, subtask.getModel())
			} else {
				updateEarliestTime(&nextRetryAt, retryAt)
			}
		}
	}

	// Get the next executable subtasks
	nextPendingSubTasks := task.NextSubTasks()
	logger.Trace("[analysisTask] task=%s nextPendingSubTasks=%d", task.GetID(), len(nextPendingSubTasks))
	if len(nextPendingSubTasks) > 0 {
		for _, subtask := range nextPendingSubTasks {
			subtaskFromDB := subtaskMap[subtask.GetID()]
			canExec, retryAt := t.canExecuteSubtask(subtaskFromDB, false)
			logger.Trace("[analysisTask] task=%s subtask=%s canExec=%v state=%s", task.GetID(), subtask.GetID(), canExec, subtaskFromDB.GetState())
			if canExec {
				runningSubtasks = append(runningSubtasks, subtaskFromDB.getModel())
			} else {
				updateEarliestTime(&nextRetryAt, retryAt)
			}
		}

		return
	}

	return
}

// processBranches handles branch selection logic.
// Checks completed nodes for branch definitions, executes condition functions, and automatically skips unselected branch target nodes.
// Supports both ConditionProvider (new, persistable) and Condition closure (legacy).
func (t *taskDispatcher) processBranches(ctx context.Context, task *Task) {
	compiled := task.getCompiled()
	if compiled == nil {
		return
	}

	for nodeKey, branches := range compiled.GetBranchesMap() {
		// Check if the branch source node has completed
		node := task.dag.nodes[nodeKey]
		if node == nil || node.state != NodeSucceeded {
			continue
		}

		for _, branch := range branches {
			if branch.ConditionProvider == nil {
				continue
			}

			// Get the branch source node's output as condition input
			ch := compiled.GetChannel(nodeKey)
			var input any
			if ch != nil {
				data, _, _ := ch.get()
				input = data
			}

			// Execute the condition via ConditionProvider
			taskData := &executor.TaskData{
				RequestId: task.task.RequestID,
				TaskId:    task.task.ID,
				SubTaskId: nodeKey,
			}
			if input != nil {
				if s, ok := input.(string); ok {
					taskData.Input = s
				}
			}
			result, execErr := branch.ConditionProvider.Execute(ctx, taskData)
			var selectedKey string
			var condErr error
			if execErr != nil {
				condErr = execErr
			} else {
				selectedKey = resultToString(result)
				if selectedKey == "" {
					condErr = fmt.Errorf("branch ConditionProvider returned non-string result: %v", result)
				}
			}

			if condErr != nil {
				logger.Error("[processBranches] branch condition for node %s failed: %v", nodeKey, condErr)
				continue
			}

			// Skip unselected branch target nodes
			for endKey := range branch.EndNodes {
				if endKey == selectedKey {
					continue
				}
				// Check if the target node is still in Pending state
				endNode := task.dag.nodes[endKey]
				if endNode != nil && endNode.state == NodePending {
					_ = task.SkipSubtask(endKey)
					// Sync the subtask state in DB to Skipped
					skipErr := t.SubtaskDao.SetOutputAndState(ctx, endKey, "", string(types.TaskSkipped))
					if skipErr != nil {
						logger.Error("[processBranches] failed to update DB state for skipped subtask %s: %v", endKey, skipErr)
					}
					logger.Debug("[processBranches] skipped unselected branch target %s (selected: %s)", endKey, selectedKey)
				}
			}
		}
	}
}

// handleBranchResult processes the result of a completed branch subtask.
// It reads the selected key from the branch output and skips unselected end nodes.
func (t *taskDispatcher) handleBranchResult(ctx context.Context, task *Task, branchSubtask *Subtask) {
	var settings SubtaskSettings
	if err := tools.Unmarshal([]byte(branchSubtask.subtask.Settings), &settings); err != nil {
		logger.Error("[handleBranchResult] failed to parse branch settings: %v", err)
		return
	}
	if settings.BranchConfig == nil {
		return
	}

	// Parse the branch output to get the selected key
	var output Output
	if err := tools.Unmarshal([]byte(branchSubtask.subtask.Output), &output); err != nil {
		logger.Error("[handleBranchResult] failed to parse branch output: %v", err)
		return
	}

	selectedKey := output.Output // The selected end node ID

	// Skip unselected end nodes
	for _, endNodeName := range settings.BranchConfig.EndNodes {
		endNodeID := task.resolveSubtaskKey(endNodeName)
		if endNodeID == selectedKey || endNodeName == selectedKey {
			continue
		}
		if s := task.subtaskMap[endNodeID]; s != nil && s.subtask.State == string(types.TaskPending) {
			_ = task.SkipSubtask(s.GetID())
			if err := t.SubtaskDao.SetOutputAndState(ctx, s.GetID(), "", string(types.TaskSkipped)); err != nil {
				logger.Error("[handleBranchResult] failed to skip subtask %s: %v", s.GetID(), err)
			}
			logger.Debug("[handleBranchResult] skipped unselected branch target %s (selected: %s)", s.GetID(), selectedKey)
		}
	}
}

func (t *taskDispatcher) canExecuteSubtask(subtask *Subtask, isRollback bool) (bool, time.Time) {
	if isRollback {
		if subtask.isRollbackFinished() {
			return false, time.Time{}
		}
	} else if subtask.IsFinished() {
		return false, time.Time{}
	}

	now := time.Now()
	retryTime := subtask.getLastRunTime().Time().Add(time.Duration(subtask.getRetryInterval()) * time.Second)
	if now.Before(retryTime) {
		return false, retryTime
	}

	return true, time.Time{}
}

func (t *taskDispatcher) allocateWorker(ctx context.Context, _runningTasks []*model.Task, _runningSubtasks, _runningSubtaskRollbacks []*model.Subtask, taskAffinityMap map[string]affinity, pendingInputs map[string]string, taskByID map[string]*model.Task) {
	if len(_runningTasks) == 0 && len(_runningSubtasks) == 0 && len(_runningSubtaskRollbacks) == 0 {
		return
	}

	if !t.Cluster.IsReady() {
		logger.Warn("[allocateWorker] cluster not ready, skip delivering tasks")
		return
	}

	runningTasks := t.filterInflightTasks(_runningTasks)
	runningSubtasks := t.filterInflightSubtasks(_runningSubtasks)
	runningSubtaskRollbacks := t.filterInflightSubtasks(_runningSubtaskRollbacks)

	logger.Trace("[allocateWorker] after inflight filter: tasks=%d subtasks=%d rollbacks=%d", len(runningTasks), len(runningSubtasks), len(runningSubtaskRollbacks))

	if len(runningTasks) == 0 && len(runningSubtasks) == 0 && len(runningSubtaskRollbacks) == 0 {
		return
	}

	defer func() {
		// Clear in-flight allocation flags
		t.deleteInflightSubtasks(runningSubtasks)
		t.deleteInflightSubtasks(runningSubtaskRollbacks)
		t.deleteInflightTasks(runningTasks)
	}()

	// NOTE: inflight cleanup is not done in allocateWorker, but in handleTaskImmediately
	// based on DB state, to avoid premature cleanup during dispatch causing duplicate allocation

	taskWorkerMap := make(map[string][]string)
	subtaskBagsByNode := make(map[string][]*SubtaskBag)
	rollbackBagsByNode := make(map[string][]*SubtaskBag)

	getAffinity := func(taskID string) affinity {
		affinityConf, exists := taskAffinityMap[taskID]
		if !exists {
			affinityConf = affinity{
				Type:   types.AffinityRandom,
				Worker: "",
			}
		}
		return affinityConf
	}

	// Allocate task execution nodes first (subtasks may need to reference the task's worker for affinity)
	t.allocateItems(ctx, len(runningTasks), func(i int) (taskID, itemID, currentWorker, affinityNode string) {
		return runningTasks[i].ID, runningTasks[i].ID, runningTasks[i].Worker, runningTasks[i].Worker
	}, func(ctx context.Context, i int, nodeName string) (int64, error) {
		return t.TaskDao.CASWorkerAndState(ctx, runningTasks[i].ID, nodeName, string(types.TaskRunning), runningTasks[i].Worker)
	}, nil, func(i int, nodeName string) {
		taskWorkerMap[nodeName] = append(taskWorkerMap[nodeName], runningTasks[i].ID)
	}, getAffinity)

	// Build taskWorker lookup table (after task is allocated a worker, subtasks can reference it)
	taskAllocatedWorker := make(map[string]string) // taskID -> allocated worker
	for nodeName, taskIDs := range taskWorkerMap {
		for _, tid := range taskIDs {
			taskAllocatedWorker[tid] = nodeName
		}
	}
	// Also get tasks that already have a worker in DB
	for i := range runningTasks {
		if runningTasks[i].Worker != "" {
			taskAllocatedWorker[runningTasks[i].ID] = runningTasks[i].Worker
		}
	}

	// Allocate subtask execution nodes
	// NOTE: currentWorker is the actual worker in DB (for CAS conditions), affinityNode is the affinity hint (for node selection)
	t.allocateItems(ctx, len(runningSubtasks), func(i int) (taskID, itemID, currentWorker, affinityNode string) {
		// affinityNode: if the subtask has no worker, use the task's worker as affinity hint
		affNode := runningSubtasks[i].Worker
		if affNode == "" {
			if tw, ok := taskAllocatedWorker[runningSubtasks[i].TaskID]; ok {
				affNode = tw
			}
		}
		return runningSubtasks[i].TaskID, runningSubtasks[i].ID, runningSubtasks[i].Worker, affNode
	}, func(ctx context.Context, i int, nodeName string) (int64, error) {
		st := &runningSubtasks[i]
		if input, hasPendingInput := pendingInputs[st.ID]; hasPendingInput {
			return t.SubtaskDao.CASWorkerStateAndInput(ctx, st.ID, nodeName, string(types.TaskRunning), input, st.Worker)
		}
		return t.SubtaskDao.CASWorkerAndState(ctx, st.ID, nodeName, string(types.TaskRunning), st.Worker)
	}, func(ctx context.Context, i int) error {
		st := &runningSubtasks[i]
		if input, hasPendingInput := pendingInputs[st.ID]; hasPendingInput {
			if err := t.SubtaskDao.SetInput(ctx, st.ID, input); err != nil {
				logger.Error("[allocateItems] failed to set input for subtask %s: %v", st.ID, err)
				return err
			}
		}
		return nil
	}, func(i int, nodeName string) {
		st := runningSubtasks[i]
		st.Worker = nodeName
		st.State = string(types.TaskRunning)
		if input, hasPendingInput := pendingInputs[st.ID]; hasPendingInput {
			st.Input = input
			if cachedTask, ok := t.taskCache.Get(st.TaskID); ok {
				if cachedSub, ok := cachedTask.(*Task).subtaskMap[st.ID]; ok {
					cachedSub.subtask.Input = input
				}
			}
		}
		if parent := taskByID[st.TaskID]; parent != nil {
			taskCopy := *parent
			subtaskBagsByNode[nodeName] = append(subtaskBagsByNode[nodeName], &SubtaskBag{subtask: &st, task: &taskCopy})
		}
	}, getAffinity)

	// Allocate rollback task execution nodes
	t.allocateItems(ctx, len(runningSubtaskRollbacks), func(i int) (taskID, itemID, currentWorker, affinityNode string) {
		return runningSubtaskRollbacks[i].TaskID, runningSubtaskRollbacks[i].ID, runningSubtaskRollbacks[i].Worker, runningSubtaskRollbacks[i].Worker
	}, func(ctx context.Context, i int, nodeName string) (int64, error) {
		return t.SubtaskDao.CASWorkerAndRollback(ctx, runningSubtaskRollbacks[i].ID, nodeName, string(types.RollingBack), runningSubtaskRollbacks[i].Worker)
	}, nil, func(i int, nodeName string) {
		st := runningSubtaskRollbacks[i]
		st.Worker = nodeName
		st.Rollback = string(types.RollingBack)
		if parent := taskByID[st.TaskID]; parent != nil {
			taskCopy := *parent
			rollbackBagsByNode[nodeName] = append(rollbackBagsByNode[nodeName], &SubtaskBag{subtask: &st, task: &taskCopy})
		}
	}, getAffinity)

	t.deliverSubtasksToCluster(ctx, subtaskBagsByNode, deliverSubtask)
	t.deliverSubtasksToCluster(ctx, rollbackBagsByNode, deliverSubtaskRollback)
}

// allocateItemInfo returns allocation item information.
// Returns: taskID, itemID, currentWorker (actual worker in DB, for CAS conditions), affinityNode (affinity hint node, for node selection)
type allocateItemInfo func(i int) (taskID, itemID, currentWorker, affinityNode string)

// allocateItemCAS attempts a CAS update on the worker, returning (affectedRows, error)
type allocateItemCAS func(ctx context.Context, i int, nodeName string) (int64, error)

// allocateItems is the generic node allocation logic, eliminating duplicated code across subtask/task/rollback
func (t *taskDispatcher) allocateItems(ctx context.Context, count int, getInfo allocateItemInfo, casUpdate allocateItemCAS, onSameNode func(ctx context.Context, i int) error, onAllocated func(i int, nodeName string), getAffinity func(string) affinity) {
	for i := 0; i < count; i++ {
		taskID, itemID, currentWorker, affinityNode := getInfo(i)
		affinityConf := getAffinity(taskID)

		nodeName := t.selectNodeByAffinity(affinityConf.Type, affinityConf.Worker, affinityNode)
		if nodeName == "" {
			logger.Warn("[allocateItems] no available node for item %s", itemID)
			continue
		}
		if nodeName != currentWorker {
			cnt, err := casUpdate(ctx, i, nodeName)
			if err != nil {
				logger.Error("[allocateItems] set worker for item %s failed. err: %v", itemID, err)
				continue
			}
			if cnt == 0 {
				logger.Warn("[allocateItems] item %s CAS failed (worker changed), currentWorker=%s newNode=%s", itemID, currentWorker, nodeName)
				continue
			}
			logger.Trace("[allocateItems] item %s allocated to %s (was %s)", itemID, nodeName, currentWorker)
		} else {
			if onSameNode != nil {
				if err := onSameNode(ctx, i); err != nil {
					continue
				}
			}
			logger.Trace("[allocateItems] item %s already on %s", itemID, nodeName)
		}
		if onAllocated != nil {
			onAllocated(i, nodeName)
		}
	}
}

func (t *taskDispatcher) filterInflightTasks(tasks []*model.Task) []model.Task {
	filtered := make([]model.Task, 0, len(tasks))
	for _, task := range tasks {
		if t.allocateWorkerInflight.InsertString(task.ID) {
			filtered = append(filtered, *task)
		}
	}
	return filtered
}

func (t *taskDispatcher) filterInflightSubtasks(subtasks []*model.Subtask) []model.Subtask {
	filtered := make([]model.Subtask, 0, len(subtasks))
	for _, subtask := range subtasks {
		if t.allocateWorkerInflight.InsertString(subtask.ID) {
			filtered = append(filtered, *subtask)
		}
	}
	return filtered
}

func (t *taskDispatcher) deleteInflightTasks(tasks []model.Task) {
	for _, task := range tasks {
		t.allocateWorkerInflight.DeleteString(task.ID)
	}
}

func (t *taskDispatcher) deleteInflightSubtasks(subtasks []model.Subtask) {
	for _, task := range subtasks {
		t.allocateWorkerInflight.DeleteString(task.ID)
	}
}

// randIntn is a concurrency-safe wrapper around randSource.Intn.
func (t *taskDispatcher) randIntn(n int) int {
	t.randMu.Lock()
	v := t.randSource.Intn(n)
	t.randMu.Unlock()
	return v
}

func (t *taskDispatcher) selectNodeByAffinity(taskAffinityType types.TaskAffinityType, primaryWorker string, currentNode string) string {
	aliveNodes := t.getRouter().effectiveAliveNodes()

	if len(aliveNodes) == 0 {
		logger.Warn("[selectNode] no alive nodes available")
		return ""
	}

	isAlive := func(node string) bool {
		return node != "" && tools.StringSliceContains(aliveNodes, node)
	}

	if taskAffinityType == types.AffinityForceSameNode || taskAffinityType == types.AffinityPreferSameNode {
		if isAlive(primaryWorker) {
			return primaryWorker
		}
	}
	if isAlive(currentNode) {
		return currentNode
	}
	return aliveNodes[t.randIntn(len(aliveNodes))]
}

func (t *taskDispatcher) deliverSubtasksToCluster(ctx context.Context, bagsByNode map[string][]*SubtaskBag, method string) {
	if len(bagsByNode) == 0 {
		return
	}

	var wg sync.WaitGroup
	for nodeName, bags := range bagsByNode {
		if len(bags) == 0 {
			continue
		}
		if nodeName == t.Cluster.GetMyName() {
			t.deliverLocal(method, bags)
			continue
		}

		wg.Add(1)
		go func(nodeName string, bags []*SubtaskBag) {
			defer wg.Done()

			conn, err := t.Cluster.GetGRPCClient(nodeName)
			if err != nil {
				logger.Error("[deliverToCluster] get gRPC client for node '%s' failed. err: %v", nodeName, err)
				return
			}

			client := proto.NewTaskXServiceClient(conn)
			callCtx, cancel := context.WithTimeout(ctx, t.remoteCallTimeout())
			traceID := golocalv1.GetTraceID()

			items := make([]*proto.SubtaskPayload, 0, len(bags))
			for _, bag := range bags {
				items = append(items, subtaskBagToProto(bag))
			}
			req := &proto.DeliverRequest{TraceId: traceID, Items: items}

			switch method {
			case deliverSubtask:
				_, err = client.DeliverSubtask(callCtx, req)
			case deliverSubtaskRollback:
				_, err = client.DeliverSubtaskRollback(callCtx, req)
			default:
				logger.Error("[deliverToCluster] unknown deliver method: %s", method)
			}
			cancel()

			if err != nil {
				logger.Error("[deliverToCluster] deliver %s to node '%s' failed. err: %v", method, nodeName, err)
			}
		}(nodeName, bags)
	}
	wg.Wait()
}

func (t *taskDispatcher) deliverLocal(method string, bags []*SubtaskBag) {
	receiver := t.TaskReceiver
	if receiver == nil {
		logger.Error("[deliverLocal] TaskReceiver is nil")
		return
	}

	var err error
	switch method {
	case deliverSubtask:
		err = receiver.deliverSubtaskBags(bags, false)
	case deliverSubtaskRollback:
		err = receiver.deliverSubtaskBags(bags, true)
	default:
		logger.Error("[deliverLocal] unknown deliver method: %s", method)
	}

	if err != nil {
		logger.Error("[deliverLocal] deliver %s failed. err: %v", method, err)
	}
}

func (t *taskDispatcher) notifyOwnerHandleTaskImmediately(ctx context.Context, taskID string) {
	t.notifyOwnerByShard(ctx, taskID, t.getRouter().ShardIDForTask(taskID))
}

func (t *taskDispatcher) notifyOwnerByShard(_ context.Context, taskID string, shardID int32) {
	if t.closed.Load() || t.Cluster == nil {
		return
	}
	router := t.getRouter()
	myName := t.Cluster.GetMyName()

	targetNode := router.Owner(shardID)
	logger.Trace("[notifyOwnerByShard] taskID=%s shard=%d owner=%s myName=%s mode=%s", taskID, shardID, targetNode, myName, router.Mode())
	if targetNode == myName {
		t.enqueueTaskIDs([]string{taskID})
		return
	}
	if targetNode == "" {
		logger.Trace("[notifyOwnerByShard] taskID=%s has no owner yet, will recover on scan", taskID)
		return
	}
	if n := t.ensureOwnerNotifier(); n != nil {
		n.Notify(targetNode, taskID)
	}
}

// enqueueTaskIDs pushes task IDs into the delay queue with immediate priority and deduplication.
// Returns immediately without blocking; the bucketed dispatch worker pool processes them asynchronously.
func (t *taskDispatcher) enqueueTaskIDs(taskIDs []string) {
	if t.delayQueue == nil || len(taskIDs) == 0 {
		return
	}
	var fresh []string
	for _, id := range taskIDs {
		if _, loaded := t.inQueueTasks.LoadOrStore(id, true); loaded {
			continue // already queued for immediate dispatch, deduplicate
		}
		t.retryScheduled.Delete(id)
		fresh = append(fresh, id)
	}
	if len(fresh) > 0 {
		t.delayQueue.Add(fresh, time.Now())
	}
}

// scheduleTaskAt schedules a task ID in the local delay queue at runAt without blocking immediate wakeups.
func (t *taskDispatcher) scheduleTaskAt(taskID string, runAt time.Time) {
	if t.delayQueue == nil || taskID == "" || runAt.IsZero() {
		return
	}
	target := runAt.Add(time.Millisecond)
	if existing, ok := t.retryScheduled.Load(taskID); ok {
		if prev, ok := existing.(time.Time); ok && !target.Before(prev) {
			return
		}
	}
	t.retryScheduled.Store(taskID, target)
	t.delayQueue.Add([]string{taskID}, target)
}

func (t *taskDispatcher) handleTaskImmediately(ctx context.Context, taskIDs []string) {
	logger.Trace("[handleTaskImmediately] tasks %v, isReady=%v, isLeader=%v", taskIDs, t.Cluster.IsReady(), t.Cluster.IsLeader())

	router := t.getRouter()
	if !t.Cluster.IsReady() {
		logger.Warn("[handleTaskImmediately] cluster not ready, skip")
		return
	}
	if !router.IsSharded() && !t.Cluster.IsLeader() {
		logger.Warn("[handleTaskImmediately] not leader, skip")
		return
	}

	// Get all tasks
	tasks, err := t.TaskDao.GetByIDs(ctx, taskIDs)
	if err != nil {
		logger.Error("[handleTaskImmediately] get tasks by IDs failed. err: %v", err)
		return
	}
	logger.Trace("[handleTaskImmediately] got %d tasks from DB", len(tasks))

	activeTasks := make([]*model.Task, 0, len(tasks))
	activeTaskIDs := make([]string, 0, len(tasks))
	edgeMissTaskIDs := make([]string, 0)
	for i := range tasks {
		dbTask := &tasks[i]

		if router.IsSharded() && !router.IsOwner(dbTask.ShardID) {
			logger.Trace("[handleTaskImmediately] task=%s shard=%d not owned by %s, skip", dbTask.ID, dbTask.ShardID, t.Cluster.GetMyName())
			t.deleteTaskCache(dbTask.ID)
			// Legacy tasks (shard_id=0) may be routed here via hash(taskID); single-hop forward to actual shard owner.
			if dbTask.ShardID != router.ShardIDForTask(dbTask.ID) && router.IsOwner(router.ShardIDForTask(dbTask.ID)) {
				go t.notifyOwnerByShard(context.Background(), dbTask.ID, dbTask.ShardID)
			}
			continue
		}

		// Skip finished tasks and remove from cache to prevent memory leaks
		if isFinished(dbTask.State) {
			logger.Trace("[handleTaskImmediately] task=%s state=%s is finished, skip", dbTask.ID, dbTask.State)
			t.deleteTaskCache(dbTask.ID)
			continue
		}

		activeTasks = append(activeTasks, dbTask)
		activeTaskIDs = append(activeTaskIDs, dbTask.ID)
		if _, ok := t.taskCache.Get(dbTask.ID); !ok {
			edgeMissTaskIDs = append(edgeMissTaskIDs, dbTask.ID)
		}
	}
	if len(activeTasks) == 0 {
		return
	}

	// Batch load all subtasks for active tasks in one query instead of N+1.
	allSubtasks, err := t.SubtaskDao.GetByTaskIDs(ctx, activeTaskIDs)
	if err != nil {
		logger.Error("[handleTaskImmediately] GetByTaskIDs failed: %v", err)
		return
	}
	subtasksByTask := make(map[string][]model.Subtask, len(activeTasks))
	for _, st := range allSubtasks {
		subtasksByTask[st.TaskID] = append(subtasksByTask[st.TaskID], st)
	}

	// Batch load edges only for cache-miss tasks.
	var edgesByTask map[string][]model.TaskEdge
	if len(edgeMissTaskIDs) > 0 {
		allEdges, edgeErr := t.TaskEdgeDao.GetByTaskIDs(ctx, edgeMissTaskIDs)
		if edgeErr != nil {
			logger.Warn("[handleTaskImmediately] batch load edges failed: %v, fallback to pre_subtask_id inference", edgeErr)
		} else {
			edgesByTask = make(map[string][]model.TaskEdge, len(edgeMissTaskIDs))
			for _, e := range allEdges {
				edgesByTask[e.TaskID] = append(edgesByTask[e.TaskID], e)
			}
		}
	}

	var (
		runningTasks     []*model.Task
		runningSubtasks  []*model.Subtask
		rollbackSubtasks []*model.Subtask
	)

	taskAffinityMap := make(map[string]affinity, len(activeTasks))
	taskByID := make(map[string]*model.Task, len(activeTasks))
	pendingInputs := make(map[string]string)
	for _, dbTask := range activeTasks {
		taskByID[dbTask.ID] = dbTask
		subtasks := subtasksByTask[dbTask.ID]
		logger.Trace("[handleTaskImmediately] task=%s state=%s got %d subtasks from DB", dbTask.ID, dbTask.State, len(subtasks))

		task := t.getOrInitTaskWithEdges(dbTask, subtasks, edgesByTask[dbTask.ID])
		if task == nil {
			continue
		}
		taskAffinityMap[task.GetID()] = affinity{
			Type:   task.getAffinityType(),
			Worker: task.getPrimaryWorker(),
		}

		finished, runnings, rollbacks, nextRetryAt := t.analysisTask(ctx, task, task.subtaskMap)
		logger.Trace("[handleTaskImmediately] task=%s state=%s finished=%v running=%d rollback=%d nextRetryAt=%v", task.GetID(), dbTask.State, finished, len(runnings), len(rollbacks), nextRetryAt)

		if !finished && !nextRetryAt.IsZero() {
			t.scheduleTaskAt(dbTask.ID, nextRetryAt)
		}

		// Task transitions from Pending -> SubtaskRunning, needs worker allocation and delivery
		if dbTask.State == string(types.TaskPending) {
			runningTasks = append(runningTasks, dbTask)
		}

		if len(runnings) > 0 {
			// Pre-compute Input: merge outputs from data predecessors; actual persistence is merged into CASWorkerStateAndInput.
			t.computeInput(task, runnings, pendingInputs)
			runningSubtasks = append(runningSubtasks, runnings...)
		} else if len(rollbacks) > 0 {
			rollbackSubtasks = append(rollbackSubtasks, rollbacks...)
		}
	}

	// Batch allocate workers
	logger.Debug("[handleTaskImmediately] allocateWorker: tasks=%d subtasks=%d rollbacks=%d", len(runningTasks), len(runningSubtasks), len(rollbackSubtasks))
	if len(runningTasks) > 0 || len(runningSubtasks) > 0 || len(rollbackSubtasks) > 0 {
		t.allocateWorker(ctx, runningTasks, runningSubtasks, rollbackSubtasks, taskAffinityMap, pendingInputs, taskByID)
	}
}

func (t *taskDispatcher) computeInput(task *Task, runnings []*model.Subtask, pendingInputs map[string]string) {
	for i := range runnings {
		subTaskBean := runnings[i]

		dataPreds := task.dag.dataPred[subTaskBean.ID]
		if len(dataPreds) > 0 {
			preSubtasks := make(map[string]string)
			for _, predID := range dataPreds {
				s, ok := task.subtaskMap[predID]
				if !ok {
					continue
				}
				// Skipped predecessor Output is always empty, deserialization is pointless, just skip
				if s.IsSkipped() {
					continue
				}
				// s.subtask.Output is a JSON of the Output struct, need to extract the inner Output field
				var output Output
				if err := tools.Unmarshal([]byte(s.subtask.Output), &output); err == nil {
					preSubtasks[s.GetName()] = output.Output
				} else {
					logger.Warn("[computeInput] failed to unmarshal output for %s: %v", predID, err)
				}
			}
			if len(preSubtasks) > 0 {
				var computedInput string
				if len(preSubtasks) == 1 {
					for _, v := range preSubtasks {
						computedInput = v
						break
					}
				} else {
					merged := make(map[string]any, len(preSubtasks))
					for k, v := range preSubtasks {
						var parsed any
						if err := tools.Unmarshal([]byte(v), &parsed); err != nil {
							merged[k] = v
						} else {
							merged[k] = parsed
						}
					}
					if bytes, err := tools.ToByte(merged); err == nil {
						computedInput = string(bytes)
					}
				}
				if computedInput != "" && computedInput != subTaskBean.Input {
					pendingInputs[subTaskBean.ID] = computedInput
				}
			}
		}
	}
}

// getOrInitTaskWithEdges retrieves or initializes a Task (with cache) using preloaded edges.
func (t *taskDispatcher) getOrInitTaskWithEdges(dbTask *model.Task, subtasks []model.Subtask, edges []model.TaskEdge) *Task {
	// Check cache
	if cached, ok := t.taskCache.Get(dbTask.ID); ok {
		ct := cached.(*Task)
		t.refreshSubtaskStates(ct, subtasks)
		return ct
	}

	// Cache miss, rebuild Task
	task := &Task{}
	var err error
	task, err = task.initByBean(dbTask, subtasks, edges)
	if err != nil {
		logger.Error("[getOrInitTask] task %s initByBean failed. err: %v", dbTask.ID, err)
		return nil
	}

	// Write to cache (go-cache auto-expires and cleans up after 30s)
	t.taskCache.SetDefault(dbTask.ID, task)
	t.taskCacheShard.Store(dbTask.ID, dbTask.ShardID)

	return task
}

// refreshSubtaskStates refreshes cached Task subtask states with the latest state from DB.
// Also syncs DAG node states and channel notifications to ensure GetExecutableNodes returns correct results.
func (t *taskDispatcher) refreshSubtaskStates(task *Task, subtasks []model.Subtask) {
	for _, dbSubtask := range subtasks {
		cached, ok := task.subtaskMap[dbSubtask.ID]
		if !ok {
			continue
		}

		oldState := cached.subtask.State
		cached.subtask.Input = dbSubtask.Input
		cached.subtask.State = dbSubtask.State
		cached.subtask.Output = dbSubtask.Output
		cached.subtask.Worker = dbSubtask.Worker
		cached.subtask.Rollback = dbSubtask.Rollback
		cached.subtask.Retry = dbSubtask.Retry
		cached.subtask.LastRunTime = dbSubtask.LastRunTime

		// State unchanged, no need to update DAG
		if oldState == dbSubtask.State {
			continue
		}

		logger.Trace("[refreshSubtaskStates] task=%s subtask=%s oldState=%s newState=%s", task.GetID(), dbSubtask.ID, oldState, dbSubtask.State)

		// Sync DAG node state and channel notifications
		switch dbSubtask.State {
		case string(types.TaskPending):
			// After retry, state goes from running -> pending; DAG node needs to revert to NodePending for re-execution
			_ = task.dag.UpdateNodeState(dbSubtask.ID, NodePending)
		case string(types.TaskSucceeded):
			if err := task.dag.UpdateNodeState(dbSubtask.ID, NodeSucceeded); err != nil {
				logger.Error("[refreshSubtaskStates] UpdateNodeState failed: %v", err)
			} else {
				logger.Trace("[refreshSubtaskStates] updated DAG node %s to Succeeded, node.state=%v", dbSubtask.ID, task.dag.GetNode(dbSubtask.ID).state)
			}
			if ch := task.compiled.GetChannel(dbSubtask.ID); ch != nil {
				ch.reportDependencies(nil)
				ch.reportValues(map[string]any{dbSubtask.ID: dbSubtask.Output})
			}
			for _, succKey := range task.dag.controlAdj[dbSubtask.ID] {
				if ch := task.compiled.GetChannel(succKey); ch != nil {
					ch.reportDependencies([]string{dbSubtask.ID})
				}
			}
			for _, succKey := range task.dag.dataAdj[dbSubtask.ID] {
				if ch := task.compiled.GetChannel(succKey); ch != nil {
					ch.reportValues(map[string]any{dbSubtask.ID: dbSubtask.Output})
				}
			}
		case string(types.TaskFailed):
			if err := task.dag.UpdateNodeState(dbSubtask.ID, NodeFailed); err != nil {
				logger.Error("[refreshSubtaskStates] UpdateNodeState to Failed failed: %v", err)
			} else {
				logger.Trace("[refreshSubtaskStates] updated DAG node %s to Failed", dbSubtask.ID)
			}
		case string(types.TaskSkipped):
			_ = task.dag.UpdateNodeState(dbSubtask.ID, NodeSkipped)
		case string(types.TaskRunning):
			_ = task.dag.UpdateNodeState(dbSubtask.ID, NodeRunning)
		}
	}
}

func (t *taskDispatcher) backupTask() {
	cfg := t.cfg.BackUpConfig
	if cfg.Age <= 0 {
		cfg.Age = 168 * time.Hour
	}
	if len(cfg.FinalStates) == 0 {
		cfg.FinalStates = []string{string(types.TaskFailed), string(types.TaskSucceeded)}
	}
	if cfg.BatchSize <= 0 {
		cfg.BatchSize = 100
	}

	count, err := t.BackupManager.BackupTasks(context.Background(), cfg)
	if err != nil {
		logger.Error("[backupTask] backup failed. err: %v", err)
		return
	}
	if count > 0 {
		logger.Info("[backupTask] backed up %d tasks", count)
	}
}

// RetryTask resets a failed task to allow manual retry.
// Only tasks in failed state and not archived (status > 0) can be retried.
// Returns the number of subtasks reset and any error.
func (t *taskDispatcher) RetryTask(ctx context.Context, taskID string) (int, error) {
	// 1. Validate task exists and is in failed state
	task, err := t.TaskDao.GetByID(ctx, taskID)
	if err != nil {
		logger.Error("[RetryTask] failed to get task %s: %v", taskID, err)
		return 0, fmt.Errorf("task not found: %w", err)
	}
	if task == nil {
		return 0, fmt.Errorf("task %s not found", taskID)
	}

	// 2. Check if task is archived (status <= 0 means archived/deleted)
	if task.Status <= 0 {
		return 0, fmt.Errorf("task %s is archived and cannot be retried", taskID)
	}

	// 3. Check if task is in failed state
	if task.State != string(types.TaskFailed) {
		return 0, fmt.Errorf("task %s is not in failed state (current: %s)", taskID, task.State)
	}

	// 4. Get all subtasks
	subtasks, err := t.SubtaskDao.GetByTaskID(ctx, taskID)
	if err != nil {
		logger.Error("[RetryTask] failed to get subtasks for task %s: %v", taskID, err)
		return 0, fmt.Errorf("failed to get subtasks: %w", err)
	}

	if len(subtasks) == 0 {
		logger.Warn("[RetryTask] task %s has no subtasks", taskID)
		return 0, fmt.Errorf("task %s has no subtasks", taskID)
	}

	// 5. Check if any subtasks have active rollback state (not completed/none)
	for i := range subtasks {
		subtask := &subtasks[i]
		if subtask.Rollback != string(types.NoneRollback) {
			return 0, fmt.Errorf("task %s has active rollback state and cannot be retried", taskID)
		}
	}

	// 6. Reset failed subtasks (downstream dependencies will be handled by dispatcher)
	resetCount := 0
	for i := range subtasks {
		subtask := &subtasks[i]

		// Only reset failed subtasks (preserve succeeded/skipped)
		if subtask.State != string(types.TaskFailed) {
			continue
		}

		// Reset state to pending and clear output
		if err := t.SubtaskDao.SetOutputAndState(ctx, subtask.ID, "", string(types.TaskPending)); err != nil {
			logger.Error("[RetryTask] failed to reset state for subtask %s: %v", subtask.ID, err)
			return resetCount, fmt.Errorf("failed to reset subtask %s state: %w", subtask.ID, err)
		}

		// Reset retry counter to initial value
		retryCount := task.Retry
		if retryCount <= 0 {
			retryCount = types.DefaultRetryCount
		}
		if err = t.SubtaskDao.SetRetry(ctx, subtask.ID, retryCount); err != nil {
			logger.Error("[RetryTask] failed to reset retry for subtask %s: %v", subtask.ID, err)
			return resetCount, fmt.Errorf("failed to reset subtask %s retry: %w", subtask.ID, err)
		}

		resetCount++
		logger.Info("[RetryTask] reset subtask %s (task=%s) to pending state", subtask.ID, taskID)
	}

	if resetCount == 0 {
		return 0, fmt.Errorf("no failed subtasks found to retry in task %s", taskID)
	}

	// 7. Reset task state to pending
	if _, err := t.TaskDao.SetState(ctx, taskID, string(types.TaskPending)); err != nil {
		logger.Error("[RetryTask] failed to reset task state for %s: %v", taskID, err)
		return resetCount, fmt.Errorf("failed to reset task state: %w", err)
	}

	// 8. Clear task cache to force DAG recompilation
	t.deleteTaskCache(taskID)

	logger.Info("[RetryTask] task %s reset to pending, %d subtasks reset, notifying owner", taskID, resetCount)

	// 9. Notify owner of the persisted shard to handle task immediately
	t.notifyOwnerByShard(ctx, taskID, task.ShardID)

	return resetCount, nil
}

// RetryTask is the public API to retry a failed task
func RetryTask(ctx context.Context, taskID string) (int, error) {
	return SingletonTaskDispatcher.RetryTask(ctx, taskID)
}
