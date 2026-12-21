package monitor

import (
	"context"
	"os"
	"sync"
	"time"

	"github.com/caiflower/common-tools/pkg/logger"
	"github.com/caiflower/dagflow/pkg/metrics"
	"github.com/uptrace/bun"
)

type taskBucketKey struct {
	bucketTs int64
	taskName string
}

type taskBucketAgg struct {
	succeeded           int64
	failed              int64
	cancelled           int64
	runningMax          float64
	pendingOverdueMax   float64
	pendingScheduledMax float64
	queueBuckets        []int64
	execBuckets         []int64
	dirty               bool
	version             uint64
}

type subtaskBucketKey struct {
	bucketTs    int64
	taskName    string
	subtaskName string
	protocol    string
}

type subtaskBucketAgg struct {
	runningMax       float64
	waitingMax       float64
	busyRequeueCount int64
	receiverDepthMax float64
	queueBuckets     []int64
	execBuckets      []int64
	dirty            bool
	version          uint64
}

type workerBucketKey struct {
	bucketTs int64
	nodeID   string
	funcName string
}

type workerBucketAgg struct {
	callOk            int64
	callBusy          int64
	callError         int64
	failoverBusyRetry int64
	failoverOk        int64
	failoverExhausted int64
	activeMax         float64
	maxConc           float64
	callBuckets       []int64
	dirty             bool
	version           uint64
}

type subtaskLiveKey struct {
	taskName    string
	subtaskName string
	state       string
}

// BuiltInRecorder implements metrics.MetricsRecorder using in-memory 1-minute rollup buckets
// periodically flushed to SQL, enabling zero-TSDB monitoring.
type BuiltInRecorder struct {
	db            *bun.DB
	tables        BuiltinTableConfig
	instanceID    string
	flushInterval time.Duration
	retentionDays int
	nowFunc       func() time.Time

	mu             sync.Mutex
	flushMu        sync.Mutex
	taskBuckets    map[taskBucketKey]*taskBucketAgg
	subtaskBuckets map[subtaskBucketKey]*subtaskBucketAgg
	workerBuckets  map[workerBucketKey]*workerBucketAgg
	subtaskLive    map[subtaskLiveKey]float64
	lastCleanupAt  time.Time

	baseCtx  context.Context
	cancel   context.CancelFunc
	stopOnce sync.Once
	wg       sync.WaitGroup
}

// NewBuiltInRecorder constructs a BuiltInRecorder backed by db with default monitor table names.
func NewBuiltInRecorder(db *bun.DB, instanceID string, flushInterval time.Duration, retentionDays int) *BuiltInRecorder {
	return NewBuiltInRecorderWithTables(db, instanceID, flushInterval, retentionDays, BuiltinTableConfig{})
}

// NewBuiltInRecorderWithTables constructs a BuiltInRecorder backed by db using custom physical table names.
func NewBuiltInRecorderWithTables(db *bun.DB, instanceID string, flushInterval time.Duration, retentionDays int, tables BuiltinTableConfig) *BuiltInRecorder {
	if instanceID == "" {
		if host, err := os.Hostname(); err == nil && host != "" {
			instanceID = host
		} else {
			instanceID = "local"
		}
	}
	if len(instanceID) > 64 {
		instanceID = instanceID[:64]
	}
	if flushInterval <= 0 {
		flushInterval = 10 * time.Second
	}
	if retentionDays <= 0 {
		retentionDays = 7
	}
	ctx, cancel := context.WithCancel(context.Background())
	return &BuiltInRecorder{
		db:             db,
		tables:         tables.Normalize(),
		instanceID:     instanceID,
		flushInterval:  flushInterval,
		retentionDays:  retentionDays,
		nowFunc:        time.Now,
		taskBuckets:    make(map[taskBucketKey]*taskBucketAgg),
		subtaskBuckets: make(map[subtaskBucketKey]*subtaskBucketAgg),
		workerBuckets:  make(map[workerBucketKey]*workerBucketAgg),
		subtaskLive:    make(map[subtaskLiveKey]float64),
		baseCtx:        ctx,
		cancel:         cancel,
	}
}

func (r *BuiltInRecorder) Name() string { return "MonitorBuiltInRecorder" }
func (r *BuiltInRecorder) Order() int   { return 85 }

func (r *BuiltInRecorder) Start() error {
	r.wg.Add(1)
	go func() {
		defer r.wg.Done()
		ticker := time.NewTicker(r.flushInterval)
		defer ticker.Stop()
		for {
			select {
			case <-r.baseCtx.Done():
				return
			case <-ticker.C:
				ctx, cancel := context.WithTimeout(r.baseCtx, 5*time.Second)
				if err := r.Flush(ctx); err != nil && r.baseCtx.Err() == nil {
					logger.Warnf("[BuiltInRecorder] flush failed: %v", err)
				}
				cancel()
			}
		}
	}()
	return nil
}

func (r *BuiltInRecorder) Close() {
	r.stopOnce.Do(func() {
		r.cancel()
	})
	r.wg.Wait()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := r.Flush(ctx); err != nil {
		logger.Warnf("[BuiltInRecorder] final flush failed: %v", err)
	}
}

func (r *BuiltInRecorder) currentBucketTs() int64 {
	return (r.nowFunc().Unix() / 60) * 60
}

func (r *BuiltInRecorder) getOrCreateTask(ts int64, taskName string) *taskBucketAgg {
	k := taskBucketKey{bucketTs: ts, taskName: taskName}
	agg, ok := r.taskBuckets[k]
	if !ok {
		agg = &taskBucketAgg{
			queueBuckets: make([]int64, len(builtinQueueBounds)+1),
			execBuckets:  make([]int64, len(builtinExecBounds)+1),
		}
		r.taskBuckets[k] = agg
	}
	agg.dirty = true
	agg.version++
	return agg
}

func (r *BuiltInRecorder) getOrCreateSubtask(ts int64, taskName, subtaskName, protocol string) *subtaskBucketAgg {
	if protocol == "" {
		protocol = "_all"
	}
	k := subtaskBucketKey{bucketTs: ts, taskName: taskName, subtaskName: subtaskName, protocol: protocol}
	agg, ok := r.subtaskBuckets[k]
	if !ok {
		agg = &subtaskBucketAgg{
			queueBuckets: make([]int64, len(builtinQueueBounds)+1),
			execBuckets:  make([]int64, len(builtinExecBounds)+1),
		}
		r.subtaskBuckets[k] = agg
	}
	agg.dirty = true
	agg.version++
	return agg
}

func (r *BuiltInRecorder) getOrCreateWorker(ts int64, nodeID, funcName string) *workerBucketAgg {
	if nodeID == "" {
		nodeID = "_cluster"
	}
	if funcName == "" {
		funcName = "_all"
	}
	k := workerBucketKey{bucketTs: ts, nodeID: nodeID, funcName: funcName}
	agg, ok := r.workerBuckets[k]
	if !ok {
		agg = &workerBucketAgg{
			callBuckets: make([]int64, len(builtinExecBounds)+1),
		}
		r.workerBuckets[k] = agg
	}
	agg.dirty = true
	agg.version++
	return agg
}

func (r *BuiltInRecorder) ObserveTaskQueue(taskName string, _ bool, d time.Duration) {
	r.mu.Lock()
	agg := r.getOrCreateTask(r.currentBucketTs(), taskName)
	observeBucket(agg.queueBuckets, builtinQueueBounds, d.Seconds())
	r.mu.Unlock()
}

func (r *BuiltInRecorder) ObserveTaskExec(taskName, _ string, d time.Duration) {
	r.mu.Lock()
	agg := r.getOrCreateTask(r.currentBucketTs(), taskName)
	observeBucket(agg.execBuckets, builtinExecBounds, d.Seconds())
	r.mu.Unlock()
}

func (r *BuiltInRecorder) IncTaskTotal(taskName, state string) {
	r.mu.Lock()
	agg := r.getOrCreateTask(r.currentBucketTs(), taskName)
	switch state {
	case "succeeded":
		agg.succeeded++
	case "failed":
		agg.failed++
	case "cancelled":
		agg.cancelled++
	}
	r.mu.Unlock()
}

func (r *BuiltInRecorder) ReplaceTaskConcurrency(snapshots []metrics.TaskConcurrencySnapshot) {
	r.mu.Lock()
	ts := r.currentBucketTs()
	for _, s := range snapshots {
		agg := r.getOrCreateTask(ts, s.TaskName)
		switch s.State {
		case "running":
			if s.Count > agg.runningMax {
				agg.runningMax = s.Count
			}
		case "pending_overdue":
			if s.Count > agg.pendingOverdueMax {
				agg.pendingOverdueMax = s.Count
			}
		case "pending_scheduled":
			if s.Count > agg.pendingScheduledMax {
				agg.pendingScheduledMax = s.Count
			}
		}
	}
	r.mu.Unlock()
}

func (r *BuiltInRecorder) ObserveSubtaskQueue(taskName, subtaskName, protocol string, d time.Duration) {
	r.mu.Lock()
	agg := r.getOrCreateSubtask(r.currentBucketTs(), taskName, subtaskName, protocol)
	observeBucket(agg.queueBuckets, builtinQueueBounds, d.Seconds())
	r.mu.Unlock()
}

func (r *BuiltInRecorder) ObserveSubtaskExec(taskName, subtaskName, protocol, _, _ string, d time.Duration) {
	r.mu.Lock()
	agg := r.getOrCreateSubtask(r.currentBucketTs(), taskName, subtaskName, protocol)
	observeBucket(agg.execBuckets, builtinExecBounds, d.Seconds())
	r.mu.Unlock()
}

func (r *BuiltInRecorder) AddSubtaskConcurrency(taskName, subtaskName, state string, delta float64) {
	r.mu.Lock()
	lk := subtaskLiveKey{taskName: taskName, subtaskName: subtaskName, state: state}
	cur := r.subtaskLive[lk] + delta
	if cur <= 0 {
		cur = 0
		delete(r.subtaskLive, lk)
	} else {
		r.subtaskLive[lk] = cur
	}
	agg := r.getOrCreateSubtask(r.currentBucketTs(), taskName, subtaskName, "_all")
	switch state {
	case "running":
		if cur > agg.runningMax {
			agg.runningMax = cur
		}
	case "waiting":
		if cur > agg.waitingMax {
			agg.waitingMax = cur
		}
	}
	r.mu.Unlock()
}

func (r *BuiltInRecorder) IncSubtaskBusyRequeue(taskName, subtaskName, _ string) {
	r.mu.Lock()
	agg := r.getOrCreateSubtask(r.currentBucketTs(), taskName, subtaskName, "_all")
	agg.busyRequeueCount++
	r.mu.Unlock()
}

func (r *BuiltInRecorder) SetReceiverQueue(queue string, depth, _ float64) {
	if queue != "subtask" {
		return
	}
	r.mu.Lock()
	agg := r.getOrCreateSubtask(r.currentBucketTs(), "_engine", "_receiver", "_all")
	if depth > agg.receiverDepthMax {
		agg.receiverDepthMax = depth
	}
	r.mu.Unlock()
}

func (r *BuiltInRecorder) ObserveRemoteFuncCall(nodeID, funcName, _, status string, d time.Duration) {
	r.mu.Lock()
	agg := r.getOrCreateWorker(r.currentBucketTs(), nodeID, funcName)
	observeBucket(agg.callBuckets, builtinExecBounds, d.Seconds())
	switch status {
	case "ok":
		agg.callOk++
	case "busy":
		agg.callBusy++
	default:
		agg.callError++
	}
	r.mu.Unlock()
}

func (r *BuiltInRecorder) IncRemoteFuncFailover(funcName, outcome string) {
	r.mu.Lock()
	agg := r.getOrCreateWorker(r.currentBucketTs(), "_cluster", funcName)
	switch outcome {
	case "busy_retry":
		agg.failoverBusyRetry++
	case "failover_ok":
		agg.failoverOk++
	case "exhausted":
		agg.failoverExhausted++
	}
	r.mu.Unlock()
}

func (r *BuiltInRecorder) ReplaceWorkerSnapshots(snapshots []metrics.WorkerSnapshot) {
	r.mu.Lock()
	ts := r.currentBucketTs()
	for _, w := range snapshots {
		seen := make(map[string]struct{}, len(w.FuncActiveCounts)+len(w.FuncMaxConcurrency))
		for fn := range w.FuncActiveCounts {
			seen[fn] = struct{}{}
		}
		for fn := range w.FuncMaxConcurrency {
			seen[fn] = struct{}{}
		}
		for fn := range seen {
			agg := r.getOrCreateWorker(ts, w.NodeID, fn)
			if a := w.FuncActiveCounts[fn]; a > agg.activeMax {
				agg.activeMax = a
			}
			if m := w.FuncMaxConcurrency[fn]; m > agg.maxConc {
				agg.maxConc = m
			}
		}
	}
	r.mu.Unlock()
}

// Flush persists all dirty in-memory minute buckets to SQL and evicts sealed buckets only after upsert succeeds.
func (r *BuiltInRecorder) Flush(ctx context.Context) error {
	if r.db == nil {
		return nil
	}
	r.flushMu.Lock()
	defer r.flushMu.Unlock()

	nowTs := r.currentBucketTs()
	evictBefore := nowTs - 60

	type taskSnap struct {
		key     taskBucketKey
		version uint64
	}
	type subtaskSnap struct {
		key     subtaskBucketKey
		version uint64
	}
	type workerSnap struct {
		key     workerBucketKey
		version uint64
	}

	var taskRows []MonitorTaskBucket
	var taskSnaps []taskSnap
	var subtaskRows []MonitorSubtaskBucket
	var subtaskSnaps []subtaskSnap
	var workerRows []MonitorWorkerBucket
	var workerSnaps []workerSnap
	var shouldCleanup bool

	r.mu.Lock()
	for k, agg := range r.taskBuckets {
		if agg.dirty {
			taskRows = append(taskRows, MonitorTaskBucket{
				BucketTs:            k.bucketTs,
				InstanceID:          r.instanceID,
				TaskName:            k.taskName,
				SucceededCount:      agg.succeeded,
				FailedCount:         agg.failed,
				CancelledCount:      agg.cancelled,
				RunningMax:          agg.runningMax,
				PendingOverdueMax:   agg.pendingOverdueMax,
				PendingScheduledMax: agg.pendingScheduledMax,
				QueueBuckets:        encodeBuckets(agg.queueBuckets),
				ExecBuckets:         encodeBuckets(agg.execBuckets),
			})
			taskSnaps = append(taskSnaps, taskSnap{key: k, version: agg.version})
		} else if k.bucketTs < evictBefore {
			delete(r.taskBuckets, k)
		}
	}

	for k, agg := range r.subtaskBuckets {
		if agg.dirty {
			subtaskRows = append(subtaskRows, MonitorSubtaskBucket{
				BucketTs:         k.bucketTs,
				InstanceID:       r.instanceID,
				TaskName:         k.taskName,
				SubtaskName:      k.subtaskName,
				Protocol:         k.protocol,
				RunningMax:       agg.runningMax,
				WaitingMax:       agg.waitingMax,
				BusyRequeueCount: agg.busyRequeueCount,
				ReceiverDepthMax: agg.receiverDepthMax,
				QueueBuckets:     encodeBuckets(agg.queueBuckets),
				ExecBuckets:      encodeBuckets(agg.execBuckets),
			})
			subtaskSnaps = append(subtaskSnaps, subtaskSnap{key: k, version: agg.version})
		} else if k.bucketTs < evictBefore {
			delete(r.subtaskBuckets, k)
		}
	}

	for k, agg := range r.workerBuckets {
		if agg.dirty {
			workerRows = append(workerRows, MonitorWorkerBucket{
				BucketTs:          k.bucketTs,
				InstanceID:        r.instanceID,
				NodeID:            k.nodeID,
				FuncName:          k.funcName,
				CallOkCount:       agg.callOk,
				CallBusyCount:     agg.callBusy,
				CallErrorCount:    agg.callError,
				FailoverBusyRetry: agg.failoverBusyRetry,
				FailoverOk:        agg.failoverOk,
				FailoverExhausted: agg.failoverExhausted,
				ActiveMax:         agg.activeMax,
				MaxConc:           agg.maxConc,
				CallBuckets:       encodeBuckets(agg.callBuckets),
			})
			workerSnaps = append(workerSnaps, workerSnap{key: k, version: agg.version})
		} else if k.bucketTs < evictBefore {
			delete(r.workerBuckets, k)
		}
	}

	if r.nowFunc().Sub(r.lastCleanupAt) >= 10*time.Minute {
		r.lastCleanupAt = r.nowFunc()
		shouldCleanup = true
	}
	r.mu.Unlock()

	if err := r.upsertTasks(ctx, taskRows); err != nil {
		return err
	}
	if len(taskSnaps) > 0 {
		r.mu.Lock()
		for _, s := range taskSnaps {
			if agg, ok := r.taskBuckets[s.key]; ok && agg.version == s.version {
				agg.dirty = false
				if s.key.bucketTs < evictBefore {
					delete(r.taskBuckets, s.key)
				}
			}
		}
		r.mu.Unlock()
	}

	if err := r.upsertSubtasks(ctx, subtaskRows); err != nil {
		return err
	}
	if len(subtaskSnaps) > 0 {
		r.mu.Lock()
		for _, s := range subtaskSnaps {
			if agg, ok := r.subtaskBuckets[s.key]; ok && agg.version == s.version {
				agg.dirty = false
				if s.key.bucketTs < evictBefore {
					delete(r.subtaskBuckets, s.key)
				}
			}
		}
		r.mu.Unlock()
	}

	if err := r.upsertWorkers(ctx, workerRows); err != nil {
		return err
	}
	if len(workerSnaps) > 0 {
		r.mu.Lock()
		for _, s := range workerSnaps {
			if agg, ok := r.workerBuckets[s.key]; ok && agg.version == s.version {
				agg.dirty = false
				if s.key.bucketTs < evictBefore {
					delete(r.workerBuckets, s.key)
				}
			}
		}
		r.mu.Unlock()
	}

	if shouldCleanup {
		r.cleanupOldBuckets(ctx)
	}
	return nil
}

func (r *BuiltInRecorder) upsertTasks(ctx context.Context, rows []MonitorTaskBucket) error {
	if len(rows) == 0 {
		return nil
	}
	q := r.db.NewInsert().Model(&rows).ModelTableExpr(r.tables.TaskBucket)
	if isMySQL(r.db) {
		q = q.On("DUPLICATE KEY UPDATE").
			Set("succeeded_count = VALUES(succeeded_count)").
			Set("failed_count = VALUES(failed_count)").
			Set("cancelled_count = VALUES(cancelled_count)").
			Set("running_max = VALUES(running_max)").
			Set("pending_overdue_max = VALUES(pending_overdue_max)").
			Set("pending_scheduled_max = VALUES(pending_scheduled_max)").
			Set("queue_buckets = VALUES(queue_buckets)").
			Set("exec_buckets = VALUES(exec_buckets)")
	} else {
		q = q.On("CONFLICT (bucket_ts, instance_id, task_name) DO UPDATE").
			Set("succeeded_count = EXCLUDED.succeeded_count").
			Set("failed_count = EXCLUDED.failed_count").
			Set("cancelled_count = EXCLUDED.cancelled_count").
			Set("running_max = EXCLUDED.running_max").
			Set("pending_overdue_max = EXCLUDED.pending_overdue_max").
			Set("pending_scheduled_max = EXCLUDED.pending_scheduled_max").
			Set("queue_buckets = EXCLUDED.queue_buckets").
			Set("exec_buckets = EXCLUDED.exec_buckets")
	}
	_, err := q.Exec(ctx)
	return err
}

func (r *BuiltInRecorder) upsertSubtasks(ctx context.Context, rows []MonitorSubtaskBucket) error {
	if len(rows) == 0 {
		return nil
	}
	q := r.db.NewInsert().Model(&rows).ModelTableExpr(r.tables.SubtaskBucket)
	if isMySQL(r.db) {
		q = q.On("DUPLICATE KEY UPDATE").
			Set("running_max = VALUES(running_max)").
			Set("waiting_max = VALUES(waiting_max)").
			Set("busy_requeue_count = VALUES(busy_requeue_count)").
			Set("receiver_depth_max = VALUES(receiver_depth_max)").
			Set("queue_buckets = VALUES(queue_buckets)").
			Set("exec_buckets = VALUES(exec_buckets)")
	} else {
		q = q.On("CONFLICT (bucket_ts, instance_id, task_name, subtask_name, protocol) DO UPDATE").
			Set("running_max = EXCLUDED.running_max").
			Set("waiting_max = EXCLUDED.waiting_max").
			Set("busy_requeue_count = EXCLUDED.busy_requeue_count").
			Set("receiver_depth_max = EXCLUDED.receiver_depth_max").
			Set("queue_buckets = EXCLUDED.queue_buckets").
			Set("exec_buckets = EXCLUDED.exec_buckets")
	}
	_, err := q.Exec(ctx)
	return err
}

func (r *BuiltInRecorder) upsertWorkers(ctx context.Context, rows []MonitorWorkerBucket) error {
	if len(rows) == 0 {
		return nil
	}
	q := r.db.NewInsert().Model(&rows).ModelTableExpr(r.tables.WorkerBucket)
	if isMySQL(r.db) {
		q = q.On("DUPLICATE KEY UPDATE").
			Set("call_ok_count = VALUES(call_ok_count)").
			Set("call_busy_count = VALUES(call_busy_count)").
			Set("call_error_count = VALUES(call_error_count)").
			Set("failover_busy_retry = VALUES(failover_busy_retry)").
			Set("failover_ok = VALUES(failover_ok)").
			Set("failover_exhausted = VALUES(failover_exhausted)").
			Set("active_max = VALUES(active_max)").
			Set("max_conc = VALUES(max_conc)").
			Set("call_buckets = VALUES(call_buckets)")
	} else {
		q = q.On("CONFLICT (bucket_ts, instance_id, node_id, func_name) DO UPDATE").
			Set("call_ok_count = EXCLUDED.call_ok_count").
			Set("call_busy_count = EXCLUDED.call_busy_count").
			Set("call_error_count = EXCLUDED.call_error_count").
			Set("failover_busy_retry = EXCLUDED.failover_busy_retry").
			Set("failover_ok = EXCLUDED.failover_ok").
			Set("failover_exhausted = EXCLUDED.failover_exhausted").
			Set("active_max = EXCLUDED.active_max").
			Set("max_conc = EXCLUDED.max_conc").
			Set("call_buckets = EXCLUDED.call_buckets")
	}
	_, err := q.Exec(ctx)
	return err
}

func (r *BuiltInRecorder) cleanupOldBuckets(ctx context.Context) {
	cutoff := r.nowFunc().Add(-time.Duration(r.retentionDays) * 24 * time.Hour).Unix()
	targets := []struct {
		model any
		table string
	}{
		{model: (*MonitorTaskBucket)(nil), table: r.tables.TaskBucket},
		{model: (*MonitorSubtaskBucket)(nil), table: r.tables.SubtaskBucket},
		{model: (*MonitorWorkerBucket)(nil), table: r.tables.WorkerBucket},
	}
	for _, t := range targets {
		if _, err := r.db.NewDelete().Model(t.model).ModelTableExpr(t.table).Where("bucket_ts < ?", cutoff).Exec(ctx); err != nil {
			logger.Warnf("[BuiltInRecorder] cleanup old buckets failed [table=%s]: %v", t.table, err)
		}
	}
}
