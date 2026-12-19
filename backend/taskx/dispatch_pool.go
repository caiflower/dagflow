package taskx

import (
	"context"
	"time"

	"github.com/caiflower/common-tools/pkg/logger"
	"github.com/maypok86/otter/v2"
)

const (
	dispatchBucketQueueSize  = 256
	dispatchMicroBatchSize   = 32
	defaultRemoteCallTimeout = 3 * time.Second
	taskCacheTTL             = 30 * time.Second
	taskCacheMaxEntries      = 50000
)

func (t *taskDispatcher) newTaskCache() *otter.Cache[string, *Task] {
	return otter.Must(&otter.Options[string, *Task]{
		MaximumSize:      taskCacheMaxEntries,
		ExpiryCalculator: otter.ExpiryWriting[string, *Task](taskCacheTTL),
		OnAtomicDeletion: func(e otter.DeletionEvent[string, *Task]) {
			if e.Cause != otter.CauseReplacement {
				t.taskCacheShard.Delete(e.Key)
			}
		},
	})
}

func (t *taskDispatcher) getRouter() *shardRouter {
	t.routerMu.Lock()
	defer t.routerMu.Unlock()
	if t.router == nil {
		mode := DispatchModeMaster
		shardCount := DefaultShardCount
		if t.cfg != nil {
			if t.cfg.DispatchMode != "" {
				mode = t.cfg.DispatchMode
			}
			if t.cfg.ShardCount > 0 {
				shardCount = t.cfg.ShardCount
			}
		}
		t.router = newShardRouter(mode, shardCount, t.Cluster)
	} else if t.Cluster != nil {
		t.router.setCluster(t.Cluster)
	}
	return t.router
}

func (t *taskDispatcher) isSharded() bool {
	return t.getRouter().IsSharded()
}

func (t *taskDispatcher) dispatchWorkerCount() int {
	if t.cfg != nil && t.cfg.DispatchWorker > 0 {
		return t.cfg.DispatchWorker
	}
	return DefaultDispatchWorker
}

func (t *taskDispatcher) scanBatchLimit() int {
	if t.cfg != nil && t.cfg.ScanBatchLimit > 0 {
		return t.cfg.ScanBatchLimit
	}
	return DefaultScanBatchLimit
}

func (t *taskDispatcher) remoteCallTimeout() time.Duration {
	if t.cfg != nil && t.cfg.RemoteCallTimeout > 0 {
		return t.cfg.RemoteCallTimeout
	}
	return defaultRemoteCallTimeout
}

func (t *taskDispatcher) runningScanInterval() time.Duration {
	if t.cfg != nil && t.cfg.RunningScanInterval > 0 {
		return t.cfg.RunningScanInterval
	}
	return defaultRunningScanInterval
}

// startDispatchLoop idempotently starts the delayQueue feeder and bucketed worker goroutines.
func (t *taskDispatcher) startDispatchLoop() {
	if t.closed.Load() {
		return
	}
	t.dispatchMu.Lock()
	if t.closed.Load() || t.dispatchRunning {
		t.dispatchMu.Unlock()
		return
	}

	workerCount := t.dispatchWorkerCount()
	stopChan := make(chan struct{})
	buckets := make([]chan string, workerCount)
	for i := 0; i < workerCount; i++ {
		buckets[i] = make(chan string, dispatchBucketQueueSize)
	}

	t.dispatchStopChan = stopChan
	t.dispatchBuckets = buckets
	t.dispatchRunning = true

	// Start per-bucket workers: tasks with the same ID always hash to the same bucket.
	t.dispatchWG.Add(workerCount + 1)
	for i := 0; i < workerCount; i++ {
		ch := buckets[i]
		go t.runDispatchBucket(i, ch, stopChan)
	}
	go t.runDelayQueueFeeder(buckets, stopChan)
	t.dispatchMu.Unlock()

	nodeName := ""
	if t.Cluster != nil {
		nodeName = t.Cluster.GetMyName()
	}
	logger.Infof("[taskDispatcher] node %s started dispatch pool (mode=%s workers=%d)",
		nodeName, t.getRouter().Mode(), workerCount)
}

// shutdown permanently stops the dispatcher and rejects any subsequent restart attempts.
func (t *taskDispatcher) shutdown(flushCache bool) {
	t.closed.Store(true)
	t.stopOwnerNotifier()
	t.stopDispatchLoop(flushCache)
}

// stopDispatchLoop gracefully stops the feeder and all bucket workers.
func (t *taskDispatcher) stopDispatchLoop(flushCache bool) {
	t.dispatchMu.Lock()
	if !t.dispatchRunning {
		t.dispatchMu.Unlock()
		return
	}
	t.dispatchRunning = false
	close(t.dispatchStopChan)
	t.dispatchMu.Unlock()

	t.dispatchWG.Wait()

	if flushCache && t.taskCache != nil {
		t.taskCache.InvalidateAll()
		t.taskCacheShard.Range(func(key, _ any) bool {
			t.taskCacheShard.Delete(key)
			return true
		})
	}
}

func (t *taskDispatcher) runDelayQueueFeeder(buckets []chan string, stopChan <-chan struct{}) {
	defer t.dispatchWG.Done()
	workerCount := len(buckets)

	for {
		item := t.delayQueue.TakeWithStop(stopChan)
		if item == nil {
			logger.Debugf("[taskDispatcher] dispatch feeder stop signal received, exiting")
			return
		}

		taskIDs, ok := item.([]string)
		if !ok || len(taskIDs) == 0 {
			continue
		}

		// Clear dedup markers upfront so an early stop never strands task IDs in inQueueTasks or retryScheduled.
		for _, id := range taskIDs {
			t.inQueueTasks.Delete(id)
			t.retryScheduled.Delete(id)
		}

		for _, id := range taskIDs {
			b := ComputeBucket(id, workerCount)
			// Non-blocking send prevents a slow bucket from causing head-of-line blocking; cold scan recovers drops.
			select {
			case <-stopChan:
				return
			case buckets[b] <- id:
			default:
				logger.Warnf("[dispatchFeeder] bucket %d full, dropping trigger for task %s (will recover on next scan)", b, id)
			}
		}
	}
}

func (t *taskDispatcher) runDispatchBucket(bucketIdx int, ch <-chan string, stopChan <-chan struct{}) {
	defer t.dispatchWG.Done()
	batch := make([]string, 0, dispatchMicroBatchSize)
	seen := make(map[string]struct{}, dispatchMicroBatchSize)

	for {
		select {
		case <-stopChan:
			return
		case firstID := <-ch:
			batch = batch[:0]
			clear(seen)
			seen[firstID] = struct{}{}
			batch = append(batch, firstID)
			// Drain additional ready IDs into a deduplicated micro-batch to preserve bulk DB/RPC efficiency.
			for len(batch) < dispatchMicroBatchSize {
				select {
				case id := <-ch:
					if _, dup := seen[id]; dup {
						continue
					}
					seen[id] = struct{}{}
					batch = append(batch, id)
				default:
					goto dispatch
				}
			}
		dispatch:
			t.handleTaskImmediately(context.TODO(), batch)
		}
	}
}

// evictNonOwnedTaskCache removes cached compiled DAGs for shards no longer owned by this node.
func (t *taskDispatcher) evictNonOwnedTaskCache() {
	router := t.getRouter()
	if !router.IsSharded() || t.taskCache == nil {
		return
	}
	t.taskCacheShard.Range(func(key, value any) bool {
		shardID, ok := value.(int32)
		if !ok || !router.IsOwner(shardID) {
			if taskID, ok := key.(string); ok {
				t.taskCache.Invalidate(taskID)
			}
			t.taskCacheShard.Delete(key)
		}
		return true
	})
}

func (t *taskDispatcher) deleteTaskCache(taskID string) {
	if t.taskCache != nil {
		t.taskCache.Invalidate(taskID)
	}
	t.taskCacheShard.Delete(taskID)
}

func (t *taskDispatcher) updateAliveNodes(leaderName string, nodes []string) {
	if t.getRouter().UpdateAuthoritativeAliveNodes(leaderName, nodes) {
		t.lastRunningScanTime.Store(time.Time{})
		t.evictNonOwnedTaskCache()
	}
}

// rotateShards rotates a shard slice by the current scan offset so no shard is starved by LIMIT.
func rotateShards(shards []int32, offset uint64) []int32 {
	n := len(shards)
	if n <= 1 {
		return shards
	}
	start := int(offset % uint64(n))
	if start == 0 {
		return shards
	}
	rotated := make([]int32, n)
	copy(rotated, shards[start:])
	copy(rotated[n-start:], shards[:start])
	return rotated
}
