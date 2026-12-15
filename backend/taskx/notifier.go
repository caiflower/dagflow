package taskx

import (
	"context"
	"sync"
	"time"

	"github.com/caiflower/common-tools/pkg/logger"
	"github.com/caiflower/dagflow/taskx/proto"
)

const (
	notifyFlushInterval    = 3 * time.Millisecond
	notifyMaxBatchSize     = 64
	notifyMaxRetries       = 2
	notifyStopDrainTimeout = 500 * time.Millisecond
)

type notifySender func(ctx context.Context, targetNode string, taskIDs []string) error

// ownerNotifier coalesces per-owner task notifications into asynchronous micro-batches.
// Each target owner node drains independently so a slow or unreachable node never blocks
// notifications to healthy nodes.
type ownerNotifier struct {
	mu          sync.Mutex
	pending     map[string]map[string]struct{}
	inFlight    map[string]bool
	closed      bool
	signal      chan struct{}
	stopChan    chan struct{}
	runCtx      context.Context
	cancelRun   context.CancelFunc
	loopWG      sync.WaitGroup
	sendWG      sync.WaitGroup
	sendFn      notifySender
	timeout     func() time.Duration
	interval    time.Duration
	drainWindow time.Duration
}

func newOwnerNotifier(sendFn notifySender, timeoutFn func() time.Duration, interval time.Duration) *ownerNotifier {
	if interval <= 0 {
		interval = notifyFlushInterval
	}
	runCtx, cancelRun := context.WithCancel(context.Background())
	n := &ownerNotifier{
		pending:     make(map[string]map[string]struct{}),
		inFlight:    make(map[string]bool),
		signal:      make(chan struct{}, 1),
		stopChan:    make(chan struct{}),
		runCtx:      runCtx,
		cancelRun:   cancelRun,
		sendFn:      sendFn,
		timeout:     timeoutFn,
		interval:    interval,
		drainWindow: notifyStopDrainTimeout,
	}
	n.loopWG.Add(1)
	go n.run()
	return n
}

// Notify enqueues (targetNode, taskID) without blocking. Returns false if the notifier is stopped.
func (n *ownerNotifier) Notify(targetNode, taskID string) bool {
	if targetNode == "" || taskID == "" {
		return false
	}
	n.mu.Lock()
	if n.closed {
		n.mu.Unlock()
		return false
	}
	set, ok := n.pending[targetNode]
	if !ok {
		set = make(map[string]struct{}, 8)
		n.pending[targetNode] = set
	}
	set[taskID] = struct{}{}
	shouldFlushNow := len(set) >= notifyMaxBatchSize && !n.inFlight[targetNode]
	n.mu.Unlock()

	if shouldFlushNow {
		select {
		case n.signal <- struct{}{}:
		default:
		}
	}
	return true
}

// Stop flushes buffered notifications with a short best-effort drain window, then cancels any stalled RPCs.
func (n *ownerNotifier) Stop() {
	n.mu.Lock()
	if n.closed {
		n.mu.Unlock()
		return
	}
	n.closed = true
	close(n.stopChan)
	n.mu.Unlock()

	n.loopWG.Wait()

	done := make(chan struct{})
	go func() {
		n.sendWG.Wait()
		close(done)
	}()

	timer := time.NewTimer(n.drainWindow)
	defer timer.Stop()
	select {
	case <-done:
		n.cancelRun()
	case <-timer.C:
		n.cancelRun()
		<-done
	}
}

func (n *ownerNotifier) run() {
	defer n.loopWG.Done()
	ticker := time.NewTicker(n.interval)
	defer ticker.Stop()

	for {
		select {
		case <-n.stopChan:
			// Best-effort final dispatch of buffered notifications before exiting.
			n.dispatchReady()
			return
		case <-n.signal:
			n.dispatchReady()
		case <-ticker.C:
			n.dispatchReady()
		}
	}
}

func (n *ownerNotifier) dispatchReady() {
	n.mu.Lock()
	if len(n.pending) == 0 {
		n.mu.Unlock()
		return
	}
	ready := make(map[string][]string, len(n.pending))
	for node, set := range n.pending {
		if n.inFlight[node] || len(set) == 0 {
			continue
		}
		ready[node] = mapKeys(set)
		delete(n.pending, node)
		n.inFlight[node] = true
		n.sendWG.Add(1)
	}
	n.mu.Unlock()

	for node, ids := range ready {
		go n.drainNode(node, ids)
	}
}

func (n *ownerNotifier) drainNode(targetNode string, initialIDs []string) {
	defer n.sendWG.Done()
	ids := initialIDs
	for len(ids) > 0 {
		n.sendBatch(targetNode, ids)

		n.mu.Lock()
		if n.runCtx.Err() != nil {
			delete(n.inFlight, targetNode)
			n.mu.Unlock()
			return
		}
		if set := n.pending[targetNode]; len(set) > 0 {
			ids = mapKeys(set)
			delete(n.pending, targetNode)
			n.mu.Unlock()
			continue
		}
		delete(n.inFlight, targetNode)
		n.mu.Unlock()
		return
	}
}

func (n *ownerNotifier) sendBatch(targetNode string, taskIDs []string) {
	if len(taskIDs) == 0 {
		return
	}
	timeout := defaultRemoteCallTimeout
	if n.timeout != nil {
		if d := n.timeout(); d > 0 {
			timeout = d
		}
	}
	var lastErr error
	for attempt := 0; attempt < notifyMaxRetries; attempt++ {
		if attempt > 0 {
			timer := time.NewTimer(time.Duration(attempt) * 100 * time.Millisecond)
			select {
			case <-n.runCtx.Done():
				timer.Stop()
				return
			case <-timer.C:
			}
		}
		if n.runCtx.Err() != nil {
			return
		}
		ctx, cancel := context.WithTimeout(n.runCtx, timeout)
		err := n.sendFn(ctx, targetNode, taskIDs)
		cancel()
		if err == nil {
			logger.Tracef("[ownerNotifier] notified owner %s with %d tasks", targetNode, len(taskIDs))
			return
		}
		lastErr = err
		if n.runCtx.Err() != nil {
			return
		}
	}
	logger.Warnf("[ownerNotifier] notify owner '%s' (%d tasks) failed after %d attempts: %v", targetNode, len(taskIDs), notifyMaxRetries, lastErr)
}

func mapKeys(set map[string]struct{}) []string {
	out := make([]string, 0, len(set))
	for k := range set {
		out = append(out, k)
	}
	return out
}

func (t *taskDispatcher) sendHandleTaskImmediately(ctx context.Context, targetNode string, taskIDs []string) error {
	if t.Cluster == nil {
		return nil
	}
	conn, err := t.Cluster.GetGRPCClient(targetNode)
	if err != nil {
		return err
	}
	client := proto.NewTaskXServiceClient(conn)
	_, err = client.HandleTaskImmediately(ctx, &proto.HandleTaskImmediatelyRequest{TaskIds: taskIDs})
	return err
}

func (t *taskDispatcher) ensureOwnerNotifier() *ownerNotifier {
	if t.closed.Load() {
		return nil
	}
	t.notifierMu.RLock()
	n := t.ownerNotifier
	t.notifierMu.RUnlock()
	if n != nil {
		return n
	}

	t.notifierMu.Lock()
	defer t.notifierMu.Unlock()
	if t.closed.Load() {
		return nil
	}
	if t.ownerNotifier == nil {
		t.ownerNotifier = newOwnerNotifier(t.sendHandleTaskImmediately, t.remoteCallTimeout, notifyFlushInterval)
	}
	return t.ownerNotifier
}

func (t *taskDispatcher) stopOwnerNotifier() {
	t.notifierMu.Lock()
	n := t.ownerNotifier
	t.ownerNotifier = nil
	t.notifierMu.Unlock()
	if n != nil {
		n.Stop()
	}
}
