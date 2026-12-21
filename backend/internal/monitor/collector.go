package monitor

import (
	"context"
	"sync"
	"time"

	"github.com/caiflower/common-tools/pkg/logger"
	pb "github.com/caiflower/dagflow/api/proto/remoteexec"
	"github.com/caiflower/dagflow/internal/noderegistry"
	"github.com/caiflower/dagflow/pkg/metrics"
	"github.com/caiflower/dagflow/taskx"
)

// SnapshotCollector periodically collects task concurrency and remoteFunc worker snapshots
// into the active MetricsRecorder so gauges stay drift-free across restarts.
type SnapshotCollector struct {
	nodeReg  *noderegistry.NodeRegistry
	interval time.Duration

	baseCtx  context.Context
	cancel   context.CancelFunc
	stopOnce sync.Once
	wg       sync.WaitGroup
}

// NewSnapshotCollector creates a background metrics snapshot daemon.
func NewSnapshotCollector(nodeReg *noderegistry.NodeRegistry, interval time.Duration) *SnapshotCollector {
	if interval <= 0 {
		interval = 15 * time.Second
	}
	ctx, cancel := context.WithCancel(context.Background())
	return &SnapshotCollector{
		nodeReg:  nodeReg,
		interval: interval,
		baseCtx:  ctx,
		cancel:   cancel,
	}
}

func (c *SnapshotCollector) Name() string { return "MonitorSnapshotCollector" }
func (c *SnapshotCollector) Order() int   { return 90 }

func (c *SnapshotCollector) Start() error {
	c.wg.Add(1)
	go func() {
		defer c.wg.Done()
		ticker := time.NewTicker(c.interval)
		defer ticker.Stop()

		c.collectOnce()
		for {
			select {
			case <-c.baseCtx.Done():
				return
			case <-ticker.C:
				c.collectOnce()
			}
		}
	}()
	return nil
}

func (c *SnapshotCollector) Close() {
	c.stopOnce.Do(func() {
		c.cancel()
	})
	c.wg.Wait()
}

func (c *SnapshotCollector) collectOnce() {
	ctx, cancel := context.WithTimeout(c.baseCtx, 5*time.Second)
	defer cancel()

	if err := taskx.CollectTaskConcurrencySnapshots(ctx); err != nil {
		logger.Debugf("[MonitorSnapshotCollector] task snapshot failed: %v", err)
	}

	if c.nodeReg != nil {
		resp, err := c.nodeReg.ListNodes(ctx, &pb.ListNodesRequest{})
		if err != nil {
			logger.Debugf("[MonitorSnapshotCollector] worker snapshot failed: %v", err)
			return
		}
		now := time.Now().Unix()
		snaps := make([]metrics.WorkerSnapshot, 0, len(resp.GetItems()))
		for _, n := range resp.GetItems() {
			age := float64(now - n.GetLastHeartbeat())
			if age < 0 {
				age = 0
			}
			funcActive := make(map[string]float64, len(n.GetFuncActiveCounts()))
			for k, v := range n.GetFuncActiveCounts() {
				funcActive[k] = float64(v)
			}
			funcMax := make(map[string]float64, len(n.GetFuncMaxConcurrency()))
			for k, v := range n.GetFuncMaxConcurrency() {
				funcMax[k] = float64(v)
			}
			snaps = append(snaps, metrics.WorkerSnapshot{
				NodeID:             n.GetNodeId(),
				Address:            n.GetAddress(),
				Online:             n.GetStatus() == "online",
				HeartbeatAgeSec:    age,
				ActiveCount:        float64(n.GetActiveCount()),
				MaxConcurrency:     float64(n.GetMaxConcurrency()),
				FuncActiveCounts:   funcActive,
				FuncMaxConcurrency: funcMax,
			})
		}
		metrics.Default().ReplaceWorkerSnapshots(snaps)
	}
}
