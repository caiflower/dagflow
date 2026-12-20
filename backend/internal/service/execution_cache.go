package service

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/caiflower/common-tools/pkg/safego"
	"github.com/caiflower/dagflow/internal/converter"
	"github.com/caiflower/dagflow/internal/dao/model"
	"github.com/maypok86/otter/v2"
)

const (
	execRecordCacheTTL   = 15 * time.Minute
	flowTopoCacheTTL     = 2 * time.Minute
	terminalExecCacheTTL = 5 * time.Minute

	maxRecordCacheEntries   = 50000
	maxTerminalCacheEntries = 20000
	maxFlowTopoCacheEntries = 5000

	singleFlightLoadTimeout = 10 * time.Second
)

var defaultExecCache = newExecutionCache()

// topoNodeMeta stores only the immutable metadata needed to assemble NodeStatus responses.
type topoNodeMeta struct {
	ID         string
	Name       string
	Type       string
	Protocol   string
	Weight     *float64
	PreNodeIDs []string
}

type executionCache struct {
	records   *otter.Cache[string, *model.ExecutionRecord]
	flowTopos *otter.Cache[string, []topoNodeMeta]
	terminals *otter.Cache[string, *Execution]
}

func newExecutionCache() *executionCache {
	return &executionCache{
		records: otter.Must(&otter.Options[string, *model.ExecutionRecord]{
			MaximumSize:      maxRecordCacheEntries,
			ExpiryCalculator: otter.ExpiryWriting[string, *model.ExecutionRecord](execRecordCacheTTL),
		}),
		flowTopos: otter.Must(&otter.Options[string, []topoNodeMeta]{
			MaximumSize:      maxFlowTopoCacheEntries,
			ExpiryCalculator: otter.ExpiryWriting[string, []topoNodeMeta](flowTopoCacheTTL),
		}),
		terminals: otter.Must(&otter.Options[string, *Execution]{
			MaximumSize:      maxTerminalCacheEntries,
			ExpiryCalculator: otter.ExpiryWriting[string, *Execution](terminalExecCacheTTL),
		}),
	}
}

func (c *executionCache) getRecord(execID string) (*model.ExecutionRecord, bool) {
	rec, ok := c.records.GetIfPresent(execID)
	if !ok || rec == nil {
		return nil, false
	}
	cp := *rec
	return &cp, true
}

func (c *executionCache) setRecord(rec *model.ExecutionRecord) {
	if rec == nil || rec.ID == "" {
		return
	}
	cp := *rec
	c.records.Set(rec.ID, &cp)
}

func (c *executionCache) getFlowTopo(flowID string) ([]topoNodeMeta, bool) {
	return c.flowTopos.GetIfPresent(flowID)
}

func (c *executionCache) setFlowTopo(flowID string, sortedNodes []converter.FlowNode, edges ...converter.FlowEdge) {
	if flowID == "" {
		return
	}
	c.flowTopos.Set(flowID, toTopoNodeMeta(sortedNodes, edges))
}

func (c *executionCache) invalidateFlowTopo(flowID string) {
	if flowID != "" {
		c.flowTopos.Invalidate(flowID)
	}
}

func (c *executionCache) getTerminalExecution(execID string) (*Execution, bool) {
	exec, ok := c.terminals.GetIfPresent(execID)
	if !ok || exec == nil {
		return nil, false
	}
	return cloneExecution(exec), true
}

func (c *executionCache) setTerminalExecution(exec *Execution) {
	if exec == nil || exec.ID == "" {
		return
	}
	c.terminals.Set(exec.ID, cloneExecution(exec))
}

func (c *executionCache) invalidateTerminalExecution(execID string) {
	if execID != "" {
		c.terminals.Invalidate(execID)
	}
}

func (c *executionCache) flush() {
	c.records.InvalidateAll()
	c.flowTopos.InvalidateAll()
	c.terminals.InvalidateAll()
}

func toTopoNodeMeta(nodes []converter.FlowNode, edges []converter.FlowEdge) []topoNodeMeta {
	predsByTarget := make(map[string][]string, len(nodes))
	for _, edge := range edges {
		if edge.Source != "" && edge.Target != "" {
			predsByTarget[edge.Target] = append(predsByTarget[edge.Target], edge.Source)
		}
	}
	meta := make([]topoNodeMeta, len(nodes))
	for i, n := range nodes {
		meta[i] = topoNodeMeta{
			ID:         n.ID,
			Name:       n.Name,
			Type:       n.Type,
			Protocol:   n.Protocol,
			Weight:     n.ProgressWeight,
			PreNodeIDs: predsByTarget[n.ID],
		}
	}
	return meta
}

func cloneExecution(e *Execution) *Execution {
	if e == nil {
		return nil
	}
	cp := *e
	if len(e.Nodes) > 0 {
		cp.Nodes = make([]NodeStatus, len(e.Nodes))
		copy(cp.Nodes, e.Nodes)
	}
	return &cp
}

// InvalidateFlowTopoCache evicts cached parsed/sorted flow nodes after a flow update or deletion.
func InvalidateFlowTopoCache(flowID string) {
	defaultExecCache.invalidateFlowTopo(flowID)
}

// ResetExecutionCaches clears all execution query caches (intended for tests).
func ResetExecutionCaches() {
	defaultExecCache.flush()
}

type flightCall[T any] struct {
	done chan struct{}
	val  T
	err  error
}

// singleFlight coalesces concurrent duplicate lookups by key into one backend call.
// Waiters respect their own ctx cancellation, and a single caller canceling does not abort shared work.
type singleFlight[T any] struct {
	mu    sync.Mutex
	calls map[string]*flightCall[T]
}

func (g *singleFlight[T]) Do(ctx context.Context, key string, fn func(ctx context.Context) (T, error)) (T, error) {
	var zero T
	if err := ctx.Err(); err != nil {
		return zero, err
	}

	g.mu.Lock()
	if g.calls == nil {
		g.calls = make(map[string]*flightCall[T])
	}
	if c, ok := g.calls[key]; ok {
		g.mu.Unlock()
		select {
		case <-c.done:
			return c.val, c.err
		case <-ctx.Done():
			return zero, ctx.Err()
		}
	}

	c := &flightCall[T]{done: make(chan struct{})}
	g.calls[key] = c
	g.mu.Unlock()

	safego.Go(func() {
		loadCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), singleFlightLoadTimeout)
		defer cancel()
		defer func() {
			if r := recover(); r != nil {
				c.err = fmt.Errorf("singleflight panic: %v", r)
			}
			g.mu.Lock()
			delete(g.calls, key)
			g.mu.Unlock()
			close(c.done)
		}()
		c.val, c.err = fn(loadCtx)
	})

	select {
	case <-c.done:
		return c.val, c.err
	case <-ctx.Done():
		return zero, ctx.Err()
	}
}
