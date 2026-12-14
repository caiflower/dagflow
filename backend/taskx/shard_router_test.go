package taskx

import (
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/caiflower/common-tools/cluster"
	"github.com/stretchr/testify/assert"
)

type mockRouterCluster struct {
	cluster.ICluster
	mu     sync.RWMutex
	myName string
	leader string
	alive  []string
	lost   []string
}

func (m *mockRouterCluster) GetMyName() string {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.myName
}

func (m *mockRouterCluster) GetLeaderName() string {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.leader
}

func (m *mockRouterCluster) IsLeader() bool {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.myName == m.leader
}

func (m *mockRouterCluster) GetAliveNodeNames() []string {
	m.mu.RLock()
	defer m.mu.RUnlock()
	res := make([]string, len(m.alive))
	copy(res, m.alive)
	return res
}

func (m *mockRouterCluster) GetLostNodeNames() []string {
	m.mu.RLock()
	defer m.mu.RUnlock()
	res := make([]string, len(m.lost))
	copy(res, m.lost)
	return res
}

func (m *mockRouterCluster) setLost(nodes []string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.lost = append([]string(nil), nodes...)
}

func (m *mockRouterCluster) setAlive(nodes []string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.alive = append([]string(nil), nodes...)
}

// TestShardRouter_DeterminismAndOrderIndependence verifies shard ownership is identical regardless of alive-node slice order.
func TestShardRouter_DeterminismAndOrderIndependence(t *testing.T) {
	c1 := &mockRouterCluster{myName: "node-a", leader: "node-a", alive: []string{"node-a", "node-b", "node-c"}}
	c2 := &mockRouterCluster{myName: "node-b", leader: "node-a", alive: []string{"node-c", "node-a", "node-b"}}

	r1 := newShardRouter(DispatchModeSharded, DefaultShardCount, c1)
	r2 := newShardRouter(DispatchModeSharded, DefaultShardCount, c2)

	for s := int32(0); s < DefaultShardCount; s++ {
		assert.Equal(t, r1.Owner(s), r2.Owner(s), "shard %d owner mismatch", s)
	}
}

// TestShardRouter_UniformDistribution verifies shards are balanced across cluster nodes.
func TestShardRouter_UniformDistribution(t *testing.T) {
	nodes := []string{"node-1", "node-2", "node-3", "node-4"}
	c := &mockRouterCluster{myName: "node-1", leader: "node-1", alive: nodes}
	r := newShardRouter(DispatchModeSharded, DefaultShardCount, c)

	counts := make(map[string]int, len(nodes))
	for s := int32(0); s < DefaultShardCount; s++ {
		counts[r.Owner(s)]++
	}

	expected := DefaultShardCount / len(nodes)
	for _, n := range nodes {
		// Allow +-35% variance for 256 shards across 4 nodes.
		assert.Greater(t, counts[n], int(float64(expected)*0.65), "node %s has too few shards: %d", n, counts[n])
		assert.Less(t, counts[n], int(float64(expected)*1.35), "node %s has too many shards: %d", n, counts[n])
	}
}

// TestShardRouter_MinimalRebalanceOnNodeChange verifies adding or removing 1 of 4 nodes moves roughly 1/4 of shards.
func TestShardRouter_MinimalRebalanceOnNodeChange(t *testing.T) {
	c := &mockRouterCluster{myName: "node-1", leader: "node-1", alive: []string{"node-1", "node-2", "node-3"}}
	r := newShardRouter(DispatchModeSharded, DefaultShardCount, c)

	before := make([]string, DefaultShardCount)
	for s := int32(0); s < DefaultShardCount; s++ {
		before[s] = r.Owner(s)
	}

	c.setAlive([]string{"node-1", "node-2", "node-3", "node-4"})
	moved := 0
	for s := int32(0); s < DefaultShardCount; s++ {
		if r.Owner(s) != before[s] {
			moved++
		}
	}

	ratio := float64(moved) / float64(DefaultShardCount)
	assert.Greater(t, ratio, 0.15, "expected ~25%% shards moved, got %.2f%%", ratio*100)
	assert.Less(t, ratio, 0.35, "expected ~25%% shards moved, got %.2f%%", ratio*100)
}

// TestShardRouter_MasterMode verifies master mode routes all shards to leader and disables local shard partitioning.
func TestShardRouter_MasterMode(t *testing.T) {
	cFollower := &mockRouterCluster{myName: "node-2", leader: "node-1", alive: []string{"node-1", "node-2"}}
	rFollower := newShardRouter(DispatchModeMaster, DefaultShardCount, cFollower)

	assert.False(t, rFollower.IsSharded())
	assert.Equal(t, "node-1", rFollower.Owner(42))
	assert.False(t, rFollower.IsOwner(42))
	shards, changed := rFollower.LocalShards()
	assert.Nil(t, shards)
	assert.False(t, changed)

	cLeader := &mockRouterCluster{myName: "node-1", leader: "node-1", alive: []string{"node-1", "node-2"}}
	rLeader := newShardRouter(DispatchModeMaster, DefaultShardCount, cLeader)
	assert.True(t, rLeader.IsOwner(42))
}

// TestShardRouter_TopologyChangeFlag verifies LocalShards reports changed=true only when alive nodes change.
func TestShardRouter_TopologyChangeFlag(t *testing.T) {
	c := &mockRouterCluster{myName: "node-1", leader: "node-1", alive: []string{"node-1", "node-2"}}
	r := newShardRouter(DispatchModeSharded, 64, c)

	shards1, changed1 := r.LocalShards()
	assert.True(t, changed1)
	assert.NotEmpty(t, shards1)

	shards2, changed2 := r.LocalShards()
	assert.False(t, changed2)
	assert.Equal(t, shards1, shards2)

	c.setAlive([]string{"node-1", "node-2", "node-3"})
	shards3, changed3 := r.LocalShards()
	assert.True(t, changed3)
	assert.NotEmpty(t, shards3)
	assert.Less(t, len(shards3), len(shards1))
}

// TestComputeShardID_Range verifies ComputeShardID stays in [0, shardCount).
func TestComputeShardID_Range(t *testing.T) {
	for i := 0; i < 500; i++ {
		id := fmt.Sprintf("t_%d", i)
		s := ComputeShardID(id, DefaultShardCount)
		assert.GreaterOrEqual(t, s, int32(0))
		assert.Less(t, s, int32(DefaultShardCount))
	}
}

// TestShardRouter_AuthoritativeViewAndLeaderValidation verifies leader check, local lost filtering, TTL fallback, and bounds safety.
func TestShardRouter_AuthoritativeViewAndLeaderValidation(t *testing.T) {
	c := &mockRouterCluster{
		myName: "node-2",
		leader: "node-1",
		alive:  []string{"node-1", "node-2", "node-3"},
	}
	r := newShardRouter(DispatchModeSharded, 32, c)

	// Stale leader broadcast must be rejected.
	changed := r.UpdateAuthoritativeAliveNodes("old-leader", []string{"node-1", "node-2"})
	assert.False(t, changed)
	assert.Len(t, r.effectiveAliveNodes(), 3)

	// Current leader broadcast is accepted.
	changed = r.UpdateAuthoritativeAliveNodes("node-1", []string{"node-1", "node-2"})
	assert.True(t, changed)
	assert.Equal(t, []string{"node-1", "node-2"}, r.effectiveAliveNodes())

	// Locally detected lost node is immediately excluded even within TTL.
	c.setLost([]string{"node-1"})
	assert.Equal(t, []string{"node-2"}, r.effectiveAliveNodes())
	c.setLost(nil)

	// Expired override falls back to local cluster view.
	r.mu.Lock()
	r.overrideAt = time.Now().Add(-authoritativeAliveTTL - time.Second)
	r.mu.Unlock()
	assert.Len(t, r.effectiveAliveNodes(), 3)

	// Out-of-range shard IDs safely clamp to shard 0.
	assert.Equal(t, r.Owner(0), r.Owner(-1))
	assert.Equal(t, r.Owner(0), r.Owner(9999))

	// ClearAuthoritativeAliveNodes resets override.
	r.UpdateAuthoritativeAliveNodes("node-1", []string{"node-1", "node-2"})
	r.ClearAuthoritativeAliveNodes()
	assert.Len(t, r.effectiveAliveNodes(), 3)
}

// TestRotateShards verifies shard rotation prevents starvation.
func TestRotateShards(t *testing.T) {
	in := []int32{0, 1, 2, 3}
	assert.Equal(t, []int32{0, 1, 2, 3}, rotateShards(in, 0))
	assert.Equal(t, []int32{1, 2, 3, 0}, rotateShards(in, 1))
	assert.Equal(t, []int32{2, 3, 0, 1}, rotateShards(in, 6))
}
