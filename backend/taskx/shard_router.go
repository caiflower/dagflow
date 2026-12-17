package taskx

import (
	"crypto/sha256"
	"encoding/binary"
	"hash/fnv"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/caiflower/common-tools/cluster"
)

const (
	DispatchModeMaster    = "master"
	DispatchModeSharded   = "sharded"
	DefaultShardCount     = 256
	MaxShardCount         = 4096
	DefaultDispatchWorker = 16
	MaxDispatchWorker     = 256
	DefaultScanBatchLimit = 1000
	MaxScanBatchLimit     = 50000

	authoritativeAliveTTL = 10 * time.Second
)

// ComputeShardID deterministically maps a task ID to a logical shard in [0, shardCount).
func ComputeShardID(taskID string, shardCount int) int32 {
	if shardCount <= 1 {
		return 0
	}
	h := fnv.New32a()
	_, _ = h.Write([]byte(taskID))
	return int32(h.Sum32() % uint32(shardCount))
}

// ComputeBucket deterministically maps a task ID to a local dispatch worker bucket.
func ComputeBucket(taskID string, workerCount int) int {
	if workerCount <= 1 {
		return 0
	}
	h := fnv.New32a()
	_, _ = h.Write([]byte(taskID))
	return int(h.Sum32() % uint32(workerCount))
}

// shardRouter maps logical shards to cluster nodes using Rendezvous Hashing.
type shardRouter struct {
	mode       string
	shardCount int

	mu             sync.RWMutex
	cluster        cluster.ICluster
	cachedNodesKey string
	owners         []string
	localShards    []int32
	overrideAlive  []string
	overrideAt     time.Time
	topologyEpoch  atomic.Uint64
}

func newShardRouter(mode string, shardCount int, c cluster.ICluster) *shardRouter {
	if mode == "" {
		mode = DispatchModeMaster
	}
	if shardCount <= 0 {
		shardCount = DefaultShardCount
	}
	return &shardRouter{
		mode:       mode,
		shardCount: shardCount,
		cluster:    c,
	}
}

func (r *shardRouter) setCluster(c cluster.ICluster) {
	if c == nil {
		return
	}
	if r.getCluster() != nil {
		return
	}
	r.mu.Lock()
	if r.cluster == nil {
		r.cluster = c
	}
	r.mu.Unlock()
}

func (r *shardRouter) getCluster() cluster.ICluster {
	r.mu.RLock()
	c := r.cluster
	r.mu.RUnlock()
	return c
}

func (r *shardRouter) Mode() string {
	return r.mode
}

func (r *shardRouter) ShardCount() int {
	return r.shardCount
}

func (r *shardRouter) IsSharded() bool {
	return r.mode == DispatchModeSharded
}

func (r *shardRouter) ShardIDForTask(taskID string) int32 {
	return ComputeShardID(taskID, r.shardCount)
}

// TopologyEpoch returns a monotonically increasing counter bumped on every cluster membership change.
func (r *shardRouter) TopologyEpoch() uint64 {
	return r.topologyEpoch.Load()
}

// UpdateAuthoritativeAliveNodes applies the current leader's membership view and returns whether topology changed.
func (r *shardRouter) UpdateAuthoritativeAliveNodes(leaderName string, nodes []string) bool {
	c := r.getCluster()
	if c == nil || !r.IsSharded() || len(nodes) == 0 {
		return false
	}
	if leaderName != "" {
		currentLeader := c.GetLeaderName()
		if currentLeader != "" && leaderName != currentLeader {
			return false
		}
	}
	copied := make([]string, len(nodes))
	copy(copied, nodes)
	r.mu.Lock()
	r.overrideAlive = copied
	r.overrideAt = time.Now()
	r.mu.Unlock()
	return r.refreshIfNeeded()
}

// ClearAuthoritativeAliveNodes clears the cached leader membership override.
func (r *shardRouter) ClearAuthoritativeAliveNodes() {
	r.mu.Lock()
	r.overrideAlive = nil
	r.overrideAt = time.Time{}
	r.mu.Unlock()
}

func (r *shardRouter) effectiveAliveNodes() []string {
	c := r.getCluster()
	if c == nil {
		return nil
	}
	if c.IsLeader() {
		return c.GetAliveNodeNames()
	}

	var base []string
	r.mu.RLock()
	if len(r.overrideAlive) > 0 && time.Since(r.overrideAt) < authoritativeAliveTTL {
		base = make([]string, len(r.overrideAlive))
		copy(base, r.overrideAlive)
	}
	r.mu.RUnlock()

	if len(base) == 0 {
		return c.GetAliveNodeNames()
	}

	// Exclude nodes already marked lost locally so followers react immediately to local failure detection.
	lost := c.GetLostNodeNames()
	if len(lost) == 0 {
		return base
	}
	lostSet := make(map[string]struct{}, len(lost))
	for _, n := range lost {
		lostSet[n] = struct{}{}
	}
	filtered := make([]string, 0, len(base))
	for _, n := range base {
		if _, isLost := lostSet[n]; !isLost {
			filtered = append(filtered, n)
		}
	}
	return filtered
}

func (r *shardRouter) Owner(shardID int32) string {
	c := r.getCluster()
	if c == nil {
		return ""
	}
	if !r.IsSharded() {
		return c.GetLeaderName()
	}
	r.refreshIfNeeded()
	r.mu.RLock()
	defer r.mu.RUnlock()
	if len(r.owners) == 0 {
		return ""
	}
	idx := int(shardID)
	if idx < 0 || idx >= len(r.owners) {
		idx = 0
	}
	return r.owners[idx]
}

func (r *shardRouter) OwnerByTaskID(taskID string) string {
	return r.Owner(r.ShardIDForTask(taskID))
}

func (r *shardRouter) IsOwner(shardID int32) bool {
	c := r.getCluster()
	if c == nil {
		return false
	}
	if !r.IsSharded() {
		return c.IsLeader()
	}
	owner := r.Owner(shardID)
	return owner != "" && owner == c.GetMyName()
}

// LocalShards returns a copy of shards owned by the local node and whether the cluster topology changed.
func (r *shardRouter) LocalShards() ([]int32, bool) {
	c := r.getCluster()
	if c == nil || !r.IsSharded() {
		return nil, false
	}
	changed := r.refreshIfNeeded()
	r.mu.RLock()
	defer r.mu.RUnlock()
	if len(r.localShards) == 0 {
		return nil, changed
	}
	res := make([]int32, len(r.localShards))
	copy(res, r.localShards)
	return res, changed
}

func (r *shardRouter) refreshIfNeeded() bool {
	c := r.getCluster()
	if c == nil {
		return false
	}
	alive := r.effectiveAliveNodes()
	sorted := make([]string, len(alive))
	copy(sorted, alive)
	sort.Strings(sorted)
	key := strings.Join(sorted, "\x00")

	r.mu.RLock()
	if r.cachedNodesKey == key && (len(r.owners) == r.shardCount || len(sorted) == 0) {
		r.mu.RUnlock()
		return false
	}
	r.mu.RUnlock()

	r.mu.Lock()
	defer r.mu.Unlock()
	if r.cachedNodesKey == key && (len(r.owners) == r.shardCount || len(sorted) == 0) {
		return false
	}

	r.cachedNodesKey = key
	if len(sorted) == 0 {
		r.owners = nil
		r.localShards = nil
		return true
	}

	myName := c.GetMyName()
	owners := make([]string, r.shardCount)
	local := make([]int32, 0, r.shardCount/len(sorted)+1)

	for s := 0; s < r.shardCount; s++ {
		owner := pickRendezvousOwner(int32(s), sorted)
		owners[s] = owner
		if owner == myName {
			local = append(local, int32(s))
		}
	}

	r.owners = owners
	r.localShards = local
	r.topologyEpoch.Add(1)
	return true
}

func pickRendezvousOwner(shardID int32, sortedNodes []string) string {
	var bestNode string
	var bestScore uint64
	for i, node := range sortedNodes {
		score := rendezvousScore(shardID, node)
		if i == 0 || score > bestScore {
			bestScore = score
			bestNode = node
		}
	}
	return bestNode
}

func rendezvousScore(shardID int32, nodeName string) uint64 {
	buf := make([]byte, 5+len(nodeName))
	binary.LittleEndian.PutUint32(buf[:4], uint32(shardID))
	buf[4] = 0xff
	copy(buf[5:], nodeName)
	sum := sha256.Sum256(buf)
	return binary.LittleEndian.Uint64(sum[:8])
}
