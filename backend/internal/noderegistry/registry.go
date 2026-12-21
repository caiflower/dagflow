package noderegistry

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/caiflower/common-tools/pkg/json"
	v2 "github.com/caiflower/common-tools/redis/v2"
	"github.com/redis/go-redis/v9"

	pb "github.com/caiflower/dagflow/api/proto/remoteexec"
)

const (
	defaultKeyPrefixNode = "dagflow:node:"
	defaultKeyPrefixFunc = "dagflow:func:"
	nodeTTL              = 5 * time.Minute
	heartbeatThreshold   = 30 * time.Second
)

type NodeInfo struct {
	NodeID             string           `json:"nodeId"`
	Address            string           `json:"address"`
	Functions          []string         `json:"functions"`
	LastHeartbeat      int64            `json:"lastHeartbeat"`
	MaxConcurrency     int32            `json:"maxConcurrency,omitempty"`
	ActiveCount        int32            `json:"activeCount,omitempty"`
	FuncMaxConcurrency map[string]int32 `json:"funcMaxConcurrency,omitempty"`
	FuncActiveCounts   map[string]int32 `json:"funcActiveCounts,omitempty"`
}

type NodeRegistry struct {
	pb.UnimplementedNodeRegistryServer
	redis         v2.RedisClient
	timeFunc      func() time.Time
	nodeKeyPrefix string
	funcKeyPrefix string
}

func normalizeKeyPrefix(prefix, fallback string) string {
	p := strings.Trim(prefix, ":")
	if p == "" {
		return fallback
	}
	return p + ":"
}

func NewNodeRegistry(client v2.RedisClient) *NodeRegistry {
	return NewNodeRegistryWithPrefix(client, "", "")
}

// NewNodeRegistryWithPrefix creates a NodeRegistry with custom Redis key prefixes for node and func keys.
func NewNodeRegistryWithPrefix(client v2.RedisClient, nodePrefix, funcPrefix string) *NodeRegistry {
	return &NodeRegistry{
		redis:         client,
		timeFunc:      time.Now,
		nodeKeyPrefix: normalizeKeyPrefix(nodePrefix, defaultKeyPrefixNode),
		funcKeyPrefix: normalizeKeyPrefix(funcPrefix, defaultKeyPrefixFunc),
	}
}

func (r *NodeRegistry) Register(ctx context.Context, req *pb.RegisterRequest) (*pb.RegisterResponse, error) {
	now := r.timeFunc().Unix()
	maxConc := req.GetMaxConcurrency()
	if maxConc < 0 {
		maxConc = 0
	}
	info := NodeInfo{
		NodeID:             req.NodeId,
		Address:            req.Address,
		Functions:          req.Functions,
		LastHeartbeat:      now,
		MaxConcurrency:     maxConc,
		FuncMaxConcurrency: sanitizePositiveMap(req.GetFuncMaxConcurrency()),
	}
	data, err := json.Marshal(info)
	if err != nil {
		return nil, fmt.Errorf("marshal node info: %w", err)
	}

	nodeKey := r.nodeKeyPrefix + req.NodeId
	var oldFunctions []string
	if prevData, err := r.redis.Cmd().Get(ctx, nodeKey).Bytes(); err == nil {
		var prevInfo NodeInfo
		if err := json.Unmarshal(prevData, &prevInfo); err == nil {
			oldFunctions = prevInfo.Functions
		}
	}

	if err := r.redis.Cmd().Set(ctx, nodeKey, data, nodeTTL).Err(); err != nil {
		return nil, fmt.Errorf("redis set node: %w", err)
	}

	newFuncSet := make(map[string]struct{}, len(req.Functions))
	for _, fn := range req.Functions {
		newFuncSet[fn] = struct{}{}
		funcKey := r.funcKeyPrefix + fn
		if err := r.redis.Cmd().SAdd(ctx, funcKey, req.NodeId).Err(); err != nil {
			return nil, fmt.Errorf("redis sadd func index: %w", err)
		}
	}
	for _, oldFn := range oldFunctions {
		if _, exists := newFuncSet[oldFn]; !exists {
			_ = r.redis.Cmd().SRem(ctx, r.funcKeyPrefix+oldFn, req.NodeId).Err()
		}
	}

	return &pb.RegisterResponse{Ok: true}, nil
}

func (r *NodeRegistry) Heartbeat(ctx context.Context, req *pb.HeartbeatRequest) (*pb.HeartbeatResponse, error) {
	nodeKey := r.nodeKeyPrefix + req.NodeId

	data, err := r.redis.Cmd().Get(ctx, nodeKey).Bytes()
	if err != nil {
		if errors.Is(err, redis.Nil) {
			return &pb.HeartbeatResponse{Ok: false}, fmt.Errorf("node not found: %s", req.NodeId)
		}
		return &pb.HeartbeatResponse{Ok: false}, fmt.Errorf("redis get node %s: %w", req.NodeId, err)
	}

	var info NodeInfo
	if err := json.Unmarshal(data, &info); err != nil {
		return &pb.HeartbeatResponse{Ok: false}, fmt.Errorf("unmarshal node info: %w", err)
	}

	info.LastHeartbeat = r.timeFunc().Unix()
	active := req.GetActiveCount()
	if active < 0 {
		active = 0
	}
	info.ActiveCount = active
	info.FuncActiveCounts = sanitizePositiveMap(req.GetFuncActiveCounts())

	newData, err := json.Marshal(info)
	if err != nil {
		return &pb.HeartbeatResponse{Ok: false}, fmt.Errorf("marshal node info: %w", err)
	}

	if err := r.redis.Cmd().Set(ctx, nodeKey, newData, nodeTTL).Err(); err != nil {
		return &pb.HeartbeatResponse{Ok: false}, fmt.Errorf("redis set heartbeat: %w", err)
	}

	return &pb.HeartbeatResponse{Ok: true}, nil
}

func (r *NodeRegistry) ListNodes(ctx context.Context, _ *pb.ListNodesRequest) (*pb.ListNodesResponse, error) {
	var keys []string
	seen := make(map[string]struct{})
	var cursor uint64
	for {
		batch, nextCursor, err := r.redis.Cmd().Scan(ctx, cursor, r.nodeKeyPrefix+"*", 100).Result()
		if err != nil {
			return nil, fmt.Errorf("redis scan nodes: %w", err)
		}
		for _, k := range batch {
			if _, ok := seen[k]; !ok {
				seen[k] = struct{}{}
				keys = append(keys, k)
			}
		}
		cursor = nextCursor
		if cursor == 0 {
			break
		}
	}

	now := r.timeFunc().Unix()
	var items []*pb.NodeDetail

	for _, key := range keys {
		data, err := r.redis.Cmd().Get(ctx, key).Bytes()
		if err != nil {
			continue
		}
		var info NodeInfo
		if err := json.Unmarshal(data, &info); err != nil {
			continue
		}
		items = append(items, toNodeDetail(info, now))
	}

	return &pb.ListNodesResponse{Items: items, Total: int32(len(items))}, nil
}

func (r *NodeRegistry) GetNode(ctx context.Context, req *pb.GetNodeRequest) (*pb.GetNodeResponse, error) {
	nodeKey := r.nodeKeyPrefix + req.NodeId

	data, err := r.redis.Cmd().Get(ctx, nodeKey).Bytes()
	if err != nil {
		if errors.Is(err, redis.Nil) {
			return nil, fmt.Errorf("node %q not found", req.NodeId)
		}
		return nil, fmt.Errorf("redis get node %q: %w", req.NodeId, err)
	}

	var info NodeInfo
	if err := json.Unmarshal(data, &info); err != nil {
		return nil, fmt.Errorf("unmarshal node info: %w", err)
	}

	return &pb.GetNodeResponse{
		Node: toNodeDetail(info, r.timeFunc().Unix()),
	}, nil
}

func (r *NodeRegistry) GetNodesForFunc(ctx context.Context, funcName string) ([]NodeInfo, error) {
	funcKey := r.funcKeyPrefix + funcName
	nodeIDs, err := r.redis.Cmd().SMembers(ctx, funcKey).Result()
	if err != nil {
		return nil, fmt.Errorf("redis smembers func index: %w", err)
	}

	now := r.timeFunc().Unix()
	var nodes []NodeInfo
	for _, nodeID := range nodeIDs {
		nodeKey := r.nodeKeyPrefix + nodeID
		data, err := r.redis.Cmd().Get(ctx, nodeKey).Bytes()
		if err != nil {
			if errors.Is(err, redis.Nil) {
				_ = r.redis.Cmd().SRem(ctx, funcKey, nodeID).Err()
			}
			continue
		}
		var info NodeInfo
		if err := json.Unmarshal(data, &info); err != nil {
			continue
		}
		if !slices.Contains(info.Functions, funcName) {
			_ = r.redis.Cmd().SRem(ctx, funcKey, nodeID).Err()
			continue
		}
		if isOnline(info.LastHeartbeat, now) {
			nodes = append(nodes, info)
		}
	}
	return nodes, nil
}

func isOnline(lastHeartbeat, now int64) bool {
	return now-lastHeartbeat < int64(heartbeatThreshold.Seconds())
}

func toNodeDetail(info NodeInfo, now int64) *pb.NodeDetail {
	status := "offline"
	if isOnline(info.LastHeartbeat, now) {
		status = "online"
	}
	return &pb.NodeDetail{
		NodeId:             info.NodeID,
		Address:            info.Address,
		Functions:          info.Functions,
		Status:             status,
		LastHeartbeat:      info.LastHeartbeat,
		MaxConcurrency:     info.MaxConcurrency,
		ActiveCount:        info.ActiveCount,
		FuncMaxConcurrency: info.FuncMaxConcurrency,
		FuncActiveCounts:   info.FuncActiveCounts,
	}
}

func sanitizePositiveMap(in map[string]int32) map[string]int32 {
	if len(in) == 0 {
		return nil
	}
	out := make(map[string]int32, len(in))
	for k, v := range in {
		if v > 0 {
			out[k] = v
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}
