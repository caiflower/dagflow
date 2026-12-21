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
	"github.com/caiflower/dagflow/internal/auth"
	"github.com/caiflower/dagflow/internal/dao/model"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	defaultKeyPrefixNode = "dagflow:node:"
	defaultKeyPrefixFunc = "dagflow:func:"
	nodeTTL              = 5 * time.Minute
	heartbeatThreshold   = 30 * time.Second
)

type NodeInfo struct {
	NodeID             string           `json:"nodeId"`
	GroupID            string           `json:"groupId"`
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

func normalizeGroupID(groupID string) string {
	g := strings.TrimSpace(groupID)
	if g == "" {
		return model.DefaultGroupID
	}
	return g
}

func (r *NodeRegistry) nodeRedisKey(groupID, nodeID string) string {
	return r.nodeKeyPrefix + normalizeGroupID(groupID) + ":" + nodeID
}

func (r *NodeRegistry) funcRedisKey(groupID, funcName string) string {
	return r.funcKeyPrefix + normalizeGroupID(groupID) + ":" + funcName
}

func (r *NodeRegistry) Register(ctx context.Context, req *pb.RegisterRequest) (*pb.RegisterResponse, error) {
	now := r.timeFunc().Unix()
	p := auth.PrincipalFromContext(ctx)
	groupID := p.EffectiveGroupID()
	if groupID == "" || !p.CanAccessGroup(groupID) {
		return nil, status.Error(codes.PermissionDenied, "no accessible group to register worker")
	}
	groupID = normalizeGroupID(groupID)
	maxConc := req.GetMaxConcurrency()
	if maxConc < 0 {
		maxConc = 0
	}
	info := NodeInfo{
		NodeID:             req.NodeId,
		GroupID:            groupID,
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

	nodeKey := r.nodeRedisKey(groupID, req.NodeId)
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
		funcKey := r.funcRedisKey(groupID, fn)
		if err := r.redis.Cmd().SAdd(ctx, funcKey, req.NodeId).Err(); err != nil {
			return nil, fmt.Errorf("redis sadd func index: %w", err)
		}
	}
	for _, oldFn := range oldFunctions {
		if _, exists := newFuncSet[oldFn]; !exists {
			_ = r.redis.Cmd().SRem(ctx, r.funcRedisKey(groupID, oldFn), req.NodeId).Err()
		}
	}

	return &pb.RegisterResponse{Ok: true}, nil
}

func (r *NodeRegistry) Heartbeat(ctx context.Context, req *pb.HeartbeatRequest) (*pb.HeartbeatResponse, error) {
	p := auth.PrincipalFromContext(ctx)
	groupID := p.EffectiveGroupID()
	if groupID == "" || !p.CanAccessGroup(groupID) {
		return nil, status.Error(codes.PermissionDenied, "no accessible group for worker heartbeat")
	}
	nodeKey := r.nodeRedisKey(groupID, req.NodeId)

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
	p := auth.PrincipalFromContext(ctx)
	groupIDs := p.FilterGroupIDs()
	if groupIDs != nil && len(groupIDs) == 0 {
		return &pb.ListNodesResponse{Items: []*pb.NodeDetail{}, Total: 0}, nil
	}

	patterns := []string{r.nodeKeyPrefix + "*"}
	if len(groupIDs) > 0 {
		patterns = make([]string, 0, len(groupIDs))
		for _, gid := range groupIDs {
			patterns = append(patterns, r.nodeKeyPrefix+normalizeGroupID(gid)+":*")
		}
	}

	var keys []string
	seen := make(map[string]struct{})
	for _, pattern := range patterns {
		var cursor uint64
		for {
			batch, nextCursor, err := r.redis.Cmd().Scan(ctx, cursor, pattern, 100).Result()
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
		if groupIDs != nil && !slices.Contains(groupIDs, normalizeGroupID(info.GroupID)) {
			continue
		}
		items = append(items, toNodeDetail(info, now))
	}

	return &pb.ListNodesResponse{Items: items, Total: int32(len(items))}, nil
}

func (r *NodeRegistry) GetNode(ctx context.Context, req *pb.GetNodeRequest) (*pb.GetNodeResponse, error) {
	p := auth.PrincipalFromContext(ctx)
	groupIDs := p.FilterGroupIDs()
	if groupIDs != nil && len(groupIDs) == 0 {
		return nil, fmt.Errorf("node %q not found", req.NodeId)
	}

	var candidates []string
	if len(groupIDs) > 0 {
		candidates = groupIDs
	} else {
		candidates = []string{p.EffectiveGroupID()}
	}

	for _, gid := range candidates {
		nodeKey := r.nodeRedisKey(gid, req.NodeId)
		data, err := r.redis.Cmd().Get(ctx, nodeKey).Bytes()
		if err != nil {
			if errors.Is(err, redis.Nil) {
				continue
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

	// Super-admin global view fallback: scan across all groups for the requested node ID.
	if groupIDs == nil {
		var cursor uint64
		for {
			batch, nextCursor, err := r.redis.Cmd().Scan(ctx, cursor, r.nodeKeyPrefix+"*:"+req.NodeId, 100).Result()
			if err != nil {
				return nil, fmt.Errorf("redis scan node %q: %w", req.NodeId, err)
			}
			for _, k := range batch {
				data, err := r.redis.Cmd().Get(ctx, k).Bytes()
				if err != nil {
					continue
				}
				var info NodeInfo
				if err := json.Unmarshal(data, &info); err == nil && info.NodeID == req.NodeId {
					return &pb.GetNodeResponse{Node: toNodeDetail(info, r.timeFunc().Unix())}, nil
				}
			}
			cursor = nextCursor
			if cursor == 0 {
				break
			}
		}
	}

	return nil, fmt.Errorf("node %q not found", req.NodeId)
}

// GetNodesForFunc returns online workers providing funcName in the default group.
func (r *NodeRegistry) GetNodesForFunc(ctx context.Context, funcName string) ([]NodeInfo, error) {
	return r.GetNodesForFuncInGroup(ctx, model.DefaultGroupID, funcName)
}

// GetNodesForFuncInGroup returns online workers providing funcName within the specified groupID.
func (r *NodeRegistry) GetNodesForFuncInGroup(ctx context.Context, groupID, funcName string) ([]NodeInfo, error) {
	gid := normalizeGroupID(groupID)
	funcKey := r.funcRedisKey(gid, funcName)
	nodeIDs, err := r.redis.Cmd().SMembers(ctx, funcKey).Result()
	if err != nil {
		return nil, fmt.Errorf("redis smembers func index: %w", err)
	}

	now := r.timeFunc().Unix()
	var nodes []NodeInfo
	for _, nodeID := range nodeIDs {
		nodeKey := r.nodeRedisKey(gid, nodeID)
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
