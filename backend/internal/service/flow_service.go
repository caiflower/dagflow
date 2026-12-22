package service

import (
	"context"
	"fmt"
	"time"

	"github.com/caiflower/common-tools/web/common/e"
	"github.com/caiflower/dagflow/internal/auth"
	"github.com/caiflower/dagflow/internal/dao"
	"github.com/caiflower/dagflow/internal/dao/model"

	"github.com/caiflower/common-tools/pkg/basic"
	"github.com/caiflower/common-tools/pkg/bean"
	"github.com/caiflower/common-tools/pkg/tools"

	"github.com/caiflower/dagflow/internal/converter"
	"github.com/caiflower/dagflow/internal/provider"
	"github.com/caiflower/dagflow/taskx"
)

// FlowService Flow 业务逻辑层
type FlowService struct {
	FlowDAO *dao.FlowDAO `autowired:""`
}

// CreateFlowReq 创建 Flow 请求
type CreateFlowReq struct {
	Name        string               `json:"name" verf:"required"`
	Description string               `json:"description"`
	Nodes       []converter.FlowNode `json:"nodes" verf:"required"`
	Edges       []converter.FlowEdge `json:"edges"`
}

// UpdateFlowReq 更新 Flow 请求
type UpdateFlowReq struct {
	ID          string               `json:"id" verf:"required"`
	Name        string               `json:"name"`
	Description string               `json:"description"`
	Nodes       []converter.FlowNode `json:"nodes"`
	Edges       []converter.FlowEdge `json:"edges"`
}

// ListFlowReq 查询 Flow 列表请求
type ListFlowReq struct {
	Page     int    `json:"page"`
	PageSize int    `json:"pageSize"`
	Name     string `json:"name"`
}

// Create creates a new flow scoped to the caller's active group.
func (s *FlowService) Create(ctx context.Context, req *CreateFlowReq) (*model.Flow, error) {
	if err := converter.ValidateFlow(req.Nodes, req.Edges); err != nil {
		return nil, e.NewApiError(e.InvalidArgument, err.Error(), err)
	}

	p := auth.PrincipalFromContext(ctx)
	groupID := p.EffectiveGroupID()
	if groupID == "" || !p.CanAccessGroup(groupID) {
		return nil, e.NewApiError(e.Forbidden, "no accessible group to create flow", nil)
	}
	createdBy := ""
	if p != nil {
		createdBy = p.UserID
	}

	sanitizedNodes := sanitizeFlowNodes(req.Nodes)
	flow := &model.Flow{
		ID:          tools.GenerateId("f"),
		GroupID:     groupID,
		Name:        req.Name,
		Description: req.Description,
		NodesJSON:   converter.NodesToJSON(sanitizedNodes),
		EdgesJSON:   converter.EdgesToJSON(req.Edges),
		Version:     1,
		Status:      1,
		CreatedBy:   createdBy,
		CreateTime:  basic.NewFromTime(time.Now()),
		UpdateTime:  basic.NewFromTime(time.Now()),
	}

	if _, err := s.FlowDAO.Insert(ctx, flow); err != nil {
		return nil, fmt.Errorf("insert flow: %w", err)
	}
	// Register providers for all nodes so other instances can resolve them
	provider.RegisterFlowProviders(flow)
	return flow, nil
}

// Get retrieves a single flow if permitted by the caller's group scope.
func (s *FlowService) Get(ctx context.Context, id string) (*model.Flow, error) {
	flow, err := s.FlowDAO.GetByID(ctx, id)
	if err != nil {
		return nil, e.NewApiError(e.NotFound, fmt.Sprintf("flow %s not found", id), err)
	}
	if !auth.PrincipalFromContext(ctx).CanAccessGroup(flow.GroupID) {
		return nil, e.NewApiError(e.Forbidden, fmt.Sprintf("access denied to flow %s", id), nil)
	}
	return flow, nil
}

// List retrieves flows filtered by the caller's accessible groups.
func (s *FlowService) List(ctx context.Context, req *ListFlowReq) ([]model.Flow, int, error) {
	groupIDs := auth.PrincipalFromContext(ctx).FilterGroupIDs()
	if groupIDs != nil && len(groupIDs) == 0 {
		return []model.Flow{}, 0, nil
	}
	filter := &model.FlowFilter{
		Page:     req.Page,
		PageSize: req.PageSize,
		Name:     req.Name,
		GroupIDs: groupIDs,
	}
	return s.FlowDAO.List(ctx, filter)
}

// Update updates a flow if permitted by the caller's group scope.
func (s *FlowService) Update(ctx context.Context, req *UpdateFlowReq) (*model.Flow, error) {
	existing, err := s.FlowDAO.GetByID(ctx, req.ID)
	if err != nil {
		return nil, e.NewApiError(e.NotFound, fmt.Sprintf("flow %s not found", req.ID), err)
	}
	if !auth.PrincipalFromContext(ctx).CanAccessGroup(existing.GroupID) {
		return nil, e.NewApiError(e.Forbidden, fmt.Sprintf("access denied to flow %s", req.ID), nil)
	}

	if req.Name != "" {
		existing.Name = req.Name
	}
	if req.Description != "" {
		existing.Description = req.Description
	}
	if req.Nodes != nil || req.Edges != nil {
		nodes, edges, err := mergeFlowGraph(existing, req.Nodes, req.Edges)
		if err != nil {
			return nil, e.NewApiError(e.InvalidArgument, err.Error(), err)
		}
		if err := converter.ValidateFlow(nodes, edges); err != nil {
			return nil, e.NewApiError(e.InvalidArgument, err.Error(), err)
		}
		if req.Nodes != nil {
			existing.NodesJSON = converter.NodesToJSON(sanitizeFlowNodes(req.Nodes))
		}
		if req.Edges != nil {
			existing.EdgesJSON = converter.EdgesToJSON(req.Edges)
		}
	}
	existing.Version++
	existing.UpdateTime = basic.NewFromTime(time.Now())

	if err := s.FlowDAO.Update(ctx, existing); err != nil {
		return nil, fmt.Errorf("update flow: %w", err)
	}
	taskx.ClearProviders(existing.ID)
	provider.RegisterFlowProviders(existing)
	InvalidateFlowTopoCache(existing.ID)
	return existing, nil
}

// Delete soft-deletes a flow if permitted by the caller's group scope.
func (s *FlowService) Delete(ctx context.Context, id string) error {
	flow, err := s.FlowDAO.GetByID(ctx, id)
	if err != nil {
		return e.NewApiError(e.NotFound, fmt.Sprintf("flow %s not found", id), err)
	}
	if !auth.PrincipalFromContext(ctx).CanAccessGroup(flow.GroupID) {
		return e.NewApiError(e.Forbidden, fmt.Sprintf("access denied to flow %s", id), nil)
	}
	if err := s.FlowDAO.Delete(ctx, id); err != nil {
		return err
	}
	taskx.ClearProviders(flow.ID)
	InvalidateFlowTopoCache(flow.ID)
	return nil
}

// ValidateReq 校验 Flow 请求
type ValidateReq struct {
	Nodes []converter.FlowNode `json:"nodes" verf:"required"`
	Edges []converter.FlowEdge `json:"edges"`
}

// Validate 校验 Flow 定义
func (s *FlowService) Validate(ctx context.Context, req *ValidateReq) (interface{}, error) {
	err := converter.ValidateFlow(req.Nodes, req.Edges)
	if err != nil {
		return map[string]interface{}{"valid": false, "error": err.Error()}, nil
	}
	return map[string]interface{}{"valid": true}, nil
}

// Init 注册 FlowService bean
func Init() {
	bean.AddBean(&FlowService{})
}

func mergeFlowGraph(existing *model.Flow, newNodes []converter.FlowNode, newEdges []converter.FlowEdge) ([]converter.FlowNode, []converter.FlowEdge, error) {
	if newNodes != nil && newEdges != nil {
		return newNodes, newEdges, nil
	}
	existingNodes, existingEdges, err := converter.ParseFlowJSON(existing)
	if err != nil {
		return nil, nil, err
	}
	if newNodes != nil {
		return newNodes, existingEdges, nil
	}
	return existingNodes, newEdges, nil
}

func sanitizeFlowNodes(nodes []converter.FlowNode) []converter.FlowNode {
	if len(nodes) == 0 {
		return nodes
	}
	out := make([]converter.FlowNode, len(nodes))
	for i, n := range nodes {
		if len(n.Config) > 0 {
			cloned := make(map[string]any, len(n.Config))
			for k, v := range n.Config {
				if k == "_groupId" {
					continue
				}
				cloned[k] = v
			}
			n.Config = cloned
		}
		out[i] = n
	}
	return out
}
