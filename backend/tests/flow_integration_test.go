package tests

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/caiflower/common-tools/web/common/e"
	pb "github.com/caiflower/dagflow/api/proto/dagflow"
	"github.com/caiflower/dagflow/internal/converter"
	"github.com/caiflower/dagflow/internal/service"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func sampleLinearNodes(t *testing.T) ([]converter.FlowNode, []converter.FlowEdge) {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/step1":
			_, _ = w.Write([]byte(`{"output":"step1"}`))
		case "/step2":
			_, _ = w.Write([]byte(`{"output":"step2"}`))
		default:
			_, _ = w.Write([]byte(`{"output":"ok"}`))
		}
	}))
	t.Cleanup(srv.Close)

	nodes := []converter.FlowNode{
		{ID: "start", Name: "Start", Type: "start"},
		{ID: "n1", Name: "Step 1", Type: "task", Protocol: "http", Config: map[string]any{"url": srv.URL + "/step1", "method": "POST"}},
		{ID: "n2", Name: "Step 2", Type: "task", Protocol: "http", Config: map[string]any{"url": srv.URL + "/step2", "method": "POST"}},
		{ID: "end", Name: "End", Type: "end"},
	}
	edges := []converter.FlowEdge{
		{ID: "e1", Source: "start", Target: "n1"},
		{ID: "e2", Source: "n1", Target: "n2"},
		{ID: "e3", Source: "n2", Target: "end"},
	}
	return nodes, edges
}

// TestFlowCRUDAndPagination verifies Create, Get, List, Update, and soft Delete against SQLite.
func TestFlowCRUDAndPagination(t *testing.T) {
	resetTestState(t)
	ctx := context.Background()

	nodes, edges := sampleLinearNodes(t)

	f1, err := env.flowSvc.Create(ctx, &service.CreateFlowReq{
		Name:        "alpha-flow",
		Description: "first flow",
		Nodes:       nodes,
		Edges:       edges,
	})
	require.NoError(t, err)
	assert.NotEmpty(t, f1.ID)
	assert.Equal(t, 1, f1.Version)

	f2, err := env.flowSvc.Create(ctx, &service.CreateFlowReq{
		Name:        "beta-flow",
		Description: "second flow",
		Nodes:       nodes,
		Edges:       edges,
	})
	require.NoError(t, err)

	got, err := env.flowSvc.Get(ctx, f1.ID)
	require.NoError(t, err)
	assert.Equal(t, "alpha-flow", got.Name)

	all, total, err := env.flowSvc.List(ctx, &service.ListFlowReq{Page: 1, PageSize: 10})
	require.NoError(t, err)
	assert.Equal(t, 2, total)
	assert.Len(t, all, 2)

	filtered, filteredTotal, err := env.flowSvc.List(ctx, &service.ListFlowReq{Page: 1, PageSize: 10, Name: "beta"})
	require.NoError(t, err)
	assert.Equal(t, 1, filteredTotal)
	require.Len(t, filtered, 1)
	assert.Equal(t, f2.ID, filtered[0].ID)

	updated, err := env.flowSvc.Update(ctx, &service.UpdateFlowReq{
		ID:          f1.ID,
		Name:        "alpha-renamed",
		Description: "updated description",
	})
	require.NoError(t, err)
	assert.Equal(t, "alpha-renamed", updated.Name)
	assert.Equal(t, 2, updated.Version)

	require.NoError(t, env.flowSvc.Delete(ctx, f1.ID))

	remaining, remTotal, err := env.flowSvc.List(ctx, &service.ListFlowReq{Page: 1, PageSize: 10})
	require.NoError(t, err)
	assert.Equal(t, 1, remTotal)
	require.Len(t, remaining, 1)
	assert.Equal(t, f2.ID, remaining[0].ID)
}

// TestFlowPartialUpdateValidation verifies partial Nodes/Edges updates validate merged DAGs.
func TestFlowPartialUpdateValidation(t *testing.T) {
	resetTestState(t)
	ctx := context.Background()

	nodes, edges := sampleLinearNodes(t)
	created, err := env.flowSvc.Create(ctx, &service.CreateFlowReq{
		Name:  "partial-update-flow",
		Nodes: nodes,
		Edges: edges,
	})
	require.NoError(t, err)

	// Partial update with edges referencing a non-existent node must be rejected.
	_, err = env.flowSvc.Update(ctx, &service.UpdateFlowReq{
		ID: created.ID,
		Edges: []converter.FlowEdge{
			{ID: "e1", Source: "start", Target: "missing-node"},
		},
	})
	require.Error(t, err)
	var apiErr e.ApiError
	require.ErrorAs(t, err, &apiErr)
	assert.Equal(t, e.InvalidArgument.Type, apiErr.GetType())

	// Partial update with nodes omitting a node referenced by existing edges must be rejected.
	_, err = env.flowSvc.Update(ctx, &service.UpdateFlowReq{
		ID: created.ID,
		Nodes: []converter.FlowNode{
			{ID: "start", Name: "Start", Type: "start"},
			{ID: "n1", Name: "Step 1", Type: "task", Protocol: "http", Config: map[string]any{"url": "http://example.com/step1"}},
			{ID: "end", Name: "End", Type: "end"},
		},
	})
	require.Error(t, err)
	require.ErrorAs(t, err, &apiErr)
	assert.Equal(t, e.InvalidArgument.Type, apiErr.GetType())

	// DB state must remain intact at version 1.
	got, err := env.flowSvc.Get(ctx, created.ID)
	require.NoError(t, err)
	assert.Equal(t, 1, got.Version)
}

// TestFlowGrpcServiceEndToEnd verifies gRPC FlowService handler end-to-end against SQLite.
func TestFlowGrpcServiceEndToEnd(t *testing.T) {
	resetTestState(t)
	ctx := context.Background()

	createResp, err := env.flowGrpcSvc.Create(ctx, &pb.CreateFlowRequest{
		Name:        "grpc-flow",
		Description: "created via grpc service",
		Nodes: []*pb.FlowNode{
			{Id: "start", Name: "Start", Type: "start"},
			{Id: "step1", Name: "Step 1", Type: "task", Protocol: "http", ConfigJson: `{"url":"http://example.com/step1"}`},
			{Id: "end", Name: "End", Type: "end"},
		},
		Edges: []*pb.FlowEdge{
			{Id: "e1", Source: "start", Target: "step1"},
			{Id: "e2", Source: "step1", Target: "end"},
		},
	})
	require.NoError(t, err)
	require.NotNil(t, createResp.Flow)
	flowID := createResp.Flow.Id

	getResp, err := env.flowGrpcSvc.Get(ctx, &pb.GetFlowRequest{Id: flowID})
	require.NoError(t, err)
	assert.Equal(t, "grpc-flow", getResp.Flow.Name)

	listResp, err := env.flowGrpcSvc.List(ctx, &pb.ListFlowRequest{Page: 1, PageSize: 10})
	require.NoError(t, err)
	assert.Equal(t, int32(1), listResp.Total)

	valResp, err := env.flowGrpcSvc.Validate(ctx, &pb.ValidateFlowRequest{
		Nodes: []*pb.FlowNode{
			{Id: "start", Name: "Start", Type: "start"},
			{Id: "end", Name: "End", Type: "end"},
		},
		Edges: []*pb.FlowEdge{
			{Id: "e1", Source: "start", Target: "end"},
		},
	})
	require.NoError(t, err)
	assert.True(t, valResp.Valid)

	delResp, err := env.flowGrpcSvc.Delete(ctx, &pb.DeleteFlowRequest{Id: flowID})
	require.NoError(t, err)
	assert.Equal(t, "ok", delResp.Status)
}
