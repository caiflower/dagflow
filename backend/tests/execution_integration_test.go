package tests

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/caiflower/common-tools/web/common/e"
	"github.com/caiflower/dagflow/internal/converter"
	"github.com/caiflower/dagflow/internal/service"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestExecutionEndToEndLocalDAG runs a multi-step local DAG through taskx and SQLite.
func TestExecutionEndToEndLocalDAG(t *testing.T) {
	resetTestState(t)
	ctx := context.Background()

	nodes, edges := sampleLinearNodes(t)
	flow, err := env.flowSvc.Create(ctx, &service.CreateFlowReq{
		Name:  "local-dag-flow",
		Nodes: nodes,
		Edges: edges,
	})
	require.NoError(t, err)

	submitted, err := env.execSvc.Run(ctx, &service.RunFlowReq{FlowID: flow.ID})
	require.NoError(t, err)
	assert.Equal(t, "running", submitted.State)
	assert.NotEmpty(t, submitted.TaskID)

	finalExec := waitForExecutionTerminal(t, submitted.ID, 15*time.Second)
	assert.Equal(t, "succeeded", finalExec.State)

	nodeByID := make(map[string]service.NodeStatus, len(finalExec.Nodes))
	for _, n := range finalExec.Nodes {
		nodeByID[n.ID] = n
	}
	assert.Equal(t, "succeeded", nodeByID["start"].State)
	assert.Equal(t, "succeeded", nodeByID["n1"].State)
	assert.Contains(t, nodeByID["n1"].Output, "step1")
	assert.Equal(t, "succeeded", nodeByID["n2"].State)
	assert.Contains(t, nodeByID["n2"].Output, "step2")
	assert.Equal(t, "succeeded", nodeByID["end"].State)

	list, total, err := env.execSvc.ListExecutions(ctx, 1, 10, flow.ID)
	require.NoError(t, err)
	assert.Equal(t, 1, total)
	require.Len(t, list, 1)
	assert.Equal(t, submitted.ID, list[0].ID)
	assert.Equal(t, "succeeded", list[0].State)
}

// TestExecutionHTTPNodeEndToEnd runs a Flow with an HTTP node against an httptest server.
func TestExecutionHTTPNodeEndToEnd(t *testing.T) {
	resetTestState(t)
	ctx := context.Background()

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"greeting":"hello-from-http"}`))
	}))
	defer srv.Close()

	flow, err := env.flowSvc.Create(ctx, &service.CreateFlowReq{
		Name: "http-node-flow",
		Nodes: []converter.FlowNode{
			{ID: "start", Name: "Start", Type: "start"},
			{
				ID:       "http1",
				Name:     "Call HTTP",
				Type:     "task",
				Protocol: "http",
				Config: map[string]any{
					"url":    srv.URL,
					"method": "GET",
				},
			},
			{ID: "end", Name: "End", Type: "end"},
		},
		Edges: []converter.FlowEdge{
			{ID: "e1", Source: "start", Target: "http1"},
			{ID: "e2", Source: "http1", Target: "end"},
		},
	})
	require.NoError(t, err)

	submitted, err := env.execSvc.Run(ctx, &service.RunFlowReq{FlowID: flow.ID})
	require.NoError(t, err)

	finalExec := waitForExecutionTerminal(t, submitted.ID, 15*time.Second)
	assert.Equal(t, "succeeded", finalExec.State)

	var found bool
	for _, n := range finalExec.Nodes {
		if n.ID == "http1" {
			found = true
			assert.Equal(t, "succeeded", n.State)
			assert.Contains(t, n.Output, "hello-from-http")
		}
	}
	assert.True(t, found)
}

// TestExecutionRetryFailedFlow verifies a failed execution can be retried to completion.
func TestExecutionRetryFailedFlow(t *testing.T) {
	resetTestState(t)
	ctx := context.Background()

	var allowPass atomic.Bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !allowPass.Load() {
			http.Error(w, "not ready", http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"status":"ok"}`))
	}))
	defer srv.Close()

	flow, err := env.flowSvc.Create(ctx, &service.CreateFlowReq{
		Name: "retryable-flow",
		Nodes: []converter.FlowNode{
			{ID: "start", Name: "Start", Type: "start"},
			{
				ID:       "flaky",
				Name:     "Flaky Step",
				Type:     "task",
				Protocol: "http",
				Config: map[string]any{
					"url":    srv.URL,
					"method": "POST",
				},
			},
			{ID: "end", Name: "End", Type: "end"},
		},
		Edges: []converter.FlowEdge{
			{ID: "e1", Source: "start", Target: "flaky"},
			{ID: "e2", Source: "flaky", Target: "end"},
		},
	})
	require.NoError(t, err)

	submitted, err := env.execSvc.Run(ctx, &service.RunFlowReq{FlowID: flow.ID})
	require.NoError(t, err)

	failedExec := waitForExecutionTerminal(t, submitted.ID, 15*time.Second)
	assert.Equal(t, "failed", failedExec.State)

	allowPass.Store(true)

	resetCount, err := env.execSvc.Retry(ctx, submitted.ID)
	require.NoError(t, err)
	assert.Equal(t, 1, resetCount)

	retriedExec := waitForExecutionTerminal(t, submitted.ID, 15*time.Second)
	assert.Equal(t, "succeeded", retriedExec.State)
}

// TestExecutionNotFoundErrors verifies GetStatus and Retry return ApiError(NotFound) for unknown IDs.
func TestExecutionNotFoundErrors(t *testing.T) {
	resetTestState(t)
	ctx := context.Background()

	_, err := env.execSvc.GetStatus(ctx, "exec-does-not-exist")
	require.Error(t, err)
	var apiErr e.ApiError
	require.ErrorAs(t, err, &apiErr)
	assert.Equal(t, e.NotFound.Type, apiErr.GetType())

	_, err = env.execSvc.Retry(ctx, "exec-does-not-exist")
	require.Error(t, err)
	require.ErrorAs(t, err, &apiErr)
	assert.Equal(t, e.NotFound.Type, apiErr.GetType())
}
