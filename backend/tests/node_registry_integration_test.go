package tests

import (
	"context"
	"testing"
	"time"

	"github.com/caiflower/common-tools/pkg/json"
	"github.com/caiflower/dagflow/internal/converter"
	"github.com/caiflower/dagflow/internal/service"
	pb "github.com/caiflower/dagflow/api/proto/remoteexec"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type mockRemoteExecutorServer struct {
	pb.UnimplementedRemoteExecutorServer
}

func (m *mockRemoteExecutorServer) Execute(_ context.Context, req *pb.ExecuteRequest) (*pb.ExecuteResponse, error) {
	out, _ := json.Marshal(map[string]any{
		"handledFunc": req.FuncName,
		"echoInput":   string(req.Input),
	})
	return &pb.ExecuteResponse{Output: out}, nil
}

func (m *mockRemoteExecutorServer) HealthCheck(_ context.Context, _ *pb.HealthRequest) (*pb.HealthResponse, error) {
	return &pb.HealthResponse{Ok: true}, nil
}

// TestRemoteFuncEndToEndWithMiniredisAndSQLite verifies Flow -> taskx -> NodeRegistry(miniredis) -> gRPC RemoteExecutor.
func TestRemoteFuncEndToEndWithMiniredisAndSQLite(t *testing.T) {
	resetTestState(t)
	ctx := context.Background()

	addr := startRemoteExecutorServer(t, &mockRemoteExecutorServer{})

	regResp, err := env.nodeReg.Register(ctx, &pb.RegisterRequest{
		NodeId:    "worker-node-1",
		Address:   addr,
		Functions: []string{"calc.sum"},
	})
	require.NoError(t, err)
	assert.True(t, regResp.Ok)

	flow, err := env.flowSvc.Create(ctx, &service.CreateFlowReq{
		Name: "remote-func-flow",
		Nodes: []converter.FlowNode{
			{ID: "start", Name: "Start", Type: "start"},
			{
				ID:       "rf1",
				Name:     "Remote Calc",
				Type:     "task",
				Protocol: "remoteFunc",
				Config: map[string]any{
					"funcName": "calc.sum",
					"timeout":  float64(5),
				},
			},
			{ID: "end", Name: "End", Type: "end"},
		},
		Edges: []converter.FlowEdge{
			{ID: "e1", Source: "start", Target: "rf1"},
			{ID: "e2", Source: "rf1", Target: "end"},
		},
	})
	require.NoError(t, err)

	submitted, err := env.execSvc.Run(ctx, &service.RunFlowReq{
		FlowID: flow.ID,
		NodeInputs: map[string]string{
			"rf1": `{"a":1,"b":2}`,
		},
	})
	require.NoError(t, err)

	finalExec := waitForExecutionTerminal(t, submitted.ID, 15*time.Second)
	assert.Equal(t, "succeeded", finalExec.State)

	var rfNode *service.NodeStatus
	for i := range finalExec.Nodes {
		if finalExec.Nodes[i].ID == "rf1" {
			rfNode = &finalExec.Nodes[i]
			break
		}
	}
	require.NotNil(t, rfNode)
	assert.Equal(t, "succeeded", rfNode.State)
	assert.Contains(t, rfNode.Output, "calc.sum")
}

// TestNodeRegistryReregisterAndExpiryIntegration verifies NodeRegistry against real v2.RedisClient and miniredis.
func TestNodeRegistryReregisterAndExpiryIntegration(t *testing.T) {
	resetTestState(t)
	ctx := context.Background()

	_, err := env.nodeReg.Register(ctx, &pb.RegisterRequest{
		NodeId:    "node-alpha",
		Address:   "127.0.0.1:50101",
		Functions: []string{"fn.keep", "fn.drop"},
	})
	require.NoError(t, err)

	listResp, err := env.nodeReg.ListNodes(ctx, &pb.ListNodesRequest{})
	require.NoError(t, err)
	assert.Equal(t, int32(1), listResp.Total)

	// Re-register dropping fn.drop.
	_, err = env.nodeReg.Register(ctx, &pb.RegisterRequest{
		NodeId:    "node-alpha",
		Address:   "127.0.0.1:50101",
		Functions: []string{"fn.keep"},
	})
	require.NoError(t, err)

	keepNodes, err := env.nodeReg.GetNodesForFunc(ctx, "fn.keep")
	require.NoError(t, err)
	require.Len(t, keepNodes, 1)

	dropNodes, err := env.nodeReg.GetNodesForFunc(ctx, "fn.drop")
	require.NoError(t, err)
	assert.Empty(t, dropNodes)

	// Fast-forward miniredis past 5m node TTL.
	env.mr.FastForward(6 * time.Minute)

	afterExpiry, err := env.nodeReg.GetNodesForFunc(ctx, "fn.keep")
	require.NoError(t, err)
	assert.Empty(t, afterExpiry)
	assert.False(t, env.mr.Exists("dagflow:func:fn.keep"))
}

// TestRemoteFuncRecoversAfterTransientNoNodesWithRetryInterval verifies delayed retry waits for a node to come online.
func TestRemoteFuncRecoversAfterTransientNoNodesWithRetryInterval(t *testing.T) {
	resetTestState(t)
	ctx := context.Background()

	addr := startRemoteExecutorServer(t, &mockRemoteExecutorServer{})

	flow, err := env.flowSvc.Create(ctx, &service.CreateFlowReq{
		Name: "remote-func-retry-interval-flow",
		Nodes: []converter.FlowNode{
			{ID: "start", Name: "Start", Type: "start"},
			{
				ID:       "rf1",
				Name:     "Remote Recover",
				Type:     "task",
				Protocol: "remoteFunc",
				Config: map[string]any{
					"funcName":      "calc.recover",
					"timeout":       float64(5),
					"retry":         float64(3),
					"retryInterval": float64(1),
				},
			},
			{ID: "end", Name: "End", Type: "end"},
		},
		Edges: []converter.FlowEdge{
			{ID: "e1", Source: "start", Target: "rf1"},
			{ID: "e2", Source: "rf1", Target: "end"},
		},
	})
	require.NoError(t, err)

	// Start execution while no worker node is registered yet.
	submitted, err := env.execSvc.Run(ctx, &service.RunFlowReq{FlowID: flow.ID})
	require.NoError(t, err)

	// Register the worker node after a brief outage; retryInterval=1s should allow recovery.
	time.Sleep(500 * time.Millisecond)
	_, err = env.nodeReg.Register(ctx, &pb.RegisterRequest{
		NodeId:    "worker-recover-1",
		Address:   addr,
		Functions: []string{"calc.recover"},
	})
	require.NoError(t, err)

	finalExec := waitForExecutionTerminal(t, submitted.ID, 15*time.Second)
	assert.Equal(t, "succeeded", finalExec.State)
}
