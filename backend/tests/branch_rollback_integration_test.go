package tests

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/caiflower/common-tools/pkg/json"
	"github.com/caiflower/dagflow/internal/converter"
	"github.com/caiflower/dagflow/internal/service"
	pb "github.com/caiflower/dagflow/api/proto/remoteexec"
	"github.com/caiflower/dagflow/taskx"
	"github.com/caiflower/dagflow/taskx/executor"
	"github.com/caiflower/dagflow/taskx/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type branchRouterExecutorServer struct {
	pb.UnimplementedRemoteExecutorServer
	selectedTarget string
}

func (s *branchRouterExecutorServer) Execute(_ context.Context, _ *pb.ExecuteRequest) (*pb.ExecuteResponse, error) {
	out, _ := json.Marshal(s.selectedTarget)
	return &pb.ExecuteResponse{Output: out}, nil
}

func (s *branchRouterExecutorServer) HealthCheck(_ context.Context, _ *pb.HealthRequest) (*pb.HealthResponse, error) {
	return &pb.HealthResponse{Ok: true}, nil
}

// TestBranchDAGExecutionEndToEnd verifies a conditional branch Flow executes only the selected branch.
func TestBranchDAGExecutionEndToEnd(t *testing.T) {
	resetTestState(t)
	ctx := context.Background()

	addr := startRemoteExecutorServer(t, &branchRouterExecutorServer{selectedTarget: "branchB"})

	_, err := env.nodeReg.Register(ctx, &pb.RegisterRequest{
		NodeId:    "branch-worker-1",
		Address:   addr,
		Functions: []string{"route.choose"},
	})
	require.NoError(t, err)

	stepSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/prep":
			_, _ = w.Write([]byte(`{"output":"prepared"}`))
		case "/branchA":
			_, _ = w.Write([]byte(`{"output":"took-branch-A"}`))
		case "/branchB":
			_, _ = w.Write([]byte(`{"output":"took-branch-B"}`))
		default:
			_, _ = w.Write([]byte(`{"output":"ok"}`))
		}
	}))
	defer stepSrv.Close()

	flow, err := env.flowSvc.Create(ctx, &service.CreateFlowReq{
		Name: "branch-dag-flow",
		Nodes: []converter.FlowNode{
			{ID: "start", Name: "Start", Type: "start"},
			{ID: "prep", Name: "Prepare", Type: "task", Protocol: "http", Config: map[string]any{"url": stepSrv.URL + "/prep", "method": "POST"}},
			{ID: "router", Name: "Router", Type: "branch", Protocol: "remoteFunc", Config: map[string]any{"funcName": "route.choose", "timeout": float64(5)}},
			{ID: "branchA", Name: "Branch A", Type: "task", Protocol: "http", Config: map[string]any{"url": stepSrv.URL + "/branchA", "method": "POST"}},
			{ID: "branchB", Name: "Branch B", Type: "task", Protocol: "http", Config: map[string]any{"url": stepSrv.URL + "/branchB", "method": "POST"}},
			{ID: "end", Name: "End", Type: "end"},
		},
		Edges: []converter.FlowEdge{
			{ID: "e1", Source: "start", Target: "prep"},
			{ID: "e2", Source: "prep", Target: "router"},
			{ID: "e3", Source: "router", Target: "branchA"},
			{ID: "e4", Source: "router", Target: "branchB"},
			{ID: "e5", Source: "branchA", Target: "end"},
			{ID: "e6", Source: "branchB", Target: "end"},
		},
	})
	require.NoError(t, err)

	submitted, err := env.execSvc.Run(ctx, &service.RunFlowReq{FlowID: flow.ID})
	require.NoError(t, err)

	finalExec := waitForExecutionTerminal(t, submitted.ID, 15*time.Second)
	assert.Equal(t, "succeeded", finalExec.State)

	nodeByID := make(map[string]service.NodeStatus, len(finalExec.Nodes))
	for _, n := range finalExec.Nodes {
		nodeByID[n.ID] = n
	}
	assert.Equal(t, "succeeded", nodeByID["prep"].State)
	assert.Equal(t, "succeeded", nodeByID["branchB"].State)
	assert.Contains(t, nodeByID["branchB"].Output, "took-branch-B")
	assert.NotEqual(t, "succeeded", nodeByID["branchA"].State)
}

type funcProvider struct {
	fn func(ctx context.Context, data *executor.TaskData) (any, error)
}

func (p *funcProvider) Execute(ctx context.Context, data *executor.TaskData) (any, error) {
	return p.fn(ctx, data)
}

func (p *funcProvider) Protocol() executor.Protocol {
	return executor.ProtocolLocal
}

// TestRollbackDAGOnFailureEndToEnd verifies completed subtasks roll back when a downstream subtask fails.
func TestRollbackDAGOnFailureEndToEnd(t *testing.T) {
	resetTestState(t)
	ctx := context.Background()

	var mu sync.Mutex
	var rolledBack []string
	recordRollback := func(name string) executor.ExecutorProvider {
		return &funcProvider{
			fn: func(ctx context.Context, data *executor.TaskData) (any, error) {
				mu.Lock()
				rolledBack = append(rolledBack, name)
				mu.Unlock()
				return "rolled-back-" + name, nil
			},
		}
	}

	const taskName = "rollback-integration-dag"
	task := taskx.NewTask(taskName).SetRollbackStrategy(taskx.StrategyRollbackAll)
	task.SetUrgent()

	p1 := &funcProvider{
		fn: func(ctx context.Context, data *executor.TaskData) (any, error) {
			return "step1-ok", nil
		},
	}
	rb1 := recordRollback("step1")
	s1 := taskx.NewSubtask("step1", p1).SetRollbackExecutor(rb1)

	p2 := &funcProvider{
		fn: func(ctx context.Context, data *executor.TaskData) (any, error) {
			return "step2-ok", nil
		},
	}
	rb2 := recordRollback("step2")
	s2 := taskx.NewSubtask("step2", p2).SetRollbackExecutor(rb2)

	p3 := &funcProvider{
		fn: func(ctx context.Context, data *executor.TaskData) (any, error) {
			return nil, errors.New("step3 boom")
		},
	}
	s3 := taskx.NewSubtask("step3", p3).SetRetry(0)

	taskx.SetProvider(taskName, "step1", p1)
	taskx.SetProvider(taskName, "step2", p2)
	taskx.SetProvider(taskName, "step3", p3)
	taskx.SetRollbackProvider(taskName, "step1", rb1)
	taskx.SetRollbackProvider(taskName, "step2", rb2)

	require.NoError(t, task.AddSubtask(s1))
	require.NoError(t, task.AddSubtask(s2))
	require.NoError(t, task.AddSubtask(s3))
	require.NoError(t, task.AddControlEdge(s1, s2))
	require.NoError(t, task.AddControlEdge(s2, s3))

	_, err := task.Compile()
	require.NoError(t, err)
	require.NoError(t, taskx.SubmitTask(ctx, task))

	deadline := time.Now().Add(15 * time.Second)
	var finalTaskState types.TaskState
	subtaskRollback := make(map[string]types.TaskRollbackState)
	for time.Now().Before(deadline) {
		details, qErr := env.execSvc.TaskQuery.GetTasks(ctx, []string{task.GetID()})
		if qErr == nil && len(details) > 0 {
			finalTaskState = types.TaskState(details[0].Task.State)
			for _, st := range details[0].Subtasks {
				subtaskRollback[st.TaskName] = types.TaskRollbackState(st.Rollback)
			}
			if finalTaskState == types.TaskFailed &&
				subtaskRollback["step1"] == types.RollbackSucceeded &&
				subtaskRollback["step2"] == types.RollbackSucceeded {
				break
			}
		}
		time.Sleep(100 * time.Millisecond)
	}

	assert.Equal(t, types.TaskFailed, finalTaskState)
	assert.Equal(t, types.RollbackSucceeded, subtaskRollback["step1"])
	assert.Equal(t, types.RollbackSucceeded, subtaskRollback["step2"])

	mu.Lock()
	defer mu.Unlock()
	assert.ElementsMatch(t, []string{"step1", "step2"}, rolledBack)
}
