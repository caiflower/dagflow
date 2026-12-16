package tests

import (
	"context"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/caiflower/common-tools/pkg/json"
	pb "github.com/caiflower/dagflow/api/proto/dagflow"
	remotepb "github.com/caiflower/dagflow/api/proto/remoteexec"
	"github.com/caiflower/dagflow/internal/converter"
	"github.com/caiflower/dagflow/internal/service"
	"github.com/caiflower/dagflow/taskx"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
)

type cancelHTTPResp struct {
	Data struct {
		Success                bool   `json:"success"`
		Message                string `json:"message"`
		CancelledSubtasksCount int    `json:"cancelled_subtasks_count"`
	} `json:"data"`
}

func postCancelExecution(t *testing.T, handler http.Handler, execID string) cancelHTTPResp {
	t.Helper()
	req := httptest.NewRequest(http.MethodPost, "/api/v1/executions/"+execID+"/cancel", nil)
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())

	var parsed cancelHTTPResp
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &parsed), rec.Body.String())
	return parsed
}

// TestCancelExecutionHTTPNodeEndToEnd verifies cancelling a running HTTP DAG via HTTP API interrupts the in-flight request and transitions to cancelled.
func TestCancelExecutionHTTPNodeEndToEnd(t *testing.T) {
	resetTestState(t)
	ctx := context.Background()
	handler := newTestHTTPEngine(t)

	step2Started := make(chan struct{}, 1)
	step2Cancelled := make(chan struct{}, 1)
	var step3Called atomic.Int32

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		switch r.URL.Path {
		case "/step1":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"step":1}`))
		case "/step2":
			select {
			case step2Started <- struct{}{}:
			default:
			}
			select {
			case <-r.Context().Done():
				select {
				case step2Cancelled <- struct{}{}:
				default:
				}
			case <-time.After(10 * time.Second):
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write([]byte(`{"step":2}`))
			}
		case "/step3":
			step3Called.Add(1)
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"step":3}`))
		}
	}))
	defer srv.Close()

	flow, err := env.flowSvc.Create(ctx, &service.CreateFlowReq{
		Name: "cancel-http-e2e-flow",
		Nodes: []converter.FlowNode{
			{ID: "start", Name: "Start", Type: "start"},
			{ID: "step1", Name: "Step 1", Type: "task", Protocol: "http", Config: map[string]any{"url": srv.URL + "/step1", "method": "POST"}},
			{ID: "step2", Name: "Step 2", Type: "task", Protocol: "http", Config: map[string]any{"url": srv.URL + "/step2", "method": "POST", "timeout": 15, "retry": 2}},
			{ID: "step3", Name: "Step 3", Type: "task", Protocol: "http", Config: map[string]any{"url": srv.URL + "/step3", "method": "POST"}},
			{ID: "end", Name: "End", Type: "end"},
		},
		Edges: []converter.FlowEdge{
			{ID: "e1", Source: "start", Target: "step1"},
			{ID: "e2", Source: "step1", Target: "step2"},
			{ID: "e3", Source: "step2", Target: "step3"},
			{ID: "e4", Source: "step3", Target: "end"},
		},
	})
	require.NoError(t, err)

	submitted, err := env.execSvc.Run(ctx, &service.RunFlowReq{FlowID: flow.ID})
	require.NoError(t, err)

	select {
	case <-step2Started:
	case <-time.After(10 * time.Second):
		t.Fatal("timed out waiting for step2 HTTP request")
	}

	resp := postCancelExecution(t, handler, submitted.ID)
	assert.True(t, resp.Data.Success, resp.Data.Message)
	assert.Equal(t, 2, resp.Data.CancelledSubtasksCount)

	select {
	case <-step2Cancelled:
	case <-time.After(3 * time.Second):
		t.Fatal("expected in-flight step2 HTTP request to be cancelled")
	}

	finalExec := waitForExecutionTerminal(t, submitted.ID, 5*time.Second)
	assert.Equal(t, "cancelled", finalExec.State)

	nodeByID := make(map[string]service.NodeStatus, len(finalExec.Nodes))
	for _, n := range finalExec.Nodes {
		nodeByID[n.ID] = n
	}
	assert.Equal(t, "succeeded", nodeByID["step1"].State)
	assert.Equal(t, "cancelled", nodeByID["step2"].State)
	assert.Equal(t, "cancelled", nodeByID["step3"].State)
	assert.Equal(t, int32(0), step3Called.Load(), "downstream step3 must not execute after cancel")

	// ListExecutions must also reflect cancelled state.
	list, total, err := env.execSvc.ListExecutions(ctx, 1, 10, flow.ID)
	require.NoError(t, err)
	assert.Equal(t, 1, total)
	require.Len(t, list, 1)
	assert.Equal(t, "cancelled", list[0].State)

	// Repeating cancel is idempotent.
	resp2 := postCancelExecution(t, handler, submitted.ID)
	assert.True(t, resp2.Data.Success)
	assert.Equal(t, 0, resp2.Data.CancelledSubtasksCount)

	// Cancelled executions cannot be retried like failed executions.
	_, err = env.execSvc.Retry(ctx, submitted.ID)
	require.Error(t, err)
}

type cancelTestGRPCService interface{}

// TestCancelExecutionGRPCNodeEndToEnd verifies cancelling a running gRPC node interrupts the in-flight RPC.
func TestCancelExecutionGRPCNodeEndToEnd(t *testing.T) {
	resetTestState(t)
	ctx := context.Background()

	grpcStarted := make(chan struct{}, 1)
	grpcCancelled := make(chan struct{}, 1)

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	gs := grpc.NewServer()
	gs.RegisterService(&grpc.ServiceDesc{
		ServiceName: "test.CancelSlowService",
		HandlerType: (*cancelTestGRPCService)(nil),
		Methods: []grpc.MethodDesc{
			{
				MethodName: "Run",
				Handler: func(srv any, callCtx context.Context, dec func(any) error, interceptor grpc.UnaryServerInterceptor) (any, error) {
					select {
					case grpcStarted <- struct{}{}:
					default:
					}
					select {
					case <-callCtx.Done():
						select {
						case grpcCancelled <- struct{}{}:
						default:
						}
						return nil, callCtx.Err()
					case <-time.After(10 * time.Second):
						return map[string]any{"ok": true}, nil
					}
				},
			},
		},
	}, struct{}{})
	go func() { _ = gs.Serve(lis) }()
	defer gs.Stop()

	flow, err := env.flowSvc.Create(ctx, &service.CreateFlowReq{
		Name: "cancel-grpc-e2e-flow",
		Nodes: []converter.FlowNode{
			{ID: "start", Name: "Start", Type: "start"},
			{
				ID:       "grpc1",
				Name:     "Slow gRPC",
				Type:     "task",
				Protocol: "grpc",
				Config: map[string]any{
					"endpoint": lis.Addr().String(),
					"service":  "test.CancelSlowService",
					"method":   "Run",
					"timeout":  15,
					"retry":    1,
				},
			},
			{ID: "end", Name: "End", Type: "end"},
		},
		Edges: []converter.FlowEdge{
			{ID: "e1", Source: "start", Target: "grpc1"},
			{ID: "e2", Source: "grpc1", Target: "end"},
		},
	})
	require.NoError(t, err)

	submitted, err := env.execSvc.Run(ctx, &service.RunFlowReq{FlowID: flow.ID})
	require.NoError(t, err)

	select {
	case <-grpcStarted:
	case <-time.After(10 * time.Second):
		t.Fatal("timed out waiting for gRPC node to start")
	}

	cancelResp, err := env.execGrpcSvc.Cancel(ctx, &pb.CancelExecutionRequest{Id: submitted.ID})
	require.NoError(t, err)
	assert.True(t, cancelResp.Success, cancelResp.Message)
	assert.Equal(t, int32(1), cancelResp.CancelledSubtasksCount)

	select {
	case <-grpcCancelled:
	case <-time.After(3 * time.Second):
		t.Fatal("expected in-flight gRPC call to be cancelled")
	}

	finalExec := waitForExecutionTerminal(t, submitted.ID, 5*time.Second)
	assert.Equal(t, "cancelled", finalExec.State)
}

// TestCancelExecutionUncancellablePolicyEndToEnd verifies node uncancellable config across pending, running, and succeeded states.
func TestCancelExecutionUncancellablePolicyEndToEnd(t *testing.T) {
	ctx := context.Background()

	t.Run("pending uncancellable node still allows cancel", func(t *testing.T) {
		resetTestState(t)
		handler := newTestHTTPEngine(t)

		step1Started := make(chan struct{}, 1)
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_, _ = io.Copy(io.Discard, r.Body)
			if r.URL.Path == "/step1" {
				select {
				case step1Started <- struct{}{}:
				default:
				}
				select {
				case <-r.Context().Done():
				case <-time.After(10 * time.Second):
				}
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"ok":true}`))
		}))
		defer srv.Close()

		flow, err := env.flowSvc.Create(ctx, &service.CreateFlowReq{
			Name: "uncancellable-pending-flow",
			Nodes: []converter.FlowNode{
				{ID: "start", Name: "Start", Type: "start"},
				{ID: "step1", Name: "Step 1", Type: "task", Protocol: "http", Config: map[string]any{"url": srv.URL + "/step1", "method": "POST", "timeout": 15}},
				{ID: "step2", Name: "Step 2 Uncancellable", Type: "task", Protocol: "http", Config: map[string]any{"url": srv.URL + "/step2", "method": "POST", "uncancellable": true}},
				{ID: "end", Name: "End", Type: "end"},
			},
			Edges: []converter.FlowEdge{
				{ID: "e1", Source: "start", Target: "step1"},
				{ID: "e2", Source: "step1", Target: "step2"},
				{ID: "e3", Source: "step2", Target: "end"},
			},
		})
		require.NoError(t, err)

		submitted, err := env.execSvc.Run(ctx, &service.RunFlowReq{FlowID: flow.ID})
		require.NoError(t, err)

		select {
		case <-step1Started:
		case <-time.After(10 * time.Second):
			t.Fatal("timed out waiting for step1")
		}

		resp := postCancelExecution(t, handler, submitted.ID)
		assert.True(t, resp.Data.Success, resp.Data.Message)
		assert.Equal(t, 2, resp.Data.CancelledSubtasksCount)

		finalExec := waitForExecutionTerminal(t, submitted.ID, 5*time.Second)
		assert.Equal(t, "cancelled", finalExec.State)
	})

	t.Run("running uncancellable node rejects cancel and completes normally", func(t *testing.T) {
		resetTestState(t)
		handler := newTestHTTPEngine(t)

		step1Started := make(chan struct{}, 1)
		releaseStep1 := make(chan struct{})
		var releaseOnce sync.Once
		defer releaseOnce.Do(func() { close(releaseStep1) })

		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_, _ = io.Copy(io.Discard, r.Body)
			if r.URL.Path == "/step1" {
				select {
				case step1Started <- struct{}{}:
				default:
				}
				<-releaseStep1
			}
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"ok":true}`))
		}))
		defer srv.Close()

		flow, err := env.flowSvc.Create(ctx, &service.CreateFlowReq{
			Name: "uncancellable-running-flow",
			Nodes: []converter.FlowNode{
				{ID: "start", Name: "Start", Type: "start"},
				{ID: "step1", Name: "Step 1 Uncancellable", Type: "task", Protocol: "http", Config: map[string]any{"url": srv.URL + "/step1", "method": "POST", "timeout": 15, "uncancellable": true}},
				{ID: "step2", Name: "Step 2", Type: "task", Protocol: "http", Config: map[string]any{"url": srv.URL + "/step2", "method": "POST"}},
				{ID: "end", Name: "End", Type: "end"},
			},
			Edges: []converter.FlowEdge{
				{ID: "e1", Source: "start", Target: "step1"},
				{ID: "e2", Source: "step1", Target: "step2"},
				{ID: "e3", Source: "step2", Target: "end"},
			},
		})
		require.NoError(t, err)

		submitted, err := env.execSvc.Run(ctx, &service.RunFlowReq{FlowID: flow.ID})
		require.NoError(t, err)

		select {
		case <-step1Started:
		case <-time.After(10 * time.Second):
			t.Fatal("timed out waiting for uncancellable step1")
		}

		resp := postCancelExecution(t, handler, submitted.ID)
		assert.False(t, resp.Data.Success)
		assert.Contains(t, resp.Data.Message, "uncancellable")

		releaseOnce.Do(func() { close(releaseStep1) })
		finalExec := waitForExecutionTerminal(t, submitted.ID, 10*time.Second)
		assert.Equal(t, "succeeded", finalExec.State)
	})

	t.Run("succeeded uncancellable node rejects cancel during downstream step", func(t *testing.T) {
		resetTestState(t)
		handler := newTestHTTPEngine(t)

		step2Started := make(chan struct{}, 1)
		releaseStep2 := make(chan struct{})
		var releaseOnce sync.Once
		defer releaseOnce.Do(func() { close(releaseStep2) })

		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_, _ = io.Copy(io.Discard, r.Body)
			if r.URL.Path == "/step2" {
				select {
				case step2Started <- struct{}{}:
				default:
				}
				<-releaseStep2
			}
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"ok":true}`))
		}))
		defer srv.Close()

		flow, err := env.flowSvc.Create(ctx, &service.CreateFlowReq{
			Name: "uncancellable-succeeded-flow",
			Nodes: []converter.FlowNode{
				{ID: "start", Name: "Start", Type: "start"},
				{ID: "step1", Name: "Step 1 Uncancellable", Type: "task", Protocol: "http", Config: map[string]any{"url": srv.URL + "/step1", "method": "POST", "uncancellable": "true"}},
				{ID: "step2", Name: "Step 2 Slow", Type: "task", Protocol: "http", Config: map[string]any{"url": srv.URL + "/step2", "method": "POST", "timeout": 15}},
				{ID: "end", Name: "End", Type: "end"},
			},
			Edges: []converter.FlowEdge{
				{ID: "e1", Source: "start", Target: "step1"},
				{ID: "e2", Source: "step1", Target: "step2"},
				{ID: "e3", Source: "step2", Target: "end"},
			},
		})
		require.NoError(t, err)

		submitted, err := env.execSvc.Run(ctx, &service.RunFlowReq{FlowID: flow.ID})
		require.NoError(t, err)

		select {
		case <-step2Started:
		case <-time.After(10 * time.Second):
			t.Fatal("timed out waiting for step2")
		}

		resp := postCancelExecution(t, handler, submitted.ID)
		assert.False(t, resp.Data.Success)
		assert.Contains(t, resp.Data.Message, "uncancellable")

		releaseOnce.Do(func() { close(releaseStep2) })
		finalExec := waitForExecutionTerminal(t, submitted.ID, 10*time.Second)
		assert.Equal(t, "succeeded", finalExec.State)
	})
}

type cancelAsyncRemoteServer struct {
	remotepb.UnimplementedRemoteExecutorServer
	mu          sync.Mutex
	submittedCh chan *remotepb.SubmitRequest
}

func (s *cancelAsyncRemoteServer) Submit(_ context.Context, req *remotepb.SubmitRequest) (*remotepb.SubmitResponse, error) {
	s.mu.Lock()
	ch := s.submittedCh
	s.mu.Unlock()
	if ch != nil {
		select {
		case ch <- req:
		default:
		}
	}
	return &remotepb.SubmitResponse{Accepted: true, ExternalId: "ext-cancel-1"}, nil
}

// TestCancelExecutionAsyncWaitingEndToEnd verifies cancelling a waiting async remoteFunc node notifies the worker via ReportProgress and ignores late results.
func TestCancelExecutionAsyncWaitingEndToEnd(t *testing.T) {
	resetTestState(t)
	ctx := context.Background()

	remoteSrv := &cancelAsyncRemoteServer{
		submittedCh: make(chan *remotepb.SubmitRequest, 1),
	}
	addr := startRemoteExecutorServer(t, remoteSrv)

	_, err := env.nodeReg.Register(ctx, &remotepb.RegisterRequest{
		NodeId:    "cancel-async-worker-1",
		Address:   addr,
		Functions: []string{"async_cancel_fn"},
	})
	require.NoError(t, err)

	flow, err := env.flowSvc.Create(ctx, &service.CreateFlowReq{
		Name: "cancel-async-e2e-flow",
		Nodes: []converter.FlowNode{
			{ID: "start", Name: "Start", Type: "start"},
			{
				ID:       "async1",
				Name:     "Async Step",
				Type:     "task",
				Protocol: "remoteFunc",
				Config: map[string]any{
					"funcName":         "async_cancel_fn",
					"execMode":         "async",
					"heartbeatTimeout": 30,
					"taskTimeout":      300,
				},
			},
			{ID: "end", Name: "End", Type: "end"},
		},
		Edges: []converter.FlowEdge{
			{ID: "e1", Source: "start", Target: "async1"},
			{ID: "e2", Source: "async1", Target: "end"},
		},
	})
	require.NoError(t, err)

	submitted, err := env.execSvc.Run(ctx, &service.RunFlowReq{FlowID: flow.ID})
	require.NoError(t, err)

	var submitReq *remotepb.SubmitRequest
	select {
	case submitReq = <-remoteSrv.submittedCh:
	case <-time.After(10 * time.Second):
		t.Fatal("timed out waiting for async Submit")
	}

	// Wait until the subtask enters waiting state in storage.
	require.Eventually(t, func() bool {
		exec, statusErr := env.execSvc.GetStatus(ctx, submitted.ID)
		if statusErr != nil {
			return false
		}
		for _, n := range exec.Nodes {
			if n.ID == "async1" && n.State == "waiting" {
				return true
			}
		}
		return false
	}, 5*time.Second, 50*time.Millisecond)

	res, err := env.execSvc.Cancel(ctx, submitted.ID)
	require.NoError(t, err)
	assert.Equal(t, 1, res.CancelledSubtasksCount)

	// Next progress report notifies worker that execution was cancelled.
	progRes, err := env.execSvc.ReportProgress(ctx, taskx.ProgressReport{
		TaskID:        submitReq.TaskId,
		SubtaskID:     submitReq.SubtaskId,
		CallbackToken: submitReq.CallbackToken,
		Progress:      40,
		HasProgress:   true,
	})
	require.NoError(t, err)
	assert.True(t, progRes.Cancelled)

	// Late result callback must not overwrite cancelled state.
	err = env.execSvc.ReportResult(ctx, taskx.AsyncResultReport{
		TaskID:        submitReq.TaskId,
		SubtaskID:     submitReq.SubtaskId,
		CallbackToken: submitReq.CallbackToken,
		State:         "succeeded",
		Output:        `{"late":true}`,
	})
	require.NoError(t, err)

	finalExec := waitForExecutionTerminal(t, submitted.ID, 5*time.Second)
	assert.Equal(t, "cancelled", finalExec.State)
}
