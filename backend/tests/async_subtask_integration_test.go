package tests

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	pb "github.com/caiflower/dagflow/api/proto/dagflow"
	"github.com/caiflower/dagflow/internal/converter"
	"github.com/caiflower/dagflow/internal/service"
	"github.com/caiflower/dagflow/taskx"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestAsyncHTTPSubtask_ProgressAndResultEndToEnd verifies async submit, ReportProgress, ReportResult, idempotency, and downstream continuation.
func TestAsyncHTTPSubtask_ProgressAndResultEndToEnd(t *testing.T) {
	resetTestState(t)
	ctx := context.Background()

	type capturedCallback struct {
		taskID    string
		subtaskID string
		token     string
	}
	var (
		mu       sync.Mutex
		captured capturedCallback
		readyCh  = make(chan struct{}, 1)
	)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/async-submit":
			mu.Lock()
			captured = capturedCallback{
				taskID:    r.Header.Get("X-Dagflow-Task-Id"),
				subtaskID: r.Header.Get("X-Dagflow-Subtask-Id"),
				token:     r.Header.Get("X-Dagflow-Callback-Token"),
			}
			mu.Unlock()
			select {
			case readyCh <- struct{}{}:
			default:
			}
			w.WriteHeader(http.StatusAccepted)
			_, _ = w.Write([]byte(`{"accepted":true,"jobId":"ext-job-1"}`))
		case "/downstream":
			_, _ = w.Write([]byte(`{"done":"downstream-ok"}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	flow, err := env.flowSvc.Create(ctx, &service.CreateFlowReq{
		Name: "async-http-flow",
		Nodes: []converter.FlowNode{
			{ID: "start", Name: "Start", Type: "start"},
			{
				ID:       "longStep",
				Name:     "Long Step",
				Type:     "task",
				Protocol: "http",
				Config: map[string]any{
					"url":              srv.URL + "/async-submit",
					"method":           "POST",
					"execMode":         "async",
					"taskTimeout":      float64(600),
					"heartbeatTimeout": float64(60),
				},
			},
			{
				ID:       "nextStep",
				Name:     "Next Step",
				Type:     "task",
				Protocol: "http",
				Config: map[string]any{
					"url":    srv.URL + "/downstream",
					"method": "POST",
				},
			},
			{ID: "end", Name: "End", Type: "end"},
		},
		Edges: []converter.FlowEdge{
			{ID: "e1", Source: "start", Target: "longStep"},
			{ID: "e2", Source: "longStep", Target: "nextStep"},
			{ID: "e3", Source: "nextStep", Target: "end"},
		},
	})
	require.NoError(t, err)

	submitted, err := env.execSvc.Run(ctx, &service.RunFlowReq{FlowID: flow.ID})
	require.NoError(t, err)

	// Wait until async HTTP submit endpoint receives the callback headers.
	select {
	case <-readyCh:
	case <-time.After(10 * time.Second):
		t.Fatal("timed out waiting for async submit request")
	}

	mu.Lock()
	cb := captured
	mu.Unlock()
	require.NotEmpty(t, cb.taskID)
	require.NotEmpty(t, cb.subtaskID)
	require.NotEmpty(t, cb.token)

	// Wait briefly for SetWaiting + Redis lease registration to finish.
	require.Eventually(t, func() bool {
		st, err := env.execSvc.GetStatus(ctx, submitted.ID)
		if err != nil {
			return false
		}
		for _, n := range st.Nodes {
			if n.ID == "longStep" && n.State == "waiting" {
				return true
			}
		}
		return false
	}, 5*time.Second, 20*time.Millisecond)

	// Report progress via gRPC handler and verify GetStatus surfaces progress + message from Redis.
	progResp, err := env.execGrpcSvc.ReportProgress(ctx, &pb.ReportProgressRequest{
		TaskId:        cb.taskID,
		SubtaskId:     cb.subtaskID,
		CallbackToken: cb.token,
		Progress:      60,
		HasProgress:   true,
		Message:       "transcoding 60%",
	})
	require.NoError(t, err)
	assert.False(t, progResp.Cancelled)

	midExec, err := env.execSvc.GetStatus(ctx, submitted.ID)
	require.NoError(t, err)
	for _, n := range midExec.Nodes {
		if n.ID == "longStep" {
			assert.Equal(t, "waiting", n.State)
			assert.Equal(t, int32(60), n.Progress)
			assert.Equal(t, "transcoding 60%", n.ProgressMessage)
		}
		if n.ID == "nextStep" {
			assert.Equal(t, "pending", n.State)
		}
	}

	// Wrong token must be rejected.
	_, err = env.execGrpcSvc.ReportProgress(ctx, &pb.ReportProgressRequest{
		TaskId:        cb.taskID,
		SubtaskId:     cb.subtaskID,
		CallbackToken: "wrong-token",
		Progress:      90,
		HasProgress:   true,
	})
	require.Error(t, err)

	// Report final result and verify idempotency on duplicate delivery.
	resResp, err := env.execGrpcSvc.ReportResult(ctx, &pb.ReportResultRequest{
		TaskId:        cb.taskID,
		SubtaskId:     cb.subtaskID,
		CallbackToken: cb.token,
		State:         "succeeded",
		Output:        `{"videoUrl":"https://cdn.example.com/out.mp4"}`,
	})
	require.NoError(t, err)
	assert.True(t, resResp.Ok)

	dupResp, err := env.execGrpcSvc.ReportResult(ctx, &pb.ReportResultRequest{
		TaskId:        cb.taskID,
		SubtaskId:     cb.subtaskID,
		CallbackToken: cb.token,
		State:         "succeeded",
		Output:        `{"videoUrl":"https://cdn.example.com/out.mp4"}`,
	})
	require.NoError(t, err)
	assert.True(t, dupResp.Ok)

	// Downstream node should now run and complete the DAG.
	finalExec := waitForExecutionTerminal(t, submitted.ID, 15*time.Second)
	assert.Equal(t, "succeeded", finalExec.State)
	assert.False(t, finalExec.EndTime.IsZero(), "terminal execution should record EndTime")

	// Regression check: ListExecutions and GetStatus must format StartTime in the same timezone and expose EndTime.
	listed, total, err := env.execSvc.ListExecutions(ctx, 1, 10, flow.ID)
	require.NoError(t, err)
	require.Equal(t, 1, total)
	require.Len(t, listed, 1)
	assert.Equal(t, finalExec.StartTime.String(), listed[0].StartTime.String())
	assert.False(t, listed[0].EndTime.IsZero(), "listed terminal execution should record EndTime")

	nodeByID := make(map[string]service.NodeStatus, len(finalExec.Nodes))
	for _, n := range finalExec.Nodes {
		nodeByID[n.ID] = n
	}
	assert.Equal(t, "succeeded", nodeByID["longStep"].State)
	assert.Contains(t, nodeByID["longStep"].Output, "https://cdn.example.com/out.mp4")
	assert.NotEmpty(t, nodeByID["longStep"].StartTime)
	assert.NotEmpty(t, nodeByID["longStep"].EndTime)
	assert.GreaterOrEqual(t, nodeByID["longStep"].DurationMs, int64(0))
	assert.Equal(t, "succeeded", nodeByID["nextStep"].State)
	assert.Contains(t, nodeByID["nextStep"].Output, "downstream-ok")
	assert.NotEmpty(t, nodeByID["nextStep"].EndTime)
}

// TestAsyncSubtask_LeaseExpiryFailsExecution verifies that an expired waiting subtask is swept and fails the execution.
func TestAsyncSubtask_LeaseExpiryFailsExecution(t *testing.T) {
	resetTestState(t)
	ctx := context.Background()

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusAccepted)
		_, _ = w.Write([]byte(`{"accepted":true}`))
	}))
	defer srv.Close()

	flow, err := env.flowSvc.Create(ctx, &service.CreateFlowReq{
		Name: "async-expire-flow",
		Nodes: []converter.FlowNode{
			{ID: "start", Name: "Start", Type: "start"},
			{
				ID:       "slowStep",
				Name:     "Slow Step",
				Type:     "task",
				Protocol: "http",
				Config: map[string]any{
					"url":              srv.URL,
					"method":           "POST",
					"execMode":         "async",
					"taskTimeout":      float64(2),
					"heartbeatTimeout": float64(1),
					"retry":            float64(0),
				},
			},
			{ID: "end", Name: "End", Type: "end"},
		},
		Edges: []converter.FlowEdge{
			{ID: "e1", Source: "start", Target: "slowStep"},
			{ID: "e2", Source: "slowStep", Target: "end"},
		},
	})
	require.NoError(t, err)

	submitted, err := env.execSvc.Run(ctx, &service.RunFlowReq{FlowID: flow.ID})
	require.NoError(t, err)

	require.Eventually(t, func() bool {
		st, err := env.execSvc.GetStatus(ctx, submitted.ID)
		if err != nil {
			return false
		}
		for _, n := range st.Nodes {
			if n.ID == "slowStep" && n.State == "waiting" {
				return true
			}
		}
		return false
	}, 5*time.Second, 20*time.Millisecond)

	// Wait past the 1s heartbeat timeout; trigger a sweep in case the background scan has not ticked yet.
	time.Sleep(1500 * time.Millisecond)
	_, err = taskx.SingletonTaskDispatcher.SweepExpiredLeases(ctx)
	require.NoError(t, err)

	finalExec := waitForExecutionTerminal(t, submitted.ID, 15*time.Second)
	assert.Equal(t, "failed", finalExec.State)
	for _, n := range finalExec.Nodes {
		if n.ID == "slowStep" {
			assert.Equal(t, "failed", n.State)
			assert.Contains(t, n.Output, "lease expired")
		}
	}
}

// TestAsyncHTTPSubtask_InstantCallbackBeforeSubmitReturns verifies that an immediate ReportResult arriving before Submit returns converges cleanly without getting stuck in waiting.
func TestAsyncHTTPSubtask_InstantCallbackBeforeSubmitReturns(t *testing.T) {
	resetTestState(t)
	ctx := context.Background()

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		taskID := r.Header.Get("X-Dagflow-Task-Id")
		subtaskID := r.Header.Get("X-Dagflow-Subtask-Id")
		token := r.Header.Get("X-Dagflow-Callback-Token")

		// Immediately invoke ReportResult synchronously BEFORE HTTP 202 returns.
		resp, err := env.execGrpcSvc.ReportResult(context.Background(), &pb.ReportResultRequest{
			TaskId:        taskID,
			SubtaskId:     subtaskID,
			CallbackToken: token,
			State:         "succeeded",
			Output:        `{"instant":"ok"}`,
		})
		if err != nil || !resp.GetOk() {
			http.Error(w, "callback failed", http.StatusInternalServerError)
			return
		}
		w.WriteHeader(http.StatusAccepted)
		_, _ = w.Write([]byte(`{"accepted":true}`))
	}))
	defer srv.Close()

	flow, err := env.flowSvc.Create(ctx, &service.CreateFlowReq{
		Name: "async-instant-cb-flow",
		Nodes: []converter.FlowNode{
			{ID: "start", Name: "Start", Type: "start"},
			{
				ID:       "fastAsync",
				Name:     "Fast Async",
				Type:     "task",
				Protocol: "http",
				Config: map[string]any{
					"url":              srv.URL,
					"method":           "POST",
					"execMode":         "async",
					"taskTimeout":      float64(60),
					"heartbeatTimeout": float64(30),
				},
			},
			{ID: "end", Name: "End", Type: "end"},
		},
		Edges: []converter.FlowEdge{
			{ID: "e1", Source: "start", Target: "fastAsync"},
			{ID: "e2", Source: "fastAsync", Target: "end"},
		},
	})
	require.NoError(t, err)

	submitted, err := env.execSvc.Run(ctx, &service.RunFlowReq{FlowID: flow.ID})
	require.NoError(t, err)

	finalExec := waitForExecutionTerminal(t, submitted.ID, 15*time.Second)
	assert.Equal(t, "succeeded", finalExec.State)
	for _, n := range finalExec.Nodes {
		if n.ID == "fastAsync" {
			assert.Equal(t, "succeeded", n.State)
			assert.Contains(t, n.Output, "instant")
		}
	}
}

// TestAsyncHTTPSubtask_FailureRetryAndTokenFencing verifies atomic retry on failure, new token generation, stale token rejection, and Redis restart recovery.
func TestAsyncHTTPSubtask_FailureRetryAndTokenFencing(t *testing.T) {
	resetTestState(t)
	ctx := context.Background()

	type cbInfo struct {
		taskID    string
		subtaskID string
		token     string
	}
	cbCh := make(chan cbInfo, 4)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		cbCh <- cbInfo{
			taskID:    r.Header.Get("X-Dagflow-Task-Id"),
			subtaskID: r.Header.Get("X-Dagflow-Subtask-Id"),
			token:     r.Header.Get("X-Dagflow-Callback-Token"),
		}
		w.WriteHeader(http.StatusAccepted)
		_, _ = w.Write([]byte(`{"accepted":true}`))
	}))
	defer srv.Close()

	flow, err := env.flowSvc.Create(ctx, &service.CreateFlowReq{
		Name: "async-retry-fencing-flow",
		Nodes: []converter.FlowNode{
			{ID: "start", Name: "Start", Type: "start"},
			{
				ID:       "retryStep",
				Name:     "Retry Step",
				Type:     "task",
				Protocol: "http",
				Config: map[string]any{
					"url":              srv.URL,
					"method":           "POST",
					"execMode":         "async",
					"taskTimeout":      float64(120),
					"heartbeatTimeout": float64(30),
					"retry":            float64(1),
					"retryInterval":    float64(0),
				},
			},
			{ID: "end", Name: "End", Type: "end"},
		},
		Edges: []converter.FlowEdge{
			{ID: "e1", Source: "start", Target: "retryStep"},
			{ID: "e2", Source: "retryStep", Target: "end"},
		},
	})
	require.NoError(t, err)

	submitted, err := env.execSvc.Run(ctx, &service.RunFlowReq{FlowID: flow.ID})
	require.NoError(t, err)

	var attempt1 cbInfo
	select {
	case attempt1 = <-cbCh:
	case <-time.After(10 * time.Second):
		t.Fatal("timed out waiting for attempt 1 submit")
	}

	// Report failure on attempt 1; with retry=1, taskx atomically resets to pending and re-dispatches.
	_, err = env.execGrpcSvc.ReportResult(ctx, &pb.ReportResultRequest{
		TaskId:        attempt1.taskID,
		SubtaskId:     attempt1.subtaskID,
		CallbackToken: attempt1.token,
		State:         "failed",
		Error:         "transient remote failure",
	})
	require.NoError(t, err)

	var attempt2 cbInfo
	select {
	case attempt2 = <-cbCh:
	case <-time.After(10 * time.Second):
		t.Fatal("timed out waiting for attempt 2 submit")
	}
	assert.NotEqual(t, attempt1.token, attempt2.token)

	// Stale token from attempt 1 must be rejected.
	_, err = env.execGrpcSvc.ReportResult(ctx, &pb.ReportResultRequest{
		TaskId:        attempt1.taskID,
		SubtaskId:     attempt1.subtaskID,
		CallbackToken: attempt1.token,
		State:         "succeeded",
		Output:        `{"stale":true}`,
	})
	require.Error(t, err)

	// Simulate Redis restart by flushing miniredis; ReportProgress must recover lease from SQL.
	env.mr.FlushAll()
	progResp, err := env.execGrpcSvc.ReportProgress(ctx, &pb.ReportProgressRequest{
		TaskId:        attempt2.taskID,
		SubtaskId:     attempt2.subtaskID,
		CallbackToken: attempt2.token,
		Progress:      80,
		HasProgress:   true,
		Message:       "recovered after redis flush",
	})
	require.NoError(t, err)
	assert.False(t, progResp.Cancelled)

	// Attempt 2 succeeds with its valid token.
	_, err = env.execGrpcSvc.ReportResult(ctx, &pb.ReportResultRequest{
		TaskId:        attempt2.taskID,
		SubtaskId:     attempt2.subtaskID,
		CallbackToken: attempt2.token,
		State:         "succeeded",
		Output:        `{"attempt":2}`,
	})
	require.NoError(t, err)

	finalExec := waitForExecutionTerminal(t, submitted.ID, 15*time.Second)
	assert.Equal(t, "succeeded", finalExec.State)
	for _, n := range finalExec.Nodes {
		if n.ID == "retryStep" {
			assert.Equal(t, "succeeded", n.State)
			assert.Contains(t, n.Output, `"attempt":2`)
		}
	}
}
