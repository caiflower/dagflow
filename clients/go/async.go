package sdk

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	dagflowpb "github.com/caiflower/dagflow/api/proto/dagflow"
	pb "github.com/caiflower/dagflow/api/proto/remoteexec"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

const (
	defaultReportResultAttempts = 5
	minKeepaliveInterval        = 1 * time.Second
	maxKeepaliveInterval        = 30 * time.Second
)

// ProgressUpdate describes an in-flight progress and keepalive report for an async subtask.
type ProgressUpdate struct {
	TaskID        string
	SubtaskID     string
	CallbackToken string
	Progress      int32
	HasProgress   bool
	Message       string
}

type progressCtxKey struct{}

// ProgressReporter lets long-running handlers report execution progress and observe cancellation.
type ProgressReporter struct {
	client        dagflowpb.ExecutionServiceClient
	taskID        string
	subtaskID     string
	callbackToken string

	mu          sync.Mutex
	lastProg    int32
	hasLastProg bool
	lastMsg     string
}

// ProgressFromContext extracts the ProgressReporter attached to an async handler context, if present.
func ProgressFromContext(ctx context.Context) (*ProgressReporter, bool) {
	r, ok := ctx.Value(progressCtxKey{}).(*ProgressReporter)
	return r, ok && r != nil
}

// Report sends a progress update (0-100) and optional stage message to DAGFlow, renewing the lease.
// Returns cancelled=true when the engine has cancelled the execution.
func (r *ProgressReporter) Report(ctx context.Context, progress int32, message string) (bool, error) {
	if r == nil || r.client == nil {
		return false, nil
	}
	r.mu.Lock()
	r.lastProg = progress
	r.hasLastProg = true
	r.lastMsg = message
	r.mu.Unlock()

	resp, err := r.client.ReportProgress(ctx, &dagflowpb.ReportProgressRequest{
		TaskId:        r.taskID,
		SubtaskId:     r.subtaskID,
		CallbackToken: r.callbackToken,
		Progress:      progress,
		HasProgress:   true,
		Message:       message,
	})
	if err != nil {
		return false, err
	}
	return resp.GetCancelled(), nil
}

// KeepAlive renews the subtask lease using the last reported progress without requiring a new percentage.
func (r *ProgressReporter) KeepAlive(ctx context.Context) (bool, error) {
	if r == nil || r.client == nil {
		return false, nil
	}
	r.mu.Lock()
	prog := r.lastProg
	hasProg := r.hasLastProg
	msg := r.lastMsg
	r.mu.Unlock()

	resp, err := r.client.ReportProgress(ctx, &dagflowpb.ReportProgressRequest{
		TaskId:        r.taskID,
		SubtaskId:     r.subtaskID,
		CallbackToken: r.callbackToken,
		Progress:      prog,
		HasProgress:   hasProg,
		Message:       msg,
	})
	if err != nil {
		return false, err
	}
	return resp.GetCancelled(), nil
}

// RegisterAsync registers a typed handler that receives a ProgressReporter for reporting long-task progress.
func RegisterAsync[In, Out any](s *SDK, name string, fn func(ctx context.Context, input In, reporter *ProgressReporter) (Out, error)) {
	Register(s, name, func(ctx context.Context, in In) (Out, error) {
		reporter, _ := ProgressFromContext(ctx)
		return fn(ctx, in, reporter)
	})
}

// Submit handles asynchronous remoteFunc invocations: it immediately acknowledges acceptance,
// executes the handler in a background goroutine with automatic ReportProgress keepalives,
// and reports the final outcome via ExecutionService.ReportResult.
func (s *ExecutorServer) Submit(ctx context.Context, req *pb.SubmitRequest) (*pb.SubmitResponse, error) {
	s.Sdk.mu.RLock()
	handler, ok := s.Sdk.handlers[req.FuncName]
	s.Sdk.mu.RUnlock()

	if !ok {
		return &pb.SubmitResponse{
			Accepted: false,
			Error:    fmt.Sprintf("function %q not registered", req.FuncName),
		}, nil
	}
	if req.GetSubtaskId() == "" || req.GetCallbackToken() == "" {
		return &pb.SubmitResponse{
			Accepted: false,
			Error:    "subtask_id and callback_token are required for async submit",
		}, nil
	}

	if s.Sdk.asyncSem != nil {
		select {
		case s.Sdk.asyncSem <- struct{}{}:
		default:
			return &pb.SubmitResponse{
				Accepted: false,
				Error:    "worker busy: max async concurrency reached",
			}, nil
		}
	}

	execClient, err := s.Sdk.executionClient()
	if err != nil {
		if s.Sdk.asyncSem != nil {
			<-s.Sdk.asyncSem
		}
		return &pb.SubmitResponse{
			Accepted: false,
			Error:    fmt.Sprintf("connect engine for async callback: %v", err),
		}, nil
	}

	hbInterval := computeKeepaliveInterval(time.Duration(req.GetHeartbeatTimeoutSec()) * time.Second)
	reporter := &ProgressReporter{
		client:        execClient,
		taskID:        req.GetTaskId(),
		subtaskID:     req.GetSubtaskId(),
		callbackToken: req.GetCallbackToken(),
	}

	inputCopy := append([]byte(nil), req.GetInput()...)
	taskID := req.GetTaskId()
	subtaskID := req.GetSubtaskId()
	callbackToken := req.GetCallbackToken()

	s.Sdk.asyncWG.Add(1)
	go func() {
		defer s.Sdk.asyncWG.Done()
		if s.Sdk.asyncSem != nil {
			defer func() { <-s.Sdk.asyncSem }()
		}
		s.runAsyncHandler(execClient, handler, reporter, taskID, subtaskID, callbackToken, inputCopy, hbInterval)
	}()

	return &pb.SubmitResponse{Accepted: true}, nil
}

func (s *ExecutorServer) runAsyncHandler(
	execClient dagflowpb.ExecutionServiceClient,
	handler HandlerFunc,
	reporter *ProgressReporter,
	taskID, subtaskID, callbackToken string,
	input []byte,
	keepaliveInterval time.Duration,
) {
	baseCtx := s.Sdk.shutdownCtx
	if baseCtx == nil {
		baseCtx = context.Background()
	}
	runCtx, cancel := context.WithCancel(context.WithValue(baseCtx, progressCtxKey{}, reporter))
	defer cancel()

	stopKeepalive := make(chan struct{})
	var kaWG sync.WaitGroup
	kaWG.Add(1)
	go func() {
		defer kaWG.Done()
		ticker := time.NewTicker(keepaliveInterval)
		defer ticker.Stop()
		for {
			select {
			case <-stopKeepalive:
				return
			case <-runCtx.Done():
				return
			case <-ticker.C:
				kaCtx, kaCancel := context.WithTimeout(context.Background(), 5*time.Second)
				cancelled, err := reporter.KeepAlive(kaCtx)
				kaCancel()
				if (err == nil && cancelled) || isNonRetryableCallbackErr(err) {
					cancel()
					return
				}
			}
		}
	}()

	output, execErr := invokeHandlerSafe(runCtx, handler, input)
	close(stopKeepalive)
	kaWG.Wait()

	state := "succeeded"
	errMsg := ""
	outStr := string(output)
	if execErr != nil {
		state = "failed"
		errMsg = execErr.Error()
		outStr = ""
	}

	_ = reportResultWithRetry(context.Background(), execClient, &dagflowpb.ReportResultRequest{
		TaskId:        taskID,
		SubtaskId:     subtaskID,
		CallbackToken: callbackToken,
		State:         state,
		Output:        outStr,
		Error:         errMsg,
	})
}

func invokeHandlerSafe(ctx context.Context, handler HandlerFunc, input []byte) (out []byte, err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("panic in async handler: %v", r)
		}
	}()
	return handler(ctx, input)
}

func computeKeepaliveInterval(heartbeatTimeout time.Duration) time.Duration {
	if heartbeatTimeout <= 0 {
		return maxKeepaliveInterval
	}
	interval := heartbeatTimeout / 3
	if interval < minKeepaliveInterval {
		return minKeepaliveInterval
	}
	if interval > maxKeepaliveInterval {
		return maxKeepaliveInterval
	}
	return interval
}

func reportResultWithRetry(ctx context.Context, client dagflowpb.ExecutionServiceClient, req *dagflowpb.ReportResultRequest) error {
	backoff := 200 * time.Millisecond
	var lastErr error
	for attempt := 0; attempt < defaultReportResultAttempts; attempt++ {
		callCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
		_, err := client.ReportResult(callCtx, req)
		cancel()
		if err == nil {
			return nil
		}
		lastErr = err
		if isNonRetryableCallbackErr(err) {
			return err
		}
		if attempt < defaultReportResultAttempts-1 {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(backoff):
			}
			backoff *= 2
		}
	}
	return lastErr
}

func isNonRetryableCallbackErr(err error) bool {
	if err == nil {
		return false
	}
	if st, ok := status.FromError(err); ok {
		switch st.Code() {
		case codes.InvalidArgument, codes.NotFound, codes.FailedPrecondition, codes.PermissionDenied:
			return true
		}
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "invalid or expired callback token") || strings.Contains(msg, "not found")
}

func (s *SDK) executionClient() (dagflowpb.ExecutionServiceClient, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.execClient != nil {
		return s.execClient, nil
	}
	if s.config.EngineAddr == "" {
		return nil, errors.New("sdk EngineAddr is empty")
	}
	conn, err := grpc.NewClient(s.config.EngineAddr,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		return nil, fmt.Errorf("dial engine %s: %w", s.config.EngineAddr, err)
	}
	s.engineConn = conn
	s.execClient = dagflowpb.NewExecutionServiceClient(conn)
	return s.execClient, nil
}

// ===== Client Async Callback Helpers =====

// NewProgressReporter constructs a ProgressReporter bound to this Client for external services.
func (c *Client) NewProgressReporter(taskID, subtaskID, callbackToken string) *ProgressReporter {
	return &ProgressReporter{
		client:        c.Execution,
		taskID:        taskID,
		subtaskID:     subtaskID,
		callbackToken: callbackToken,
	}
}

// ReportProgress sends a single progress and keepalive report for an async subtask.
func (c *Client) ReportProgress(ctx context.Context, update ProgressUpdate) (bool, error) {
	resp, err := c.Execution.ReportProgress(ctx, &dagflowpb.ReportProgressRequest{
		TaskId:        update.TaskID,
		SubtaskId:     update.SubtaskID,
		CallbackToken: update.CallbackToken,
		Progress:      update.Progress,
		HasProgress:   update.HasProgress || update.Progress > 0,
		Message:       update.Message,
	})
	if err != nil {
		return false, err
	}
	return resp.GetCancelled(), nil
}

// ReportProgressBatch sends multiple progress/keepalive reports in a single gRPC request.
func (c *Client) ReportProgressBatch(ctx context.Context, updates []ProgressUpdate) ([]*dagflowpb.ReportProgressBatchItemResult, error) {
	items := make([]*dagflowpb.ReportProgressRequest, len(updates))
	for i, u := range updates {
		items[i] = &dagflowpb.ReportProgressRequest{
			TaskId:        u.TaskID,
			SubtaskId:     u.SubtaskID,
			CallbackToken: u.CallbackToken,
			Progress:      u.Progress,
			HasProgress:   u.HasProgress || u.Progress > 0,
			Message:       u.Message,
		}
	}
	resp, err := c.Execution.ReportProgressBatch(ctx, &dagflowpb.ReportProgressBatchRequest{Items: items})
	if err != nil {
		return nil, err
	}
	return resp.GetResults(), nil
}

// ReportSuccess marshals output to JSON and reports subtask success with automatic transient retry.
func (c *Client) ReportSuccess(ctx context.Context, taskID, subtaskID, callbackToken string, output any) error {
	var outStr string
	switch v := output.(type) {
	case nil:
	case string:
		outStr = v
	case []byte:
		outStr = string(v)
	default:
		b, err := json.Marshal(v)
		if err != nil {
			return fmt.Errorf("marshal async output: %w", err)
		}
		outStr = string(b)
	}
	return reportResultWithRetry(ctx, c.Execution, &dagflowpb.ReportResultRequest{
		TaskId:        taskID,
		SubtaskId:     subtaskID,
		CallbackToken: callbackToken,
		State:         "succeeded",
		Output:        outStr,
	})
}

// ReportFailure reports subtask failure with automatic transient retry.
func (c *Client) ReportFailure(ctx context.Context, taskID, subtaskID, callbackToken string, execErr error) error {
	errMsg := "async subtask failed"
	if execErr != nil {
		errMsg = execErr.Error()
	}
	return reportResultWithRetry(ctx, c.Execution, &dagflowpb.ReportResultRequest{
		TaskId:        taskID,
		SubtaskId:     subtaskID,
		CallbackToken: callbackToken,
		State:         "failed",
		Error:         errMsg,
	})
}

// CancelExecution cancels an active DAG execution without triggering rollback.
func (c *Client) CancelExecution(ctx context.Context, execID string) (*dagflowpb.CancelExecutionResponse, error) {
	return c.Execution.Cancel(ctx, &dagflowpb.CancelExecutionRequest{Id: execID})
}
