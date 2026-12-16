package sdk

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	dagflowpb "github.com/caiflower/dagflow/api/proto/dagflow"
	pb "github.com/caiflower/dagflow/api/proto/remoteexec"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type fakeExecutionClient struct {
	dagflowpb.ExecutionServiceClient

	mu              sync.Mutex
	progressReqs    []*dagflowpb.ReportProgressRequest
	batchReqs       []*dagflowpb.ReportProgressBatchRequest
	resultReqs      []*dagflowpb.ReportResultRequest
	cancelOnProg    atomic.Bool
	progressErr     error
	failResultTimes atomic.Int32
	resultErr       error
	resultDone      chan struct{}
}

func newFakeExecutionClient() *fakeExecutionClient {
	return &fakeExecutionClient{
		resultDone: make(chan struct{}, 4),
	}
}

func (f *fakeExecutionClient) ReportProgress(_ context.Context, in *dagflowpb.ReportProgressRequest, _ ...grpc.CallOption) (*dagflowpb.ReportProgressResponse, error) {
	f.mu.Lock()
	f.progressReqs = append(f.progressReqs, in)
	err := f.progressErr
	f.mu.Unlock()
	if err != nil {
		return nil, err
	}
	return &dagflowpb.ReportProgressResponse{Cancelled: f.cancelOnProg.Load()}, nil
}

func (f *fakeExecutionClient) ReportProgressBatch(_ context.Context, in *dagflowpb.ReportProgressBatchRequest, _ ...grpc.CallOption) (*dagflowpb.ReportProgressBatchResponse, error) {
	f.mu.Lock()
	f.batchReqs = append(f.batchReqs, in)
	f.mu.Unlock()
	results := make([]*dagflowpb.ReportProgressBatchItemResult, len(in.GetItems()))
	for i, item := range in.GetItems() {
		results[i] = &dagflowpb.ReportProgressBatchItemResult{
			SubtaskId: item.GetSubtaskId(),
			Ok:        true,
		}
	}
	return &dagflowpb.ReportProgressBatchResponse{Results: results}, nil
}

func (f *fakeExecutionClient) ReportResult(_ context.Context, in *dagflowpb.ReportResultRequest, _ ...grpc.CallOption) (*dagflowpb.ReportResultResponse, error) {
	f.mu.Lock()
	f.resultReqs = append(f.resultReqs, in)
	f.mu.Unlock()

	if f.failResultTimes.Add(-1) >= 0 {
		return nil, status.Error(codes.Unavailable, "transient network error")
	}
	if f.resultErr != nil {
		return nil, f.resultErr
	}
	select {
	case f.resultDone <- struct{}{}:
	default:
	}
	return &dagflowpb.ReportResultResponse{Ok: true}, nil
}

// TestExecutorServer_SubmitAsyncSuccessWithProgress verifies async Submit returns immediately, reports progress, and reports final result.
func TestExecutorServer_SubmitAsyncSuccessWithProgress(t *testing.T) {
	fakeExec := newFakeExecutionClient()
	s := New(Config{NodeID: "worker-1"})
	s.execClient = fakeExec

	type reqIn struct{ Name string }
	type reqOut struct{ Greeting string }

	RegisterAsync(s, "long.greet", func(ctx context.Context, in reqIn, reporter *ProgressReporter) (reqOut, error) {
		cancelled, err := reporter.Report(ctx, 50, "halfway")
		require.NoError(t, err)
		assert.False(t, cancelled)
		return reqOut{Greeting: "hello " + in.Name}, nil
	})

	srv := &ExecutorServer{Sdk: s}
	resp, err := srv.Submit(context.Background(), &pb.SubmitRequest{
		FuncName:            "long.greet",
		Input:               []byte(`{"Name":"dagflow"}`),
		TaskId:              "task-1",
		SubtaskId:           "sub-1",
		CallbackToken:       "tok-1",
		HeartbeatTimeoutSec: 30,
	})
	require.NoError(t, err)
	assert.True(t, resp.Accepted)

	select {
	case <-fakeExec.resultDone:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for async ReportResult")
	}
	s.asyncWG.Wait()

	fakeExec.mu.Lock()
	defer fakeExec.mu.Unlock()
	require.GreaterOrEqual(t, len(fakeExec.progressReqs), 1)
	assert.Equal(t, int32(50), fakeExec.progressReqs[0].Progress)
	assert.Equal(t, "halfway", fakeExec.progressReqs[0].Message)

	require.Len(t, fakeExec.resultReqs, 1)
	assert.Equal(t, "succeeded", fakeExec.resultReqs[0].State)
	assert.Equal(t, `{"Greeting":"hello dagflow"}`, fakeExec.resultReqs[0].Output)
	assert.Equal(t, "tok-1", fakeExec.resultReqs[0].CallbackToken)
}

// TestExecutorServer_SubmitAsyncCancelPropagates verifies cancelled=true from keepalive cancels the handler context.
func TestExecutorServer_SubmitAsyncCancelPropagates(t *testing.T) {
	fakeExec := newFakeExecutionClient()
	fakeExec.cancelOnProg.Store(true)

	s := New(Config{NodeID: "worker-2"})
	s.execClient = fakeExec

	Register(s, "long.wait", func(ctx context.Context, _ struct{}) (string, error) {
		<-ctx.Done()
		return "", ctx.Err()
	})

	srv := &ExecutorServer{Sdk: s}
	resp, err := srv.Submit(context.Background(), &pb.SubmitRequest{
		FuncName:            "long.wait",
		TaskId:              "task-2",
		SubtaskId:           "sub-2",
		CallbackToken:       "tok-2",
		HeartbeatTimeoutSec: 3, // keepalive ticks every 1s
	})
	require.NoError(t, err)
	assert.True(t, resp.Accepted)

	select {
	case <-fakeExec.resultDone:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for cancelled async handler to report failure")
	}
	s.asyncWG.Wait()

	fakeExec.mu.Lock()
	defer fakeExec.mu.Unlock()
	require.Len(t, fakeExec.resultReqs, 1)
	assert.Equal(t, "failed", fakeExec.resultReqs[0].State)
	assert.Contains(t, fakeExec.resultReqs[0].Error, "context canceled")
}

// TestExecutorServer_SubmitAsyncPanicRecovered verifies handler panics are converted to failed ReportResult.
func TestExecutorServer_SubmitAsyncPanicRecovered(t *testing.T) {
	fakeExec := newFakeExecutionClient()
	s := New(Config{NodeID: "worker-3"})
	s.execClient = fakeExec

	Register(s, "long.panic", func(_ context.Context, _ struct{}) (string, error) {
		panic("boom")
	})

	srv := &ExecutorServer{Sdk: s}
	resp, err := srv.Submit(context.Background(), &pb.SubmitRequest{
		FuncName:      "long.panic",
		TaskId:        "task-3",
		SubtaskId:     "sub-3",
		CallbackToken: "tok-3",
	})
	require.NoError(t, err)
	assert.True(t, resp.Accepted)

	select {
	case <-fakeExec.resultDone:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for panic ReportResult")
	}
	s.asyncWG.Wait()

	fakeExec.mu.Lock()
	defer fakeExec.mu.Unlock()
	require.Len(t, fakeExec.resultReqs, 1)
	assert.Equal(t, "failed", fakeExec.resultReqs[0].State)
	assert.Contains(t, fakeExec.resultReqs[0].Error, "boom")
}

// TestClient_AsyncCallbackHelpers verifies ReportProgress, ReportProgressBatch, ReportSuccess retry, and ReportFailure non-retryable stop.
func TestClient_AsyncCallbackHelpers(t *testing.T) {
	fakeExec := newFakeExecutionClient()
	client := &Client{Execution: fakeExec}
	ctx := context.Background()

	cancelled, err := client.ReportProgress(ctx, ProgressUpdate{
		TaskID:        "t1",
		SubtaskID:     "s1",
		CallbackToken: "tok1",
		Progress:      75,
		HasProgress:   true,
		Message:       "uploading",
	})
	require.NoError(t, err)
	assert.False(t, cancelled)

	batchRes, err := client.ReportProgressBatch(ctx, []ProgressUpdate{
		{TaskID: "t1", SubtaskID: "s1", CallbackToken: "tok1", Progress: 80, HasProgress: true},
		{TaskID: "t1", SubtaskID: "s2", CallbackToken: "tok2", Progress: 20, HasProgress: true},
	})
	require.NoError(t, err)
	require.Len(t, batchRes, 2)
	assert.True(t, batchRes[0].Ok)
	assert.True(t, batchRes[1].Ok)

	// Transient Unavailable error should be retried and succeed.
	fakeExec.failResultTimes.Store(1)
	err = client.ReportSuccess(ctx, "t1", "s1", "tok1", map[string]string{"url": "https://ok"})
	require.NoError(t, err)
	assert.Len(t, fakeExec.resultReqs, 2)
	assert.Equal(t, `{"url":"https://ok"}`, fakeExec.resultReqs[1].Output)

	// Non-retryable InvalidArgument must not retry.
	fakeExec.resultReqs = nil
	fakeExec.resultErr = status.Error(codes.InvalidArgument, "invalid or expired callback token")
	err = client.ReportFailure(ctx, "t1", "s1", "tok-expired", errors.New("failed"))
	require.Error(t, err)
	assert.Len(t, fakeExec.resultReqs, 1)
}

// TestExecutorServer_SubmitConcurrencyCapAndShutdown verifies MaxAsyncConcurrency rejects excess submits and shutdown cancels in-flight handlers.
func TestExecutorServer_SubmitConcurrencyCapAndShutdown(t *testing.T) {
	fakeExec := newFakeExecutionClient()
	s := New(Config{NodeID: "worker-cap", MaxAsyncConcurrency: 1})
	s.execClient = fakeExec

	started := make(chan struct{}, 1)
	Register(s, "long.block", func(ctx context.Context, _ struct{}) (string, error) {
		started <- struct{}{}
		<-ctx.Done()
		return "", ctx.Err()
	})

	srv := &ExecutorServer{Sdk: s}
	resp1, err := srv.Submit(context.Background(), &pb.SubmitRequest{
		FuncName:      "long.block",
		TaskId:        "t-1",
		SubtaskId:     "s-1",
		CallbackToken: "tok-1",
	})
	require.NoError(t, err)
	assert.True(t, resp1.Accepted)

	<-started

	// Second concurrent Submit must be rejected while slot is occupied.
	resp2, err := srv.Submit(context.Background(), &pb.SubmitRequest{
		FuncName:      "long.block",
		TaskId:        "t-2",
		SubtaskId:     "s-2",
		CallbackToken: "tok-2",
	})
	require.NoError(t, err)
	assert.False(t, resp2.Accepted)
	assert.Contains(t, resp2.Error, "worker busy")

	// Triggering SDK shutdown cancels the in-flight handler instead of hanging forever.
	s.shutdownCancel()
	s.asyncWG.Wait()
}

// TestExecutorServer_SubmitZombieCancelledOnNonRetryableKeepalive verifies invalid-token keepalive error cancels the handler.
func TestExecutorServer_SubmitZombieCancelledOnNonRetryableKeepalive(t *testing.T) {
	fakeExec := newFakeExecutionClient()
	fakeExec.progressErr = status.Error(codes.InvalidArgument, "invalid or expired callback token")

	s := New(Config{NodeID: "worker-zombie"})
	s.execClient = fakeExec

	cancelledCh := make(chan struct{}, 1)
	Register(s, "long.zombie", func(ctx context.Context, _ struct{}) (string, error) {
		<-ctx.Done()
		cancelledCh <- struct{}{}
		return "", ctx.Err()
	})

	srv := &ExecutorServer{Sdk: s}
	resp, err := srv.Submit(context.Background(), &pb.SubmitRequest{
		FuncName:            "long.zombie",
		TaskId:              "t-z",
		SubtaskId:           "s-z",
		CallbackToken:       "tok-stale",
		HeartbeatTimeoutSec: 3, // keepalive ticks every 1s
	})
	require.NoError(t, err)
	assert.True(t, resp.Accepted)

	select {
	case <-cancelledCh:
	case <-time.After(5 * time.Second):
		t.Fatal("expected zombie handler to be cancelled after non-retryable keepalive error")
	}
	s.asyncWG.Wait()
}
