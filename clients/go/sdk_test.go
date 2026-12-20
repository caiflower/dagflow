package sdk

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	pb "github.com/caiflower/dagflow/api/proto/remoteexec"
)

func TestRegisterAndHandlerDispatch(t *testing.T) {
	s := New(Config{NodeID: "test"})

	type MyInput struct{ Value int }
	type MyOutput struct{ Result int }

	Register(s, "double", func(ctx context.Context, in MyInput) (MyOutput, error) {
		return MyOutput{Result: in.Value * 2}, nil
	})

	s.mu.RLock()
	handler, ok := s.handlers["double"]
	s.mu.RUnlock()
	require.True(t, ok, "handler should be registered")

	output, err := handler(context.Background(), []byte(`{"Value":21}`))
	require.NoError(t, err)
	assert.Equal(t, `{"Result":42}`, string(output))
}

func TestMissingFuncReturnsError(t *testing.T) {
	s := New(Config{NodeID: "test"})
	server := &ExecutorServer{Sdk: s}

	resp, err := server.Execute(context.Background(), &pb.ExecuteRequest{
		FuncName: "nonexistent",
		Input:    []byte(`{}`),
	})

	if err == nil {
		assert.Contains(t, resp.Error, "not registered")
	}
}

func TestMultipleFunctionsRegistered(t *testing.T) {
	s := New(Config{NodeID: "test"})

	type Empty struct{}
	Register(s, "funcA", func(ctx context.Context, in Empty) (Empty, error) { return Empty{}, nil })
	Register(s, "funcB", func(ctx context.Context, in Empty) (Empty, error) { return Empty{}, nil })
	Register(s, "funcC", func(ctx context.Context, in Empty) (Empty, error) { return Empty{}, nil })

	funcs := s.functionList()
	assert.Len(t, funcs, 3)
	assert.Contains(t, funcs, "funcA")
	assert.Contains(t, funcs, "funcB")
	assert.Contains(t, funcs, "funcC")
}

func TestNewClient(t *testing.T) {
	// Test client creation with a dummy address (won't connect, just tests construction)
	client, err := NewClient("localhost:50051")
	if err == nil {
		defer client.Close()
	}
	// Connection may fail, but client struct should be created
	assert.NotNil(t, client)
	assert.NotNil(t, client.Flow)
	assert.NotNil(t, client.Protocol)
	assert.NotNil(t, client.Execution)
}

// TestTwoLevelConcurrencyLimits verifies node-level and per-function concurrency enforcement for sync and mixed calls.
func TestTwoLevelConcurrencyLimits(t *testing.T) {
	s := New(Config{
		NodeID:         "worker-two-level",
		MaxConcurrency: 2,
	})
	s.execClient = newFakeExecutionClient()

	startedHeavy := make(chan struct{}, 2)
	releaseHeavy := make(chan struct{})
	Register(s, "heavy", func(ctx context.Context, _ struct{}) (string, error) {
		startedHeavy <- struct{}{}
		<-releaseHeavy
		return "heavy-ok", nil
	}, WithMaxConcurrency(1))

	startedLight := make(chan struct{}, 2)
	releaseLight := make(chan struct{})
	Register(s, "light", func(ctx context.Context, _ struct{}) (string, error) {
		startedLight <- struct{}{}
		<-releaseLight
		return "light-ok", nil
	}, WithMaxConcurrency(2))

	srv := &ExecutorServer{Sdk: s}

	// 1. Occupy heavy's per-function limit (1/1) and node limit (1/2).
	heavyDone := make(chan *pb.ExecuteResponse, 1)
	go func() {
		resp, _ := srv.Execute(context.Background(), &pb.ExecuteRequest{FuncName: "heavy"})
		heavyDone <- resp
	}()
	<-startedHeavy

	// Second heavy call must be rejected by per-function cap even though node still has 1 free slot.
	respHeavyBusy, err := srv.Execute(context.Background(), &pb.ExecuteRequest{FuncName: "heavy"})
	require.NoError(t, err)
	assert.True(t, respHeavyBusy.GetBusy())
	assert.Contains(t, respHeavyBusy.GetError(), "heavy")

	// 2. Occupy remaining node slot via light (node 2/2, light 1/2).
	lightDone := make(chan *pb.ExecuteResponse, 1)
	go func() {
		resp, _ := srv.Execute(context.Background(), &pb.ExecuteRequest{FuncName: "light"})
		lightDone <- resp
	}()
	<-startedLight

	// Active counts should reflect 2 total (1 heavy, 1 light).
	assert.Equal(t, int32(2), s.activeCount.Load())
	assert.Equal(t, map[string]int32{"heavy": 1, "light": 1}, s.funcActiveCountsMap())
	assert.Equal(t, map[string]int32{"heavy": 1, "light": 2}, s.funcMaxConcurrencyMap())

	// Second light call must be rejected by node total cap (2/2), and light's per-func slot must not leak.
	respNodeBusy, err := srv.Execute(context.Background(), &pb.ExecuteRequest{FuncName: "light"})
	require.NoError(t, err)
	assert.True(t, respNodeBusy.GetBusy())
	assert.Contains(t, respNodeBusy.GetError(), "node max concurrency")

	// Async Submit must also be rejected when node total cap is full.
	respAsyncBusy, err := srv.Submit(context.Background(), &pb.SubmitRequest{
		FuncName:      "light",
		TaskId:        "t1",
		SubtaskId:     "s1",
		CallbackToken: "tok1",
	})
	require.NoError(t, err)
	assert.False(t, respAsyncBusy.GetAccepted())
	assert.True(t, respAsyncBusy.GetBusy())

	// 3. Release heavy and light; subsequent calls must succeed and active count must return to 0.
	close(releaseHeavy)
	close(releaseLight)
	select {
	case r := <-heavyDone:
		assert.False(t, r.GetBusy())
		assert.Empty(t, r.GetError())
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for heavy handler")
	}
	select {
	case r := <-lightDone:
		assert.False(t, r.GetBusy())
		assert.Empty(t, r.GetError())
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for light handler")
	}

	assert.Equal(t, int32(0), s.activeCount.Load())
	assert.Empty(t, s.funcActiveCountsMap())
}
