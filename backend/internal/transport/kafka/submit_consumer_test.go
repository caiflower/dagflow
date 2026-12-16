package kafkatransport

import (
	"context"
	"errors"
	"net/http"
	"testing"
	"time"

	"github.com/IBM/sarama"
	"github.com/caiflower/common-tools/global"
	xkafka "github.com/caiflower/common-tools/kafka"
	"github.com/caiflower/common-tools/pkg/json"
	"github.com/caiflower/common-tools/web/common/e"
	"github.com/caiflower/dagflow/internal/config"
	"github.com/caiflower/dagflow/internal/service"
	"github.com/caiflower/dagflow/pkg/kafkamsg"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/trace"
)

type stubFlowRunner struct {
	lastReq *service.RunFlowReq
	exec    *service.Execution
	err     error
	calls   int
}

func (s *stubFlowRunner) Run(_ context.Context, req *service.RunFlowReq) (*service.Execution, error) {
	s.calls++
	s.lastReq = req
	if s.err != nil {
		return nil, s.err
	}
	if s.exec != nil {
		return s.exec, nil
	}
	return &service.Execution{ID: req.ExecutionID, FlowID: req.FlowID, TaskID: "t_123"}, nil
}

type stubDLQProducer struct {
	sentTopics []string
	sentKeys   []string
	sentValues [][]byte
	sendErr    error
	closed     bool
}

func (p *stubDLQProducer) Send(topic, key string, values ...interface{}) error {
	if p.sendErr != nil {
		return p.sendErr
	}
	for _, v := range values {
		p.sentTopics = append(p.sentTopics, topic)
		p.sentKeys = append(p.sentKeys, key)
		if b, ok := v.([]byte); ok {
			p.sentValues = append(p.sentValues, b)
		}
	}
	return nil
}

func (p *stubDLQProducer) AsyncSend(topic, key string, values ...interface{}) error {
	return p.Send(topic, key, values...)
}

func (p *stubDLQProducer) AddHook(_ xkafka.ProducerHook) {}
func (p *stubDLQProducer) Close()                        { p.closed = true }

type stubConsumer struct {
	listened bool
	closed   bool
}

func (c *stubConsumer) Listen(_ func(message interface{}) error, _ ...xkafka.DeadLetterHandler) {
	c.listened = true
}

func (c *stubConsumer) Close() { c.closed = true }

func TestKafkaSubmitDaemon_HandleMessage_Success(t *testing.T) {
	runner := &stubFlowRunner{}
	dlq := &stubDLQProducer{}
	d := NewKafkaSubmitDaemonWithClients(config.KafkaSubmitConfig{
		Enabled:        true,
		DLQTopic:       "dagflow.task.submit.dlq",
		IdempotencyTTL: 5 * time.Minute,
	}, runner, &stubConsumer{}, dlq)

	urgent := false
	payload, err := json.Marshal(kafkamsg.TaskSubmitMessage{
		Version:     kafkamsg.SchemaVersionV1,
		RequestID:   "req_001",
		ExecutionID: "exec_001",
		FlowID:      "flow_42",
		NodeInputs:  map[string]string{"n1": `{"k":"v"}`},
		Urgent:      &urgent,
	})
	require.NoError(t, err)

	msg := &sarama.ConsumerMessage{
		Topic:     "dagflow.task.submit",
		Partition: 2,
		Offset:    10,
		Key:       []byte("req_001"),
		Value:     payload,
	}

	require.NoError(t, d.HandleMessage(msg))
	assert.Equal(t, 1, runner.calls)
	require.NotNil(t, runner.lastReq)
	assert.Equal(t, "flow_42", runner.lastReq.FlowID)
	assert.Equal(t, "exec_001", runner.lastReq.ExecutionID)
	assert.Equal(t, "req_001", runner.lastReq.IdempotencyKey)
	assert.Equal(t, map[string]string{"n1": `{"k":"v"}`}, runner.lastReq.NodeInputs)
	require.NotNil(t, runner.lastReq.Urgent)
	assert.False(t, *runner.lastReq.Urgent)
	assert.Empty(t, dlq.sentValues)
}

func TestKafkaSubmitDaemon_HandleMessage_PermanentErrorsGoToDLQ(t *testing.T) {
	cases := []struct {
		name    string
		payload []byte
		runErr  error
	}{
		{
			name:    "invalid json",
			payload: []byte(`{bad json`),
		},
		{
			name:    "missing flow_id",
			payload: []byte(`{"version":"v1","request_id":"req_1"}`),
		},
		{
			name:    "flow not found",
			payload: []byte(`{"version":"v1","request_id":"req_2","flow_id":"missing"}`),
			runErr:  e.NewApiError(e.NotFound, "flow missing not found", nil),
		},
		{
			name:    "invalid dag",
			payload: []byte(`{"version":"v1","request_id":"req_3","flow_id":"bad_dag"}`),
			runErr:  e.NewApiError(e.InvalidArgument, "cycle detected", nil),
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			runner := &stubFlowRunner{err: tc.runErr}
			dlq := &stubDLQProducer{}
			d := NewKafkaSubmitDaemonWithClients(config.KafkaSubmitConfig{
				Enabled:  true,
				DLQTopic: "dagflow.task.submit.dlq",
			}, runner, &stubConsumer{}, dlq)

			msg := &sarama.ConsumerMessage{
				Topic:     "dagflow.task.submit",
				Partition: 1,
				Offset:    5,
				Key:       []byte("k1"),
				Value:     tc.payload,
			}

			// Permanent failures should be routed to DLQ and return nil so offset can be committed.
			require.NoError(t, d.HandleMessage(msg))
			require.Len(t, dlq.sentValues, 1)
			assert.Equal(t, "dagflow.task.submit.dlq", dlq.sentTopics[0])

			var dlqMsg kafkamsg.DeadLetterMessage
			require.NoError(t, json.Unmarshal(dlq.sentValues[0], &dlqMsg))
			assert.Equal(t, "permanent", dlqMsg.ErrorType)
			assert.Equal(t, "dagflow.task.submit", dlqMsg.SourceTopic)
			assert.Equal(t, int32(1), dlqMsg.SourcePartition)
			assert.Equal(t, int64(5), dlqMsg.SourceOffset)
			assert.Equal(t, string(tc.payload), dlqMsg.Payload)
		})
	}
}

func TestKafkaSubmitDaemon_HandleMessage_TransientErrorRetriesThenDLQ(t *testing.T) {
	runner := &stubFlowRunner{err: e.NewApiError(e.Internal, "db unavailable", nil)}
	dlq := &stubDLQProducer{}
	d := NewKafkaSubmitDaemonWithClients(config.KafkaSubmitConfig{
		Enabled:  true,
		DLQTopic: "dagflow.task.submit.dlq",
	}, runner, &stubConsumer{}, dlq)

	msg := &sarama.ConsumerMessage{
		Topic:     "dagflow.task.submit",
		Partition: 0,
		Offset:    99,
		Key:       []byte("req_retry"),
		Value:     []byte(`{"version":"v1","request_id":"req_retry","flow_id":"1"}`),
	}

	err := d.HandleMessage(msg)
	require.Error(t, err)
	assert.Empty(t, dlq.sentValues)

	// Simulate consumer calling DeadLetterHandler after retries are exhausted.
	require.NoError(t, d.HandleDeadLetter(msg, err))
	require.Len(t, dlq.sentValues, 1)

	var dlqMsg kafkamsg.DeadLetterMessage
	require.NoError(t, json.Unmarshal(dlq.sentValues[0], &dlqMsg))
	assert.Equal(t, "transient_exhausted", dlqMsg.ErrorType)
	assert.Contains(t, dlqMsg.Error, "db unavailable")
}

func TestKafkaSubmitDaemon_DLQSendFailurePreservesOriginalError(t *testing.T) {
	dlq := &stubDLQProducer{sendErr: errors.New("broker down")}
	d := NewKafkaSubmitDaemonWithClients(config.KafkaSubmitConfig{
		Enabled:  true,
		DLQTopic: "dagflow.task.submit.dlq",
	}, &stubFlowRunner{}, &stubConsumer{}, dlq)

	msg := &sarama.ConsumerMessage{
		Topic:     "dagflow.task.submit",
		Partition: 0,
		Offset:    7,
		Value:     []byte(`{invalid`),
	}

	err := d.HandleMessage(msg)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "send DLQ message")

	// When DLQ broker recovers and HandleDeadLetter runs, original permanent cause and type must be preserved.
	dlq.sendErr = nil
	require.NoError(t, d.HandleDeadLetter(msg, err))
	require.Len(t, dlq.sentValues, 1)

	var dlqMsg kafkamsg.DeadLetterMessage
	require.NoError(t, json.Unmarshal(dlq.sentValues[0], &dlqMsg))
	assert.Equal(t, dlqErrTypePermanent, dlqMsg.ErrorType)
	assert.Contains(t, dlqMsg.Error, "unmarshal submit message")
}

func TestIsPermanentRunError(t *testing.T) {
	assert.True(t, isPermanentRunError(e.NewApiError(e.InvalidArgument, "bad arg", nil)))
	assert.True(t, isPermanentRunError(e.NewApiError(e.NotFound, "missing", nil)))
	assert.True(t, isPermanentRunError(e.NewApiError(&e.ErrorCode{Code: http.StatusForbidden, Type: "Forbidden"}, "denied", nil)))

	assert.False(t, isPermanentRunError(e.NewApiError(e.Internal, "db down", nil)))
	assert.False(t, isPermanentRunError(e.NewApiError(&e.ErrorCode{Code: http.StatusRequestTimeout, Type: "Timeout"}, "timeout", nil)))
	assert.False(t, isPermanentRunError(e.NewApiError(&e.ErrorCode{Code: http.StatusTooManyRequests, Type: "TooManyRequests"}, "rate limited", nil)))
	assert.False(t, isPermanentRunError(e.NewApiError(&e.ErrorCode{Code: http.StatusServiceUnavailable, Type: "Unavailable"}, "unavailable", nil)))
	assert.False(t, isPermanentRunError(errors.New("generic transient error")))
}

func TestExtractTraceContext(t *testing.T) {
	traceIDHex := "4bf92f3577b34da6a3ce929d0e0e4736"
	spanIDHex := "00f067aa0ba902b7"
	headers := map[string]string{
		kafkamsg.HeaderTraceParent: "00-" + traceIDHex + "-" + spanIDHex + "-01",
	}
	ctx := extractTraceContext(context.Background(), headers)
	sc := trace.SpanContextFromContext(ctx)
	assert.True(t, sc.IsValid())
	assert.Equal(t, traceIDHex, sc.TraceID().String())
	assert.Equal(t, spanIDHex, sc.SpanID().String())
}

func TestKafkaSubmitDaemon_StartRequiresPreinitializedConsumer(t *testing.T) {
	d := NewKafkaSubmitDaemon(config.KafkaSubmitConfig{Enabled: true}, &stubFlowRunner{})
	err := d.Start()
	require.Error(t, err)
	assert.Contains(t, err.Error(), "consumer is not initialized")
}

func TestKafkaSubmitDaemon_StartAndClose(t *testing.T) {
	consumer := &stubConsumer{}
	dlq := &stubDLQProducer{}
	d := NewKafkaSubmitDaemonWithClients(config.KafkaSubmitConfig{
		Enabled: true,
	}, &stubFlowRunner{}, consumer, dlq)

	global.DefaultResourceManger.AddDaemon(d)

	done := make(chan error, 1)
	go func() {
		done <- d.Start()
	}()
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(time.Second):
		t.Fatal("KafkaSubmitDaemon.Start blocked (possible DefaultResourceManger spinlock deadlock)")
	}
	assert.True(t, consumer.listened)

	d.Close()
	d.Close() // Idempotent close must not panic.
	assert.True(t, consumer.closed)
	assert.True(t, dlq.closed)
}
