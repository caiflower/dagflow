package tests

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/IBM/sarama"
	"github.com/alicebob/miniredis/v2"
	xkafka "github.com/caiflower/common-tools/kafka"
	"github.com/caiflower/common-tools/pkg/json"
	v2 "github.com/caiflower/common-tools/redis/v2"
	"github.com/caiflower/dagflow/internal/config"
	kafkatransport "github.com/caiflower/dagflow/internal/transport/kafka"
	"github.com/caiflower/dagflow/internal/service"
	"github.com/caiflower/dagflow/pkg/kafkamsg"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type recordingDLQProducer struct {
	messages []kafkamsg.DeadLetterMessage
}

func (p *recordingDLQProducer) Send(_ string, _ string, values ...interface{}) error {
	for _, v := range values {
		if b, ok := v.([]byte); ok {
			var dlq kafkamsg.DeadLetterMessage
			if err := json.Unmarshal(b, &dlq); err == nil {
				p.messages = append(p.messages, dlq)
			}
		}
	}
	return nil
}

func (p *recordingDLQProducer) AsyncSend(topic, key string, values ...interface{}) error {
	return p.Send(topic, key, values...)
}

func (p *recordingDLQProducer) AddHook(_ xkafka.ProducerHook) {}
func (p *recordingDLQProducer) Close()                        {}

// TestKafkaSubmitIntegration_EndToEndAndIdempotency verifies Kafka message submission,
// status lookup by pre-generated ExecutionID, deduplication on duplicate delivery, and DLQ routing.
func TestKafkaSubmitIntegration_EndToEndAndIdempotency(t *testing.T) {
	resetTestState(t)
	ctx := context.Background()
	service.SetExecutionRedisClient(env.redisClient)

	nodes, edges := sampleLinearNodes(t)
	flow, err := env.flowSvc.Create(ctx, &service.CreateFlowReq{
		Name:  "kafka-submit-itest-flow",
		Nodes: nodes,
		Edges: edges,
	})
	require.NoError(t, err)

	dlq := &recordingDLQProducer{}
	kafkaDaemon := kafkatransport.NewKafkaSubmitDaemonWithClients(
		config.KafkaSubmitConfig{
			Enabled:        true,
			DLQTopic:       "dagflow.task.submit.dlq",
			IdempotencyTTL: time.Minute,
		},
		env.execSvc,
		nil,
		dlq,
	)

	execID := "exec_kafka_itest_001"
	reqID := "req_kafka_itest_001"
	payload, err := json.Marshal(kafkamsg.TaskSubmitMessage{
		Version:     kafkamsg.SchemaVersionV1,
		RequestID:   reqID,
		ExecutionID: execID,
		FlowID:      flow.ID,
		NodeInputs:  map[string]string{"local-echo": `{"msg":"hello kafka"}`},
	})
	require.NoError(t, err)

	msg := &sarama.ConsumerMessage{
		Topic:     "dagflow.task.submit",
		Partition: 0,
		Offset:    1,
		Key:       []byte(reqID),
		Value:     payload,
	}

	// First delivery submits the task and persists ExecutionRecord with pre-generated ExecutionID.
	require.NoError(t, kafkaDaemon.HandleMessage(msg))

	finalExec := waitForExecutionTerminal(t, execID, 15*time.Second)
	assert.Equal(t, execID, finalExec.ID)
	assert.Equal(t, flow.ID, finalExec.FlowID)
	assert.Equal(t, "succeeded", finalExec.State)
	assert.NotEmpty(t, finalExec.TaskID)

	// Duplicate delivery (simulating Kafka rebalance / redelivery) must deduplicate to the same task.
	require.NoError(t, kafkaDaemon.HandleMessage(msg))

	exec2, err := env.execSvc.GetStatus(ctx, execID)
	require.NoError(t, err)
	assert.Equal(t, finalExec.TaskID, exec2.TaskID)

	execs, total, err := env.execSvc.ListExecutions(ctx, 1, 10, flow.ID)
	require.NoError(t, err)
	assert.Equal(t, 1, total)
	require.Len(t, execs, 1)
	assert.Equal(t, execID, execs[0].ID)

	// Non-existent flow should be routed to DLQ without returning an error.
	badPayload, err := json.Marshal(kafkamsg.TaskSubmitMessage{
		Version:   kafkamsg.SchemaVersionV1,
		RequestID: "req_kafka_missing_flow",
		FlowID:    "non_existent_flow_id",
	})
	require.NoError(t, err)
	require.NoError(t, kafkaDaemon.HandleMessage(&sarama.ConsumerMessage{
		Topic:     "dagflow.task.submit",
		Partition: 0,
		Offset:    2,
		Key:       []byte("req_kafka_missing_flow"),
		Value:     badPayload,
	}))
	require.Len(t, dlq.messages, 1)
	assert.Equal(t, "permanent", dlq.messages[0].ErrorType)
	assert.Contains(t, dlq.messages[0].Error, "not found")
}

// TestKafkaSubmitIntegration_ConcurrentRedelivery verifies that concurrent deliveries of the same
// Kafka message only create a single execution record and never double-submit to taskx.
func TestKafkaSubmitIntegration_ConcurrentRedelivery(t *testing.T) {
	resetTestState(t)
	ctx := context.Background()
	service.SetExecutionRedisClient(env.redisClient)

	nodes, edges := sampleLinearNodes(t)
	flow, err := env.flowSvc.Create(ctx, &service.CreateFlowReq{
		Name:  "kafka-concurrent-idem-flow",
		Nodes: nodes,
		Edges: edges,
	})
	require.NoError(t, err)

	kafkaDaemon := kafkatransport.NewKafkaSubmitDaemonWithClients(
		config.KafkaSubmitConfig{
			Enabled:        true,
			DLQTopic:       "dagflow.task.submit.dlq",
			IdempotencyTTL: 30 * time.Second,
		},
		env.execSvc,
		nil,
		&recordingDLQProducer{},
	)

	execID := "exec_kafka_concurrent_001"
	reqID := "req_kafka_concurrent_001"
	payload, err := json.Marshal(kafkamsg.TaskSubmitMessage{
		Version:     kafkamsg.SchemaVersionV1,
		RequestID:   reqID,
		ExecutionID: execID,
		FlowID:      flow.ID,
	})
	require.NoError(t, err)

	const workers = 5
	startCh := make(chan struct{})
	var wg sync.WaitGroup
	errs := make([]error, workers)
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			<-startCh
			errs[idx] = kafkaDaemon.HandleMessage(&sarama.ConsumerMessage{
				Topic:     "dagflow.task.submit",
				Partition: 0,
				Offset:    int64(idx + 1),
				Key:       []byte(reqID),
				Value:     payload,
			})
		}(i)
	}
	close(startCh)
	wg.Wait()

	// At least one worker must succeed; any loser hitting the in-flight lock returns a retryable error.
	succeeded := 0
	for _, e := range errs {
		if e == nil {
			succeeded++
		}
	}
	assert.GreaterOrEqual(t, succeeded, 1)

	// Retrying the same message after the winner commits must always succeed idempotently.
	require.NoError(t, kafkaDaemon.HandleMessage(&sarama.ConsumerMessage{
		Topic:     "dagflow.task.submit",
		Partition: 0,
		Offset:    100,
		Key:       []byte(reqID),
		Value:     payload,
	}))

	finalExec := waitForExecutionTerminal(t, execID, 15*time.Second)
	assert.Equal(t, "succeeded", finalExec.State)

	execs, total, err := env.execSvc.ListExecutions(ctx, 1, 10, flow.ID)
	require.NoError(t, err)
	assert.Equal(t, 1, total)
	require.Len(t, execs, 1)
	assert.Equal(t, execID, execs[0].ID)
}

// TestKafkaSubmitIntegration_RedisUnavailableDegradesToDB verifies that a Redis outage does not
// block Kafka task submission and DB uniqueness still prevents duplicate execution.
func TestKafkaSubmitIntegration_RedisUnavailableDegradesToDB(t *testing.T) {
	resetTestState(t)
	ctx := context.Background()

	// Start a dedicated miniredis, connect, then stop it to simulate a runtime Redis outage.
	downMR, err := miniredis.Run()
	require.NoError(t, err)

	brokenRedis, err := v2.NewRedisClient(v2.Config{
		Name:  "dagflow-broken-redis",
		Addrs: []string{downMR.Addr()},
	})
	require.NoError(t, err)
	defer brokenRedis.Close()
	downMR.Close()

	service.SetExecutionRedisClient(brokenRedis)
	defer service.SetExecutionRedisClient(env.redisClient)

	nodes, edges := sampleLinearNodes(t)
	flow, err := env.flowSvc.Create(ctx, &service.CreateFlowReq{
		Name:  "kafka-redis-down-flow",
		Nodes: nodes,
		Edges: edges,
	})
	require.NoError(t, err)

	kafkaDaemon := kafkatransport.NewKafkaSubmitDaemonWithClients(
		config.KafkaSubmitConfig{
			Enabled:        true,
			DLQTopic:       "dagflow.task.submit.dlq",
			IdempotencyTTL: 30 * time.Second,
		},
		env.execSvc,
		nil,
		&recordingDLQProducer{},
	)

	execID := "exec_kafka_redis_down_001"
	reqID := "req_kafka_redis_down_001"
	payload, err := json.Marshal(kafkamsg.TaskSubmitMessage{
		Version:     kafkamsg.SchemaVersionV1,
		RequestID:   reqID,
		ExecutionID: execID,
		FlowID:      flow.ID,
	})
	require.NoError(t, err)

	msg := &sarama.ConsumerMessage{
		Topic:     "dagflow.task.submit",
		Partition: 0,
		Offset:    1,
		Key:       []byte(reqID),
		Value:     payload,
	}

	require.NoError(t, kafkaDaemon.HandleMessage(msg))
	finalExec := waitForExecutionTerminal(t, execID, 15*time.Second)
	assert.Equal(t, "succeeded", finalExec.State)

	// Duplicate delivery while Redis is still down must deduplicate via DB unique index.
	require.NoError(t, kafkaDaemon.HandleMessage(msg))
	execs, total, err := env.execSvc.ListExecutions(ctx, 1, 10, flow.ID)
	require.NoError(t, err)
	assert.Equal(t, 1, total)
	require.Len(t, execs, 1)
}
