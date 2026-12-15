package kafka

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/IBM/sarama"
	"github.com/caiflower/dagflow/pkg/kafkamsg"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type fakeProducer struct {
	records     []ProducerRecord
	err         error
	batchErrIdx map[int]error
	closed      bool
}

func (f *fakeProducer) SendMessage(_ context.Context, record ProducerRecord) (SendMeta, error) {
	if f.err != nil {
		return SendMeta{}, f.err
	}
	f.records = append(f.records, record)
	return SendMeta{Partition: 3, Offset: int64(len(f.records) + 100)}, nil
}

func (f *fakeProducer) SendMessages(_ context.Context, records []ProducerRecord) ([]SendMeta, error) {
	if f.err != nil {
		return nil, f.err
	}
	metas := make([]SendMeta, 0, len(records))
	for i, r := range records {
		f.records = append(f.records, r)
		if _, failed := f.batchErrIdx[i]; failed {
			metas = append(metas, SendMeta{Partition: -1, Offset: -1})
		} else {
			metas = append(metas, SendMeta{Partition: 1, Offset: int64(len(f.records))})
		}
	}
	if len(f.batchErrIdx) > 0 {
		return metas, &BatchSendError{Failures: f.batchErrIdx}
	}
	return metas, nil
}

func (f *fakeProducer) Close() error {
	f.closed = true
	return nil
}

func TestSubmitter_Submit(t *testing.T) {
	fp := &fakeProducer{}
	s, err := NewSubmitterWithProducer("dagflow.task.submit", fp, WithSource("order-service"))
	require.NoError(t, err)

	urgent := false
	res, err := s.Submit(context.Background(), &SubmitRequest{
		FlowID:       "flow_100",
		NodeInputs:   map[string]string{"step1": `{"a":1}`},
		PartitionKey: "biz_key_1",
		Urgent:       &urgent,
		Headers:      map[string]string{kafkamsg.HeaderTraceParent: "00-abc-def-01"},
	})
	require.NoError(t, err)
	assert.Equal(t, "dagflow.task.submit", res.Topic)
	assert.Equal(t, int32(3), res.Partition)
	assert.Equal(t, int64(101), res.Offset)
	assert.NotEmpty(t, res.ExecutionID)
	assert.NotEmpty(t, res.RequestID)

	require.Len(t, fp.records, 1)
	rec := fp.records[0]
	assert.Equal(t, "dagflow.task.submit", rec.Topic)
	assert.Equal(t, "biz_key_1", rec.Key)
	assert.Equal(t, "order-service", rec.Headers[kafkamsg.HeaderSource])
	assert.Equal(t, "00-abc-def-01", rec.Headers[kafkamsg.HeaderTraceParent])

	var decoded kafkamsg.TaskSubmitMessage
	require.NoError(t, json.Unmarshal(rec.Value, &decoded))
	require.NoError(t, decoded.Validate())
	assert.Equal(t, kafkamsg.SchemaVersionV1, decoded.Version)
	assert.Equal(t, res.RequestID, decoded.RequestID)
	assert.Equal(t, res.ExecutionID, decoded.ExecutionID)
	assert.Equal(t, "flow_100", decoded.FlowID)
	assert.Equal(t, map[string]string{"step1": `{"a":1}`}, decoded.NodeInputs)
	assert.False(t, decoded.IsUrgent())
	assert.Greater(t, decoded.SubmittedAt, int64(0))

	require.NoError(t, s.Close())
	assert.True(t, fp.closed)
}

func TestSubmitter_SubmitBatch(t *testing.T) {
	fp := &fakeProducer{}
	s, err := NewSubmitterWithProducer("dagflow.task.submit", fp)
	require.NoError(t, err)

	results, err := s.SubmitBatch(context.Background(), []*SubmitRequest{
		{FlowID: "flow_1", RequestID: "req_1", ExecutionID: "exec_1"},
		{FlowID: "flow_2", RequestID: "req_2", ExecutionID: "exec_2"},
	})
	require.NoError(t, err)
	require.Len(t, results, 2)
	assert.Equal(t, "exec_1", results[0].ExecutionID)
	assert.Equal(t, int64(1), results[0].Offset)
	assert.Equal(t, "exec_2", results[1].ExecutionID)
	assert.Equal(t, int64(2), results[1].Offset)
	assert.Len(t, fp.records, 2)
}

func TestSubmitter_ValidationAndErrors(t *testing.T) {
	fp := &fakeProducer{}
	s, err := NewSubmitterWithProducer("dagflow.task.submit", fp)
	require.NoError(t, err)

	_, err = s.Submit(context.Background(), nil)
	assert.Error(t, err)

	_, err = s.Submit(context.Background(), &SubmitRequest{})
	assert.Error(t, err)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err = s.Submit(ctx, &SubmitRequest{FlowID: "flow_1"})
	assert.ErrorIs(t, err, context.Canceled)

	fp.err = errors.New("broker timeout")
	_, err = s.Submit(context.Background(), &SubmitRequest{FlowID: "flow_1"})
	assert.Error(t, err)
}

func TestSubmitter_SubmitBatch_PartialFailurePreservesResults(t *testing.T) {
	fp := &fakeProducer{
		batchErrIdx: map[int]error{1: errors.New("not enough replicas")},
	}
	s, err := NewSubmitterWithProducer("dagflow.task.submit", fp)
	require.NoError(t, err)

	results, err := s.SubmitBatch(context.Background(), []*SubmitRequest{
		{FlowID: "flow_1", RequestID: "req_1", ExecutionID: "exec_1"},
		{FlowID: "flow_2", RequestID: "req_2", ExecutionID: "exec_2"},
	})
	require.Error(t, err)
	require.Len(t, results, 2)
	assert.Equal(t, "exec_1", results[0].ExecutionID)
	assert.Equal(t, int64(1), results[0].Offset)
	assert.Equal(t, "exec_2", results[1].ExecutionID)

	var batchErr *BatchSubmitError
	require.ErrorAs(t, err, &batchErr)
	require.Len(t, batchErr.Items, 1)
	assert.Equal(t, 1, batchErr.Items[0].Index)
	assert.Equal(t, "exec_2", batchErr.Items[0].ExecutionID)
	assert.Contains(t, batchErr.Error(), "not enough replicas")
}

func TestBuildSaramaConfig(t *testing.T) {
	t.Run("zero-value RequiredAcks defaults to WaitForAll", func(t *testing.T) {
		scfg, err := buildSaramaConfig(Config{
			Brokers: []string{"127.0.0.1:9092"},
			Topic:   "dagflow.task.submit",
			Timeout: 5 * time.Second,
		})
		require.NoError(t, err)
		assert.Equal(t, sarama.WaitForAll, scfg.Producer.RequiredAcks)
		assert.Equal(t, 5*time.Second, scfg.Producer.Timeout)
		assert.Equal(t, 5*time.Second, scfg.Net.DialTimeout)
		assert.Equal(t, 5*time.Second, scfg.Net.ReadTimeout)
		assert.Equal(t, 5*time.Second, scfg.Net.WriteTimeout)
	})

	t.Run("explicit AckLocal and AckNone", func(t *testing.T) {
		scfg, err := buildSaramaConfig(Config{RequiredAcks: AckLocal})
		require.NoError(t, err)
		assert.Equal(t, sarama.WaitForLocal, scfg.Producer.RequiredAcks)

		scfg, err = buildSaramaConfig(Config{RequiredAcks: AckNone})
		require.NoError(t, err)
		assert.Equal(t, sarama.NoResponse, scfg.Producer.RequiredAcks)
	})

	t.Run("idempotent, compression, version, and PLAIN SASL", func(t *testing.T) {
		scfg, err := buildSaramaConfig(Config{
			Brokers:     []string{"127.0.0.1:9092"},
			Topic:       "dagflow.task.submit",
			Idempotent:  true,
			Compression: "snappy",
			Version:     "2.8.0",
			MaxRetries:  5,
			SASL: &SASLConfig{
				Mechanism: "PLAIN",
				Username:  "user",
				Password:  "pass",
			},
		})
		require.NoError(t, err)
		assert.True(t, scfg.Producer.Idempotent)
		assert.Equal(t, 1, scfg.Net.MaxOpenRequests)
		assert.Equal(t, sarama.WaitForAll, scfg.Producer.RequiredAcks)
		assert.Equal(t, sarama.CompressionSnappy, scfg.Producer.Compression)
		assert.Equal(t, 5, scfg.Producer.Retry.Max)
		assert.True(t, scfg.Net.SASL.Enable)
		assert.Equal(t, sarama.SASLMechanism(sarama.SASLTypePlaintext), scfg.Net.SASL.Mechanism)
	})

	t.Run("invalid configs fail fast", func(t *testing.T) {
		_, err := buildSaramaConfig(Config{Compression: "invalid"})
		assert.Error(t, err)

		_, err = buildSaramaConfig(Config{Version: "not-a-version"})
		assert.Error(t, err)

		_, err = buildSaramaConfig(Config{SASL: &SASLConfig{Username: "u"}})
		assert.Error(t, err)

		_, err = buildSaramaConfig(Config{SASL: &SASLConfig{Mechanism: "SCRAM-SHA-256", Username: "u", Password: "p"}})
		assert.Error(t, err)
	})
}
