/*
 * Copyright 2026 caiflower Authors
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package kafka

import (
	"context"
	"crypto/rand"
	"crypto/tls"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/IBM/sarama"
	"github.com/caiflower/dagflow/pkg/kafkamsg"
)

const (
	defaultSubmitTimeout = 10 * time.Second
	defaultSourceHeader  = "dagflow-go-sdk"
)

// AckMode specifies the broker acknowledgement level. Zero value defaults to AckAll (WaitForAll).
type AckMode int

const (
	// AckAll waits for all in-sync replicas to acknowledge (default).
	AckAll AckMode = iota
	// AckLocal waits only for the partition leader to acknowledge.
	AckLocal
	// AckNone does not wait for any broker acknowledgement.
	AckNone
)

// SASLConfig configures SASL authentication for the Kafka producer.
type SASLConfig struct {
	Mechanism string // PLAIN (default), SCRAM-SHA-256, SCRAM-SHA-512
	Username  string
	Password  string
	// SCRAMClientGeneratorFunc is required when Mechanism is SCRAM-SHA-256 or SCRAM-SHA-512.
	SCRAMClientGeneratorFunc func() sarama.SCRAMClient
}

// Config configures the DAGFlow Kafka task submitter.
type Config struct {
	Brokers      []string
	Topic        string
	RequiredAcks AckMode       // Defaults to AckAll (WaitForAll)
	Idempotent   bool          // Enables Kafka idempotent producer (forces WaitForAll and MaxOpenRequests=1)
	Compression  string        // none, gzip, snappy, lz4, zstd
	Timeout      time.Duration // Applied to Producer.Timeout and Net dial/read/write timeouts (default 10s)
	MaxRetries   int           // Producer retry max attempts (0 uses sarama default of 3)
	Version      string        // Optional Kafka cluster version, e.g. "2.8.0"
	ClientID     string
	SASL         *SASLConfig
	TLS          *tls.Config
}

// ProducerRecord represents a single outbound Kafka record for custom Producer implementations.
type ProducerRecord struct {
	Topic   string
	Key     string
	Value   []byte
	Headers map[string]string
}

// SendMeta holds broker acknowledgement metadata for a produced record.
type SendMeta struct {
	Partition int32
	Offset    int64
}

// BatchSendError describes per-item delivery failures returned by Producer.SendMessages.
type BatchSendError struct {
	Failures map[int]error
}

func (e *BatchSendError) Error() string {
	parts := make([]string, 0, len(e.Failures))
	for idx, err := range e.Failures {
		parts = append(parts, fmt.Sprintf("[%d] %v", idx, err))
	}
	return fmt.Sprintf("kafka batch send failed (%d errors): %s", len(e.Failures), strings.Join(parts, "; "))
}

// BatchSubmitItemError captures a single failed entry within SubmitBatch.
type BatchSubmitItemError struct {
	Index       int
	ExecutionID string
	RequestID   string
	Err         error
}

// BatchSubmitError is returned by SubmitBatch when one or more items fail to deliver.
// Callers still receive the slice of SubmitResult containing generated IDs and offsets for succeeded items.
type BatchSubmitError struct {
	Items []BatchSubmitItemError
}

func (e *BatchSubmitError) Error() string {
	parts := make([]string, 0, len(e.Items))
	for _, item := range e.Items {
		parts = append(parts, fmt.Sprintf("[%d exec=%s req=%s] %v", item.Index, item.ExecutionID, item.RequestID, item.Err))
	}
	return fmt.Sprintf("submit batch failed (%d errors): %s", len(e.Items), strings.Join(parts, "; "))
}

// Producer abstracts the underlying Kafka producer so callers can inject a custom implementation.
type Producer interface {
	SendMessage(ctx context.Context, record ProducerRecord) (SendMeta, error)
	SendMessages(ctx context.Context, records []ProducerRecord) ([]SendMeta, error)
	Close() error
}

// SubmitRequest describes an asynchronous DAGFlow execution request sent over Kafka.
type SubmitRequest struct {
	FlowID       string
	NodeInputs   map[string]string
	RequestID    string // Idempotency key; auto-generated if empty.
	ExecutionID  string // Pre-generated execution ID for status polling; auto-generated if empty.
	PartitionKey string // Kafka partition key; defaults to RequestID.
	Urgent       *bool  // Defaults to true when nil.
	Headers      map[string]string
}

// SubmitResult contains the generated identifiers and Kafka delivery metadata.
type SubmitResult struct {
	ExecutionID string
	RequestID   string
	Topic       string
	Partition   int32
	Offset      int64
}

// Option customizes a Submitter.
type Option func(*Submitter)

// WithSource sets the source header attached to outgoing Kafka messages.
func WithSource(source string) Option {
	return func(s *Submitter) {
		if strings.TrimSpace(source) != "" {
			s.source = source
		}
	}
}

// WithIDGenerator overrides the random ID generator used for RequestID and ExecutionID.
func WithIDGenerator(fn func(prefix string) string) Option {
	return func(s *Submitter) {
		if fn != nil {
			s.idGen = fn
		}
	}
}

// Submitter publishes DAGFlow task submission messages to Kafka.
type Submitter struct {
	topic    string
	producer Producer
	source   string
	idGen    func(prefix string) string
}

// NewSubmitter creates a Submitter backed by a sarama SyncProducer.
func NewSubmitter(cfg Config, opts ...Option) (*Submitter, error) {
	if len(cfg.Brokers) == 0 {
		return nil, errors.New("kafka brokers must not be empty")
	}
	if strings.TrimSpace(cfg.Topic) == "" {
		return nil, errors.New("kafka topic must not be empty")
	}

	scfg, err := buildSaramaConfig(cfg)
	if err != nil {
		return nil, err
	}

	sp, err := sarama.NewSyncProducer(cfg.Brokers, scfg)
	if err != nil {
		return nil, fmt.Errorf("create kafka sync producer: %w", err)
	}

	return NewSubmitterWithProducer(cfg.Topic, &saramaProducer{sp: sp}, opts...)
}

// NewSubmitterWithProducer creates a Submitter using a caller-provided Producer.
func NewSubmitterWithProducer(topic string, producer Producer, opts ...Option) (*Submitter, error) {
	if strings.TrimSpace(topic) == "" {
		return nil, errors.New("kafka topic must not be empty")
	}
	if producer == nil {
		return nil, errors.New("kafka producer must not be nil")
	}
	s := &Submitter{
		topic:    topic,
		producer: producer,
		source:   defaultSourceHeader,
		idGen:    generateID,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(s)
		}
	}
	return s, nil
}

// Submit encodes and sends a single task submission message synchronously to Kafka.
func (s *Submitter) Submit(ctx context.Context, req *SubmitRequest) (*SubmitResult, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	rec, res, err := s.buildRecord(req)
	if err != nil {
		return nil, err
	}

	meta, err := s.producer.SendMessage(ctx, rec)
	if err != nil {
		return nil, fmt.Errorf("send kafka submit message: %w", err)
	}
	res.Partition = meta.Partition
	res.Offset = meta.Offset
	return res, nil
}

// SubmitBatch encodes and sends multiple task submission messages to Kafka in a single batch call.
// On partial delivery failure, results still contains the generated IDs and delivery metadata for succeeded items,
// and the returned error is a *BatchSubmitError detailing each failed index.
func (s *Submitter) SubmitBatch(ctx context.Context, reqs []*SubmitRequest) ([]*SubmitResult, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if len(reqs) == 0 {
		return []*SubmitResult{}, nil
	}

	records := make([]ProducerRecord, 0, len(reqs))
	results := make([]*SubmitResult, 0, len(reqs))
	for i, req := range reqs {
		rec, res, err := s.buildRecord(req)
		if err != nil {
			return nil, fmt.Errorf("request[%d]: %w", i, err)
		}
		records = append(records, rec)
		results = append(results, res)
	}

	metas, err := s.producer.SendMessages(ctx, records)
	for i := range results {
		if i < len(metas) {
			results[i].Partition = metas[i].Partition
			results[i].Offset = metas[i].Offset
		}
	}
	if err != nil {
		var batchSendErr *BatchSendError
		if errors.As(err, &batchSendErr) {
			items := make([]BatchSubmitItemError, 0, len(batchSendErr.Failures))
			for i, res := range results {
				if itemErr, failed := batchSendErr.Failures[i]; failed {
					items = append(items, BatchSubmitItemError{
						Index:       i,
						ExecutionID: res.ExecutionID,
						RequestID:   res.RequestID,
						Err:         itemErr,
					})
				}
			}
			return results, &BatchSubmitError{Items: items}
		}
		return results, fmt.Errorf("send kafka submit batch: %w", err)
	}
	return results, nil
}

// Close flushes and closes the underlying Kafka producer.
func (s *Submitter) Close() error {
	if s == nil || s.producer == nil {
		return nil
	}
	return s.producer.Close()
}

func (s *Submitter) buildRecord(req *SubmitRequest) (ProducerRecord, *SubmitResult, error) {
	if req == nil {
		return ProducerRecord{}, nil, errors.New("submit request is nil")
	}
	flowID := strings.TrimSpace(req.FlowID)
	if flowID == "" {
		return ProducerRecord{}, nil, errors.New("flow_id is required")
	}

	reqID := strings.TrimSpace(req.RequestID)
	if reqID == "" {
		reqID = s.idGen("req")
	}
	execID := strings.TrimSpace(req.ExecutionID)
	if execID == "" {
		execID = s.idGen("exec")
	}
	key := strings.TrimSpace(req.PartitionKey)
	if key == "" {
		key = reqID
	}

	msg := kafkamsg.TaskSubmitMessage{
		Version:     kafkamsg.SchemaVersionV1,
		RequestID:   reqID,
		ExecutionID: execID,
		FlowID:      flowID,
		NodeInputs:  req.NodeInputs,
		Urgent:      req.Urgent,
		SubmittedAt: time.Now().UnixMilli(),
	}
	if err := msg.Validate(); err != nil {
		return ProducerRecord{}, nil, err
	}
	payload, err := json.Marshal(msg)
	if err != nil {
		return ProducerRecord{}, nil, fmt.Errorf("marshal submit message: %w", err)
	}

	headers := make(map[string]string, len(req.Headers)+1)
	headers[kafkamsg.HeaderSource] = s.source
	for k, v := range req.Headers {
		headers[k] = v
	}

	rec := ProducerRecord{
		Topic:   s.topic,
		Key:     key,
		Value:   payload,
		Headers: headers,
	}
	res := &SubmitResult{
		ExecutionID: execID,
		RequestID:   reqID,
		Topic:       s.topic,
	}
	return rec, res, nil
}

func buildSaramaConfig(cfg Config) (*sarama.Config, error) {
	scfg := sarama.NewConfig()
	scfg.Producer.Return.Successes = true
	scfg.Producer.Return.Errors = true

	if cfg.ClientID != "" {
		scfg.ClientID = cfg.ClientID
	} else {
		scfg.ClientID = defaultSourceHeader
	}

	timeout := cfg.Timeout
	if timeout <= 0 {
		timeout = defaultSubmitTimeout
	}
	scfg.Producer.Timeout = timeout
	scfg.Net.DialTimeout = timeout
	scfg.Net.ReadTimeout = timeout
	scfg.Net.WriteTimeout = timeout

	if cfg.MaxRetries > 0 {
		scfg.Producer.Retry.Max = cfg.MaxRetries
	}

	if cfg.Version != "" {
		ver, err := sarama.ParseKafkaVersion(cfg.Version)
		if err != nil {
			return nil, fmt.Errorf("invalid kafka version %q: %w", cfg.Version, err)
		}
		scfg.Version = ver
	}

	if cfg.Idempotent {
		scfg.Producer.Idempotent = true
		scfg.Net.MaxOpenRequests = 1
		scfg.Producer.RequiredAcks = sarama.WaitForAll
	} else {
		switch cfg.RequiredAcks {
		case AckAll:
			scfg.Producer.RequiredAcks = sarama.WaitForAll
		case AckLocal:
			scfg.Producer.RequiredAcks = sarama.WaitForLocal
		case AckNone:
			scfg.Producer.RequiredAcks = sarama.NoResponse
		default:
			return nil, fmt.Errorf("unsupported required acks mode %d", cfg.RequiredAcks)
		}
	}

	switch strings.ToLower(cfg.Compression) {
	case "", "none":
		scfg.Producer.Compression = sarama.CompressionNone
	case "gzip":
		scfg.Producer.Compression = sarama.CompressionGZIP
	case "snappy":
		scfg.Producer.Compression = sarama.CompressionSnappy
	case "lz4":
		scfg.Producer.Compression = sarama.CompressionLZ4
	case "zstd":
		scfg.Producer.Compression = sarama.CompressionZSTD
	default:
		return nil, fmt.Errorf("unsupported compression type %q", cfg.Compression)
	}

	if cfg.SASL != nil {
		if strings.TrimSpace(cfg.SASL.Username) == "" || cfg.SASL.Password == "" {
			return nil, errors.New("sasl username and password are required when SASL is configured")
		}
		scfg.Net.SASL.Enable = true
		scfg.Net.SASL.User = cfg.SASL.Username
		scfg.Net.SASL.Password = cfg.SASL.Password
		mech := sarama.SASLMechanism(cfg.SASL.Mechanism)
		if mech == "" {
			mech = sarama.SASLTypePlaintext
		}
		scfg.Net.SASL.Mechanism = mech
		switch mech {
		case sarama.SASLTypePlaintext:
		case sarama.SASLTypeSCRAMSHA256, sarama.SASLTypeSCRAMSHA512:
			if cfg.SASL.SCRAMClientGeneratorFunc == nil {
				return nil, fmt.Errorf("sasl mechanism %q requires SCRAMClientGeneratorFunc", mech)
			}
			scfg.Net.SASL.SCRAMClientGeneratorFunc = cfg.SASL.SCRAMClientGeneratorFunc
		default:
			return nil, fmt.Errorf("unsupported sasl mechanism %q", mech)
		}
	}

	if cfg.TLS != nil {
		scfg.Net.TLS.Enable = true
		scfg.Net.TLS.Config = cfg.TLS
	}

	if err := scfg.Validate(); err != nil {
		return nil, fmt.Errorf("invalid sarama config: %w", err)
	}
	return scfg, nil
}

type saramaProducer struct {
	sp sarama.SyncProducer
}

func (p *saramaProducer) SendMessage(_ context.Context, record ProducerRecord) (SendMeta, error) {
	pm := toSaramaMessage(record)
	partition, offset, err := p.sp.SendMessage(pm)
	if err != nil {
		return SendMeta{}, err
	}
	return SendMeta{Partition: partition, Offset: offset}, nil
}

func (p *saramaProducer) SendMessages(_ context.Context, records []ProducerRecord) ([]SendMeta, error) {
	pms := make([]*sarama.ProducerMessage, len(records))
	for i, r := range records {
		pm := toSaramaMessage(r)
		pm.Metadata = i
		pms[i] = pm
	}
	err := p.sp.SendMessages(pms)

	metas := make([]SendMeta, len(pms))
	for i, pm := range pms {
		metas[i] = SendMeta{Partition: pm.Partition, Offset: pm.Offset}
	}
	if err == nil {
		return metas, nil
	}

	var producerErrs sarama.ProducerErrors
	if errors.As(err, &producerErrs) {
		failures := make(map[int]error, len(producerErrs))
		for _, pe := range producerErrs {
			if pe == nil {
				continue
			}
			idx := -1
			if pe.Msg != nil {
				if m, ok := pe.Msg.Metadata.(int); ok {
					idx = m
				}
			}
			failures[idx] = pe.Err
		}
		return metas, &BatchSendError{Failures: failures}
	}
	return metas, err
}

func (p *saramaProducer) Close() error {
	return p.sp.Close()
}

func toSaramaMessage(record ProducerRecord) *sarama.ProducerMessage {
	pm := &sarama.ProducerMessage{
		Topic: record.Topic,
		Value: sarama.ByteEncoder(record.Value),
	}
	if record.Key != "" {
		pm.Key = sarama.StringEncoder(record.Key)
	}
	if len(record.Headers) > 0 {
		pm.Headers = make([]sarama.RecordHeader, 0, len(record.Headers))
		for k, v := range record.Headers {
			pm.Headers = append(pm.Headers, sarama.RecordHeader{
				Key:   []byte(k),
				Value: []byte(v),
			})
		}
	}
	return pm
}

func generateID(prefix string) string {
	var b [12]byte
	if _, err := rand.Read(b[:]); err != nil {
		return fmt.Sprintf("%s_%d", prefix, time.Now().UnixNano())
	}
	return fmt.Sprintf("%s_%s", prefix, hex.EncodeToString(b[:]))
}
