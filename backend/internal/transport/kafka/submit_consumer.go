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

package kafkatransport

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/IBM/sarama"
	"github.com/caiflower/common-tools/global"
	xkafka "github.com/caiflower/common-tools/kafka"
	kafkav2 "github.com/caiflower/common-tools/kafka/v2"
	ctotel "github.com/caiflower/common-tools/otel"
	"github.com/caiflower/common-tools/pkg/bean"
	"github.com/caiflower/common-tools/pkg/json"
	"github.com/caiflower/common-tools/pkg/logger"
	"github.com/caiflower/common-tools/web/common/e"
	"github.com/caiflower/dagflow/internal/config"
	"github.com/caiflower/dagflow/internal/service"
	"github.com/caiflower/dagflow/pkg/kafkamsg"
	"go.opentelemetry.io/otel/propagation"
)

const (
	dlqErrTypePermanent          = "permanent"
	dlqErrTypeTransientExhausted = "transient_exhausted"
)

// FlowRunner defines the submission capability required by KafkaSubmitDaemon.
type FlowRunner interface {
	Run(ctx context.Context, req *service.RunFlowReq) (*service.Execution, error)
}

// KafkaSubmitDaemon consumes task submission messages from Kafka and delegates them to ExecutionService.
type KafkaSubmitDaemon struct {
	cfg         config.KafkaSubmitConfig
	consumer    xkafka.Consumer
	dlqProducer xkafka.Producer
	runner      FlowRunner

	mu      sync.Mutex
	started bool
	closed  bool
}

// NewKafkaSubmitDaemon creates a KafkaSubmitDaemon using the given config and optional runner.
func NewKafkaSubmitDaemon(cfg config.KafkaSubmitConfig, runner FlowRunner) *KafkaSubmitDaemon {
	return &KafkaSubmitDaemon{
		cfg:    cfg.Normalized(),
		runner: runner,
	}
}

// NewKafkaSubmitDaemonWithClients creates a KafkaSubmitDaemon with injected consumer and DLQ producer.
func NewKafkaSubmitDaemonWithClients(
	cfg config.KafkaSubmitConfig,
	runner FlowRunner,
	consumer xkafka.Consumer,
	dlqProducer xkafka.Producer,
) *KafkaSubmitDaemon {
	return &KafkaSubmitDaemon{
		cfg:         cfg.Normalized(),
		runner:      runner,
		consumer:    consumer,
		dlqProducer: dlqProducer,
	}
}

// Name returns the daemon resource name.
func (d *KafkaSubmitDaemon) Name() string { return "KafkaSubmitDaemon" }

// Order returns the graceful shutdown order (after HTTP/gRPC ingress, before TaskxDaemon).
func (d *KafkaSubmitDaemon) Order() int { return 60 }

// Start begins consuming submission messages using pre-initialized Kafka clients.
// Kafka clients must be constructed before DefaultResourceManger.Signal() to avoid spinlock reentry.
func (d *KafkaSubmitDaemon) Start() error {
	d.mu.Lock()
	defer d.mu.Unlock()

	if !d.cfg.Enabled {
		logger.Info("KafkaSubmitDaemon disabled by config, skipping start")
		return nil
	}
	if d.started {
		return nil
	}
	if d.runner == nil {
		d.runner = bean.GetBeanT[*service.ExecutionService]()
	}
	if d.runner == nil {
		return errors.New("KafkaSubmitDaemon: ExecutionService is not available")
	}
	if d.consumer == nil {
		return errors.New("KafkaSubmitDaemon: kafka consumer is not initialized")
	}

	d.consumer.Listen(d.HandleMessage, d.HandleDeadLetter)
	d.started = true
	logger.Infof("KafkaSubmitDaemon started (consumer=%s, dlqTopic=%s)", d.cfg.ConsumerName, d.cfg.DLQTopic)
	return nil
}

// Close stops consuming new messages before TaskxDaemon shuts down.
func (d *KafkaSubmitDaemon) Close() {
	d.mu.Lock()
	if d.closed {
		d.mu.Unlock()
		return
	}
	d.closed = true
	consumer := d.consumer
	dlqProducer := d.dlqProducer
	d.mu.Unlock()

	if consumer != nil {
		logger.Info("KafkaSubmitDaemon shutting down consumer...")
		consumer.Close()
	}
	if dlqProducer != nil {
		dlqProducer.Close()
	}
	logger.Info("KafkaSubmitDaemon stopped")
}

// HandleMessage processes a single Kafka message from the submission topic.
func (d *KafkaSubmitDaemon) HandleMessage(raw interface{}) error {
	meta, payload, headers, err := extractConsumerMessage(raw)
	if err != nil {
		logger.Errorf("KafkaSubmitDaemon: unexpected message type: %v", err)
		return d.publishDLQ(meta, payload, err, dlqErrTypePermanent)
	}

	var msg kafkamsg.TaskSubmitMessage
	if err := json.Unmarshal(payload, &msg); err != nil {
		cause := fmt.Errorf("unmarshal submit message: %w", err)
		logger.Warnf("KafkaSubmitDaemon: invalid JSON payload [topic=%s partition=%d offset=%d]: %v",
			meta.topic, meta.partition, meta.offset, err)
		return d.publishDLQ(meta, payload, cause, dlqErrTypePermanent)
	}

	if err := msg.Validate(); err != nil {
		logger.Warnf("KafkaSubmitDaemon: invalid message [topic=%s partition=%d offset=%d]: %v",
			meta.topic, meta.partition, meta.offset, err)
		return d.publishDLQ(meta, payload, err, dlqErrTypePermanent)
	}

	ctx, cancel := context.WithTimeout(extractTraceContext(context.Background(), headers), d.cfg.HandleTimeout)
	defer cancel()

	urgent := msg.IsUrgent()
	req := &service.RunFlowReq{
		FlowID:         msg.FlowID,
		NodeInputs:     msg.NodeInputs,
		ExecutionID:    msg.ExecutionID,
		IdempotencyKey: msg.EffectiveIdempotencyKey(),
		Urgent:         &urgent,
		IdempotencyTTL: d.cfg.IdempotencyTTL,
	}

	exec, err := d.runner.Run(ctx, req)
	if err != nil {
		if isPermanentRunError(err) {
			logger.Warnf("KafkaSubmitDaemon: permanent failure [flow=%s req=%s]: %v", msg.FlowID, msg.RequestID, err)
			return d.publishDLQ(meta, payload, err, dlqErrTypePermanent)
		}
		logger.Errorf("KafkaSubmitDaemon: transient failure [flow=%s req=%s], will retry: %v", msg.FlowID, msg.RequestID, err)
		return err
	}

	logger.Infof("KafkaSubmitDaemon: submitted execution=%s task=%s flow=%s req=%s [partition=%d offset=%d]",
		exec.ID, exec.TaskID, exec.FlowID, msg.RequestID, meta.partition, meta.offset)
	return nil
}

// HandleDeadLetter publishes messages that exhausted consumer retries into the configured DLQ topic.
func (d *KafkaSubmitDaemon) HandleDeadLetter(raw interface{}, cause error) error {
	meta, payload, _, _ := extractConsumerMessage(raw)
	errType := dlqErrTypeTransientExhausted
	originalCause := cause

	var dlqErr *dlqPublishError
	if errors.As(cause, &dlqErr) {
		errType = dlqErr.errType
		originalCause = dlqErr.originalCause
	}
	return d.publishDLQ(meta, payload, originalCause, errType)
}

func (d *KafkaSubmitDaemon) publishDLQ(meta msgMeta, payload []byte, cause error, errType string) error {
	if d.dlqProducer == nil || d.cfg.DLQTopic == "" {
		logger.Errorf("KafkaSubmitDaemon: dropping failed message (no DLQ producer configured) [topic=%s partition=%d offset=%d type=%s]: %v",
			meta.topic, meta.partition, meta.offset, errType, cause)
		return nil
	}

	dlqMsg := kafkamsg.DeadLetterMessage{
		SourceTopic:     meta.topic,
		SourcePartition: meta.partition,
		SourceOffset:    meta.offset,
		Key:             meta.key,
		Payload:         string(payload),
		Error:           errString(cause),
		ErrorType:       errType,
		FailedAt:        time.Now().UnixMilli(),
	}
	data, err := json.Marshal(dlqMsg)
	if err != nil {
		return &dlqPublishError{errType: errType, originalCause: cause, sendErr: fmt.Errorf("marshal DLQ message: %w", err)}
	}
	if err := d.dlqProducer.Send(d.cfg.DLQTopic, meta.key, data); err != nil {
		return &dlqPublishError{errType: errType, originalCause: cause, sendErr: fmt.Errorf("send DLQ message: %w", err)}
	}
	logger.Warnf("KafkaSubmitDaemon: routed failed message to DLQ [dlqTopic=%s sourceTopic=%s partition=%d offset=%d type=%s]",
		d.cfg.DLQTopic, meta.topic, meta.partition, meta.offset, errType)
	return nil
}

// RegisterKafkaSubmitDaemon constructs Kafka clients before Signal() and registers KafkaSubmitDaemon.
func RegisterKafkaSubmitDaemon() {
	cfg := config.Prop.KafkaSubmit.Normalized()
	if !cfg.Enabled {
		return
	}

	consumerCfg := config.DefaultConfig.GetKafkaConfigByName(cfg.ConsumerName)
	if consumerCfg == nil {
		panic(fmt.Sprintf("KafkaSubmitDaemon: kafka config %q not found in default.yaml", cfg.ConsumerName))
	}
	if strings.ToUpper(consumerCfg.Enable) != "TRUE" {
		panic(fmt.Sprintf("KafkaSubmitDaemon: kafka consumer %q is disabled in default.yaml", cfg.ConsumerName))
	}
	consumer := kafkav2.NewConsumerClient(*consumerCfg)

	var dlqProducer xkafka.Producer
	if cfg.DLQProducerName != "" {
		dlqCfg := config.DefaultConfig.GetKafkaConfigByName(cfg.DLQProducerName)
		if dlqCfg == nil {
			panic(fmt.Sprintf("KafkaSubmitDaemon: DLQ kafka config %q not found in default.yaml", cfg.DLQProducerName))
		}
		if strings.ToUpper(dlqCfg.Enable) != "TRUE" {
			panic(fmt.Sprintf("KafkaSubmitDaemon: DLQ kafka producer %q is disabled in default.yaml", cfg.DLQProducerName))
		}
		p := kafkav2.NewProducerClient(*dlqCfg)
		p.AddHook(ctotel.NewKafkaProducerHook())
		dlqProducer = p
	}

	d := NewKafkaSubmitDaemonWithClients(cfg, nil, consumer, dlqProducer)
	bean.AddBean(d)
	global.DefaultResourceManger.AddDaemon(d)
}

type dlqPublishError struct {
	errType       string
	originalCause error
	sendErr       error
}

func (e *dlqPublishError) Error() string {
	return e.sendErr.Error()
}

func (e *dlqPublishError) Unwrap() error {
	return e.sendErr
}

type msgMeta struct {
	topic     string
	partition int32
	offset    int64
	key       string
}

func extractConsumerMessage(raw interface{}) (msgMeta, []byte, map[string]string, error) {
	switch m := raw.(type) {
	case *sarama.ConsumerMessage:
		if m == nil {
			return msgMeta{}, nil, nil, errors.New("nil sarama.ConsumerMessage")
		}
		headers := make(map[string]string, len(m.Headers))
		for _, h := range m.Headers {
			if h != nil {
				headers[string(h.Key)] = string(h.Value)
			}
		}
		return msgMeta{
			topic:     m.Topic,
			partition: m.Partition,
			offset:    m.Offset,
			key:       string(m.Key),
		}, m.Value, headers, nil
	case []byte:
		return msgMeta{}, m, nil, nil
	default:
		return msgMeta{}, nil, nil, fmt.Errorf("unsupported kafka message type %T", raw)
	}
}

func extractTraceContext(ctx context.Context, headers map[string]string) context.Context {
	if len(headers) == 0 {
		return ctx
	}
	return propagation.TraceContext{}.Extract(ctx, propagation.MapCarrier(headers))
}

// isPermanentRunError returns true only for explicit non-retryable client/business error codes.
func isPermanentRunError(err error) bool {
	if err == nil {
		return false
	}
	var apiErr e.ApiError
	if !errors.As(err, &apiErr) {
		return false
	}
	switch apiErr.GetCode() {
	case http.StatusBadRequest,
		http.StatusUnauthorized,
		http.StatusForbidden,
		http.StatusNotFound,
		http.StatusMethodNotAllowed,
		http.StatusConflict,
		http.StatusUnprocessableEntity:
		return true
	default:
		return false
	}
}

func errString(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}
