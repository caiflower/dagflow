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

package kafkamsg

import (
	"errors"
	"strings"
)

const (
	// SchemaVersionV1 is the current Kafka task submission message schema version.
	SchemaVersionV1 = "v1"

	// MaxIdentifierLength matches the VARCHAR(64) column limit on execution_record.id and idempotency_key.
	MaxIdentifierLength = 64

	// HeaderTraceParent carries the W3C traceparent header for distributed tracing.
	HeaderTraceParent = "traceparent"
	// HeaderSource identifies the producer or SDK source.
	HeaderSource = "source"
)

// TaskSubmitMessage is the JSON payload sent to Kafka to asynchronously submit a DAGFlow execution.
type TaskSubmitMessage struct {
	Version     string            `json:"version"`
	RequestID   string            `json:"request_id"`
	ExecutionID string            `json:"execution_id,omitempty"`
	FlowID      string            `json:"flow_id"`
	NodeInputs  map[string]string `json:"node_inputs,omitempty"`
	Urgent      *bool             `json:"urgent,omitempty"`
	SubmittedAt int64             `json:"submitted_at,omitempty"`
}

// Validate verifies required fields and schema compatibility.
func (m *TaskSubmitMessage) Validate() error {
	if m == nil {
		return errors.New("message is nil")
	}
	if m.Version != "" && m.Version != SchemaVersionV1 {
		return errors.New("unsupported message version: " + m.Version)
	}
	if strings.TrimSpace(m.FlowID) == "" {
		return errors.New("flow_id is required")
	}
	reqID := strings.TrimSpace(m.RequestID)
	execID := strings.TrimSpace(m.ExecutionID)
	if reqID == "" && execID == "" {
		return errors.New("request_id or execution_id is required")
	}
	if len(reqID) > MaxIdentifierLength {
		return errors.New("request_id exceeds maximum length of 64")
	}
	if len(execID) > MaxIdentifierLength {
		return errors.New("execution_id exceeds maximum length of 64")
	}
	return nil
}

// IsUrgent returns whether the submitted task should be marked urgent (defaults to true).
func (m *TaskSubmitMessage) IsUrgent() bool {
	if m == nil || m.Urgent == nil {
		return true
	}
	return *m.Urgent
}

// EffectiveIdempotencyKey returns the key used to deduplicate retried or rebalanced deliveries.
func (m *TaskSubmitMessage) EffectiveIdempotencyKey() string {
	if m == nil {
		return ""
	}
	if key := strings.TrimSpace(m.RequestID); key != "" {
		return key
	}
	return strings.TrimSpace(m.ExecutionID)
}

// DeadLetterMessage wraps a failed Kafka task submission for DLQ inspection and replay.
type DeadLetterMessage struct {
	SourceTopic     string `json:"source_topic"`
	SourcePartition int32  `json:"source_partition"`
	SourceOffset    int64  `json:"source_offset"`
	Key             string `json:"key,omitempty"`
	Payload         string `json:"payload"`
	Error           string `json:"error"`
	ErrorType       string `json:"error_type"`
	FailedAt        int64  `json:"failed_at"`
}
