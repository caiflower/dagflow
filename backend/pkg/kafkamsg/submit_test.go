package kafkamsg

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestTaskSubmitMessageValidate(t *testing.T) {
	t.Run("valid message", func(t *testing.T) {
		msg := &TaskSubmitMessage{
			Version:   SchemaVersionV1,
			RequestID: "req_1",
			FlowID:    "flow_1",
		}
		require.NoError(t, msg.Validate())
		assert.True(t, msg.IsUrgent())
		assert.Equal(t, "req_1", msg.EffectiveIdempotencyKey())
	})

	t.Run("fallback to execution_id as idempotency key", func(t *testing.T) {
		urgent := false
		msg := &TaskSubmitMessage{
			ExecutionID: "exec_1",
			FlowID:      "flow_1",
			Urgent:      &urgent,
		}
		require.NoError(t, msg.Validate())
		assert.False(t, msg.IsUrgent())
		assert.Equal(t, "exec_1", msg.EffectiveIdempotencyKey())
	})

	t.Run("missing flow_id", func(t *testing.T) {
		msg := &TaskSubmitMessage{RequestID: "req_1"}
		assert.Error(t, msg.Validate())
	})

	t.Run("missing both request_id and execution_id", func(t *testing.T) {
		msg := &TaskSubmitMessage{FlowID: "flow_1"}
		assert.Error(t, msg.Validate())
	})

	t.Run("unsupported version", func(t *testing.T) {
		msg := &TaskSubmitMessage{Version: "v99", RequestID: "req_1", FlowID: "flow_1"}
		assert.Error(t, msg.Validate())
	})

	t.Run("request_id exceeds 64 chars", func(t *testing.T) {
		longID := string(make([]byte, 65))
		for i := range longID {
			_ = i
		}
		buf := make([]byte, 65)
		for i := range buf {
			buf[i] = 'a'
		}
		msg := &TaskSubmitMessage{RequestID: string(buf), FlowID: "flow_1"}
		assert.Error(t, msg.Validate())
	})

	t.Run("execution_id exceeds 64 chars", func(t *testing.T) {
		buf := make([]byte, 65)
		for i := range buf {
			buf[i] = 'b'
		}
		msg := &TaskSubmitMessage{RequestID: "req_1", ExecutionID: string(buf), FlowID: "flow_1"}
		assert.Error(t, msg.Validate())
	})
}
