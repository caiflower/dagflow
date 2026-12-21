package monitor

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/caiflower/dagflow/internal/config"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestGrafanaQueryProviderTasksAndCache verifies batch querying, extra_labels injection, frame parsing, and caching.
func TestGrafanaQueryProviderTasksAndCache(t *testing.T) {
	var hits atomic.Int32
	var capturedAuth string
	var capturedExprs map[string]string

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		capturedAuth = r.Header.Get("Authorization")
		assert.Equal(t, "/api/ds/query", r.URL.Path)

		var req grafanaDSQueryRequest
		require.NoError(t, json.NewDecoder(r.Body).Decode(&req))
		capturedExprs = make(map[string]string, len(req.Queries))
		for _, q := range req.Queries {
			capturedExprs[q.RefID] = q.Expr
		}

		nowMs := float64(time.Now().UnixMilli())
		resp := map[string]any{
			"results": map[string]any{
				"queue_p95": map[string]any{
					"frames": []any{
						map[string]any{
							"schema": map[string]any{
								"fields": []any{
									map[string]any{"name": "Time", "type": "time"},
									map[string]any{"name": "Value", "type": "number"},
								},
							},
							"data": map[string]any{
								"values": []any{[]any{nowMs}, []any{1.25}},
							},
						},
					},
				},
				"exec_p95": map[string]any{
					"frames": []any{
						map[string]any{
							"schema": map[string]any{
								"fields": []any{
									map[string]any{"name": "Time", "type": "time"},
									map[string]any{"name": "Value", "type": "number"},
								},
							},
							"data": map[string]any{
								"values": []any{[]any{nowMs}, []any{4.5}},
							},
						},
					},
				},
				"concurrency": map[string]any{
					"frames": []any{
						map[string]any{
							"schema": map[string]any{
								"fields": []any{
									map[string]any{"name": "Time", "type": "time"},
									map[string]any{"name": "Value", "type": "number", "labels": map[string]string{"state": "running"}},
								},
							},
							"data": map[string]any{
								"values": []any{[]any{nowMs}, []any{12.0}},
							},
						},
					},
				},
				"completed_by_state": map[string]any{
					"frames": []any{
						map[string]any{
							"schema": map[string]any{
								"fields": []any{
									map[string]any{"name": "Time", "type": "time"},
									map[string]any{"name": "Value", "type": "number", "labels": map[string]string{"state": "succeeded"}},
									map[string]any{"name": "Value", "type": "number", "labels": map[string]string{"state": "failed"}},
								},
							},
							"data": map[string]any{
								"values": []any{[]any{nowMs}, []any{90.0}, []any{10.0}},
							},
						},
					},
				},
			},
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(resp)
	}))
	defer srv.Close()

	provider := NewGrafanaQueryProvider(config.GrafanaMonitorConfig{
		BaseURL:       srv.URL,
		Token:         "test-token",
		DatasourceUID: "prom-1",
		ExtraLabels:   map[string]string{"env": "prod", "job": "dagflow"},
		CacheTTL:      30 * time.Second,
	})

	now := time.Now()
	params := QueryParams{
		From:     now.Add(-time.Hour),
		To:       now,
		Step:     30 * time.Second,
		FlowName: "video-flow",
	}

	res1, err := provider.QueryTasks(context.Background(), params)
	require.NoError(t, err)
	assert.True(t, res1.Configured)
	assert.Equal(t, "Bearer test-token", capturedAuth)
	assert.Contains(t, capturedExprs["concurrency"], `env="prod"`)
	assert.Contains(t, capturedExprs["concurrency"], `job="dagflow"`)
	assert.Contains(t, capturedExprs["concurrency"], `task_name="video-flow"`)
	assert.InDelta(t, 12.0, res1.Summary.ActiveConcurrency, 0.001)
	assert.InDelta(t, 1.25, res1.Summary.QueueP95Sec, 0.001)
	assert.InDelta(t, 4.5, res1.Summary.ExecP95Sec, 0.001)
	assert.InDelta(t, 90.0, res1.Summary.SuccessRate, 0.001)

	// Second call within TTL must hit in-memory cache.
	_, err = provider.QueryTasks(context.Background(), params)
	require.NoError(t, err)
	assert.Equal(t, int32(1), hits.Load())
}

// TestBuiltinProviderUnconfiguredWithoutDB verifies NewQueryProvider returns unconfigured builtin provider when db is nil.
func TestBuiltinProviderUnconfiguredWithoutDB(t *testing.T) {
	p := NewQueryProvider(config.MonitorConfig{Provider: "builtin"}, nil)
	assert.Equal(t, "builtin", p.Name())
	assert.False(t, p.Configured())

	res, err := p.QueryTasks(context.Background(), QueryParams{})
	require.NoError(t, err)
	assert.False(t, res.Configured)
	assert.NotEmpty(t, res.Warning)
}
