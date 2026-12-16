package tests

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"

	ctotel "github.com/caiflower/common-tools/otel"
	"github.com/caiflower/common-tools/pkg/json"
	"github.com/caiflower/common-tools/web"
	webconfig "github.com/caiflower/common-tools/web/app/server/config"
	httptransport "github.com/caiflower/dagflow/internal/transport/http"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	otelapi "go.opentelemetry.io/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
)

var initTestOTelOnce sync.Once

func newTestHTTPEngine(t *testing.T) http.Handler {
	t.Helper()

	engine := web.Default(
		webconfig.WithName("dagflow-http-test"),
		webconfig.WithAddr("127.0.0.1:0"),
	)
	httptransport.RegisterRoutes(engine, httptransport.Handlers{
		Flow:         env.flowGrpcSvc,
		Protocol:     env.protoGrpcSvc,
		Execution:    env.execGrpcSvc,
		NodeRegistry: env.nodeReg,
	})
	return engine.Handler()
}

func enableInMemoryOTel(t *testing.T) *tracetest.SpanRecorder {
	t.Helper()

	// Initialize common-tools/otel once in enabled mode with a local stub endpoint
	// so ctotel.IsEnabled() returns true; then attach an in-memory SpanRecorder.
	initTestOTelOnce.Do(func() {
		otlpStub := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusOK)
		}))
		ctotel.Init(ctotel.Config{
			Enabled:       true,
			Endpoint:      otlpStub.URL,
			Protocol:      "http",
			ServiceName:   "dagflow-integration-test",
			DeploymentEnv: "test",
		})
	})

	recorder := tracetest.NewSpanRecorder()
	prevProvider := otelapi.GetTracerProvider()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
	otelapi.SetTracerProvider(provider)
	t.Cleanup(func() {
		_ = provider.Shutdown(t.Context())
		otelapi.SetTracerProvider(prevProvider)
	})
	return recorder
}

// TestHTTPRouterWithOTelEnabled verifies RESTful routes, CORS headers, 404 mapping, and OTel span recording.
func TestHTTPRouterWithOTelEnabled(t *testing.T) {
	resetTestState(t)
	recorder := enableInMemoryOTel(t)
	require.True(t, ctotel.IsEnabled())

	handler := newTestHTTPEngine(t)

	// 1. Health endpoint must return 200, include CORS trace headers, and record an OTel server span.
	healthReq := httptest.NewRequest(http.MethodGet, "/api/v1/health", nil)
	healthRec := httptest.NewRecorder()
	handler.ServeHTTP(healthRec, healthReq)
	assert.Equal(t, http.StatusOK, healthRec.Code, healthRec.Body.String())
	assert.Contains(t, healthRec.Body.String(), `"dagflow"`)
	assert.Contains(t, healthRec.Header().Get("Access-Control-Allow-Headers"), "traceparent")
	assert.Contains(t, healthRec.Header().Get("Access-Control-Allow-Headers"), "tracestate")

	// 2. Full RESTful Flow CRUD over HTTP gRPC-bridged routes.
	createBody := `{
		"name": "http-api-flow",
		"description": "created via http router",
		"nodes": [
			{"id": "start", "name": "Start", "type": "start"},
			{"id": "n1", "name": "Step 1", "type": "task", "protocol": "http", "config": {"url": "http://example.com/step1"}},
			{"id": "end", "name": "End", "type": "end"}
		],
		"edges": [
			{"id": "e1", "source": "start", "target": "n1"},
			{"id": "e2", "source": "n1", "target": "end"}
		]
	}`
	createReq := httptest.NewRequest(http.MethodPost, "/api/v1/flows", bytes.NewBufferString(createBody))
	createReq.Header.Set("Content-Type", "application/json")
	createRec := httptest.NewRecorder()
	handler.ServeHTTP(createRec, createReq)
	require.Equal(t, http.StatusOK, createRec.Code, createRec.Body.String())

	var created struct {
		Data struct {
			Flow struct {
				ID   string `json:"id"`
				Name string `json:"name"`
			} `json:"flow"`
		} `json:"data"`
	}
	require.NoError(t, json.Unmarshal(createRec.Body.Bytes(), &created))
	flowID := created.Data.Flow.ID
	flowName := created.Data.Flow.Name
	require.NotEmpty(t, flowID, createRec.Body.String())
	assert.Equal(t, "http-api-flow", flowName)

	getReq := httptest.NewRequest(http.MethodGet, "/api/v1/flows/"+flowID, nil)
	getRec := httptest.NewRecorder()
	handler.ServeHTTP(getRec, getReq)
	assert.Equal(t, http.StatusOK, getRec.Code, getRec.Body.String())
	assert.Contains(t, getRec.Body.String(), "http-api-flow")

	listReq := httptest.NewRequest(http.MethodGet, "/api/v1/flows", nil)
	listRec := httptest.NewRecorder()
	handler.ServeHTTP(listRec, listReq)
	assert.Equal(t, http.StatusOK, listRec.Code, listRec.Body.String())
	assert.Contains(t, listRec.Body.String(), flowID)

	delReq := httptest.NewRequest(http.MethodDelete, "/api/v1/flows/"+flowID, nil)
	delRec := httptest.NewRecorder()
	handler.ServeHTTP(delRec, delReq)
	assert.Equal(t, http.StatusOK, delRec.Code, delRec.Body.String())

	// 4. Non-existent execution must map to HTTP 404.
	notFoundReq := httptest.NewRequest(http.MethodGet, "/api/v1/executions/exec-not-found", nil)
	notFoundRec := httptest.NewRecorder()
	handler.ServeHTTP(notFoundRec, notFoundReq)
	assert.Equal(t, http.StatusNotFound, notFoundRec.Code, notFoundRec.Body.String())

	// 5. Verify OTel middleware recorded spans for the HTTP requests.
	spans := recorder.Ended()
	assert.GreaterOrEqual(t, len(spans), 6)

	var foundHealthSpan, foundCreateFlowSpan bool
	for _, sp := range spans {
		var method, route string
		for _, attr := range sp.Attributes() {
			switch string(attr.Key) {
			case "http.method":
				method = attr.Value.AsString()
			case "http.route":
				route = attr.Value.AsString()
			}
		}
		if method == http.MethodGet && route == "/api/v1/health" {
			foundHealthSpan = true
		}
		if method == http.MethodPost && route == "/api/v1/flows" {
			foundCreateFlowSpan = true
		}
	}
	assert.True(t, foundHealthSpan, "expected OTel span for GET /api/v1/health")
	assert.True(t, foundCreateFlowSpan, "expected OTel span for POST /api/v1/flows")
}
