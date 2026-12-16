package provider

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/caiflower/common-tools/pkg/json"
	"github.com/caiflower/dagflow/taskx/executor"
)

// HTTPFactory defines the HTTP protocol schema and creates HTTP ExecutorProviders.
type HTTPFactory struct{}

func (f *HTTPFactory) Name() string        { return "http" }
func (f *HTTPFactory) DisplayName() string { return "HTTP" }
func (f *HTTPFactory) Description() string { return "通过 HTTP REST API 调用远程服务" }

func (f *HTTPFactory) ConfigSchema() ConfigSchema {
	fields := []ConfigField{
		{Name: "url", Label: "请求地址", Type: "string", Required: true, Description: "HTTP 请求 URL"},
		{Name: "method", Label: "请求方法", Type: "select", Required: true, Default: "POST", Options: []string{"GET", "POST", "PUT", "DELETE"}},
		{Name: "headers", Label: "请求头", Type: "textarea", Required: false, Description: "JSON 格式的请求头"},
		{Name: "timeout", Label: "超时时间(秒)", Type: "number", Required: false, Default: "30"},
	}
	fields = append(fields, commonAsyncFields()...)
	fields = append(fields, commonRetryFields()...)
	return ConfigSchema{Fields: fields}
}

func (f *HTTPFactory) Create(config map[string]any) (executor.ExecutorProvider, error) {
	return newHTTPProvider(config)
}

type httpProvider struct {
	url              string
	method           string
	headers          map[string]string
	timeout          time.Duration
	execMode         string
	taskTimeout      time.Duration
	heartbeatTimeout time.Duration
}

func newHTTPProvider(config map[string]any) (*httpProvider, error) {
	url, _ := config["url"].(string)
	if url == "" {
		return nil, fmt.Errorf("HTTP provider requires 'url' in config")
	}
	method, _ := config["method"].(string)
	if method == "" {
		method = "POST"
	}

	headers := map[string]string{"Content-Type": "application/json"}
	if h, ok := config["headers"].(map[string]any); ok {
		for k, v := range h {
			if s, ok := v.(string); ok {
				headers[k] = s
			}
		}
	}

	timeout := parseTimeoutSeconds(config, 30*time.Second)
	execMode, _ := config["execMode"].(string)
	if execMode == "" {
		execMode = "sync"
	}
	if execMode != "sync" && execMode != "async" {
		return nil, fmt.Errorf("HTTP provider invalid execMode %q: must be 'sync' or 'async'", execMode)
	}
	taskTimeout := parseDurationFieldSeconds(config, "taskTimeout", 30*time.Minute)
	heartbeatTimeout := parseDurationFieldSeconds(config, "heartbeatTimeout", 120*time.Second)

	return &httpProvider{
		url:              url,
		method:           method,
		headers:          headers,
		timeout:          timeout,
		execMode:         execMode,
		taskTimeout:      taskTimeout,
		heartbeatTimeout: heartbeatTimeout,
	}, nil
}

func (p *httpProvider) Execute(ctx context.Context, data *executor.TaskData) (any, error) {
	ctx, cancel := context.WithTimeout(ctx, p.timeout)
	defer cancel()

	var body io.Reader
	if data != nil && data.Input != "" {
		body = strings.NewReader(data.Input)
	} else if data != nil && len(data.Subtasks) > 0 {
		inputBytes, _ := json.Marshal(data.Subtasks)
		body = bytes.NewReader(inputBytes)
	} else {
		body = strings.NewReader("{}")
	}

	req, err := http.NewRequestWithContext(ctx, p.method, p.url, body)
	if err != nil {
		return nil, fmt.Errorf("create request: %w", err)
	}
	for k, v := range p.headers {
		req.Header.Set(k, v)
	}
	if p.execMode == "async" && data != nil {
		req.Header.Set("X-Dagflow-Task-Id", data.TaskId)
		req.Header.Set("X-Dagflow-Subtask-Id", data.SubTaskId)
		req.Header.Set("X-Dagflow-Callback-Token", data.CallbackToken)
	}

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("HTTP request to %s failed: %w", p.url, err)
	}
	defer resp.Body.Close()

	respBody, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("read response: %w", err)
	}

	if resp.StatusCode >= 400 {
		return nil, fmt.Errorf("HTTP %d: %s", resp.StatusCode, string(respBody))
	}

	if p.execMode == "async" {
		receipt := &executor.AsyncReceipt{
			HeartbeatTimeout: p.heartbeatTimeout,
			Timeout:          p.taskTimeout,
		}
		if data != nil {
			receipt.CallbackToken = data.CallbackToken
		}
		var bodyMap map[string]any
		if err := json.Unmarshal(respBody, &bodyMap); err == nil {
			if extID, ok := bodyMap["externalId"].(string); ok {
				receipt.ExternalID = extID
			} else if extID, ok := bodyMap["jobId"].(string); ok {
				receipt.ExternalID = extID
			}
		}
		return receipt, nil
	}

	var result map[string]any
	if err := json.Unmarshal(respBody, &result); err != nil {
		return map[string]any{"status": resp.StatusCode, "body": string(respBody)}, nil
	}
	return result, nil
}

func (p *httpProvider) Protocol() executor.Protocol { return executor.ProtocolHTTP }

func (p *httpProvider) IsAsync() bool { return p.execMode == "async" }

func (p *httpProvider) ProviderConfig() map[string]any {
	return map[string]any{
		"url":              p.url,
		"method":           p.method,
		"timeout":          int(p.timeout.Seconds()),
		"execMode":         p.execMode,
		"taskTimeout":      int(p.taskTimeout.Seconds()),
		"heartbeatTimeout": int(p.heartbeatTimeout.Seconds()),
	}
}
