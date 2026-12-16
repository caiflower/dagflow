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
	return ConfigSchema{
		Fields: append([]ConfigField{
			{Name: "url", Label: "请求地址", Type: "string", Required: true, Description: "HTTP 请求 URL"},
			{Name: "method", Label: "请求方法", Type: "select", Required: true, Default: "POST", Options: []string{"GET", "POST", "PUT", "DELETE"}},
			{Name: "headers", Label: "请求头", Type: "textarea", Required: false, Description: "JSON 格式的请求头"},
			{Name: "timeout", Label: "超时时间(秒)", Type: "number", Required: false, Default: "30"},
		}, commonRetryFields()...),
	}
}

func (f *HTTPFactory) Create(config map[string]any) (executor.ExecutorProvider, error) {
	return newHTTPProvider(config)
}

type httpProvider struct {
	url     string
	method  string
	headers map[string]string
	timeout time.Duration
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

	return &httpProvider{
		url:     url,
		method:  method,
		headers: headers,
		timeout: timeout,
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

	var result map[string]any
	if err := json.Unmarshal(respBody, &result); err != nil {
		return map[string]any{"status": resp.StatusCode, "body": string(respBody)}, nil
	}
	return result, nil
}

func (p *httpProvider) Protocol() executor.Protocol { return executor.ProtocolHTTP }
