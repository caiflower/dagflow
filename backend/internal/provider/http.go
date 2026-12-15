package provider

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/caiflower/dagflow/taskx/executor"
)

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

	timeout := 30 * time.Second
	if t, ok := config["timeout"].(float64); ok && t > 0 {
		timeout = time.Duration(t) * time.Second
	}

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
