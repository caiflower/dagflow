package provider

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"
)

const (
	defaultScriptHTTPTimeout   = 10 * time.Second
	defaultScriptHTTPMaxBytes  = 1 << 20 // 1 MiB
	defaultScriptHTTPMaxRedirs = 5
)

type scriptHTTPPolicy struct {
	AllowPrivate   bool
	AllowedHosts   []string
	MaxRespBytes   int64
	DefaultTimeout time.Duration
}

func newScriptHTTPClient(policy scriptHTTPPolicy) (*http.Client, *http.Transport) {
	dialer := &net.Dialer{
		Timeout:   5 * time.Second,
		KeepAlive: 30 * time.Second,
	}

	transport := &http.Transport{
		Proxy:             nil,
		DisableKeepAlives: true,
		DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
			host, port, err := net.SplitHostPort(addr)
			if err != nil {
				return nil, fmt.Errorf("invalid target address %q: %w", addr, err)
			}
			if !policy.isHostExplicitlyAllowed(host) {
				ips, err := net.DefaultResolver.LookupIPAddr(ctx, host)
				if err != nil {
					return nil, fmt.Errorf("resolve host %q: %w", host, err)
				}
				if len(ips) == 0 {
					return nil, fmt.Errorf("no IP addresses resolved for %q", host)
				}
				allowedIPs := make([]net.IP, 0, len(ips))
				for _, ipAddr := range ips {
					if !policy.AllowPrivate && isBlockedIP(ipAddr.IP) {
						return nil, fmt.Errorf("blocked SSRF target %s (%s)", host, ipAddr.IP.String())
					}
					allowedIPs = append(allowedIPs, ipAddr.IP)
				}
				// Dial validated IPs directly in order to prevent DNS rebinding while supporting dual-stack fallback.
				var lastErr error
				for _, ip := range allowedIPs {
					conn, dialErr := dialer.DialContext(ctx, network, net.JoinHostPort(ip.String(), port))
					if dialErr == nil {
						return conn, nil
					}
					lastErr = dialErr
				}
				return nil, lastErr
			}
			return dialer.DialContext(ctx, network, addr)
		},
		ForceAttemptHTTP2:     true,
		TLSHandshakeTimeout:   5 * time.Second,
		ExpectContinueTimeout: 1 * time.Second,
	}

	client := &http.Client{
		Transport: transport,
		CheckRedirect: func(req *http.Request, via []*http.Request) error {
			if len(via) >= defaultScriptHTTPMaxRedirs {
				return errors.New("stopped after too many redirects")
			}
			if req.URL.Scheme != "http" && req.URL.Scheme != "https" {
				return fmt.Errorf("unsupported redirect scheme %q", req.URL.Scheme)
			}
			return nil
		},
	}
	return client, transport
}

func (p scriptHTTPPolicy) isHostExplicitlyAllowed(host string) bool {
	if len(p.AllowedHosts) == 0 {
		return false
	}
	h := strings.ToLower(strings.TrimSpace(host))
	for _, allowed := range p.AllowedHosts {
		pattern := strings.ToLower(strings.TrimSpace(allowed))
		if pattern == "" {
			continue
		}
		if pattern == h {
			return true
		}
		if strings.HasPrefix(pattern, "*.") && strings.HasSuffix(h, pattern[1:]) {
			return true
		}
	}
	return false
}

func isBlockedIP(ip net.IP) bool {
	if ip == nil {
		return true
	}
	if ip.IsLoopback() || ip.IsPrivate() || ip.IsLinkLocalUnicast() ||
		ip.IsLinkLocalMulticast() || ip.IsMulticast() || ip.IsUnspecified() {
		return true
	}
	// Block additional reserved ranges: 0.0.0.0/8, CGNAT 100.64.0.0/10, 169.254.0.0/16,
	// IETF 192.0.0.0/24, benchmark 198.18.0.0/15, reserved/broadcast 240.0.0.0/4.
	if ip4 := ip.To4(); ip4 != nil {
		if ip4[0] == 0 {
			return true
		}
		if ip4[0] == 100 && ip4[1] >= 64 && ip4[1] <= 127 {
			return true
		}
		if ip4[0] == 169 && ip4[1] == 254 {
			return true
		}
		if ip4[0] == 192 && ip4[1] == 0 && ip4[2] == 0 {
			return true
		}
		if ip4[0] == 198 && (ip4[1] == 18 || ip4[1] == 19) {
			return true
		}
		if ip4[0] >= 240 {
			return true
		}
		return false
	}
	// Block NAT64 well-known prefix 64:ff9b::/96.
	if ip16 := ip.To16(); ip16 != nil && ip16[0] == 0x00 && ip16[1] == 0x64 && ip16[2] == 0xff && ip16[3] == 0x9b {
		return true
	}
	return false
}

func executeScriptHTTPRequest(ctx context.Context, policy scriptHTTPPolicy, method, rawURL string, headers map[string]string, body any, timeoutMs int64) (map[string]any, error) {
	rawURL = strings.TrimSpace(rawURL)
	if rawURL == "" {
		return nil, errors.New("http request requires 'url'")
	}
	parsed, err := url.Parse(rawURL)
	if err != nil {
		return nil, fmt.Errorf("invalid url: %w", err)
	}
	if parsed.Scheme != "http" && parsed.Scheme != "https" {
		return nil, fmt.Errorf("unsupported url scheme %q: only http and https are allowed", parsed.Scheme)
	}
	if parsed.Hostname() == "" {
		return nil, errors.New("url hostname is required")
	}

	method = strings.ToUpper(strings.TrimSpace(method))
	if method == "" {
		method = http.MethodGet
	}

	var bodyReader io.Reader
	hasContentType := false
	for k := range headers {
		if strings.EqualFold(k, "Content-Type") {
			hasContentType = true
			break
		}
	}

	if body != nil {
		switch v := body.(type) {
		case string:
			bodyReader = strings.NewReader(v)
		case []byte:
			bodyReader = bytes.NewReader(v)
		default:
			b, err := json.Marshal(v)
			if err != nil {
				return nil, fmt.Errorf("marshal request body: %w", err)
			}
			bodyReader = bytes.NewReader(b)
			if !hasContentType {
				if headers == nil {
					headers = map[string]string{}
				}
				headers["Content-Type"] = "application/json"
			}
		}
	}

	reqTimeout := policy.DefaultTimeout
	if reqTimeout <= 0 {
		reqTimeout = defaultScriptHTTPTimeout
	}
	if timeoutMs > 0 {
		reqTimeout = time.Duration(timeoutMs) * time.Millisecond
	}
	reqCtx, cancel := context.WithTimeout(ctx, reqTimeout)
	defer cancel()

	req, err := http.NewRequestWithContext(reqCtx, method, parsed.String(), bodyReader)
	if err != nil {
		return nil, fmt.Errorf("create http request: %w", err)
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}

	client, transport := newScriptHTTPClient(policy)
	defer transport.CloseIdleConnections()
	resp, err := client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("http request failed: %w", err)
	}
	defer resp.Body.Close()

	maxBytes := policy.MaxRespBytes
	if maxBytes <= 0 {
		maxBytes = defaultScriptHTTPMaxBytes
	}
	limited := io.LimitReader(resp.Body, maxBytes+1)
	respBytes, err := io.ReadAll(limited)
	if err != nil {
		return nil, fmt.Errorf("read http response: %w", err)
	}
	if int64(len(respBytes)) > maxBytes {
		return nil, fmt.Errorf("http response exceeded limit of %d bytes", maxBytes)
	}

	respHeaders := make(map[string]string, len(resp.Header))
	for k, vals := range resp.Header {
		if len(vals) > 0 {
			respHeaders[strings.ToLower(k)] = strings.Join(vals, ", ")
		}
	}

	result := map[string]any{
		"status":  resp.StatusCode,
		"ok":      resp.StatusCode >= 200 && resp.StatusCode < 300,
		"headers": respHeaders,
		"body":    string(respBytes),
	}
	var parsedJSON any
	if len(respBytes) > 0 && json.Unmarshal(respBytes, &parsedJSON) == nil {
		result["json"] = parsedJSON
	}
	return result, nil
}
