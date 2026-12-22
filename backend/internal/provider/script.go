package provider

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/caiflower/common-tools/pkg/logger"
	"github.com/caiflower/dagflow/taskx/executor"
	"github.com/dop251/goja"
)

const (
	defaultScriptTimeout        = 10 * time.Second
	defaultScriptMaxTimeout     = 60 * time.Second
	defaultScriptMaxConcurrency = 32
	defaultScriptMaxLogBytes    = 16 * 1024
)

// EnvVarResolver resolves encrypted group-scoped environment variables at script execution time.
type EnvVarResolver interface {
	Resolve(ctx context.Context, groupID string, keys []string) (map[string]string, error)
}

// ScriptRuntimeOptions configures global limits and HTTP policy for the in-process goja sandbox.
type ScriptRuntimeOptions struct {
	Enabled          bool
	MaxTimeout       time.Duration
	MaxConcurrency   int
	MaxLogBytes      int
	AllowHTTP        bool
	AllowPrivateHTTP bool
	AllowedHTTPHosts []string
	HTTPMaxRespBytes int64
}

func (o ScriptRuntimeOptions) normalized() ScriptRuntimeOptions {
	res := o
	if res.MaxTimeout <= 0 {
		res.MaxTimeout = defaultScriptMaxTimeout
	}
	if res.MaxConcurrency <= 0 {
		res.MaxConcurrency = defaultScriptMaxConcurrency
	}
	if res.MaxLogBytes <= 0 {
		res.MaxLogBytes = defaultScriptMaxLogBytes
	}
	if res.HTTPMaxRespBytes <= 0 {
		res.HTTPMaxRespBytes = defaultScriptHTTPMaxBytes
	}
	return res
}

var (
	scriptRuntimeMu  sync.RWMutex
	scriptEnvRes     EnvVarResolver
	scriptOpts       = ScriptRuntimeOptions{Enabled: true, AllowHTTP: true}.normalized()
	scriptSem        = make(chan struct{}, defaultScriptMaxConcurrency)
)

// SetEnvVarResolver configures the shared group env var resolver used by script providers.
func SetEnvVarResolver(r EnvVarResolver) {
	scriptRuntimeMu.Lock()
	defer scriptRuntimeMu.Unlock()
	scriptEnvRes = r
}

// SetScriptRuntimeOptions updates global sandbox limits and HTTP policy for script providers.
func SetScriptRuntimeOptions(opts ScriptRuntimeOptions) {
	norm := opts.normalized()
	scriptRuntimeMu.Lock()
	defer scriptRuntimeMu.Unlock()
	scriptOpts = norm
	scriptSem = make(chan struct{}, norm.MaxConcurrency)
}

func getScriptRuntime() (EnvVarResolver, ScriptRuntimeOptions, chan struct{}) {
	scriptRuntimeMu.RLock()
	defer scriptRuntimeMu.RUnlock()
	return scriptEnvRes, scriptOpts, scriptSem
}

// ScriptFactory defines the script protocol schema and creates goja-backed ExecutorProviders.
type ScriptFactory struct{}

func (f *ScriptFactory) Name() string        { return "script" }
func (f *ScriptFactory) DisplayName() string { return "Local Script (JS)" }
func (f *ScriptFactory) Description() string {
	return "在进程内 JS 沙箱（goja）中执行轻量脚本，支持绑定 Group 加密环境变量与受控同步 HTTP 请求"
}

func (f *ScriptFactory) ConfigSchema() ConfigSchema {
	fields := []ConfigField{
		{
			Name:        "code",
			Label:       "脚本代码 (JavaScript)",
			Type:        "textarea",
			Required:    true,
			Description: "函数体代码，可直接 return 结果；可用变量：input、subtasks、env、ctx、log、http、utils",
		},
		{
			Name:        "envKeys",
			Label:       "绑定加密环境变量",
			Type:        "string",
			Required:    false,
			Description: "逗号分隔的 Group 加密变量名（如 API_KEY,WEBHOOK_URL），执行时按需解密注入 env 对象",
		},
		{
			Name:        "timeout",
			Label:       "超时时间(秒)",
			Type:        "number",
			Required:    false,
			Default:     "10",
			Description: "单次脚本最大执行时长（受全局上限约束）",
		},
		{
			Name:        "allowHttp",
			Label:       "允许同步 HTTP 请求",
			Type:        "boolean",
			Required:    false,
			Default:     "false",
			Description: "开启后脚本可调用 http.request / http.get / http.post（默认拦截内网 SSRF）",
		},
	}
	fields = append(fields, commonRetryFields()...)
	return ConfigSchema{Fields: fields}
}

func (f *ScriptFactory) Create(config map[string]any) (executor.ExecutorProvider, error) {
	return newScriptProvider(config)
}

type scriptProvider struct {
	code      string
	program   *goja.Program
	envKeys   []string
	groupID   string
	timeout   time.Duration
	allowHTTP bool
}

func newScriptProvider(config map[string]any) (*scriptProvider, error) {
	code, _ := config["code"].(string)
	if strings.TrimSpace(code) == "" {
		return nil, errors.New("script provider requires 'code' in config")
	}

	wrapped := "(function(input, subtasks, env, ctx, log, http, utils) {\n\"use strict\";\n" + code + "\n})"
	prog, err := goja.Compile("dagflow_script.js", wrapped, false)
	if err != nil {
		return nil, fmt.Errorf("compile script failed: %w", err)
	}

	timeout := parseTimeoutSeconds(config, defaultScriptTimeout)
	envKeys := parseEnvKeys(config["envKeys"])
	allowHTTP := parseBoolConfig(config["allowHttp"])
	groupID, _ := config["_groupId"].(string)

	return &scriptProvider{
		code:      code,
		program:   prog,
		envKeys:   envKeys,
		groupID:   groupID,
		timeout:   timeout,
		allowHTTP: allowHTTP,
	}, nil
}

func parseEnvKeys(raw any) []string {
	var out []string
	seen := map[string]struct{}{}
	add := func(s string) {
		s = strings.TrimSpace(s)
		if s == "" {
			return
		}
		if _, ok := seen[s]; ok {
			return
		}
		seen[s] = struct{}{}
		out = append(out, s)
	}

	switch v := raw.(type) {
	case string:
		for _, part := range strings.Split(v, ",") {
			add(part)
		}
	case []string:
		for _, s := range v {
			add(s)
		}
	case []any:
		for _, item := range v {
			if s, ok := item.(string); ok {
				add(s)
			}
		}
	}
	return out
}

func parseBoolConfig(raw any) bool {
	switch v := raw.(type) {
	case bool:
		return v
	case string:
		return strings.EqualFold(strings.TrimSpace(v), "true")
	case float64:
		return v != 0
	case int:
		return v != 0
	default:
		return false
	}
}

func (p *scriptProvider) Execute(ctx context.Context, data *executor.TaskData) (any, error) {
	resolver, opts, sem := getScriptRuntime()
	if !opts.Enabled {
		return nil, errors.New("script protocol is disabled by server configuration")
	}

	timeout := p.timeout
	if timeout <= 0 {
		timeout = defaultScriptTimeout
	}
	if timeout > opts.MaxTimeout {
		timeout = opts.MaxTimeout
	}

	execCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	// Acquire sandbox concurrency slot while respecting cancellation/timeout.
	select {
	case sem <- struct{}{}:
		defer func() { <-sem }()
	case <-execCtx.Done():
		return nil, fmt.Errorf("script execution canceled while waiting for sandbox slot: %w", execCtx.Err())
	}

	envMap := map[string]string{}
	if len(p.envKeys) > 0 {
		if resolver == nil {
			return nil, errors.New("group env var resolver is not configured")
		}
		resolved, err := resolver.Resolve(execCtx, p.groupID, p.envKeys)
		if err != nil {
			return nil, fmt.Errorf("resolve group env vars: %w", err)
		}
		envMap = resolved
	}
	secrets := collectSecretValues(envMap)

	vm := goja.New()
	vm.SetMaxCallStackSize(1024)
	vm.SetFieldNameMapper(goja.TagFieldNameMapper("json", true))

	done := make(chan struct{})
	go func() {
		select {
		case <-execCtx.Done():
			vm.Interrupt(execCtx.Err())
		case <-done:
		}
	}()
	defer close(done)

	logBuf := newScriptLogBuffer(opts.MaxLogBytes, secrets)
	logFn := func(call goja.FunctionCall) goja.Value {
		parts := make([]string, 0, len(call.Arguments))
		for _, arg := range call.Arguments {
			parts = append(parts, formatJSArg(arg))
		}
		logBuf.Append(strings.Join(parts, " "))
		return goja.Undefined()
	}

	consoleObj := vm.NewObject()
	_ = consoleObj.Set("log", logFn)
	_ = consoleObj.Set("info", logFn)
	_ = consoleObj.Set("warn", logFn)
	_ = consoleObj.Set("error", logFn)
	_ = vm.Set("console", consoleObj)

	inputVal := parseScriptInput(data)
	subtasksVal := parseScriptSubtasks(data)
	ctxVal := buildScriptContext(data)
	envVal := buildReadOnlyEnvObject(vm, envMap)
	httpVal := buildScriptHTTPObject(vm, execCtx, p.allowHTTP && opts.AllowHTTP, opts)
	utilsVal := buildScriptUtilsObject(vm)

	fnVal, err := vm.RunProgram(p.program)
	if err != nil {
		return nil, formatScriptError(err, logBuf, secrets)
	}
	fn, ok := goja.AssertFunction(fnVal)
	if !ok {
		return nil, errors.New("compiled script is not callable")
	}

	retVal, err := fn(
		goja.Undefined(),
		vm.ToValue(inputVal),
		vm.ToValue(subtasksVal),
		envVal,
		vm.ToValue(ctxVal),
		vm.ToValue(logFn),
		httpVal,
		utilsVal,
	)
	if err != nil {
		return nil, formatScriptError(err, logBuf, secrets)
	}

	if logs := logBuf.Redacted(secrets); logs != "" {
		taskID := ""
		subtaskID := ""
		if data != nil {
			taskID = data.TaskId
			subtaskID = data.SubTaskId
		}
		logger.Debugf("script task=%s subtask=%s logs:\n%s", taskID, subtaskID, logs)
	}

	if retVal == nil || goja.IsUndefined(retVal) || goja.IsNull(retVal) {
		return map[string]any{}, nil
	}
	return retVal.Export(), nil
}

func (p *scriptProvider) Protocol() executor.Protocol { return executor.ProtocolScript }

func (p *scriptProvider) ProviderConfig() map[string]any {
	return map[string]any{
		"code":      p.code,
		"envKeys":   strings.Join(p.envKeys, ","),
		"timeout":   int(p.timeout.Seconds()),
		"allowHttp": p.allowHTTP,
	}
}

func parseScriptInput(data *executor.TaskData) any {
	if data == nil || strings.TrimSpace(data.Input) == "" {
		return map[string]any{}
	}
	var parsed any
	if err := json.Unmarshal([]byte(data.Input), &parsed); err == nil {
		return parsed
	}
	return data.Input
}

func parseScriptSubtasks(data *executor.TaskData) map[string]any {
	out := map[string]any{}
	if data == nil || len(data.Subtasks) == 0 {
		return out
	}
	for k, v := range data.Subtasks {
		if s, ok := v.(string); ok {
			var parsed any
			if json.Unmarshal([]byte(s), &parsed) == nil {
				out[k] = parsed
				continue
			}
		}
		out[k] = v
	}
	return out
}

func buildScriptContext(data *executor.TaskData) map[string]any {
	if data == nil {
		return map[string]any{}
	}
	return map[string]any{
		"requestId": data.RequestId,
		"taskId":    data.TaskId,
		"subTaskId": data.SubTaskId,
	}
}

func buildReadOnlyEnvObject(vm *goja.Runtime, envMap map[string]string) *goja.Object {
	obj := vm.NewObject()
	for k, v := range envMap {
		_ = obj.DefineDataProperty(k, vm.ToValue(v), goja.FLAG_FALSE, goja.FLAG_FALSE, goja.FLAG_TRUE)
	}
	// Freeze the env object so scripts cannot attach new properties or mutate existing ones.
	if objectVal := vm.Get("Object"); objectVal != nil {
		if objectObj := objectVal.ToObject(vm); objectObj != nil {
			if freezeFn, ok := goja.AssertFunction(objectObj.Get("freeze")); ok {
				_, _ = freezeFn(objectVal, obj)
			}
		}
	}
	return obj
}

func buildScriptHTTPObject(vm *goja.Runtime, ctx context.Context, allowed bool, opts ScriptRuntimeOptions) *goja.Object {
	obj := vm.NewObject()
	policy := scriptHTTPPolicy{
		AllowPrivate:   opts.AllowPrivateHTTP,
		AllowedHosts:   opts.AllowedHTTPHosts,
		MaxRespBytes:   opts.HTTPMaxRespBytes,
		DefaultTimeout: defaultScriptHTTPTimeout,
	}

	doRequest := func(method, rawURL string, headers map[string]string, body any, timeoutMs int64) goja.Value {
		if !allowed {
			panic(vm.NewGoError(errors.New("http access is disabled for this script node")))
		}
		res, err := executeScriptHTTPRequest(ctx, policy, method, rawURL, headers, body, timeoutMs)
		if err != nil {
			panic(vm.NewGoError(err))
		}
		return vm.ToValue(res)
	}

	_ = obj.Set("request", func(call goja.FunctionCall) goja.Value {
		if len(call.Arguments) == 0 {
			panic(vm.NewGoError(errors.New("http.request requires options object")))
		}
		raw, ok := call.Argument(0).Export().(map[string]any)
		if !ok {
			panic(vm.NewGoError(errors.New("http.request options must be an object")))
		}
		method, _ := raw["method"].(string)
		rawURL, _ := raw["url"].(string)
		headers := extractStringMap(raw["headers"])
		body := raw["body"]
		timeoutMs := extractInt64(raw["timeoutMs"])
		return doRequest(method, rawURL, headers, body, timeoutMs)
	})

	_ = obj.Set("get", func(call goja.FunctionCall) goja.Value {
		rawURL := call.Argument(0).String()
		var headers map[string]string
		var timeoutMs int64
		if len(call.Arguments) > 1 && !goja.IsUndefined(call.Argument(1)) && !goja.IsNull(call.Argument(1)) {
			if m, ok := call.Argument(1).Export().(map[string]any); ok {
				headers = extractStringMap(m["headers"])
				timeoutMs = extractInt64(m["timeoutMs"])
			}
		}
		return doRequest("GET", rawURL, headers, nil, timeoutMs)
	})

	_ = obj.Set("post", func(call goja.FunctionCall) goja.Value {
		rawURL := call.Argument(0).String()
		var body any
		if len(call.Arguments) > 1 && !goja.IsUndefined(call.Argument(1)) {
			body = call.Argument(1).Export()
		}
		var headers map[string]string
		var timeoutMs int64
		if len(call.Arguments) > 2 && !goja.IsUndefined(call.Argument(2)) && !goja.IsNull(call.Argument(2)) {
			if m, ok := call.Argument(2).Export().(map[string]any); ok {
				headers = extractStringMap(m["headers"])
				timeoutMs = extractInt64(m["timeoutMs"])
			}
		}
		return doRequest("POST", rawURL, headers, body, timeoutMs)
	})

	return obj
}

func buildScriptUtilsObject(vm *goja.Runtime) *goja.Object {
	obj := vm.NewObject()
	_ = obj.Set("base64Encode", func(s string) string {
		return base64.StdEncoding.EncodeToString([]byte(s))
	})
	_ = obj.Set("base64Decode", func(s string) string {
		b, err := base64.StdEncoding.DecodeString(s)
		if err != nil {
			panic(vm.NewGoError(err))
		}
		return string(b)
	})
	_ = obj.Set("sha256Hex", func(s string) string {
		sum := sha256.Sum256([]byte(s))
		return hex.EncodeToString(sum[:])
	})
	_ = obj.Set("hmacSha256Hex", func(secret, msg string) string {
		mac := hmac.New(sha256.New, []byte(secret))
		_, _ = mac.Write([]byte(msg))
		return hex.EncodeToString(mac.Sum(nil))
	})
	return obj
}

func extractStringMap(raw any) map[string]string {
	m, ok := raw.(map[string]any)
	if !ok {
		return nil
	}
	res := make(map[string]string, len(m))
	for k, v := range m {
		if s, ok := v.(string); ok {
			res[k] = s
		}
	}
	return res
}

func extractInt64(raw any) int64 {
	switch v := raw.(type) {
	case int64:
		return v
	case int:
		return int64(v)
	case float64:
		return int64(v)
	default:
		return 0
	}
}

func formatJSArg(v goja.Value) string {
	if v == nil || goja.IsUndefined(v) {
		return "undefined"
	}
	if goja.IsNull(v) {
		return "null"
	}
	exported := v.Export()
	switch val := exported.(type) {
	case string:
		return val
	default:
		if b, err := json.Marshal(val); err == nil {
			return string(b)
		}
		return v.String()
	}
}

type scriptLogBuffer struct {
	maxBytes  int
	secrets   []string
	truncated bool
	lines     []string
	size      int
}

func newScriptLogBuffer(maxBytes int, secrets []string) *scriptLogBuffer {
	if maxBytes <= 0 {
		maxBytes = defaultScriptMaxLogBytes
	}
	return &scriptLogBuffer{maxBytes: maxBytes, secrets: secrets}
}

func (b *scriptLogBuffer) Append(line string) {
	if b.truncated {
		return
	}
	// Redact secrets before truncating so a boundary slice cannot leak a partial secret.
	redacted := redactSecrets(line, b.secrets)
	if b.size+len(redacted)+1 > b.maxBytes {
		remain := b.maxBytes - b.size
		if remain > 0 && remain < len(redacted) {
			b.lines = append(b.lines, truncateUTF8(redacted, remain)+"...[truncated]")
		}
		b.truncated = true
		return
	}
	b.lines = append(b.lines, redacted)
	b.size += len(redacted) + 1
}

func truncateUTF8(s string, maxBytes int) string {
	if len(s) <= maxBytes {
		return s
	}
	n := maxBytes
	for n > 0 && !utf8.RuneStart(s[n]) {
		n--
	}
	return s[:n]
}

func (b *scriptLogBuffer) Redacted(secrets []string) string {
	if len(b.lines) == 0 {
		return ""
	}
	return redactSecrets(strings.Join(b.lines, "\n"), secrets)
}

func collectSecretValues(envMap map[string]string) []string {
	vals := make([]string, 0, len(envMap))
	for _, v := range envMap {
		if len(v) >= 3 {
			vals = append(vals, v)
		}
	}
	// Replace longer secrets first to avoid partial masking when one secret contains another.
	sort.Slice(vals, func(i, j int) bool {
		return len(vals[i]) > len(vals[j])
	})
	return vals
}

func redactSecrets(text string, secrets []string) string {
	if text == "" || len(secrets) == 0 {
		return text
	}
	out := text
	for _, s := range secrets {
		if s != "" {
			out = strings.ReplaceAll(out, s, "***")
		}
	}
	return out
}

func formatScriptError(err error, logBuf *scriptLogBuffer, secrets []string) error {
	msg := redactSecrets(err.Error(), secrets)
	if logs := logBuf.Redacted(secrets); logs != "" {
		return fmt.Errorf("script execution failed: %s (logs: %s)", msg, logs)
	}
	return fmt.Errorf("script execution failed: %s", msg)
}
