package provider

import (
	"context"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/caiflower/dagflow/taskx/executor"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type stubEnvResolver struct {
	data map[string]map[string]string
}

func (s *stubEnvResolver) Resolve(_ context.Context, groupID string, keys []string) (map[string]string, error) {
	out := make(map[string]string, len(keys))
	group := s.data[groupID]
	for _, k := range keys {
		v, ok := group[k]
		if !ok {
			return nil, assert.AnError
		}
		out[k] = v
	}
	return out, nil
}

// TestScriptProviderComputeAndUtils verifies JS execution with input, subtasks, ctx, and built-in utils.
func TestScriptProviderComputeAndUtils(t *testing.T) {
	SetScriptRuntimeOptions(ScriptRuntimeOptions{Enabled: true, AllowHTTP: true})

	f := &ScriptFactory{}
	p, err := f.Create(map[string]any{
		"code": `
			const sum = input.a + input.b + subtasks.prev.bonus;
			return {
				sum,
				taskId: ctx.taskId,
				b64: utils.base64Encode("dagflow"),
				hash: utils.sha256Hex("hello")
			};
		`,
	})
	require.NoError(t, err)
	assert.Equal(t, executor.ProtocolScript, p.Protocol())

	res, err := p.Execute(context.Background(), &executor.TaskData{
		TaskId:    "t_1",
		SubTaskId: "st_1",
		Input:     `{"a": 10, "b": 20}`,
		Subtasks:  map[string]any{"prev": `{"bonus": 5}`},
	})
	require.NoError(t, err)

	m, ok := res.(map[string]any)
	require.True(t, ok)
	assert.EqualValues(t, 35, m["sum"])
	assert.Equal(t, "t_1", m["taskId"])
	assert.Equal(t, "ZGFnZmxvdw==", m["b64"])
	assert.Equal(t, "2cf24dba5fb0a30e26e83b2ac5b9e29e1b161e5c1fa7425e73043362938b9824", m["hash"])
}

// TestScriptProviderEncryptedEnvAndRedaction verifies read-only env injection and secret redaction on errors.
func TestScriptProviderEncryptedEnvAndRedaction(t *testing.T) {
	SetScriptRuntimeOptions(ScriptRuntimeOptions{Enabled: true, AllowHTTP: true})
	SetEnvVarResolver(&stubEnvResolver{
		data: map[string]map[string]string{
			"grp_1": {"API_SECRET": "super-secret-token-xyz"},
		},
	})
	t.Cleanup(func() { SetEnvVarResolver(nil) })

	f := &ScriptFactory{}
	p, err := f.Create(map[string]any{
		"_groupId": "grp_1",
		"envKeys":  "API_SECRET",
		"code":     `return { len: env.API_SECRET.length };`,
	})
	require.NoError(t, err)

	res, err := p.Execute(context.Background(), &executor.TaskData{})
	require.NoError(t, err)
	assert.EqualValues(t, len("super-secret-token-xyz"), res.(map[string]any)["len"])

	// Attempting to mutate read-only env or leaking it in logs/errors must fail and redact the secret.
	pLeak, err := f.Create(map[string]any{
		"_groupId": "grp_1",
		"envKeys":  "API_SECRET",
		"code": `
			log("token=" + env.API_SECRET);
			throw new Error("failed with " + env.API_SECRET);
		`,
	})
	require.NoError(t, err)
	_, err = pLeak.Execute(context.Background(), &executor.TaskData{})
	require.Error(t, err)
	assert.NotContains(t, err.Error(), "super-secret-token-xyz")
	assert.Contains(t, err.Error(), "***")
}

// TestScriptProviderTimeoutInterrupt verifies infinite loops are interrupted by timeout.
func TestScriptProviderTimeoutInterrupt(t *testing.T) {
	SetScriptRuntimeOptions(ScriptRuntimeOptions{
		Enabled:    true,
		MaxTimeout: 2 * time.Second,
	})

	f := &ScriptFactory{}
	p, err := f.Create(map[string]any{
		"code":    `while (true) {}`,
		"timeout": 1,
	})
	require.NoError(t, err)

	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()

	start := time.Now()
	_, err = p.Execute(ctx, &executor.TaskData{})
	require.Error(t, err)
	assert.Less(t, time.Since(start), time.Second)
}

// TestScriptProviderHTTPAndSSRF verifies allowHttp gating, default SSRF blocking, and controlled HTTP calls.
func TestScriptProviderHTTPAndSSRF(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"method": r.Method,
			"auth":   r.Header.Get("X-Token"),
		})
	}))
	defer srv.Close()

	f := &ScriptFactory{}

	// 1. Disabled on node => rejected.
	SetScriptRuntimeOptions(ScriptRuntimeOptions{Enabled: true, AllowHTTP: true, AllowPrivateHTTP: true})
	pDenied, err := f.Create(map[string]any{
		"allowHttp": false,
		"code":      `return http.get(input.url);`,
	})
	require.NoError(t, err)
	_, err = pDenied.Execute(context.Background(), &executor.TaskData{Input: `{"url":"` + srv.URL + `"}`})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "http access is disabled")

	// 2. Enabled on node, but default AllowPrivateHTTP=false => loopback blocked by SSRF guard.
	SetScriptRuntimeOptions(ScriptRuntimeOptions{Enabled: true, AllowHTTP: true, AllowPrivateHTTP: false})
	pSSRF, err := f.Create(map[string]any{
		"allowHttp": true,
		"code":      `return http.get(input.url);`,
	})
	require.NoError(t, err)
	_, err = pSSRF.Execute(context.Background(), &executor.TaskData{Input: `{"url":"` + srv.URL + `"}`})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "blocked SSRF target")

	// 3. Explicitly allowed private host => succeeds and parses JSON response.
	SetScriptRuntimeOptions(ScriptRuntimeOptions{Enabled: true, AllowHTTP: true, AllowPrivateHTTP: true})
	pOK, err := f.Create(map[string]any{
		"allowHttp": true,
		"code": `
			const res = http.post(input.url, { hello: "world" }, { headers: { "X-Token": "abc" } });
			return { status: res.status, ok: res.ok, method: res.json.method, auth: res.json.auth };
		`,
	})
	require.NoError(t, err)
	out, err := pOK.Execute(context.Background(), &executor.TaskData{Input: `{"url":"` + srv.URL + `"}`})
	require.NoError(t, err)
	m := out.(map[string]any)
	assert.EqualValues(t, 200, m["status"])
	assert.Equal(t, true, m["ok"])
	assert.Equal(t, "POST", m["method"])
	assert.Equal(t, "abc", m["auth"])
}

// TestScriptProviderSafetyHardening verifies SSRF blocklist, pre-truncation redaction, frozen env, call stack cap, and enabled switch.
func TestScriptProviderSafetyHardening(t *testing.T) {
	// Additional reserved/SSRF IPs must be blocked.
	for _, raw := range []string{"0.1.2.3", "100.64.0.1", "169.254.169.254", "192.0.0.1", "198.18.0.1", "240.0.0.1", "64:ff9b::1.2.3.4"} {
		assert.True(t, isBlockedIP(net.ParseIP(raw)), "expected %s to be blocked", raw)
	}
	assert.False(t, isBlockedIP(net.ParseIP("8.8.8.8")))

	// Log truncation must redact before slicing and keep valid UTF-8.
	buf := newScriptLogBuffer(20, []string{"super-secret-value"})
	buf.Append("你好世界super-secret-value尾部内容")
	out := buf.Redacted([]string{"super-secret-value"})
	assert.True(t, utf8.ValidString(out))
	assert.NotContains(t, out, "super")
	assert.NotContains(t, out, "secret")

	// Frozen env rejects attaching new properties in strict mode.
	SetScriptRuntimeOptions(ScriptRuntimeOptions{Enabled: true, AllowHTTP: false})
	SetEnvVarResolver(&stubEnvResolver{
		data: map[string]map[string]string{
			"grp_1": {"K": "val123"},
		},
	})
	t.Cleanup(func() { SetEnvVarResolver(nil) })

	f := &ScriptFactory{}
	pFreeze, err := f.Create(map[string]any{
		"_groupId": "grp_1",
		"envKeys":  "K",
		"code":     `env.EXTRA = "nope"; return {};`,
	})
	require.NoError(t, err)
	_, err = pFreeze.Execute(context.Background(), &executor.TaskData{})
	require.Error(t, err)

	// Deep recursion hits max call stack limit cleanly.
	pStack, err := f.Create(map[string]any{
		"code": `function rec(n) { return rec(n + 1); } return rec(0);`,
	})
	require.NoError(t, err)
	_, err = pStack.Execute(context.Background(), &executor.TaskData{})
	require.Error(t, err)

	// Disabled global script switch rejects execution.
	SetScriptRuntimeOptions(ScriptRuntimeOptions{Enabled: false})
	t.Cleanup(func() { SetScriptRuntimeOptions(ScriptRuntimeOptions{Enabled: true, AllowHTTP: true}) })
	_, err = pStack.Execute(context.Background(), &executor.TaskData{})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "disabled")
}
