package provider

import (
	"context"
	"testing"

	"github.com/caiflower/dagflow/internal/provider/remoteexec"
	"github.com/caiflower/dagflow/taskx/executor"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestDefaultRegistryListAndGet verifies built-in protocol metadata matches supported providers.
func TestDefaultRegistryListAndGet(t *testing.T) {
	infos := Default().List()
	require.Len(t, infos, 4)

	names := make([]string, len(infos))
	for i, info := range infos {
		names[i] = info.Name
		assert.NotEmpty(t, info.DisplayName)
		assert.NotEmpty(t, info.Description)
		assert.NotEmpty(t, info.ConfigSchema.Fields)

		f, err := Default().Get(info.Name)
		require.NoError(t, err)
		assert.Equal(t, info.Name, f.Name())
	}
	assert.Equal(t, []string{"http", "grpc", "remoteFunc", "script"}, names)

	for _, removed := range []string{"", "local", "mcp", "unknown"} {
		_, err := Default().Get(removed)
		assert.Error(t, err)
	}
}

// TestCreateSupportedProtocols verifies http, grpc, and remoteFunc providers can be created.
func TestCreateSupportedProtocols(t *testing.T) {
	httpProv, err := Create("http", map[string]any{"url": "http://example.com/api"})
	require.NoError(t, err)
	assert.Equal(t, executor.ProtocolHTTP, httpProv.Protocol())

	grpcProv, err := Create("grpc", map[string]any{
		"address": "127.0.0.1:50051",
		"service": "demo.Service",
		"method":  "Invoke",
	})
	require.NoError(t, err)
	assert.Equal(t, executor.ProtocolGRPC, grpcProv.Protocol())

	remoteProv, err := Create("remoteFunc", map[string]any{"funcName": "demo.fn"})
	require.NoError(t, err)
	assert.Equal(t, remoteexec.ProtocolRemoteFunc, remoteProv.Protocol())
}

// TestCreateUnsupportedProtocols verifies removed and unknown protocols return an error.
func TestCreateUnsupportedProtocols(t *testing.T) {
	for _, proto := range []string{"", "local", "mcp", "unknown"} {
		p, err := Create(proto, nil)
		assert.Nil(t, p)
		assert.Error(t, err)
	}
}

// TestCreateGRPCValidation verifies missing required gRPC fields return an error.
func TestCreateGRPCValidation(t *testing.T) {
	_, err := Create("grpc", map[string]any{"service": "s", "method": "m"})
	assert.Error(t, err)

	_, err = Create("grpc", map[string]any{"address": "127.0.0.1:50051", "method": "m"})
	assert.Error(t, err)

	_, err = Create("grpc", map[string]any{"address": "127.0.0.1:50051", "service": "s"})
	assert.Error(t, err)
}

type customFactory struct{}

func (f *customFactory) Name() string        { return "custom" }
func (f *customFactory) DisplayName() string { return "Custom" }
func (f *customFactory) Description() string { return "Custom test protocol" }
func (f *customFactory) ConfigSchema() ConfigSchema {
	return ConfigSchema{Fields: []ConfigField{{Name: "key", Label: "Key", Type: "string"}}}
}
func (f *customFactory) Create(_ map[string]any) (executor.ExecutorProvider, error) {
	return &customProvider{}, nil
}

type customProvider struct{}

func (p *customProvider) Execute(_ context.Context, _ *executor.TaskData) (any, error) {
	return "ok", nil
}
func (p *customProvider) Protocol() executor.Protocol { return executor.Protocol("custom") }

// TestCustomRegistryExtensibility verifies a custom Factory registers metadata and provider creation together.
func TestCustomRegistryExtensibility(t *testing.T) {
	reg := NewRegistry()
	reg.Register(&customFactory{})

	infos := reg.List()
	require.Len(t, infos, 1)
	assert.Equal(t, "custom", infos[0].Name)

	p, err := reg.Create("custom", nil)
	require.NoError(t, err)
	assert.Equal(t, executor.Protocol("custom"), p.Protocol())
}
