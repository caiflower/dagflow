package provider

import (
	"fmt"
	"time"

	"github.com/caiflower/dagflow/taskx/executor"
)

// GRPCFactory defines the gRPC protocol schema and creates gRPC ExecutorProviders.
type GRPCFactory struct{}

func (f *GRPCFactory) Name() string        { return "grpc" }
func (f *GRPCFactory) DisplayName() string { return "gRPC" }
func (f *GRPCFactory) Description() string { return "通过 gRPC 调用远程服务" }

func (f *GRPCFactory) ConfigSchema() ConfigSchema {
	return ConfigSchema{
		Fields: append([]ConfigField{
			{Name: "address", Label: "服务地址", Type: "string", Required: true, Description: "gRPC 服务地址 (host:port)"},
			{Name: "service", Label: "服务名", Type: "string", Required: true, Description: "gRPC 服务全限定名"},
			{Name: "method", Label: "方法名", Type: "string", Required: true, Description: "gRPC 方法名"},
			{Name: "timeout", Label: "超时时间(秒)", Type: "number", Required: false, Default: "30"},
		}, commonRetryFields()...),
	}
}

func (f *GRPCFactory) Create(config map[string]any) (executor.ExecutorProvider, error) {
	address, _ := config["address"].(string)
	if address == "" {
		address, _ = config["endpoint"].(string)
	}
	if address == "" {
		return nil, fmt.Errorf("gRPC provider requires 'address' in config")
	}

	service, _ := config["service"].(string)
	if service == "" {
		return nil, fmt.Errorf("gRPC provider requires 'service' in config")
	}

	method, _ := config["method"].(string)
	if method == "" {
		return nil, fmt.Errorf("gRPC provider requires 'method' in config")
	}

	timeout := parseTimeoutSeconds(config, 30*time.Second)
	return executor.NewGRPCExecutor[any, any](address, service, method, executor.WithGRPCTimeout(timeout)), nil
}

func parseTimeoutSeconds(config map[string]any, fallback time.Duration) time.Duration {
	return parseDurationFieldSeconds(config, "timeout", fallback)
}

func parseDurationFieldSeconds(config map[string]any, key string, fallback time.Duration) time.Duration {
	switch t := config[key].(type) {
	case float64:
		if t > 0 {
			return time.Duration(t) * time.Second
		}
	case int:
		if t > 0 {
			return time.Duration(t) * time.Second
		}
	}
	return fallback
}
