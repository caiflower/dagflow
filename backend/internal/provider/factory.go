package provider

import (
	"time"

	"github.com/caiflower/common-tools/pkg/logger"
	"github.com/caiflower/dagflow/internal/converter"
	"github.com/caiflower/dagflow/internal/dao/model"
	"github.com/caiflower/dagflow/internal/noderegistry"
	"github.com/caiflower/dagflow/internal/provider/remoteexec"
	"github.com/caiflower/dagflow/taskx"
	"github.com/caiflower/dagflow/taskx/executor"
)

var (
	nodeRegistry     *noderegistry.NodeRegistry
	remoteExecPool   *remoteexec.ConnPool
)

// SetNodeRegistry configures the shared NodeRegistry used by remoteFunc providers.
func SetNodeRegistry(r *noderegistry.NodeRegistry) {
	nodeRegistry = r
}

// SetRemoteExecutorPool configures the shared gRPC connection pool used by remoteFunc providers.
func SetRemoteExecutorPool(p *remoteexec.ConnPool) {
	remoteExecPool = p
}

// Create builds an ExecutorProvider for the given protocol and node configuration.
func Create(protocol string, config map[string]any) (executor.ExecutorProvider, error) {
	switch protocol {
	case "local", "":
		return &localProvider{config: config}, nil
	case "http":
		return newHTTPProvider(config)
	case "grpc":
		return &stubProvider{protocol: protocol}, nil
	case "remoteFunc":
		funcName, _ := config["funcName"].(string)
		timeout := 30 * time.Second
		if t, ok := config["timeout"].(float64); ok && t > 0 {
			timeout = time.Duration(t) * time.Second
		}
		return &remoteexec.RemoteFuncProvider{
			FuncName: funcName,
			Timeout:  timeout,
			Registry: nodeRegistry,
			Pool:     remoteExecPool,
		}, nil
	case "mcp":
		return &stubProvider{protocol: protocol}, nil
	default:
		return &stubProvider{protocol: protocol}, nil
	}
}

// RegisterFlowProviders creates and registers providers for all nodes in a flow definition.
func RegisterFlowProviders(flow *model.Flow) {
	nodes, _, err := converter.ParseFlowJSON(flow)
	if err != nil {
		logger.Errorf("RegisterFlowProviders: parse flow %s failed: %v", flow.Name, err)
		return
	}
	for _, n := range nodes {
		if n.Type == "start" || n.Type == "end" {
			continue
		}
		p, err := Create(n.Protocol, n.Config)
		if err != nil {
			logger.Errorf("RegisterFlowProviders: create provider for node %s failed: %v", n.Name, err)
			continue
		}
		taskx.SetProvider(flow.ID, n.ID, p)
	}
}
