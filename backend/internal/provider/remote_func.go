package provider

import (
	"time"

	"github.com/caiflower/dagflow/internal/noderegistry"
	"github.com/caiflower/dagflow/internal/provider/remoteexec"
	"github.com/caiflower/dagflow/taskx/executor"
)

var (
	nodeRegistry   *noderegistry.NodeRegistry
	remoteExecPool *remoteexec.ConnPool
)

// SetNodeRegistry configures the shared NodeRegistry used by remoteFunc providers.
func SetNodeRegistry(r *noderegistry.NodeRegistry) {
	nodeRegistry = r
}

// SetRemoteExecutorPool configures the shared gRPC connection pool used by remoteFunc providers.
func SetRemoteExecutorPool(p *remoteexec.ConnPool) {
	remoteExecPool = p
}

// RemoteFuncFactory defines the remoteFunc protocol schema and creates RemoteFuncProviders.
type RemoteFuncFactory struct{}

func (f *RemoteFuncFactory) Name() string        { return "remoteFunc" }
func (f *RemoteFuncFactory) DisplayName() string { return "Remote Function" }
func (f *RemoteFuncFactory) Description() string { return "调度远程三方节点执行函数" }

func (f *RemoteFuncFactory) ConfigSchema() ConfigSchema {
	return ConfigSchema{
		Fields: append([]ConfigField{
			{Name: "funcName", Label: "函数名", Type: "string", Required: true, Description: "远程函数名称"},
			{Name: "timeout", Label: "超时时间(秒)", Type: "number", Required: false, Default: "30"},
		}, commonRetryFields()...),
	}
}

func (f *RemoteFuncFactory) Create(config map[string]any) (executor.ExecutorProvider, error) {
	funcName, _ := config["funcName"].(string)
	timeout := parseTimeoutSeconds(config, 30*time.Second)
	return &remoteexec.RemoteFuncProvider{
		FuncName: funcName,
		Timeout:  timeout,
		Registry: nodeRegistry,
		Pool:     remoteExecPool,
	}, nil
}
