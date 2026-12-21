package provider

import (
	"fmt"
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
	fields := []ConfigField{
		{Name: "funcName", Label: "函数名", Type: "string", Required: true, Description: "远程函数名称"},
		{Name: "timeout", Label: "超时时间(秒)", Type: "number", Required: false, Default: "30"},
	}
	fields = append(fields, commonAsyncFields()...)
	fields = append(fields, commonRetryFields()...)
	return ConfigSchema{Fields: fields}
}

func (f *RemoteFuncFactory) Create(config map[string]any) (executor.ExecutorProvider, error) {
	funcName, _ := config["funcName"].(string)
	timeout := parseTimeoutSeconds(config, 30*time.Second)
	execMode, _ := config["execMode"].(string)
	if execMode == "" {
		execMode = "sync"
	}
	if execMode != "sync" && execMode != "async" {
		return nil, fmt.Errorf("remoteFunc provider invalid execMode %q: must be 'sync' or 'async'", execMode)
	}
	groupID, _ := config["_groupId"].(string)
	return &remoteexec.RemoteFuncProvider{
		FuncName:         funcName,
		GroupID:          groupID,
		Timeout:          timeout,
		ExecMode:         execMode,
		TaskTimeout:      parseDurationFieldSeconds(config, "taskTimeout", 30*time.Minute),
		HeartbeatTimeout: parseDurationFieldSeconds(config, "heartbeatTimeout", 120*time.Second),
		Registry:         nodeRegistry,
		Pool:             remoteExecPool,
	}, nil
}
