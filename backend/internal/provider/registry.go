package provider

import (
	"fmt"
	"sync"

	"github.com/caiflower/common-tools/pkg/logger"
	"github.com/caiflower/dagflow/internal/converter"
	"github.com/caiflower/dagflow/internal/dao/model"
	"github.com/caiflower/dagflow/taskx"
	"github.com/caiflower/dagflow/taskx/executor"
)

// ConfigSchema describes the configuration form schema for a protocol.
type ConfigSchema struct {
	Fields []ConfigField `json:"fields"`
}

// ConfigField describes a single configuration field in a protocol schema.
type ConfigField struct {
	Name        string   `json:"name"`
	Label       string   `json:"label"`
	Type        string   `json:"type"` // string, number, boolean, select, textarea
	Required    bool     `json:"required"`
	Default     string   `json:"default,omitempty"`
	Description string   `json:"description,omitempty"`
	Options     []string `json:"options,omitempty"`
}

// Info holds API-facing metadata and schema for a registered protocol.
type Info struct {
	Name         string       `json:"name"`
	DisplayName  string       `json:"displayName"`
	Description  string       `json:"description"`
	ConfigSchema ConfigSchema `json:"configSchema"`
}

// Factory unifies protocol metadata/schema definition and ExecutorProvider instantiation.
type Factory interface {
	Name() string
	DisplayName() string
	Description() string
	ConfigSchema() ConfigSchema
	Create(config map[string]any) (executor.ExecutorProvider, error)
}

// Registry is the single source of truth for supported protocols and their provider factories.
type Registry struct {
	mu        sync.RWMutex
	order     []string
	factories map[string]Factory
}

// NewRegistry creates an empty protocol/provider registry.
func NewRegistry() *Registry {
	return &Registry{
		factories: make(map[string]Factory),
	}
}

// Register adds or replaces a protocol factory in the registry.
func (r *Registry) Register(factory Factory) {
	r.mu.Lock()
	defer r.mu.Unlock()
	name := factory.Name()
	if _, exists := r.factories[name]; !exists {
		r.order = append(r.order, name)
	}
	r.factories[name] = factory
}

// Get returns the factory registered under name.
func (r *Registry) Get(name string) (Factory, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	f, ok := r.factories[name]
	if !ok {
		return nil, fmt.Errorf("protocol %q not found", name)
	}
	return f, nil
}

// List returns metadata for all registered protocols in registration order.
func (r *Registry) List() []Info {
	r.mu.RLock()
	defer r.mu.RUnlock()
	result := make([]Info, 0, len(r.order))
	for _, name := range r.order {
		f := r.factories[name]
		result = append(result, Info{
			Name:         f.Name(),
			DisplayName:  f.DisplayName(),
			Description:  f.Description(),
			ConfigSchema: f.ConfigSchema(),
		})
	}
	return result
}

// Create builds an ExecutorProvider for the given protocol and node configuration.
func (r *Registry) Create(protocol string, config map[string]any) (executor.ExecutorProvider, error) {
	f, err := r.Get(protocol)
	if err != nil {
		return nil, fmt.Errorf("unsupported provider protocol: %q", protocol)
	}
	return f.Create(config)
}

// RegisterFlowProviders creates and registers providers for all executable nodes in a flow.
func (r *Registry) RegisterFlowProviders(flow *model.Flow) {
	nodes, _, err := converter.ParseFlowJSON(flow)
	if err != nil {
		logger.Errorf("RegisterFlowProviders: parse flow %s failed: %v", flow.Name, err)
		return
	}
	for _, n := range nodes {
		if n.Type == "start" || n.Type == "end" {
			continue
		}
		cloned := make(map[string]any, len(n.Config)+1)
		for k, v := range n.Config {
			cloned[k] = v
		}
		// Always overwrite _groupId from the authoritative Flow record to prevent cross-group spoofing.
		cloned["_groupId"] = flow.GroupID
		p, err := r.Create(n.Protocol, cloned)
		if err != nil {
			logger.Errorf("RegisterFlowProviders: create provider for node %s failed: %v", n.Name, err)
			continue
		}
		taskx.SetProvider(flow.ID, n.ID, p)
	}
}

// RegisterBuiltins registers the built-in http, grpc, remoteFunc, and script factories.
func RegisterBuiltins(r *Registry) {
	r.Register(&HTTPFactory{})
	r.Register(&GRPCFactory{})
	r.Register(&RemoteFuncFactory{})
	r.Register(&ScriptFactory{})
}

var defaultRegistry = func() *Registry {
	r := NewRegistry()
	RegisterBuiltins(r)
	return r
}()

// Default returns the process-wide default Registry pre-populated with built-in protocols.
func Default() *Registry {
	return defaultRegistry
}

// Create builds an ExecutorProvider using the default registry.
func Create(protocol string, config map[string]any) (executor.ExecutorProvider, error) {
	return defaultRegistry.Create(protocol, config)
}

// RegisterFlowProviders creates and registers providers for all nodes in a flow using the default registry.
func RegisterFlowProviders(flow *model.Flow) {
	defaultRegistry.RegisterFlowProviders(flow)
}

func commonRetryFields() []ConfigField {
	return []ConfigField{
		{Name: "retry", Label: "重试次数", Type: "number", Required: false, Default: "3", Description: "失败后的最大重试次数（0 表示不重试）"},
		{Name: "retryInterval", Label: "重试间隔(秒)", Type: "number", Required: false, Default: "10", Description: "每次重试之间的等待秒数"},
		{Name: "uncancellable", Label: "不可取消", Type: "boolean", Required: false, Default: "false", Description: "勾选后，该节点一旦开始执行或已完成，整个任务将不可取消"},
	}
}

func commonAsyncFields() []ConfigField {
	return []ConfigField{
		{Name: "execMode", Label: "执行模式", Type: "select", Required: false, Default: "sync", Options: []string{"sync", "async"}, Description: "sync 同步等待结果，async 异步提交后由客户端上报进度与结果"},
		{Name: "taskTimeout", Label: "异步总超时(秒)", Type: "number", Required: false, Default: "1800", Description: "execMode=async 时任务最大允许执行时长"},
		{Name: "heartbeatTimeout", Label: "进度保活超时(秒)", Type: "number", Required: false, Default: "120", Description: "execMode=async 时超过该时间未收到 ReportProgress 则判超时"},
	}
}
