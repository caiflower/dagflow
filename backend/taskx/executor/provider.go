package executor

import (
	"context"
	"errors"
	"reflect"
	"time"

	"github.com/caiflower/common-tools/pkg/json"
)

// ErrWorkerBusy indicates that all candidate remote workers are at concurrency capacity.
// taskx requeues the subtask with backoff without consuming its business retry budget.
var ErrWorkerBusy = errors.New("worker busy")

func unmarshalJSON(data []byte, target any) error {
	return json.Unmarshal(data, target)
}

func marshalJSON(v any) ([]byte, error) {
	return json.Marshal(v)
}

// ExecutorProvider 执行器提供者接口（最小接口，仅2个方法）
// 各实现使用泛型替代 interface{} 以提供编译时类型安全
type ExecutorProvider interface {
	// Execute 执行子任务
	Execute(ctx context.Context, data *TaskData) (any, error)
	// Protocol 返回协议类型
	Protocol() Protocol
}

// ExecutorProtocol 执行器协议类型
type Protocol string

const (
	ProtocolLocal  Protocol = "local"  // 本地函数
	ProtocolGRPC   Protocol = "grpc"   // gRPC 远程调用
	ProtocolHTTP   Protocol = "http"   // HTTP REST 调用
	ProtocolMCP    Protocol = "mcp"    // MCP 工具调用
	ProtocolScript Protocol = "script" // 本地沙箱脚本执行
)

// TaskData 任务执行时的数据传递结构
// 与 taskx.TaskData 对应，用于 executor 包的独立定义
type TaskData struct {
	RequestId     string         `json:"requestId"`
	TaskId        string         `json:"taskId"`
	SubTaskId     string         `json:"subTaskId"`
	Input         string         `json:"input"`
	Subtasks      map[string]any `json:"subtasks"`
	CallbackToken string         `json:"callbackToken,omitempty"`
}

// AsyncReceipt is returned by an ExecutorProvider when a long-running subtask has been
// accepted asynchronously and will converge later via ReportProgress / ReportResult.
type AsyncReceipt struct {
	CallbackToken    string
	HeartbeatTimeout time.Duration
	Timeout          time.Duration
	ExternalID       string
}

// UnmarshalInput 将 Input 反序列化到目标类型
func (d *TaskData) UnmarshalInput(target any) error {
	if d.Input == "" {
		return nil
	}
	return unmarshalJSON([]byte(d.Input), target)
}

// TypedProvider 可选接口，提供输入输出类型信息用于编译时校验
// ExecutorProvider 实现此接口后，DAG 编译时会自动校验数据边的类型兼容性
type TypedProvider interface {
	ExecutorProvider
	InputType() reflect.Type
	OutputType() reflect.Type
}

// ConfigurableProvider 可选接口，提供 Provider 配置信息用于持久化
// ExecutorProvider 实现此接口后，AddSubtask 会自动提取配置并持久化到 SubtaskSettings.ProtocolConfig
type ConfigurableProvider interface {
	ExecutorProvider
	ProviderConfig() map[string]any
}

// AsyncCapableProvider is an optional interface implemented by providers that may return *AsyncReceipt.
// When IsAsync returns true, taskx pre-persists the callback token before invoking Execute to prevent submit/callback races.
type AsyncCapableProvider interface {
	ExecutorProvider
	IsAsync() bool
}
