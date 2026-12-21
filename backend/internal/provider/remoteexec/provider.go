package remoteexec

import (
	"context"
	"fmt"
	"math/rand"
	"time"

	pb "github.com/caiflower/dagflow/api/proto/remoteexec"
	"github.com/caiflower/dagflow/internal/noderegistry"
	"github.com/caiflower/dagflow/pkg/metrics"
	"github.com/caiflower/dagflow/taskx/executor"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	ProtocolRemoteFunc  executor.Protocol = "remoteFunc"
	maxFailoverAttempts                   = 3
)

type RemoteFuncProvider struct {
	FuncName         string
	GroupID          string
	Timeout          time.Duration
	ExecMode         string
	TaskTimeout      time.Duration
	HeartbeatTimeout time.Duration
	Registry         *noderegistry.NodeRegistry
	Pool             *ConnPool
}

func (p *RemoteFuncProvider) Execute(ctx context.Context, data *executor.TaskData) (any, error) {
	nodes, err := p.Registry.GetNodesForFuncInGroup(ctx, p.GroupID, p.FuncName)
	if err != nil {
		return nil, fmt.Errorf("get nodes for func %q: %w", p.FuncName, err)
	}
	if len(nodes) == 0 {
		return nil, fmt.Errorf("no available nodes for function %q", p.FuncName)
	}

	candidates := p.orderCandidates(nodes)
	attempts := len(candidates)
	if attempts > maxFailoverAttempts {
		attempts = maxFailoverAttempts
	}

	timeout := p.Timeout
	if timeout <= 0 {
		timeout = 30 * time.Second
	}
	callCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	execMode := p.ExecMode
	if execMode == "" {
		execMode = "sync"
	}

	var lastBusyMsg string
	for i := 0; i < attempts; i++ {
		node := candidates[i]
		callStart := time.Now()
		res, busy, busyMsg, execErr := p.invokeNode(callCtx, node, data)
		callDur := time.Since(callStart)
		if busy {
			metrics.Default().ObserveRemoteFuncCall(node.NodeID, p.FuncName, execMode, "busy", callDur)
			metrics.Default().IncRemoteFuncFailover(p.FuncName, "busy_retry")
			lastBusyMsg = busyMsg
			if p.Pool != nil {
				p.Pool.MarkBusy(node.NodeID, p.FuncName)
			}
			continue
		}
		if execErr != nil {
			metrics.Default().ObserveRemoteFuncCall(node.NodeID, p.FuncName, execMode, "error", callDur)
			return nil, execErr
		}
		metrics.Default().ObserveRemoteFuncCall(node.NodeID, p.FuncName, execMode, "ok", callDur)
		if i > 0 {
			metrics.Default().IncRemoteFuncFailover(p.FuncName, "failover_ok")
		}
		return res, nil
	}

	metrics.Default().IncRemoteFuncFailover(p.FuncName, "exhausted")
	return nil, fmt.Errorf("%w: function %q (%s)", executor.ErrWorkerBusy, p.FuncName, lastBusyMsg)
}

func (p *RemoteFuncProvider) invokeNode(ctx context.Context, node noderegistry.NodeInfo, data *executor.TaskData) (res any, busy bool, busyMsg string, err error) {
	conn, err := p.Pool.GetConn(node.Address)
	if err != nil {
		return nil, false, "", fmt.Errorf("get connection to %s: %w", node.Address, err)
	}
	defer p.Pool.Release(node.Address)

	client := pb.NewRemoteExecutorClient(conn)
	input := []byte(data.Input)

	if p.ExecMode == "async" {
		hbSec := int32(p.HeartbeatTimeout.Seconds())
		if hbSec <= 0 {
			hbSec = 120
		}
		resp, err := client.Submit(ctx, &pb.SubmitRequest{
			FuncName:            p.FuncName,
			Input:               input,
			TaskId:              data.TaskId,
			SubtaskId:           data.SubTaskId,
			CallbackToken:       data.CallbackToken,
			HeartbeatTimeoutSec: hbSec,
		})
		if err != nil {
			if status.Code(err) == codes.ResourceExhausted {
				return nil, true, err.Error(), nil
			}
			return nil, false, "", fmt.Errorf("remote submit %q: %w", p.FuncName, err)
		}
		if resp.GetBusy() {
			msg := resp.GetError()
			if msg == "" {
				msg = "worker busy"
			}
			return nil, true, msg, nil
		}
		if resp.Error != "" {
			return nil, false, "", fmt.Errorf("remote submit %q error: %s", p.FuncName, resp.Error)
		}
		if !resp.Accepted {
			return nil, false, "", fmt.Errorf("remote submit %q was not accepted", p.FuncName)
		}
		return &executor.AsyncReceipt{
			CallbackToken:    data.CallbackToken,
			HeartbeatTimeout: p.HeartbeatTimeout,
			Timeout:          p.TaskTimeout,
			ExternalID:       resp.ExternalId,
		}, false, "", nil
	}

	resp, err := client.Execute(ctx, &pb.ExecuteRequest{
		FuncName: p.FuncName,
		Input:    input,
		TaskId:   data.TaskId,
	})
	if err != nil {
		if status.Code(err) == codes.ResourceExhausted {
			return nil, true, err.Error(), nil
		}
		return nil, false, "", fmt.Errorf("remote execute %q: %w", p.FuncName, err)
	}
	if resp.GetBusy() {
		msg := resp.GetError()
		if msg == "" {
			msg = "worker busy"
		}
		return nil, true, msg, nil
	}
	if resp.Error != "" {
		return nil, false, "", fmt.Errorf("remote function %q error: %s", p.FuncName, resp.Error)
	}

	return resp.Output, false, "", nil
}

type scoredNode struct {
	info noderegistry.NodeInfo
	load float64
}

// orderCandidates partitions nodes into available vs saturated/cooling-down pools and
// iteratively picks from each pool using Power of Two Choices (P2C) on load ratio.
func (p *RemoteFuncProvider) orderCandidates(nodes []noderegistry.NodeInfo) []noderegistry.NodeInfo {
	preferred := make([]scoredNode, 0, len(nodes))
	fallback := make([]scoredNode, 0)

	for _, n := range nodes {
		saturated, load := nodeLoadScore(n, p.FuncName)
		cooling := p.Pool != nil && p.Pool.IsCoolingDown(n.NodeID, p.FuncName)
		if saturated || cooling {
			fallback = append(fallback, scoredNode{info: n, load: load})
		} else {
			preferred = append(preferred, scoredNode{info: n, load: load})
		}
	}

	ordered := make([]noderegistry.NodeInfo, 0, len(nodes))
	ordered = append(ordered, drainP2C(preferred)...)
	ordered = append(ordered, drainP2C(fallback)...)
	return ordered
}

func drainP2C(pool []scoredNode) []noderegistry.NodeInfo {
	out := make([]noderegistry.NodeInfo, 0, len(pool))
	for len(pool) > 0 {
		idx := 0
		if len(pool) >= 2 {
			a := rand.Intn(len(pool))
			b := rand.Intn(len(pool) - 1)
			if b >= a {
				b++
			}
			if pool[a].load < pool[b].load {
				idx = a
			} else if pool[b].load < pool[a].load {
				idx = b
			} else if rand.Intn(2) == 0 {
				idx = a
			} else {
				idx = b
			}
		}
		out = append(out, pool[idx].info)
		pool[idx] = pool[len(pool)-1]
		pool = pool[:len(pool)-1]
	}
	return out
}

func nodeLoadScore(n noderegistry.NodeInfo, funcName string) (bool, float64) {
	var maxLoad float64
	hasLimit := false

	if n.MaxConcurrency > 0 {
		hasLimit = true
		if n.ActiveCount >= n.MaxConcurrency {
			return true, 1.0
		}
		maxLoad = float64(n.ActiveCount) / float64(n.MaxConcurrency)
	}

	if fMax := n.FuncMaxConcurrency[funcName]; fMax > 0 {
		hasLimit = true
		fActive := n.FuncActiveCounts[funcName]
		if fActive >= fMax {
			return true, 1.0
		}
		fLoad := float64(fActive) / float64(fMax)
		if fLoad > maxLoad {
			maxLoad = fLoad
		}
	}

	if !hasLimit {
		return false, 0.1
	}
	return false, maxLoad
}

func (p *RemoteFuncProvider) Protocol() executor.Protocol {
	return ProtocolRemoteFunc
}

func (p *RemoteFuncProvider) IsAsync() bool {
	return p.ExecMode == "async"
}

func (p *RemoteFuncProvider) ProviderConfig() map[string]any {
	cfg := map[string]any{
		"funcName": p.FuncName,
		"timeout":  int(p.Timeout.Seconds()),
	}
	if p.ExecMode != "" {
		cfg["execMode"] = p.ExecMode
	}
	if p.TaskTimeout > 0 {
		cfg["taskTimeout"] = int(p.TaskTimeout.Seconds())
	}
	if p.HeartbeatTimeout > 0 {
		cfg["heartbeatTimeout"] = int(p.HeartbeatTimeout.Seconds())
	}
	return cfg
}
