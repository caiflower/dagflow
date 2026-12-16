package remoteexec

import (
	"context"
	"fmt"
	"math/rand"
	"time"

	"github.com/caiflower/dagflow/internal/noderegistry"
	pb "github.com/caiflower/dagflow/api/proto/remoteexec"
	"github.com/caiflower/dagflow/taskx/executor"
)

const ProtocolRemoteFunc executor.Protocol = "remoteFunc"

type RemoteFuncProvider struct {
	FuncName         string
	Timeout          time.Duration
	ExecMode         string
	TaskTimeout      time.Duration
	HeartbeatTimeout time.Duration
	Registry         *noderegistry.NodeRegistry
	Pool             *ConnPool
}

func (p *RemoteFuncProvider) Execute(ctx context.Context, data *executor.TaskData) (any, error) {
	nodes, err := p.Registry.GetNodesForFunc(ctx, p.FuncName)
	if err != nil {
		return nil, fmt.Errorf("get nodes for func %q: %w", p.FuncName, err)
	}
	if len(nodes) == 0 {
		return nil, fmt.Errorf("no available nodes for function %q", p.FuncName)
	}

	node := nodes[rand.Intn(len(nodes))]

	conn, err := p.Pool.GetConn(node.Address)
	if err != nil {
		return nil, fmt.Errorf("get connection to %s: %w", node.Address, err)
	}
	defer p.Pool.Release(node.Address)

	client := pb.NewRemoteExecutorClient(conn)

	timeout := p.Timeout
	if timeout <= 0 {
		timeout = 30 * time.Second
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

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
			return nil, fmt.Errorf("remote submit %q: %w", p.FuncName, err)
		}
		if resp.Error != "" {
			return nil, fmt.Errorf("remote submit %q error: %s", p.FuncName, resp.Error)
		}
		if !resp.Accepted {
			return nil, fmt.Errorf("remote submit %q was not accepted", p.FuncName)
		}
		return &executor.AsyncReceipt{
			CallbackToken:    data.CallbackToken,
			HeartbeatTimeout: p.HeartbeatTimeout,
			Timeout:          p.TaskTimeout,
			ExternalID:       resp.ExternalId,
		}, nil
	}

	resp, err := client.Execute(ctx, &pb.ExecuteRequest{
		FuncName: p.FuncName,
		Input:    input,
		TaskId:   data.TaskId,
	})
	if err != nil {
		return nil, fmt.Errorf("remote execute %q: %w", p.FuncName, err)
	}
	if resp.Error != "" {
		return nil, fmt.Errorf("remote function %q error: %s", p.FuncName, resp.Error)
	}

	return resp.Output, nil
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
