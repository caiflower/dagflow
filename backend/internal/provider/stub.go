package provider

import (
	"context"

	"github.com/caiflower/dagflow/taskx/executor"
)

type stubProvider struct {
	protocol string
}

func (p *stubProvider) Execute(ctx context.Context, data *executor.TaskData) (any, error) {
	return map[string]string{"status": "stub", "protocol": p.protocol}, nil
}

func (p *stubProvider) Protocol() executor.Protocol {
	return executor.Protocol(p.protocol)
}
