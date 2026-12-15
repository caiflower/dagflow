package provider

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os/exec"
	"strings"

	"github.com/caiflower/dagflow/taskx/executor"
)

type localProvider struct {
	config map[string]any
}

func (p *localProvider) Execute(ctx context.Context, data *executor.TaskData) (any, error) {
	command, _ := p.config["command"].(string)
	if command == "" {
		return map[string]string{"status": "ok", "message": "no command configured"}, nil
	}

	parts := strings.Fields(command)
	if len(parts) == 0 {
		return map[string]string{"status": "ok", "message": "empty command"}, nil
	}

	cmd := exec.CommandContext(ctx, parts[0], parts[1:]...)

	if data != nil && len(data.Subtasks) > 0 {
		inputBytes, _ := json.Marshal(data.Subtasks)
		cmd.Stdin = bytes.NewReader(inputBytes)
	}

	output, err := cmd.CombinedOutput()
	result := map[string]string{
		"command": command,
		"output":  strings.TrimSpace(string(output)),
	}
	if err != nil {
		result["error"] = err.Error()
		return result, fmt.Errorf("command %q failed: %w", command, err)
	}
	return result, nil
}

func (p *localProvider) Protocol() executor.Protocol { return executor.ProtocolLocal }
