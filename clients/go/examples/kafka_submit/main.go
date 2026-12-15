package main

import (
	"context"
	"fmt"
	"os"
	"time"

	dagflowpb "github.com/caiflower/dagflow/api/proto/dagflow"
	sdk "github.com/caiflower/dagflow/clients/go"
	sdkkafka "github.com/caiflower/dagflow/clients/go/kafka"
)

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	submitter, err := sdkkafka.NewSubmitter(sdkkafka.Config{
		Brokers:    []string{"127.0.0.1:9092"},
		Topic:      "dagflow.task.submit",
		Idempotent: true,
	})
	if err != nil {
		fmt.Fprintf(os.Stderr, "create kafka submitter: %v\n", err)
		os.Exit(1)
	}
	defer submitter.Close()

	res, err := submitter.Submit(ctx, &sdkkafka.SubmitRequest{
		FlowID: "1",
		NodeInputs: map[string]string{
			"echo": `"example.com/a.png"`,
		},
	})
	if err != nil {
		fmt.Fprintf(os.Stderr, "submit task via kafka: %v\n", err)
		os.Exit(1)
	}
	fmt.Printf("Submitted via Kafka: executionID=%s requestID=%s partition=%d offset=%d\n",
		res.ExecutionID, res.RequestID, res.Partition, res.Offset)

	// Optional: query execution status via gRPC client using the pre-generated ExecutionID.
	client, err := sdk.NewClient("127.0.0.1:50051")
	if err != nil {
		fmt.Fprintf(os.Stderr, "dial dagflow grpc: %v\n", err)
		os.Exit(1)
	}
	defer client.Close()

	execResp, err := client.Execution.Get(ctx, &dagflowpb.GetExecutionRequest{Id: res.ExecutionID})
	if err != nil {
		fmt.Printf("Execution %s not yet indexed or query failed: %v\n", res.ExecutionID, err)
		return
	}
	fmt.Printf("Execution state: %s (taskID=%s)\n", execResp.Execution.State, execResp.Execution.TaskId)
}
