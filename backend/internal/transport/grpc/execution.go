package grpctransport

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/caiflower/common-tools/web/common/e"
	pb "github.com/caiflower/dagflow/api/proto/dagflow"
	"github.com/caiflower/dagflow/internal/service"
	"github.com/caiflower/dagflow/taskx"
)

// ExecutionGrpcService Execution gRPC 服务实现
type ExecutionGrpcService struct {
	pb.UnimplementedExecutionServiceServer
	svc *service.ExecutionService
}

func NewExecutionGrpcService(svc *service.ExecutionService) *ExecutionGrpcService {
	return &ExecutionGrpcService{svc: svc}
}

func (s *ExecutionGrpcService) Run(ctx context.Context, req *pb.RunFlowRequest) (*pb.ExecutionResponse, error) {
	// 将 proto NodeInput 转换为 map[nodeName]input
	nodeInputs := make(map[string]string)
	for _, ni := range req.NodeInputs {
		if ni.NodeName != "" {
			nodeInputs[ni.NodeName] = ni.Input
		}
	}
	exec, err := s.svc.Run(ctx, &service.RunFlowReq{FlowID: req.FlowId, NodeInputs: nodeInputs})
	if err != nil {
		return nil, err
	}
	return &pb.ExecutionResponse{Execution: execToProto(exec)}, nil
}

func (s *ExecutionGrpcService) Get(ctx context.Context, req *pb.GetExecutionRequest) (*pb.ExecutionResponse, error) {
	exec, err := s.svc.GetStatus(ctx, req.Id)
	if err != nil {
		return nil, err
	}
	return &pb.ExecutionResponse{Execution: execToProto(exec)}, nil
}

func (s *ExecutionGrpcService) List(ctx context.Context, req *pb.ListExecutionRequest) (*pb.ListExecutionResponse, error) {
	execs, total, err := s.svc.ListExecutions(ctx, int(req.GetPage()), int(req.GetPageSize()), req.GetFlowId())
	if err != nil {
		return nil, err
	}
	items := make([]*pb.Execution, len(execs))
	for i, e := range execs {
		items[i] = execToProto(e)
	}
	return &pb.ListExecutionResponse{Items: items, Total: int32(total)}, nil
}

func (s *ExecutionGrpcService) Retry(ctx context.Context, req *pb.RetryExecutionRequest) (*pb.RetryExecutionResponse, error) {
	if req.Id == "" {
		return &pb.RetryExecutionResponse{
			Success: false,
			Message: "execution id is required",
		}, nil
	}

	count, err := s.svc.Retry(ctx, req.Id)
	if err != nil {
		return &pb.RetryExecutionResponse{
			Success:            false,
			Message:            err.Error(),
			ResetSubtasksCount: int32(count),
		}, nil
	}

	return &pb.RetryExecutionResponse{
		Success:            true,
		Message:            "Execution retry initiated successfully",
		ResetSubtasksCount: int32(count),
	}, nil
}

func (s *ExecutionGrpcService) Cancel(ctx context.Context, req *pb.CancelExecutionRequest) (*pb.CancelExecutionResponse, error) {
	if req.Id == "" {
		return &pb.CancelExecutionResponse{
			Success: false,
			Message: "execution id is required",
		}, nil
	}

	res, err := s.svc.Cancel(ctx, req.Id)
	if err != nil {
		msg := "failed to cancel execution"
		var apiErr e.ApiError
		if errors.As(err, &apiErr) && !apiErr.IsInternalError() {
			msg = apiErr.GetMessage()
		}
		return &pb.CancelExecutionResponse{
			Success: false,
			Message: msg,
		}, nil
	}

	msg := "Execution cancelled successfully"
	if res.AlreadyCancelled {
		msg = "Execution already cancelled"
	}
	if len(res.UnconfirmedNodes) > 0 {
		msg = fmt.Sprintf("Execution cancelled, but cancel signal was not confirmed by nodes: %s", strings.Join(res.UnconfirmedNodes, ", "))
	}
	return &pb.CancelExecutionResponse{
		Success:                true,
		Message:                msg,
		CancelledSubtasksCount: int32(res.CancelledSubtasksCount),
	}, nil
}

func (s *ExecutionGrpcService) ReportProgress(ctx context.Context, req *pb.ReportProgressRequest) (*pb.ReportProgressResponse, error) {
	res, err := s.svc.ReportProgress(ctx, taskx.ProgressReport{
		TaskID:        req.GetTaskId(),
		SubtaskID:     req.GetSubtaskId(),
		CallbackToken: req.GetCallbackToken(),
		Progress:      req.GetProgress(),
		HasProgress:   req.GetHasProgress() || req.GetProgress() > 0,
		Message:       req.GetMessage(),
	})
	if err != nil {
		return nil, err
	}
	return &pb.ReportProgressResponse{Cancelled: res.Cancelled}, nil
}

func (s *ExecutionGrpcService) ReportProgressBatch(ctx context.Context, req *pb.ReportProgressBatchRequest) (*pb.ReportProgressBatchResponse, error) {
	reports := make([]taskx.ProgressReport, len(req.GetItems()))
	for i, item := range req.GetItems() {
		reports[i] = taskx.ProgressReport{
			TaskID:        item.GetTaskId(),
			SubtaskID:     item.GetSubtaskId(),
			CallbackToken: item.GetCallbackToken(),
			Progress:      item.GetProgress(),
			HasProgress:   item.GetHasProgress() || item.GetProgress() > 0,
			Message:       item.GetMessage(),
		}
	}
	results, errs, err := s.svc.ReportProgressBatch(ctx, reports)
	if err != nil {
		return nil, err
	}
	resp := &pb.ReportProgressBatchResponse{
		Results: make([]*pb.ReportProgressBatchItemResult, len(reports)),
	}
	for i, r := range reports {
		item := &pb.ReportProgressBatchItemResult{SubtaskId: r.SubtaskID}
		if errs[i] != nil {
			item.Ok = false
			item.Error = errs[i].Error()
		} else {
			item.Ok = true
			if results[i] != nil {
				item.Cancelled = results[i].Cancelled
			}
		}
		resp.Results[i] = item
	}
	return resp, nil
}

func (s *ExecutionGrpcService) ReportResult(ctx context.Context, req *pb.ReportResultRequest) (*pb.ReportResultResponse, error) {
	err := s.svc.ReportResult(ctx, taskx.AsyncResultReport{
		TaskID:        req.GetTaskId(),
		SubtaskID:     req.GetSubtaskId(),
		CallbackToken: req.GetCallbackToken(),
		State:         req.GetState(),
		Output:        req.GetOutput(),
		Error:         req.GetError(),
	})
	if err != nil {
		return nil, err
	}
	return &pb.ReportResultResponse{Ok: true}, nil
}

func execToProto(e *service.Execution) *pb.Execution {
	if e == nil {
		return nil
	}
	nodes := make([]*pb.NodeStatus, len(e.Nodes))
	for i, n := range e.Nodes {
		nodes[i] = &pb.NodeStatus{
			Id:              n.ID,
			Name:            n.Name,
			State:           n.State,
			Input:           n.Input,
			Output:          n.Output,
			StartTime:       n.StartTime,
			EndTime:         n.EndTime,
			DurationMs:      n.DurationMs,
			NodeType:        n.NodeType,
			Protocol:        n.Protocol,
			Progress:        n.Progress,
			ProgressMessage: n.ProgressMessage,
			ProgressWeight:  n.ProgressWeight,
		}
	}
	return &pb.Execution{
		Id:        e.ID,
		FlowId:    e.FlowID,
		FlowName:  e.FlowName,
		State:     e.State,
		StartTime: e.StartTime.String(),
		EndTime:   e.EndTime.String(),
		Nodes:     nodes,
		TaskId:    e.TaskID,
		Progress:  e.Progress,
	}
}
