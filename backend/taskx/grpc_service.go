package taskx

import (
	"context"
	"time"

	"github.com/caiflower/common-tools/pkg/basic"
	"github.com/caiflower/dagflow/taskx/dao/model"
	"github.com/caiflower/dagflow/taskx/proto"
)

type taskXServiceServer struct {
	proto.UnimplementedTaskXServiceServer
	receiver *taskReceiver
}

func newTaskXServiceServer(receiver *taskReceiver) *taskXServiceServer {
	return &taskXServiceServer{receiver: receiver}
}

func (s *taskXServiceServer) DeliverSubtask(_ context.Context, req *proto.DeliverRequest) (*proto.DeliverResponse, error) {
	if err := s.receiver.deliverSubtaskBags(protoToSubtaskBags(req.Items), false); err != nil {
		return nil, err
	}
	return &proto.DeliverResponse{}, nil
}

func (s *taskXServiceServer) DeliverSubtaskRollback(_ context.Context, req *proto.DeliverRequest) (*proto.DeliverResponse, error) {
	if err := s.receiver.deliverSubtaskBags(protoToSubtaskBags(req.Items), true); err != nil {
		return nil, err
	}
	return &proto.DeliverResponse{}, nil
}

func (s *taskXServiceServer) HandleTaskImmediately(_ context.Context, req *proto.HandleTaskImmediatelyRequest) (*proto.HandleTaskImmediatelyResponse, error) {
	s.receiver.TaskDispatcher.enqueueTaskIDs(req.TaskIds)
	return &proto.HandleTaskImmediatelyResponse{}, nil
}

func (s *taskXServiceServer) SyncAliveNodes(_ context.Context, req *proto.SyncAliveNodesRequest) (*proto.SyncAliveNodesResponse, error) {
	s.receiver.TaskDispatcher.updateAliveNodes(req.LeaderName, req.AliveNodes)
	return &proto.SyncAliveNodesResponse{}, nil
}

func (s *taskXServiceServer) CancelSubtasks(_ context.Context, req *proto.CancelSubtasksRequest) (*proto.CancelSubtasksResponse, error) {
	count := s.receiver.cancelSubtasks(req.SubtaskIds)
	return &proto.CancelSubtasksResponse{CancelledCount: int32(count)}, nil
}

func subtaskBagToProto(bag *SubtaskBag) *proto.SubtaskPayload {
	if bag == nil || bag.subtask == nil || bag.task == nil {
		return nil
	}
	var lastRunUnix int64
	if !bag.subtask.LastRunTime.IsZero() {
		lastRunUnix = bag.subtask.LastRunTime.Time().Unix()
	}
	return &proto.SubtaskPayload{
		Id:              bag.subtask.ID,
		TaskId:          bag.subtask.TaskID,
		TaskName:        bag.subtask.TaskName,
		ParentTaskName:  bag.task.TaskName,
		RequestId:       bag.task.RequestID,
		Urgent:          bag.task.Urgent,
		Input:           bag.subtask.Input,
		Output:          bag.subtask.Output,
		Settings:        bag.subtask.Settings,
		State:           bag.subtask.State,
		Rollback:        bag.subtask.Rollback,
		Worker:          bag.subtask.Worker,
		Retry:           int32(bag.subtask.Retry),
		RetryInterval:   bag.subtask.RetryInterval,
		Timeout:         int32(bag.subtask.Timeout),
		LastRunTimeUnix: lastRunUnix,
	}
}

func protoToSubtaskBags(items []*proto.SubtaskPayload) []*SubtaskBag {
	bags := make([]*SubtaskBag, 0, len(items))
	for _, item := range items {
		if item == nil {
			continue
		}
		var lastRun basic.Time
		if item.LastRunTimeUnix > 0 {
			lastRun = basic.NewFromTime(time.Unix(item.LastRunTimeUnix, 0))
		}
		bags = append(bags, &SubtaskBag{
			subtask: &model.Subtask{
				ID:            item.Id,
				TaskID:        item.TaskId,
				TaskName:      item.TaskName,
				Input:         item.Input,
				Output:        item.Output,
				Settings:      item.Settings,
				State:         item.State,
				Rollback:      item.Rollback,
				Worker:        item.Worker,
				Retry:         int8(item.Retry),
				RetryInterval: item.RetryInterval,
				Timeout:       int(item.Timeout),
				LastRunTime:   lastRun,
				Status:        1,
			},
			task: &model.Task{
				ID:        item.TaskId,
				TaskName:  item.ParentTaskName,
				RequestID: item.RequestId,
				Urgent:    item.Urgent,
			},
		})
	}
	return bags
}
