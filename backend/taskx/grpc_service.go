package taskx

import (
	"context"

	"github.com/caiflower/dagflow/taskx/proto"
)

type taskXServiceServer struct {
	proto.UnimplementedTaskXServiceServer
	receiver *taskReceiver
}

func newTaskXServiceServer(receiver *taskReceiver) *taskXServiceServer {
	return &taskXServiceServer{receiver: receiver}
}

func (s *taskXServiceServer) DeliverTask(ctx context.Context, req *proto.DeliverRequest) (*proto.DeliverResponse, error) {
	if err := s.receiver.deliverTask(ctx, req.Ids); err != nil {
		return nil, err
	}
	return &proto.DeliverResponse{}, nil
}

func (s *taskXServiceServer) DeliverSubtask(ctx context.Context, req *proto.DeliverRequest) (*proto.DeliverResponse, error) {
	if err := s.receiver.deliverSubtask(ctx, req.Ids); err != nil {
		return nil, err
	}
	return &proto.DeliverResponse{}, nil
}

func (s *taskXServiceServer) DeliverSubtaskRollback(ctx context.Context, req *proto.DeliverRequest) (*proto.DeliverResponse, error) {
	if err := s.receiver.deliverSubtaskRollback(ctx, req.Ids); err != nil {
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
