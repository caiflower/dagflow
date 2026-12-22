package grpctransport

import (
	"context"
	"time"

	pb "github.com/caiflower/dagflow/api/proto/dagflow"
	"github.com/caiflower/dagflow/internal/service"
)

// EnvVarGrpcService implements pb.EnvVarServiceServer for HTTP-only exposure via engine.GRPC.
// It is intentionally not registered on the external gRPC server.
type EnvVarGrpcService struct {
	pb.UnimplementedEnvVarServiceServer
	Svc *service.EnvVarService `autowired:""`
}

// NewEnvVarGrpcService creates an EnvVarGrpcService backed by service.EnvVarService.
func NewEnvVarGrpcService(svc *service.EnvVarService) *EnvVarGrpcService {
	return &EnvVarGrpcService{Svc: svc}
}

func (s *EnvVarGrpcService) List(ctx context.Context, req *pb.ListEnvVarRequest) (*pb.ListEnvVarResponse, error) {
	items, err := s.Svc.List(ctx, req.GroupId, req.Keyword)
	if err != nil {
		return nil, err
	}
	pbItems := make([]*pb.EnvVar, len(items))
	for i := range items {
		pbItems[i] = envVarViewToProto(items[i])
	}
	return &pb.ListEnvVarResponse{Items: pbItems}, nil
}

func (s *EnvVarGrpcService) Create(ctx context.Context, req *pb.CreateEnvVarRequest) (*pb.EnvVarResponse, error) {
	view, err := s.Svc.Create(ctx, &service.CreateEnvVarReq{
		GroupID:     req.GroupId,
		Key:         req.Key,
		Value:       req.Value,
		Description: req.Description,
	})
	if err != nil {
		return nil, err
	}
	return &pb.EnvVarResponse{Item: envVarViewToProto(*view)}, nil
}

func (s *EnvVarGrpcService) Update(ctx context.Context, req *pb.UpdateEnvVarRequest) (*pb.EnvVarResponse, error) {
	view, err := s.Svc.Update(ctx, req.Id, &service.UpdateEnvVarReq{
		Value:       req.Value,
		Description: req.Description,
	})
	if err != nil {
		return nil, err
	}
	return &pb.EnvVarResponse{Item: envVarViewToProto(*view)}, nil
}

func (s *EnvVarGrpcService) Delete(ctx context.Context, req *pb.DeleteEnvVarRequest) (*pb.DeleteEnvVarResponse, error) {
	if err := s.Svc.Delete(ctx, req.Id); err != nil {
		return nil, err
	}
	return &pb.DeleteEnvVarResponse{Deleted: true}, nil
}

func envVarViewToProto(v service.EnvVarView) *pb.EnvVar {
	return &pb.EnvVar{
		Id:          v.ID,
		GroupId:     v.GroupID,
		Key:         v.Key,
		MaskedValue: v.MaskedValue,
		HasValue:    v.HasValue,
		Description: v.Description,
		CreatedBy:   v.CreatedBy,
		CreateTime:  v.CreateTime.Format(time.RFC3339),
		UpdateTime:  v.UpdateTime.Format(time.RFC3339),
	}
}
