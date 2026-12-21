package grpctransport

import (
	"fmt"
	"net"

	ctotel "github.com/caiflower/common-tools/otel"
	"github.com/caiflower/common-tools/pkg/logger"
	"github.com/caiflower/dagflow/internal/auth"
	"github.com/caiflower/dagflow/internal/config"
	"github.com/caiflower/dagflow/internal/noderegistry"
	dagflowpb "github.com/caiflower/dagflow/api/proto/dagflow"
	pb "github.com/caiflower/dagflow/api/proto/remoteexec"
	"google.golang.org/grpc"
)

// ServerDeps groups the gRPC service handlers registered on GrpcServer.
type ServerDeps struct {
	Flow         *FlowGrpcService
	Protocol     *ProtocolGrpcService
	Execution    *ExecutionGrpcService
	NodeRegistry *noderegistry.NodeRegistry
	AuthService  *auth.Service
}

// GrpcServer wraps a gRPC server hosting all DAGFlow services as a daemon resource.
type GrpcServer struct {
	server  *grpc.Server
	lis     net.Listener
	deps    ServerDeps
	NodeReg *noderegistry.NodeRegistry `autowired:""`
}

// NewGrpcServer creates a GrpcServer with the given service handlers.
func NewGrpcServer(deps ServerDeps) *GrpcServer {
	return &GrpcServer{deps: deps}
}

// SetServices updates the service handlers registered when Start is called.
func (g *GrpcServer) SetServices(deps ServerDeps) {
	g.deps = deps
}

func (g *GrpcServer) Name() string { return "GrpcServer" }

// Order returns the graceful shutdown order (after HTTP server, before TaskxDaemon).
func (g *GrpcServer) Order() int { return 50 }

func (g *GrpcServer) Start() error {
	port := config.Prop.GRPC.Port
	if port == 0 {
		port = 50051
	}

	lis, err := net.Listen("tcp", fmt.Sprintf(":%d", port))
	if err != nil {
		logger.Errorf("failed to listen on gRPC port %d: %v", port, err)
		return err
	}

	s := grpc.NewServer(
		grpc.ChainUnaryInterceptor(
			ctotel.NewGRPCUnaryServerInterceptor(),
			auth.GRPCUnaryInterceptor(g.deps.AuthService),
		),
		grpc.ChainStreamInterceptor(ctotel.NewGRPCStreamServerInterceptor()),
	)

	// Register NodeRegistry service
	nodeReg := g.deps.NodeRegistry
	if nodeReg == nil {
		nodeReg = g.NodeReg
	}
	if nodeReg != nil {
		pb.RegisterNodeRegistryServer(s, nodeReg)
		logger.Info("gRPC: NodeRegistry service registered")
	}

	// Register Flow/Protocol/Execution services
	if g.deps.Flow != nil {
		dagflowpb.RegisterFlowServiceServer(s, g.deps.Flow)
		logger.Info("gRPC: Flow service registered")
	}
	if g.deps.Protocol != nil {
		dagflowpb.RegisterProtocolServiceServer(s, g.deps.Protocol)
		logger.Info("gRPC: Protocol service registered")
	}
	if g.deps.Execution != nil {
		dagflowpb.RegisterExecutionServiceServer(s, g.deps.Execution)
		logger.Info("gRPC: Execution service registered")
	}

	g.server = s
	g.lis = lis

	logger.Infof("gRPC server listening on %s", g.lis.Addr().String())

	go func() {
		if err := g.server.Serve(g.lis); err != nil {
			logger.Errorf("failed to start gRPC server: %v", err)
		}
	}()

	return nil
}

func (g *GrpcServer) Close() {
	if g.server == nil {
		return
	}
	logger.Info("gRPC server shutting down...")
	g.server.GracefulStop()
	logger.Info("gRPC server stopped")
}
