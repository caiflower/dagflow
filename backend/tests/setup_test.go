package tests

import (
	"context"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/caiflower/common-tools/cluster"
	dbv1 "github.com/caiflower/common-tools/db/v1"
	globalconfig "github.com/caiflower/common-tools/global/config"
	"github.com/caiflower/common-tools/pkg/bean"
	"github.com/caiflower/common-tools/pkg/logger"
	v2 "github.com/caiflower/common-tools/redis/v2"
	"github.com/caiflower/dagflow/internal/dao"
	"github.com/caiflower/dagflow/internal/dao/model"
	"github.com/caiflower/dagflow/internal/noderegistry"
	"github.com/caiflower/dagflow/internal/protocol"
	"github.com/caiflower/dagflow/internal/provider"
	"github.com/caiflower/dagflow/internal/provider/remoteexec"
	"github.com/caiflower/dagflow/internal/service"
	grpctransport "github.com/caiflower/dagflow/internal/transport/grpc"
	remotepb "github.com/caiflower/dagflow/api/proto/remoteexec"
	"github.com/caiflower/dagflow/taskx"
	taskxModel "github.com/caiflower/dagflow/taskx/dao/model"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
)

type integrationEnv struct {
	mr              *miniredis.Miniredis
	redisClient     v2.RedisClient
	dbClient        *dbv1.Client
	cluster         *cluster.Cluster
	nodeReg         *noderegistry.NodeRegistry
	remotePool      *remoteexec.ConnPool
	flowSvc         *service.FlowService
	execSvc         *service.ExecutionService
	flowGrpcSvc     *grpctransport.FlowGrpcService
	execGrpcSvc     *grpctransport.ExecutionGrpcService
	protoGrpcSvc    *grpctransport.ProtocolGrpcService
	tempDir         string
	receiverStarted bool
}

var testModels = []interface{}{
	(*model.Flow)(nil),
	(*model.ExecutionRecord)(nil),
	(*taskxModel.Task)(nil),
	(*taskxModel.Subtask)(nil),
	(*taskxModel.TaskEdge)(nil),
	(*taskxModel.TaskBak)(nil),
	(*taskxModel.SubtaskBak)(nil),
	(*taskxModel.TaskEdgeArchive)(nil),
}

var env *integrationEnv

func TestMain(m *testing.M) {
	logger.InitLogger(&logger.Config{Level: "WARN"})

	var err error
	env, err = setupIntegrationEnv()
	if err != nil {
		fmt.Fprintf(os.Stderr, "failed to setup integration env: %v\n", err)
		os.Exit(1)
	}

	code := m.Run()
	env.close()
	os.Exit(code)
}

func setupIntegrationEnv() (res *integrationEnv, err error) {
	e := &integrationEnv{}
	defer func() {
		if err != nil {
			e.close()
		}
	}()

	e.tempDir, err = os.MkdirTemp("", "dagflow-integration-*")
	if err != nil {
		return nil, fmt.Errorf("create temp dir: %w", err)
	}

	e.mr, err = miniredis.Run()
	if err != nil {
		return nil, fmt.Errorf("start miniredis: %w", err)
	}

	e.redisClient, err = v2.NewRedisClient(v2.Config{
		Name:  "dagflow-test",
		Addrs: []string{e.mr.Addr()},
	})
	if err != nil {
		return nil, fmt.Errorf("create redis client: %w", err)
	}

	dbPath := filepath.Join(e.tempDir, "dagflow_test.db")
	e.dbClient, err = dbv1.NewDBClient(dbv1.Config{
		Name:    "dagflow",
		Dialect: "sqlite",
		Url:     fmt.Sprintf("file:%s?cache=shared&_fk=1&mode=rwc&_journal_mode=WAL", dbPath),
		MaxOpen: 1,
		MaxIdle: 1,
	})
	if err != nil {
		return nil, fmt.Errorf("create sqlite client: %w", err)
	}

	if err = createSchema(context.Background(), e.dbClient); err != nil {
		return nil, err
	}

	bean.SetBeanOverwrite("dagflow", e.dbClient)

	protoReg := protocol.NewRegistry()
	protocol.RegisterBuiltinProtocols(protoReg)
	bean.AddBean(protoReg)

	dao.Init()
	dao.InitExecutionRecord()
	service.Init()
	service.InitExec()

	e.remotePool = remoteexec.NewConnPool()
	provider.SetRemoteExecutorPool(e.remotePool)

	e.nodeReg = noderegistry.NewNodeRegistry(e.redisClient)
	provider.SetNodeRegistry(e.nodeReg)
	bean.AddBean(e.nodeReg)

	port, err := allocFreePort()
	if err != nil {
		return nil, err
	}

	clusterCfg := cluster.Config{
		Mode:   "cluster",
		Enable: "true",
		Nodes: []*struct {
			Name  string
			IP    string
			Port  int
			Local bool
		}{
			{
				Name:  "dagflow-test-node",
				IP:    "127.0.0.1",
				Port:  port,
				Local: true,
			},
		},
	}
	bean.SetBeanOverwrite("default", &globalconfig.DefaultConfig{
		ClusterConfig: clusterCfg,
	})
	e.cluster, err = cluster.NewClusterWithArgs(clusterCfg, cluster.WithLogger(logger.NewLogger(&logger.Config{Level: "WARN"})))
	if err != nil {
		return nil, fmt.Errorf("create cluster: %w", err)
	}
	bean.AddBean(e.cluster)

	taskx.InitTaskDispatcherWithDB(&taskx.Config{
		SubtaskWorker:            8,
		SubtaskQueueSize:         64,
		SubtaskRollbackWorker:    4,
		SubtaskRollbackQueueSize: 32,
		TaskWorker:               4,
		TaskQueueSize:            32,
		RemoteCallTimeout:        3 * time.Second,
	}, e.dbClient)

	e.protoGrpcSvc = grpctransport.NewProtocolGrpcService()
	bean.AddBean(e.protoGrpcSvc)

	bean.Ioc()

	tracker := cluster.NewDefaultJobTracker(1, taskx.SingletonTaskDispatcher)
	if err = e.cluster.AddJobTracker(tracker); err != nil {
		return nil, fmt.Errorf("add job tracker: %w", err)
	}
	if err = taskx.StartReceiver(); err != nil {
		return nil, fmt.Errorf("start taskx receiver: %w", err)
	}
	e.receiverStarted = true

	if err = e.cluster.Start(); err != nil {
		return nil, fmt.Errorf("start cluster: %w", err)
	}

	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if e.cluster.IsLeader() {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}

	e.flowSvc = bean.GetBeanT[*service.FlowService]()
	e.execSvc = bean.GetBeanT[*service.ExecutionService]()
	e.flowGrpcSvc = grpctransport.NewFlowGrpcService(e.flowSvc)
	e.execGrpcSvc = grpctransport.NewExecutionGrpcService(e.execSvc)
	return e, nil
}

func (e *integrationEnv) close() {
	if e == nil {
		return
	}
	if e.receiverStarted {
		taskx.StopReceiver()
	}
	if e.cluster != nil {
		e.cluster.Close()
	}
	if e.remotePool != nil {
		e.remotePool.Close()
	}
	if e.dbClient != nil {
		e.dbClient.Close()
	}
	if e.redisClient != nil {
		e.redisClient.Close()
	}
	if e.mr != nil {
		e.mr.Close()
	}
	if e.tempDir != "" {
		_ = os.RemoveAll(e.tempDir)
	}
}

func createSchema(ctx context.Context, client *dbv1.Client) error {
	for _, tbl := range testModels {
		if _, err := client.DB.NewCreateTable().Model(tbl).IfNotExists().Exec(ctx); err != nil {
			return fmt.Errorf("create table %T: %w", tbl, err)
		}
	}
	return nil
}

func allocFreePort() (int, error) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return 0, err
	}
	defer lis.Close()
	return lis.Addr().(*net.TCPAddr).Port, nil
}

func resetTestState(t *testing.T) {
	t.Helper()
	ctx := context.Background()

	env.mr.FlushAll()
	taskx.ClearAllProviders()
	service.ResetExecutionCaches()

	for _, m := range testModels {
		_, err := env.dbClient.DB.NewDelete().Model(m).Where("1 = 1").Exec(ctx)
		require.NoError(t, err)
	}
}

func waitForExecutionTerminal(t *testing.T, execID string, timeout time.Duration) *service.Execution {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		exec, err := env.execSvc.GetStatus(context.Background(), execID)
		require.NoError(t, err)
		if exec.State == "succeeded" || exec.State == "failed" {
			return exec
		}
		time.Sleep(100 * time.Millisecond)
	}
	exec, err := env.execSvc.GetStatus(context.Background(), execID)
	require.NoError(t, err)
	t.Fatalf("execution %s did not reach terminal state within %s (last state=%s)", execID, timeout, exec.State)
	return nil
}

func startRemoteExecutorServer(t *testing.T, srv remotepb.RemoteExecutorServer) string {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)

	grpcServer := grpc.NewServer()
	remotepb.RegisterRemoteExecutorServer(grpcServer, srv)
	go func() {
		_ = grpcServer.Serve(lis)
	}()
	t.Cleanup(func() {
		grpcServer.GracefulStop()
		_ = lis.Close()
	})
	return lis.Addr().String()
}
