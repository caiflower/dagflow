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
	"github.com/caiflower/dagflow/internal/api"
	"github.com/caiflower/dagflow/internal/dao"
	"github.com/caiflower/dagflow/internal/dao/model"
	"github.com/caiflower/dagflow/internal/node_registry"
	"github.com/caiflower/dagflow/internal/protocol"
	"github.com/caiflower/dagflow/internal/protocol/remote_executor"
	"github.com/caiflower/dagflow/internal/service"
	"github.com/caiflower/dagflow/taskx"
	taskxModel "github.com/caiflower/dagflow/taskx/dao/model"
	"github.com/stretchr/testify/require"
)

type integrationEnv struct {
	mr           *miniredis.Miniredis
	redisClient  v2.RedisClient
	dbClient     *dbv1.Client
	cluster      *cluster.Cluster
	nodeReg      *node_registry.NodeRegistry
	remotePool   *remote_executor.ConnPool
	flowSvc      *service.FlowService
	execSvc      *service.ExecutionService
	flowGrpcSvc  *api.FlowGrpcService
	execGrpcSvc  *api.ExecutionGrpcService
	protoGrpcSvc *api.ProtocolGrpcService
	tempDir      string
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

func setupIntegrationEnv() (*integrationEnv, error) {
	tempDir, err := os.MkdirTemp("", "dagflow-integration-*")
	if err != nil {
		return nil, fmt.Errorf("create temp dir: %w", err)
	}

	mr, err := miniredis.Run()
	if err != nil {
		_ = os.RemoveAll(tempDir)
		return nil, fmt.Errorf("start miniredis: %w", err)
	}

	redisClient, err := v2.NewRedisClient(v2.Config{
		Name:  "dagflow-test",
		Addrs: []string{mr.Addr()},
	})
	if err != nil {
		mr.Close()
		_ = os.RemoveAll(tempDir)
		return nil, fmt.Errorf("create redis client: %w", err)
	}

	dbPath := filepath.Join(tempDir, "dagflow_test.db")
	dbClient, err := dbv1.NewDBClient(dbv1.Config{
		Name:    "dagflow",
		Dialect: "sqlite",
		Url:     fmt.Sprintf("file:%s?cache=shared&_fk=1&mode=rwc&_journal_mode=WAL", dbPath),
		MaxOpen: 1,
		MaxIdle: 1,
	})
	if err != nil {
		redisClient.Close()
		mr.Close()
		_ = os.RemoveAll(tempDir)
		return nil, fmt.Errorf("create sqlite client: %w", err)
	}

	if err := createSchema(context.Background(), dbClient); err != nil {
		dbClient.Close()
		redisClient.Close()
		mr.Close()
		_ = os.RemoveAll(tempDir)
		return nil, err
	}

	bean.SetBeanOverwrite("dagflow", dbClient)

	protoReg := protocol.NewRegistry()
	protocol.RegisterBuiltinProtocols(protoReg)
	bean.AddBean(protoReg)

	dao.Init()
	dao.InitExecutionRecord()
	service.Init()
	service.InitExec()

	remotePool := remote_executor.NewConnPool()
	service.SetRemoteExecutorPool(remotePool)

	nodeReg := node_registry.NewNodeRegistry(redisClient)
	service.SetNodeRegistry(nodeReg)
	bean.AddBean(nodeReg)

	port, err := allocFreePort()
	if err != nil {
		remotePool.Close()
		dbClient.Close()
		redisClient.Close()
		mr.Close()
		_ = os.RemoveAll(tempDir)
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
	c, err := cluster.NewClusterWithArgs(clusterCfg, cluster.WithLogger(logger.NewLogger(&logger.Config{Level: "WARN"})))
	if err != nil {
		remotePool.Close()
		dbClient.Close()
		redisClient.Close()
		mr.Close()
		_ = os.RemoveAll(tempDir)
		return nil, fmt.Errorf("create cluster: %w", err)
	}
	bean.AddBean(c)

	taskx.InitTaskDispatcherWithDB(&taskx.Config{
		SubtaskWorker:            8,
		SubtaskQueueSize:         64,
		SubtaskRollbackWorker:    4,
		SubtaskRollbackQueueSize: 32,
		TaskWorker:               4,
		TaskQueueSize:            32,
		RemoteCallTimeout:        3 * time.Second,
	}, dbClient)

	protoGrpcSvc := api.NewProtocolGrpcService()
	bean.AddBean(protoGrpcSvc)

	bean.Ioc()

	tracker := cluster.NewDefaultJobTracker(1, taskx.SingletonTaskDispatcher)
	if err := c.AddJobTracker(tracker); err != nil {
		c.Close()
		remotePool.Close()
		dbClient.Close()
		redisClient.Close()
		mr.Close()
		_ = os.RemoveAll(tempDir)
		return nil, fmt.Errorf("add job tracker: %w", err)
	}
	if err := taskx.StartReceiver(); err != nil {
		c.Close()
		remotePool.Close()
		dbClient.Close()
		redisClient.Close()
		mr.Close()
		_ = os.RemoveAll(tempDir)
		return nil, fmt.Errorf("start taskx receiver: %w", err)
	}
	if err := c.Start(); err != nil {
		taskx.StopReceiver()
		c.Close()
		remotePool.Close()
		dbClient.Close()
		redisClient.Close()
		mr.Close()
		_ = os.RemoveAll(tempDir)
		return nil, fmt.Errorf("start cluster: %w", err)
	}

	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if c.IsLeader() {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}

	flowSvc := bean.GetBeanT[*service.FlowService]()
	execSvc := bean.GetBeanT[*service.ExecutionService]()

	return &integrationEnv{
		mr:           mr,
		redisClient:  redisClient,
		dbClient:     dbClient,
		cluster:      c,
		nodeReg:      nodeReg,
		remotePool:   remotePool,
		flowSvc:      flowSvc,
		execSvc:      execSvc,
		flowGrpcSvc:  api.NewFlowGrpcService(flowSvc),
		execGrpcSvc:  api.NewExecutionGrpcService(execSvc),
		protoGrpcSvc: protoGrpcSvc,
		tempDir:      tempDir,
	}, nil
}

func (e *integrationEnv) close() {
	if e == nil {
		return
	}
	taskx.StopReceiver()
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
	tables := []interface{}{
		(*model.Flow)(nil),
		(*model.ExecutionRecord)(nil),
		(*taskxModel.Task)(nil),
		(*taskxModel.Subtask)(nil),
		(*taskxModel.TaskEdge)(nil),
		(*taskxModel.TaskBak)(nil),
		(*taskxModel.SubtaskBak)(nil),
		(*taskxModel.TaskEdgeArchive)(nil),
	}
	for _, tbl := range tables {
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

	models := []interface{}{
		(*model.Flow)(nil),
		(*model.ExecutionRecord)(nil),
		(*taskxModel.Task)(nil),
		(*taskxModel.Subtask)(nil),
		(*taskxModel.TaskEdge)(nil),
		(*taskxModel.TaskBak)(nil),
		(*taskxModel.SubtaskBak)(nil),
		(*taskxModel.TaskEdgeArchive)(nil),
	}
	for _, m := range models {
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
