package app

import (
	"context"
	"time"

	"github.com/caiflower/common-tools/cluster"
	dbv1 "github.com/caiflower/common-tools/db/v1"
	"github.com/caiflower/common-tools/global"
	ctotel "github.com/caiflower/common-tools/otel"
	"github.com/caiflower/common-tools/pkg/bean"
	"github.com/caiflower/common-tools/pkg/crontab"
	"github.com/caiflower/common-tools/pkg/logger"
	v2 "github.com/caiflower/common-tools/redis/v2"
	"github.com/caiflower/dagflow/internal/config"
	"github.com/caiflower/dagflow/internal/dao"
	"github.com/caiflower/dagflow/internal/dao/model"
	"github.com/caiflower/dagflow/internal/provider"
	"github.com/caiflower/dagflow/taskx"
	"github.com/caiflower/dagflow/taskx/types"
)

func NewTaskxDaemon() *TaskxDaemon {
	return &TaskxDaemon{ProviderSync: crontab.NewRegularJob("ProviderSync", func() {
		InitFlowProviders()
	}, crontab.WithInterval(time.Minute), crontab.WithImmediately())}
}

// TaskxDaemon wraps taskx receiver as a global.DefaultResourceManger daemon.
type TaskxDaemon struct {
	Cluster      cluster.ICluster `autowired:""`
	ProviderSync crontab.RegularJob
}

func (d *TaskxDaemon) Name() string { return "TaskxDaemon" }

// Order returns the graceful shutdown order (after HTTP/gRPC servers, before downstream pools and storage).
func (d *TaskxDaemon) Order() int { return 100 }

func (d *TaskxDaemon) Start() error {
	tracker := cluster.NewDefaultJobTracker(5, taskx.SingletonTaskDispatcher)
	if err := d.Cluster.AddJobTracker(tracker); err != nil {
		return err
	}

	err := taskx.StartReceiver()
	if err != nil {
		return err
	}
	if err = d.Cluster.Start(); err != nil {
		return err
	}

	d.ProviderSync.Run()

	return nil
}

func (d *TaskxDaemon) Close() {
	logger.Info("TaskxDaemon shutting down...")
	if d.ProviderSync != nil {
		d.ProviderSync.Stop()
	}
	// Close cluster first to stop job trackers and leadership callbacks before tearing down local pools.
	if d.Cluster != nil {
		d.Cluster.Close()
	}
	taskx.StopDispatcher()
	taskx.StopReceiver()
	logger.Info("TaskxDaemon stopped")
}

func RegisterTaskxDaemons(dbClient *dbv1.Client, redisClient v2.RedisClient) {
	clusterCfg := config.DefaultConfig.ClusterConfig
	skipClusterNoise := ctotel.WithGRPCSkipMethods(
		"/cluster.ClusterService/Ping",
		"/cluster.ClusterService/Heartbeat",
	)
	c, err := cluster.NewClusterWithArgs(
		clusterCfg,
		cluster.WithServerUnaryInterceptors(ctotel.NewGRPCUnaryServerInterceptor(skipClusterNoise)),
		cluster.WithServerStreamInterceptors(ctotel.NewGRPCStreamServerInterceptor(skipClusterNoise)),
		cluster.WithClientUnaryInterceptors(ctotel.NewGRPCUnaryClientInterceptor(skipClusterNoise)),
		cluster.WithClientStreamInterceptors(ctotel.NewGRPCStreamClientInterceptor(skipClusterNoise)),
	)
	if err != nil {
		logger.Errorf("InitTaskx: failed to create cluster: %v", err)
		panic("failed to create cluster: " + err.Error())
	}

	tableCfg := config.Prop.Tables.Normalized()
	taskx.InitTaskDispatcherWithDB(&taskx.Config{
		SubtaskWorker:            50,
		SubtaskQueueSize:         200,
		SubtaskRollbackWorker:    10,
		SubtaskRollbackQueueSize: 100,
		TaskWorker:               5,
		TaskQueueSize:            100,
		RemoteCallTimeout:        3 * time.Second,
		DispatchMode:             config.Prop.Dispatch.Mode,
		ShardCount:               config.Prop.Dispatch.ShardCount,
		DispatchWorker:           config.Prop.Dispatch.Worker,
		ScanBatchLimit:           config.Prop.Dispatch.ScanBatchLimit,
		StorageBackend:           config.Prop.Storage.Backend,
		RedisClient:              redisClient,
		Tables:                   config.Prop.Tables.TaskxTables(),
		RedisKeys:                config.Prop.Storage.TaskxRedisKeys(config.Prop.Dispatch.ShardCount),
		CacheConfig:              config.Prop.Storage.TaskxCacheConfig(),
		BackUpConfig: config.Prop.Backup.TaskxBackupConfig(types.PartitionTable{
			TableName:  tableCfg.ExecutionRecord,
			ColumnName: "created_at",
		}),
	}, dbClient)

	bean.AddBean(c)

	taskxDaemon := NewTaskxDaemon()
	bean.AddBean(taskxDaemon)
	global.DefaultResourceManger.AddDaemon(taskxDaemon)
}

// ===== Flow Provider Registration =====

var lastRegisteredFlowCount = -1

// InitFlowProviders 从 DB 加载所有 Flow 并注册 Provider。
// 在 bean.Ioc() 之后调用。
func InitFlowProviders() {
	flowDAO := bean.GetBeanT[*dao.FlowDAO]()
	if flowDAO == nil {
		logger.Warn("FlowDAO not available, skipping flow provider registration")
		return
	}

	flows, _, err := flowDAO.List(context.Background(), &model.FlowFilter{DisablePage: true})
	if err != nil {
		logger.Errorf("InitFlowProviders: list flows failed: %v", err)
		return
	}

	for i := range flows {
		provider.RegisterFlowProviders(&flows[i])
	}
	if len(flows) != lastRegisteredFlowCount {
		lastRegisteredFlowCount = len(flows)
		logger.Infof("InitFlowProviders: registered providers for %d flows", len(flows))
	} else {
		logger.Debugf("InitFlowProviders: refreshed providers for %d flows", len(flows))
	}
}
