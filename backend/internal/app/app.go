/*
 * Copyright 2026 caiflower Authors
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package app

import (
	"context"
	"runtime"

	dbv1 "github.com/caiflower/common-tools/db/v1"
	"github.com/caiflower/common-tools/global"
	ctotel "github.com/caiflower/common-tools/otel"
	"github.com/caiflower/common-tools/pkg/bean"
	"github.com/caiflower/common-tools/pkg/logger"
	v2 "github.com/caiflower/common-tools/redis/v2"
	"github.com/caiflower/common-tools/web"
	webconfig "github.com/caiflower/common-tools/web/app/server/config"
	"github.com/caiflower/dagflow/internal/auth"
	"github.com/caiflower/dagflow/internal/config"
	"github.com/caiflower/dagflow/internal/dao"
	"github.com/caiflower/dagflow/internal/monitor"
	"github.com/caiflower/dagflow/internal/noderegistry"
	"github.com/caiflower/dagflow/internal/provider"
	"github.com/caiflower/dagflow/internal/provider/remoteexec"
	"github.com/caiflower/dagflow/internal/service"
	grpctransport "github.com/caiflower/dagflow/internal/transport/grpc"
	httptransport "github.com/caiflower/dagflow/internal/transport/http"
	kafkatransport "github.com/caiflower/dagflow/internal/transport/kafka"
	"github.com/caiflower/dagflow/pkg/metrics"
	"github.com/caiflower/dagflow/taskx"
	"github.com/uptrace/bun"
)

// App owns the assembled DAGFlow server components and their startup wiring.
type App struct {
	engine           *web.Engine
	dbClient         *dbv1.Client
	redisClient      v2.RedisClient
	providerRegistry *provider.Registry
	nodeReg          *noderegistry.NodeRegistry
	remotePool       *remoteexec.ConnPool
	grpcServer       *grpctransport.GrpcServer
	httpHandlers     httptransport.Handlers
}

// Bootstrap initializes configuration, infrastructure, services, daemons, and HTTP/gRPC transports.
func Bootstrap() *App {
	config.InitConfig()
	logger.InitLogger(&config.DefaultConfig.LoggerConfig)
	ctotel.Init(config.DefaultConfig.TelemetryConfig)

	if config.Prop.GoMaxProcs > 0 {
		runtime.GOMAXPROCS(config.Prop.GoMaxProcs)
	}

	a := &App{}
	a.initBeans()
	a.initDB()
	a.initServices()

	RegisterTaskxDaemons(a.dbClient, a.redisClient)
	kafkatransport.RegisterKafkaSubmitDaemon()

	bean.Ioc()
	a.initWeb()
	return a
}

// Run blocks on the global resource manager until a shutdown signal is received.
func (a *App) Run() {
	logger.Info("DAGFlow server starting...")
	global.DefaultResourceManger.Signal()
}

func (a *App) initBeans() {
	a.providerRegistry = provider.Default()
	bean.AddBean(a.providerRegistry)

	service.Init()
	service.InitExec()
	service.InitEnvVar()

	a.remotePool = remoteexec.NewConnPool()
	global.DefaultResourceManger.Add(a.remotePool)
	provider.SetRemoteExecutorPool(a.remotePool)

	a.grpcServer = grpctransport.NewGrpcServer(grpctransport.ServerDeps{})
	bean.AddBean(a.grpcServer)
	global.DefaultResourceManger.AddDaemon(a.grpcServer)
}

func (a *App) initServices() {
	flowSvc := bean.GetBeanT[*service.FlowService]()
	execSvc := bean.GetBeanT[*service.ExecutionService]()
	protoGrpcSvc := grpctransport.NewProtocolGrpcService()
	bean.AddBean(protoGrpcSvc)

	flowGrpcSvc := grpctransport.NewFlowGrpcService(flowSvc)
	execGrpcSvc := grpctransport.NewExecutionGrpcService(execSvc)

	a.redisClient = initRedis()
	redisKeys := config.Prop.ResolvedRedisKeys()
	taskx.SetAsyncRedisClient(a.redisClient, redisKeys.Taskx)

	a.nodeReg = noderegistry.NewNodeRegistryWithPrefix(a.redisClient, redisKeys.Node, redisKeys.Func)
	provider.SetNodeRegistry(a.nodeReg)
	service.SetExecutionRedisClient(a.redisClient)
	service.SetExecutionIdempotencyKeyPrefix(redisKeys.SubmitIdem)
	bean.AddBean(a.nodeReg)

	monCfg := config.Prop.Monitor.Normalized()
	tableCfg := config.Prop.Tables.Normalized()
	monTables := monitor.BuiltinTableConfig{
		TaskBucket:    tableCfg.MonitorTaskBucket,
		SubtaskBucket: tableCfg.MonitorSubtaskBucket,
		WorkerBucket:  tableCfg.MonitorWorkerBucket,
	}
	var monDB = (*bun.DB)(nil)
	if a.dbClient != nil {
		monDB = a.dbClient.GetDB()
	}
	if monCfg.Enabled {
		recorders := []metrics.MetricsRecorder{metrics.NewPrometheusRecorder(nil)}
		if monCfg.Builtin.Enabled && monDB != nil {
			builtinRec := monitor.NewBuiltInRecorderWithTables(monDB, "", monCfg.Builtin.FlushInterval, monCfg.Builtin.RetentionDays, monTables)
			recorders = append(recorders, builtinRec)
			global.DefaultResourceManger.AddDaemon(builtinRec)
		}
		if len(recorders) == 1 {
			metrics.SetDefault(recorders[0])
		} else {
			metrics.SetDefault(metrics.NewMultiRecorder(recorders...))
		}
		collector := monitor.NewSnapshotCollector(a.nodeReg, monCfg.SnapshotInterval)
		global.DefaultResourceManger.AddDaemon(collector)
	}
	monHandler := monitor.NewHandler(monCfg, monitor.NewQueryProvider(monCfg, monDB, monTables), flowSvc, a.nodeReg)

	authDAO := dao.NewAuthDAO(a.dbClient, dao.AuthTableNames{
		SysUser:      tableCfg.SysUser,
		SysGroup:     tableCfg.SysGroup,
		SysRole:      tableCfg.SysRole,
		SysRoleMenu:  tableCfg.SysRoleMenu,
		SysUserGroup: tableCfg.SysUserGroup,
		SysAccessKey: tableCfg.SysAccessKey,
	})
	authSvc := auth.NewService(config.Prop.Auth, authDAO, a.redisClient, redisKeys.Auth)
	if err := authSvc.Bootstrap(context.Background()); err != nil {
		panic("failed to bootstrap auth service: " + err.Error())
	}
	bean.AddBean(authSvc)
	authGrpcSvc := grpctransport.NewAuthGrpcService(nil)
	bean.AddBean(authGrpcSvc)

	authNorm := config.Prop.Auth.Normalized()
	scriptCfg := config.Prop.Script.Normalized()
	envMasterKey := scriptCfg.EnvMasterKey
	if envMasterKey == "" {
		envMasterKey = authNorm.SKMasterKey
	}
	if envMasterKey == "" && !authNorm.Enabled {
		envMasterKey = "dagflow-local-dev-env-master-key"
		logger.Warn("script.env_master_key and auth.sk_master_key are empty; using local dev fallback key for group env encryption")
	}
	envVarSvc := bean.GetBeanT[*service.EnvVarService]()
	envVarSvc.SetMasterKey(envMasterKey)
	envVarGrpcSvc := grpctransport.NewEnvVarGrpcService(nil)
	bean.AddBean(envVarGrpcSvc)
	provider.SetEnvVarResolver(envVarSvc)
	provider.SetScriptRuntimeOptions(provider.ScriptRuntimeOptions{
		Enabled:          *scriptCfg.Enabled,
		MaxTimeout:       scriptCfg.MaxTimeout,
		MaxConcurrency:   scriptCfg.MaxConcurrency,
		MaxLogBytes:      scriptCfg.MaxLogBytes,
		AllowHTTP:        *scriptCfg.AllowHTTP,
		AllowPrivateHTTP: scriptCfg.AllowPrivateHTTP,
		AllowedHTTPHosts: scriptCfg.AllowedHTTPHosts,
		HTTPMaxRespBytes: scriptCfg.HTTPMaxRespBytes,
	})

	a.grpcServer.SetServices(grpctransport.ServerDeps{
		Flow:         flowGrpcSvc,
		Protocol:     protoGrpcSvc,
		Execution:    execGrpcSvc,
		NodeRegistry: a.nodeReg,
		AuthService:  authSvc,
	})
	a.httpHandlers = httptransport.Handlers{
		Flow:         flowGrpcSvc,
		Protocol:     protoGrpcSvc,
		Execution:    execGrpcSvc,
		NodeRegistry: a.nodeReg,
		Monitor:      monHandler,
		AuthService:  authSvc,
		Auth:         authGrpcSvc,
		EnvVar:       envVarGrpcSvc,
	}
}

func (a *App) initWeb() {
	webCfg := config.DefaultConfig.GetWebConfigByName("dagflow")
	if webCfg == nil {
		panic("web config 'dagflow' not found in default.yaml")
	}

	a.engine = web.Default(
		webconfig.WithName(webCfg.Name),
		webconfig.WithAddr(webCfg.Addr),
		webconfig.WithEnablePprof(webCfg.EnablePprof),
		webconfig.WithEnableSwagger(webCfg.EnableSwagger),
		webconfig.WithMetrics(webCfg.EnableMetrics),
	)

	httptransport.RegisterRoutes(a.engine, a.httpHandlers)
	global.DefaultResourceManger.AddDaemon(a.engine)
}
