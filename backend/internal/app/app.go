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
	"runtime"

	dbv1 "github.com/caiflower/common-tools/db/v1"
	"github.com/caiflower/common-tools/global"
	ctotel "github.com/caiflower/common-tools/otel"
	"github.com/caiflower/common-tools/pkg/bean"
	"github.com/caiflower/common-tools/pkg/logger"
	v2 "github.com/caiflower/common-tools/redis/v2"
	"github.com/caiflower/common-tools/web"
	webconfig "github.com/caiflower/common-tools/web/app/server/config"
	"github.com/caiflower/dagflow/internal/config"
	"github.com/caiflower/dagflow/internal/noderegistry"
	"github.com/caiflower/dagflow/internal/provider"
	"github.com/caiflower/dagflow/internal/provider/remoteexec"
	"github.com/caiflower/dagflow/internal/service"
	grpctransport "github.com/caiflower/dagflow/internal/transport/grpc"
	httptransport "github.com/caiflower/dagflow/internal/transport/http"
	kafkatransport "github.com/caiflower/dagflow/internal/transport/kafka"
	"github.com/caiflower/dagflow/taskx"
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
	taskx.SetAsyncRedisClient(a.redisClient, config.Prop.Storage.RedisKeyPrefix)

	a.nodeReg = noderegistry.NewNodeRegistry(a.redisClient)
	provider.SetNodeRegistry(a.nodeReg)
	service.SetExecutionRedisClient(a.redisClient)
	bean.AddBean(a.nodeReg)

	a.grpcServer.SetServices(grpctransport.ServerDeps{
		Flow:         flowGrpcSvc,
		Protocol:     protoGrpcSvc,
		Execution:    execGrpcSvc,
		NodeRegistry: a.nodeReg,
	})
	a.httpHandlers = httptransport.Handlers{
		Flow:         flowGrpcSvc,
		Protocol:     protoGrpcSvc,
		Execution:    execGrpcSvc,
		NodeRegistry: a.nodeReg,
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
	)

	httptransport.RegisterRoutes(a.engine, a.httpHandlers)
	global.DefaultResourceManger.AddDaemon(a.engine)
}
