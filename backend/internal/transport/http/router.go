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

package httptransport

import (
	"context"

	ctotel "github.com/caiflower/common-tools/otel"
	"github.com/caiflower/common-tools/web"
	"github.com/caiflower/common-tools/web/app"

	pb "github.com/caiflower/dagflow/api/proto/dagflow"
	remote_executor "github.com/caiflower/dagflow/api/proto/remoteexec"
	"github.com/caiflower/dagflow/internal/monitor"
	"github.com/caiflower/dagflow/internal/noderegistry"
	grpctransport "github.com/caiflower/dagflow/internal/transport/grpc"
)

// Handlers groups the gRPC service implementations exposed via HTTP routes.
type Handlers struct {
	Flow         *grpctransport.FlowGrpcService
	Protocol     *grpctransport.ProtocolGrpcService
	Execution    *grpctransport.ExecutionGrpcService
	NodeRegistry *noderegistry.NodeRegistry
	Monitor      *monitor.Handler
}

// RegisterRoutes 注册所有 API 路由（统一 gRPC handler 方式）
func RegisterRoutes(engine *web.Engine, h Handlers) {
	engine.Use(corsMiddleware)
	engine.Use(ctotel.NewWebMiddleware())
	engine.Use(requestLogMiddleware)

	v1 := engine.Group("/api/v1")

	// ===== Flow Service =====
	v1.GRPC("POST", "/flows", pb.Flow_Create_Handler, h.Flow)
	v1.GRPC("GET", "/flows", pb.Flow_List_Handler, h.Flow)
	v1.GRPC("GET", "/flows/:id", pb.Flow_Get_Handler, h.Flow)
	v1.GRPC("PUT", "/flows/:id", pb.Flow_Update_Handler, h.Flow)
	v1.GRPC("DELETE", "/flows/:id", pb.Flow_Delete_Handler, h.Flow)
	v1.GRPC("POST", "/flows/validate", pb.Flow_Validate_Handler, h.Flow)

	// ===== Protocol Service =====
	v1.GRPC("GET", "/protocols", pb.Protocol_List_Handler, h.Protocol)
	v1.GRPC("GET", "/protocols/:name", pb.Protocol_Get_Handler, h.Protocol)

	// ===== Execution Service =====
	v1.GRPC("POST", "/executions/run", pb.Execution_Run_Handler, h.Execution)
	v1.GRPC("GET", "/executions/:id", pb.Execution_Get_Handler, h.Execution)
	v1.GRPC("GET", "/executions", pb.Execution_List_Handler, h.Execution)
	v1.GRPC("POST", "/executions/:id/retry", pb.ExecutionService_Retry_Handler, h.Execution)
	v1.GRPC("POST", "/executions/:id/cancel", pb.ExecutionService_Cancel_Handler, h.Execution)
	v1.GRPC("POST", "/subtasks/progress", pb.Execution_ReportProgress_Handler, h.Execution)
	v1.GRPC("POST", "/subtasks/progress/batch", pb.Execution_ReportProgressBatch_Handler, h.Execution)
	v1.GRPC("POST", "/subtasks/result", pb.Execution_ReportResult_Handler, h.Execution)

	// ===== Node Registry Service =====
	v1.GRPC("GET", "/nodes", remote_executor.NodeRegistry_ListNodes_Handler, h.NodeRegistry)
	v1.GRPC("GET", "/nodes/:id", remote_executor.NodeRegistry_GetNode_Handler, h.NodeRegistry)

	// ===== Monitor Center (Grafana / Pluggable Query Provider) =====
	if h.Monitor != nil {
		v1.GET("/monitor/config", h.Monitor.GetConfig)
		v1.GET("/monitor/tasks", h.Monitor.GetTaskMetrics)
		v1.GET("/monitor/subtasks", h.Monitor.GetSubtaskMetrics)
		v1.GET("/monitor/workers", h.Monitor.GetWorkerMetrics)
	}

	// 健康检查
	v1.GET("/health", healthCheck)
}

// healthCheck 健康检查
func healthCheck(ctx context.Context, reqCtx *app.RequestContext) {
	reqCtx.JSON(200, map[string]string{"status": "ok", "service": "dagflow"})
}
