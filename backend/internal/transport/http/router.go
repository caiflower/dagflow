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
	"github.com/caiflower/dagflow/internal/auth"
	"github.com/caiflower/dagflow/internal/monitor"
	"github.com/caiflower/dagflow/internal/noderegistry"
	grpctransport "github.com/caiflower/dagflow/internal/transport/grpc"
)

// Handlers groups the service implementations exposed via HTTP routes.
type Handlers struct {
	Flow         *grpctransport.FlowGrpcService
	Protocol     *grpctransport.ProtocolGrpcService
	Execution    *grpctransport.ExecutionGrpcService
	NodeRegistry *noderegistry.NodeRegistry
	Monitor      *monitor.Handler
	AuthService  *auth.Service
	Auth         *grpctransport.AuthGrpcService
	EnvVar       *grpctransport.EnvVarGrpcService
}

// RegisterRoutes registers all HTTP API routes and middlewares.
func RegisterRoutes(engine *web.Engine, h Handlers) {
	engine.Use(corsMiddleware)
	engine.Use(ctotel.NewWebMiddleware())
	engine.Use(requestLogMiddleware)
	engine.Use(auth.HTTPAuthMiddleware(h.AuthService))

	v1 := engine.Group("/api/v1")

	// ===== Auth & RBAC Service (Protobuf-defined, HTTP-only) =====
	if h.Auth != nil {
		v1.GRPC("GET", "/auth/config", pb.Auth_GetConfig_Handler, h.Auth)
		v1.GRPC("POST", "/auth/login", pb.Auth_Login_Handler, h.Auth)
		v1.GRPC("POST", "/auth/logout", pb.Auth_Logout_Handler, h.Auth)
		v1.GRPC("GET", "/auth/me", pb.Auth_Me_Handler, h.Auth)
		v1.GRPC("GET", "/auth/sso/start", pb.Auth_SSOStart_Handler, h.Auth)
		v1.GRPC("POST", "/auth/sso/callback", pb.Auth_SSOCallback_Handler, h.Auth)
		v1.GRPC("POST", "/auth/sso/header", pb.Auth_SSOHeaderLogin_Handler, h.Auth)

		v1.GRPC("GET", "/auth/groups", pb.Auth_ListGroups_Handler, h.Auth)
		v1.GRPC("POST", "/auth/groups", pb.Auth_CreateGroup_Handler, h.Auth)
		v1.GRPC("PUT", "/auth/groups/:id", pb.Auth_UpdateGroup_Handler, h.Auth)
		v1.GRPC("DELETE", "/auth/groups/:id", pb.Auth_DeleteGroup_Handler, h.Auth)

		v1.GRPC("GET", "/auth/roles", pb.Auth_ListRoles_Handler, h.Auth)
		v1.GRPC("POST", "/auth/roles", pb.Auth_CreateRole_Handler, h.Auth)
		v1.GRPC("PUT", "/auth/roles/:id", pb.Auth_UpdateRole_Handler, h.Auth)
		v1.GRPC("DELETE", "/auth/roles/:id", pb.Auth_DeleteRole_Handler, h.Auth)

		v1.GRPC("GET", "/auth/users", pb.Auth_ListUsers_Handler, h.Auth)
		v1.GRPC("PUT", "/auth/users/:id/status", pb.Auth_UpdateUserStatus_Handler, h.Auth)
		v1.GRPC("PUT", "/auth/users/:id/groups", pb.Auth_SetUserGroups_Handler, h.Auth)

		v1.GRPC("GET", "/auth/access-keys", pb.Auth_ListAccessKeys_Handler, h.Auth)
		v1.GRPC("POST", "/auth/access-keys", pb.Auth_CreateAccessKey_Handler, h.Auth)
		v1.GRPC("PUT", "/auth/access-keys/:id/status", pb.Auth_UpdateAccessKeyStatus_Handler, h.Auth)
		v1.GRPC("DELETE", "/auth/access-keys/:id", pb.Auth_DeleteAccessKey_Handler, h.Auth)
	}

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

	// ===== Group Encrypted Env Vars (Protobuf-defined, HTTP-only) =====
	if h.EnvVar != nil {
		v1.GRPC("GET", "/env-vars", pb.EnvVar_List_Handler, h.EnvVar)
		v1.GRPC("POST", "/env-vars", pb.EnvVar_Create_Handler, h.EnvVar)
		v1.GRPC("PUT", "/env-vars/:id", pb.EnvVar_Update_Handler, h.EnvVar)
		v1.GRPC("DELETE", "/env-vars/:id", pb.EnvVar_Delete_Handler, h.EnvVar)
	}

	// 健康检查
	v1.GET("/health", healthCheck)
}

// healthCheck 健康检查
func healthCheck(ctx context.Context, reqCtx *app.RequestContext) {
	reqCtx.JSON(200, map[string]string{"status": "ok", "service": "dagflow"})
}
