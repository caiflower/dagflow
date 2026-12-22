package auth

import (
	"context"
	"errors"
	"net/http"
	"strings"

	"github.com/caiflower/common-tools/web/app"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

var publicHTTPPaths = map[string]struct{}{
	"/api/v1/health":            {},
	"/api/v1/auth/config":       {},
	"/api/v1/auth/login":        {},
	"/api/v1/auth/sso/start":    {},
	"/api/v1/auth/sso/callback": {},
	"/api/v1/auth/sso/header":   {},
}

var callbackHTTPPaths = map[string]struct{}{
	"/api/v1/subtasks/progress":       {},
	"/api/v1/subtasks/progress/batch": {},
	"/api/v1/subtasks/result":         {},
}

// HTTPAuthMiddleware enforces session or AK/SK authentication and menu-level authorization on HTTP routes.
// When svc is nil or disabled, it injects an AnonymousSuperAdmin principal without blocking requests.
func HTTPAuthMiddleware(svc *Service) func(ctx context.Context, reqCtx *app.RequestContext) {
	return func(ctx context.Context, reqCtx *app.RequestContext) {
		if svc == nil || !svc.Enabled() {
			ctx = WithPrincipal(ctx, AnonymousSuperAdmin())
			reqCtx.SetContext(ctx)
			reqCtx.Next(ctx)
			return
		}

		path := reqCtx.GetPath()
		if path == "/api/v1/auth/sso/header" {
			headers := extractAllHeaders(reqCtx)
			ctx = WithRequestHeaders(ctx, headers)
			reqCtx.SetContext(ctx)
		}
		if _, isPublic := publicHTTPPaths[path]; isPublic {
			reqCtx.Next(ctx)
			return
		}

		ak := strings.TrimSpace(reqCtx.HeaderGet(HeaderAccessKey))
		token := extractBearerToken(reqCtx)
		if token != "" {
			ctx = WithBearerToken(ctx, token)
		}

		// Async subtask callbacks are secured by per-subtask callback_token when AK/SK is not provided.
		if _, isCallback := callbackHTTPPaths[path]; isCallback && ak == "" && token == "" {
			reqCtx.Next(ctx)
			return
		}

		var (
			principal *Principal
			err       error
		)
		if ak != "" {
			ts := strings.TrimSpace(reqCtx.HeaderGet(HeaderTimestamp))
			nonce := strings.TrimSpace(reqCtx.HeaderGet(HeaderNonce))
			sig := strings.TrimSpace(reqCtx.HeaderGet(HeaderSignature))
			principal, err = svc.AuthenticateAKSK(ctx, ak, ts, nonce, sig, reqCtx.GetMethod(), path)
		} else if token != "" {
			reqGroupID := strings.TrimSpace(reqCtx.HeaderGet(HeaderGroupID))
			principal, err = svc.AuthenticateSession(ctx, token, reqGroupID)
		} else {
			writeJSONError(reqCtx, http.StatusUnauthorized, "authentication required")
			reqCtx.Abort()
			return
		}

		if err != nil {
			writeServiceError(reqCtx, err)
			reqCtx.Abort()
			return
		}

		if principal.Kind == PrincipalKindAKSK {
			if _, isCallback := callbackHTTPPaths[path]; !isCallback {
				requiredScope := scopeForHTTPRequest(reqCtx.GetMethod(), path)
				// Fail-closed: AK/SK credentials can only access explicitly scope-mapped endpoints.
				if requiredScope == "" || !principal.HasScope(requiredScope) {
					writeJSONError(reqCtx, http.StatusForbidden, "access key scope denied")
					reqCtx.Abort()
					return
				}
			}
		} else if requiredMenu := menuKeyForPath(path); requiredMenu != "" && !principal.HasMenu(requiredMenu) {
			writeJSONError(reqCtx, http.StatusForbidden, "menu access denied: "+requiredMenu)
			reqCtx.Abort()
			return
		}

		ctx = WithPrincipal(ctx, principal)
		reqCtx.SetContext(ctx)
		reqCtx.Next(ctx)
	}
}

func matchPathPrefix(path, prefix string) bool {
	return path == prefix || strings.HasPrefix(path, prefix+"/")
}

func extractAllHeaders(reqCtx *app.RequestContext) map[string]string {
	headers := make(map[string]string)
	if reqCtx.IsNetpoll() {
		reqCtx.Request.Header.VisitAll(func(k, v []byte) {
			headers[strings.ToLower(string(k))] = string(v)
		})
		return headers
	}
	if _, r := reqCtx.GetResponseWriterAndRequest(); r != nil {
		for k, vals := range r.Header {
			if len(vals) > 0 {
				headers[strings.ToLower(k)] = vals[0]
			}
		}
	}
	return headers
}

func extractBearerToken(reqCtx *app.RequestContext) string {
	raw := strings.TrimSpace(reqCtx.HeaderGet(HeaderAuthorization))
	if strings.HasPrefix(strings.ToLower(raw), "bearer ") {
		return strings.TrimSpace(raw[7:])
	}
	return ""
}

func writeJSONError(reqCtx *app.RequestContext, statusCode int, msg string) {
	reqCtx.JSON(statusCode, map[string]any{
		"error": map[string]any{
			"code":    statusCode,
			"message": msg,
			"type":    http.StatusText(statusCode),
		},
	})
}

func writeServiceError(reqCtx *app.RequestContext, err error) {
	switch {
	case errors.Is(err, ErrAuthDisabled):
		writeJSONError(reqCtx, http.StatusNotFound, err.Error())
	case errors.Is(err, ErrUnauthorized), errors.Is(err, ErrInvalidCreds), errors.Is(err, ErrInvalidSSOState):
		writeJSONError(reqCtx, http.StatusUnauthorized, err.Error())
	case errors.Is(err, ErrForbidden), errors.Is(err, ErrUserDisabled):
		writeJSONError(reqCtx, http.StatusForbidden, err.Error())
	case errors.Is(err, ErrNotFound):
		writeJSONError(reqCtx, http.StatusNotFound, err.Error())
	case errors.Is(err, ErrConflict):
		writeJSONError(reqCtx, http.StatusConflict, err.Error())
	case errors.Is(err, ErrInvalidInput), errors.Is(err, ErrSSONotEnabled):
		writeJSONError(reqCtx, http.StatusBadRequest, err.Error())
	default:
		writeJSONError(reqCtx, http.StatusInternalServerError, err.Error())
	}
}

func menuKeyForPath(path string) string {
	switch {
	case matchPathPrefix(path, "/api/v1/flows"):
		return MenuFlows
	case matchPathPrefix(path, "/api/v1/executions"):
		return MenuExecutions
	case matchPathPrefix(path, "/api/v1/nodes"):
		return MenuNodes
	case matchPathPrefix(path, "/api/v1/protocols"):
		return MenuProtocols
	case matchPathPrefix(path, "/api/v1/monitor"):
		return MenuMonitor
	case matchPathPrefix(path, "/api/v1/env-vars"):
		return MenuEnvVars
	default:
		return ""
	}
}

var callbackGRPCMethods = map[string]struct{}{
	"/dagflow.ExecutionService/ReportProgress":      {},
	"/dagflow.ExecutionService/ReportProgressBatch": {},
	"/dagflow.ExecutionService/ReportResult":        {},
}

func scopeForHTTPRequest(method, path string) string {
	switch {
	case matchPathPrefix(path, "/api/v1/executions"):
		if method == http.MethodGet {
			return ScopeExecutionRead
		}
		return ScopeExecutionRun
	case matchPathPrefix(path, "/api/v1/flows"):
		if method == http.MethodGet || path == "/api/v1/flows/validate" {
			return ScopeFlowRead
		}
		return ScopeFlowWrite
	case matchPathPrefix(path, "/api/v1/nodes"):
		return ScopeWorkerRegister
	case matchPathPrefix(path, "/api/v1/protocols"):
		return ScopeProtocolRead
	case matchPathPrefix(path, "/api/v1/monitor"):
		return ScopeMonitorRead
	case matchPathPrefix(path, "/api/v1/env-vars"):
		if method == http.MethodGet {
			return ScopeEnvRead
		}
		return ScopeEnvWrite
	default:
		return ""
	}
}

func scopeForGRPCMethod(fullMethod string) string {
	switch fullMethod {
	case "/dagflow.ExecutionService/Run",
		"/dagflow.ExecutionService/Retry",
		"/dagflow.ExecutionService/Cancel":
		return ScopeExecutionRun
	case "/dagflow.ExecutionService/Get",
		"/dagflow.ExecutionService/List":
		return ScopeExecutionRead
	case "/dagflow.FlowService/Get",
		"/dagflow.FlowService/List",
		"/dagflow.FlowService/Validate":
		return ScopeFlowRead
	case "/dagflow.FlowService/Create",
		"/dagflow.FlowService/Update",
		"/dagflow.FlowService/Delete":
		return ScopeFlowWrite
	case "/dagflow.ProtocolService/List",
		"/dagflow.ProtocolService/Get":
		return ScopeProtocolRead
	case "/dagflow.remote_executor.NodeRegistry/Register",
		"/dagflow.remote_executor.NodeRegistry/Heartbeat",
		"/dagflow.remote_executor.NodeRegistry/ListNodes",
		"/dagflow.remote_executor.NodeRegistry/GetNode":
		return ScopeWorkerRegister
	default:
		return ""
	}
}

func menuKeyForGRPCMethod(fullMethod string) string {
	switch {
	case strings.HasPrefix(fullMethod, "/dagflow.FlowService/"):
		return MenuFlows
	case strings.HasPrefix(fullMethod, "/dagflow.ExecutionService/"):
		return MenuExecutions
	case strings.HasPrefix(fullMethod, "/dagflow.ProtocolService/"):
		return MenuProtocols
	case strings.HasPrefix(fullMethod, "/dagflow.remote_executor.NodeRegistry/ListNodes"),
		strings.HasPrefix(fullMethod, "/dagflow.remote_executor.NodeRegistry/GetNode"):
		return MenuNodes
	default:
		return ""
	}
}

// GRPCUnaryInterceptor enforces AK/SK or session authentication and menu authorization on incoming gRPC unary RPCs.
// When svc is nil or disabled, it injects an AnonymousSuperAdmin principal.
func GRPCUnaryInterceptor(svc *Service) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		if svc == nil || !svc.Enabled() {
			return handler(WithPrincipal(ctx, AnonymousSuperAdmin()), req)
		}

		md, _ := metadata.FromIncomingContext(ctx)
		ak := firstMD(md, strings.ToLower(HeaderAccessKey))
		authHeader := firstMD(md, strings.ToLower(HeaderAuthorization))

		// Async subtask callbacks are authenticated by per-subtask callback_token when AK/SK is not provided.
		if _, isCallback := callbackGRPCMethods[info.FullMethod]; isCallback && ak == "" && authHeader == "" {
			return handler(ctx, req)
		}

		var (
			principal *Principal
			err       error
		)
		if ak != "" {
			ts := firstMD(md, strings.ToLower(HeaderTimestamp))
			nonce := firstMD(md, strings.ToLower(HeaderNonce))
			sig := firstMD(md, strings.ToLower(HeaderSignature))
			principal, err = svc.AuthenticateAKSK(ctx, ak, ts, nonce, sig, "GRPC", info.FullMethod)
		} else if strings.HasPrefix(strings.ToLower(authHeader), "bearer ") {
			token := strings.TrimSpace(authHeader[7:])
			groupID := firstMD(md, strings.ToLower(HeaderGroupID))
			principal, err = svc.AuthenticateSession(ctx, token, groupID)
		} else {
			return nil, status.Error(codes.Unauthenticated, "missing authentication credentials")
		}

		if err != nil {
			if errors.Is(err, ErrForbidden) || errors.Is(err, ErrUserDisabled) {
				return nil, status.Error(codes.PermissionDenied, err.Error())
			}
			return nil, status.Error(codes.Unauthenticated, err.Error())
		}

		if principal.Kind == PrincipalKindAKSK {
			if _, isCallback := callbackGRPCMethods[info.FullMethod]; !isCallback {
				requiredScope := scopeForGRPCMethod(info.FullMethod)
				// Fail-closed: AK/SK credentials can only access explicitly scope-mapped RPCs.
				if requiredScope == "" || !principal.HasScope(requiredScope) {
					return nil, status.Error(codes.PermissionDenied, "access key scope denied")
				}
			}
		} else if requiredMenu := menuKeyForGRPCMethod(info.FullMethod); requiredMenu != "" && !principal.HasMenu(requiredMenu) {
			return nil, status.Error(codes.PermissionDenied, "menu access denied: "+requiredMenu)
		}

		return handler(WithPrincipal(ctx, principal), req)
	}
}

func firstMD(md metadata.MD, key string) string {
	vals := md.Get(key)
	if len(vals) == 0 {
		return ""
	}
	return strings.TrimSpace(vals[0])
}
