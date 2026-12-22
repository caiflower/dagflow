package auth

import (
	"context"
	"slices"

	"github.com/caiflower/dagflow/internal/dao/model"
)

const (
	PrincipalKindUser      = "user"
	PrincipalKindAKSK      = "aksk"
	PrincipalKindAnonymous = "anonymous"

	MenuFlows      = "flows"
	MenuExecutions = "executions"
	MenuMonitor    = "monitor"
	MenuNodes      = "nodes"
	MenuProtocols  = "protocols"
	MenuEnvVars    = "env_vars"
	MenuGroups     = "groups"
	MenuUsers      = "users"
	MenuAccessKeys = "access_keys"

	ScopeAll            = "*"
	ScopeExecutionRun   = "execution:run"
	ScopeExecutionRead  = "execution:read"
	ScopeWorkerRegister = "worker:register"
	ScopeFlowRead       = "flow:read"
	ScopeFlowWrite      = "flow:write"
	ScopeProtocolRead   = "protocol:read"
	ScopeMonitorRead    = "monitor:read"
	ScopeEnvRead        = "env:read"
	ScopeEnvWrite       = "env:write"
)

var (
	// AllAccessKeyScopes lists every valid fine-grained scope for AK/SK credentials.
	AllAccessKeyScopes = []string{
		ScopeAll,
		ScopeExecutionRun,
		ScopeExecutionRead,
		ScopeWorkerRegister,
		ScopeFlowRead,
		ScopeFlowWrite,
		ScopeProtocolRead,
		ScopeMonitorRead,
		ScopeEnvRead,
		ScopeEnvWrite,
	}

	// DefaultBusinessMenus lists the standard non-admin business menus.
	DefaultBusinessMenus = []string{
		MenuFlows,
		MenuExecutions,
		MenuMonitor,
		MenuNodes,
		MenuProtocols,
		MenuEnvVars,
	}

	// AllMenus lists every valid menu key in the system.
	AllMenus = []string{
		MenuFlows,
		MenuExecutions,
		MenuMonitor,
		MenuNodes,
		MenuProtocols,
		MenuEnvVars,
		MenuGroups,
		MenuUsers,
		MenuAccessKeys,
	}
)

// Principal represents the authenticated caller attached to a request context.
type Principal struct {
	Kind          string   `json:"kind"`
	UserID        string   `json:"userID,omitempty"`
	Username      string   `json:"username,omitempty"`
	DisplayName   string   `json:"displayName,omitempty"`
	IsSuperAdmin  bool     `json:"isSuperAdmin"`
	GroupIDs      []string `json:"groupIDs,omitempty"`
	ActiveGroupID string   `json:"activeGroupID,omitempty"`
	Menus         []string `json:"menus,omitempty"`
	AccessKeyID   string   `json:"accessKeyID,omitempty"`
	Scopes        []string `json:"scopes,omitempty"`
}

// AnonymousSuperAdmin returns a synthetic super-admin principal used when auth.enabled is false.
func AnonymousSuperAdmin() *Principal {
	return &Principal{
		Kind:          PrincipalKindAnonymous,
		UserID:        "anonymous",
		Username:      "anonymous",
		DisplayName:   "Anonymous",
		IsSuperAdmin:  true,
		GroupIDs:      []string{model.DefaultGroupID},
		ActiveGroupID: "",
		Menus:         append([]string(nil), AllMenus...),
		Scopes:        []string{"*"},
	}
}

// CanAccessGroup returns true if the principal is permitted to access resources in groupID.
func (p *Principal) CanAccessGroup(groupID string) bool {
	if p == nil {
		return true
	}
	if p.IsSuperAdmin {
		return true
	}
	if groupID == "" {
		groupID = model.DefaultGroupID
	}
	return slices.Contains(p.GroupIDs, groupID)
}

// HasMenu returns true if the principal has access to menuKey.
func (p *Principal) HasMenu(menuKey string) bool {
	if p == nil || menuKey == "" {
		return true
	}
	if p.IsSuperAdmin {
		return true
	}
	return slices.Contains(p.Menus, "*") || slices.Contains(p.Menus, menuKey)
}

// HasScope returns true if an AK/SK or user principal has the given scope.
func (p *Principal) HasScope(scope string) bool {
	if p == nil || scope == "" {
		return true
	}
	if p.IsSuperAdmin || p.Kind == PrincipalKindUser || p.Kind == PrincipalKindAnonymous {
		return true
	}
	return slices.Contains(p.Scopes, "*") || slices.Contains(p.Scopes, scope)
}

// EffectiveGroupID returns the target group ID for creating new resources or registering workers.
// Non-super-admin principals with no group memberships return "" so callers must reject writes.
func (p *Principal) EffectiveGroupID() string {
	if p == nil {
		return model.DefaultGroupID
	}
	if p.ActiveGroupID != "" {
		return p.ActiveGroupID
	}
	if len(p.GroupIDs) > 0 && p.GroupIDs[0] != "" {
		return p.GroupIDs[0]
	}
	if p.IsSuperAdmin {
		return model.DefaultGroupID
	}
	return ""
}

// FilterGroupIDs returns the group IDs used to filter list queries.
// A nil return means no group filter (global super-admin view).
// A non-nil empty slice means the caller has no accessible groups and should see nothing.
func (p *Principal) FilterGroupIDs() []string {
	if p == nil {
		return nil
	}
	if p.ActiveGroupID != "" {
		return []string{p.ActiveGroupID}
	}
	if p.IsSuperAdmin {
		return nil
	}
	if len(p.GroupIDs) == 0 {
		return []string{}
	}
	return append([]string(nil), p.GroupIDs...)
}

type principalCtxKey struct{}
type bearerTokenCtxKey struct{}
type requestHeadersCtxKey struct{}

// WithPrincipal attaches a Principal to ctx.
func WithPrincipal(ctx context.Context, p *Principal) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, principalCtxKey{}, p)
}

// WithBearerToken attaches the raw HTTP Bearer token to ctx for handlers such as Logout.
func WithBearerToken(ctx context.Context, token string) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, bearerTokenCtxKey{}, token)
}

// BearerTokenFromContext retrieves the Bearer token attached to ctx, or empty string if absent.
func BearerTokenFromContext(ctx context.Context) string {
	if ctx == nil {
		return ""
	}
	token, _ := ctx.Value(bearerTokenCtxKey{}).(string)
	return token
}

// WithRequestHeaders attaches lower-cased HTTP request headers to ctx for header-based SSO login.
func WithRequestHeaders(ctx context.Context, headers map[string]string) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, requestHeadersCtxKey{}, headers)
}

// RequestHeadersFromContext retrieves the HTTP request headers map attached to ctx.
func RequestHeadersFromContext(ctx context.Context) map[string]string {
	if ctx == nil {
		return nil
	}
	headers, _ := ctx.Value(requestHeadersCtxKey{}).(map[string]string)
	return headers
}

// PrincipalFromContext retrieves the Principal from ctx, or nil if absent.
func PrincipalFromContext(ctx context.Context) *Principal {
	if ctx == nil {
		return nil
	}
	p, _ := ctx.Value(principalCtxKey{}).(*Principal)
	return p
}
