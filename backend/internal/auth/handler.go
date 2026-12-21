package auth

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"time"

	"github.com/caiflower/common-tools/web/app"
)

// Handler exposes HTTP endpoints for authentication, SSO login, and RBAC/AK-SK administration.
type Handler struct {
	svc *Service
}

// NewHandler creates an HTTP Handler backed by Service.
func NewHandler(svc *Service) *Handler {
	return &Handler{svc: svc}
}

func writeJSONError(reqCtx *app.RequestContext, status int, msg string) {
	reqCtx.JSON(status, map[string]any{
		"error": map[string]any{
			"code":    status,
			"message": msg,
			"type":    http.StatusText(status),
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

func decodeBody(reqCtx *app.RequestContext, dst any) error {
	body := reqCtx.GetBody()
	if len(body) == 0 {
		return nil
	}
	return json.Unmarshal(body, dst)
}

func queryParam(reqCtx *app.RequestContext, key string) string {
	params := reqCtx.GetParams()
	if vals := params[key]; len(vals) > 0 {
		return strings.TrimSpace(vals[0])
	}
	return ""
}

func pathParam(reqCtx *app.RequestContext, key string) string {
	return strings.TrimSpace(reqCtx.Paths.ByName(key))
}

func extractBearerToken(reqCtx *app.RequestContext) string {
	raw := strings.TrimSpace(reqCtx.HeaderGet(HeaderAuthorization))
	if strings.HasPrefix(strings.ToLower(raw), "bearer ") {
		return strings.TrimSpace(raw[7:])
	}
	return ""
}

// GetConfig returns public auth toggle and SSO metadata (always unauthenticated).
func (h *Handler) GetConfig(_ context.Context, reqCtx *app.RequestContext) {
	reqCtx.JSON(http.StatusOK, map[string]any{"data": h.svc.PublicConfig()})
}

// Login authenticates the initialized local admin account via username and password.
func (h *Handler) Login(ctx context.Context, reqCtx *app.RequestContext) {
	var req struct {
		Username string `json:"username"`
		Password string `json:"password"`
	}
	if err := decodeBody(reqCtx, &req); err != nil {
		writeJSONError(reqCtx, http.StatusBadRequest, "invalid request body")
		return
	}
	res, err := h.svc.LoginWithPassword(ctx, req.Username, req.Password)
	if err != nil {
		writeServiceError(reqCtx, err)
		return
	}
	reqCtx.JSON(http.StatusOK, map[string]any{"data": res})
}

// Logout invalidates the caller's session token.
func (h *Handler) Logout(ctx context.Context, reqCtx *app.RequestContext) {
	token := extractBearerToken(reqCtx)
	_ = h.svc.Logout(ctx, token)
	reqCtx.JSON(http.StatusOK, map[string]any{"data": map[string]bool{"ok": true}})
}

// Me returns the authenticated caller's profile, principal, and accessible groups.
func (h *Handler) Me(ctx context.Context, reqCtx *app.RequestContext) {
	p := PrincipalFromContext(ctx)
	if p == nil {
		writeJSONError(reqCtx, http.StatusUnauthorized, "unauthorized")
		return
	}
	user, groups, err := h.svc.GetCurrentUser(ctx, p)
	if err != nil {
		writeServiceError(reqCtx, err)
		return
	}
	reqCtx.JSON(http.StatusOK, map[string]any{
		"data": map[string]any{
			"user":      user,
			"principal": p,
			"groups":    groups,
		},
	})
}

// SSOStart returns the external SSO authorization redirect URL and state.
func (h *Handler) SSOStart(ctx context.Context, reqCtx *app.RequestContext) {
	redirectURI := queryParam(reqCtx, "redirect_uri")
	authURL, state, err := h.svc.StartSSO(ctx, redirectURI)
	if err != nil {
		writeServiceError(reqCtx, err)
		return
	}
	reqCtx.JSON(http.StatusOK, map[string]any{
		"data": map[string]string{
			"authUrl": authURL,
			"state":   state,
		},
	})
}

// SSOCallback completes SSO authorization code exchange and issues a session token.
func (h *Handler) SSOCallback(ctx context.Context, reqCtx *app.RequestContext) {
	var req struct {
		Code        string `json:"code"`
		State       string `json:"state"`
		RedirectURI string `json:"redirectUri"`
	}
	if err := decodeBody(reqCtx, &req); err != nil {
		writeJSONError(reqCtx, http.StatusBadRequest, "invalid request body")
		return
	}
	if req.Code == "" {
		req.Code = queryParam(reqCtx, "code")
	}
	if req.State == "" {
		req.State = queryParam(reqCtx, "state")
	}
	res, err := h.svc.CompleteSSO(ctx, req.Code, req.State, req.RedirectURI)
	if err != nil {
		writeServiceError(reqCtx, err)
		return
	}
	reqCtx.JSON(http.StatusOK, map[string]any{"data": res})
}

// SSOHeaderLogin authenticates via trusted proxy headers when the header SSO plugin is active.
func (h *Handler) SSOHeaderLogin(ctx context.Context, reqCtx *app.RequestContext) {
	headers := make(map[string]string)
	reqCtx.Request.Header.VisitAll(func(k, v []byte) {
		headers[strings.ToLower(string(k))] = string(v)
	})
	res, err := h.svc.LoginWithSSOHeaders(ctx, headers)
	if err != nil {
		writeServiceError(reqCtx, err)
		return
	}
	reqCtx.JSON(http.StatusOK, map[string]any{"data": res})
}

// --- Admin Endpoints (require super admin or matching admin menu) ---

func (h *Handler) requireSuperAdmin(ctx context.Context, reqCtx *app.RequestContext) (*Principal, bool) {
	if !h.svc.Enabled() {
		writeServiceError(reqCtx, ErrAuthDisabled)
		return nil, false
	}
	p := PrincipalFromContext(ctx)
	if p == nil {
		writeJSONError(reqCtx, http.StatusUnauthorized, "unauthorized")
		return nil, false
	}
	if !p.IsSuperAdmin {
		writeJSONError(reqCtx, http.StatusForbidden, "super admin privileges required")
		return nil, false
	}
	return p, true
}

// ListGroups handles GET /api/v1/auth/groups.
func (h *Handler) ListGroups(ctx context.Context, reqCtx *app.RequestContext) {
	if _, ok := h.requireSuperAdmin(ctx, reqCtx); !ok {
		return
	}
	groups, err := h.svc.ListGroups(ctx)
	if err != nil {
		writeServiceError(reqCtx, err)
		return
	}
	reqCtx.JSON(http.StatusOK, map[string]any{"data": map[string]any{"items": groups}})
}

// CreateGroup handles POST /api/v1/auth/groups.
func (h *Handler) CreateGroup(ctx context.Context, reqCtx *app.RequestContext) {
	if _, ok := h.requireSuperAdmin(ctx, reqCtx); !ok {
		return
	}
	var req struct {
		Code        string `json:"code"`
		Name        string `json:"name"`
		Description string `json:"description"`
	}
	if err := decodeBody(reqCtx, &req); err != nil {
		writeJSONError(reqCtx, http.StatusBadRequest, "invalid request body")
		return
	}
	g, err := h.svc.CreateGroup(ctx, req.Code, req.Name, req.Description)
	if err != nil {
		writeServiceError(reqCtx, err)
		return
	}
	reqCtx.JSON(http.StatusOK, map[string]any{"data": g})
}

// UpdateGroup handles PUT /api/v1/auth/groups/:id.
func (h *Handler) UpdateGroup(ctx context.Context, reqCtx *app.RequestContext) {
	if _, ok := h.requireSuperAdmin(ctx, reqCtx); !ok {
		return
	}
	id := pathParam(reqCtx, "id")
	var req struct {
		Name        string `json:"name"`
		Description string `json:"description"`
		Status      *int8  `json:"status"`
	}
	if err := decodeBody(reqCtx, &req); err != nil {
		writeJSONError(reqCtx, http.StatusBadRequest, "invalid request body")
		return
	}
	g, err := h.svc.UpdateGroup(ctx, id, req.Name, req.Description, req.Status)
	if err != nil {
		writeServiceError(reqCtx, err)
		return
	}
	reqCtx.JSON(http.StatusOK, map[string]any{"data": g})
}

// DeleteGroup handles DELETE /api/v1/auth/groups/:id.
func (h *Handler) DeleteGroup(ctx context.Context, reqCtx *app.RequestContext) {
	if _, ok := h.requireSuperAdmin(ctx, reqCtx); !ok {
		return
	}
	if err := h.svc.DeleteGroup(ctx, pathParam(reqCtx, "id")); err != nil {
		writeServiceError(reqCtx, err)
		return
	}
	reqCtx.JSON(http.StatusOK, map[string]any{"data": map[string]bool{"ok": true}})
}

// ListRoles handles GET /api/v1/auth/roles.
func (h *Handler) ListRoles(ctx context.Context, reqCtx *app.RequestContext) {
	if _, ok := h.requireSuperAdmin(ctx, reqCtx); !ok {
		return
	}
	groupID := queryParam(reqCtx, "group_id")
	roles, err := h.svc.ListRoles(ctx, groupID)
	if err != nil {
		writeServiceError(reqCtx, err)
		return
	}
	reqCtx.JSON(http.StatusOK, map[string]any{"data": map[string]any{"items": roles}})
}

// CreateRole handles POST /api/v1/auth/roles.
func (h *Handler) CreateRole(ctx context.Context, reqCtx *app.RequestContext) {
	if _, ok := h.requireSuperAdmin(ctx, reqCtx); !ok {
		return
	}
	var req struct {
		GroupID     string   `json:"groupID"`
		Code        string   `json:"code"`
		Name        string   `json:"name"`
		Description string   `json:"description"`
		Menus       []string `json:"menus"`
	}
	if err := decodeBody(reqCtx, &req); err != nil {
		writeJSONError(reqCtx, http.StatusBadRequest, "invalid request body")
		return
	}
	r, err := h.svc.CreateRole(ctx, req.GroupID, req.Code, req.Name, req.Description, req.Menus)
	if err != nil {
		writeServiceError(reqCtx, err)
		return
	}
	reqCtx.JSON(http.StatusOK, map[string]any{"data": r})
}

// UpdateRole handles PUT /api/v1/auth/roles/:id.
func (h *Handler) UpdateRole(ctx context.Context, reqCtx *app.RequestContext) {
	if _, ok := h.requireSuperAdmin(ctx, reqCtx); !ok {
		return
	}
	id := pathParam(reqCtx, "id")
	var req struct {
		Name        string   `json:"name"`
		Description string   `json:"description"`
		Status      *int8    `json:"status"`
		Menus       []string `json:"menus"`
	}
	if err := decodeBody(reqCtx, &req); err != nil {
		writeJSONError(reqCtx, http.StatusBadRequest, "invalid request body")
		return
	}
	r, err := h.svc.UpdateRole(ctx, id, req.Name, req.Description, req.Status, req.Menus)
	if err != nil {
		writeServiceError(reqCtx, err)
		return
	}
	reqCtx.JSON(http.StatusOK, map[string]any{"data": r})
}

// DeleteRole handles DELETE /api/v1/auth/roles/:id.
func (h *Handler) DeleteRole(ctx context.Context, reqCtx *app.RequestContext) {
	if _, ok := h.requireSuperAdmin(ctx, reqCtx); !ok {
		return
	}
	if err := h.svc.DeleteRole(ctx, pathParam(reqCtx, "id")); err != nil {
		writeServiceError(reqCtx, err)
		return
	}
	reqCtx.JSON(http.StatusOK, map[string]any{"data": map[string]bool{"ok": true}})
}

// ListUsers handles GET /api/v1/auth/users.
func (h *Handler) ListUsers(ctx context.Context, reqCtx *app.RequestContext) {
	if _, ok := h.requireSuperAdmin(ctx, reqCtx); !ok {
		return
	}
	users, err := h.svc.ListUsers(ctx)
	if err != nil {
		writeServiceError(reqCtx, err)
		return
	}
	reqCtx.JSON(http.StatusOK, map[string]any{"data": map[string]any{"items": users}})
}

// UpdateUserStatus handles PUT /api/v1/auth/users/:id/status.
func (h *Handler) UpdateUserStatus(ctx context.Context, reqCtx *app.RequestContext) {
	if _, ok := h.requireSuperAdmin(ctx, reqCtx); !ok {
		return
	}
	var req struct {
		Status int8 `json:"status"`
	}
	if err := decodeBody(reqCtx, &req); err != nil {
		writeJSONError(reqCtx, http.StatusBadRequest, "invalid request body")
		return
	}
	if err := h.svc.UpdateUserStatus(ctx, pathParam(reqCtx, "id"), req.Status); err != nil {
		writeServiceError(reqCtx, err)
		return
	}
	reqCtx.JSON(http.StatusOK, map[string]any{"data": map[string]bool{"ok": true}})
}

// SetUserGroups handles PUT /api/v1/auth/users/:id/groups.
func (h *Handler) SetUserGroups(ctx context.Context, reqCtx *app.RequestContext) {
	if _, ok := h.requireSuperAdmin(ctx, reqCtx); !ok {
		return
	}
	var req struct {
		Groups []UserGroupAssignment `json:"groups"`
	}
	if err := decodeBody(reqCtx, &req); err != nil {
		writeJSONError(reqCtx, http.StatusBadRequest, "invalid request body")
		return
	}
	if err := h.svc.SetUserGroups(ctx, pathParam(reqCtx, "id"), req.Groups); err != nil {
		writeServiceError(reqCtx, err)
		return
	}
	reqCtx.JSON(http.StatusOK, map[string]any{"data": map[string]bool{"ok": true}})
}

// ListAccessKeys handles GET /api/v1/auth/access-keys.
func (h *Handler) ListAccessKeys(ctx context.Context, reqCtx *app.RequestContext) {
	if _, ok := h.requireSuperAdmin(ctx, reqCtx); !ok {
		return
	}
	groupID := queryParam(reqCtx, "group_id")
	items, err := h.svc.ListAccessKeys(ctx, groupID)
	if err != nil {
		writeServiceError(reqCtx, err)
		return
	}
	reqCtx.JSON(http.StatusOK, map[string]any{"data": map[string]any{"items": items}})
}

// CreateAccessKey handles POST /api/v1/auth/access-keys.
func (h *Handler) CreateAccessKey(ctx context.Context, reqCtx *app.RequestContext) {
	p, ok := h.requireSuperAdmin(ctx, reqCtx)
	if !ok {
		return
	}
	var req struct {
		Name      string     `json:"name"`
		GroupID   string     `json:"groupID"`
		Scopes    []string   `json:"scopes"`
		ExpiresAt *time.Time `json:"expiresAt"`
	}
	if err := decodeBody(reqCtx, &req); err != nil {
		writeJSONError(reqCtx, http.StatusBadRequest, "invalid request body")
		return
	}
	res, err := h.svc.CreateAccessKey(ctx, req.Name, req.GroupID, req.Scopes, req.ExpiresAt, p.UserID)
	if err != nil {
		writeServiceError(reqCtx, err)
		return
	}
	reqCtx.JSON(http.StatusOK, map[string]any{"data": res})
}

// UpdateAccessKeyStatus handles PUT /api/v1/auth/access-keys/:id/status.
func (h *Handler) UpdateAccessKeyStatus(ctx context.Context, reqCtx *app.RequestContext) {
	if _, ok := h.requireSuperAdmin(ctx, reqCtx); !ok {
		return
	}
	var req struct {
		Status int8 `json:"status"`
	}
	if err := decodeBody(reqCtx, &req); err != nil {
		writeJSONError(reqCtx, http.StatusBadRequest, "invalid request body")
		return
	}
	if err := h.svc.UpdateAccessKeyStatus(ctx, pathParam(reqCtx, "id"), req.Status); err != nil {
		writeServiceError(reqCtx, err)
		return
	}
	reqCtx.JSON(http.StatusOK, map[string]any{"data": map[string]bool{"ok": true}})
}

// DeleteAccessKey handles DELETE /api/v1/auth/access-keys/:id.
func (h *Handler) DeleteAccessKey(ctx context.Context, reqCtx *app.RequestContext) {
	if _, ok := h.requireSuperAdmin(ctx, reqCtx); !ok {
		return
	}
	if err := h.svc.DeleteAccessKey(ctx, pathParam(reqCtx, "id")); err != nil {
		writeServiceError(reqCtx, err)
		return
	}
	reqCtx.JSON(http.StatusOK, map[string]any{"data": map[string]bool{"ok": true}})
}
