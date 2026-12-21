package auth

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/caiflower/common-tools/pkg/logger"
	"github.com/caiflower/common-tools/pkg/tools"
	v2 "github.com/caiflower/common-tools/redis/v2"
	"github.com/caiflower/dagflow/internal/auth/sso"
	"github.com/caiflower/dagflow/internal/config"
	"github.com/caiflower/dagflow/internal/dao"
	"github.com/caiflower/dagflow/internal/dao/model"
)

const (
	defaultAuthRedisPrefix = "dagflow:auth:"
	ssoStateTTL            = 5 * time.Minute
	akskTimeWindow         = 5 * time.Minute
	akLastUsedThrottle     = 60 * time.Second
)

var (
	ErrAuthDisabled    = errors.New("authentication is disabled")
	ErrUnauthorized    = errors.New("unauthorized")
	ErrForbidden       = errors.New("forbidden")
	ErrInvalidCreds    = errors.New("invalid username or password")
	ErrUserDisabled    = errors.New("user account is disabled")
	ErrInvalidInput    = errors.New("invalid input")
	ErrNotFound        = errors.New("resource not found")
	ErrConflict        = errors.New("resource already exists")
	ErrSSONotEnabled   = errors.New("sso is not enabled")
	ErrInvalidSSOState = errors.New("invalid or expired sso state")
)

// AuthConfigView is the public authentication configuration returned to the frontend.
type AuthConfigView struct {
	AuthEnabled    bool     `json:"authEnabled"`
	SSOEnabled     bool     `json:"ssoEnabled"`
	SSOProvider    string   `json:"ssoProvider,omitempty"`
	SSODisplayName string   `json:"ssoDisplayName,omitempty"`
	SSOHeaderMode  bool     `json:"ssoHeaderMode,omitempty"`
	AvailableMenus []string `json:"availableMenus"`
}

// GroupView represents a business isolation group.
type GroupView struct {
	model.SysGroup
}

// RoleView represents a role with its assigned menu keys.
type RoleView struct {
	model.SysRole
	Menus []string `json:"menus"`
}

// UserGroupAssignment describes a user's membership and role in a group.
type UserGroupAssignment struct {
	GroupID   string `json:"groupID"`
	GroupCode string `json:"groupCode,omitempty"`
	GroupName string `json:"groupName,omitempty"`
	RoleID    string `json:"roleID"`
	RoleName  string `json:"roleName,omitempty"`
}

// UserView represents a user along with their group memberships.
type UserView struct {
	model.SysUser
	Groups []UserGroupAssignment `json:"groups"`
}

// LoginResult is returned on successful password or SSO login.
type LoginResult struct {
	Token     string      `json:"token"`
	ExpiresAt time.Time   `json:"expiresAt"`
	User      *UserView   `json:"user"`
	Principal *Principal  `json:"principal"`
	Groups    []GroupView `json:"groups"`
}

// AccessKeyView represents an access key record safe for listing.
type AccessKeyView struct {
	ID         string     `json:"id"`
	Name       string     `json:"name"`
	AccessKey  string     `json:"accessKey"`
	GroupID    string     `json:"groupID"`
	Scopes     []string   `json:"scopes"`
	Status     int8       `json:"status"`
	ExpiresAt  *time.Time `json:"expiresAt,omitempty"`
	LastUsedAt *time.Time `json:"lastUsedAt,omitempty"`
	CreatedBy  string     `json:"createdBy"`
	CreateTime time.Time  `json:"createTime"`
	UpdateTime time.Time  `json:"updateTime"`
}

// CreateAccessKeyResult includes the one-time plaintext SecretKey upon creation.
type CreateAccessKeyResult struct {
	AccessKeyView
	SecretKey string `json:"secretKey"`
}

// Service manages authentication, SSO plugins, RBAC groups/menus, and AK/SK credentials.
type Service struct {
	cfg           config.AuthConfig
	dao           *dao.AuthDAO
	redis         v2.RedisClient
	redisPrefix   string
	ssoPlugin     sso.SSOPlugin
	nowFunc       func() time.Time
	lastTouchSeen sync.Map // map[string]int64 (akID -> unix seconds)
}

// NewService creates an auth Service with normalized config and Redis key prefix.
func NewService(cfg config.AuthConfig, authDAO *dao.AuthDAO, redisClient v2.RedisClient, redisPrefix string) *Service {
	p := strings.Trim(redisPrefix, ":")
	if p == "" {
		p = defaultAuthRedisPrefix
	} else {
		p = p + ":"
	}
	return &Service{
		cfg:         cfg.Normalized(),
		dao:         authDAO,
		redis:       redisClient,
		redisPrefix: p,
		nowFunc:     time.Now,
	}
}

// Enabled reports whether authentication and group isolation enforcement is active.
func (s *Service) Enabled() bool {
	return s != nil && s.cfg.Enabled
}

// PublicConfig returns the public auth configuration for frontend bootstrapping.
func (s *Service) PublicConfig() AuthConfigView {
	if !s.Enabled() {
		return AuthConfigView{
			AuthEnabled:    false,
			AvailableMenus: append([]string(nil), AllMenus...),
		}
	}
	_, isHeader := s.ssoPlugin.(sso.HeaderAuthenticator)
	return AuthConfigView{
		AuthEnabled:    true,
		SSOEnabled:     s.cfg.SSO.Enabled && s.ssoPlugin != nil,
		SSOProvider:    s.cfg.SSO.Provider,
		SSODisplayName: s.cfg.SSO.DisplayName,
		SSOHeaderMode:  isHeader,
		AvailableMenus: append([]string(nil), AllMenus...),
	}
}

// Bootstrap initializes the default group, sole local admin user, and configured SSO plugin when auth is enabled.
func (s *Service) Bootstrap(ctx context.Context) error {
	if !s.Enabled() {
		return nil
	}
	if s.dao == nil {
		return errors.New("auth enabled but AuthDAO is not initialized")
	}
	if s.redis == nil {
		return errors.New("auth enabled but Redis client is not initialized")
	}
	if strings.TrimSpace(s.cfg.SKMasterKey) == "" {
		return errors.New("auth.sk_master_key (or DAGFLOW_AUTH_SK_MASTER_KEY) is required when auth.enabled is true")
	}

	if err := s.ensureDefaultGroup(ctx); err != nil {
		return fmt.Errorf("ensure default group: %w", err)
	}
	if err := s.ensureBuiltinRoles(ctx); err != nil {
		return fmt.Errorf("ensure builtin roles: %w", err)
	}
	if err := s.ensureLocalAdmin(ctx); err != nil {
		return fmt.Errorf("ensure local admin: %w", err)
	}
	if s.cfg.SSO.Enabled && s.cfg.SSO.Provider != "" {
		plugin, err := sso.Create(s.cfg.SSO.Provider, s.cfg.SSO.Options)
		if err != nil {
			return fmt.Errorf("init sso plugin %q: %w", s.cfg.SSO.Provider, err)
		}
		s.ssoPlugin = plugin
		logger.Infof("auth: SSO plugin %q initialized", plugin.Name())
	}
	return nil
}

// SetSSOPlugin allows programmatic injection of a custom SSOPlugin (e.g. in tests or custom builds).
func (s *Service) SetSSOPlugin(plugin sso.SSOPlugin) {
	s.ssoPlugin = plugin
	if plugin != nil {
		s.cfg.SSO.Enabled = true
		if s.cfg.SSO.Provider == "" {
			s.cfg.SSO.Provider = plugin.Name()
		}
	}
}

func (s *Service) ensureDefaultGroup(ctx context.Context) error {
	_, err := s.dao.GetGroupByID(ctx, model.DefaultGroupID)
	if err == nil {
		return nil
	}
	if !isNotFound(err) {
		return err
	}
	now := s.nowFunc()
	g := &model.SysGroup{
		ID:          model.DefaultGroupID,
		Code:        model.DefaultGroupCode,
		Name:        model.DefaultGroupName,
		Description: "Default workspace group",
		Status:      1,
		CreateTime:  now,
		UpdateTime:  now,
	}
	return s.dao.InsertGroup(ctx, g)
}

func (s *Service) ensureBuiltinRoles(ctx context.Context) error {
	builtins := []struct {
		id    string
		code  string
		name  string
		desc  string
		menus []string
	}{
		{
			id:    model.BuiltinRoleIDRD,
			code:  "rd",
			name:  "研发",
			desc:  "拥有组内全部业务菜单（Flows、执行记录、监控中心、节点管理、协议注册）",
			menus: DefaultBusinessMenus,
		},
		{
			id:    model.BuiltinRoleIDPM,
			code:  "pm",
			name:  "产品",
			desc:  "可查看与编排 Flows 及执行记录",
			menus: []string{MenuFlows, MenuExecutions},
		},
		{
			id:    model.BuiltinRoleIDViewer,
			code:  "viewer",
			name:  "只读观察员",
			desc:  "可查看执行记录与监控中心",
			menus: []string{MenuExecutions, MenuMonitor},
		},
	}

	now := s.nowFunc()
	for _, b := range builtins {
		if _, err := s.dao.GetRoleByID(ctx, b.id); err == nil {
			continue
		} else if !isNotFound(err) {
			return err
		}
		role := &model.SysRole{
			ID:          b.id,
			GroupID:     "",
			Code:        b.code,
			Name:        b.name,
			Description: b.desc,
			IsBuiltin:   1,
			Status:      1,
			CreateTime:  now,
			UpdateTime:  now,
		}
		if err := s.dao.InsertRole(ctx, role); err != nil {
			return err
		}
		if err := s.dao.ReplaceRoleMenus(ctx, role.ID, b.menus); err != nil {
			return err
		}
	}
	return nil
}

func (s *Service) ensureLocalAdmin(ctx context.Context) error {
	_, err := s.dao.GetLocalAdmin(ctx)
	if err == nil {
		return nil
	}
	if !isNotFound(err) {
		return err
	}

	plainPwd := s.cfg.Admin.InitPassword
	generated := false
	if plainPwd == "" {
		raw, err := GenerateRandomHex(8)
		if err != nil {
			return err
		}
		plainPwd = raw
		generated = true
	}
	hash, err := HashPassword(plainPwd)
	if err != nil {
		return err
	}
	now := s.nowFunc()
	admin := &model.SysUser{
		ID:           tools.GenerateId("u"),
		Username:     s.cfg.Admin.Username,
		DisplayName:  "Administrator",
		AuthType:     model.AuthTypeLocal,
		PasswordHash: hash,
		IsSuperAdmin: 1,
		Status:       1,
		CreateTime:   now,
		UpdateTime:   now,
	}
	if err := s.dao.InsertUser(ctx, admin); err != nil {
		return err
	}
	if generated {
		logger.Warnf("auth: initialized local admin %q with generated one-time password: %s", admin.Username, plainPwd)
	} else {
		logger.Infof("auth: initialized local admin %q", admin.Username)
	}
	return nil
}

// LoginWithPassword authenticates the sole initialized local admin account via username and password.
func (s *Service) LoginWithPassword(ctx context.Context, username, password string) (*LoginResult, error) {
	if !s.Enabled() {
		return nil, ErrAuthDisabled
	}
	u, err := s.dao.GetUserByUsername(ctx, strings.TrimSpace(username))
	if err != nil {
		if isNotFound(err) {
			return nil, ErrInvalidCreds
		}
		return nil, err
	}
	// Password login is strictly limited to the initialized local admin account.
	if u.AuthType != model.AuthTypeLocal || u.IsSuperAdmin != 1 {
		return nil, ErrInvalidCreds
	}
	if u.Status != 1 {
		return nil, ErrUserDisabled
	}
	if !VerifyPassword(u.PasswordHash, password) {
		return nil, ErrInvalidCreds
	}
	return s.createSessionForUser(ctx, u)
}

// StartSSO creates a CSRF state token bound to redirectURI and returns the external SSO authorization redirect URL.
func (s *Service) StartSSO(ctx context.Context, redirectURI string) (string, string, error) {
	if !s.Enabled() {
		return "", "", ErrAuthDisabled
	}
	if !s.cfg.SSO.Enabled || s.ssoPlugin == nil {
		return "", "", ErrSSONotEnabled
	}
	if s.redis == nil {
		return "", "", errors.New("redis is required for sso state storage")
	}
	state, err := GenerateRandomHex(16)
	if err != nil {
		return "", "", err
	}
	resolvedRedirect := strings.TrimSpace(s.cfg.SSO.Options["redirect_url"])
	if resolvedRedirect == "" {
		resolvedRedirect = strings.TrimSpace(redirectURI)
	}
	if err := s.redis.Cmd().Set(ctx, s.ssoStateKey(state), resolvedRedirect, ssoStateTTL).Err(); err != nil {
		return "", "", fmt.Errorf("store sso state: %w", err)
	}
	authURL, err := s.ssoPlugin.AuthURL(ctx, state, resolvedRedirect)
	if err != nil {
		return "", "", err
	}
	return authURL, state, nil
}

// CompleteSSO validates state and redirectURI, exchanges the authorization code via the configured SSOPlugin,
// JIT-provisions the user, and issues a session token.
func (s *Service) CompleteSSO(ctx context.Context, code, state, redirectURI string) (*LoginResult, error) {
	if !s.Enabled() {
		return nil, ErrAuthDisabled
	}
	if !s.cfg.SSO.Enabled || s.ssoPlugin == nil {
		return nil, ErrSSONotEnabled
	}
	if s.redis == nil {
		return nil, ErrUnauthorized
	}
	if strings.TrimSpace(code) == "" || strings.TrimSpace(state) == "" {
		return nil, ErrInvalidSSOState
	}

	key := s.ssoStateKey(state)
	storedRedirect, err := s.redis.Cmd().GetDel(ctx, key).Result()
	if err != nil {
		return nil, ErrInvalidSSOState
	}

	effectiveRedirect := storedRedirect
	if reqRedir := strings.TrimSpace(redirectURI); effectiveRedirect != "" && reqRedir != "" && reqRedir != effectiveRedirect {
		return nil, ErrInvalidSSOState
	}
	if effectiveRedirect == "" {
		effectiveRedirect = strings.TrimSpace(redirectURI)
	}

	ext, err := s.ssoPlugin.Exchange(ctx, code, effectiveRedirect)
	if err != nil {
		logger.Warnf("auth: sso exchange failed (provider=%s): %v", s.cfg.SSO.Provider, err)
		return nil, fmt.Errorf("%w: sso authentication failed", ErrUnauthorized)
	}
	return s.loginExternalIdentity(ctx, ext)
}

// LoginWithSSOHeaders authenticates a request using a HeaderAuthenticator SSO plugin.
func (s *Service) LoginWithSSOHeaders(ctx context.Context, headers map[string]string) (*LoginResult, error) {
	if !s.Enabled() {
		return nil, ErrAuthDisabled
	}
	if !s.cfg.SSO.Enabled || s.ssoPlugin == nil {
		return nil, ErrSSONotEnabled
	}
	ha, ok := s.ssoPlugin.(sso.HeaderAuthenticator)
	if !ok {
		return nil, fmt.Errorf("%w: configured sso plugin does not support header authentication", ErrInvalidInput)
	}
	ext, err := ha.AuthenticateHeader(ctx, headers)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrUnauthorized, err)
	}
	return s.loginExternalIdentity(ctx, ext)
}

func (s *Service) loginExternalIdentity(ctx context.Context, ext *sso.ExternalIdentity) (*LoginResult, error) {
	if ext == nil || strings.TrimSpace(ext.Subject) == "" {
		return nil, ErrUnauthorized
	}
	provider := ext.Provider
	if provider == "" {
		provider = s.cfg.SSO.Provider
	}

	u, err := s.dao.GetUserBySSO(ctx, provider, ext.Subject)
	if err != nil {
		if !isNotFound(err) {
			return nil, err
		}
		// JIT provision new SSO user with no local password.
		now := s.nowFunc()
		username := strings.TrimSpace(ext.Username)
		if username == "" {
			username = provider + ":" + ext.Subject
		}
		if _, checkErr := s.dao.GetUserByUsername(ctx, username); checkErr == nil {
			sum := sha256.Sum256([]byte(provider + ":" + ext.Subject))
			username = username + "_" + hex.EncodeToString(sum[:4])
		}
		displayName := strings.TrimSpace(ext.DisplayName)
		if displayName == "" {
			displayName = username
		}
		u = &model.SysUser{
			ID:           tools.GenerateId("u"),
			Username:     username,
			DisplayName:  displayName,
			Email:        strings.TrimSpace(ext.Email),
			AuthType:     model.AuthTypeSSO,
			SSOProvider:  provider,
			SSOSubject:   ext.Subject,
			IsSuperAdmin: 0,
			Status:       1,
			CreateTime:   now,
			UpdateTime:   now,
		}
		if err := s.dao.InsertUser(ctx, u); err != nil {
			// Handle concurrent first-time SSO login race by re-fetching the provisioned user.
			if existing, getErr := s.dao.GetUserBySSO(ctx, provider, ext.Subject); getErr == nil && existing != nil {
				u = existing
			} else {
				return nil, fmt.Errorf("provision sso user: %w", err)
			}
		}
	} else {
		if u.Status != 1 {
			return nil, ErrUserDisabled
		}
		if ext.DisplayName != "" {
			u.DisplayName = ext.DisplayName
		}
		if ext.Email != "" {
			u.Email = ext.Email
		}
	}

	return s.createSessionForUser(ctx, u)
}

func (s *Service) createSessionForUser(ctx context.Context, u *model.SysUser) (*LoginResult, error) {
	now := s.nowFunc()
	u.LastLoginAt = &now
	_ = s.dao.UpdateUser(ctx, u)

	token, err := GenerateRandomHex(32)
	if err != nil {
		return nil, err
	}
	if s.redis != nil {
		if err := s.redis.Cmd().Set(ctx, s.sessionKey(token), u.ID, s.cfg.SessionTTL).Err(); err != nil {
			return nil, fmt.Errorf("store session: %w", err)
		}
	}

	principal, userView, groups, err := s.buildUserPrincipal(ctx, u, "")
	if err != nil {
		return nil, err
	}
	return &LoginResult{
		Token:     token,
		ExpiresAt: now.Add(s.cfg.SessionTTL),
		User:      userView,
		Principal: principal,
		Groups:    groups,
	}, nil
}

// Logout invalidates an active session token in Redis.
func (s *Service) Logout(ctx context.Context, token string) error {
	if s.redis == nil || strings.TrimSpace(token) == "" {
		return nil
	}
	return s.redis.Cmd().Del(ctx, s.sessionKey(token)).Err()
}

// AuthenticateSession validates a bearer session token and builds the caller Principal.
func (s *Service) AuthenticateSession(ctx context.Context, token, requestedGroupID string) (*Principal, error) {
	if !s.Enabled() {
		return AnonymousSuperAdmin(), nil
	}
	token = strings.TrimSpace(token)
	if token == "" || s.redis == nil {
		return nil, ErrUnauthorized
	}
	userID, err := s.redis.Cmd().Get(ctx, s.sessionKey(token)).Result()
	if err != nil || userID == "" {
		return nil, ErrUnauthorized
	}
	u, err := s.dao.GetUserByID(ctx, userID)
	if err != nil {
		return nil, ErrUnauthorized
	}
	if u.Status != 1 {
		return nil, ErrUserDisabled
	}
	p, _, _, err := s.buildUserPrincipal(ctx, u, requestedGroupID)
	return p, err
}

// GetCurrentUser returns the authenticated user's full profile, accessible groups, and active principal.
func (s *Service) GetCurrentUser(ctx context.Context, p *Principal) (*UserView, []GroupView, error) {
	if p == nil || p.Kind == PrincipalKindAnonymous {
		return &UserView{
			SysUser: model.SysUser{
				ID:           "anonymous",
				Username:     "anonymous",
				DisplayName:  "Anonymous",
				AuthType:     model.AuthTypeLocal,
				IsSuperAdmin: 1,
				Status:       1,
			},
		}, nil, nil
	}
	u, err := s.dao.GetUserByID(ctx, p.UserID)
	if err != nil {
		return nil, nil, err
	}
	_, userView, groups, err := s.buildUserPrincipal(ctx, u, p.ActiveGroupID)
	return userView, groups, err
}

func (s *Service) buildUserPrincipal(ctx context.Context, u *model.SysUser, requestedGroupID string) (*Principal, *UserView, []GroupView, error) {
	isSuper := u.IsSuperAdmin == 1
	requestedGroupID = strings.TrimSpace(requestedGroupID)

	var (
		groups        []model.SysGroup
		groupViews    []GroupView
		groupIDs      []string
		assigns       []UserGroupAssignment
		roleIDByGroup = make(map[string]string)
		err           error
	)

	if isSuper {
		groups, err = s.dao.ListGroups(ctx)
		if err != nil {
			return nil, nil, nil, err
		}
		for _, g := range groups {
			if g.Status == 1 {
				groupIDs = append(groupIDs, g.ID)
			}
		}
	} else {
		memberships, err := s.dao.ListUserGroups(ctx, u.ID)
		if err != nil {
			return nil, nil, nil, err
		}
		allRoles, err := s.dao.ListRoles(ctx, "")
		if err != nil {
			return nil, nil, nil, err
		}
		roleByID := make(map[string]model.SysRole, len(allRoles))
		for _, r := range allRoles {
			roleByID[r.ID] = r
		}

		rawIDs := make([]string, 0, len(memberships))
		for _, m := range memberships {
			rawIDs = append(rawIDs, m.GroupID)
			roleIDByGroup[m.GroupID] = m.RoleID
		}
		groups, err = s.dao.ListGroupsByIDs(ctx, rawIDs)
		if err != nil {
			return nil, nil, nil, err
		}
		for _, g := range groups {
			if g.Status != 1 {
				continue
			}
			groupIDs = append(groupIDs, g.ID)
			rid := roleIDByGroup[g.ID]
			assigns = append(assigns, UserGroupAssignment{
				GroupID:   g.ID,
				GroupCode: g.Code,
				GroupName: g.Name,
				RoleID:    rid,
				RoleName:  roleByID[rid].Name,
			})
		}

		// Populate activeGroup & menus using the already-loaded role map.
		groupViews = make([]GroupView, 0, len(groups))
		for _, g := range groups {
			if g.Status != 1 {
				continue
			}
			groupViews = append(groupViews, GroupView{SysGroup: g})
		}

		activeGroup := ""
		if requestedGroupID != "" {
			if !slices.Contains(groupIDs, requestedGroupID) {
				return nil, nil, nil, ErrForbidden
			}
			activeGroup = requestedGroupID
		} else if len(groupIDs) > 0 {
			activeGroup = groupIDs[0]
		}

		menus := []string{}
		if activeGroup != "" {
			if rid := roleIDByGroup[activeGroup]; rid != "" {
				if roleObj, ok := roleByID[rid]; ok && roleObj.Status == 1 {
					roleMenus, mErr := s.dao.ListRoleMenus(ctx, rid)
					if mErr != nil {
						return nil, nil, nil, mErr
					}
					menus = roleMenus
				}
			}
		}

		principal := &Principal{
			Kind:          PrincipalKindUser,
			UserID:        u.ID,
			Username:      u.Username,
			DisplayName:   u.DisplayName,
			IsSuperAdmin:  false,
			GroupIDs:      groupIDs,
			ActiveGroupID: activeGroup,
			Menus:         menus,
			Scopes:        []string{"*"},
		}
		userView := &UserView{
			SysUser: *u,
			Groups:  assigns,
		}
		return principal, userView, groupViews, nil
	}

	groupViews = make([]GroupView, 0, len(groups))
	for _, g := range groups {
		if g.Status != 1 {
			continue
		}
		groupViews = append(groupViews, GroupView{SysGroup: g})
	}

	activeGroup := ""
	if requestedGroupID != "" {
		if !slices.Contains(groupIDs, requestedGroupID) {
			return nil, nil, nil, ErrForbidden
		}
		activeGroup = requestedGroupID
	}

	principal := &Principal{
		Kind:          PrincipalKindUser,
		UserID:        u.ID,
		Username:      u.Username,
		DisplayName:   u.DisplayName,
		IsSuperAdmin:  true,
		GroupIDs:      groupIDs,
		ActiveGroupID: activeGroup,
		Menus:         append([]string(nil), AllMenus...),
		Scopes:        []string{"*"},
	}
	userView := &UserView{
		SysUser: *u,
		Groups:  assigns,
	}
	return principal, userView, groupViews, nil
}

// AuthenticateAKSK validates an AK/SK HMAC-SHA256 request and returns the group-bound Principal.
func (s *Service) AuthenticateAKSK(ctx context.Context, accessKey, timestampStr, nonce, signature, method, target string) (*Principal, error) {
	if !s.Enabled() {
		return AnonymousSuperAdmin(), nil
	}
	accessKey = strings.TrimSpace(accessKey)
	timestampStr = strings.TrimSpace(timestampStr)
	nonce = strings.TrimSpace(nonce)
	signature = strings.TrimSpace(signature)
	if accessKey == "" || timestampStr == "" || nonce == "" || signature == "" {
		return nil, ErrUnauthorized
	}

	ts, err := strconv.ParseInt(timestampStr, 10, 64)
	if err != nil {
		return nil, ErrUnauthorized
	}
	now := s.nowFunc()
	diff := now.Sub(time.Unix(ts, 0))
	if diff < -akskTimeWindow || diff > akskTimeWindow {
		return nil, ErrUnauthorized
	}

	ak, err := s.dao.GetAccessKeyByAK(ctx, accessKey)
	if err != nil {
		return nil, ErrUnauthorized
	}
	if ak.Status != 1 {
		return nil, ErrUnauthorized
	}
	if ak.ExpiresAt != nil && ak.ExpiresAt.Before(now) {
		return nil, ErrUnauthorized
	}
	// Fail-closed if Redis is unavailable for nonce replay protection.
	if s.redis == nil {
		return nil, ErrUnauthorized
	}

	// Verify the access key's bound group still exists and is active.
	grp, err := s.dao.GetGroupByID(ctx, ak.GroupID)
	if err != nil || grp.Status != 1 {
		return nil, ErrUnauthorized
	}

	secretKey, err := DecryptSecret(s.cfg.SKMasterKey, ak.SecretKeyCipher)
	if err != nil {
		return nil, ErrUnauthorized
	}
	if !VerifyHMACSignature(secretKey, method, target, timestampStr, nonce, signature) {
		return nil, ErrUnauthorized
	}

	// Nonce TTL spans 2x akskTimeWindow to cover the full [-5m, +5m] clock skew window.
	ok, err := s.redis.Cmd().SetNX(ctx, s.nonceKey(accessKey, nonce), "1", 2*akskTimeWindow).Result()
	if err != nil || !ok {
		return nil, ErrUnauthorized
	}

	// Throttle last_used_at writes to at most once per minute per access key.
	nowSec := now.Unix()
	prevVal, loaded := s.lastTouchSeen.Load(ak.ID)
	if !loaded || nowSec-prevVal.(int64) >= int64(akLastUsedThrottle.Seconds()) {
		s.lastTouchSeen.Store(ak.ID, nowSec)
		go func(id string, at time.Time) {
			touchCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			_ = s.dao.TouchAccessKeyLastUsed(touchCtx, id, at)
		}(ak.ID, now)
	}

	scopes := parseScopesJSON(ak.ScopesJSON)
	return &Principal{
		Kind:          PrincipalKindAKSK,
		UserID:        ak.ID,
		Username:      ak.AccessKey,
		DisplayName:   ak.Name,
		IsSuperAdmin:  false,
		GroupIDs:      []string{ak.GroupID},
		ActiveGroupID: ak.GroupID,
		Menus:         nil,
		AccessKeyID:   ak.ID,
		Scopes:        scopes,
	}, nil
}

// --- Group Management ---

// ListGroups returns all business isolation groups.
func (s *Service) ListGroups(ctx context.Context) ([]GroupView, error) {
	groups, err := s.dao.ListGroups(ctx)
	if err != nil {
		return nil, err
	}
	views := make([]GroupView, 0, len(groups))
	for _, g := range groups {
		views = append(views, GroupView{SysGroup: g})
	}
	return views, nil
}

// CreateGroup creates a new business isolation group.
func (s *Service) CreateGroup(ctx context.Context, code, name, description string) (*GroupView, error) {
	code = strings.TrimSpace(code)
	name = strings.TrimSpace(name)
	if code == "" || name == "" {
		return nil, fmt.Errorf("%w: code and name are required", ErrInvalidInput)
	}
	if _, err := s.dao.GetGroupByCode(ctx, code); err == nil {
		return nil, fmt.Errorf("%w: group code %q already exists", ErrConflict, code)
	}
	now := s.nowFunc()
	g := &model.SysGroup{
		ID:          tools.GenerateId("grp"),
		Code:        code,
		Name:        name,
		Description: strings.TrimSpace(description),
		Status:      1,
		CreateTime:  now,
		UpdateTime:  now,
	}
	if err := s.dao.InsertGroup(ctx, g); err != nil {
		return nil, err
	}
	return &GroupView{SysGroup: *g}, nil
}

// UpdateGroup updates group metadata and status.
func (s *Service) UpdateGroup(ctx context.Context, id, name, description string, status *int8) (*GroupView, error) {
	g, err := s.dao.GetGroupByID(ctx, id)
	if err != nil {
		if isNotFound(err) {
			return nil, ErrNotFound
		}
		return nil, err
	}
	if strings.TrimSpace(name) != "" {
		g.Name = strings.TrimSpace(name)
	}
	g.Description = strings.TrimSpace(description)
	if status != nil {
		if *status != 0 && *status != 1 {
			return nil, fmt.Errorf("%w: status must be 0 or 1", ErrInvalidInput)
		}
		if id == model.DefaultGroupID && *status != 1 {
			return nil, fmt.Errorf("%w: cannot disable default group", ErrInvalidInput)
		}
		g.Status = *status
	}
	if err := s.dao.UpdateGroup(ctx, g); err != nil {
		return nil, err
	}
	return &GroupView{SysGroup: *g}, nil
}

// DeleteGroup removes a non-default group.
func (s *Service) DeleteGroup(ctx context.Context, id string) error {
	if id == model.DefaultGroupID {
		return fmt.Errorf("%w: cannot delete default group", ErrInvalidInput)
	}
	return s.dao.DeleteGroup(ctx, id)
}

// --- Role Management ---

// ListRoles returns all roles (or global + groupID roles) along with their menu keys.
func (s *Service) ListRoles(ctx context.Context, groupID string) ([]RoleView, error) {
	roles, err := s.dao.ListRoles(ctx, strings.TrimSpace(groupID))
	if err != nil {
		return nil, err
	}
	ids := make([]string, 0, len(roles))
	for _, r := range roles {
		ids = append(ids, r.ID)
	}
	menusMap, err := s.dao.ListMenusForRoles(ctx, ids)
	if err != nil {
		return nil, err
	}
	views := make([]RoleView, 0, len(roles))
	for _, r := range roles {
		m := menusMap[r.ID]
		if m == nil {
			m = []string{}
		}
		views = append(views, RoleView{SysRole: r, Menus: m})
	}
	return views, nil
}

// CreateRole creates a global (groupID=="") or group-scoped role with menu permissions.
func (s *Service) CreateRole(ctx context.Context, groupID, code, name, description string, menus []string) (*RoleView, error) {
	groupID = strings.TrimSpace(groupID)
	code = strings.TrimSpace(code)
	name = strings.TrimSpace(name)
	if code == "" || name == "" {
		return nil, fmt.Errorf("%w: code and name are required", ErrInvalidInput)
	}
	if groupID != "" {
		if _, err := s.dao.GetGroupByID(ctx, groupID); err != nil {
			if isNotFound(err) {
				return nil, fmt.Errorf("%w: group %q not found", ErrNotFound, groupID)
			}
			return nil, err
		}
	}
	if _, err := s.dao.GetRoleByGroupAndCode(ctx, groupID, code); err == nil {
		return nil, fmt.Errorf("%w: role code %q already exists", ErrConflict, code)
	}
	now := s.nowFunc()
	r := &model.SysRole{
		ID:          tools.GenerateId("role"),
		GroupID:     groupID,
		Code:        code,
		Name:        name,
		Description: strings.TrimSpace(description),
		IsBuiltin:   0,
		Status:      1,
		CreateTime:  now,
		UpdateTime:  now,
	}
	if err := s.dao.InsertRole(ctx, r); err != nil {
		return nil, err
	}
	sanitized := sanitizeMenus(menus)
	if err := s.dao.ReplaceRoleMenus(ctx, r.ID, sanitized); err != nil {
		return nil, err
	}
	return &RoleView{SysRole: *r, Menus: sanitized}, nil
}

// UpdateRole updates role metadata, status, and optionally replaces its allowed menus.
func (s *Service) UpdateRole(ctx context.Context, id, name, description string, status *int8, menus []string) (*RoleView, error) {
	r, err := s.dao.GetRoleByID(ctx, id)
	if err != nil {
		if isNotFound(err) {
			return nil, ErrNotFound
		}
		return nil, err
	}
	if strings.TrimSpace(name) != "" {
		r.Name = strings.TrimSpace(name)
	}
	r.Description = strings.TrimSpace(description)
	if status != nil {
		if *status != 0 && *status != 1 {
			return nil, fmt.Errorf("%w: status must be 0 or 1", ErrInvalidInput)
		}
		if r.IsBuiltin == 1 && *status != 1 {
			return nil, fmt.Errorf("%w: cannot disable builtin role", ErrInvalidInput)
		}
		r.Status = *status
	}
	if err := s.dao.UpdateRole(ctx, r); err != nil {
		return nil, err
	}
	if menus != nil {
		if err := s.dao.ReplaceRoleMenus(ctx, r.ID, sanitizeMenus(menus)); err != nil {
			return nil, err
		}
	}
	currentMenus, err := s.dao.ListRoleMenus(ctx, r.ID)
	if err != nil {
		return nil, err
	}
	return &RoleView{SysRole: *r, Menus: currentMenus}, nil
}

// DeleteRole deletes a non-builtin role if no user memberships currently reference it.
func (s *Service) DeleteRole(ctx context.Context, id string) error {
	r, err := s.dao.GetRoleByID(ctx, id)
	if err != nil {
		if isNotFound(err) {
			return ErrNotFound
		}
		return err
	}
	if r.IsBuiltin == 1 {
		return fmt.Errorf("%w: cannot delete builtin role", ErrInvalidInput)
	}
	if err := s.dao.DeleteRole(ctx, id); err != nil {
		if errors.Is(err, dao.ErrRoleInUse) {
			return fmt.Errorf("%w: %v", ErrConflict, err)
		}
		return err
	}
	return nil
}

// --- User Management ---

// ListUsers returns all users with their group memberships.
func (s *Service) ListUsers(ctx context.Context) ([]UserView, error) {
	users, err := s.dao.ListUsers(ctx)
	if err != nil {
		return nil, err
	}
	allGroups, err := s.dao.ListGroups(ctx)
	if err != nil {
		return nil, err
	}
	groupMap := make(map[string]model.SysGroup, len(allGroups))
	for _, g := range allGroups {
		groupMap[g.ID] = g
	}
	allRoles, err := s.dao.ListRoles(ctx, "")
	if err != nil {
		return nil, err
	}
	roleMap := make(map[string]model.SysRole, len(allRoles))
	for _, r := range allRoles {
		roleMap[r.ID] = r
	}

	views := make([]UserView, 0, len(users))
	for _, u := range users {
		memberships, err := s.dao.ListUserGroups(ctx, u.ID)
		if err != nil {
			return nil, err
		}
		assigns := make([]UserGroupAssignment, 0, len(memberships))
		for _, m := range memberships {
			g := groupMap[m.GroupID]
			r := roleMap[m.RoleID]
			assigns = append(assigns, UserGroupAssignment{
				GroupID:   m.GroupID,
				GroupCode: g.Code,
				GroupName: g.Name,
				RoleID:    m.RoleID,
				RoleName:  r.Name,
			})
		}
		views = append(views, UserView{SysUser: u, Groups: assigns})
	}
	return views, nil
}

// UpdateUserStatus enables or disables a non-super-admin user.
func (s *Service) UpdateUserStatus(ctx context.Context, userID string, status int8) error {
	if status != 0 && status != 1 {
		return fmt.Errorf("%w: status must be 0 or 1", ErrInvalidInput)
	}
	u, err := s.dao.GetUserByID(ctx, userID)
	if err != nil {
		if isNotFound(err) {
			return ErrNotFound
		}
		return err
	}
	if u.IsSuperAdmin == 1 && status != 1 {
		return fmt.Errorf("%w: cannot disable super admin", ErrInvalidInput)
	}
	u.Status = status
	return s.dao.UpdateUser(ctx, u)
}

// SetUserGroups replaces a user's group-role memberships after validating group and role existence/scope.
func (s *Service) SetUserGroups(ctx context.Context, userID string, assigns []UserGroupAssignment) error {
	if _, err := s.dao.GetUserByID(ctx, userID); err != nil {
		if isNotFound(err) {
			return ErrNotFound
		}
		return err
	}
	rows := make([]model.SysUserGroup, 0, len(assigns))
	for _, a := range assigns {
		if a.GroupID == "" {
			continue
		}
		if _, err := s.dao.GetGroupByID(ctx, a.GroupID); err != nil {
			if isNotFound(err) {
				return fmt.Errorf("%w: group %q not found", ErrNotFound, a.GroupID)
			}
			return err
		}
		roleID := strings.TrimSpace(a.RoleID)
		if roleID == "" {
			roleID = model.BuiltinRoleIDRD
		}
		roleObj, err := s.dao.GetRoleByID(ctx, roleID)
		if err != nil {
			if isNotFound(err) {
				return fmt.Errorf("%w: role %q not found", ErrNotFound, roleID)
			}
			return err
		}
		if roleObj.Status != 1 {
			return fmt.Errorf("%w: role %q is disabled", ErrInvalidInput, roleID)
		}
		if roleObj.GroupID != "" && roleObj.GroupID != a.GroupID {
			return fmt.Errorf("%w: role %q does not belong to group %q", ErrInvalidInput, roleID, a.GroupID)
		}
		rows = append(rows, model.SysUserGroup{
			UserID:  userID,
			GroupID: a.GroupID,
			RoleID:  roleID,
		})
	}
	return s.dao.ReplaceUserGroups(ctx, userID, rows)
}

// --- Access Key Management ---

// ListAccessKeys returns access keys optionally scoped to a group.
func (s *Service) ListAccessKeys(ctx context.Context, groupID string) ([]AccessKeyView, error) {
	rows, err := s.dao.ListAccessKeys(ctx, groupID)
	if err != nil {
		return nil, err
	}
	views := make([]AccessKeyView, 0, len(rows))
	for _, r := range rows {
		views = append(views, toAccessKeyView(r))
	}
	return views, nil
}

// CreateAccessKey generates a new AK/SK pair bound to groupID and returns the plaintext secret once.
func (s *Service) CreateAccessKey(ctx context.Context, name, groupID string, scopes []string, expiresAt *time.Time, createdBy string) (*CreateAccessKeyResult, error) {
	name = strings.TrimSpace(name)
	groupID = strings.TrimSpace(groupID)
	if name == "" || groupID == "" {
		return nil, fmt.Errorf("%w: name and groupID are required", ErrInvalidInput)
	}
	if _, err := s.dao.GetGroupByID(ctx, groupID); err != nil {
		if isNotFound(err) {
			return nil, fmt.Errorf("%w: group %q not found", ErrNotFound, groupID)
		}
		return nil, err
	}

	akStr, err := GenerateAccessKey()
	if err != nil {
		return nil, err
	}
	skStr, err := GenerateSecretKey()
	if err != nil {
		return nil, err
	}
	cipherText, err := EncryptSecret(s.cfg.SKMasterKey, skStr)
	if err != nil {
		return nil, err
	}
	normalizedScopes, err := sanitizeScopes(scopes)
	if err != nil {
		return nil, err
	}
	scopesBytes, _ := json.Marshal(normalizedScopes)
	now := s.nowFunc()
	rec := &model.SysAccessKey{
		ID:              tools.GenerateId("ak"),
		Name:            name,
		AccessKey:       akStr,
		SecretKeyCipher: cipherText,
		GroupID:         groupID,
		ScopesJSON:      string(scopesBytes),
		Status:          1,
		ExpiresAt:       expiresAt,
		CreatedBy:       createdBy,
		CreateTime:      now,
		UpdateTime:      now,
	}
	if err := s.dao.InsertAccessKey(ctx, rec); err != nil {
		return nil, err
	}
	return &CreateAccessKeyResult{
		AccessKeyView: toAccessKeyView(*rec),
		SecretKey:     skStr,
	}, nil
}

// UpdateAccessKeyStatus enables or disables an access key.
func (s *Service) UpdateAccessKeyStatus(ctx context.Context, id string, status int8) error {
	if status != 0 && status != 1 {
		return fmt.Errorf("%w: status must be 0 or 1", ErrInvalidInput)
	}
	if _, err := s.dao.GetAccessKeyByID(ctx, id); err != nil {
		if isNotFound(err) {
			return ErrNotFound
		}
		return err
	}
	return s.dao.UpdateAccessKeyStatus(ctx, id, status)
}

// DeleteAccessKey permanently deletes an access key.
func (s *Service) DeleteAccessKey(ctx context.Context, id string) error {
	return s.dao.DeleteAccessKey(ctx, id)
}

// --- Helpers ---

func (s *Service) sessionKey(token string) string {
	return s.redisPrefix + "session:" + token
}

func (s *Service) ssoStateKey(state string) string {
	return s.redisPrefix + "sso:state:" + state
}

func (s *Service) nonceKey(ak, nonce string) string {
	return s.redisPrefix + "nonce:" + ak + ":" + nonce
}

func toAccessKeyView(r model.SysAccessKey) AccessKeyView {
	return AccessKeyView{
		ID:         r.ID,
		Name:       r.Name,
		AccessKey:  r.AccessKey,
		GroupID:    r.GroupID,
		Scopes:     parseScopesJSON(r.ScopesJSON),
		Status:     r.Status,
		ExpiresAt:  r.ExpiresAt,
		LastUsedAt: r.LastUsedAt,
		CreatedBy:  r.CreatedBy,
		CreateTime: r.CreateTime,
		UpdateTime: r.UpdateTime,
	}
}

func parseScopesJSON(raw string) []string {
	var scopes []string
	if err := json.Unmarshal([]byte(raw), &scopes); err != nil || len(scopes) == 0 {
		return []string{"*"}
	}
	return scopes
}

func sanitizeScopes(scopes []string) ([]string, error) {
	if len(scopes) == 0 {
		return []string{ScopeAll}, nil
	}
	valid := make(map[string]struct{}, len(AllAccessKeyScopes))
	for _, s := range AllAccessKeyScopes {
		valid[s] = struct{}{}
	}
	out := make([]string, 0, len(scopes))
	seen := make(map[string]struct{}, len(scopes))
	hasAll := false
	for _, raw := range scopes {
		sc := strings.TrimSpace(raw)
		if sc == "" {
			continue
		}
		if _, ok := valid[sc]; !ok {
			return nil, fmt.Errorf("%w: unsupported access key scope %q", ErrInvalidInput, sc)
		}
		if sc == ScopeAll {
			hasAll = true
			continue
		}
		if _, dup := seen[sc]; dup {
			continue
		}
		seen[sc] = struct{}{}
		out = append(out, sc)
	}
	if hasAll || len(out) == 0 {
		return []string{ScopeAll}, nil
	}
	return out, nil
}

func sanitizeMenus(menus []string) []string {
	valid := make(map[string]struct{}, len(AllMenus))
	for _, m := range AllMenus {
		valid[m] = struct{}{}
	}
	out := make([]string, 0, len(menus))
	seen := make(map[string]struct{}, len(menus))
	for _, m := range menus {
		m = strings.TrimSpace(m)
		if _, ok := valid[m]; !ok {
			continue
		}
		if _, dup := seen[m]; dup {
			continue
		}
		seen[m] = struct{}{}
		out = append(out, m)
	}
	return out
}

func isNotFound(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, sql.ErrNoRows) {
		return true
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "no rows") || strings.Contains(msg, "not found")
}
