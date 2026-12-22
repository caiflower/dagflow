package grpctransport

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"time"

	"github.com/caiflower/common-tools/web/common/e"
	pb "github.com/caiflower/dagflow/api/proto/dagflow"
	"github.com/caiflower/dagflow/internal/auth"
)

// AuthGrpcService implements pb.AuthServiceServer for HTTP-only exposure via engine.GRPC.
// It is intentionally not registered on the external gRPC server.
type AuthGrpcService struct {
	pb.UnimplementedAuthServiceServer
	Svc *auth.Service `autowired:""`
}

// NewAuthGrpcService creates an AuthGrpcService backed by auth.Service.
func NewAuthGrpcService(svc *auth.Service) *AuthGrpcService {
	return &AuthGrpcService{Svc: svc}
}

func (s *AuthGrpcService) GetConfig(_ context.Context, _ *pb.AuthEmptyRequest) (*pb.AuthConfigResponse, error) {
	cfg := s.Svc.PublicConfig()
	return &pb.AuthConfigResponse{
		AuthEnabled:    cfg.AuthEnabled,
		SsoEnabled:     cfg.SSOEnabled,
		SsoProvider:    cfg.SSOProvider,
		SsoDisplayName: cfg.SSODisplayName,
		SsoHeaderMode:  cfg.SSOHeaderMode,
		AvailableMenus: cfg.AvailableMenus,
	}, nil
}

func (s *AuthGrpcService) Login(ctx context.Context, req *pb.AuthLoginRequest) (*pb.AuthLoginResponse, error) {
	res, err := s.Svc.LoginWithPassword(ctx, req.Username, req.Password)
	if err != nil {
		return nil, mapAuthError(err)
	}
	return authLoginResultToProto(res), nil
}

func (s *AuthGrpcService) Logout(ctx context.Context, _ *pb.AuthEmptyRequest) (*pb.AuthOkResponse, error) {
	token := auth.BearerTokenFromContext(ctx)
	_ = s.Svc.Logout(ctx, token)
	return &pb.AuthOkResponse{Ok: true}, nil
}

func (s *AuthGrpcService) Me(ctx context.Context, _ *pb.AuthEmptyRequest) (*pb.AuthMeResponse, error) {
	p := auth.PrincipalFromContext(ctx)
	if p == nil {
		return nil, mapAuthError(auth.ErrUnauthorized)
	}
	user, groups, err := s.Svc.GetCurrentUser(ctx, p)
	if err != nil {
		return nil, mapAuthError(err)
	}
	return &pb.AuthMeResponse{
		User:      authUserToProto(user),
		Principal: authPrincipalToProto(p),
		Groups:    authGroupsToProto(groups),
	}, nil
}

func (s *AuthGrpcService) SSOStart(ctx context.Context, req *pb.AuthSSOStartRequest) (*pb.AuthSSOStartResponse, error) {
	authURL, state, err := s.Svc.StartSSO(ctx, req.RedirectUri)
	if err != nil {
		return nil, mapAuthError(err)
	}
	return &pb.AuthSSOStartResponse{
		AuthUrl: authURL,
		State:   state,
	}, nil
}

func (s *AuthGrpcService) SSOCallback(ctx context.Context, req *pb.AuthSSOCallbackRequest) (*pb.AuthLoginResponse, error) {
	res, err := s.Svc.CompleteSSO(ctx, req.Code, req.State, req.RedirectUri)
	if err != nil {
		return nil, mapAuthError(err)
	}
	return authLoginResultToProto(res), nil
}

func (s *AuthGrpcService) SSOHeaderLogin(ctx context.Context, _ *pb.AuthEmptyRequest) (*pb.AuthLoginResponse, error) {
	headers := auth.RequestHeadersFromContext(ctx)
	if headers == nil {
		headers = map[string]string{}
	}
	res, err := s.Svc.LoginWithSSOHeaders(ctx, headers)
	if err != nil {
		return nil, mapAuthError(err)
	}
	return authLoginResultToProto(res), nil
}

func (s *AuthGrpcService) requireSuperAdmin(ctx context.Context) (*auth.Principal, error) {
	if !s.Svc.Enabled() {
		return nil, mapAuthError(auth.ErrAuthDisabled)
	}
	p := auth.PrincipalFromContext(ctx)
	if p == nil {
		return nil, mapAuthError(auth.ErrUnauthorized)
	}
	if !p.IsSuperAdmin {
		return nil, e.NewApiError(e.Forbidden, "super admin privileges required", auth.ErrForbidden)
	}
	return p, nil
}

func (s *AuthGrpcService) ListGroups(ctx context.Context, _ *pb.AuthEmptyRequest) (*pb.AuthListGroupsResponse, error) {
	if _, err := s.requireSuperAdmin(ctx); err != nil {
		return nil, err
	}
	groups, err := s.Svc.ListGroups(ctx)
	if err != nil {
		return nil, mapAuthError(err)
	}
	return &pb.AuthListGroupsResponse{Items: authGroupsToProto(groups)}, nil
}

func (s *AuthGrpcService) CreateGroup(ctx context.Context, req *pb.AuthCreateGroupRequest) (*pb.AuthGroup, error) {
	if _, err := s.requireSuperAdmin(ctx); err != nil {
		return nil, err
	}
	g, err := s.Svc.CreateGroup(ctx, req.Code, req.Name, req.Description)
	if err != nil {
		return nil, mapAuthError(err)
	}
	return authGroupToProto(*g), nil
}

func (s *AuthGrpcService) UpdateGroup(ctx context.Context, req *pb.AuthUpdateGroupRequest) (*pb.AuthGroup, error) {
	if _, err := s.requireSuperAdmin(ctx); err != nil {
		return nil, err
	}
	var status *int8
	if req.Status != nil {
		v := int8(*req.Status)
		status = &v
	}
	g, err := s.Svc.UpdateGroup(ctx, req.Id, req.Name, req.Description, status)
	if err != nil {
		return nil, mapAuthError(err)
	}
	return authGroupToProto(*g), nil
}

func (s *AuthGrpcService) DeleteGroup(ctx context.Context, req *pb.AuthIDRequest) (*pb.AuthOkResponse, error) {
	if _, err := s.requireSuperAdmin(ctx); err != nil {
		return nil, err
	}
	if err := s.Svc.DeleteGroup(ctx, req.Id); err != nil {
		return nil, mapAuthError(err)
	}
	return &pb.AuthOkResponse{Ok: true}, nil
}

func (s *AuthGrpcService) ListRoles(ctx context.Context, req *pb.AuthGroupFilterRequest) (*pb.AuthListRolesResponse, error) {
	if _, err := s.requireSuperAdmin(ctx); err != nil {
		return nil, err
	}
	roles, err := s.Svc.ListRoles(ctx, req.GroupId)
	if err != nil {
		return nil, mapAuthError(err)
	}
	items := make([]*pb.AuthRole, len(roles))
	for i := range roles {
		items[i] = authRoleToProto(roles[i])
	}
	return &pb.AuthListRolesResponse{Items: items}, nil
}

func (s *AuthGrpcService) CreateRole(ctx context.Context, req *pb.AuthCreateRoleRequest) (*pb.AuthRole, error) {
	if _, err := s.requireSuperAdmin(ctx); err != nil {
		return nil, err
	}
	r, err := s.Svc.CreateRole(ctx, req.GroupId, req.Code, req.Name, req.Description, req.Menus)
	if err != nil {
		return nil, mapAuthError(err)
	}
	return authRoleToProto(*r), nil
}

func (s *AuthGrpcService) UpdateRole(ctx context.Context, req *pb.AuthUpdateRoleRequest) (*pb.AuthRole, error) {
	if _, err := s.requireSuperAdmin(ctx); err != nil {
		return nil, err
	}
	var status *int8
	if req.Status != nil {
		v := int8(*req.Status)
		status = &v
	}
	r, err := s.Svc.UpdateRole(ctx, req.Id, req.Name, req.Description, status, req.Menus)
	if err != nil {
		return nil, mapAuthError(err)
	}
	return authRoleToProto(*r), nil
}

func (s *AuthGrpcService) DeleteRole(ctx context.Context, req *pb.AuthIDRequest) (*pb.AuthOkResponse, error) {
	if _, err := s.requireSuperAdmin(ctx); err != nil {
		return nil, err
	}
	if err := s.Svc.DeleteRole(ctx, req.Id); err != nil {
		return nil, mapAuthError(err)
	}
	return &pb.AuthOkResponse{Ok: true}, nil
}

func (s *AuthGrpcService) ListUsers(ctx context.Context, _ *pb.AuthEmptyRequest) (*pb.AuthListUsersResponse, error) {
	if _, err := s.requireSuperAdmin(ctx); err != nil {
		return nil, err
	}
	users, err := s.Svc.ListUsers(ctx)
	if err != nil {
		return nil, mapAuthError(err)
	}
	items := make([]*pb.AuthUser, len(users))
	for i := range users {
		items[i] = authUserToProto(&users[i])
	}
	return &pb.AuthListUsersResponse{Items: items}, nil
}

func (s *AuthGrpcService) UpdateUserStatus(ctx context.Context, req *pb.AuthUpdateStatusRequest) (*pb.AuthOkResponse, error) {
	if _, err := s.requireSuperAdmin(ctx); err != nil {
		return nil, err
	}
	if err := s.Svc.UpdateUserStatus(ctx, req.Id, int8(req.Status)); err != nil {
		return nil, mapAuthError(err)
	}
	return &pb.AuthOkResponse{Ok: true}, nil
}

func (s *AuthGrpcService) SetUserGroups(ctx context.Context, req *pb.AuthSetUserGroupsRequest) (*pb.AuthOkResponse, error) {
	if _, err := s.requireSuperAdmin(ctx); err != nil {
		return nil, err
	}
	assignments := make([]auth.UserGroupAssignment, len(req.Groups))
	for i, g := range req.Groups {
		assignments[i] = auth.UserGroupAssignment{
			GroupID:   g.GroupId,
			GroupCode: g.GroupCode,
			GroupName: g.GroupName,
			RoleID:    g.RoleId,
			RoleName:  g.RoleName,
		}
	}
	if err := s.Svc.SetUserGroups(ctx, req.Id, assignments); err != nil {
		return nil, mapAuthError(err)
	}
	return &pb.AuthOkResponse{Ok: true}, nil
}

func (s *AuthGrpcService) ListAccessKeys(ctx context.Context, req *pb.AuthGroupFilterRequest) (*pb.AuthListAccessKeysResponse, error) {
	if _, err := s.requireSuperAdmin(ctx); err != nil {
		return nil, err
	}
	items, err := s.Svc.ListAccessKeys(ctx, req.GroupId)
	if err != nil {
		return nil, mapAuthError(err)
	}
	pbItems := make([]*pb.AuthAccessKey, len(items))
	for i := range items {
		pbItems[i] = authAccessKeyToProto(items[i])
	}
	return &pb.AuthListAccessKeysResponse{Items: pbItems}, nil
}

func (s *AuthGrpcService) CreateAccessKey(ctx context.Context, req *pb.AuthCreateAccessKeyRequest) (*pb.AuthCreateAccessKeyResponse, error) {
	p, err := s.requireSuperAdmin(ctx)
	if err != nil {
		return nil, err
	}
	var expiresAt *time.Time
	if raw := strings.TrimSpace(req.ExpiresAt); raw != "" {
		parsed, err := time.Parse(time.RFC3339, raw)
		if err != nil {
			return nil, e.NewApiError(e.InvalidArgument, "invalid expiresAt format (RFC3339 required)", err)
		}
		expiresAt = &parsed
	}
	res, err := s.Svc.CreateAccessKey(ctx, req.Name, req.GroupId, req.Scopes, expiresAt, p.UserID)
	if err != nil {
		return nil, mapAuthError(err)
	}
	pbAK := authAccessKeyToProto(res.AccessKeyView)
	return &pb.AuthCreateAccessKeyResponse{
		Id:         pbAK.Id,
		Name:       pbAK.Name,
		AccessKey:  pbAK.AccessKey,
		GroupId:    pbAK.GroupId,
		Scopes:     pbAK.Scopes,
		Status:     pbAK.Status,
		ExpiresAt:  pbAK.ExpiresAt,
		LastUsedAt: pbAK.LastUsedAt,
		CreatedBy:  pbAK.CreatedBy,
		CreateTime: pbAK.CreateTime,
		UpdateTime: pbAK.UpdateTime,
		SecretKey:  res.SecretKey,
	}, nil
}

func (s *AuthGrpcService) UpdateAccessKeyStatus(ctx context.Context, req *pb.AuthUpdateStatusRequest) (*pb.AuthOkResponse, error) {
	if _, err := s.requireSuperAdmin(ctx); err != nil {
		return nil, err
	}
	if err := s.Svc.UpdateAccessKeyStatus(ctx, req.Id, int8(req.Status)); err != nil {
		return nil, mapAuthError(err)
	}
	return &pb.AuthOkResponse{Ok: true}, nil
}

func (s *AuthGrpcService) DeleteAccessKey(ctx context.Context, req *pb.AuthIDRequest) (*pb.AuthOkResponse, error) {
	if _, err := s.requireSuperAdmin(ctx); err != nil {
		return nil, err
	}
	if err := s.Svc.DeleteAccessKey(ctx, req.Id); err != nil {
		return nil, mapAuthError(err)
	}
	return &pb.AuthOkResponse{Ok: true}, nil
}

func authGroupToProto(g auth.GroupView) *pb.AuthGroup {
	return &pb.AuthGroup{
		Id:          g.ID,
		Code:        g.Code,
		Name:        g.Name,
		Description: g.Description,
		Status:      int32(g.Status),
		CreateTime:  g.CreateTime.Format(time.RFC3339),
		UpdateTime:  g.UpdateTime.Format(time.RFC3339),
	}
}

func authGroupsToProto(groups []auth.GroupView) []*pb.AuthGroup {
	res := make([]*pb.AuthGroup, len(groups))
	for i := range groups {
		res[i] = authGroupToProto(groups[i])
	}
	return res
}

func authRoleToProto(r auth.RoleView) *pb.AuthRole {
	return &pb.AuthRole{
		Id:          r.ID,
		GroupId:     r.GroupID,
		Code:        r.Code,
		Name:        r.Name,
		Description: r.Description,
		IsBuiltin:   int32(r.IsBuiltin),
		Status:      int32(r.Status),
		Menus:       r.Menus,
		CreateTime:  r.CreateTime.Format(time.RFC3339),
		UpdateTime:  r.UpdateTime.Format(time.RFC3339),
	}
}

func authUserToProto(u *auth.UserView) *pb.AuthUser {
	if u == nil {
		return nil
	}
	groups := make([]*pb.AuthUserGroupAssignment, len(u.Groups))
	for i, g := range u.Groups {
		groups[i] = &pb.AuthUserGroupAssignment{
			GroupId:   g.GroupID,
			GroupCode: g.GroupCode,
			GroupName: g.GroupName,
			RoleId:    g.RoleID,
			RoleName:  g.RoleName,
		}
	}
	lastLogin := ""
	if u.LastLoginAt != nil {
		lastLogin = u.LastLoginAt.Format(time.RFC3339)
	}
	return &pb.AuthUser{
		Id:           u.ID,
		Username:     u.Username,
		DisplayName:  u.DisplayName,
		Email:        u.Email,
		AuthType:     u.AuthType,
		SsoProvider:  u.SSOProvider,
		IsSuperAdmin: int32(u.IsSuperAdmin),
		Status:       int32(u.Status),
		LastLoginAt:  lastLogin,
		CreateTime:   u.CreateTime.Format(time.RFC3339),
		UpdateTime:   u.UpdateTime.Format(time.RFC3339),
		Groups:       groups,
	}
}

func authPrincipalToProto(p *auth.Principal) *pb.AuthPrincipal {
	if p == nil {
		return nil
	}
	return &pb.AuthPrincipal{
		Kind:          p.Kind,
		UserId:        p.UserID,
		Username:      p.Username,
		DisplayName:   p.DisplayName,
		IsSuperAdmin:  p.IsSuperAdmin,
		GroupIds:      p.GroupIDs,
		ActiveGroupId: p.ActiveGroupID,
		Menus:         p.Menus,
		AccessKeyId:   p.AccessKeyID,
		Scopes:        p.Scopes,
	}
}

func authLoginResultToProto(r *auth.LoginResult) *pb.AuthLoginResponse {
	if r == nil {
		return nil
	}
	return &pb.AuthLoginResponse{
		Token:     r.Token,
		ExpiresAt: r.ExpiresAt.Format(time.RFC3339),
		User:      authUserToProto(r.User),
		Principal: authPrincipalToProto(r.Principal),
		Groups:    authGroupsToProto(r.Groups),
	}
}

func authAccessKeyToProto(ak auth.AccessKeyView) *pb.AuthAccessKey {
	expiresAt := ""
	if ak.ExpiresAt != nil {
		expiresAt = ak.ExpiresAt.Format(time.RFC3339)
	}
	lastUsedAt := ""
	if ak.LastUsedAt != nil {
		lastUsedAt = ak.LastUsedAt.Format(time.RFC3339)
	}
	return &pb.AuthAccessKey{
		Id:         ak.ID,
		Name:       ak.Name,
		AccessKey:  ak.AccessKey,
		GroupId:    ak.GroupID,
		Scopes:     ak.Scopes,
		Status:     int32(ak.Status),
		ExpiresAt:  expiresAt,
		LastUsedAt: lastUsedAt,
		CreatedBy:  ak.CreatedBy,
		CreateTime: ak.CreateTime.Format(time.RFC3339),
		UpdateTime: ak.UpdateTime.Format(time.RFC3339),
	}
}

var errCodeConflict = &e.ErrorCode{Code: http.StatusConflict, Type: "Conflict"}

func mapAuthError(err error) error {
	switch {
	case errors.Is(err, auth.ErrAuthDisabled), errors.Is(err, auth.ErrNotFound):
		return e.NewApiError(e.NotFound, err.Error(), err)
	case errors.Is(err, auth.ErrUnauthorized), errors.Is(err, auth.ErrInvalidCreds), errors.Is(err, auth.ErrInvalidSSOState):
		return e.NewApiError(e.Unauthorized, err.Error(), err)
	case errors.Is(err, auth.ErrForbidden), errors.Is(err, auth.ErrUserDisabled):
		return e.NewApiError(e.Forbidden, err.Error(), err)
	case errors.Is(err, auth.ErrConflict):
		return e.NewApiError(errCodeConflict, err.Error(), err)
	case errors.Is(err, auth.ErrInvalidInput), errors.Is(err, auth.ErrSSONotEnabled):
		return e.NewApiError(e.InvalidArgument, err.Error(), err)
	default:
		return err
	}
}
