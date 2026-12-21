package auth

import (
	"context"
	"fmt"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	dbv1 "github.com/caiflower/common-tools/db/v1"
	v2 "github.com/caiflower/common-tools/redis/v2"
	"github.com/caiflower/dagflow/internal/auth/sso"
	"github.com/caiflower/dagflow/internal/config"
	"github.com/caiflower/dagflow/internal/dao"
	"github.com/caiflower/dagflow/internal/dao/model"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type mockSSOPlugin struct {
	identity *sso.ExternalIdentity
}

func (m *mockSSOPlugin) Name() string { return "mock_sso" }
func (m *mockSSOPlugin) AuthURL(_ context.Context, state, redirectURI string) (string, error) {
	return "https://sso.example.com/authorize?state=" + state + "&redirect_uri=" + redirectURI, nil
}
func (m *mockSSOPlugin) Exchange(_ context.Context, code, _ string) (*sso.ExternalIdentity, error) {
	if code != "valid-code" {
		return nil, ErrUnauthorized
	}
	return m.identity, nil
}

func setupAuthService(t *testing.T, enabled bool) (*Service, *miniredis.Miniredis) {
	t.Helper()

	dbPath := filepath.Join(t.TempDir(), "auth_test.db")
	dbClient, err := dbv1.NewDBClient(dbv1.Config{
		Name:    "dagflow-auth-test",
		Dialect: "sqlite",
		Url:     fmt.Sprintf("file:%s?cache=shared&_fk=1&mode=rwc&_journal_mode=WAL", dbPath),
		MaxOpen: 1,
		MaxIdle: 1,
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = dbClient.GetDB().Close() })

	ctx := context.Background()
	for _, m := range []any{
		(*model.SysUser)(nil),
		(*model.SysGroup)(nil),
		(*model.SysRole)(nil),
		(*model.SysRoleMenu)(nil),
		(*model.SysUserGroup)(nil),
		(*model.SysAccessKey)(nil),
	} {
		_, err := dbClient.GetDB().NewCreateTable().Model(m).IfNotExists().Exec(ctx)
		require.NoError(t, err)
	}

	authDAO := dao.NewAuthDAO(dbClient, dao.AuthTableNames{})

	mr, err := miniredis.Run()
	require.NoError(t, err)
	t.Cleanup(mr.Close)
	rc, err := v2.NewRedisClient(v2.Config{
		Name:  "dagflow-auth-test",
		Addrs: []string{mr.Addr()},
	})
	require.NoError(t, err)
	t.Cleanup(rc.Close)

	cfg := config.AuthConfig{
		Enabled:     enabled,
		SessionTTL:  time.Hour,
		SKMasterKey: "test-master-secret-key-32bytes!!",
		Admin: config.AdminAuthConfig{
			Username:     "admin",
			InitPassword: "AdminPassword123!",
		},
	}
	svc := NewService(cfg, authDAO, rc, "test:auth")
	require.NoError(t, svc.Bootstrap(ctx))
	return svc, mr
}

// TestAuthDisabledMode verifies that auth.enabled=false skips bootstrap and injects AnonymousSuperAdmin.
func TestAuthDisabledMode(t *testing.T) {
	svc, _ := setupAuthService(t, false)
	assert.False(t, svc.Enabled())
	assert.False(t, svc.PublicConfig().AuthEnabled)

	p, err := svc.AuthenticateSession(context.Background(), "", "")
	require.NoError(t, err)
	assert.True(t, p.IsSuperAdmin)
	assert.Equal(t, PrincipalKindAnonymous, p.Kind)
}

// TestAuthPasswordSSOGroupAndAKSK verifies the full auth lifecycle: admin login, SSO JIT, groups/menus, and AK/SK HMAC.
func TestAuthPasswordSSOGroupAndAKSK(t *testing.T) {
	svc, _ := setupAuthService(t, true)
	ctx := context.Background()

	// 1. Local admin login works; wrong password fails.
	_, err := svc.LoginWithPassword(ctx, "admin", "wrong")
	assert.ErrorIs(t, err, ErrInvalidCreds)

	adminLogin, err := svc.LoginWithPassword(ctx, "admin", "AdminPassword123!")
	require.NoError(t, err)
	assert.NotEmpty(t, adminLogin.Token)
	assert.True(t, adminLogin.Principal.IsSuperAdmin)

	adminP, err := svc.AuthenticateSession(ctx, adminLogin.Token, "")
	require.NoError(t, err)
	assert.True(t, adminP.IsSuperAdmin)

	// 2. Create a business group and a custom group-scoped role with restricted menu scope.
	grp, err := svc.CreateGroup(ctx, "team-a", "Team A", "Isolated team")
	require.NoError(t, err)
	pmRole, err := svc.CreateRole(ctx, grp.ID, "pm-custom", "Team A PM", "Flows and executions only", []string{MenuFlows, MenuExecutions})
	require.NoError(t, err)
	assert.Equal(t, []string{MenuFlows, MenuExecutions}, pmRole.Menus)

	// 3. SSO login JIT-provisions a non-admin user; password login is rejected for SSO users.
	svc.SetSSOPlugin(&mockSSOPlugin{
		identity: &sso.ExternalIdentity{
			Provider:    "mock_sso",
			Subject:     "sub-alice",
			Username:    "alice",
			DisplayName: "Alice",
			Email:       "alice@example.com",
		},
	})
	authURL, state, err := svc.StartSSO(ctx, "http://localhost:3000/sso/callback")
	require.NoError(t, err)
	assert.Contains(t, authURL, state)

	ssoLogin, err := svc.CompleteSSO(ctx, "valid-code", state, "http://localhost:3000/sso/callback")
	require.NoError(t, err)
	assert.Equal(t, "alice", ssoLogin.User.Username)
	assert.Equal(t, model.AuthTypeSSO, ssoLogin.User.AuthType)
	assert.False(t, ssoLogin.Principal.IsSuperAdmin)

	// State replay must be rejected.
	_, err = svc.CompleteSSO(ctx, "valid-code", state, "http://localhost:3000/sso/callback")
	assert.ErrorIs(t, err, ErrInvalidSSOState)

	// Password login is not allowed for SSO users.
	_, err = svc.LoginWithPassword(ctx, "alice", "anything")
	assert.ErrorIs(t, err, ErrInvalidCreds)

	// Zero-group SSO user must not fall back to default group.
	assert.Equal(t, "", ssoLogin.Principal.EffectiveGroupID())
	assert.False(t, ssoLogin.Principal.CanAccessGroup(model.DefaultGroupID))

	// Invalid status values must be rejected (cannot lock out super admin with status=2).
	assert.ErrorIs(t, svc.UpdateUserStatus(ctx, adminLogin.User.ID, 2), ErrInvalidInput)
	assert.ErrorIs(t, svc.UpdateUserStatus(ctx, adminLogin.User.ID, 0), ErrInvalidInput)

	// Assign Alice to Team A with the restricted PM role and verify menu + group isolation.
	require.NoError(t, svc.SetUserGroups(ctx, ssoLogin.User.ID, []UserGroupAssignment{
		{GroupID: grp.ID, RoleID: pmRole.ID},
	}))

	aliceP, err := svc.AuthenticateSession(ctx, ssoLogin.Token, grp.ID)
	require.NoError(t, err)
	assert.True(t, aliceP.CanAccessGroup(grp.ID))
	assert.False(t, aliceP.CanAccessGroup(model.DefaultGroupID))
	assert.True(t, aliceP.HasMenu(MenuFlows))
	assert.False(t, aliceP.HasMenu(MenuNodes))

	// Requesting a group Alice does not belong to returns ErrForbidden.
	_, err = svc.AuthenticateSession(ctx, ssoLogin.Token, model.DefaultGroupID)
	assert.ErrorIs(t, err, ErrForbidden)

	// 5. Create AK/SK bound to Team A and verify HMAC authentication + nonce replay protection.
	akRes, err := svc.CreateAccessKey(ctx, "worker-sdk", grp.ID, nil, nil, adminLogin.User.ID)
	require.NoError(t, err)
	assert.NotEmpty(t, akRes.AccessKey)
	assert.NotEmpty(t, akRes.SecretKey)

	ts := strconv.FormatInt(time.Now().Unix(), 10)
	nonce := "nonce-001"
	sig := ComputeHMACSignature(akRes.SecretKey, "GRPC", "/dagflow.remote_executor.NodeRegistry/Register", ts, nonce)

	akP, err := svc.AuthenticateAKSK(ctx, akRes.AccessKey, ts, nonce, sig, "GRPC", "/dagflow.remote_executor.NodeRegistry/Register")
	require.NoError(t, err)
	assert.Equal(t, PrincipalKindAKSK, akP.Kind)
	assert.Equal(t, grp.ID, akP.EffectiveGroupID())
	assert.True(t, akP.CanAccessGroup(grp.ID))
	assert.False(t, akP.CanAccessGroup(model.DefaultGroupID))

	// Replayed nonce must fail.
	_, err = svc.AuthenticateAKSK(ctx, akRes.AccessKey, ts, nonce, sig, "GRPC", "/dagflow.remote_executor.NodeRegistry/Register")
	assert.ErrorIs(t, err, ErrUnauthorized)

	// Deleting the bound group must revoke its AK/SK.
	require.NoError(t, svc.DeleteGroup(ctx, grp.ID))
	sig2 := ComputeHMACSignature(akRes.SecretKey, "GRPC", "/dagflow.remote_executor.NodeRegistry/Register", ts, "nonce-002")
	_, err = svc.AuthenticateAKSK(ctx, akRes.AccessKey, ts, "nonce-002", sig2, "GRPC", "/dagflow.remote_executor.NodeRegistry/Register")
	assert.ErrorIs(t, err, ErrUnauthorized)

	// Header SSO plugin must reject empty shared_secret by default.
	_, err = sso.NewHeaderPlugin(map[string]string{})
	assert.Error(t, err)
}

// TestAuthConfigEnvOverrides verifies DAGFLOW_AUTH_* environment overrides and ${VAR} expansion.
func TestAuthConfigEnvOverrides(t *testing.T) {
	t.Setenv("DAGFLOW_AUTH_ENABLED", "true")
	t.Setenv("DAGFLOW_AUTH_SK_MASTER_KEY", "env-master-key")
	t.Setenv("CUSTOM_SSO_SECRET", "top-secret-from-env")

	raw := config.AuthConfig{
		Enabled: false,
		SSO: config.SSOAuthConfig{
			Enabled:  true,
			Provider: "OIDC",
			Options: map[string]string{
				"client_secret": "${CUSTOM_SSO_SECRET}",
			},
		},
	}
	norm := raw.Normalized()
	assert.True(t, norm.Enabled)
	assert.Equal(t, "env-master-key", norm.SKMasterKey)
	assert.Equal(t, "oidc", norm.SSO.Provider)
	assert.Equal(t, "top-secret-from-env", norm.SSO.Options["client_secret"])
}
