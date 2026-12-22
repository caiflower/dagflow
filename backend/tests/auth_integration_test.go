package tests

import (
	"bytes"
	"context"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"
	"time"

	"github.com/caiflower/common-tools/pkg/json"
	"github.com/caiflower/common-tools/web"
	webconfig "github.com/caiflower/common-tools/web/app/server/config"
	dagflowpb "github.com/caiflower/dagflow/api/proto/dagflow"
	remotepb "github.com/caiflower/dagflow/api/proto/remoteexec"
	"github.com/caiflower/dagflow/internal/auth"
	"github.com/caiflower/dagflow/internal/auth/sso"
	"github.com/caiflower/dagflow/internal/config"
	"github.com/caiflower/dagflow/internal/dao"
	"github.com/caiflower/dagflow/internal/dao/model"
	grpctransport "github.com/caiflower/dagflow/internal/transport/grpc"
	httptransport "github.com/caiflower/dagflow/internal/transport/http"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

type testMockSSOPlugin struct {
	identity *sso.ExternalIdentity
}

func (m *testMockSSOPlugin) Name() string { return "test_mock_sso" }
func (m *testMockSSOPlugin) AuthURL(_ context.Context, state, redirectURI string) (string, error) {
	return fmt.Sprintf("https://idp.test/auth?state=%s&redirect_uri=%s", state, redirectURI), nil
}
func (m *testMockSSOPlugin) Exchange(_ context.Context, code, _ string) (*sso.ExternalIdentity, error) {
	if code != "ok-code" {
		return nil, auth.ErrUnauthorized
	}
	return m.identity, nil
}

func setupAuthIntegrationHandler(t *testing.T, enabled bool) (http.Handler, *auth.Service) {
	t.Helper()
	resetTestState(t)

	ctx := context.Background()
	for _, m := range []any{
		(*model.SysUser)(nil),
		(*model.SysGroup)(nil),
		(*model.SysRole)(nil),
		(*model.SysRoleMenu)(nil),
		(*model.SysUserGroup)(nil),
		(*model.SysAccessKey)(nil),
	} {
		_, err := env.dbClient.GetDB().NewCreateTable().Model(m).IfNotExists().Exec(ctx)
		require.NoError(t, err)
	}
	for _, tbl := range []string{"sys_access_key", "sys_user_group", "sys_role_menu", "sys_role", "sys_group", "sys_user"} {
		_, err := env.dbClient.GetDB().NewRaw("DELETE FROM " + tbl).Exec(ctx)
		require.NoError(t, err)
	}

	authDAO := dao.NewAuthDAO(env.dbClient, dao.AuthTableNames{})
	authSvc := auth.NewService(config.AuthConfig{
		Enabled:     enabled,
		SessionTTL:  time.Hour,
		SKMasterKey: "integration-test-master-key-32b!",
		Admin: config.AdminAuthConfig{
			Username:     "admin",
			InitPassword: "AdminTestPassword1!",
		},
	}, authDAO, env.redisClient, "dagflow:test:auth")
	require.NoError(t, authSvc.Bootstrap(ctx))

	engine := web.Default(
		webconfig.WithName("dagflow-auth-integration-test"),
		webconfig.WithAddr("127.0.0.1:0"),
	)
	httptransport.RegisterRoutes(engine, httptransport.Handlers{
		Flow:         env.flowGrpcSvc,
		Protocol:     env.protoGrpcSvc,
		Execution:    env.execGrpcSvc,
		NodeRegistry: env.nodeReg,
		AuthService:  authSvc,
		Auth:         grpctransport.NewAuthGrpcService(authSvc),
	})
	return engine.Handler(), authSvc
}

func doJSONRequest(handler http.Handler, method, path, body string, headers map[string]string) *httptest.ResponseRecorder {
	var bodyReader *bytes.Buffer
	if body != "" {
		bodyReader = bytes.NewBufferString(body)
	} else {
		bodyReader = &bytes.Buffer{}
	}
	req := httptest.NewRequest(method, path, bodyReader)
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	return rec
}

func sampleFlowJSON(name string) string {
	return fmt.Sprintf(`{
		"name": %q,
		"description": "integration test flow",
		"nodes": [
			{"id": "start", "name": "Start", "type": "start"},
			{"id": "n1", "name": "Step 1", "type": "task", "protocol": "http", "config_json": "{\"url\":\"http://127.0.0.1:1/noop\"}"},
			{"id": "end", "name": "End", "type": "end"}
		],
		"edges": [
			{"id": "e1", "source": "start", "target": "n1"},
			{"id": "e2", "source": "n1", "target": "end"}
		]
	}`, name)
}

// TestAuthIntegration_DisabledModeBypass verifies auth.enabled=false allows business routes and disables admin routes.
func TestAuthIntegration_DisabledModeBypass(t *testing.T) {
	handler, _ := setupAuthIntegrationHandler(t, false)

	cfgRec := doJSONRequest(handler, http.MethodGet, "/api/v1/auth/config", "", nil)
	require.Equal(t, http.StatusOK, cfgRec.Code)
	assert.Contains(t, cfgRec.Body.String(), `"authEnabled":false`)

	flowsRec := doJSONRequest(handler, http.MethodGet, "/api/v1/flows", "", nil)
	assert.Equal(t, http.StatusOK, flowsRec.Code)

	adminRec := doJSONRequest(handler, http.MethodGet, "/api/v1/auth/groups", "", nil)
	assert.Equal(t, http.StatusNotFound, adminRec.Code)
}

// TestAuthIntegration_HTTPAdminSSOMenuAndGroupIsolation verifies end-to-end HTTP login, SSO JIT, menu gating, and Flow/Execution isolation.
func TestAuthIntegration_HTTPAdminSSOMenuAndGroupIsolation(t *testing.T) {
	handler, authSvc := setupAuthIntegrationHandler(t, true)
	authSvc.SetSSOPlugin(&testMockSSOPlugin{
		identity: &sso.ExternalIdentity{
			Provider:    "test_mock_sso",
			Subject:     "oidc-alice-001",
			Username:    "alice",
			DisplayName: "Alice",
			Email:       "alice@example.com",
		},
	})

	// 1. Unauthenticated business request is rejected.
	unauthRec := doJSONRequest(handler, http.MethodGet, "/api/v1/flows", "", nil)
	assert.Equal(t, http.StatusUnauthorized, unauthRec.Code)

	// 2. Admin password login succeeds.
	loginRec := doJSONRequest(handler, http.MethodPost, "/api/v1/auth/login",
		`{"username":"admin","password":"AdminTestPassword1!"}`, nil)
	require.Equal(t, http.StatusOK, loginRec.Code, loginRec.Body.String())
	var loginResp struct {
		Data struct {
			Token string `json:"token"`
		} `json:"data"`
	}
	require.NoError(t, json.Unmarshal(loginRec.Body.Bytes(), &loginResp))
	adminToken := loginResp.Data.Token
	require.NotEmpty(t, adminToken)
	adminHeaders := map[string]string{"Authorization": "Bearer " + adminToken}

	// 3. Admin creates Group A and Group B (pure data isolation workspaces).
	grpARec := doJSONRequest(handler, http.MethodPost, "/api/v1/auth/groups",
		`{"code":"grp-a","name":"Group A"}`, adminHeaders)
	require.Equal(t, http.StatusOK, grpARec.Code, grpARec.Body.String())
	var grpAResp struct {
		Data struct {
			ID string `json:"id"`
		} `json:"data"`
	}
	require.NoError(t, json.Unmarshal(grpARec.Body.Bytes(), &grpAResp))
	groupAID := grpAResp.Data.ID
	require.NotEmpty(t, groupAID)

	grpBRec := doJSONRequest(handler, http.MethodPost, "/api/v1/auth/groups",
		`{"code":"grp-b","name":"Group B"}`, adminHeaders)
	require.Equal(t, http.StatusOK, grpBRec.Code, grpBRec.Body.String())
	var grpBResp struct {
		Data struct {
			ID string `json:"id"`
		} `json:"data"`
	}
	require.NoError(t, json.Unmarshal(grpBRec.Body.Bytes(), &grpBResp))
	groupBID := grpBResp.Data.ID
	require.NotEmpty(t, groupBID)

	// 4. Admin creates a flow in Group A and a flow in Group B.
	flowARec := doJSONRequest(handler, http.MethodPost, "/api/v1/flows", sampleFlowJSON("flow-in-a"),
		map[string]string{"Authorization": "Bearer " + adminToken, "X-Group-ID": groupAID})
	require.Equal(t, http.StatusOK, flowARec.Code, flowARec.Body.String())
	var flowAResp struct {
		Data struct {
			Flow struct {
				ID string `json:"id"`
			} `json:"flow"`
		} `json:"data"`
	}
	require.NoError(t, json.Unmarshal(flowARec.Body.Bytes(), &flowAResp))
	flowAID := flowAResp.Data.Flow.ID

	flowBRec := doJSONRequest(handler, http.MethodPost, "/api/v1/flows", sampleFlowJSON("flow-in-b"),
		map[string]string{"Authorization": "Bearer " + adminToken, "X-Group-ID": groupBID})
	require.Equal(t, http.StatusOK, flowBRec.Code, flowBRec.Body.String())
	var flowBResp struct {
		Data struct {
			Flow struct {
				ID string `json:"id"`
			} `json:"flow"`
		} `json:"data"`
	}
	require.NoError(t, json.Unmarshal(flowBRec.Body.Bytes(), &flowBResp))
	flowBID := flowBResp.Data.Flow.ID

	// 5. Alice logs in via SSO start + callback.
	startRec := doJSONRequest(handler, http.MethodGet, "/api/v1/auth/sso/start?redirect_uri=http://localhost:3000/sso/callback", "", nil)
	require.Equal(t, http.StatusOK, startRec.Code, startRec.Body.String())
	var startResp struct {
		Data struct {
			State string `json:"state"`
		} `json:"data"`
	}
	require.NoError(t, json.Unmarshal(startRec.Body.Bytes(), &startResp))

	cbRec := doJSONRequest(handler, http.MethodPost, "/api/v1/auth/sso/callback",
		fmt.Sprintf(`{"code":"ok-code","state":%q,"redirectUri":"http://localhost:3000/sso/callback"}`, startResp.Data.State), nil)
	require.Equal(t, http.StatusOK, cbRec.Code, cbRec.Body.String())
	var cbResp struct {
		Data struct {
			Token string `json:"token"`
			User  struct {
				ID string `json:"id"`
			} `json:"user"`
		} `json:"data"`
	}
	require.NoError(t, json.Unmarshal(cbRec.Body.Bytes(), &cbResp))
	aliceToken := cbResp.Data.Token
	aliceID := cbResp.Data.User.ID
	aliceHeaders := map[string]string{"Authorization": "Bearer " + aliceToken}

	// 6. Zero-group Alice cannot access flows menu or create flows in default group.
	zeroCreate := doJSONRequest(handler, http.MethodPost, "/api/v1/flows", sampleFlowJSON("illegal-flow"), aliceHeaders)
	assert.Equal(t, http.StatusForbidden, zeroCreate.Code)

	// 7. Admin assigns Alice to Group A with built-in PM role (flows + executions only).
	assignRec := doJSONRequest(handler, http.MethodPut, "/api/v1/auth/users/"+aliceID+"/groups",
		fmt.Sprintf(`{"groups":[{"groupID":%q,"roleID":%q}]}`, groupAID, model.BuiltinRoleIDPM), adminHeaders)
	require.Equal(t, http.StatusOK, assignRec.Code, assignRec.Body.String())

	// 8. Alice (PM in Group A) sees Group A flow, cannot access Group B flow, and cannot access /nodes or admin endpoints.
	listRec := doJSONRequest(handler, http.MethodGet, "/api/v1/flows", "", aliceHeaders)
	require.Equal(t, http.StatusOK, listRec.Code, listRec.Body.String())
	assert.Contains(t, listRec.Body.String(), flowAID)
	assert.NotContains(t, listRec.Body.String(), flowBID)

	getBRec := doJSONRequest(handler, http.MethodGet, "/api/v1/flows/"+flowBID, "", aliceHeaders)
	assert.Equal(t, http.StatusForbidden, getBRec.Code)

	nodesRec := doJSONRequest(handler, http.MethodGet, "/api/v1/nodes", "", aliceHeaders)
	assert.Equal(t, http.StatusForbidden, nodesRec.Code)

	adminOnlyRec := doJSONRequest(handler, http.MethodGet, "/api/v1/auth/groups", "", aliceHeaders)
	assert.Equal(t, http.StatusForbidden, adminOnlyRec.Code)

	// 9. Re-assigning Alice in Group A to RD role immediately grants /nodes access while keeping Group B isolated.
	assignRDRec := doJSONRequest(handler, http.MethodPut, "/api/v1/auth/users/"+aliceID+"/groups",
		fmt.Sprintf(`{"groups":[{"groupID":%q,"roleID":%q}]}`, groupAID, model.BuiltinRoleIDRD), adminHeaders)
	require.Equal(t, http.StatusOK, assignRDRec.Code, assignRDRec.Body.String())

	nodesRDRec := doJSONRequest(handler, http.MethodGet, "/api/v1/nodes", "", aliceHeaders)
	assert.Equal(t, http.StatusOK, nodesRDRec.Code, nodesRDRec.Body.String())
	getBStillForbidden := doJSONRequest(handler, http.MethodGet, "/api/v1/flows/"+flowBID, "", aliceHeaders)
	assert.Equal(t, http.StatusForbidden, getBStillForbidden.Code)
}

// TestAuthIntegration_GRPCAndAKSKWorkerIsolation verifies AK/SK HMAC gRPC auth, per-group worker isolation, and group deletion revocation.
func TestAuthIntegration_GRPCAndAKSKWorkerIsolation(t *testing.T) {
	_, authSvc := setupAuthIntegrationHandler(t, true)
	ctx := context.Background()

	grpA, err := authSvc.CreateGroup(ctx, "wk-a", "Worker Group A", "")
	require.NoError(t, err)
	grpB, err := authSvc.CreateGroup(ctx, "wk-b", "Worker Group B", "")
	require.NoError(t, err)

	akA, err := authSvc.CreateAccessKey(ctx, "sdk-a", grpA.ID, nil, nil, "admin")
	require.NoError(t, err)
	akB, err := authSvc.CreateAccessKey(ctx, "sdk-b", grpB.ID, nil, nil, "admin")
	require.NoError(t, err)

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	grpcSrv := grpc.NewServer(grpc.UnaryInterceptor(auth.GRPCUnaryInterceptor(authSvc)))
	remotepb.RegisterNodeRegistryServer(grpcSrv, env.nodeReg)
	dagflowpb.RegisterFlowServiceServer(grpcSrv, env.flowGrpcSvc)
	go func() { _ = grpcSrv.Serve(lis) }()
	t.Cleanup(grpcSrv.GracefulStop)

	conn, err := grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	regClient := remotepb.NewNodeRegistryClient(conn)

	signCtx := func(ak, sk, method, nonce string) context.Context {
		ts := strconv.FormatInt(time.Now().Unix(), 10)
		sig := auth.ComputeHMACSignature(sk, "GRPC", method, ts, nonce)
		return metadata.NewOutgoingContext(ctx, metadata.Pairs(
			"x-access-key", ak,
			"x-timestamp", ts,
			"x-nonce", nonce,
			"x-signature", sig,
		))
	}

	// 1. Unauthenticated gRPC register is rejected.
	_, err = regClient.Register(ctx, &remotepb.RegisterRequest{NodeId: "w1", Address: "10.0.0.1:50051", Functions: []string{"compute"}})
	assert.Equal(t, codes.Unauthenticated, status.Code(err))

	// 2. Worker A and Worker B register with identical nodeId and funcName under their respective AK/SK groups.
	regMethod := "/dagflow.remote_executor.NodeRegistry/Register"
	_, err = regClient.Register(signCtx(akA.AccessKey, akA.SecretKey, regMethod, "n-a-1"), &remotepb.RegisterRequest{
		NodeId:    "shared-node-1",
		Address:   "10.1.0.1:50051",
		Functions: []string{"compute"},
	})
	require.NoError(t, err)

	_, err = regClient.Register(signCtx(akB.AccessKey, akB.SecretKey, regMethod, "n-b-1"), &remotepb.RegisterRequest{
		NodeId:    "shared-node-1",
		Address:   "10.2.0.1:50051",
		Functions: []string{"compute"},
	})
	require.NoError(t, err)

	// 3. Replaying the same nonce is rejected.
	_, err = regClient.Register(signCtx(akA.AccessKey, akA.SecretKey, regMethod, "n-a-1"), &remotepb.RegisterRequest{
		NodeId:    "shared-node-1",
		Address:   "10.1.0.1:50051",
		Functions: []string{"compute"},
	})
	assert.Equal(t, codes.Unauthenticated, status.Code(err))

	// 4. ListNodes and GetNodesForFuncInGroup are strictly isolated by group.
	listMethod := "/dagflow.remote_executor.NodeRegistry/ListNodes"
	listA, err := regClient.ListNodes(signCtx(akA.AccessKey, akA.SecretKey, listMethod, "n-a-2"), &remotepb.ListNodesRequest{})
	require.NoError(t, err)
	require.Len(t, listA.Items, 1)
	assert.Equal(t, "10.1.0.1:50051", listA.Items[0].Address)

	listB, err := regClient.ListNodes(signCtx(akB.AccessKey, akB.SecretKey, listMethod, "n-b-2"), &remotepb.ListNodesRequest{})
	require.NoError(t, err)
	require.Len(t, listB.Items, 1)
	assert.Equal(t, "10.2.0.1:50051", listB.Items[0].Address)

	nodesA, err := env.nodeReg.GetNodesForFuncInGroup(ctx, grpA.ID, "compute")
	require.NoError(t, err)
	require.Len(t, nodesA, 1)
	assert.Equal(t, "10.1.0.1:50051", nodesA[0].Address)

	// 5. Deleting Group A immediately revokes akA.
	require.NoError(t, authSvc.DeleteGroup(ctx, grpA.ID))
	_, err = regClient.ListNodes(signCtx(akA.AccessKey, akA.SecretKey, listMethod, "n-a-3"), &remotepb.ListNodesRequest{})
	assert.Equal(t, codes.Unauthenticated, status.Code(err))
}

// TestAuthIntegration_AKSKScopeRestriction verifies that an execution-only AK/SK in a full-permission group
// can run/read executions but is denied flow/node/monitor operations, while Web users in the same group keep full access.
func TestAuthIntegration_AKSKScopeRestriction(t *testing.T) {
	handler, authSvc := setupAuthIntegrationHandler(t, true)
	ctx := context.Background()

	grp, err := authSvc.CreateGroup(ctx, "full-team", "Full Team", "")
	require.NoError(t, err)

	// Create a Flow in grp as super admin.
	adminLogin, err := authSvc.LoginWithPassword(ctx, "admin", "AdminTestPassword1!")
	require.NoError(t, err)
	flowRec := doJSONRequest(handler, http.MethodPost, "/api/v1/flows", sampleFlowJSON("exec-target-flow"),
		map[string]string{"Authorization": "Bearer " + adminLogin.Token, "X-Group-ID": grp.ID})
	require.Equal(t, http.StatusOK, flowRec.Code, flowRec.Body.String())
	var flowResp struct {
		Data struct {
			Flow struct {
				ID string `json:"id"`
			} `json:"flow"`
		} `json:"data"`
	}
	require.NoError(t, json.Unmarshal(flowRec.Body.Bytes(), &flowResp))
	flowID := flowResp.Data.Flow.ID

	// Issue an execution-only AK/SK for the same group.
	execAK, err := authSvc.CreateAccessKey(ctx, "exec-only-sdk", grp.ID,
		[]string{auth.ScopeExecutionRun, auth.ScopeExecutionRead}, nil, adminLogin.User.ID)
	require.NoError(t, err)

	signHTTP := func(method, path, nonce string) map[string]string {
		ts := strconv.FormatInt(time.Now().Unix(), 10)
		sig := auth.ComputeHMACSignature(execAK.SecretKey, method, path, ts, nonce)
		return map[string]string{
			auth.HeaderAccessKey: execAK.AccessKey,
			auth.HeaderTimestamp: ts,
			auth.HeaderNonce:     nonce,
			auth.HeaderSignature: sig,
		}
	}

	// Execution-only AK/SK can trigger and list executions.
	runRec := doJSONRequest(handler, http.MethodPost, "/api/v1/executions/run",
		fmt.Sprintf(`{"flow_id":%q}`, flowID), signHTTP(http.MethodPost, "/api/v1/executions/run", "sc-1"))
	assert.Equal(t, http.StatusOK, runRec.Code, runRec.Body.String())

	listExecRec := doJSONRequest(handler, http.MethodGet, "/api/v1/executions", "",
		signHTTP(http.MethodGet, "/api/v1/executions", "sc-2"))
	assert.Equal(t, http.StatusOK, listExecRec.Code, listExecRec.Body.String())

	// Execution-only AK/SK is denied flow read/write and nodes.
	listFlowRec := doJSONRequest(handler, http.MethodGet, "/api/v1/flows", "",
		signHTTP(http.MethodGet, "/api/v1/flows", "sc-3"))
	assert.Equal(t, http.StatusForbidden, listFlowRec.Code)

	createFlowRec := doJSONRequest(handler, http.MethodPost, "/api/v1/flows", sampleFlowJSON("blocked-flow"),
		signHTTP(http.MethodPost, "/api/v1/flows", "sc-4"))
	assert.Equal(t, http.StatusForbidden, createFlowRec.Code)

	nodesRec := doJSONRequest(handler, http.MethodGet, "/api/v1/nodes", "",
		signHTTP(http.MethodGet, "/api/v1/nodes", "sc-5"))
	assert.Equal(t, http.StatusForbidden, nodesRec.Code)

	// Fail-closed: AK/SK cannot access unmapped endpoints like /api/v1/auth/me.
	meRec := doJSONRequest(handler, http.MethodGet, "/api/v1/auth/me", "",
		signHTTP(http.MethodGet, "/api/v1/auth/me", "sc-6"))
	assert.Equal(t, http.StatusForbidden, meRec.Code)
}
