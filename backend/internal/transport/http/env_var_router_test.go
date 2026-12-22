package httptransport

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"

	dbv1 "github.com/caiflower/common-tools/db/v1"
	"github.com/caiflower/common-tools/web"
	webconfig "github.com/caiflower/common-tools/web/app/server/config"
	"github.com/caiflower/dagflow/internal/dao"
	"github.com/caiflower/dagflow/internal/dao/model"
	"github.com/caiflower/dagflow/internal/noderegistry"
	"github.com/caiflower/dagflow/internal/service"
	grpctransport "github.com/caiflower/dagflow/internal/transport/grpc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestEnvVarProtobufHTTPRoutes verifies protobuf-backed HTTP CRUD routes for encrypted env vars.
func TestEnvVarProtobufHTTPRoutes(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "envvar_http.db")
	dbClient, err := dbv1.NewDBClient(dbv1.Config{
		Name:    "dagflow-envvar-http",
		Dialect: "sqlite",
		Url:     fmt.Sprintf("file:%s?cache=shared&_fk=1&mode=rwc&_journal_mode=WAL", dbPath),
		MaxOpen: 1,
		MaxIdle: 1,
	})
	require.NoError(t, err)
	t.Cleanup(func() { dbClient.Close() })

	_, err = dbClient.GetDB().NewCreateTable().Model((*model.GroupEnvVar)(nil)).IfNotExists().Exec(context.Background())
	require.NoError(t, err)

	envSvc := service.NewEnvVarService(dao.NewEnvVarDAO(dbClient, "group_env_var"), "http-test-master-key-32-bytes!!")
	engine := web.Default(webconfig.WithName("envvar-http-test"), webconfig.WithAddr("127.0.0.1:0"))
	RegisterRoutes(engine, Handlers{
		Flow:         &grpctransport.FlowGrpcService{},
		Protocol:     &grpctransport.ProtocolGrpcService{},
		Execution:    &grpctransport.ExecutionGrpcService{},
		NodeRegistry: &noderegistry.NodeRegistry{},
		EnvVar:       grpctransport.NewEnvVarGrpcService(envSvc),
	})
	handler := engine.Handler()

	// Create
	createReq := httptest.NewRequest(http.MethodPost, "/api/v1/env-vars", bytes.NewBufferString(`{"key":"WEBHOOK_SECRET","value":"s3cr3t","description":"init"}`))
	createReq.Header.Set("Content-Type", "application/json")
	createRec := httptest.NewRecorder()
	handler.ServeHTTP(createRec, createReq)
	require.Equal(t, http.StatusOK, createRec.Code, createRec.Body.String())
	assert.NotContains(t, createRec.Body.String(), "s3cr3t")
	assert.Contains(t, createRec.Body.String(), `"masked_value":"******"`)

	var createResp struct {
		Data struct {
			Item struct {
				ID string `json:"id"`
			} `json:"item"`
		} `json:"data"`
	}
	require.NoError(t, json.Unmarshal(createRec.Body.Bytes(), &createResp))
	require.NotEmpty(t, createResp.Data.Item.ID)

	// Duplicate key returns 409 Conflict.
	dupReq := httptest.NewRequest(http.MethodPost, "/api/v1/env-vars", bytes.NewBufferString(`{"key":"WEBHOOK_SECRET","value":"dup"}`))
	dupReq.Header.Set("Content-Type", "application/json")
	dupRec := httptest.NewRecorder()
	handler.ServeHTTP(dupRec, dupReq)
	require.Equal(t, http.StatusConflict, dupRec.Code, dupRec.Body.String())

	// List with query filter
	listReq := httptest.NewRequest(http.MethodGet, "/api/v1/env-vars?keyword=WEBHOOK", nil)
	listRec := httptest.NewRecorder()
	handler.ServeHTTP(listRec, listReq)
	require.Equal(t, http.StatusOK, listRec.Code, listRec.Body.String())
	assert.Contains(t, listRec.Body.String(), `"key":"WEBHOOK_SECRET"`)

	// Update description only (optional value omitted keeps encrypted secret intact)
	updReq := httptest.NewRequest(http.MethodPut, "/api/v1/env-vars/"+createResp.Data.Item.ID, bytes.NewBufferString(`{"description":"updated"}`))
	updReq.Header.Set("Content-Type", "application/json")
	updRec := httptest.NewRecorder()
	handler.ServeHTTP(updRec, updReq)
	require.Equal(t, http.StatusOK, updRec.Code, updRec.Body.String())
	assert.Contains(t, updRec.Body.String(), `"description":"updated"`)

	resolved, err := envSvc.Resolve(context.Background(), model.DefaultGroupID, []string{"WEBHOOK_SECRET"})
	require.NoError(t, err)
	assert.Equal(t, "s3cr3t", resolved["WEBHOOK_SECRET"])

	// Delete
	delReq := httptest.NewRequest(http.MethodDelete, "/api/v1/env-vars/"+createResp.Data.Item.ID, nil)
	delRec := httptest.NewRecorder()
	handler.ServeHTTP(delRec, delReq)
	require.Equal(t, http.StatusOK, delRec.Code, delRec.Body.String())
	assert.Contains(t, delRec.Body.String(), `"deleted":true`)
}
