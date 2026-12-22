package service

import (
	"context"
	"fmt"
	"path/filepath"
	"testing"

	dbv1 "github.com/caiflower/common-tools/db/v1"
	"github.com/caiflower/dagflow/internal/auth"
	"github.com/caiflower/dagflow/internal/dao"
	"github.com/caiflower/dagflow/internal/dao/model"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func setupEnvVarTestService(t *testing.T) (*EnvVarService, *dao.EnvVarDAO) {
	t.Helper()
	dbPath := filepath.Join(t.TempDir(), "envvar_test.db")
	client, err := dbv1.NewDBClient(dbv1.Config{
		Name:    "dagflow-envvar-test",
		Dialect: "sqlite",
		Url:     fmt.Sprintf("file:%s?cache=shared&_fk=1&mode=rwc&_journal_mode=WAL", dbPath),
		MaxOpen: 1,
		MaxIdle: 1,
	})
	require.NoError(t, err)
	t.Cleanup(func() { client.Close() })

	_, err = client.GetDB().NewCreateTable().Model((*model.GroupEnvVar)(nil)).IfNotExists().Exec(context.Background())
	require.NoError(t, err)

	envDAO := dao.NewEnvVarDAO(client, "group_env_var")
	svc := NewEnvVarService(envDAO, "unit-test-master-key-32-bytes!!")
	return svc, envDAO
}

// TestEnvVarServiceCRUDAndGroupIsolation verifies encryption at rest, masked views, rotation, and group isolation.
func TestEnvVarServiceCRUDAndGroupIsolation(t *testing.T) {
	svc, envDAO := setupEnvVarTestService(t)

	groupACtx := auth.WithPrincipal(context.Background(), &auth.Principal{
		Kind:          auth.PrincipalKindUser,
		UserID:        "u_alice",
		GroupIDs:      []string{"grp_a"},
		ActiveGroupID: "grp_a",
		Menus:         []string{auth.MenuEnvVars},
	})
	groupBCtx := auth.WithPrincipal(context.Background(), &auth.Principal{
		Kind:          auth.PrincipalKindUser,
		UserID:        "u_bob",
		GroupIDs:      []string{"grp_b"},
		ActiveGroupID: "grp_b",
		Menus:         []string{auth.MenuEnvVars},
	})

	created, err := svc.Create(groupACtx, &CreateEnvVarReq{
		Key:         "OPENAI_API_KEY",
		Value:       "sk-secret-123456",
		Description: "OpenAI token",
	})
	require.NoError(t, err)
	assert.Equal(t, "grp_a", created.GroupID)
	assert.Equal(t, "******", created.MaskedValue)
	assert.True(t, created.HasValue)

	// Confirm ciphertext is stored in DB, not plaintext.
	raw, err := envDAO.GetByID(context.Background(), created.ID)
	require.NoError(t, err)
	assert.NotEqual(t, "sk-secret-123456", raw.ValueCipher)
	assert.NotContains(t, raw.ValueCipher, "sk-secret-123456")

	// Duplicate key in the same group is rejected.
	_, err = svc.Create(groupACtx, &CreateEnvVarReq{Key: "OPENAI_API_KEY", Value: "dup"})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "already exists")

	// Same key in another group is allowed and isolated.
	createdB, err := svc.Create(groupBCtx, &CreateEnvVarReq{Key: "OPENAI_API_KEY", Value: "sk-group-b-999"})
	require.NoError(t, err)
	assert.Equal(t, "grp_b", createdB.GroupID)

	listA, err := svc.List(groupACtx, "", "")
	require.NoError(t, err)
	require.Len(t, listA, 1)
	assert.Equal(t, created.ID, listA[0].ID)

	// Cross-group update and delete must be rejected.
	newDesc := "hijack"
	_, err = svc.Update(groupBCtx, created.ID, &UpdateEnvVarReq{Description: &newDesc})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "cannot modify")
	err = svc.Delete(groupBCtx, created.ID)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "cannot delete")

	// Update description only keeps original encrypted value intact.
	desc2 := "rotated desc"
	_, err = svc.Update(groupACtx, created.ID, &UpdateEnvVarReq{Description: &desc2})
	require.NoError(t, err)
	resolved, err := svc.Resolve(context.Background(), "grp_a", []string{"OPENAI_API_KEY"})
	require.NoError(t, err)
	assert.Equal(t, "sk-secret-123456", resolved["OPENAI_API_KEY"])

	// Rotate value updates encrypted value.
	rotated := "sk-secret-rotated-999"
	_, err = svc.Update(groupACtx, created.ID, &UpdateEnvVarReq{Value: &rotated})
	require.NoError(t, err)
	resolved, err = svc.Resolve(context.Background(), "grp_a", []string{"OPENAI_API_KEY"})
	require.NoError(t, err)
	assert.Equal(t, "sk-secret-rotated-999", resolved["OPENAI_API_KEY"])

	// Missing key returns an explicit error.
	_, err = svc.Resolve(context.Background(), "grp_a", []string{"MISSING_KEY"})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "MISSING_KEY")

	// Delete succeeds for owning group.
	require.NoError(t, svc.Delete(groupACtx, created.ID))
}
