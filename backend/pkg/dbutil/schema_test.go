package dbutil

import (
	"context"
	"errors"
	"path/filepath"
	"testing"

	dbv1 "github.com/caiflower/common-tools/db/v1"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/uptrace/bun"
)

type sampleTable struct {
	bun.BaseModel `bun:"table:sample_items"`
	ID            string `bun:"id,pk,notnull"`
	Name          string `bun:"name,notnull"`
	Status        int    `bun:"status,notnull"`
}

// TestEnsureIndexesSQLiteIdempotent verifies index creation and idempotency on SQLite.
func TestEnsureIndexesSQLiteIdempotent(t *testing.T) {
	ctx := context.Background()
	client, err := dbv1.NewDBClient(dbv1.Config{
		Dialect: "sqlite",
		Url:     filepath.Join(t.TempDir(), "idx_test.db"),
	})
	require.NoError(t, err)
	defer client.Close()

	db := client.GetDB()
	_, err = db.NewCreateTable().Model((*sampleTable)(nil)).IfNotExists().Exec(ctx)
	require.NoError(t, err)

	specs := []IndexSpec{
		{Name: "idx_sample_name", Columns: []string{"name"}},
		{Name: "idx_sample_status_name", Columns: []string{"status", "name"}},
	}

	require.NoError(t, EnsureIndexes(ctx, db, "sample_items", specs))
	// Calling a second time must succeed idempotently.
	require.NoError(t, EnsureIndexes(ctx, db, "sample_items", specs))

	var indexNames []string
	err = db.NewSelect().
		ColumnExpr("name").
		TableExpr("sqlite_master").
		Where("type = 'index' AND tbl_name = ?", "sample_items").
		Scan(ctx, &indexNames)
	require.NoError(t, err)
	assert.Contains(t, indexNames, "idx_sample_name")
	assert.Contains(t, indexNames, "idx_sample_status_name")
}

// TestIsMySQLDuplicateKeyError verifies Error 1061 detection for concurrent MySQL index creation.
func TestIsMySQLDuplicateKeyError(t *testing.T) {
	assert.True(t, isMySQLDuplicateKeyError(errors.New("Error 1061 (42000): Duplicate key name 'idx_task_state'")))
	assert.True(t, isMySQLDuplicateKeyError(errors.New("Duplicate key name 'idx_foo'")))
	assert.False(t, isMySQLDuplicateKeyError(errors.New("Error 1146: Table doesn't exist")))
	assert.False(t, isMySQLDuplicateKeyError(nil))
}
