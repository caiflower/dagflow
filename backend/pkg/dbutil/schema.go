package dbutil

import (
	"context"
	"fmt"
	"strings"

	"github.com/uptrace/bun"
	"github.com/uptrace/bun/dialect"
)

// IndexSpec describes a secondary index to be ensured on a table.
type IndexSpec struct {
	Name    string
	Columns []string
}

// EnsureIndexes creates all specified secondary indexes idempotently across SQLite, PostgreSQL, and MySQL.
func EnsureIndexes(ctx context.Context, db *bun.DB, tableName string, indexes []IndexSpec) error {
	for _, idx := range indexes {
		if err := EnsureIndex(ctx, db, tableName, idx.Name, idx.Columns...); err != nil {
			return err
		}
	}
	return nil
}

// EnsureIndex creates a single secondary index idempotently.
// On MySQL (which lacks CREATE INDEX IF NOT EXISTS), it checks information_schema.statistics
// first and ignores Error 1061 (Duplicate key name) to stay safe under concurrent startup.
func EnsureIndex(ctx context.Context, db *bun.DB, tableName, indexName string, columns ...string) error {
	if db == nil || tableName == "" || indexName == "" || len(columns) == 0 {
		return nil
	}

	if db.Dialect().Name() == dialect.MySQL {
		var count int
		err := db.NewSelect().
			ColumnExpr("COUNT(1)").
			TableExpr("information_schema.statistics").
			Where("table_schema = DATABASE()").
			Where("table_name = ?", tableName).
			Where("index_name = ?", indexName).
			Scan(ctx, &count)
		if err != nil {
			return fmt.Errorf("check mysql index %s on %s: %w", indexName, tableName, err)
		}
		if count > 0 {
			return nil
		}

		_, err = db.NewCreateIndex().
			Table(tableName).
			Index(indexName).
			Column(columns...).
			Exec(ctx)
		if err != nil && !isMySQLDuplicateKeyError(err) {
			return fmt.Errorf("create mysql index %s on %s: %w", indexName, tableName, err)
		}
		return nil
	}

	_, err := db.NewCreateIndex().
		Table(tableName).
		Index(indexName).
		Column(columns...).
		IfNotExists().
		Exec(ctx)
	if err != nil {
		return fmt.Errorf("create index %s on %s: %w", indexName, tableName, err)
	}
	return nil
}

func isMySQLDuplicateKeyError(err error) bool {
	if err == nil {
		return false
	}
	msg := err.Error()
	return strings.Contains(msg, "Error 1061") || strings.Contains(msg, "Duplicate key name")
}
