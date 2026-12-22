package dao

import (
	"context"
	"strings"
	"time"

	dbv1 "github.com/caiflower/common-tools/db/v1"
	"github.com/caiflower/common-tools/pkg/bean"
	"github.com/caiflower/dagflow/internal/dao/model"
	"github.com/uptrace/bun"
)

const DefaultGroupEnvVarTableName = "group_env_var"

// EnvVarDAO manages persistence for group-scoped encrypted environment variables.
type EnvVarDAO struct {
	DB        *dbv1.Client `autowired:"dagflow"`
	tableName string
}

// NewEnvVarDAO creates an EnvVarDAO bound to the given DB client and physical table name.
func NewEnvVarDAO(db *dbv1.Client, tableName string) *EnvVarDAO {
	if tableName == "" {
		tableName = DefaultGroupEnvVarTableName
	}
	return &EnvVarDAO{DB: db, tableName: tableName}
}

// InitEnvVarWithTable registers EnvVarDAO in the global bean container using a custom table name.
func InitEnvVarWithTable(tableName string) {
	if tableName == "" {
		tableName = DefaultGroupEnvVarTableName
	}
	bean.AddBean(&EnvVarDAO{tableName: tableName})
}

func (d *EnvVarDAO) table() string {
	if d.tableName == "" {
		return "group_env_var"
	}
	return d.tableName
}

// List returns encrypted env vars matching optional group IDs and keyword filters.
func (d *EnvVarDAO) List(ctx context.Context, groupIDs []string, keyword string) ([]model.GroupEnvVar, error) {
	if groupIDs != nil && len(groupIDs) == 0 {
		return []model.GroupEnvVar{}, nil
	}
	var items []model.GroupEnvVar
	q := d.DB.GetDB().NewSelect().
		Model(&items).
		ModelTableExpr(d.table())
	if len(groupIDs) > 0 {
		q = q.Where("group_id IN (?)", bun.In(groupIDs))
	}
	if kw := strings.TrimSpace(keyword); kw != "" {
		like := "%" + kw + "%"
		q = q.Where("(env_key LIKE ? OR description LIKE ?)", like, like)
	}
	err := q.OrderExpr("group_id ASC, env_key ASC").Scan(ctx)
	if err != nil {
		return nil, err
	}
	if items == nil {
		items = []model.GroupEnvVar{}
	}
	return items, nil
}

// GetByID queries a single env var by ID.
func (d *EnvVarDAO) GetByID(ctx context.Context, id string) (*model.GroupEnvVar, error) {
	item := &model.GroupEnvVar{}
	err := d.DB.GetDB().NewSelect().
		Model(item).
		ModelTableExpr(d.table()).
		Where("id = ?", id).
		Scan(ctx)
	if err != nil {
		return nil, err
	}
	return item, nil
}

// GetByGroupAndKey queries an env var by group ID and key.
func (d *EnvVarDAO) GetByGroupAndKey(ctx context.Context, groupID, key string) (*model.GroupEnvVar, error) {
	item := &model.GroupEnvVar{}
	err := d.DB.GetDB().NewSelect().
		Model(item).
		ModelTableExpr(d.table()).
		Where("group_id = ? AND env_key = ?", groupID, key).
		Scan(ctx)
	if err != nil {
		return nil, err
	}
	return item, nil
}

// GetByGroupAndKeys queries multiple env vars within a group by their keys.
func (d *EnvVarDAO) GetByGroupAndKeys(ctx context.Context, groupID string, keys []string) ([]model.GroupEnvVar, error) {
	if len(keys) == 0 {
		return []model.GroupEnvVar{}, nil
	}
	var items []model.GroupEnvVar
	err := d.DB.GetDB().NewSelect().
		Model(&items).
		ModelTableExpr(d.table()).
		Where("group_id = ? AND env_key IN (?)", groupID, bun.In(keys)).
		Scan(ctx)
	if err != nil {
		return nil, err
	}
	return items, nil
}

// Create inserts a new encrypted env var row.
func (d *EnvVarDAO) Create(ctx context.Context, item *model.GroupEnvVar) error {
	now := time.Now()
	if item.CreateTime.IsZero() {
		item.CreateTime = now
	}
	if item.UpdateTime.IsZero() {
		item.UpdateTime = now
	}
	_, err := d.DB.GetDB().NewInsert().
		Model(item).
		ModelTableExpr(d.table()).
		Exec(ctx)
	return err
}

// Update updates description, cipher value, and timestamp for an env var.
func (d *EnvVarDAO) Update(ctx context.Context, item *model.GroupEnvVar) error {
	item.UpdateTime = time.Now()
	_, err := d.DB.GetDB().NewUpdate().
		Model(item).
		ModelTableExpr(d.table()).
		Column("value_cipher", "description", "update_time").
		Where("id = ?", item.ID).
		Exec(ctx)
	return err
}

// Delete removes an env var by ID.
func (d *EnvVarDAO) Delete(ctx context.Context, id string) error {
	_, err := d.DB.GetDB().NewDelete().
		Model((*model.GroupEnvVar)(nil)).
		ModelTableExpr(d.table()).
		Where("id = ?", id).
		Exec(ctx)
	return err
}
