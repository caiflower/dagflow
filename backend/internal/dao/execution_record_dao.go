package dao

import (
	"context"

	dbv1 "github.com/caiflower/common-tools/db/v1"
	"github.com/caiflower/common-tools/pkg/bean"
	"github.com/caiflower/dagflow/internal/dao/model"
	"github.com/uptrace/bun"
)

const DefaultExecutionRecordTableName = "execution_record"

// ExecutionRecordDAO 执行记录映射表 DAO
type ExecutionRecordDAO struct {
	DB        *dbv1.Client `autowired:"dagflow"`
	tableName string
}

func (d *ExecutionRecordDAO) table() string {
	if d.tableName == "" {
		return DefaultExecutionRecordTableName
	}
	return d.tableName
}

// Insert 插入执行记录
func (d *ExecutionRecordDAO) Insert(ctx context.Context, record *model.ExecutionRecord) error {
	_, err := d.DB.GetDB().NewInsert().
		Model(record).
		ModelTableExpr(d.table()).
		Exec(ctx)
	return err
}

// GetByID 根据 ID 查询执行记录
func (d *ExecutionRecordDAO) GetByID(ctx context.Context, id string) (*model.ExecutionRecord, error) {
	record := &model.ExecutionRecord{}
	err := d.DB.GetDB().NewSelect().
		Model(record).
		ModelTableExpr(d.table()).
		ColumnExpr("*").
		Where("id = ?", id).
		Order("created_at ASC").
		Limit(1).
		Scan(ctx)
	if err != nil {
		return nil, err
	}
	return record, nil
}

// GetByIdempotencyKey queries an execution record by its idempotency key.
func (d *ExecutionRecordDAO) GetByIdempotencyKey(ctx context.Context, key string) (*model.ExecutionRecord, error) {
	record := &model.ExecutionRecord{}
	err := d.DB.GetDB().NewSelect().
		Model(record).
		ModelTableExpr(d.table()).
		ColumnExpr("*").
		Where("idempotency_key = ?", key).
		Order("created_at ASC").
		Limit(1).
		Scan(ctx)
	if err != nil {
		return nil, err
	}
	return record, nil
}

// GetByGroupAndIdempotencyKey queries an execution record scoped to a specific group and idempotency key.
func (d *ExecutionRecordDAO) GetByGroupAndIdempotencyKey(ctx context.Context, groupID, key string) (*model.ExecutionRecord, error) {
	record := &model.ExecutionRecord{}
	err := d.DB.GetDB().NewSelect().
		Model(record).
		ModelTableExpr(d.table()).
		ColumnExpr("*").
		Where("group_id = ? AND idempotency_key = ?", groupID, key).
		Order("created_at ASC").
		Limit(1).
		Scan(ctx)
	if err != nil {
		return nil, err
	}
	return record, nil
}

// GetByIDs 批量查询执行记录
func (d *ExecutionRecordDAO) GetByIDs(ctx context.Context, ids []string) ([]model.ExecutionRecord, error) {
	var records []model.ExecutionRecord
	err := d.DB.GetDB().NewSelect().
		Model(&records).
		ModelTableExpr(d.table()).
		ColumnExpr("*").
		Where("id IN (?)", bun.In(ids)).
		Scan(ctx)
	if err != nil {
		return nil, err
	}
	return records, nil
}

// List queries execution records ordered by created_at descending, optionally filtered by flowID.
func (d *ExecutionRecordDAO) List(ctx context.Context, page, pageSize int, flowID string) ([]model.ExecutionRecord, int, error) {
	return d.ListByGroups(ctx, page, pageSize, flowID, nil)
}

// ListByGroups queries execution records ordered by created_at descending, optionally filtered by flowID and groupIDs.
func (d *ExecutionRecordDAO) ListByGroups(ctx context.Context, page, pageSize int, flowID string, groupIDs []string) ([]model.ExecutionRecord, int, error) {
	if page <= 0 {
		page = 1
	}
	if pageSize <= 0 {
		pageSize = 20
	}
	if pageSize > 100 {
		pageSize = 100
	}
	offset := (page - 1) * pageSize

	countQuery := d.DB.GetDB().NewSelect().Model((*model.ExecutionRecord)(nil)).ModelTableExpr(d.table())
	if flowID != "" {
		countQuery = countQuery.Where("flow_id = ?", flowID)
	}
	if len(groupIDs) == 1 {
		countQuery = countQuery.Where("group_id = ?", groupIDs[0])
	} else if len(groupIDs) > 1 {
		countQuery = countQuery.Where("group_id IN (?)", bun.In(groupIDs))
	}

	total, err := countQuery.Count(ctx)
	if err != nil {
		return nil, 0, err
	}

	var records []model.ExecutionRecord
	listQuery := d.DB.GetDB().NewSelect().Model(&records).ModelTableExpr(d.table()).ColumnExpr("*")
	if flowID != "" {
		listQuery = listQuery.Where("flow_id = ?", flowID)
	}
	if len(groupIDs) == 1 {
		listQuery = listQuery.Where("group_id = ?", groupIDs[0])
	} else if len(groupIDs) > 1 {
		listQuery = listQuery.Where("group_id IN (?)", bun.In(groupIDs))
	}
	err = listQuery.
		Order("created_at DESC").
		Offset(offset).
		Limit(pageSize).
		Scan(ctx)
	if err != nil {
		return nil, 0, err
	}
	return records, total, nil
}

// NewExecutionRecordDAO creates an ExecutionRecordDAO bound to the given DB client and physical table name.
func NewExecutionRecordDAO(db *dbv1.Client, tableName string) *ExecutionRecordDAO {
	return &ExecutionRecordDAO{DB: db, tableName: tableName}
}

// InitExecutionRecord 注册 ExecutionRecordDAO bean
func InitExecutionRecord() {
	InitExecutionRecordWithTable(DefaultExecutionRecordTableName)
}

// InitExecutionRecordWithTable registers ExecutionRecordDAO using the specified physical table name.
func InitExecutionRecordWithTable(tableName string) {
	bean.AddBean(&ExecutionRecordDAO{tableName: tableName})
}
