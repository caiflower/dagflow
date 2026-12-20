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

// List 查询执行记录列表（按创建时间降序，支持按 flow_id 筛选）
func (d *ExecutionRecordDAO) List(ctx context.Context, page, pageSize int, flowID string) ([]model.ExecutionRecord, int, error) {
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

	// 构建查询条件
	countQuery := d.DB.GetDB().NewSelect().Model((*model.ExecutionRecord)(nil)).ModelTableExpr(d.table())
	if flowID != "" {
		countQuery = countQuery.Where("flow_id = ?", flowID)
	}

	// 查询总数
	total, err := countQuery.Count(ctx)
	if err != nil {
		return nil, 0, err
	}

	// 查询分页数据
	var records []model.ExecutionRecord
	listQuery := d.DB.GetDB().NewSelect().Model(&records).ModelTableExpr(d.table()).ColumnExpr("*")
	if flowID != "" {
		listQuery = listQuery.Where("flow_id = ?", flowID)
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
