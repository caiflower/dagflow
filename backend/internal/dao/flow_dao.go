/*
 * Copyright 2026 caiflower Authors
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package dao

import (
	"context"

	dbv1 "github.com/caiflower/common-tools/db/v1"
	"github.com/caiflower/common-tools/pkg/bean"
	"github.com/caiflower/dagflow/internal/dao/model"
)

const DefaultFlowTableName = "flow"

// FlowDAO Flow 数据访问对象
type FlowDAO struct {
	DB        *dbv1.Client `autowired:"dagflow"`
	tableName string
}

func (d *FlowDAO) table() string {
	if d.tableName == "" {
		return DefaultFlowTableName
	}
	return d.tableName
}

// GetByID 根据 ID 查询 Flow
func (d *FlowDAO) GetByID(ctx context.Context, id string) (*model.Flow, error) {
	flow := &model.Flow{ID: id}
	err := d.DB.GetDB().NewSelect().
		Model(flow).
		ModelTableExpr(d.table()).
		ColumnExpr("*").
		Where("id = ?", id).
		Scan(ctx)
	return flow, d.DB.ParseErr(err)
}

// List 分页查询 Flow 列表
func (d *FlowDAO) List(ctx context.Context, filter *model.FlowFilter) ([]model.Flow, int, error) {
	var result []model.Flow
	q := d.DB.GetDB().NewSelect().Model(&result).ModelTableExpr(d.table()).ColumnExpr("*")
	if filter != nil {
		q = filter.Filter(d.DB.GetDB()).Model(&result).ModelTableExpr(d.table()).ColumnExpr("*")
		offset, limit, disable := filter.GetPage()
		if !disable {
			q = q.Offset(offset).Limit(limit)
		}
	}
	total, err := q.ScanAndCount(dbv1.GetContextWithTraceID(ctx), &result)
	return result, total, err
}

// Insert 创建 Flow
func (d *FlowDAO) Insert(ctx context.Context, flow *model.Flow) (string, error) {
	_, err := d.DB.GetDB().NewInsert().
		Model(flow).
		ModelTableExpr(d.table()).
		Exec(ctx)
	return flow.ID, err
}

// Update 更新 Flow
func (d *FlowDAO) Update(ctx context.Context, flow *model.Flow) error {
	_, err := d.DB.GetDB().NewUpdate().
		Model(flow).
		ModelTableExpr(d.table()).
		Where("id = ?", flow.ID).
		Exec(ctx)
	return err
}

// Delete 删除 Flow（软删除，status=0）
func (d *FlowDAO) Delete(ctx context.Context, id string) error {
	flow := &model.Flow{ID: id, Status: 0}
	_, err := d.DB.GetDB().NewUpdate().
		Model(flow).
		ModelTableExpr(d.table()).
		Column("status").
		Where("id = ?", id).
		Exec(ctx)
	return err
}

// NewFlowDAO creates a FlowDAO bound to the given DB client and physical table name.
func NewFlowDAO(db *dbv1.Client, tableName string) *FlowDAO {
	return &FlowDAO{DB: db, tableName: tableName}
}

// Init 初始化 DAO 并注册 bean
func Init() {
	InitWithTable(DefaultFlowTableName)
}

// InitWithTable registers FlowDAO using the specified physical table name.
func InitWithTable(tableName string) {
	bean.AddBean(&FlowDAO{tableName: tableName})
}
