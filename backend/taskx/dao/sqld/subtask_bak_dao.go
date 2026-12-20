package sqld

import (
	"context"
	"time"

	dbv1 "github.com/caiflower/common-tools/db/v1"
	"github.com/caiflower/dagflow/taskx/dao"
	"github.com/caiflower/dagflow/taskx/dao/model"
	"github.com/uptrace/bun"
)

const DefaultTableNameOfSubtaskBak = "subtask_archive"

type subtaskBakDAO struct {
	client    *dbv1.Client
	store     dao.Store
	tableName string
}

func (d *subtaskBakDAO) db(ctx context.Context) bun.IDB {
	if tx := dao.TxFromContext(ctx); tx != nil {
		if bunTx, ok := tx.(*bun.Tx); ok {
			return bunTx
		}
	}
	return d.client.GetDB()
}

func NewSubtaskBakDAOWithClient(client *dbv1.Client) dao.SubtaskBakDAO {
	return &subtaskBakDAO{client: client, store: NewStore(client), tableName: DefaultTableNameOfSubtaskBak}
}

func NewSubtaskBakDAO() dao.SubtaskBakDAO {
	return &subtaskBakDAO{tableName: DefaultTableNameOfSubtaskBak}
}

func NewSubtaskBakDAOWithConfig(client *dbv1.Client, tableName string) dao.SubtaskBakDAO {
	if tableName == "" {
		tableName = DefaultTableNameOfSubtaskBak
	}
	return &subtaskBakDAO{client: client, store: NewStore(client), tableName: tableName}
}

func (d *subtaskBakDAO) GetStore() dao.Store { return d.store }

func (d *subtaskBakDAO) Insert(ctx context.Context, data *model.SubtaskBak) (int64, error) {
	if data != nil && data.ArchiveTime.IsZero() {
		data.ArchiveTime = time.Now().UTC().Truncate(time.Second)
	}
	return d.client.GetRowsAffected(d.db(ctx).NewInsert().Model(data).ModelTableExpr(d.tableName).Exec(ctx))
}

func (d *subtaskBakDAO) BatchInsert(ctx context.Context, data []model.SubtaskBak) (int64, error) {
	if len(data) == 0 {
		return 0, nil
	}
	nowUTC := time.Now().UTC().Truncate(time.Second)
	for i := range data {
		if data[i].ArchiveTime.IsZero() {
			data[i].ArchiveTime = nowUTC
		}
	}
	pageNumber := 1
	batch := 50
	count := int64(0)
	for {
		canSplit, start, end := dbv1.SplitIndex(pageNumber, batch, len(data))
		if !canSplit {
			break
		}
		batchList := data[start:end]
		cnt, err := d.client.GetRowsAffected(d.db(ctx).NewInsert().Model(&batchList).ModelTableExpr(d.tableName).Exec(ctx))
		if err != nil {
			return count, err
		}
		count += cnt
		pageNumber++
	}
	return count, nil
}

func (d *subtaskBakDAO) GetByTaskID(ctx context.Context, taskID string) ([]model.SubtaskBak, error) {
	var subtasks []model.SubtaskBak
	err := d.client.GetDB().NewSelect().Model(&subtasks).ModelTableExpr(d.tableName).ColumnExpr("*").Where("task_id = ?", taskID).Scan(ctx, &subtasks)
	if err != nil {
		return nil, err
	}
	return subtasks, nil
}
