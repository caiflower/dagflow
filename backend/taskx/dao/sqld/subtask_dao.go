package sqld

import (
	"context"
	"time"

	dbv1 "github.com/caiflower/common-tools/db/v1"
	"github.com/caiflower/common-tools/pkg/basic"
	"github.com/caiflower/dagflow/taskx/dao"
	"github.com/caiflower/dagflow/taskx/dao/model"
	"github.com/uptrace/bun"
	"github.com/uptrace/bun/dialect"
)

const DefaultTableNameOfSubtask = "subtask"

type subtaskDAO struct {
	client    *dbv1.Client
	tableName string
}

func (d *subtaskDAO) db(ctx context.Context) bun.IDB {
	if tx := dao.TxFromContext(ctx); tx != nil {
		if bunTx, ok := tx.(*bun.Tx); ok {
			return bunTx
		}
	}
	return d.client.GetDB()
}

func NewSubtaskDAOWithClient(client *dbv1.Client) dao.SubtaskDAO {
	return &subtaskDAO{client: client, tableName: DefaultTableNameOfSubtask}
}

func NewSubtaskDAO() dao.SubtaskDAO {
	return &subtaskDAO{tableName: DefaultTableNameOfSubtask}
}

func NewSubtaskDAOWithConfig(client *dbv1.Client, tableName string) dao.SubtaskDAO {
	if tableName == "" {
		tableName = DefaultTableNameOfSubtask
	}
	return &subtaskDAO{client: client, tableName: tableName}
}

func (d *subtaskDAO) BatchInsert(ctx context.Context, data []model.Subtask) (int64, error) {
	if len(data) == 0 {
		return 0, nil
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

func (d *subtaskDAO) GetByID(ctx context.Context, id string) (*model.Subtask, error) {
	m := new(model.Subtask)
	err := d.client.GetDB().NewSelect().Model(m).ModelTableExpr(d.tableName).ColumnExpr("*").Where("id = ?", id).Limit(1).Scan(ctx)
	if err != nil {
		if d.client.ParseErr(err) == nil {
			return nil, nil
		}
		return nil, err
	}
	return m, err
}

// GetExecCheckByID fetches only the lightweight scheduling/idempotency fields for pre-execution validation.
func (d *subtaskDAO) GetExecCheckByID(ctx context.Context, id string) (*model.Subtask, error) {
	m := new(model.Subtask)
	err := d.client.GetDB().NewSelect().
		Model(m).
		ModelTableExpr(d.tableName).
		Column("id", "task_id", "worker", "state", "rollback", "retry", "retry_interval", "last_run_time").
		Where("id = ?", id).
		Limit(1).
		Scan(ctx)
	if err != nil {
		if d.client.ParseErr(err) == nil {
			return nil, nil
		}
		return nil, err
	}
	return m, nil
}

func (d *subtaskDAO) GetByTaskID(ctx context.Context, taskID string) ([]model.Subtask, error) {
	var subtasks []model.Subtask
	err := d.client.GetDB().NewSelect().Model(&subtasks).ModelTableExpr(d.tableName).ColumnExpr("*").Where("task_id = ?", taskID).Scan(ctx, &subtasks)
	if err != nil {
		return nil, err
	}
	return subtasks, nil
}

func (d *subtaskDAO) GetByTaskIDs(ctx context.Context, taskIDs []string) ([]model.Subtask, error) {
	if len(taskIDs) == 0 {
		return nil, nil
	}
	var subtasks []model.Subtask
	err := d.client.GetDB().NewSelect().Model(&subtasks).ModelTableExpr(d.tableName).ColumnExpr("*").Where("task_id IN (?)", bun.In(taskIDs)).Scan(ctx, &subtasks)
	if err != nil {
		return nil, err
	}
	return subtasks, nil
}

func (d *subtaskDAO) setInitialRunTimes(q *bun.UpdateQuery, nowStr string) *bun.UpdateQuery {
	if d.client.GetDB().Dialect().Name() == dialect.MySQL {
		return q.Set("ready_time = COALESCE(ready_time, ?)", nowStr).
			Set("start_time = COALESCE(start_time, ?)", nowStr)
	}
	return q.Set("ready_time = CASE WHEN ready_time IS NULL OR ready_time = '' OR ready_time LIKE '0001-%' THEN ? ELSE ready_time END", nowStr).
		Set("start_time = CASE WHEN start_time IS NULL OR start_time = '' OR start_time LIKE '0001-%' THEN ? ELSE start_time END", nowStr)
}

func (d *subtaskDAO) CASWorkerAndState(ctx context.Context, id string, worker, state string, oldWorker string) (int64, error) {
	q := d.db(ctx).NewUpdate().Table(d.tableName).
		Set("worker = ?", worker).Set("state = ?", state)
	if state == "running" {
		q = d.setInitialRunTimes(q, basic.NewFromTime(time.Now()).DBString())
	}
	return d.client.GetRowsAffected(
		q.Where("id = ?", id).Where("worker = ?", oldWorker).Where("state != ?", "cancelled").Exec(ctx))
}

func (d *subtaskDAO) CASWorkerStateAndInput(ctx context.Context, id string, worker, state, input string, oldWorker string) (int64, error) {
	q := d.db(ctx).NewUpdate().Table(d.tableName).
		Set("worker = ?", worker).Set("state = ?", state).Set("input = ?", input)
	if state == "running" {
		q = d.setInitialRunTimes(q, basic.NewFromTime(time.Now()).DBString())
	}
	return d.client.GetRowsAffected(
		q.Where("id = ?", id).Where("worker = ?", oldWorker).Where("state != ?", "cancelled").Exec(ctx))
}

func (d *subtaskDAO) CASWorkerAndRollback(ctx context.Context, id string, worker, rollback string, oldWorker string) (int64, error) {
	return d.client.GetRowsAffected(
		d.db(ctx).NewUpdate().Table(d.tableName).
			Set("worker = ?", worker).Set("rollback = ?", rollback).
			Where("id = ?", id).Where("worker = ?", oldWorker).Exec(ctx))
}

func (d *subtaskDAO) SetOutputAndState(ctx context.Context, id string, output, state string) error {
	nowStr := basic.NewFromTime(time.Now()).DBString()
	q := d.db(ctx).NewUpdate().Table(d.tableName).
		Set("output = ?", output).Set("state = ?", state).
		Set("last_run_time = ?", nowStr).
		Where("id = ?", id)
	if state == "succeeded" || state == "failed" || state == "skipped" || state == "cancelled" {
		q = q.Set("finish_time = ?", nowStr)
	}
	if state == "succeeded" || state == "failed" {
		q = q.Where("state != ?", "cancelled")
	}
	_, err := d.client.GetRowsAffected(q.Exec(ctx))
	return err
}

func (d *subtaskDAO) SetRollbackAndState(ctx context.Context, id, rollback, output string) error {
	_, err := d.client.GetRowsAffected(
		d.db(ctx).NewUpdate().Table(d.tableName).
			Set("rollback = ?", rollback).Set("output = ?", output).
			Set("last_run_time = ?", basic.NewFromTime(time.Now()).DBString()).
			Where("id = ?", id).Exec(ctx))
	return err
}

func (d *subtaskDAO) SetInput(ctx context.Context, id, input string) error {
	_, err := d.client.GetRowsAffected(
		d.db(ctx).NewUpdate().Table(d.tableName).Set("input = ?", input).Where("id = ?", id).Exec(ctx))
	return err
}

func (d *subtaskDAO) SetRetry(ctx context.Context, id string, retry int8) error {
	_, err := d.client.GetRowsAffected(
		d.db(ctx).NewUpdate().Table(d.tableName).
			Set("retry = ?", retry).Set("state = ?", "pending").
			Set("callback_token = ?", "").
			Set("last_run_time = ?", basic.NewFromTime(time.Now()).DBString()).
			Where("id = ?", id).
			Where("state != ?", "cancelled").
			Exec(ctx))
	return err
}

func (d *subtaskDAO) SetCallbackToken(ctx context.Context, id, callbackToken string) (int64, error) {
	return d.client.GetRowsAffected(
		d.db(ctx).NewUpdate().Table(d.tableName).
			Set("state = ?", "running").
			Set("callback_token = ?", callbackToken).
			Set("last_run_time = ?", basic.NewFromTime(time.Now()).DBString()).
			Where("id = ?", id).
			Where("state IN (?)", bun.In([]string{"pending", "running"})).
			Exec(ctx))
}

func (d *subtaskDAO) SetWaiting(ctx context.Context, id, callbackToken string) (int64, error) {
	return d.client.GetRowsAffected(
		d.db(ctx).NewUpdate().Table(d.tableName).
			Set("state = ?", "waiting").
			Set("callback_token = ?", callbackToken).
			Set("last_run_time = ?", basic.NewFromTime(time.Now()).DBString()).
			Where("id = ?", id).
			Where("state = ?", "running").
			Where("callback_token = ?", callbackToken).
			Exec(ctx))
}

func (d *subtaskDAO) CASCompleteAsync(ctx context.Context, id, callbackToken, output, state string) (int64, error) {
	nowStr := basic.NewFromTime(time.Now()).DBString()
	return d.client.GetRowsAffected(
		d.db(ctx).NewUpdate().Table(d.tableName).
			Set("output = ?", output).
			Set("state = ?", state).
			Set("callback_token = ?", "").
			Set("last_run_time = ?", nowStr).
			Set("finish_time = ?", nowStr).
			Where("id = ?", id).
			Where("state IN (?)", bun.In([]string{"running", "waiting"})).
			Where("callback_token = ?", callbackToken).
			Exec(ctx))
}

func (d *subtaskDAO) CASRetryAsync(ctx context.Context, id, callbackToken, output string, newRetry int8) (int64, error) {
	return d.client.GetRowsAffected(
		d.db(ctx).NewUpdate().Table(d.tableName).
			Set("output = ?", output).
			Set("state = ?", "pending").
			Set("retry = ?", newRetry).
			Set("callback_token = ?", "").
			Set("last_run_time = ?", basic.NewFromTime(time.Now()).DBString()).
			Where("id = ?", id).
			Where("state IN (?)", bun.In([]string{"running", "waiting"})).
			Where("callback_token = ?", callbackToken).
			Exec(ctx))
}

func (d *subtaskDAO) CASCancelPending(ctx context.Context, id, output string) (int64, error) {
	nowStr := basic.NewFromTime(time.Now()).DBString()
	return d.client.GetRowsAffected(
		d.db(ctx).NewUpdate().Table(d.tableName).
			Set("output = ?", output).
			Set("state = ?", "cancelled").
			Set("last_run_time = ?", nowStr).
			Set("finish_time = ?", nowStr).
			Where("id = ?", id).
			Where("state = ?", "pending").
			Exec(ctx))
}

func (d *subtaskDAO) CASCancelActive(ctx context.Context, id, output string) (int64, error) {
	nowStr := basic.NewFromTime(time.Now()).DBString()
	return d.client.GetRowsAffected(
		d.db(ctx).NewUpdate().Table(d.tableName).
			Set("output = ?", output).
			Set("state = ?", "cancelled").
			Set("last_run_time = ?", nowStr).
			Set("finish_time = ?", nowStr).
			Where("id = ?", id).
			Where("state IN (?)", bun.In([]string{"pending", "running", "waiting"})).
			Exec(ctx))
}

func (d *subtaskDAO) CASRevertCancelledToPending(ctx context.Context, id, output string) (int64, error) {
	return d.client.GetRowsAffected(
		d.db(ctx).NewUpdate().Table(d.tableName).
			Set("output = ?", output).
			Set("state = ?", "pending").
			Set("last_run_time = ?", basic.NewFromTime(time.Now()).DBString()).
			Where("id = ?", id).
			Where("state = ?", "cancelled").
			Exec(ctx))
}
