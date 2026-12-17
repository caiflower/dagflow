package taskx

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	dbv1 "github.com/caiflower/common-tools/db/v1"
	"github.com/caiflower/dagflow/taskx/dao"
	"github.com/caiflower/dagflow/taskx/dao/model"
	"github.com/caiflower/dagflow/taskx/dao/sqld"
	"github.com/caiflower/dagflow/taskx/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// failAfterSnapshotSubtaskDAO marks a subtask failed right after CancelTask takes its subtask snapshot.
type failAfterSnapshotSubtaskDAO struct {
	dao.SubtaskDAO
	failID string
	done   bool
}

func (d *failAfterSnapshotSubtaskDAO) GetByTaskID(ctx context.Context, taskID string) ([]model.Subtask, error) {
	subs, err := d.SubtaskDAO.GetByTaskID(ctx, taskID)
	if err == nil && !d.done {
		d.done = true
		if err := d.SubtaskDAO.SetOutputAndState(ctx, d.failID, `{"err":"boom"}`, string(types.TaskFailed)); err != nil {
			return nil, err
		}
	}
	return subs, err
}

// TestCancelTask_RejectsSubtaskFailingAfterSnapshot verifies a subtask failing between the snapshot check and CASCancel still blocks cancellation.
func TestCancelTask_RejectsSubtaskFailingAfterSnapshot(t *testing.T) {
	client, err := dbv1.NewDBClient(dbv1.Config{Dialect: "sqlite", Url: filepath.Join(t.TempDir(), "race.db")})
	require.NoError(t, err)
	defer client.Close()
	ddl, err := os.ReadFile("./dao/sqld/ddl/table-sqlite.sql")
	require.NoError(t, err)
	_, err = client.DB.ExecContext(context.Background(), string(ddl))
	require.NoError(t, err)

	ctx := context.Background()
	taskDAO := sqld.NewTaskDAOWithClient(client)
	subtaskDAO := sqld.NewSubtaskDAOWithClient(client)
	_, err = taskDAO.Insert(ctx, &model.Task{ID: "t1", TaskName: "demo", State: string(types.TaskRunning), Status: 1})
	require.NoError(t, err)
	_, err = subtaskDAO.BatchInsert(ctx, []model.Subtask{
		{ID: "s1", TaskID: "t1", TaskName: "a", State: string(types.TaskRunning), Rollback: string(types.RollbackPending), Status: 1},
		{ID: "s2", TaskID: "t1", TaskName: "b", State: string(types.TaskPending), Rollback: string(types.RollbackPending), Status: 1},
	})
	require.NoError(t, err)

	d := &taskDispatcher{
		TaskDao:    taskDAO,
		SubtaskDao: &failAfterSnapshotSubtaskDAO{SubtaskDAO: subtaskDAO, failID: "s1"},
	}

	res, err := d.CancelTask(ctx, "t1")
	assert.Nil(t, res)
	assert.ErrorIs(t, err, ErrTaskNotCancellable)

	task, err := taskDAO.GetByID(ctx, "t1")
	require.NoError(t, err)
	assert.Equal(t, string(types.TaskRunning), task.State, "task must stay running so the dispatcher can start rollback")
	s2, err := subtaskDAO.GetByID(ctx, "s2")
	require.NoError(t, err)
	assert.Equal(t, string(types.TaskPending), s2.State)
}
