package sqld

import (
	"context"
	"os"
	"strings"
	"testing"
	"time"

	dbv1 "github.com/caiflower/common-tools/db/v1"
	"github.com/caiflower/dagflow/taskx/dao/model"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// createMySQLTestDB connects to the MySQL named by TASKX_TEST_MYSQL_URL (host:port) and resets the taskx schema.
func createMySQLTestDB(t *testing.T) *dbv1.Client {
	t.Helper()
	url := os.Getenv("TASKX_TEST_MYSQL_URL")
	if url == "" {
		t.Skip("set TASKX_TEST_MYSQL_URL (and optionally TASKX_TEST_MYSQL_USER/PASSWORD/DB) to run MySQL tests")
	}
	envOr := func(key, def string) string {
		if v := os.Getenv(key); v != "" {
			return v
		}
		return def
	}
	client, err := dbv1.NewDBClient(dbv1.Config{
		Dialect:  "mysql",
		Url:      url,
		DbName:   envOr("TASKX_TEST_MYSQL_DB", "taskx"),
		User:     envOr("TASKX_TEST_MYSQL_USER", "root"),
		Password: envOr("TASKX_TEST_MYSQL_PASSWORD", "root"),
	})
	require.NoError(t, err)
	t.Cleanup(client.Close)

	ctx := context.Background()
	for _, table := range []string{"task", "subtask", "task_edge", "task_archive", "subtask_archive", "task_edge_archive"} {
		_, err := client.DB.ExecContext(ctx, "DROP TABLE IF EXISTS `"+table+"`")
		require.NoError(t, err)
	}
	ddl, err := os.ReadFile("ddl/table.sql")
	require.NoError(t, err)
	for _, stmt := range strings.Split(string(ddl), ";") {
		if strings.TrimSpace(stripSQLComments(stmt)) == "" {
			continue
		}
		_, err := client.DB.ExecContext(ctx, stmt)
		require.NoError(t, err)
	}
	return client
}

func stripSQLComments(stmt string) string {
	var b strings.Builder
	for _, line := range strings.Split(stmt, "\n") {
		if !strings.HasPrefix(strings.TrimSpace(line), "--") {
			b.WriteString(line)
			b.WriteByte('\n')
		}
	}
	return b.String()
}

// TestMySQL_CASCancelRollbackGuard verifies the CASCancel NOT EXISTS guard on MySQL, including a concurrent uncommitted subtask failure.
func TestMySQL_CASCancelRollbackGuard(t *testing.T) {
	client := createMySQLTestDB(t)
	ctx := context.Background()
	taskDAO := NewTaskDAOWithClient(client)
	subtaskDAO := NewSubtaskDAOWithClient(client)

	seed := func(t *testing.T, taskID string, sub model.Subtask) {
		t.Helper()
		_, err := taskDAO.Insert(ctx, &model.Task{ID: taskID, TaskName: "demo", State: "running", Status: 1})
		require.NoError(t, err)
		sub.ID, sub.TaskID, sub.TaskName = taskID+"-s1", taskID, "node"
		_, err = subtaskDAO.BatchInsert(ctx, []model.Subtask{sub})
		require.NoError(t, err)
	}

	cases := []struct {
		name     string
		subtask  model.Subtask
		wantRows int64
	}{
		{"running", model.Subtask{State: "running", Rollback: "rollback_pending", Status: 1}, 1},
		{"failed", model.Subtask{State: "failed", Rollback: "rollback_pending", Status: 1}, 0},
		{"rolling_back", model.Subtask{State: "succeeded", Rollback: "rolling_back", Status: 1}, 0},
		{"disabled_failed", model.Subtask{State: "failed", Rollback: "rollback_pending", Status: 0}, 1},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			taskID := "mysql-" + tc.name
			seed(t, taskID, tc.subtask)
			rows, err := taskDAO.CASCancel(ctx, taskID)
			require.NoError(t, err)
			assert.Equal(t, tc.wantRows, rows)
		})
	}

	t.Run("concurrent_uncommitted_failure", func(t *testing.T) {
		const taskID = "mysql-concurrent"
		seed(t, taskID, model.Subtask{State: "running", Rollback: "rollback_pending", Status: 1})

		tx, err := client.DB.BeginTx(ctx, nil)
		require.NoError(t, err)
		_, err = tx.ExecContext(ctx, "UPDATE subtask SET state = 'failed' WHERE id = ?", taskID+"-s1")
		require.NoError(t, err)

		type result struct {
			rows int64
			err  error
		}
		done := make(chan result, 1)
		go func() {
			rows, err := taskDAO.CASCancel(ctx, taskID)
			done <- result{rows, err}
		}()

		var res result
		blocked := false
		select {
		case res = <-done:
		case <-time.After(500 * time.Millisecond):
			blocked = true
			require.NoError(t, tx.Commit())
			res = <-done
		}
		if !blocked {
			require.NoError(t, tx.Commit())
		}
		require.NoError(t, res.err)
		t.Logf("CASCancel blocked on uncommitted subtask write: %v, rows=%d", blocked, res.rows)

		task, err := taskDAO.GetByID(ctx, taskID)
		require.NoError(t, err)
		sub, err := subtaskDAO.GetByID(ctx, taskID+"-s1")
		require.NoError(t, err)
		assert.Equal(t, "failed", sub.State)
		if res.rows == 1 {
			assert.Equal(t, "cancelled", task.State)
		} else {
			assert.Equal(t, "running", task.State)
		}
	})
}
