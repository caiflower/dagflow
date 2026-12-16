package taskx

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	v2 "github.com/caiflower/common-tools/redis/v2"
	"github.com/caiflower/dagflow/taskx/dao"
	"github.com/caiflower/dagflow/taskx/dao/model"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestAsyncLeaseStore_ReportProgressCancelAndExpiry verifies Redis lease registration, Lua progress updates, cancellation flag, and expiry queries.
func TestAsyncLeaseStore_ReportProgressCancelAndExpiry(t *testing.T) {
	mr := miniredis.RunT(t)
	client, err := v2.NewRedisClient(v2.Config{
		Name:  "async-lease-test",
		Addrs: []string{mr.Addr()},
	})
	require.NoError(t, err)
	defer client.Close()

	store := NewAsyncLeaseStore(client, "test_async")
	ctx := context.Background()

	now := time.Now()
	deadline := now.Add(10 * time.Minute)
	leaseExpire := now.Add(30 * time.Second)

	require.NoError(t, store.Register(ctx, "task-1", "sub-1", "tok-abc", 30*time.Second, deadline, leaseExpire))

	// Valid progress report renews lease and stores progress + message.
	res, err := store.ReportProgress(ctx, ProgressReport{
		TaskID:        "task-1",
		SubtaskID:     "sub-1",
		CallbackToken: "tok-abc",
		Progress:      42,
		HasProgress:   true,
		Message:       "encoding batch 2/5",
	})
	require.NoError(t, err)
	assert.False(t, res.Cancelled)

	prog, err := store.GetProgress(ctx, "sub-1")
	require.NoError(t, err)
	require.NotNil(t, prog)
	assert.Equal(t, int32(42), prog.Progress)
	assert.Equal(t, "encoding batch 2/5", prog.Message)
	assert.False(t, prog.HeartbeatAt.IsZero())

	// Wrong token must be rejected.
	_, err = store.ReportProgress(ctx, ProgressReport{
		TaskID:        "task-1",
		SubtaskID:     "sub-1",
		CallbackToken: "tok-wrong",
		Progress:      99,
		HasProgress:   true,
	})
	assert.ErrorIs(t, err, ErrInvalidCallbackToken)

	// MarkCancelled surfaces cancelled=true on the next ReportProgress.
	store.MarkCancelled(ctx, "sub-1")
	res, err = store.ReportProgress(ctx, ProgressReport{
		TaskID:        "task-1",
		SubtaskID:     "sub-1",
		CallbackToken: "tok-abc",
	})
	require.NoError(t, err)
	assert.True(t, res.Cancelled)

	// Not expired at current time; expired once checked past lease window.
	expiredNow, err := store.ListExpired(ctx, now, 10)
	require.NoError(t, err)
	assert.Empty(t, expiredNow)

	expiredLater, err := store.ListExpired(ctx, time.Now().Add(2*time.Minute), 10)
	require.NoError(t, err)
	assert.Equal(t, []string{"task-1|sub-1"}, expiredLater)

	// Delete cleans up both lease ZSet and meta hash.
	store.Delete(ctx, "task-1", "sub-1")
	expiredAfterDel, err := store.ListExpired(ctx, time.Now().Add(2*time.Minute), 10)
	require.NoError(t, err)
	assert.Empty(t, expiredAfterDel)

	progAfterDel, err := store.GetProgress(ctx, "sub-1")
	require.NoError(t, err)
	assert.Nil(t, progAfterDel)
}

type countingSubtaskDAO struct {
	dao.SubtaskDAO
	getByIDCalls atomic.Int64
}

func (c *countingSubtaskDAO) GetByID(_ context.Context, _ string) (*model.Subtask, error) {
	c.getByIDCalls.Add(1)
	return nil, nil
}

// TestReportProgress_ZeroSQLOnHotPathAndTokenMismatch verifies Redis-backed ReportProgress never hits SQL on valid or mismatched-token calls and suppresses repeated NOT_FOUND lookups.
func TestReportProgress_ZeroSQLOnHotPathAndTokenMismatch(t *testing.T) {
	mr := miniredis.RunT(t)
	client, err := v2.NewRedisClient(v2.Config{
		Name:  "async-zero-sql-test",
		Addrs: []string{mr.Addr()},
	})
	require.NoError(t, err)
	defer client.Close()

	prevStore := getAsyncLeaseStore()
	SetAsyncRedisClient(client, "test_zero_sql")
	defer func() {
		asyncLeaseMu.Lock()
		asyncLeaseStore = prevStore
		asyncLeaseMu.Unlock()
	}()

	spyDAO := &countingSubtaskDAO{}
	d := &taskDispatcher{SubtaskDao: spyDAO}
	ctx := context.Background()

	now := time.Now()
	require.NoError(t, getAsyncLeaseStore().Register(ctx, "t-1", "s-1", "tok-good", 60*time.Second, now.Add(10*time.Minute), now.Add(60*time.Second)))

	// 1. Valid progress reports must hit 0 SQL queries.
	for i := 0; i < 5; i++ {
		res, err := d.ReportProgress(ctx, ProgressReport{
			TaskID:        "t-1",
			SubtaskID:     "s-1",
			CallbackToken: "tok-good",
			Progress:      int32(i * 20),
			HasProgress:   true,
		})
		require.NoError(t, err)
		assert.False(t, res.Cancelled)
	}
	assert.Equal(t, int64(0), spyDAO.getByIDCalls.Load())

	// 2. Wrong token on an active subtask must be rejected in Redis with 0 SQL queries.
	for i := 0; i < 5; i++ {
		_, err := d.ReportProgress(ctx, ProgressReport{
			TaskID:        "t-1",
			SubtaskID:     "s-1",
			CallbackToken: "tok-bad",
		})
		assert.ErrorIs(t, err, ErrInvalidCallbackToken)
	}
	assert.Equal(t, int64(0), spyDAO.getByIDCalls.Load())

	// 3. Repeated calls for a missing/finished subtask hit SQL at most once thanks to negative cache.
	for i := 0; i < 5; i++ {
		_, err := d.ReportProgress(ctx, ProgressReport{
			TaskID:        "t-missing",
			SubtaskID:     "s-missing",
			CallbackToken: "tok-stale",
		})
		assert.Error(t, err)
	}
	assert.Equal(t, int64(1), spyDAO.getByIDCalls.Load())
}

// TestAsyncLeaseStore_TaskIDValidationAndMalformedPurge verifies empty TaskID uses authoritative taskId, mismatched TaskID is rejected, and malformed ZSet members are purged.
func TestAsyncLeaseStore_TaskIDValidationAndMalformedPurge(t *testing.T) {
	mr := miniredis.RunT(t)
	client, err := v2.NewRedisClient(v2.Config{
		Name:  "async-taskid-test",
		Addrs: []string{mr.Addr()},
	})
	require.NoError(t, err)
	defer client.Close()

	store := NewAsyncLeaseStore(client, "test_taskid")
	ctx := context.Background()
	now := time.Now()

	require.NoError(t, store.Register(ctx, "task-real", "sub-1", "tok-1", 60*time.Second, now.Add(10*time.Minute), now.Add(1*time.Second)))

	// Empty TaskID must still renew the authoritative "task-real|sub-1" member without polluting ZSet.
	res, err := store.ReportProgress(ctx, ProgressReport{
		TaskID:        "",
		SubtaskID:     "sub-1",
		CallbackToken: "tok-1",
		Progress:      150, // clamped to 100
		HasProgress:   true,
	})
	require.NoError(t, err)
	assert.False(t, res.Cancelled)

	// Verify progress was clamped to 100 via GetProgressBatch.
	batch, err := store.GetProgressBatch(ctx, []string{"sub-1", "sub-nonexistent"})
	require.NoError(t, err)
	require.Contains(t, batch, "sub-1")
	assert.Equal(t, int32(100), batch["sub-1"].Progress)

	// Mismatched TaskID must be rejected.
	_, err = store.ReportProgress(ctx, ProgressReport{
		TaskID:        "task-wrong",
		SubtaskID:     "sub-1",
		CallbackToken: "tok-1",
	})
	assert.ErrorIs(t, err, ErrSubtaskNotFound)

	// Inject a malformed member at score 0 and verify SweepExpiredLeases purges it.
	require.NoError(t, client.Cmd().ZAdd(ctx, store.leaseKey(), redis.Z{Score: 0, Member: "|corrupt"}).Err())
	prevStore := getAsyncLeaseStore()
	asyncLeaseMu.Lock()
	asyncLeaseStore = store
	asyncLeaseMu.Unlock()
	defer func() {
		asyncLeaseMu.Lock()
		asyncLeaseStore = prevStore
		asyncLeaseMu.Unlock()
	}()

	d := &taskDispatcher{SubtaskDao: &countingSubtaskDAO{}}
	_, err = d.SweepExpiredLeases(ctx)
	require.NoError(t, err)

	expired, err := store.ListExpired(ctx, now, 10)
	require.NoError(t, err)
	assert.Empty(t, expired)
}
