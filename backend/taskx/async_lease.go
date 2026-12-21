package taskx

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/caiflower/common-tools/pkg/logger"
	"github.com/caiflower/common-tools/pkg/tools"
	v2 "github.com/caiflower/common-tools/redis/v2"
	"github.com/caiflower/dagflow/pkg/metrics"
	"github.com/caiflower/dagflow/taskx/dao/model"
	"github.com/caiflower/dagflow/taskx/dao/redisd"
	"github.com/caiflower/dagflow/taskx/types"
	"github.com/redis/go-redis/v9"
)

const (
	defaultAsyncHeartbeatTimeout = 120 * time.Second
	defaultAsyncTotalTimeout     = 30 * time.Minute
	asyncMetaTTLBuffer           = 10 * time.Minute
	asyncSweepBatchLimit         = 100
	asyncMissCacheTTL            = 30 * time.Second
	asyncMissCacheMaxEntries     = 4096

	// MaxProgressBatchSize caps the number of items accepted in a single ReportProgressBatch call.
	MaxProgressBatchSize = 500
)

var (
	// ErrSubtaskNotFound indicates the target subtask does not exist.
	ErrSubtaskNotFound = errors.New("subtask not found")
	// ErrInvalidCallbackToken indicates the callback token does not match the active waiting attempt.
	ErrInvalidCallbackToken = errors.New("invalid or expired callback token")
	// ErrInvalidResultState indicates the reported terminal state is neither succeeded nor failed.
	ErrInvalidResultState = errors.New("invalid async result state: must be succeeded or failed")
	// ErrBatchTooLarge indicates ReportProgressBatch exceeded MaxProgressBatchSize.
	ErrBatchTooLarge = errors.New("progress batch size exceeds maximum allowed")

	errAsyncMetaNotFound = errors.New("async meta key not found in redis")
)

// ProgressReport represents an in-flight progress and lease-renewal report from a client.
type ProgressReport struct {
	TaskID        string
	SubtaskID     string
	CallbackToken string
	Progress      int32
	HasProgress   bool
	Message       string
}

// ProgressResult is returned to the client after processing a progress report.
type ProgressResult struct {
	Cancelled bool
}

// AsyncResultReport represents a terminal result callback from an async subtask client.
type AsyncResultReport struct {
	TaskID        string
	SubtaskID     string
	CallbackToken string
	State         string // "succeeded" or "failed"
	Output        string
	Error         string
}

// SubtaskProgress holds the latest ephemeral progress cached in Redis for a waiting subtask.
type SubtaskProgress struct {
	Progress    int32
	Message     string
	HeartbeatAt time.Time
}

// Single-key Lua script (Redis Cluster safe, no CROSSSLOT) that validates token,
// updates ephemeral progress/heartbeat metadata, and returns next lease expiration timestamp + authoritative taskId.
const scriptAsyncReportProgress = `
local metaKey = KEYS[1]
local token = ARGV[1]
local nowUnix = tonumber(ARGV[2])
local hasProgress = ARGV[3] == '1'
local progress = ARGV[4]
local message = ARGV[5]

if redis.call('EXISTS', metaKey) == 0 then
	return {'NOT_FOUND', '0', '0', ''}
end

local curToken = redis.call('HGET', metaKey, 'token')
if not curToken or curToken ~= token then
	return {'TOKEN_MISMATCH', '0', '0', ''}
end

local taskId = redis.call('HGET', metaKey, 'taskId') or ''
local cancelled = redis.call('HGET', metaKey, 'cancelled') or '0'
local hbSec = tonumber(redis.call('HGET', metaKey, 'heartbeatTimeoutSec')) or 120
local deadline = tonumber(redis.call('HGET', metaKey, 'deadlineUnix')) or (nowUnix + hbSec)
local nextExpire = nowUnix + hbSec
if nextExpire > deadline then
	nextExpire = deadline
end

redis.call('HSET', metaKey, 'heartbeatAt', nowUnix)
if hasProgress then
	redis.call('HSET', metaKey, 'progress', progress)
end
if message ~= '' then
	redis.call('HSET', metaKey, 'message', message)
end
return {'OK', cancelled, tostring(nextExpire), taskId}
`

// AsyncLeaseStore manages high-frequency async subtask leases and progress in Redis without hitting SQL.
type AsyncLeaseStore struct {
	client    v2.RedisClient
	prefix    string
	script    *redis.Script
	missMu    sync.Mutex
	missCache map[string]time.Time
}

// NewAsyncLeaseStore creates a Redis-backed AsyncLeaseStore.
func NewAsyncLeaseStore(client v2.RedisClient, prefix string) *AsyncLeaseStore {
	if client == nil {
		return nil
	}
	if prefix == "" {
		prefix = redisd.DefaultKeyPrefix
	}
	return &AsyncLeaseStore{
		client:    client,
		prefix:    prefix,
		script:    redis.NewScript(scriptAsyncReportProgress),
		missCache: make(map[string]time.Time),
	}
}

func (s *AsyncLeaseStore) isNegativeCached(subtaskID, token string) bool {
	key := subtaskID + ":" + token
	now := time.Now()
	s.missMu.Lock()
	defer s.missMu.Unlock()
	exp, ok := s.missCache[key]
	if !ok {
		return false
	}
	if now.After(exp) {
		delete(s.missCache, key)
		return false
	}
	return true
}

func (s *AsyncLeaseStore) recordNegativeCache(subtaskID, token string) {
	key := subtaskID + ":" + token
	now := time.Now()
	s.missMu.Lock()
	defer s.missMu.Unlock()
	if len(s.missCache) >= asyncMissCacheMaxEntries {
		for k, exp := range s.missCache {
			if now.After(exp) {
				delete(s.missCache, k)
			}
		}
		if len(s.missCache) >= asyncMissCacheMaxEntries {
			// Bounded cap: skip inserting when full of non-expired entries to prevent unbounded growth.
			return
		}
	}
	s.missCache[key] = now.Add(asyncMissCacheTTL)
}

func (s *AsyncLeaseStore) clearNegativeCache(subtaskID string) {
	prefix := subtaskID + ":"
	s.missMu.Lock()
	defer s.missMu.Unlock()
	for k := range s.missCache {
		if strings.HasPrefix(k, prefix) {
			delete(s.missCache, k)
		}
	}
}

func (s *AsyncLeaseStore) leaseKey() string {
	return fmt.Sprintf("%s:async:lease", s.prefix)
}

func (s *AsyncLeaseStore) metaKey(subtaskID string) string {
	return fmt.Sprintf("%s:async:meta:{%s}", s.prefix, subtaskID)
}

func leaseMember(taskID, subtaskID string) string {
	return taskID + "|" + subtaskID
}

func parseLeaseMember(member string) (taskID, subtaskID string, ok bool) {
	idx := strings.IndexByte(member, '|')
	if idx <= 0 || idx >= len(member)-1 {
		return "", "", false
	}
	return member[:idx], member[idx+1:], true
}

// Register creates or updates a waiting subtask's lease entry and metadata in Redis.
func (s *AsyncLeaseStore) Register(ctx context.Context, taskID, subtaskID, token string, heartbeatTimeout time.Duration, deadline, leaseExpireAt time.Time) error {
	if s == nil || s.client == nil {
		return nil
	}
	cmd := s.client.Cmd()
	hbSec := int64(heartbeatTimeout.Seconds())
	if hbSec <= 0 {
		hbSec = int64(defaultAsyncHeartbeatTimeout.Seconds())
	}
	now := time.Now()
	metaTTL := time.Until(deadline) + asyncMetaTTLBuffer
	if metaTTL < asyncMetaTTLBuffer {
		metaTTL = asyncMetaTTLBuffer
	}

	mKey := s.metaKey(subtaskID)
	if err := cmd.HSet(ctx, mKey,
		"taskId", taskID,
		"token", token,
		"heartbeatTimeoutSec", hbSec,
		"deadlineUnix", deadline.Unix(),
		"heartbeatAt", now.Unix(),
		"progress", 0,
		"message", "",
		"cancelled", 0,
	).Err(); err != nil {
		return err
	}
	_ = cmd.Expire(ctx, mKey, metaTTL).Err()
	s.clearNegativeCache(subtaskID)

	return cmd.ZAdd(ctx, s.leaseKey(), redis.Z{
		Score:  float64(leaseExpireAt.Unix()),
		Member: leaseMember(taskID, subtaskID),
	}).Err()
}

// ReportProgress validates token, renews the lease in Redis ZSet, and records progress without SQL writes.
func (s *AsyncLeaseStore) ReportProgress(ctx context.Context, req ProgressReport) (*ProgressResult, error) {
	if s == nil || s.client == nil {
		return nil, errAsyncMetaNotFound
	}
	hasProg := "0"
	prog := req.Progress
	if req.HasProgress {
		hasProg = "1"
		if prog < 0 {
			prog = 0
		} else if prog > 100 {
			prog = 100
		}
	}
	raw, err := s.script.Run(ctx, s.client.GetRedis(),
		[]string{s.metaKey(req.SubtaskID)},
		req.CallbackToken,
		time.Now().Unix(),
		hasProg,
		prog,
		req.Message,
	).Result()
	if err != nil {
		return nil, err
	}
	arr, ok := raw.([]interface{})
	if !ok || len(arr) < 4 {
		return nil, fmt.Errorf("unexpected async progress script reply: %v", raw)
	}
	status := fmt.Sprint(arr[0])
	switch status {
	case "NOT_FOUND":
		return nil, errAsyncMetaNotFound
	case "TOKEN_MISMATCH":
		return nil, ErrInvalidCallbackToken
	case "OK":
		storedTaskID := fmt.Sprint(arr[3])
		if req.TaskID != "" && storedTaskID != "" && req.TaskID != storedTaskID {
			return nil, ErrSubtaskNotFound
		}
		targetTaskID := storedTaskID
		if targetTaskID == "" {
			targetTaskID = req.TaskID
		}
		nextExpire, err := strconv.ParseInt(fmt.Sprint(arr[2]), 10, 64)
		if err == nil && nextExpire > 0 && targetTaskID != "" {
			if zErr := s.client.Cmd().ZAdd(ctx, s.leaseKey(), redis.Z{
				Score:  float64(nextExpire),
				Member: leaseMember(targetTaskID, req.SubtaskID),
			}).Err(); zErr != nil {
				return nil, zErr
			}
		}
		return &ProgressResult{Cancelled: fmt.Sprint(arr[1]) == "1"}, nil
	default:
		return nil, fmt.Errorf("unexpected async progress script status: %s", status)
	}
}

// RemoveMember removes a raw member from the lease ZSet (used to purge malformed entries).
func (s *AsyncLeaseStore) RemoveMember(ctx context.Context, member string) {
	if s == nil || s.client == nil {
		return
	}
	_ = s.client.Cmd().ZRem(ctx, s.leaseKey(), member).Err()
}

// IsStillExpired re-checks ZSCORE <= now right before expiring a subtask to avoid racing with a concurrent renewal.
func (s *AsyncLeaseStore) IsStillExpired(ctx context.Context, member string, now time.Time) bool {
	if s == nil || s.client == nil {
		return true
	}
	score, err := s.client.Cmd().ZScore(ctx, s.leaseKey(), member).Result()
	if err != nil {
		return false
	}
	return int64(score) <= now.Unix()
}

// GetProgressBatch fetches ephemeral progress for multiple waiting subtasks in a single Redis pipeline.
func (s *AsyncLeaseStore) GetProgressBatch(ctx context.Context, subtaskIDs []string) (map[string]*SubtaskProgress, error) {
	if s == nil || s.client == nil || len(subtaskIDs) == 0 {
		return nil, nil
	}
	pipe := s.client.Cmd().Pipeline()
	cmds := make([]*redis.SliceCmd, len(subtaskIDs))
	for i, id := range subtaskIDs {
		cmds[i] = pipe.HMGet(ctx, s.metaKey(id), "progress", "message", "heartbeatAt")
	}
	_, err := pipe.Exec(ctx)
	if err != nil && !errors.Is(err, redis.Nil) {
		return nil, err
	}
	out := make(map[string]*SubtaskProgress, len(subtaskIDs))
	for i, id := range subtaskIDs {
		vals, cmdErr := cmds[i].Result()
		if cmdErr != nil {
			continue
		}
		if p := decodeProgress(vals); p != nil {
			out[id] = p
		}
	}
	return out, nil
}

// Delete removes the lease ZSet member and metadata hash for a completed or expired subtask.
func (s *AsyncLeaseStore) Delete(ctx context.Context, taskID, subtaskID string) {
	if s == nil || s.client == nil {
		return
	}
	cmd := s.client.Cmd()
	_ = cmd.ZRem(ctx, s.leaseKey(), leaseMember(taskID, subtaskID)).Err()
	_ = cmd.Del(ctx, s.metaKey(subtaskID)).Err()
}

// MarkCancelled flags an active async subtask as cancelled so the next ReportProgress notifies the client.
func (s *AsyncLeaseStore) MarkCancelled(ctx context.Context, subtaskID string) {
	if s == nil || s.client == nil {
		return
	}
	mKey := s.metaKey(subtaskID)
	exists, err := s.client.Cmd().Exists(ctx, mKey).Result()
	if err == nil && exists > 0 {
		_ = s.client.Cmd().HSet(ctx, mKey, "cancelled", 1).Err()
	}
}

// GetProgress fetches the latest ephemeral progress for a waiting subtask from Redis.
func (s *AsyncLeaseStore) GetProgress(ctx context.Context, subtaskID string) (*SubtaskProgress, error) {
	if s == nil || s.client == nil {
		return nil, nil
	}
	vals, err := s.client.Cmd().HMGet(ctx, s.metaKey(subtaskID), "progress", "message", "heartbeatAt").Result()
	if err != nil {
		return nil, err
	}
	return decodeProgress(vals), nil
}

// decodeProgress parses an HMGET [progress, message, heartbeatAt] reply, returning nil when all fields are absent.
func decodeProgress(vals []interface{}) *SubtaskProgress {
	if len(vals) < 3 || (vals[0] == nil && vals[1] == nil && vals[2] == nil) {
		return nil
	}
	res := &SubtaskProgress{}
	if vals[0] != nil {
		if p, err := strconv.ParseInt(fmt.Sprint(vals[0]), 10, 32); err == nil {
			res.Progress = int32(p)
		}
	}
	if vals[1] != nil {
		res.Message = fmt.Sprint(vals[1])
	}
	if vals[2] != nil {
		if ts, err := strconv.ParseInt(fmt.Sprint(vals[2]), 10, 64); err == nil && ts > 0 {
			res.HeartbeatAt = time.Unix(ts, 0)
		}
	}
	return res
}

// ListExpired returns up to limit lease members whose expiration timestamp is <= now.
func (s *AsyncLeaseStore) ListExpired(ctx context.Context, now time.Time, limit int64) ([]string, error) {
	if s == nil || s.client == nil {
		return nil, nil
	}
	return s.client.Cmd().ZRangeByScore(ctx, s.leaseKey(), &redis.ZRangeBy{
		Min:    "-inf",
		Max:    strconv.FormatInt(now.Unix(), 10),
		Offset: 0,
		Count:  limit,
	}).Result()
}

var (
	asyncLeaseMu    sync.RWMutex
	asyncLeaseStore *AsyncLeaseStore
)

// SetAsyncRedisClient configures the Redis client used for async subtask lease and progress tracking.
func SetAsyncRedisClient(client v2.RedisClient, prefix string) {
	asyncLeaseMu.Lock()
	defer asyncLeaseMu.Unlock()
	asyncLeaseStore = NewAsyncLeaseStore(client, prefix)
}

func getAsyncLeaseStore() *AsyncLeaseStore {
	asyncLeaseMu.RLock()
	defer asyncLeaseMu.RUnlock()
	return asyncLeaseStore
}

func generateCallbackToken() string {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return fmt.Sprintf("tok_%d", time.Now().UnixNano())
	}
	return "tok_" + hex.EncodeToString(b[:])
}

func computeAsyncDeadlines(now time.Time, heartbeatTimeout, totalTimeout time.Duration) (deadline, leaseExpireAt time.Time) {
	if heartbeatTimeout <= 0 {
		heartbeatTimeout = defaultAsyncHeartbeatTimeout
	}
	if totalTimeout <= 0 {
		totalTimeout = defaultAsyncTotalTimeout
	}
	deadline = now.Add(totalTimeout)
	leaseExpireAt = now.Add(heartbeatTimeout)
	if leaseExpireAt.After(deadline) {
		leaseExpireAt = deadline
	}
	return deadline, leaseExpireAt
}

// ReportProgress renews an async subtask's lease and records progress without writing to SQL when Redis is available.
func (t *taskDispatcher) ReportProgress(ctx context.Context, req ProgressReport) (*ProgressResult, error) {
	if req.SubtaskID == "" || req.CallbackToken == "" {
		return nil, ErrInvalidCallbackToken
	}

	if store := getAsyncLeaseStore(); store != nil {
		res, err := store.ReportProgress(ctx, req)
		if err == nil {
			return res, nil
		}
		// Token mismatch on an existing Redis meta key is rejected immediately with zero SQL queries.
		if errors.Is(err, ErrInvalidCallbackToken) {
			return nil, ErrInvalidCallbackToken
		}
		if errors.Is(err, errAsyncMetaNotFound) {
			// Guard against repeated SQL lookups for finished or unknown subtasks.
			if store.isNegativeCached(req.SubtaskID, req.CallbackToken) {
				return nil, ErrInvalidCallbackToken
			}
			// One-time recovery from persistent store in case Redis restarted and lost ephemeral keys.
			sub, dbErr := t.SubtaskDao.GetByID(ctx, req.SubtaskID)
			if dbErr != nil {
				return nil, dbErr
			}
			if sub == nil {
				store.recordNegativeCache(req.SubtaskID, req.CallbackToken)
				return nil, ErrSubtaskNotFound
			}
			if req.TaskID != "" && sub.TaskID != req.TaskID {
				return nil, ErrSubtaskNotFound
			}
			if sub.State == string(types.TaskCancelled) {
				if sub.CallbackToken != "" && sub.CallbackToken != req.CallbackToken {
					store.recordNegativeCache(req.SubtaskID, req.CallbackToken)
					return nil, ErrInvalidCallbackToken
				}
				return &ProgressResult{Cancelled: true}, nil
			}
			isActive := sub.State == string(types.TaskWaiting) || sub.State == string(types.TaskRunning)
			if !isActive || sub.CallbackToken != req.CallbackToken {
				store.recordNegativeCache(req.SubtaskID, req.CallbackToken)
				return nil, ErrInvalidCallbackToken
			}
			hbTimeout, totalTimeout := resolveAsyncTimeouts(sub)
			now := time.Now()
			baseStart := sub.LastRunTime.Time()
			if baseStart.IsZero() {
				baseStart = now
			}
			deadline := baseStart.Add(totalTimeout)
			leaseExpireAt := now.Add(hbTimeout)
			if leaseExpireAt.After(deadline) {
				leaseExpireAt = deadline
			}
			if regErr := store.Register(ctx, sub.TaskID, sub.ID, sub.CallbackToken, hbTimeout, deadline, leaseExpireAt); regErr != nil {
				logger.Warnf("[ReportProgress] redis lease recovery register failed for %s: %v", req.SubtaskID, regErr)
				return &ProgressResult{Cancelled: false}, nil
			}
			req.TaskID = sub.TaskID
			return store.ReportProgress(ctx, req)
		}
		logger.Warnf("[ReportProgress] redis lease update failed for %s (falling back to DAO): %v", req.SubtaskID, err)
	}

	// SQL-only fallback when Redis lease store is not configured or unavailable (zero SQL writes).
	sub, err := t.SubtaskDao.GetByID(ctx, req.SubtaskID)
	if err != nil {
		return nil, err
	}
	if sub == nil {
		return nil, ErrSubtaskNotFound
	}
	if req.TaskID != "" && sub.TaskID != req.TaskID {
		return nil, ErrSubtaskNotFound
	}
	if sub.State == string(types.TaskCancelled) {
		if sub.CallbackToken != "" && sub.CallbackToken != req.CallbackToken {
			return nil, ErrInvalidCallbackToken
		}
		return &ProgressResult{Cancelled: true}, nil
	}
	isActive := sub.State == string(types.TaskWaiting) || sub.State == string(types.TaskRunning)
	if !isActive || sub.CallbackToken != req.CallbackToken {
		return nil, ErrInvalidCallbackToken
	}
	return &ProgressResult{Cancelled: false}, nil
}

// ReportProgressBatch processes a batch of progress reports in a single call.
func (t *taskDispatcher) ReportProgressBatch(ctx context.Context, reports []ProgressReport) ([]*ProgressResult, []error) {
	if len(reports) > MaxProgressBatchSize {
		return nil, []error{ErrBatchTooLarge}
	}
	results := make([]*ProgressResult, len(reports))
	errs := make([]error, len(reports))
	for i, r := range reports {
		results[i], errs[i] = t.ReportProgress(ctx, r)
	}
	return results, errs
}

// ReportResult atomically converges a waiting async subtask to succeeded or failed and wakes the scheduler.
func (t *taskDispatcher) ReportResult(ctx context.Context, req AsyncResultReport) error {
	if req.SubtaskID == "" || req.CallbackToken == "" {
		return ErrInvalidCallbackToken
	}
	if req.State != string(types.TaskSucceeded) && req.State != string(types.TaskFailed) {
		return ErrInvalidResultState
	}

	sub, err := t.SubtaskDao.GetByID(ctx, req.SubtaskID)
	if err != nil {
		return err
	}
	if sub == nil {
		return ErrSubtaskNotFound
	}
	if req.TaskID != "" && sub.TaskID != req.TaskID {
		return ErrSubtaskNotFound
	}

	// Ignore late async results for cancelled subtasks without overwriting cancelled state.
	if sub.State == string(types.TaskCancelled) {
		if sub.CallbackToken != "" && sub.CallbackToken != req.CallbackToken {
			return ErrInvalidCallbackToken
		}
		getAsyncLeaseStore().Delete(ctx, sub.TaskID, sub.ID)
		return nil
	}
	// Idempotent ack if already converged to the same terminal state.
	if isFinished(sub.State) && sub.State == req.State && sub.CallbackToken == "" {
		return nil
	}
	isActive := sub.State == string(types.TaskWaiting) || sub.State == string(types.TaskRunning)
	if !isActive || sub.CallbackToken != req.CallbackToken {
		return ErrInvalidCallbackToken
	}

	resolveTaskName := func() string {
		if parentTask, terr := t.TaskDao.GetByID(ctx, sub.TaskID); terr == nil && parentTask != nil && parentTask.TaskName != "" {
			return parentTask.TaskName
		}
		return "unknown"
	}

	out := &Output{}
	_ = tools.Unmarshal([]byte(sub.Output), out)
	if req.State == string(types.TaskFailed) {
		if sub.Retry > 0 {
			rows, err := t.SubtaskDao.CASRetryAsync(ctx, sub.ID, req.CallbackToken, tools.ToJson(out), sub.Retry-1)
			if err != nil {
				return err
			}
			if rows == 0 {
				return ErrInvalidCallbackToken
			}
			if sub.State == string(types.TaskWaiting) {
				metrics.Default().AddSubtaskConcurrency(resolveTaskName(), sub.TaskName, "waiting", -1)
			}
			getAsyncLeaseStore().Delete(ctx, sub.TaskID, sub.ID)
			t.notifyOwnerHandleTaskImmediately(ctx, sub.TaskID)
			return nil
		}
		if req.Error != "" {
			out.Err = req.Error
		} else {
			out.Err = "async subtask reported failure"
		}
	} else {
		out.Output = req.Output
	}

	rows, err := t.SubtaskDao.CASCompleteAsync(ctx, sub.ID, req.CallbackToken, tools.ToJson(out), req.State)
	if err != nil {
		return err
	}
	if rows == 0 {
		return ErrInvalidCallbackToken
	}

	taskName := resolveTaskName()
	if sub.State == string(types.TaskWaiting) {
		metrics.Default().AddSubtaskConcurrency(taskName, sub.TaskName, "waiting", -1)
	}
	protoName := "unknown"
	if p := getProvider(taskName, sub.TaskName); p != nil && p.Protocol() != "" {
		protoName = string(p.Protocol())
	}
	startAt := sub.StartTime.Time()
	if startAt.IsZero() {
		startAt = sub.LastRunTime.Time()
	}
	if !startAt.IsZero() {
		metrics.Default().ObserveSubtaskExec(taskName, sub.TaskName, protoName, "async_wait", req.State, time.Since(startAt))
	}

	getAsyncLeaseStore().Delete(ctx, sub.TaskID, sub.ID)
	t.notifyOwnerHandleTaskImmediately(ctx, sub.TaskID)
	return nil
}

// SweepExpiredLeases checks the Redis lease ZSet for expired waiting subtasks and fails/retries them.
func (t *taskDispatcher) SweepExpiredLeases(ctx context.Context) (int, error) {
	store := getAsyncLeaseStore()
	if store == nil {
		return 0, nil
	}
	now := time.Now()
	members, err := store.ListExpired(ctx, now, asyncSweepBatchLimit)
	if err != nil {
		return 0, err
	}
	expired := 0
	for _, m := range members {
		taskID, subtaskID, ok := parseLeaseMember(m)
		if !ok {
			// Purge malformed members immediately so they can never block the ZSet head.
			store.RemoveMember(ctx, m)
			continue
		}
		sub, err := t.SubtaskDao.GetByID(ctx, subtaskID)
		if err != nil {
			logger.Warnf("[SweepExpiredLeases] load subtask %s failed: %v", subtaskID, err)
			continue
		}
		if sub == nil || sub.State != string(types.TaskWaiting) {
			store.Delete(ctx, taskID, subtaskID)
			continue
		}
		// Re-check ZSCORE right before expiring to avoid killing a subtask that just renewed concurrently.
		if !store.IsStillExpired(ctx, m, time.Now()) {
			continue
		}
		if err := t.expireWaitingSubtask(ctx, sub); err != nil {
			logger.Warnf("[SweepExpiredLeases] expire subtask %s failed: %v", subtaskID, err)
			continue
		}
		expired++
	}
	return expired, nil
}

func (t *taskDispatcher) expireWaitingSubtask(ctx context.Context, sub *model.Subtask) error {
	if sub == nil || sub.State != string(types.TaskWaiting) {
		return nil
	}
	err := t.ReportResult(ctx, AsyncResultReport{
		TaskID:        sub.TaskID,
		SubtaskID:     sub.ID,
		CallbackToken: sub.CallbackToken,
		State:         string(types.TaskFailed),
		Error:         "async subtask lease expired (heartbeat or total timeout)",
	})
	if errors.Is(err, ErrInvalidCallbackToken) {
		// Already renewed or completed concurrently.
		return nil
	}
	return err
}

func resolveAsyncTimeouts(sub *model.Subtask) (heartbeatTimeout, totalTimeout time.Duration) {
	heartbeatTimeout = defaultAsyncHeartbeatTimeout
	totalTimeout = defaultAsyncTotalTimeout
	if sub == nil {
		return heartbeatTimeout, totalTimeout
	}
	if sub.Timeout > 0 {
		totalTimeout = time.Duration(sub.Timeout) * time.Second
	}
	if sub.Settings != "" {
		var settings SubtaskSettings
		if err := tools.Unmarshal([]byte(sub.Settings), &settings); err == nil && settings.ProtocolConfig != nil {
			if v, ok := settings.ProtocolConfig["heartbeatTimeout"].(float64); ok && v > 0 {
				heartbeatTimeout = time.Duration(v) * time.Second
			}
			if v, ok := settings.ProtocolConfig["taskTimeout"].(float64); ok && v > 0 {
				totalTimeout = time.Duration(v) * time.Second
			}
		}
	}
	return heartbeatTimeout, totalTimeout
}

// ReportProgress delegates to SingletonTaskDispatcher.ReportProgress.
func ReportProgress(ctx context.Context, req ProgressReport) (*ProgressResult, error) {
	return SingletonTaskDispatcher.ReportProgress(ctx, req)
}

// ReportProgressBatch delegates to SingletonTaskDispatcher.ReportProgressBatch.
func ReportProgressBatch(ctx context.Context, reports []ProgressReport) ([]*ProgressResult, []error) {
	return SingletonTaskDispatcher.ReportProgressBatch(ctx, reports)
}

// ReportResult delegates to SingletonTaskDispatcher.ReportResult.
func ReportResult(ctx context.Context, req AsyncResultReport) error {
	return SingletonTaskDispatcher.ReportResult(ctx, req)
}

// GetSubtaskProgress fetches the latest Redis progress for a waiting subtask.
func GetSubtaskProgress(ctx context.Context, subtaskID string) (*SubtaskProgress, error) {
	return getAsyncLeaseStore().GetProgress(ctx, subtaskID)
}

// GetSubtaskProgressBatch fetches the latest Redis progress for multiple waiting subtasks in one pipeline.
func GetSubtaskProgressBatch(ctx context.Context, subtaskIDs []string) (map[string]*SubtaskProgress, error) {
	return getAsyncLeaseStore().GetProgressBatch(ctx, subtaskIDs)
}
