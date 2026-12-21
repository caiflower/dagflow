package service

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/caiflower/common-tools/web/common/e"
	"github.com/caiflower/dagflow/internal/auth"
	"github.com/caiflower/dagflow/internal/dao"
	"github.com/caiflower/dagflow/internal/dao/model"

	"github.com/caiflower/common-tools/pkg/basic"
	"github.com/caiflower/common-tools/pkg/bean"
	"github.com/caiflower/common-tools/pkg/logger"
	"github.com/caiflower/common-tools/pkg/tools"
	v2 "github.com/caiflower/common-tools/redis/v2"

	"github.com/caiflower/dagflow/internal/converter"
	"github.com/caiflower/dagflow/internal/provider"
	"github.com/caiflower/dagflow/taskx"
	taskxModel "github.com/caiflower/dagflow/taskx/dao/model"
	t "github.com/caiflower/dagflow/taskx/types"
)

const (
	defaultIdempotencyTTL          = 30 * time.Second
	defaultIdempotencyRedisKeyPref = "dagflow:submit:idem:"
	insertRecordMaxAttempts        = 3
	releaseLockLuaScript           = `if redis.call("get", KEYS[1]) == ARGV[1] then return redis.call("del", KEYS[1]) else return 0 end`
)

var (
	execRedisMu          sync.RWMutex
	execRedisClient      v2.RedisClient
	execIdempotencyPref  = defaultIdempotencyRedisKeyPref
)

// SetExecutionRedisClient configures the shared Redis client used for submission idempotency locks.
func SetExecutionRedisClient(c v2.RedisClient) {
	execRedisMu.Lock()
	execRedisClient = c
	execRedisMu.Unlock()
}

// SetExecutionIdempotencyKeyPrefix configures the Redis key prefix used for submission idempotency locks.
func SetExecutionIdempotencyKeyPrefix(prefix string) {
	p := strings.Trim(prefix, ":")
	execRedisMu.Lock()
	if p == "" {
		execIdempotencyPref = defaultIdempotencyRedisKeyPref
	} else {
		execIdempotencyPref = p + ":"
	}
	execRedisMu.Unlock()
}

func getExecutionRedisClient() v2.RedisClient {
	execRedisMu.RLock()
	c := execRedisClient
	execRedisMu.RUnlock()
	return c
}

func getExecutionIdempotencyKeyPrefix() string {
	execRedisMu.RLock()
	p := execIdempotencyPref
	execRedisMu.RUnlock()
	return p
}

// Execution represents an execution record and its live node statuses.
type Execution struct {
	ID        string       `json:"id"`
	GroupID   string       `json:"groupID,omitempty"`
	FlowID    string       `json:"flowID"`
	FlowName  string       `json:"flowName"`
	State     string       `json:"state"` // pending, running, succeeded, failed, archived
	StartTime basic.Time   `json:"startTime"`
	EndTime   basic.Time   `json:"endTime"`
	Nodes     []NodeStatus `json:"nodes"`
	TaskID    string       `json:"taskID"`   // taskx Task ID
	Progress  int32        `json:"progress"` // overall progress 0-100
}

// NodeStatus 节点执行状态
type NodeStatus struct {
	ID              string  `json:"id"`
	Name            string  `json:"name"`
	State           string  `json:"state"`
	Input           string  `json:"input"`
	Output          string  `json:"output"`
	StartTime       string  `json:"startTime"`
	EndTime         string  `json:"endTime"`
	DurationMs      int64   `json:"durationMs"`
	NodeType        string  `json:"nodeType"` // task, branch, start, end
	Protocol        string  `json:"protocol"` // http, grpc, remoteFunc
	Progress        int32   `json:"progress,omitempty"`
	ProgressMessage string  `json:"progressMessage,omitempty"`
	ProgressWeight  float64 `json:"progressWeight,omitempty"` // percent of overall progress this node occupies
}

// ExecutionService 执行管理服务
type ExecutionService struct {
	FlowDAO            *dao.FlowDAO            `autowired:""`
	ExecutionRecordDAO *dao.ExecutionRecordDAO `autowired:""`
	TaskQuery          t.TaskQueryService      `autowired:""`
	statusFlight       singleFlight[*Execution]
}

// RunFlowReq 执行 Flow 请求
type RunFlowReq struct {
	FlowID         string            `json:"flowId" verf:"required"`
	NodeInputs     map[string]string `json:"nodeInputs"` // nodeName → JSON input
	ExecutionID    string            `json:"executionId,omitempty"`
	IdempotencyKey string            `json:"idempotencyKey,omitempty"`
	Urgent         *bool             `json:"urgent,omitempty"`
	IdempotencyTTL time.Duration     `json:"-"`
}

// Run triggers a flow execution after enforcing group access control and idempotency checks.
func (s *ExecutionService) Run(ctx context.Context, req *RunFlowReq) (*Execution, error) {
	if req == nil {
		return nil, e.NewApiError(e.InvalidArgument, "run request is nil", nil)
	}

	flow, err := s.FlowDAO.GetByID(ctx, req.FlowID)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, e.NewApiError(e.NotFound, fmt.Sprintf("flow %s not found", req.FlowID), err)
		}
		return nil, e.NewApiError(e.Internal, fmt.Sprintf("failed to load flow %s", req.FlowID), err)
	}
	if flow == nil || flow.ID == "" || flow.Name == "" {
		return nil, e.NewApiError(e.NotFound, fmt.Sprintf("flow %s not found", req.FlowID), nil)
	}
	if flow.Status == 0 {
		return nil, e.NewApiError(e.InvalidArgument, fmt.Sprintf("flow %s is disabled", req.FlowID), nil)
	}
	if !auth.PrincipalFromContext(ctx).CanAccessGroup(flow.GroupID) {
		return nil, e.NewApiError(e.Forbidden, fmt.Sprintf("access denied to flow %s", req.FlowID), nil)
	}
	flowGroupID := flow.GroupID
	if flowGroupID == "" {
		flowGroupID = model.DefaultGroupID
	}

	execID := strings.TrimSpace(req.ExecutionID)
	idemKey := strings.TrimSpace(req.IdempotencyKey)

	if existing, err := s.findExistingExecution(ctx, flowGroupID, execID, idemKey); err != nil {
		return nil, err
	} else if existing != nil {
		logger.Infof("execution %s deduplicated (idempotency_key=%s), returning existing taskID=%s",
			existing.ID, idemKey, existing.TaskID)
		return existing, nil
	}

	lockKey := idemKey
	if lockKey == "" {
		lockKey = execID
	}
	if lockKey != "" {
		lockKey = flowGroupID + ":" + lockKey
	}
	releaseLock, err := s.acquireIdempotencyLock(ctx, lockKey, req.IdempotencyTTL)
	if err != nil {
		// Another worker may have just committed the same submission.
		if existing, findErr := s.findExistingExecution(ctx, flowGroupID, execID, idemKey); findErr == nil && existing != nil {
			return existing, nil
		}
		return nil, e.NewApiError(e.Internal, err.Error(), err)
	}
	if releaseLock != nil {
		defer releaseLock()
	}

	// 构建 taskx.Task
	task, flowNodes, flowEdges, err := converter.FlowToTask(flow, provider.Create, req.NodeInputs)
	if err != nil {
		return nil, e.NewApiError(e.InvalidArgument, err.Error(), err)
	}

	// 编译 DAG
	if _, err := task.Compile(); err != nil {
		return nil, e.NewApiError(e.InvalidArgument, err.Error(), err)
	}

	// Mark task urgent by default unless explicitly disabled by caller.
	if req.Urgent == nil || *req.Urgent {
		task.SetUrgent()
	}

	// 提交到 taskx
	if err := taskx.SubmitTask(ctx, task); err != nil {
		return nil, e.NewApiError(e.Internal, err.Error(), err)
	}

	// 写入执行记录映射表
	if execID == "" {
		execID = tools.GenerateId("exec")
	}
	now := time.Now().UTC().Truncate(time.Second)
	var idemPtr *string
	if idemKey != "" {
		idemPtr = &idemKey
	}
	record := &model.ExecutionRecord{
		ID:             execID,
		GroupID:        flowGroupID,
		FlowID:         flow.ID,
		FlowName:       flow.Name,
		TaskID:         task.GetID(),
		IdempotencyKey: idemPtr,
		CreatedAt:      now,
	}
	if err := s.insertExecutionRecordWithRetry(ctx, record); err != nil {
		if isDuplicateKeyError(err) {
			if existing, findErr := s.findExistingExecution(ctx, flowGroupID, execID, idemKey); findErr == nil && existing != nil {
				return existing, nil
			}
		}
		logger.Errorf("failed to insert execution record after retries: %v", err)
	} else {
		defaultExecCache.setRecord(record)
	}

	// 构建返回结果
	nodes := buildNodeStatuses(flowNodes, flowEdges, nil, nil)
	exec := &Execution{
		ID:        execID,
		GroupID:   flowGroupID,
		FlowID:    flow.ID,
		FlowName:  flow.Name,
		State:     "running",
		StartTime: toLocalBasicTime(now),
		Nodes:     nodes,
		TaskID:    task.GetID(),
	}

	logger.Infof("execution %s submitted, taskID=%s, flow=%s", execID, task.GetID(), flow.Name)
	return exec, nil
}

func (s *ExecutionService) findExistingExecution(ctx context.Context, groupID, execID, idemKey string) (*Execution, error) {
	if s.ExecutionRecordDAO == nil {
		return nil, nil
	}
	var record *model.ExecutionRecord
	var err error
	if idemKey != "" {
		record, err = s.ExecutionRecordDAO.GetByGroupAndIdempotencyKey(ctx, groupID, idemKey)
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return nil, e.NewApiError(e.Internal, "failed to check idempotency", err)
		}
	}
	if record == nil && execID != "" {
		record, err = s.ExecutionRecordDAO.GetByID(ctx, execID)
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return nil, e.NewApiError(e.Internal, "failed to check execution id", err)
		}
	}
	if record == nil || record.ID == "" {
		return nil, nil
	}
	if !auth.PrincipalFromContext(ctx).CanAccessGroup(record.GroupID) {
		return nil, e.NewApiError(e.Forbidden, "access denied to execution", nil)
	}
	return &Execution{
		ID:        record.ID,
		GroupID:   record.GroupID,
		FlowID:    record.FlowID,
		FlowName:  record.FlowName,
		State:     "running",
		StartTime: toLocalBasicTime(record.CreatedAt),
		TaskID:    record.TaskID,
	}, nil
}

func (s *ExecutionService) acquireIdempotencyLock(ctx context.Context, lockKey string, ttl time.Duration) (func(), error) {
	if lockKey == "" {
		return nil, nil
	}
	rc := getExecutionRedisClient()
	if rc == nil {
		return nil, nil
	}
	if ttl <= 0 {
		ttl = defaultIdempotencyTTL
	}
	fullKey := rc.Cmd().Key(getExecutionIdempotencyKeyPrefix() + lockKey)
	token := tools.GenerateId("lock")
	acquired, err := rc.Cmd().SetNX(ctx, fullKey, token, ttl).Result()
	if err != nil {
		// Degrade gracefully when Redis is unavailable; DB unique constraint still guards persistence.
		logger.Warnf("acquire idempotency lock failed (degrading to DB uniqueness) [key=%s]: %v", lockKey, err)
		return nil, nil
	}
	if !acquired {
		return nil, fmt.Errorf("duplicate submission in progress for key %s", lockKey)
	}
	return func() {
		releaseCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = rc.Cmd().Eval(releaseCtx, releaseLockLuaScript, []string{fullKey}, token).Err()
	}, nil
}

func (s *ExecutionService) insertExecutionRecordWithRetry(ctx context.Context, record *model.ExecutionRecord) error {
	var err error
	for attempt := 0; attempt < insertRecordMaxAttempts; attempt++ {
		err = s.ExecutionRecordDAO.Insert(ctx, record)
		if err == nil || isDuplicateKeyError(err) {
			return err
		}
		if attempt < insertRecordMaxAttempts-1 {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(time.Duration(attempt+1) * 50 * time.Millisecond):
			}
		}
	}
	return err
}

func isDuplicateKeyError(err error) bool {
	if err == nil {
		return false
	}
	msg := err.Error()
	return strings.Contains(msg, "UNIQUE constraint failed") ||
		strings.Contains(msg, "Duplicate entry") ||
		strings.Contains(msg, "Error 1062")
}

// GetStatus queries execution status using in-process caches, singleflight, and taskx storage.
func (s *ExecutionService) GetStatus(ctx context.Context, execID string) (*Execution, error) {
	if cachedExec, ok := defaultExecCache.getTerminalExecution(execID); ok {
		if !auth.PrincipalFromContext(ctx).CanAccessGroup(cachedExec.GroupID) {
			return nil, e.NewApiError(e.Forbidden, fmt.Sprintf("access denied to execution %s", execID), nil)
		}
		return cachedExec, nil
	}

	exec, err := s.statusFlight.Do(ctx, execID, func(loadCtx context.Context) (*Execution, error) {
		return s.loadStatus(loadCtx, execID)
	})
	if err != nil {
		return nil, err
	}
	if !auth.PrincipalFromContext(ctx).CanAccessGroup(exec.GroupID) {
		return nil, e.NewApiError(e.Forbidden, fmt.Sprintf("access denied to execution %s", execID), nil)
	}
	return cloneExecution(exec), nil
}

func (s *ExecutionService) loadStatus(ctx context.Context, execID string) (*Execution, error) {
	if cachedExec, ok := defaultExecCache.getTerminalExecution(execID); ok {
		return cachedExec, nil
	}

	// 1. Lookup immutable execID -> taskID mapping (cache first, fallback to DB).
	record, ok := defaultExecCache.getRecord(execID)
	if !ok {
		var err error
		record, err = s.ExecutionRecordDAO.GetByID(ctx, execID)
		if err != nil {
			if errors.Is(err, sql.ErrNoRows) {
				return nil, e.NewApiError(e.NotFound, fmt.Sprintf("execution %s not found", execID), err)
			}
			return nil, e.NewApiError(e.Internal, fmt.Sprintf("failed to load execution %s", execID), err)
		}
		if record == nil || record.FlowID == "" {
			return nil, e.NewApiError(e.NotFound, fmt.Sprintf("execution %s not found", execID), nil)
		}
		defaultExecCache.setRecord(record)
	}

	// 2. Lookup cached topologically sorted flow node metadata.
	sortedNodes, ok := defaultExecCache.getFlowTopo(record.FlowID)
	if !ok {
		flow, err := s.FlowDAO.GetByID(ctx, record.FlowID)
		if err != nil {
			if errors.Is(err, sql.ErrNoRows) {
				return s.buildArchivedExecution(record), nil
			}
			return nil, e.NewApiError(e.Internal, fmt.Sprintf("failed to load flow %s", record.FlowID), err)
		}
		if flow == nil || flow.Name == "" {
			return s.buildArchivedExecution(record), nil
		}
		flowNodes, flowEdges, parseErr := converter.ParseFlowJSON(flow)
		sorted := topoSort(flowNodes, flowEdges)
		sortedNodes = toTopoNodeMeta(sorted, flowEdges)
		if parseErr != nil {
			logger.Warnf("failed to parse flow %s JSON (skipping topo cache): %v", record.FlowID, parseErr)
		} else {
			defaultExecCache.setFlowTopo(record.FlowID, sorted, flowEdges)
		}
	}

	// 3. Query task + subtasks (with archive fallback).
	details, err := s.TaskQuery.GetTasks(ctx, []string{record.TaskID})
	if err != nil {
		return nil, e.NewApiError(e.Internal, fmt.Sprintf("failed to query task %s", record.TaskID), err)
	}
	if len(details) == 0 {
		return s.buildArchivedExecution(record), nil
	}

	taskModel := &details[0].Task
	subtasks := details[0].Subtasks

	// 4. Assemble execution response.
	exec := &Execution{
		ID:        record.ID,
		GroupID:   record.GroupID,
		FlowID:    record.FlowID,
		FlowName:  record.FlowName,
		State:     mapTaskxState(taskModel.State),
		StartTime: toLocalBasicTime(record.CreatedAt),
		TaskID:    record.TaskID,
	}

	if exec.State == "succeeded" || exec.State == "failed" || exec.State == "cancelled" {
		if !taskModel.LastRunTime.IsZero() {
			exec.EndTime = taskModel.LastRunTime
		}
	}

	exec.Nodes = buildNodeStatusesFromSorted(sortedNodes, subtasks, taskModel)
	if exec.State == "succeeded" {
		exec.Progress = 100
	} else {
		exec.Progress = computeOverallProgress(exec.Nodes)
	}

	// Cache immutable terminal executions; failed executions may be reset via Retry.
	if exec.State == "succeeded" || exec.State == "cancelled" {
		defaultExecCache.setTerminalExecution(exec)
	}
	return exec, nil
}

// ListExecutions lists execution records with batch task summaries filtered by caller's accessible groups.
func (s *ExecutionService) ListExecutions(ctx context.Context, page, pageSize int, flowID string) ([]*Execution, int, error) {
	groupIDs := auth.PrincipalFromContext(ctx).FilterGroupIDs()
	if groupIDs != nil && len(groupIDs) == 0 {
		return []*Execution{}, 0, nil
	}
	records, total, err := s.ExecutionRecordDAO.ListByGroups(ctx, page, pageSize, flowID, groupIDs)
	if err != nil {
		logger.Errorf("failed to list execution records: %v", err)
		return nil, 0, err
	}
	if len(records) == 0 {
		return []*Execution{}, total, nil
	}

	taskIDs := make([]string, 0, len(records))
	for i := range records {
		defaultExecCache.setRecord(&records[i])
		taskIDs = append(taskIDs, records[i].TaskID)
	}
	tasks, err := s.TaskQuery.GetTaskSummaries(ctx, taskIDs)
	if err != nil {
		logger.Errorf("failed to query task summaries: %v", err)
		return nil, 0, e.NewApiError(e.Internal, "failed to query task summaries", err)
	}
	taskMap := make(map[string]*taskxModel.Task, len(tasks))
	for i := range tasks {
		taskMap[tasks[i].ID] = &tasks[i]
	}

	result := make([]*Execution, 0, len(records))
	for _, r := range records {
		t := taskMap[r.TaskID]
		state := "archived"
		var endTime basic.Time
		if t != nil {
			state = mapTaskxState(t.State)
			if state == "succeeded" || state == "failed" || state == "cancelled" {
				if !t.LastRunTime.IsZero() {
					endTime = t.LastRunTime
				}
			}
		}
		result = append(result, &Execution{
			ID:        r.ID,
			GroupID:   r.GroupID,
			FlowID:    r.FlowID,
			FlowName:  r.FlowName,
			State:     state,
			StartTime: toLocalBasicTime(r.CreatedAt),
			EndTime:   endTime,
			TaskID:    r.TaskID,
		})
	}
	return result, total, nil
}

// buildArchivedExecution 构建 archived 状态的执行记录
func (s *ExecutionService) buildArchivedExecution(record *model.ExecutionRecord) *Execution {
	return &Execution{
		ID:        record.ID,
		GroupID:   record.GroupID,
		FlowID:    record.FlowID,
		FlowName:  record.FlowName,
		State:     "archived",
		StartTime: toLocalBasicTime(record.CreatedAt),
		TaskID:    record.TaskID,
	}
}

func toLocalBasicTime(ts time.Time) basic.Time {
	if ts.IsZero() {
		return basic.Time{}
	}
	return basic.NewFromTime(ts.Local())
}

// buildNodeStatuses 从 Flow 节点定义和 taskx Subtask 状态组装 NodeStatus 列表（按 DAG 拓扑序输出）
func buildNodeStatuses(flowNodes []converter.FlowNode, flowEdges []converter.FlowEdge, subtasks []taskxModel.Subtask, taskModel *taskxModel.Task) []NodeStatus {
	return buildNodeStatusesFromSorted(toTopoNodeMeta(topoSort(flowNodes, flowEdges), flowEdges), subtasks, taskModel)
}

func buildNodeStatusesFromSorted(sorted []topoNodeMeta, subtasks []taskxModel.Subtask, taskModel *taskxModel.Task) []NodeStatus {
	// 构建 subtask name → state 映射，并收集 waiting 节点 ID 以便单次 Pipeline 批量查进度
	subtaskMap := make(map[string]*taskxModel.Subtask, len(subtasks))
	var waitingIDs []string
	for i := range subtasks {
		subtaskMap[subtasks[i].TaskName] = &subtasks[i]
		if subtasks[i].State == string(t.TaskWaiting) {
			waitingIDs = append(waitingIDs, subtasks[i].ID)
		}
	}
	var progressBySubtask map[string]*taskx.SubtaskProgress
	if len(waitingIDs) > 0 {
		if progMap, err := taskx.GetSubtaskProgressBatch(context.Background(), waitingIDs); err == nil {
			progressBySubtask = progMap
		}
	}

	weights := resolveProgressWeights(sorted)
	nodeSubtaskByID := make(map[string]*taskxModel.Subtask, len(sorted))
	for _, fn := range sorted {
		if st, ok := subtaskMap[fn.ID]; ok {
			nodeSubtaskByID[fn.ID] = st
		} else if st, ok := subtaskMap[fn.Name]; ok {
			nodeSubtaskByID[fn.ID] = st
		}
	}

	nodes := make([]NodeStatus, 0, len(sorted))
	for _, fn := range sorted {
		ns := NodeStatus{
			ID:       fn.ID,
			Name:     fn.Name,
			State:    "pending",
			NodeType: fn.Type,
			Protocol: fn.Protocol,
		}
		ns.ProgressWeight = weights[fn.ID]

		// start 节点视为立即成功
		if fn.Type == "start" {
			ns.State = "succeeded"
		}

		// 从 taskx Subtask 获取状态和详情
		// subtask TaskName = flow 节点 ID（converter 转换规则，兼容按 Name 匹配）
		st, ok := nodeSubtaskByID[fn.ID]
		if ok {
			ns.State = mapTaskxState(st.State)
			ns.Input = st.Input

			if st.State == string(t.TaskWaiting) {
				if prog := progressBySubtask[st.ID]; prog != nil {
					ns.Progress = prog.Progress
					ns.ProgressMessage = prog.Message
				}
			}

			// 解析 Output JSON（taskx 存储格式: {"output":"...","err":"..."}）
			if st.Output != "" {
				var output taskx.Output
				if err := tools.Unmarshal([]byte(st.Output), &output); err == nil {
					if output.Err != "" {
						ns.Output = output.Err
					} else {
						ns.Output = output.Output
					}
				} else {
					ns.Output = st.Output
				}
			}

			// 时间信息
			if !st.LastRunTime.IsZero() {
				if ns.State == "succeeded" || ns.State == "failed" || ns.State == "cancelled" {
					endTime := st.LastRunTime
					startTime := inferSubtaskStartTime(fn.PreNodeIDs, nodeSubtaskByID, taskModel)
					ns.EndTime = endTime.String()
					if !startTime.IsZero() && !startTime.Time().After(endTime.Time()) {
						ns.StartTime = startTime.String()
						ns.DurationMs = endTime.Time().Sub(startTime.Time()).Milliseconds()
					} else {
						ns.StartTime = endTime.String()
					}
				} else {
					ns.StartTime = st.LastRunTime.String()
				}
			}
		}

		// end 节点：如果整体任务成功，end 也标记为 succeeded
		if fn.Type == "end" && taskModel != nil && mapTaskxState(taskModel.State) == "succeeded" {
			ns.State = "succeeded"
		}

		nodes = append(nodes, ns)
	}
	return nodes
}

// resolveProgressWeights returns each weighted node's percent of overall progress; unset nodes split the remainder equally.
func resolveProgressWeights(sorted []topoNodeMeta) map[string]float64 {
	weights := make(map[string]float64, len(sorted))
	var setSum float64
	var unset []string
	var set []string
	for _, n := range sorted {
		if n.Type == "start" || n.Type == "end" {
			continue
		}
		if n.Weight != nil && *n.Weight > 0 {
			weights[n.ID] = *n.Weight
			setSum += *n.Weight
			set = append(set, n.ID)
		} else {
			unset = append(unset, n.ID)
		}
	}
	if len(unset) > 0 {
		remain := 100 - setSum
		if remain < 0 {
			remain = 0
		}
		each := remain / float64(len(unset))
		if remain == 0 {
			each = 100.0 / float64(len(unset)+len(set))
		}
		for _, id := range unset {
			weights[id] = each
		}
	}
	var total float64
	for _, w := range weights {
		total += w
	}
	if total > 0 && (total > 100.0001 || total < 99.9999) {
		for id, w := range weights {
			weights[id] = w * 100 / total
		}
	}
	return weights
}

// computeOverallProgress aggregates node progress by node weight into 0-100.
func computeOverallProgress(nodes []NodeStatus) int32 {
	var sum float64
	for _, n := range nodes {
		if n.ProgressWeight <= 0 {
			continue
		}
		var p float64
		switch n.State {
		case "succeeded", "skipped":
			p = 100
		case "waiting", "running":
			p = float64(n.Progress)
		}
		if p > 100 {
			p = 100
		}
		sum += n.ProgressWeight * p / 100
	}
	if sum > 100 {
		sum = 100
	}
	return int32(sum + 0.5)
}

// topoSort 对 flowNodes 按 DAG 边做拓扑排序（Kahn 算法），无法排序时回退原序
func topoSort(flowNodes []converter.FlowNode, flowEdges []converter.FlowEdge) []converter.FlowNode {
	if len(flowNodes) == 0 {
		return flowNodes
	}
	// 构建 node id → index 映射
	idxMap := make(map[string]int, len(flowNodes))
	for i, n := range flowNodes {
		idxMap[n.ID] = i
	}
	// 入度 + 邻接表
	inDegree := make([]int, len(flowNodes))
	adj := make([][]int, len(flowNodes))
	for _, e := range flowEdges {
		src, ok1 := idxMap[e.Source]
		dst, ok2 := idxMap[e.Target]
		if ok1 && ok2 {
			adj[src] = append(adj[src], dst)
			inDegree[dst]++
		}
	}
	// BFS
	queue := make([]int, 0, len(flowNodes))
	for i, d := range inDegree {
		if d == 0 {
			queue = append(queue, i)
		}
	}
	result := make([]converter.FlowNode, 0, len(flowNodes))
	for len(queue) > 0 {
		cur := queue[0]
		queue = queue[1:]
		result = append(result, flowNodes[cur])
		for _, next := range adj[cur] {
			inDegree[next]--
			if inDegree[next] == 0 {
				queue = append(queue, next)
			}
		}
	}
	// 如果拓扑排序未覆盖所有节点（有环），回退原序
	if len(result) < len(flowNodes) {
		return flowNodes
	}
	return result
}

// mapTaskxState 将 taskx 状态映射为前端可展示的状态
func mapTaskxState(state string) string {
	switch state {
	case string(t.TaskPending):
		return "pending"
	case string(t.TaskRunning):
		return "running"
	case string(t.TaskWaiting):
		return "waiting"
	case string(t.TaskSucceeded):
		return "succeeded"
	case string(t.TaskFailed):
		return "failed"
	case string(t.TaskSkipped):
		return "skipped"
	case string(t.TaskCancelled):
		return "cancelled"
	default:
		return state
	}
}

// Retry 重试失败的执行
func (s *ExecutionService) Retry(ctx context.Context, execID string) (int, error) {
	// 1. 从执行记录表查 task_id
	record, err := s.ExecutionRecordDAO.GetByID(ctx, execID)
	if err != nil {
		return 0, e.NewApiError(e.NotFound, fmt.Sprintf("execution %s not found", execID), err)
	}
	if record == nil || record.TaskID == "" {
		return 0, e.NewApiError(e.NotFound, fmt.Sprintf("execution %s not found or has no task ID", execID), nil)
	}
	if !auth.PrincipalFromContext(ctx).CanAccessGroup(record.GroupID) {
		return 0, e.NewApiError(e.Forbidden, fmt.Sprintf("access denied to execution %s", execID), nil)
	}

	// 2. 调用 taskx.RetryTask
	count, err := taskx.RetryTask(ctx, record.TaskID)
	if err != nil {
		return 0, e.NewApiError(e.InvalidArgument, err.Error(), err)
	}
	defaultExecCache.invalidateTerminalExecution(execID)

	logger.Infof("execution %s retry initiated, taskID=%s, reset %d subtasks", execID, record.TaskID, count)
	return count, nil
}

// Cancel cancels an active execution without triggering rollback.
func (s *ExecutionService) Cancel(ctx context.Context, execID string) (*taskx.CancelResult, error) {
	record, err := s.ExecutionRecordDAO.GetByID(ctx, execID)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, e.NewApiError(e.NotFound, fmt.Sprintf("execution %s not found", execID), err)
		}
		return nil, e.NewApiError(e.Internal, fmt.Sprintf("failed to load execution %s", execID), err)
	}
	if record == nil || record.TaskID == "" {
		return nil, e.NewApiError(e.NotFound, fmt.Sprintf("execution %s not found or has no task ID", execID), nil)
	}
	if !auth.PrincipalFromContext(ctx).CanAccessGroup(record.GroupID) {
		return nil, e.NewApiError(e.Forbidden, fmt.Sprintf("access denied to execution %s", execID), nil)
	}

	res, err := taskx.CancelTask(ctx, record.TaskID)
	if err != nil {
		switch {
		case errors.Is(err, taskx.ErrTaskNotFound):
			return nil, e.NewApiError(e.NotFound, fmt.Sprintf("execution %s not found", execID), err)
		case errors.Is(err, taskx.ErrTaskAlreadyFinished):
			return nil, e.NewApiError(e.InvalidArgument, "execution is already finished", err)
		case errors.Is(err, taskx.ErrTaskNotCancellable):
			return nil, e.NewApiError(e.InvalidArgument, "execution cannot be cancelled due to an uncancellable subtask or rollback in progress", err)
		default:
			return nil, e.NewApiError(e.Internal, "failed to cancel execution", err)
		}
	}
	defaultExecCache.invalidateTerminalExecution(execID)

	logger.Infof("execution %s cancelled, taskID=%s, cancelled %d subtasks", execID, record.TaskID, res.CancelledSubtasksCount)
	return res, nil
}

// ReportProgress renews an async subtask's lease and records its progress.
func (s *ExecutionService) ReportProgress(ctx context.Context, req taskx.ProgressReport) (*taskx.ProgressResult, error) {
	res, err := taskx.ReportProgress(ctx, req)
	if err != nil {
		return nil, mapAsyncErr(err)
	}
	return res, nil
}

// ReportProgressBatch processes a batch of async subtask progress reports.
func (s *ExecutionService) ReportProgressBatch(ctx context.Context, reports []taskx.ProgressReport) ([]*taskx.ProgressResult, []error, error) {
	if len(reports) > taskx.MaxProgressBatchSize {
		return nil, nil, e.NewApiError(e.InvalidArgument, fmt.Sprintf("batch size %d exceeds maximum %d", len(reports), taskx.MaxProgressBatchSize), taskx.ErrBatchTooLarge)
	}
	results, errs := taskx.ReportProgressBatch(ctx, reports)
	return results, errs, nil
}

// ReportResult converges an async waiting subtask to succeeded or failed.
func (s *ExecutionService) ReportResult(ctx context.Context, req taskx.AsyncResultReport) error {
	if err := taskx.ReportResult(ctx, req); err != nil {
		return mapAsyncErr(err)
	}
	logger.Infof("async subtask result reported [taskID=%s subtaskID=%s state=%s]", req.TaskID, req.SubtaskID, req.State)
	return nil
}

func inferSubtaskStartTime(preNodeIDs []string, subtaskByName map[string]*taskxModel.Subtask, taskModel *taskxModel.Task) basic.Time {
	var latestPre basic.Time
	for _, preNodeID := range preNodeIDs {
		pre := subtaskByName[preNodeID]
		if pre != nil && !pre.LastRunTime.IsZero() {
			if latestPre.IsZero() || pre.LastRunTime.Time().After(latestPre.Time()) {
				latestPre = pre.LastRunTime
			}
		}
	}
	if !latestPre.IsZero() {
		return latestPre
	}
	if taskModel != nil && !taskModel.CreateTime.IsZero() {
		return taskModel.CreateTime
	}
	return basic.Time{}
}

func mapAsyncErr(err error) error {
	switch {
	case errors.Is(err, taskx.ErrSubtaskNotFound):
		return e.NewApiError(e.NotFound, err.Error(), err)
	case errors.Is(err, taskx.ErrInvalidCallbackToken):
		return e.NewApiError(e.InvalidArgument, err.Error(), err)
	case errors.Is(err, taskx.ErrInvalidResultState):
		return e.NewApiError(e.InvalidArgument, err.Error(), err)
	default:
		return e.NewApiError(e.Internal, err.Error(), err)
	}
}

// InitExec 注册 ExecutionService bean
func InitExec() {
	bean.AddBean(&ExecutionService{})
}
