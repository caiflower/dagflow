package taskx

import (
	"context"
	"encoding/json"
	"time"

	"github.com/caiflower/common-tools/pkg/basic"
	"github.com/caiflower/dagflow/pkg/metrics"
	"github.com/caiflower/dagflow/taskx/dao/model"
	"github.com/caiflower/dagflow/taskx/types"
)

func extractRemoteFuncName(settingsJSON, fallback string) string {
	if settingsJSON != "" {
		var raw struct {
			ProtocolConfig struct {
				FuncName string `json:"funcName"`
			} `json:"protocolConfig"`
		}
		if err := json.Unmarshal([]byte(settingsJSON), &raw); err == nil && raw.ProtocolConfig.FuncName != "" {
			return raw.ProtocolConfig.FuncName
		}
	}
	return fallback
}

func recordTaskFinishedMetric(task *model.Task) {
	if task == nil {
		return
	}
	metrics.Default().IncTaskTotal(task.TaskName, task.State)
	startAt := task.FirstRunTime.Time()
	if startAt.IsZero() {
		if task.State == string(types.TaskCancelled) {
			return
		}
		startAt = task.CreateTime.Time()
	}
	if !startAt.IsZero() {
		metrics.Default().ObserveTaskExec(task.TaskName, task.State, time.Since(startAt))
	}
}

// CollectTaskConcurrencySnapshots queries active tasks owned by this node and updates concurrency gauges.
func CollectTaskConcurrencySnapshots(ctx context.Context) error {
	return SingletonTaskDispatcher.collectTaskConcurrencySnapshots(ctx)
}

func (t *taskDispatcher) collectTaskConcurrencySnapshots(ctx context.Context) error {
	if t == nil || t.TaskDao == nil {
		return nil
	}
	// In master mode only the leader collects to avoid duplicating global task counts across nodes.
	if !t.isSharded() && t.Cluster != nil && !t.Cluster.IsLeader() {
		return nil
	}

	now := time.Now()
	farFuture := basic.NewFromTime(now.Add(10 * 365 * 24 * time.Hour))
	states := []string{string(types.TaskPending), string(types.TaskRunning)}

	var tasks []model.Task
	var err error
	if t.isSharded() {
		shards, ok := t.getRouter().LocalShards()
		if !ok || len(shards) == 0 {
			metrics.Default().ReplaceTaskConcurrency(nil)
			return nil
		}
		tasks, err = t.TaskDao.GetTodoTaskByShards(ctx, shards, states, farFuture, 0)
	} else {
		tasks, err = t.TaskDao.GetTodoTask(ctx, states, farFuture)
	}
	if err != nil {
		return err
	}

	type key struct {
		taskName string
		state    string
	}
	counts := make(map[key]float64)
	for i := range tasks {
		tk := &tasks[i]
		bucketState := tk.State
		if tk.State == string(types.TaskPending) {
			execAt := tk.ExecuteTime.Time()
			if !execAt.IsZero() && execAt.After(now) {
				bucketState = "pending_scheduled"
			} else {
				bucketState = "pending_overdue"
			}
		}
		counts[key{taskName: tk.TaskName, state: bucketState}]++
	}

	snapshots := make([]metrics.TaskConcurrencySnapshot, 0, len(counts))
	for k, c := range counts {
		snapshots = append(snapshots, metrics.TaskConcurrencySnapshot{
			TaskName: k.taskName,
			State:    k.state,
			Count:    c,
		})
	}
	metrics.Default().ReplaceTaskConcurrency(snapshots)
	return nil
}
