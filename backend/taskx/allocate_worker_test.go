package taskx

import (
	"context"
	"fmt"
	"math/rand"
	"sync"
	"testing"

	"github.com/caiflower/common-tools/pkg/inflight"
	"github.com/caiflower/dagflow/taskx/dao"
	"github.com/caiflower/dagflow/taskx/dao/model"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
)

type allocTestCluster struct {
	mockRouterCluster
}

func (c *allocTestCluster) IsReady() bool { return true }

func (c *allocTestCluster) GetGRPCClient(string) (grpc.ClientConnInterface, error) {
	return nil, fmt.Errorf("no grpc in unit test")
}

type allocTestTaskDAO struct {
	dao.TaskDAO
	mu      sync.Mutex
	workers map[string]string
}

func (d *allocTestTaskDAO) CASWorkerAndState(_ context.Context, taskID, worker, _ string, _ string) (int64, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.workers[taskID] = worker
	return 1, nil
}

type allocTestSubtaskDAO struct {
	dao.SubtaskDAO
	mu      sync.Mutex
	workers map[string]string
}

func (d *allocTestSubtaskDAO) CASWorkerAndState(_ context.Context, id, worker, _ string, _ string) (int64, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.workers[id] = worker
	return 1, nil
}

// TestAllocateWorker_SubtaskFollowsReallocatedTaskWorker verifies subtasks use the task's newly allocated worker as affinity hint, not the dead DB worker.
func TestAllocateWorker_SubtaskFollowsReallocatedTaskWorker(t *testing.T) {
	c := &allocTestCluster{mockRouterCluster{
		myName: "node-self",
		leader: "node-self",
		alive:  []string{"node-b", "node-c"},
		lost:   []string{"node-a"},
	}}
	taskDAO := &allocTestTaskDAO{workers: map[string]string{}}
	subtaskDAO := &allocTestSubtaskDAO{workers: map[string]string{}}
	d := &taskDispatcher{
		Cluster:                c,
		TaskDao:                taskDAO,
		SubtaskDao:             subtaskDAO,
		allocateWorkerInflight: inflight.NewInFlight(),
		randSource:             rand.New(rand.NewSource(1)),
	}
	d.taskCache = d.newTaskCache()

	task := &model.Task{ID: "task-1", Worker: "node-a", State: "running"}
	cachedTask := &Task{task: *task}
	d.taskCache.Set(task.ID, cachedTask)
	const subtaskCount = 20
	subtasks := make([]*model.Subtask, 0, subtaskCount)
	for i := 0; i < subtaskCount; i++ {
		subtasks = append(subtasks, &model.Subtask{ID: fmt.Sprintf("sub-%d", i), TaskID: task.ID, State: "pending"})
	}

	d.allocateWorker(context.Background(), []*model.Task{task}, subtasks, nil, nil, nil, nil)

	newWorker := taskDAO.workers[task.ID]
	require.Contains(t, []string{"node-b", "node-c"}, newWorker, "task should move off the dead worker")
	assert.False(t, cachedTask.task.FirstRunTime.Time().IsZero(), "firstRunTime should sync to taskCache")
	require.Len(t, subtaskDAO.workers, subtaskCount)
	for id, w := range subtaskDAO.workers {
		assert.Equal(t, newWorker, w, "subtask %s should follow the task's new worker", id)
	}
}
