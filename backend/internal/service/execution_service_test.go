package service

import (
	"testing"
	"time"

	"github.com/caiflower/common-tools/pkg/basic"
	"github.com/caiflower/dagflow/internal/converter"
	taskxModel "github.com/caiflower/dagflow/taskx/dao/model"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestToLocalBasicTime_NormalizesUTC verifies UTC and local timestamps serialize identically.
func TestToLocalBasicTime_NormalizesUTC(t *testing.T) {
	now := time.Now().Truncate(time.Second)
	fromLocal := toLocalBasicTime(now.Local())
	fromUTC := toLocalBasicTime(now.UTC())

	assert.Equal(t, fromLocal.String(), fromUTC.String())
	zero := toLocalBasicTime(time.Time{})
	assert.True(t, zero.IsZero())
}

// TestBuildNodeStatuses_TimingAndDuration verifies per-node start, end, and duration derivation.
func TestBuildNodeStatuses_TimingAndDuration(t *testing.T) {
	t0 := time.Date(2026, 12, 16, 17, 0, 0, 0, time.Local)
	t1 := t0.Add(1 * time.Second)
	t2 := t0.Add(9 * time.Second)
	t3 := t0.Add(13 * time.Second)
	t4 := t0.Add(14 * time.Second)

	nodes := []converter.FlowNode{
		{ID: "start", Name: "Start", Type: "start"},
		{ID: "validate", Name: "Validate", Type: "task", Protocol: "remoteFunc"},
		{ID: "render", Name: "Render", Type: "task", Protocol: "remoteFunc"},
		{ID: "tts", Name: "TTS", Type: "task", Protocol: "http"},
		{ID: "merge", Name: "Merge", Type: "task", Protocol: "remoteFunc"},
		{ID: "waitingNode", Name: "Waiting", Type: "task", Protocol: "http"},
		{ID: "end", Name: "End", Type: "end"},
	}
	edges := []converter.FlowEdge{
		{ID: "e1", Source: "start", Target: "validate"},
		{ID: "e2", Source: "validate", Target: "render"},
		{ID: "e3", Source: "validate", Target: "tts"},
		{ID: "e4", Source: "render", Target: "merge"},
		{ID: "e5", Source: "tts", Target: "merge"},
		{ID: "e6", Source: "merge", Target: "waitingNode"},
		{ID: "e7", Source: "waitingNode", Target: "end"},
	}

	taskModel := &taskxModel.Task{
		ID:          "t-1",
		State:       "running",
		CreateTime:  basic.NewFromTime(t0),
		LastRunTime: basic.NewFromTime(t4),
	}
	subtasks := []taskxModel.Subtask{
		{ID: "st-val", TaskID: "t-1", TaskName: "validate", State: "succeeded", LastRunTime: basic.NewFromTime(t1)},
		{ID: "st-ren", TaskID: "t-1", TaskName: "render", State: "succeeded", LastRunTime: basic.NewFromTime(t3)},
		{ID: "st-tts", TaskID: "t-1", TaskName: "tts", State: "succeeded", LastRunTime: basic.NewFromTime(t2)},
		{ID: "st-mrg", TaskID: "t-1", TaskName: "merge", State: "succeeded", LastRunTime: basic.NewFromTime(t4)},
		{ID: "st-wait", TaskID: "t-1", TaskName: "waitingNode", State: "waiting", LastRunTime: basic.NewFromTime(t4)},
	}

	statuses := buildNodeStatuses(nodes, edges, subtasks, taskModel)
	byID := make(map[string]NodeStatus, len(statuses))
	for _, s := range statuses {
		byID[s.ID] = s
	}

	// Root task starts from task.CreateTime (t0) and ends at t1 (1000ms).
	val := byID["validate"]
	require.Equal(t, "succeeded", val.State)
	assert.Equal(t, basic.NewFromTime(t0).String(), val.StartTime)
	assert.Equal(t, basic.NewFromTime(t1).String(), val.EndTime)
	assert.Equal(t, int64(1000), val.DurationMs)

	// Parallel async tasks start from validate's end time (t1).
	ren := byID["render"]
	assert.Equal(t, basic.NewFromTime(t1).String(), ren.StartTime)
	assert.Equal(t, basic.NewFromTime(t3).String(), ren.EndTime)
	assert.Equal(t, int64(12000), ren.DurationMs)

	tts := byID["tts"]
	assert.Equal(t, basic.NewFromTime(t1).String(), tts.StartTime)
	assert.Equal(t, basic.NewFromTime(t2).String(), tts.EndTime)
	assert.Equal(t, int64(8000), tts.DurationMs)

	// Join node starts from the latest predecessor completion (max(t2, t3) = t3).
	mrg := byID["merge"]
	assert.Equal(t, basic.NewFromTime(t3).String(), mrg.StartTime)
	assert.Equal(t, basic.NewFromTime(t4).String(), mrg.EndTime)
	assert.Equal(t, int64(1000), mrg.DurationMs)

	// In-flight waiting node reports StartTime only, without EndTime or DurationMs.
	wait := byID["waitingNode"]
	assert.Equal(t, "waiting", wait.State)
	assert.Equal(t, basic.NewFromTime(t4).String(), wait.StartTime)
	assert.Empty(t, wait.EndTime)
	assert.Zero(t, wait.DurationMs)
}

func TestBuildNodeStatuses_InferStartTimeByNodeNameFallback(t *testing.T) {
	t0 := time.Date(2026, 4, 15, 10, 0, 0, 0, time.UTC)
	t1 := t0.Add(2 * time.Second)
	t2 := t1.Add(5 * time.Second)

	nodes := []converter.FlowNode{
		{ID: "n1", Name: "StepOne", Type: "task"},
		{ID: "n2", Name: "StepTwo", Type: "task"},
	}
	edges := []converter.FlowEdge{
		{ID: "e1", Source: "n1", Target: "n2"},
	}
	taskModel := &taskxModel.Task{ID: "t-name", State: "succeeded", CreateTime: basic.NewFromTime(t0)}
	subtasks := []taskxModel.Subtask{
		{ID: "st-1", TaskID: "t-name", TaskName: "StepOne", State: "succeeded", LastRunTime: basic.NewFromTime(t1)},
		{ID: "st-2", TaskID: "t-name", TaskName: "StepTwo", State: "succeeded", LastRunTime: basic.NewFromTime(t2)},
	}

	statuses := buildNodeStatuses(nodes, edges, subtasks, taskModel)
	require.Len(t, statuses, 2)
	assert.Equal(t, basic.NewFromTime(t1).String(), statuses[1].StartTime)
	assert.Equal(t, int64(5000), statuses[1].DurationMs)
}
