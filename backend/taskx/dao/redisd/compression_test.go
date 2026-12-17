package redisd

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"testing"

	"github.com/caiflower/dagflow/taskx/dao/model"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestEncodeStoredValue_RoundTripAndCompat(t *testing.T) {
	small := `{"key":"value"}`
	assert.Equal(t, small, encodeStoredValue(small))
	assert.Equal(t, small, decodeStoredValue(small))

	large := strings.Repeat(`{"key":"value","n":123,"text":"payload"},`, 80)
	encoded := encodeStoredValue(large)
	assert.True(t, strings.HasPrefix(encoded, compressedValuePrefix))
	assert.Less(t, len(encoded), len(large))
	assert.Equal(t, large, decodeStoredValue(encoded))
	assert.Equal(t, encoded, encodeStoredValue(encoded))

	broken := compressedValuePrefix + "not-valid-base64"
	assert.Equal(t, broken, decodeStoredValue(broken))
}

func TestToHashFromHash_LargeFieldsCompressed(t *testing.T) {
	largeInput := strings.Repeat(`{"input":"value"},`, 100)
	largeOutput := strings.Repeat(`{"output":"result"},`, 100)
	largeSettings := strings.Repeat(`{"protocolConfig":{"timeout":30}},`, 40)

	task := &model.Task{
		ID:     "task-large",
		Input:  largeInput,
		Output: largeOutput,
		State:  "pending",
		Status: 1,
	}
	hash, err := toHash(task)
	require.NoError(t, err)
	assert.True(t, strings.HasPrefix(hash["input"], compressedValuePrefix))
	assert.True(t, strings.HasPrefix(hash["output"], compressedValuePrefix))
	assert.Less(t, len(hash["input"]), len(largeInput))
	assert.Equal(t, "pending", hash["state"])

	restored := new(model.Task)
	require.NoError(t, fromHash(hash, restored))
	assert.Equal(t, largeInput, restored.Input)
	assert.Equal(t, largeOutput, restored.Output)

	legacy := new(model.Task)
	require.NoError(t, fromHash(map[string]string{
		"id": "legacy", "input": largeInput, "output": largeOutput, "state": "succeeded",
	}, legacy))
	assert.Equal(t, largeInput, legacy.Input)
	assert.Equal(t, largeOutput, legacy.Output)

	subtask := &model.Subtask{
		ID:       "sub-large",
		TaskID:   "task-large",
		Input:    largeInput,
		Output:   largeOutput,
		Settings: largeSettings,
		State:    "running",
		Status:   1,
	}
	subHash, err := toHash(subtask)
	require.NoError(t, err)
	assert.True(t, strings.HasPrefix(subHash["input"], compressedValuePrefix))
	assert.True(t, strings.HasPrefix(subHash["output"], compressedValuePrefix))
	assert.True(t, strings.HasPrefix(subHash["settings"], compressedValuePrefix))

	restoredSub := new(model.Subtask)
	require.NoError(t, fromHash(subHash, restoredSub))
	assert.Equal(t, largeInput, restoredSub.Input)
	assert.Equal(t, largeOutput, restoredSub.Output)
	assert.Equal(t, largeSettings, restoredSub.Settings)
}

func TestEncodeHashPairs_CompressesValuesOnly(t *testing.T) {
	large := strings.Repeat(`{"payload":"value"},`, 100)
	pairs := []interface{}{"input", large, "state", "running", "retry", int8(2)}
	encoded := encodeHashPairs(pairs)
	assert.Equal(t, "input", encoded[0])
	assert.True(t, strings.HasPrefix(encoded[1].(string), compressedValuePrefix))
	assert.Equal(t, "state", encoded[2])
	assert.Equal(t, "running", encoded[3])
	assert.Equal(t, "retry", encoded[4])
	assert.Equal(t, int8(2), encoded[5])
}

func TestEdgeStringCompressionRoundTrip(t *testing.T) {
	mappings := strings.Repeat(`{"from":"result.name","to":"displayName"},`, 20)
	edges := []model.TaskEdge{
		{ID: "edge-1", TaskID: "task-1", FromSubtaskID: "sub-1", ToSubtaskID: "sub-2", EdgeType: "control+data", FieldMappings: mappings},
	}
	cmds, err := buildEdgeInsertCmds(newKeyBuilder(nil), "", edges)
	require.NoError(t, err)
	require.Len(t, cmds, 1)
	raw, ok := cmds[0].Args[2].(string)
	require.True(t, ok)
	assert.True(t, strings.HasPrefix(raw, compressedValuePrefix))

	decoded, err := decodeEdgesJSON(raw)
	require.NoError(t, err)
	require.Len(t, decoded, 1)
	assert.Equal(t, mappings, decoded[0].FieldMappings)

	emptyCmds, err := buildEdgeInsertCmds(newKeyBuilder(nil), "task-empty", nil)
	require.NoError(t, err)
	require.Len(t, emptyCmds, 1)
	assert.Equal(t, "[]", emptyCmds[0].Args[2])
}

func TestFromHash_ConcurrentTimeFields(t *testing.T) {
	m := map[string]string{
		"affinityType": "", "createTime": "2026-12-17 12:43:32", "description": "",
		"executeTime": "2026-12-17 12:43:32", "id": "000-race-4", "input": "",
		"lastRunTime": "", "output": "", "primaryWorker": "", "requestID": "",
		"retry": "0", "retryInterval": "0", "rollbackStrategy": "", "shardID": "0",
		"state": "pending", "status": "1", "taskName": "race", "urgent": "false", "worker": "",
	}
	const workers = 16
	errCh := make(chan error, workers)
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 1000; i++ {
				if isValidJSONLiteral("2026-12-17 12:43:32") {
					errCh <- fmt.Errorf("timestamp string misclassified as JSON literal")
					return
				}
				task := new(model.Task)
				if err := fromHash(m, task); err != nil {
					errCh <- err
					return
				}
				if task.ID != "000-race-4" || task.ExecuteTime.IsZero() {
					errCh <- fmt.Errorf("unexpected decoded task: %+v", task)
					return
				}
			}
		}()
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}
}

func TestSubtaskDAO_LargeFieldCompressionRoundTrip(t *testing.T) {
	rc, _ := createTestRedis(t)
	dao := NewSubtaskDAOWithClient(rc)
	ctx := context.Background()

	largeInput := strings.Repeat(`{"input":"value"},`, 100)
	largeOutput := strings.Repeat(`{"output":"result"},`, 100)
	_, err := dao.BatchInsert(ctx, []model.Subtask{
		{ID: "slarge", TaskID: "t1", TaskName: "large", State: "pending", Status: 1},
	})
	require.NoError(t, err)

	require.NoError(t, dao.SetInput(ctx, "slarge", largeInput))
	require.NoError(t, dao.SetOutputAndState(ctx, "slarge", largeOutput, "succeeded"))

	raw, err := cmd(rc).HGet(ctx, SubtaskKey("", "slarge"), "output").Result()
	require.NoError(t, err)
	assert.True(t, strings.HasPrefix(raw, compressedValuePrefix))
	assert.Less(t, len(raw), len(largeOutput))

	got, err := dao.GetByID(ctx, "slarge")
	require.NoError(t, err)
	require.NotNil(t, got)
	assert.Equal(t, largeInput, got.Input)
	assert.Equal(t, largeOutput, got.Output)
}
