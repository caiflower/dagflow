package redisd

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/caiflower/common-tools/pkg/basic"
	v2 "github.com/caiflower/common-tools/redis/v2"
	"github.com/caiflower/dagflow/taskx/dao/model"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func setupSlotTestRedis(t *testing.T) (*miniredis.Miniredis, v2.RedisClient) {
	t.Helper()
	mr := miniredis.RunT(t)
	client, err := v2.NewRedisClient(v2.Config{Addrs: []string{mr.Addr()}})
	require.NoError(t, err)
	t.Cleanup(func() {
		EvictScriptExecutor(client)
		client.Close()
	})
	return mr, client
}

// TestHashSlot_CRC16AndHashTags verifies Redis Cluster slot calculation and hash tag extraction.
func TestHashSlot_CRC16AndHashTags(t *testing.T) {
	// Standard CRC16-CCITT("123456789") = 0x31C3 = 12739.
	assert.Equal(t, uint16(12739), HashSlot("123456789"))
	assert.Equal(t, HashSlot("{user1000}.following"), HashSlot("{user1000}.followers"))
	assert.Equal(t, HashSlot("taskx:task:{t-1}"), HashSlot("taskx:task:{t-1}:subtasks"))
	assert.Equal(t, HashSlot("taskx:task:{t-1}"), HashSlot("taskx:task:{t-1}:edges"))
	// Empty braces are ignored per Redis Cluster spec.
	assert.NotEqual(t, HashSlot("foo{}bar"), HashSlot(""))
}

// TestScriptExecutor_HSetIfExists_PreventsPartialHash verifies conditional updates skip missing keys.
func TestScriptExecutor_HSetIfExists_PreventsPartialHash(t *testing.T) {
	mr, client := setupSlotTestRedis(t)
	ctx := context.Background()
	exec := GetScriptExecutor(client)

	updated, err := exec.HSetIfExists(ctx, "taskx:task:{missing}", "worker", "w1", "state", "running")
	require.NoError(t, err)
	assert.Equal(t, int64(0), updated)
	assert.False(t, mr.Exists("taskx:task:{missing}"))

	mr.HSet("taskx:task:{t1}", "id", "t1", "worker", "", "state", "pending")
	updated, err = exec.HSetIfExists(ctx, "taskx:task:{t1}", "worker", "w1", "state", "running")
	require.NoError(t, err)
	assert.Equal(t, int64(1), updated)
	assert.Equal(t, "w1", mr.HGet("taskx:task:{t1}", "worker"))
	assert.Equal(t, "running", mr.HGet("taskx:task:{t1}", "state"))
}

// TestScriptExecutor_UnlockIfOwner verifies compare-and-delete lock release semantics.
func TestScriptExecutor_UnlockIfOwner(t *testing.T) {
	mr, client := setupSlotTestRedis(t)
	ctx := context.Background()
	exec := GetScriptExecutor(client)

	mr.Set("taskx:lock", "owner-A")
	deleted, err := exec.UnlockIfOwner(ctx, "taskx:lock", "owner-B")
	require.NoError(t, err)
	assert.Equal(t, int64(0), deleted)
	assert.True(t, mr.Exists("taskx:lock"))

	deleted, err = exec.UnlockIfOwner(ctx, "taskx:lock", "owner-A")
	require.NoError(t, err)
	assert.Equal(t, int64(1), deleted)
	assert.False(t, mr.Exists("taskx:lock"))
}

// TestScriptExecutor_ExpirePersistDeleteBundle verifies bundle TTL, persist, and deletion via Lua.
func TestScriptExecutor_ExpirePersistDeleteBundle(t *testing.T) {
	mr, client := setupSlotTestRedis(t)
	ctx := context.Background()
	keyCfg := DefaultKeyConfig()
	exec := GetScriptExecutor(client)

	taskDAO := NewTaskDAOWithConfig(client, keyCfg)
	subDAO := NewSubtaskDAOWithConfig(client, keyCfg)
	edgeDAO := NewTaskEdgeDAOWithConfig(client, keyCfg)

	_, err := taskDAO.Insert(ctx, &model.Task{
		ID: "t-bundle", TaskName: "demo", State: "pending", Status: 1, ShardID: 3,
		ExecuteTime: basic.NewFromTime(time.Now().Add(-time.Minute)),
	})
	require.NoError(t, err)
	_, err = subDAO.BatchInsert(ctx, []model.Subtask{
		{ID: "s-1", TaskID: "t-bundle", TaskName: "step1", State: "pending", Status: 1},
	})
	require.NoError(t, err)
	_, err = edgeDAO.BatchInsert(ctx, []model.TaskEdge{
		{ID: "e-1", TaskID: "t-bundle", FromSubtaskID: "s-1", ToSubtaskID: "s-2"},
	})
	require.NoError(t, err)

	require.NoError(t, exec.ExpireTaskBundle(ctx, keyCfg.Prefix, "t-bundle", 60))
	assert.True(t, mr.TTL(TaskKey(keyCfg.Prefix, "t-bundle")) > 0)
	assert.True(t, mr.TTL(SubtaskKey(keyCfg.Prefix, "s-1")) > 0)
	assert.True(t, mr.TTL(EdgeIndexKey(keyCfg.Prefix, "t-bundle")) > 0)

	require.NoError(t, exec.PersistTaskBundle(ctx, keyCfg.Prefix, "t-bundle"))
	assert.Equal(t, time.Duration(0), mr.TTL(TaskKey(keyCfg.Prefix, "t-bundle")))
	assert.Equal(t, time.Duration(0), mr.TTL(SubtaskKey(keyCfg.Prefix, "s-1")))
	assert.Equal(t, time.Duration(0), mr.TTL(EdgeIndexKey(keyCfg.Prefix, "t-bundle")))

	require.NoError(t, exec.DeleteTaskBundle(ctx, keyCfg.Prefix, "t-bundle", 3))
	assert.False(t, mr.Exists(TaskKey(keyCfg.Prefix, "t-bundle")))
	assert.False(t, mr.Exists(SubtaskKey(keyCfg.Prefix, "s-1")))
	assert.False(t, mr.Exists(SubtaskIndexKey(keyCfg.Prefix, "t-bundle")))
	assert.False(t, mr.Exists(EdgeIndexKey(keyCfg.Prefix, "t-bundle")))
}

// TestScriptExecutor_EmptyEdgesAndTodoSentinel verifies empty edge JSON array hit detection and todo warmup sentinel.
func TestScriptExecutor_EmptySentinelAndTodoSentinel(t *testing.T) {
	mr, client := setupSlotTestRedis(t)
	ctx := context.Background()
	keyCfg := DefaultKeyConfig()
	exec := GetScriptExecutor(client)

	hit, edges, err := GetEdgesByTaskIDWithHit(ctx, client, keyCfg, "t-empty")
	require.NoError(t, err)
	assert.False(t, hit)
	assert.Empty(t, edges)

	cmds, err := BuildEdgeInsertCmds(keyCfg, "t-empty", nil)
	require.NoError(t, err)
	require.NoError(t, exec.ExecBatch(ctx, cmds))

	hit, edges, err = GetEdgesByTaskIDWithHit(ctx, client, keyCfg, "t-empty")
	require.NoError(t, err)
	assert.True(t, hit)
	assert.Empty(t, edges)

	sentinel := keyCfg.Prefix + ":cache:warmed"
	warmed, _, err := GetTodoTasksByShardsWithSentinel(ctx, client, keyCfg, []int32{0}, []string{"pending"}, basic.NewFromTime(time.Now()), 10, sentinel)
	require.NoError(t, err)
	assert.False(t, warmed)

	mr.Set(sentinel, "1")
	warmed, tasks, err := GetTodoTasksByShardsWithSentinel(ctx, client, keyCfg, []int32{0}, []string{"pending"}, basic.NewFromTime(time.Now()), 10, sentinel)
	require.NoError(t, err)
	assert.True(t, warmed)
	assert.Empty(t, tasks)
}

// TestScriptExecutor_ClusterModePathsAndChunking verifies slot-bucketed cluster execution and batch chunking (>200 cmds).
func TestScriptExecutor_ClusterModePathsAndChunking(t *testing.T) {
	mr, client := setupSlotTestRedis(t)
	ctx := context.Background()
	keyCfg := DefaultKeyConfig()

	base := GetScriptExecutor(client)
	clusterExec := &ScriptExecutor{
		client:    base.client,
		manager:   base.manager,
		isCluster: true,
	}

	// Chunked ExecBatch with > maxBatchCmds commands across different slots.
	cmds := make([]RedisCmd, 0, 260)
	keys := make([]string, 0, 260)
	for i := 0; i < 260; i++ {
		k := fmt.Sprintf("taskx:task:{c-%d}", i)
		keys = append(keys, k)
		cmds = append(cmds, HSetCmd(k, map[string]string{"id": fmt.Sprintf("c-%d", i), "state": "pending", "status": "1"}))
	}
	require.NoError(t, clusterExec.ExecBatch(ctx, cmds))

	// HGetAllBatch in cluster mode preserves exact input key order across slots.
	maps, err := clusterExec.HGetAllBatch(ctx, keys[:5])
	require.NoError(t, err)
	require.Len(t, maps, 5)
	for i := 0; i < 5; i++ {
		assert.Equal(t, fmt.Sprintf("c-%d", i), maps[i]["id"])
	}

	// GetByIndex, GetTodoByShards, ExpireTaskBundle, PersistTaskBundle, DeleteTaskBundle in cluster mode.
	edgeCmds, err := BuildEdgeInsertCmds(keyCfg, "c-0", []model.TaskEdge{
		{ID: "ce-1", TaskID: "c-0", FromSubtaskID: "cs-1", ToSubtaskID: "cs-2", EdgeType: "control"},
	})
	require.NoError(t, err)
	batchCmds := append([]RedisCmd{
		{Key: SubtaskIndexKey(keyCfg.Prefix, "c-0"), Args: []interface{}{"SADD", SubtaskIndexKey(keyCfg.Prefix, "c-0"), "cs-1"}},
		HSetCmd(SubtaskKey(keyCfg.Prefix, "cs-1"), map[string]string{"id": "cs-1", "taskID": "c-0", "status": "1"}),
		{Key: TodoShardSetKey(keyCfg.Prefix, 2), Args: []interface{}{"ZADD", TodoShardSetKey(keyCfg.Prefix, 2), "100", "c-0"}},
	}, edgeCmds...)
	require.NoError(t, clusterExec.ExecBatch(ctx, batchCmds))

	hit, items, err := clusterExec.GetByIndex(ctx, SubtaskIndexKey(keyCfg.Prefix, "c-0"), keyCfg.Prefix+":subtask:{", "}")
	require.NoError(t, err)
	assert.True(t, hit)
	require.Len(t, items, 1)
	assert.Equal(t, "cs-1", items[0]["id"])

	mr.Set(keyCfg.Prefix+":cache:warmed", "1")
	warmed, todo, err := clusterExec.GetTodoByShards(ctx, []string{TodoShardSetKey(keyCfg.Prefix, 2)}, 200, 10, 5, keyCfg.Prefix+":task:{", "}", keyCfg.Prefix+":cache:warmed", []string{"pending"})
	require.NoError(t, err)
	assert.True(t, warmed)
	require.Len(t, todo, 1)
	assert.Equal(t, "c-0", todo[0]["id"])

	require.NoError(t, clusterExec.ExpireTaskBundle(ctx, keyCfg.Prefix, "c-0", 60))
	assert.True(t, mr.TTL(TaskKey(keyCfg.Prefix, "c-0")) > 0)
	assert.True(t, mr.TTL(SubtaskKey(keyCfg.Prefix, "cs-1")) > 0)
	assert.True(t, mr.TTL(EdgeIndexKey(keyCfg.Prefix, "c-0")) > 0)

	require.NoError(t, clusterExec.PersistTaskBundle(ctx, keyCfg.Prefix, "c-0"))
	assert.Equal(t, time.Duration(0), mr.TTL(TaskKey(keyCfg.Prefix, "c-0")))
	assert.Equal(t, time.Duration(0), mr.TTL(EdgeIndexKey(keyCfg.Prefix, "c-0")))

	require.NoError(t, clusterExec.DeleteTaskBundle(ctx, keyCfg.Prefix, "c-0", 2))
	assert.False(t, mr.Exists(TaskKey(keyCfg.Prefix, "c-0")))
	assert.False(t, mr.Exists(SubtaskKey(keyCfg.Prefix, "cs-1")))
	assert.False(t, mr.Exists(EdgeIndexKey(keyCfg.Prefix, "c-0")))
}

// TestTaskDAO_SetStateInsideRunInTx_MaintainsZSet verifies redisd SetState updates todo ZSET inside RunInTx.
func TestTaskDAO_SetStateInsideRunInTx_MaintainsZSet(t *testing.T) {
	_, client := setupSlotTestRedis(t)
	ctx := context.Background()
	keyCfg := DefaultKeyConfig()
	taskDAO := NewTaskDAOWithConfig(client, keyCfg)
	now := basic.NewFromTime(time.Now().Add(-time.Minute))

	// Insert + SetState("succeeded") in the same RunInTx must remove the task from the todo shard ZSET.
	err := taskDAO.GetStore().RunInTx(ctx, func(txCtx context.Context) error {
		if _, err := taskDAO.Insert(txCtx, &model.Task{
			ID: "tx-zset-1", TaskName: "demo", State: "pending", Status: 1, ShardID: 5,
			CreateTime: now, ExecuteTime: now,
		}); err != nil {
			return err
		}
		_, err := taskDAO.SetState(txCtx, "tx-zset-1", "succeeded")
		return err
	})
	require.NoError(t, err)

	members, err := client.Cmd().ZRange(ctx, TodoShardSetKey(keyCfg.Prefix, 5), 0, -1).Result()
	require.NoError(t, err)
	assert.NotContains(t, members, "tx-zset-1")

	// SetState("pending") in RunInTx must re-add the task to its shard ZSET.
	err = taskDAO.GetStore().RunInTx(ctx, func(txCtx context.Context) error {
		_, err := taskDAO.SetState(txCtx, "tx-zset-1", "pending")
		return err
	})
	require.NoError(t, err)

	members, err = client.Cmd().ZRange(ctx, TodoShardSetKey(keyCfg.Prefix, 5), 0, -1).Result()
	require.NoError(t, err)
	assert.Contains(t, members, "tx-zset-1")
}
