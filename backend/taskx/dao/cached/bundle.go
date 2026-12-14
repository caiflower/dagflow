package cached

import (
	dbv1 "github.com/caiflower/common-tools/db/v1"
	v2 "github.com/caiflower/common-tools/redis/v2"
	"github.com/caiflower/dagflow/taskx/dao"
	"github.com/caiflower/dagflow/taskx/dao/redisd"
	"github.com/caiflower/dagflow/taskx/dao/sqld"
)

// Bundle holds the wired cached DAOs, Store, and Coordinator for the "both" storage backend.
type Bundle struct {
	Store       dao.Store
	Coordinator *Coordinator
	TaskDAO     dao.TaskDAO
	SubtaskDAO  dao.SubtaskDAO
	TaskEdgeDAO dao.TaskEdgeDAO
}

// NewBundle creates a cached DAO bundle backed by sqld (persistence) and redisd (cache).
func NewBundle(
	sqlClient *dbv1.Client,
	tables *sqld.TableConfig,
	redisClient v2.RedisClient,
	keyCfg *redisd.KeyConfig,
	cacheCfg *CacheConfig,
) *Bundle {
	normTables := tables
	if normTables == nil {
		normTables = sqld.DefaultTableConfig()
	} else {
		normTables = normTables.Normalize()
	}
	sqlTask := sqld.NewTaskDAOWithConfig(sqlClient, normTables.Task)
	sqlSubtask := sqld.NewSubtaskDAOWithConfig(sqlClient, normTables.Subtask)
	sqlEdge := sqld.NewTaskEdgeDAOWithConfig(sqlClient, normTables.TaskEdge)
	return NewBundleWithSQLDAOs(sqlTask, sqlSubtask, sqlEdge, redisClient, keyCfg, cacheCfg)
}

// NewBundleWithSQLDAOs creates a cached DAO bundle from existing SQL DAOs and a Redis client.
func NewBundleWithSQLDAOs(
	sqlTask dao.TaskDAO,
	sqlSubtask dao.SubtaskDAO,
	sqlEdge dao.TaskEdgeDAO,
	redisClient v2.RedisClient,
	keyCfg *redisd.KeyConfig,
	cacheCfg *CacheConfig,
) *Bundle {
	normKeys := keyCfg.Normalize()
	normCache := cacheCfg.Normalize()
	scripts := redisd.GetScriptExecutor(redisClient)

	redisTask := redisd.NewTaskDAOWithConfig(redisClient, normKeys)
	redisSubtask := redisd.NewSubtaskDAOWithConfig(redisClient, normKeys)
	redisEdge := redisd.NewTaskEdgeDAOWithConfig(redisClient, normKeys)

	coord := NewCoordinator(redisClient, normKeys, normCache, sqlTask, sqlSubtask, sqlEdge)
	store := newCachedStore(sqlTask.GetStore(), scripts, coord)

	return &Bundle{
		Store:       store,
		Coordinator: coord,
		TaskDAO: &cachedTaskDAO{
			sql:     sqlTask,
			redis:   redisTask,
			client:  redisClient,
			scripts: scripts,
			keyCfg:  normKeys,
			cfg:     normCache,
			store:   store,
			coord:   coord,
		},
		SubtaskDAO: &cachedSubtaskDAO{
			sql:     sqlSubtask,
			redis:   redisSubtask,
			client:  redisClient,
			scripts: scripts,
			keyCfg:  normKeys,
			coord:   coord,
		},
		TaskEdgeDAO: &cachedTaskEdgeDAO{
			sql:     sqlEdge,
			redis:   redisEdge,
			client:  redisClient,
			scripts: scripts,
			keyCfg:  normKeys,
			coord:   coord,
		},
	}
}
