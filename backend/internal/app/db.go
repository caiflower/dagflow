package app

import (
	"context"
	"time"

	dbv1 "github.com/caiflower/common-tools/db/v1"
	ctotel "github.com/caiflower/common-tools/otel"
	"github.com/caiflower/common-tools/pkg/bean"
	"github.com/caiflower/common-tools/pkg/logger"
	"github.com/caiflower/dagflow/internal/config"
	"github.com/caiflower/dagflow/internal/dao"
	"github.com/caiflower/dagflow/internal/dao/model"
	"github.com/caiflower/dagflow/internal/monitor"
	"github.com/caiflower/dagflow/pkg/dbutil"
	"github.com/caiflower/dagflow/taskx/backup"
	taskxModel "github.com/caiflower/dagflow/taskx/dao/model"
	"github.com/caiflower/dagflow/taskx/types"
	"github.com/uptrace/bun/dialect"
)

func (a *App) initDB() {
	dbCfg := config.DefaultConfig.GetDatabaseConfigByName("dagflow")
	if dbCfg == nil {
		logger.Warn("database config 'dagflow' not found, skipping DB init")
		return
	}

	client, err := dbv1.NewDBClient(*dbCfg)
	if err != nil {
		panic("failed to init database: " + err.Error())
	}
	client.DB.AddQueryHook(ctotel.NewQueryHook())
	a.dbClient = client

	bean.SetBeanOverwrite(dbCfg.Name, client)

	ctx := context.Background()
	tableCfg := config.Prop.Tables.Normalized()
	// MySQL index names are table-scoped and match ddl/table.sql; SQLite index names are schema-global.
	idxName := func(table, mysqlName, sqliteSuffix string) string {
		if client.DB.Dialect().Name() == dialect.MySQL {
			return mysqlName
		}
		return "idx_" + table + "_" + sqliteSuffix
	}
	tables := []struct {
		model   interface{}
		name    string
		indexes []dbutil.IndexSpec
	}{
		{
			model: (*model.Flow)(nil),
			name:  tableCfg.Flow,
			indexes: []dbutil.IndexSpec{
				{Name: idxName(tableCfg.Flow, "idx_group_status", "group_status"), Columns: []string{"group_id", "status"}},
				{Name: idxName(tableCfg.Flow, "idx_group_name", "group_name"), Columns: []string{"group_id", "name"}},
				{Name: idxName(tableCfg.Flow, "idx_name", "name"), Columns: []string{"name"}},
				{Name: idxName(tableCfg.Flow, "idx_status", "status"), Columns: []string{"status"}},
			},
		},
		{
			model: (*model.ExecutionRecord)(nil),
			name:  tableCfg.ExecutionRecord,
			indexes: []dbutil.IndexSpec{
				{Name: idxName(tableCfg.ExecutionRecord, "idx_group_idempotency", "group_idempotency"), Columns: []string{"group_id", "idempotency_key"}},
				{Name: idxName(tableCfg.ExecutionRecord, "idx_group_created", "group_created"), Columns: []string{"group_id", "created_at"}},
				{Name: idxName(tableCfg.ExecutionRecord, "idx_flow_created", "flow_created"), Columns: []string{"flow_id", "created_at"}},
				{Name: idxName(tableCfg.ExecutionRecord, "idx_created_at", "created_at"), Columns: []string{"created_at"}},
			},
		},
		{
			model: (*model.SysUser)(nil),
			name:  tableCfg.SysUser,
			indexes: []dbutil.IndexSpec{
				{Name: idxName(tableCfg.SysUser, "uk_username", "username"), Columns: []string{"username"}, Unique: true},
				{Name: idxName(tableCfg.SysUser, "uk_sso_identity", "sso_identity"), Columns: []string{"sso_provider", "sso_subject"}, Unique: true},
				{Name: idxName(tableCfg.SysUser, "idx_status", "status"), Columns: []string{"status"}},
			},
		},
		{
			model: (*model.SysGroup)(nil),
			name:  tableCfg.SysGroup,
			indexes: []dbutil.IndexSpec{
				{Name: idxName(tableCfg.SysGroup, "uk_code", "code"), Columns: []string{"code"}, Unique: true},
				{Name: idxName(tableCfg.SysGroup, "idx_status", "status"), Columns: []string{"status"}},
			},
		},
		{
			model: (*model.SysRole)(nil),
			name:  tableCfg.SysRole,
			indexes: []dbutil.IndexSpec{
				{Name: idxName(tableCfg.SysRole, "uk_group_role_code", "group_role_code"), Columns: []string{"group_id", "code"}, Unique: true},
				{Name: idxName(tableCfg.SysRole, "idx_group_id", "group_id"), Columns: []string{"group_id"}},
			},
		},
		{
			model: (*model.SysRoleMenu)(nil),
			name:  tableCfg.SysRoleMenu,
			indexes: []dbutil.IndexSpec{
				{Name: idxName(tableCfg.SysRoleMenu, "uk_role_menu", "role_menu"), Columns: []string{"role_id", "menu_key"}, Unique: true},
				{Name: idxName(tableCfg.SysRoleMenu, "idx_menu_key", "menu_key"), Columns: []string{"menu_key"}},
			},
		},
		{
			model: (*model.SysUserGroup)(nil),
			name:  tableCfg.SysUserGroup,
			indexes: []dbutil.IndexSpec{
				{Name: idxName(tableCfg.SysUserGroup, "uk_user_group", "user_group"), Columns: []string{"user_id", "group_id"}, Unique: true},
				{Name: idxName(tableCfg.SysUserGroup, "idx_group_id", "group_id"), Columns: []string{"group_id"}},
				{Name: idxName(tableCfg.SysUserGroup, "idx_role_id", "role_id"), Columns: []string{"role_id"}},
			},
		},
		{
			model: (*model.SysAccessKey)(nil),
			name:  tableCfg.SysAccessKey,
			indexes: []dbutil.IndexSpec{
				{Name: idxName(tableCfg.SysAccessKey, "uk_access_key", "access_key"), Columns: []string{"access_key"}, Unique: true},
				{Name: idxName(tableCfg.SysAccessKey, "idx_group_status", "group_status"), Columns: []string{"group_id", "status"}},
			},
		},
		{
			model: (*model.GroupEnvVar)(nil),
			name:  tableCfg.GroupEnvVar,
			indexes: []dbutil.IndexSpec{
				{Name: idxName(tableCfg.GroupEnvVar, "uk_group_env_key", "group_env_key"), Columns: []string{"group_id", "env_key"}, Unique: true},
				{Name: idxName(tableCfg.GroupEnvVar, "idx_group_id", "group_id"), Columns: []string{"group_id"}},
			},
		},
		{
			model: (*taskxModel.Task)(nil),
			name:  tableCfg.Task,
			indexes: []dbutil.IndexSpec{
				{Name: idxName(tableCfg.Task, "idx_state_create_time", "state_create_time"), Columns: []string{"state", "create_time"}},
				{Name: idxName(tableCfg.Task, "idx_shard_state_exec", "shard_state_exec"), Columns: []string{"shard_id", "state", "execute_time"}},
			},
		},
		{
			model: (*taskxModel.Subtask)(nil),
			name:  tableCfg.Subtask,
			indexes: []dbutil.IndexSpec{
				{Name: idxName(tableCfg.Subtask, "idx_task_id", "task_id"), Columns: []string{"task_id"}},
			},
		},
		{
			model: (*taskxModel.TaskEdge)(nil),
			name:  tableCfg.TaskEdge,
			indexes: []dbutil.IndexSpec{
				{Name: idxName(tableCfg.TaskEdge, "idx_task_id", "task_id"), Columns: []string{"task_id"}},
			},
		},
		{
			model: (*taskxModel.TaskBak)(nil),
			name:  tableCfg.TaskBak,
		},
		{
			model: (*taskxModel.SubtaskBak)(nil),
			name:  tableCfg.SubtaskBak,
			indexes: []dbutil.IndexSpec{
				{Name: idxName(tableCfg.SubtaskBak, "idx_task_id", "task_id"), Columns: []string{"task_id"}},
			},
		},
		{
			model: (*taskxModel.TaskEdgeArchive)(nil),
			name:  tableCfg.TaskEdgeArchive,
			indexes: []dbutil.IndexSpec{
				{Name: idxName(tableCfg.TaskEdgeArchive, "idx_task_id", "task_id"), Columns: []string{"task_id"}},
			},
		},
	}
	for _, t := range tables {
		_, err := client.DB.NewCreateTable().
			Model(t.model).
			ModelTableExpr(t.name).
			IfNotExists().
			Exec(ctx)
		if err != nil {
			logger.Errorf("failed to create table %s: %v", t.name, err.Error())
			continue
		}
		if err := dbutil.EnsureIndexes(ctx, client.DB, t.name, t.indexes); err != nil {
			logger.Errorf("failed to create indexes for table %s: %v", t.name, err.Error())
		}
	}

	monTables := monitor.BuiltinTableConfig{
		TaskBucket:    tableCfg.MonitorTaskBucket,
		SubtaskBucket: tableCfg.MonitorSubtaskBucket,
		WorkerBucket:  tableCfg.MonitorWorkerBucket,
	}
	if err := monitor.EnsureBuiltinTables(ctx, client.DB, monTables); err != nil {
		logger.Errorf("failed to create builtin monitor tables: %v", err)
	}

	backupCfg := config.Prop.Backup.TaskxBackupConfig(types.PartitionTable{
		TableName:  tableCfg.ExecutionRecord,
		ColumnName: "created_at",
	})
	if backupCfg.PartitionEnabled {
		partMgr := backup.NewArchivePartitionManager(client, config.Prop.Tables.TaskxTables())
		if err := partMgr.MaintainPartitions(ctx, backupCfg, time.Now()); err != nil {
			panic("failed to maintain MySQL table partitions: " + err.Error())
		}
	}

	dao.InitWithTable(tableCfg.Flow)
	dao.InitExecutionRecordWithTable(tableCfg.ExecutionRecord)
	dao.InitEnvVarWithTable(tableCfg.GroupEnvVar)
	dao.InitAuthWithTables(dao.AuthTableNames{
		SysUser:      tableCfg.SysUser,
		SysGroup:     tableCfg.SysGroup,
		SysRole:      tableCfg.SysRole,
		SysRoleMenu:  tableCfg.SysRoleMenu,
		SysUserGroup: tableCfg.SysUserGroup,
		SysAccessKey: tableCfg.SysAccessKey,
	})

	logger.Info("database initialized successfully")
}
