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
	"github.com/caiflower/dagflow/taskx/backup"
	taskxModel "github.com/caiflower/dagflow/taskx/dao/model"
	"github.com/caiflower/dagflow/taskx/types"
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
	tables := []struct {
		model interface{}
		name  string
	}{
		{(*model.Flow)(nil), tableCfg.Flow},
		{(*model.ExecutionRecord)(nil), tableCfg.ExecutionRecord},
		{(*taskxModel.Task)(nil), tableCfg.Task},
		{(*taskxModel.Subtask)(nil), tableCfg.Subtask},
		{(*taskxModel.TaskEdge)(nil), tableCfg.TaskEdge},
		{(*taskxModel.TaskBak)(nil), tableCfg.TaskBak},
		{(*taskxModel.SubtaskBak)(nil), tableCfg.SubtaskBak},
		{(*taskxModel.TaskEdgeArchive)(nil), tableCfg.TaskEdgeArchive},
	}
	for _, t := range tables {
		_, err := client.DB.NewCreateTable().
			Model(t.model).
			ModelTableExpr(t.name).
			IfNotExists().
			Exec(ctx)
		if err != nil {
			logger.Errorf("failed to create table %s: %v", t.name, err.Error())
		}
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

	logger.Info("database initialized successfully")
}
