package redisd

import (
	"context"

	v2 "github.com/caiflower/common-tools/redis/v2"
	"github.com/caiflower/dagflow/taskx/dao"
	"github.com/caiflower/dagflow/taskx/dao/model"
)

type taskBakDAO struct {
	store dao.Store
}

// NewTaskBakDAOWithClient creates a no-op Redis TaskBakDAO (Redis mode does not maintain archive keys).
func NewTaskBakDAOWithClient(client v2.RedisClient) dao.TaskBakDAO {
	return NewTaskBakDAOWithConfig(client, nil)
}

// NewTaskBakDAOWithConfig creates a no-op Redis TaskBakDAO.
func NewTaskBakDAOWithConfig(client v2.RedisClient, _ *KeyConfig) dao.TaskBakDAO {
	return &taskBakDAO{store: NewStore(client)}
}

func (d *taskBakDAO) GetStore() dao.Store { return d.store }

func (d *taskBakDAO) Insert(_ context.Context, _ *model.TaskBak) (int64, error) {
	return 0, nil
}

func (d *taskBakDAO) BatchInsert(_ context.Context, _ []model.TaskBak) (int64, error) {
	return 0, nil
}

func (d *taskBakDAO) GetByID(_ context.Context, _ string) (*model.TaskBak, error) {
	return nil, nil
}

func (d *taskBakDAO) GetByIDs(_ context.Context, _ []string) ([]model.TaskBak, error) {
	return nil, nil
}
