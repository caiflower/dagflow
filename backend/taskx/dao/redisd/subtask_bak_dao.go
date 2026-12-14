package redisd

import (
	"context"

	v2 "github.com/caiflower/common-tools/redis/v2"
	"github.com/caiflower/dagflow/taskx/dao"
	"github.com/caiflower/dagflow/taskx/dao/model"
)

type subtaskBakDAO struct {
	store dao.Store
}

// NewSubtaskBakDAOWithClient creates a no-op Redis SubtaskBakDAO (Redis mode does not maintain archive keys).
func NewSubtaskBakDAOWithClient(client v2.RedisClient) dao.SubtaskBakDAO {
	return NewSubtaskBakDAOWithConfig(client, nil)
}

// NewSubtaskBakDAOWithConfig creates a no-op Redis SubtaskBakDAO.
func NewSubtaskBakDAOWithConfig(client v2.RedisClient, _ *KeyConfig) dao.SubtaskBakDAO {
	return &subtaskBakDAO{store: NewStore(client)}
}

func (d *subtaskBakDAO) GetStore() dao.Store { return d.store }

func (d *subtaskBakDAO) Insert(_ context.Context, _ *model.SubtaskBak) (int64, error) {
	return 0, nil
}

func (d *subtaskBakDAO) BatchInsert(_ context.Context, _ []model.SubtaskBak) (int64, error) {
	return 0, nil
}

func (d *subtaskBakDAO) GetByTaskID(_ context.Context, _ string) ([]model.SubtaskBak, error) {
	return nil, nil
}
