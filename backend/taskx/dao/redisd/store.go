package redisd

import (
	"context"

	v2 "github.com/caiflower/common-tools/redis/v2"
	"github.com/caiflower/dagflow/taskx/dao"
)

// redisStore implements dao.Store for Redis using ScriptManager Lua batch execution.
type redisStore struct {
	client  v2.RedisClient
	scripts *ScriptExecutor
}

// CmdBatch collects Redis commands inside a RunInTx boundary for atomic Lua execution.
type CmdBatch struct {
	Cmds []RedisCmd
}

// Add appends one or more commands to the batch.
func (b *CmdBatch) Add(cmds ...RedisCmd) {
	b.Cmds = append(b.Cmds, cmds...)
}

type batchKey struct{}

// WithBatchContext attaches a CmdBatch to ctx so DAO writes queue commands instead of executing immediately.
func WithBatchContext(ctx context.Context, batch *CmdBatch) context.Context {
	return context.WithValue(ctx, batchKey{}, batch)
}

// BatchFromContext retrieves an active CmdBatch from ctx, or nil if none is present.
func BatchFromContext(ctx context.Context) *CmdBatch {
	if b := ctx.Value(batchKey{}); b != nil {
		if batch, ok := b.(*CmdBatch); ok {
			return batch
		}
	}
	return nil
}

// NewStore creates a Redis-backed Store.
func NewStore(client v2.RedisClient) dao.Store {
	return &redisStore{
		client:  client,
		scripts: GetScriptExecutor(client),
	}
}

// RunInTx collects all commands produced by fn and executes them via Lua batch_exec.
func (s *redisStore) RunInTx(ctx context.Context, fn func(ctx context.Context) error) error {
	if existing := BatchFromContext(ctx); existing != nil {
		return fn(ctx)
	}

	batch := &CmdBatch{}
	txCtx := WithBatchContext(ctx, batch)
	if err := fn(txCtx); err != nil {
		return err
	}
	return s.scripts.ExecBatch(ctx, batch.Cmds)
}
