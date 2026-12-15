package cached

import (
	"context"

	"github.com/caiflower/common-tools/pkg/logger"
	"github.com/caiflower/dagflow/taskx/dao"
	"github.com/caiflower/dagflow/taskx/dao/redisd"
)

type txBufferKey struct{}

type txEntry struct {
	cmds       []redisd.RedisCmd
	imperative func(ctx context.Context) error
}

type txBuffer struct {
	entries []txEntry
}

func (b *txBuffer) addCmds(cmds ...redisd.RedisCmd) {
	if len(cmds) == 0 {
		return
	}
	b.entries = append(b.entries, txEntry{cmds: cmds})
}

func (b *txBuffer) addImperative(op func(ctx context.Context) error) {
	if op == nil {
		return
	}
	b.entries = append(b.entries, txEntry{imperative: op})
}

func txBufferFromContext(ctx context.Context) *txBuffer {
	if v := ctx.Value(txBufferKey{}); v != nil {
		if buf, ok := v.(*txBuffer); ok {
			return buf
		}
	}
	return nil
}

// isExternalTx reports whether ctx carries a SQL transaction not started by cachedStore.RunInTx.
func isExternalTx(ctx context.Context) bool {
	return dao.TxFromContext(ctx) != nil && txBufferFromContext(ctx) == nil
}

func syncCmds(ctx context.Context, scripts *redisd.ScriptExecutor, coord *Coordinator, cmds []redisd.RedisCmd) {
	if buf := txBufferFromContext(ctx); buf != nil {
		buf.addCmds(cmds...)
		return
	}
	if !coord.CanUseCache(ctx) {
		coord.MarkDirty()
		return
	}
	if err := scripts.ExecBatch(ctx, cmds); err != nil {
		coord.MarkDegraded(err)
	}
}

func syncOp(ctx context.Context, coord *Coordinator, op func(context.Context) error) {
	if buf := txBufferFromContext(ctx); buf != nil {
		buf.addImperative(op)
		return
	}
	if !coord.CanUseCache(ctx) {
		coord.MarkDirty()
		return
	}
	if err := op(ctx); err != nil {
		coord.MarkDegraded(err)
	}
}

func expireCmd(key string, ttlSec int64) redisd.RedisCmd {
	return redisd.RedisCmd{Key: key, Args: []interface{}{"EXPIRE", key, ttlSec}}
}

func missingIDs[T any](ids []string, items []T, idOf func(T) string) []string {
	found := make(map[string]struct{}, len(items))
	for _, item := range items {
		found[idOf(item)] = struct{}{}
	}
	var missing []string
	for _, id := range ids {
		if _, ok := found[id]; !ok {
			missing = append(missing, id)
		}
	}
	return missing
}

// cachedStore coordinates SQL transactions with post-commit Redis Lua flushes in strict FIFO order.
type cachedStore struct {
	sqlStore dao.Store
	scripts  *redisd.ScriptExecutor
	coord    *Coordinator
}

func newCachedStore(sqlStore dao.Store, scripts *redisd.ScriptExecutor, coord *Coordinator) *cachedStore {
	return &cachedStore{
		sqlStore: sqlStore,
		scripts:  scripts,
		coord:    coord,
	}
}

// RunInTx executes fn inside a SQL transaction and replays buffered Redis ops in FIFO order only after SQL commit.
func (s *cachedStore) RunInTx(ctx context.Context, fn func(ctx context.Context) error) error {
	if txBufferFromContext(ctx) != nil {
		return s.sqlStore.RunInTx(ctx, fn)
	}

	buf := &txBuffer{}
	txCtx := context.WithValue(ctx, txBufferKey{}, buf)

	if err := s.sqlStore.RunInTx(txCtx, fn); err != nil {
		return err
	}
	if len(buf.entries) == 0 {
		return nil
	}
	if !s.coord.CanUseCache(ctx) {
		s.coord.MarkDirty()
		return nil
	}

	var pending []redisd.RedisCmd
	flushPending := func() error {
		if len(pending) == 0 {
			return nil
		}
		err := s.scripts.ExecBatch(ctx, pending)
		pending = pending[:0]
		return err
	}

	for _, entry := range buf.entries {
		if len(entry.cmds) > 0 {
			pending = append(pending, entry.cmds...)
			continue
		}
		// Flush preceding batch commands before imperative ops so keys exist in Redis in exact FIFO order.
		if err := flushPending(); err != nil {
			logger.Debugf("[cachedStore] post-commit Redis batch_exec failed: %v", err)
			s.coord.MarkDegraded(err)
			return nil
		}
		if err := entry.imperative(ctx); err != nil {
			logger.Debugf("[cachedStore] post-commit Redis op failed: %v", err)
			s.coord.MarkDegraded(err)
			return nil
		}
	}
	if err := flushPending(); err != nil {
		logger.Debugf("[cachedStore] post-commit Redis batch_exec failed: %v", err)
		s.coord.MarkDegraded(err)
	}
	return nil
}
