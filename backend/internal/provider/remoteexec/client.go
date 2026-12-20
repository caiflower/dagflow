package remoteexec

import (
	"fmt"
	"sync"
	"time"

	ctotel "github.com/caiflower/common-tools/otel"
	"github.com/caiflower/common-tools/pkg/logger"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

const defaultBusyCooldown = 1500 * time.Millisecond

type connEntry struct {
	conn *grpc.ClientConn
	refs int
}

type ConnPool struct {
	mu           sync.Mutex
	conns        map[string]*connEntry
	busyUntil    map[string]time.Time
	busyCooldown time.Duration
}

func NewConnPool() *ConnPool {
	return &ConnPool{
		conns:        make(map[string]*connEntry),
		busyUntil:    make(map[string]time.Time),
		busyCooldown: defaultBusyCooldown,
	}
}

// MarkBusy records a short local cooldown for (nodeID, funcName) after a worker-busy rejection.
func (p *ConnPool) MarkBusy(nodeID, funcName string) {
	if p == nil || nodeID == "" {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.busyUntil == nil {
		p.busyUntil = make(map[string]time.Time)
	}
	cd := p.busyCooldown
	if cd <= 0 {
		cd = defaultBusyCooldown
	}
	p.busyUntil[busyKey(nodeID, funcName)] = time.Now().Add(cd)
}

// IsCoolingDown reports whether (nodeID, funcName) recently rejected work due to saturation.
func (p *ConnPool) IsCoolingDown(nodeID, funcName string) bool {
	if p == nil || nodeID == "" {
		return false
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.busyUntil == nil {
		return false
	}
	key := busyKey(nodeID, funcName)
	exp, ok := p.busyUntil[key]
	if !ok {
		return false
	}
	if time.Now().After(exp) {
		delete(p.busyUntil, key)
		return false
	}
	return true
}

func busyKey(nodeID, funcName string) string {
	return nodeID + "|" + funcName
}

func (p *ConnPool) GetConn(address string) (*grpc.ClientConn, error) {
	p.mu.Lock()
	defer p.mu.Unlock()

	entry, ok := p.conns[address]
	if ok {
		entry.refs++
		return entry.conn, nil
	}

	conn, err := grpc.NewClient(address,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithChainUnaryInterceptor(ctotel.NewGRPCUnaryClientInterceptor()),
		grpc.WithChainStreamInterceptor(ctotel.NewGRPCStreamClientInterceptor()),
	)
	if err != nil {
		return nil, fmt.Errorf("dial %s: %w", address, err)
	}

	p.conns[address] = &connEntry{conn: conn, refs: 1}
	return conn, nil
}

func (p *ConnPool) Release(address string) {
	p.mu.Lock()
	defer p.mu.Unlock()

	entry, ok := p.conns[address]
	if !ok {
		return
	}
	entry.refs--
	if entry.refs <= 0 {
		entry.conn.Close()
		delete(p.conns, address)
	}
}

// Order returns the graceful shutdown order (after TaskxDaemon, before DB/Redis).
func (p *ConnPool) Order() int {
	return 500
}

func (p *ConnPool) Close() {
	p.mu.Lock()
	defer p.mu.Unlock()
	logger.Info("remote_executor closing all connections")
	for addr, entry := range p.conns {
		entry.conn.Close()
		delete(p.conns, addr)
	}
}
