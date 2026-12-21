package sdk

import (
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"

	dagflowpb "github.com/caiflower/dagflow/api/proto/dagflow"
	pb "github.com/caiflower/dagflow/api/proto/remoteexec"
)

type Config struct {
	NodeID              string
	EngineAddr          string
	ListenAddr          string
	AccessKey           string // optional AK for group-scoped engine auth
	SecretKey           string // optional SK paired with AccessKey
	MaxConcurrency      int    // optional cap on total concurrent sync+async handlers (0 = unlimited)
	MaxAsyncConcurrency int    // optional cap on concurrent async Submit handlers (0 = unlimited)
}

// RegisterOption configures per-function handler behavior such as concurrency limits.
type RegisterOption func(*handlerConfig)

type handlerConfig struct {
	maxConcurrency int
}

// WithMaxConcurrency sets a per-function concurrency cap for the registered handler (0 = unlimited).
func WithMaxConcurrency(n int) RegisterOption {
	return func(cfg *handlerConfig) {
		if n > 0 {
			cfg.maxConcurrency = n
		}
	}
}

type funcLimiter struct {
	max    int32
	sem    chan struct{}
	active atomic.Int32
}

type SDK struct {
	config         Config
	handlers       map[string]HandlerFunc
	funcLimiters   map[string]*funcLimiter
	mu             sync.RWMutex
	server         *grpc.Server
	engineConn     *grpc.ClientConn
	registryClient pb.NodeRegistryClient
	execClient     dagflowpb.ExecutionServiceClient
	asyncWG        sync.WaitGroup
	hbWG           sync.WaitGroup
	nodeSem        chan struct{}
	asyncSem       chan struct{}
	activeCount    atomic.Int32
	hbTrigger      chan struct{}
	shutdownCtx    context.Context
	shutdownCancel context.CancelFunc
}

type HandlerFunc func(ctx context.Context, raw []byte) ([]byte, error)

func New(cfg Config) *SDK {
	sCtx, sCancel := context.WithCancel(context.Background())
	var nodeSem chan struct{}
	if cfg.MaxConcurrency > 0 {
		nodeSem = make(chan struct{}, cfg.MaxConcurrency)
	}
	var asyncSem chan struct{}
	if cfg.MaxAsyncConcurrency > 0 {
		asyncSem = make(chan struct{}, cfg.MaxAsyncConcurrency)
	}
	return &SDK{
		config:         cfg,
		handlers:       make(map[string]HandlerFunc),
		funcLimiters:   make(map[string]*funcLimiter),
		nodeSem:        nodeSem,
		asyncSem:       asyncSem,
		hbTrigger:      make(chan struct{}, 1),
		shutdownCtx:    sCtx,
		shutdownCancel: sCancel,
	}
}

func Register[In, Out any](s *SDK, name string, fn func(ctx context.Context, input In) (Out, error), opts ...RegisterOption) {
	var hcfg handlerConfig
	for _, opt := range opts {
		if opt != nil {
			opt(&hcfg)
		}
	}
	var sem chan struct{}
	if hcfg.maxConcurrency > 0 {
		sem = make(chan struct{}, hcfg.maxConcurrency)
	}
	wrapper := func(ctx context.Context, raw []byte) ([]byte, error) {
		var in In
		if len(raw) > 0 {
			if err := json.Unmarshal(raw, &in); err != nil {
				return nil, fmt.Errorf("unmarshal input: %w", err)
			}
		}
		out, err := fn(ctx, in)
		if err != nil {
			return nil, err
		}
		data, err := json.Marshal(out)
		if err != nil {
			return nil, fmt.Errorf("marshal output: %w", err)
		}
		return data, nil
	}
	s.mu.Lock()
	s.handlers[name] = wrapper
	s.funcLimiters[name] = &funcLimiter{
		max: int32(hcfg.maxConcurrency),
		sem: sem,
	}
	s.mu.Unlock()
}

func (s *SDK) Start(ctx context.Context) error {
	lis, err := net.Listen("tcp", s.config.ListenAddr)
	if err != nil {
		return fmt.Errorf("listen %s: %w", s.config.ListenAddr, err)
	}

	s.server = grpc.NewServer()
	pb.RegisterRemoteExecutorServer(s.server, &ExecutorServer{Sdk: s})

	go func() {
		s.server.Serve(lis)
	}()

	funcs := s.functionList()
	if err := s.registerWithEngine(ctx, funcs); err != nil {
		s.server.Stop()
		s.closeEngineConn()
		return fmt.Errorf("register with engine: %w", err)
	}

	s.hbWG.Add(1)
	go func() {
		defer s.hbWG.Done()
		s.heartbeatLoop(ctx)
	}()

	<-ctx.Done()
	s.server.GracefulStop()
	// Cancel in-flight async handlers so graceful shutdown does not hang indefinitely.
	s.shutdownCancel()
	s.asyncWG.Wait()
	s.hbWG.Wait()
	s.closeEngineConn()
	return nil
}

func (s *SDK) functionList() []string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	funcs := make([]string, 0, len(s.handlers))
	for name := range s.handlers {
		funcs = append(funcs, name)
	}
	return funcs
}

func (s *SDK) funcMaxConcurrencyMap() map[string]int32 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if len(s.funcLimiters) == 0 {
		return nil
	}
	out := make(map[string]int32)
	for name, fl := range s.funcLimiters {
		if fl != nil && fl.max > 0 {
			out[name] = fl.max
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

func (s *SDK) funcActiveCountsMap() map[string]int32 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if len(s.funcLimiters) == 0 {
		return nil
	}
	out := make(map[string]int32)
	for name, fl := range s.funcLimiters {
		if fl != nil {
			if c := fl.active.Load(); c > 0 {
				out[name] = c
			}
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

func (s *SDK) triggerHeartbeat() {
	if s.hbTrigger == nil {
		return
	}
	select {
	case s.hbTrigger <- struct{}{}:
	default:
	}
}

// acquireSlot enforces per-function, async-subpool, and node-level concurrency limits without blocking.
func (s *SDK) acquireSlot(funcName string, isAsync bool) (func(), string) {
	s.mu.RLock()
	fl := s.funcLimiters[funcName]
	s.mu.RUnlock()

	if fl != nil && fl.sem != nil {
		select {
		case fl.sem <- struct{}{}:
		default:
			s.triggerHeartbeat()
			return nil, fmt.Sprintf("worker busy: function %q max concurrency (%d) reached", funcName, fl.max)
		}
	}

	if isAsync && s.asyncSem != nil {
		select {
		case s.asyncSem <- struct{}{}:
		default:
			if fl != nil && fl.sem != nil {
				<-fl.sem
			}
			s.triggerHeartbeat()
			return nil, "worker busy: max async concurrency reached"
		}
	}

	if s.nodeSem != nil {
		select {
		case s.nodeSem <- struct{}{}:
		default:
			if isAsync && s.asyncSem != nil {
				<-s.asyncSem
			}
			if fl != nil && fl.sem != nil {
				<-fl.sem
			}
			s.triggerHeartbeat()
			return nil, fmt.Sprintf("worker busy: node max concurrency (%d) reached", s.config.MaxConcurrency)
		}
	}

	activeAfter := s.activeCount.Add(1)
	var funcActiveAfter int32
	if fl != nil {
		funcActiveAfter = fl.active.Add(1)
	}
	if (s.config.MaxConcurrency > 0 && int(activeAfter) >= s.config.MaxConcurrency) ||
		(fl != nil && fl.max > 0 && funcActiveAfter >= fl.max) {
		s.triggerHeartbeat()
	}

	var once sync.Once
	release := func() {
		once.Do(func() {
			prevNode := s.activeCount.Add(-1) + 1
			var prevFunc int32
			if fl != nil {
				prevFunc = fl.active.Add(-1) + 1
			}
			if s.nodeSem != nil {
				<-s.nodeSem
			}
			if isAsync && s.asyncSem != nil {
				<-s.asyncSem
			}
			if fl != nil && fl.sem != nil {
				<-fl.sem
			}
			if (s.config.MaxConcurrency > 0 && int(prevNode) >= s.config.MaxConcurrency) ||
				(fl != nil && fl.max > 0 && prevFunc >= fl.max) {
				s.triggerHeartbeat()
			}
		})
	}
	return release, ""
}

func (s *SDK) getEngineConnLocked() (*grpc.ClientConn, error) {
	if s.engineConn != nil {
		return s.engineConn, nil
	}
	if s.config.EngineAddr == "" {
		return nil, fmt.Errorf("sdk EngineAddr is empty")
	}
	opts := []grpc.DialOption{
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	}
	if s.config.AccessKey != "" && s.config.SecretKey != "" {
		opts = append(opts, grpc.WithUnaryInterceptor(akskUnaryClientInterceptor(s.config.AccessKey, s.config.SecretKey)))
	}
	conn, err := grpc.NewClient(s.config.EngineAddr, opts...)
	if err != nil {
		return nil, fmt.Errorf("dial engine %s: %w", s.config.EngineAddr, err)
	}
	s.engineConn = conn
	return conn, nil
}

func akskUnaryClientInterceptor(accessKey, secretKey string) grpc.UnaryClientInterceptor {
	return func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		ts := strconv.FormatInt(time.Now().Unix(), 10)
		nonceBytes := make([]byte, 8)
		_, _ = rand.Read(nonceBytes)
		nonce := hex.EncodeToString(nonceBytes)

		payload := "GRPC\n" + method + "\n" + ts + "\n" + nonce
		mac := hmac.New(sha256.New, []byte(secretKey))
		mac.Write([]byte(payload))
		sig := hex.EncodeToString(mac.Sum(nil))

		ctx = metadata.AppendToOutgoingContext(ctx,
			"x-access-key", accessKey,
			"x-timestamp", ts,
			"x-nonce", nonce,
			"x-signature", sig,
		)
		return invoker(ctx, method, req, reply, cc, opts...)
	}
}

func (s *SDK) nodeRegistryClient() (pb.NodeRegistryClient, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.registryClient != nil {
		return s.registryClient, nil
	}
	conn, err := s.getEngineConnLocked()
	if err != nil {
		return nil, err
	}
	s.registryClient = pb.NewNodeRegistryClient(conn)
	return s.registryClient, nil
}

func (s *SDK) closeEngineConn() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.engineConn != nil {
		_ = s.engineConn.Close()
		s.engineConn = nil
		s.registryClient = nil
		s.execClient = nil
	}
}

func (s *SDK) registerWithEngine(ctx context.Context, funcs []string) error {
	client, err := s.nodeRegistryClient()
	if err != nil {
		return err
	}
	_, err = client.Register(ctx, &pb.RegisterRequest{
		NodeId:             s.config.NodeID,
		Address:            s.config.ListenAddr,
		Functions:          funcs,
		MaxConcurrency:     int32(s.config.MaxConcurrency),
		FuncMaxConcurrency: s.funcMaxConcurrencyMap(),
	})
	return err
}

func (s *SDK) sendHeartbeat(ctx context.Context) {
	client, err := s.nodeRegistryClient()
	if err != nil {
		return
	}
	hbCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	_, err = client.Heartbeat(hbCtx, &pb.HeartbeatRequest{
		NodeId:           s.config.NodeID,
		ActiveCount:      s.activeCount.Load(),
		FuncActiveCounts: s.funcActiveCountsMap(),
	})
	cancel()
	if err != nil && strings.Contains(err.Error(), "not found") {
		regCtx, regCancel := context.WithTimeout(ctx, 5*time.Second)
		_ = s.registerWithEngine(regCtx, s.functionList())
		regCancel()
	}
}

func (s *SDK) heartbeatLoop(ctx context.Context) {
	ticker := time.NewTicker(10 * time.Second)
	defer ticker.Stop()

	const minTriggeredInterval = 1 * time.Second
	var lastSent time.Time

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			s.sendHeartbeat(ctx)
			lastSent = time.Now()
		case <-s.hbTrigger:
			if time.Since(lastSent) < minTriggeredInterval {
				continue
			}
			s.sendHeartbeat(ctx)
			lastSent = time.Now()
		}
	}
}

// ExecutorServer implements the gRPC RemoteExecutor service, dispatching
// calls to registered SDK handler functions.
type ExecutorServer struct {
	pb.UnimplementedRemoteExecutorServer
	Sdk *SDK
}

func (s *ExecutorServer) Execute(ctx context.Context, req *pb.ExecuteRequest) (*pb.ExecuteResponse, error) {
	s.Sdk.mu.RLock()
	handler, ok := s.Sdk.handlers[req.FuncName]
	s.Sdk.mu.RUnlock()

	if !ok {
		return &pb.ExecuteResponse{Error: fmt.Sprintf("function %q not registered", req.FuncName)}, nil
	}

	release, busyReason := s.Sdk.acquireSlot(req.FuncName, false)
	if busyReason != "" {
		return &pb.ExecuteResponse{Error: busyReason, Busy: true}, nil
	}
	defer release()

	output, err := handler(ctx, req.Input)
	if err != nil {
		return &pb.ExecuteResponse{Error: err.Error()}, nil
	}
	return &pb.ExecuteResponse{Output: output}, nil
}

func (s *ExecutorServer) HealthCheck(ctx context.Context, req *pb.HealthRequest) (*pb.HealthResponse, error) {
	return &pb.HealthResponse{Ok: true}, nil
}

// ===== DAGFlow gRPC Client =====

// Client provides gRPC access to DAGFlow engine services.
type Client struct {
	conn      *grpc.ClientConn
	Flow      dagflowpb.FlowServiceClient
	Protocol  dagflowpb.ProtocolServiceClient
	Execution dagflowpb.ExecutionServiceClient
}

// NewClient creates a new DAGFlow gRPC client connected to the engine address without auth credentials.
func NewClient(engineAddr string) (*Client, error) {
	return NewClientWithAuth(engineAddr, "", "")
}

// NewClientWithAuth creates a new DAGFlow gRPC client with optional AK/SK HMAC authentication.
func NewClientWithAuth(engineAddr, accessKey, secretKey string) (*Client, error) {
	opts := []grpc.DialOption{
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	}
	if accessKey != "" && secretKey != "" {
		opts = append(opts, grpc.WithUnaryInterceptor(akskUnaryClientInterceptor(accessKey, secretKey)))
	}
	conn, err := grpc.NewClient(engineAddr, opts...)
	if err != nil {
		return nil, fmt.Errorf("dial engine %s: %w", engineAddr, err)
	}
	return &Client{
		conn:      conn,
		Flow:      dagflowpb.NewFlowServiceClient(conn),
		Protocol:  dagflowpb.NewProtocolServiceClient(conn),
		Execution: dagflowpb.NewExecutionServiceClient(conn),
	}, nil
}

// Close closes the underlying gRPC connection.
func (c *Client) Close() error {
	return c.conn.Close()
}
