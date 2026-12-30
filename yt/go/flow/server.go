package flow

import (
	"context"
	"errors"
	"maps"
	"math"
	"net"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/health"
	"google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"go.ytsaurus.tech/library/go/core/log"
	"go.ytsaurus.tech/library/go/core/xerrors"
	"go.ytsaurus.tech/yt/go/flow/proto/companion"
	"go.ytsaurus.tech/yt/go/guid"
	"go.ytsaurus.tech/yt/go/proto/core/misc"
	"go.ytsaurus.tech/yt/go/yson"
	"go.ytsaurus.tech/yt/go/ytlog"
)

const (
	ModeEnvVar   = "YT_FLOW_MODE"
	ConfigEnvVar = "YT_FLOW_COMPANION_CONFIG"

	// WorkerMode is the only mode a companion may run in.
	WorkerMode = "Worker"

	// TransportGRPC is the default companion transport.
	TransportGRPC = "grpc"
	// TransportYTRPC uses YT RPC with batch attachments over a Unix socket or TCP.
	TransportYTRPC = "yt_rpc"
)

var (
	// ErrInvalidConfig reports an environment a companion cannot serve in.
	ErrInvalidConfig = xerrors.NewSentinel("invalid companion config")

	// ErrServerRunning reports an attempt to configure a server that already serves.
	ErrServerRunning = xerrors.NewSentinel("server is already running")

	// ErrDuplicateComputation reports two computations registered under one id.
	ErrDuplicateComputation = xerrors.NewSentinel("duplicate computation")

	// ErrDuplicateResource reports two resource factories registered under one class name.
	ErrDuplicateResource = xerrors.NewSentinel("duplicate resource class")
)

// Config configures a companion process.
type Config struct {
	// Port is the TCP port to listen on; 0 binds an ephemeral one.
	Port int
	// Transport selects the RPC protocol. The zero value means gRPC.
	Transport string
	// UnixDomainSocketPath selects an absolute filesystem socket path for YT RPC.
	// When set, it takes precedence over Port.
	UnixDomainSocketPath string
	// WorkerPID identifies the parent that Pipeline.Run monitors in Unix socket mode.
	WorkerPID int
}

// LoadConfig reads companion configuration from the environment.
func LoadConfig() (Config, error) {
	mode, modeSet := os.LookupEnv(ModeEnvVar)
	raw, rawSet := os.LookupEnv(ConfigEnvVar)

	if !modeSet && !rawSet {
		return Config{}, nil
	}
	return ParseConfig(mode, []byte(raw))
}

// ParseConfig validates the mode and decodes YSON configuration.
func ParseConfig(mode string, raw []byte) (Config, error) {
	if mode == "" {
		return Config{}, xerrors.Errorf("flow: %w: %s is not set", ErrInvalidConfig, ModeEnvVar)
	}
	if mode != WorkerMode {
		return Config{}, xerrors.Errorf("flow: %w: companion started in mode %q, want %q",
			ErrInvalidConfig, mode, WorkerMode)
	}
	if len(raw) == 0 {
		return Config{}, xerrors.Errorf("flow: %w: %s is not set", ErrInvalidConfig, ConfigEnvVar)
	}

	var parsed rawConfig
	if err := yson.Unmarshal(raw, &parsed); err != nil {
		return Config{}, xerrors.Errorf("flow: %w: %s: %w", ErrInvalidConfig, ConfigEnvVar, err)
	}

	if err := validatePort("port", parsed.Port); err != nil {
		return Config{}, err
	}
	if parsed.CompanionProcessCount < 0 {
		return Config{}, xerrors.Errorf("flow: %w: companion_process_count is %d, want at least 0",
			ErrInvalidConfig, parsed.CompanionProcessCount)
	}

	config := Config{Port: parsed.Port, Transport: parsed.Transport}
	if parsed.UnixDomainSocketPath != nil {
		config.UnixDomainSocketPath = *parsed.UnixDomainSocketPath
		if config.UnixDomainSocketPath == "" {
			return Config{}, xerrors.Errorf("flow: %w: unix_domain_socket_path is empty", ErrInvalidConfig)
		}
		config.WorkerPID = parsed.WorkerPID
	}
	if err := config.validateTransport(); err != nil {
		return Config{}, err
	}
	if config.Transport == TransportYTRPC && config.UnixDomainSocketPath == "" && config.Port == 0 {
		return Config{}, xerrors.Errorf("flow: %w: YT RPC requires unix_domain_socket_path or a worker-assigned TCP port", ErrInvalidConfig)
	}
	return config, nil
}

func (c Config) validateTransport() error {
	switch c.Transport {
	case "", TransportGRPC:
		if c.UnixDomainSocketPath != "" {
			return xerrors.Errorf("flow: %w: unix_domain_socket_path requires YT RPC", ErrInvalidConfig)
		}
	case TransportYTRPC:
		if path := c.UnixDomainSocketPath; path != "" && (!filepath.IsAbs(path) || strings.ContainsRune(path, 0)) {
			return xerrors.Errorf("flow: %w: unix_domain_socket_path must be an absolute filesystem path", ErrInvalidConfig)
		}
	default:
		return xerrors.Errorf("flow: %w: unknown transport %q", ErrInvalidConfig, c.Transport)
	}
	return nil
}

type rawConfig struct {
	Transport             string  `yson:"transport"`
	UnixDomainSocketPath  *string `yson:"unix_domain_socket_path"`
	WorkerPID             int     `yson:"worker_pid"`
	Port                  int     `yson:"port"`
	CompanionProcessCount int     `yson:"companion_process_count"`
}

func validatePort(name string, port int) error {
	if port < 0 || port > math.MaxUint16 {
		return xerrors.Errorf("flow: %w: %s is %d, want 0 to %d",
			ErrInvalidConfig, name, port, math.MaxUint16)
	}
	return nil
}

// ServerOption configures a Server at construction.
type ServerOption func(*Server)

// WithLogger configures logging for request errors.
func WithLogger(logger log.Structured) ServerOption {
	return func(s *Server) {
		s.logger = logger
	}
}

type rpcServer interface {
	Serve(net.Listener) error
	GracefulStop()
	Stop()
}

// Both transports can wait for active handlers in Stop. A handler that stops
// its own server only needs to wait for the listening address to be released.
type rpcListener struct {
	net.Listener
	closed     chan struct{}
	once       sync.Once
	socketPath string
}

func (l *rpcListener) Close() error {
	var err error
	l.once.Do(func() {
		err = l.Listener.Close()
		if l.socketPath != "" {
			_ = os.Remove(l.socketPath)
		}
		close(l.closed)
	})
	return err
}

// Server serves computations through CompanionService.
type Server struct {
	config      Config
	logger      log.Structured
	jobs        *jobCache
	cpuProfiler cpuProfiler
	memoryProbe memoryProbe

	mu                sync.Mutex
	computations      map[string]*Computation
	resourceFactories map[string]func() Resource
	rpc               rpcServer
	listener          *rpcListener
	cpuTracker        *cpuTracker
	memoryTracker     *memoryTracker
	resources         *resourceStore
}

// NewServer returns a server configured but not yet listening.
func NewServer(config Config, opts ...ServerOption) *Server {
	s := &Server{
		config:            config,
		logger:            ytlog.Must(),
		jobs:              newJobCache(),
		cpuProfiler:       runtimeCPUProfiler{},
		memoryProbe:       runtimeMemoryProbe{},
		computations:      map[string]*Computation{},
		resourceFactories: map[string]func() Resource{},
	}
	for _, opt := range opts {
		opt(s)
	}
	return s
}

// Config returns the server configuration.
func (s *Server) Config() Config {
	return s.config
}

// Register adds computations to the set this companion serves.
func (s *Server) Register(computations ...*Computation) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.rpc != nil {
		return xerrors.Errorf("flow: register computations: %w", ErrServerRunning)
	}
	for _, computation := range computations {
		if _, ok := s.computations[computation.ID()]; ok {
			return xerrors.Errorf("flow: register computation %q: %w",
				computation.ID(), ErrDuplicateComputation)
		}
		s.computations[computation.ID()] = computation
	}
	return nil
}

// RegisterResource declares a companion-hosted resource class this companion can build.
// The factory must return a fresh instance on every call.
func (s *Server) RegisterResource(className string, factory func() Resource) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.rpc != nil {
		return xerrors.Errorf("flow: register resource class %q: %w", className, ErrServerRunning)
	}
	if _, ok := s.resourceFactories[className]; ok {
		return xerrors.Errorf("flow: register resource class %q: %w", className, ErrDuplicateResource)
	}
	s.resourceFactories[className] = factory
	return nil
}

// Start serves until Stop is called, and reports what stopped the server.
func (s *Server) Start() error {
	rpc, listener, err := s.listen(false)
	if err != nil {
		return err
	}
	return s.serve(rpc, listener)
}

// runUntilShutdown lets in-flight batches finish before serve unloads the
// resources. Bound the total wait, including user-defined unload hooks.
func (s *Server) runUntilShutdown(ctx context.Context, gracePeriod time.Duration) error {
	// A replacement worker creates its own socket directory, so it cannot
	// discover orphaned companions by their listening port.
	var checkParent <-chan time.Time
	if pid := s.config.WorkerPID; pid != 0 {
		if parent := os.Getppid(); parent != pid {
			return xerrors.Errorf("flow: %w: parent PID %d differs from worker_pid %d; use exec in shell entrypoints",
				ErrInvalidConfig, parent, pid)
		}
		ticker := time.NewTicker(100 * time.Millisecond)
		defer ticker.Stop()
		checkParent = ticker.C
	}

	// Even a forced Stop must wait for canceled handlers to release their
	// leases before the companion process exits.
	rpc, listener, err := s.listen(true)
	if err != nil {
		return err
	}
	done := make(chan error, 1)
	go func() { done <- s.serve(rpc, listener) }()
wait:
	for {
		select {
		case err := <-done:
			return err
		case <-ctx.Done():
			break wait
		case <-checkParent:
			if os.Getppid() != s.config.WorkerPID {
				// There is no worker left to receive in-flight responses.
				gracePeriod = 0
				break wait
			}
		}
	}

	// A resource hook may itself be waiting for its lifetime to end.
	s.mu.Lock()
	if s.rpc == rpc {
		s.resources.stop()
	}
	s.mu.Unlock()
	go rpc.GracefulStop()
	forceStop := time.AfterFunc(gracePeriod, rpc.Stop)
	defer forceStop.Stop()
	select {
	case err := <-done:
		return err
	case <-time.After(30 * time.Second):
		return xerrors.New("flow: companion shutdown timed out")
	}
}

// StartAsync starts serving in the background.
func (s *Server) StartAsync() error {
	rpc, listener, err := s.listen(false)
	if err != nil {
		return err
	}
	go func() {
		if err := s.serve(rpc, listener); err != nil {
			s.logger.Error("flow: companion server stopped", log.Error(err))
		}
	}()
	return nil
}

// Stop releases the listener and initiates cancellation of active requests.
// It may be called from a computation and does not wait for handlers to return.
func (s *Server) Stop() {
	s.stopGeneration(nil)
}

// Stop detaches the current generation. A returning Serve may only stop its own.
func (s *Server) stopGeneration(match rpcServer) {
	s.mu.Lock()
	if s.rpc == nil || (match != nil && s.rpc != match) {
		s.mu.Unlock()
		return
	}
	rpc, listener := s.rpc, s.listener
	cpuTracker, memoryTracker, resources := s.cpuTracker, s.memoryTracker, s.resources
	resources.stop()
	s.rpc, s.listener = nil, nil
	s.cpuTracker, s.memoryTracker, s.resources = nil, nil, nil
	s.mu.Unlock()

	go rpc.Stop()
	<-listener.closed
	if cpuTracker != nil {
		cpuTracker.Stop()
	}
	if memoryTracker != nil {
		memoryTracker.Stop()
	}
	// In-flight batches retain their leases until they return.
	resources.shutdown()
}

// Port returns the TCP port, or 0 if the server is stopped or uses a Unix socket.
func (s *Server) Port() int {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.listener == nil {
		return 0
	}
	addr, ok := s.listener.Addr().(*net.TCPAddr)
	if !ok {
		return 0
	}
	return addr.Port
}

// Running reports whether the server is serving.
func (s *Server) Running() bool {
	s.mu.Lock()
	defer s.mu.Unlock()

	return s.rpc != nil
}

func (s *Server) listen(waitForHandlers bool) (rpc rpcServer, listener *rpcListener, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.rpc != nil {
		return nil, nil, xerrors.Errorf("flow: start companion server: %w", ErrServerRunning)
	}

	if err = s.config.validateTransport(); err != nil {
		return nil, nil, err
	}
	network, address := "tcp", net.JoinHostPort("::", strconv.Itoa(s.config.Port))
	if path := s.config.UnixDomainSocketPath; path != "" {
		network, address = "unix", shortSocketPath(path)
	}
	raw, err := net.Listen(network, address)
	if err != nil {
		return nil, nil, xerrors.Errorf("flow: listen for companion RPC: %w", err)
	}
	listener = &rpcListener{Listener: raw, closed: make(chan struct{})}
	if network == "unix" && !filepath.IsAbs(address) {
		// A relative name is only valid at bind time. The process may change
		// directories before Close, so unlink using the original absolute path.
		raw.(*net.UnixListener).SetUnlinkOnClose(false)
		listener.socketPath = s.config.UnixDomainSocketPath
	}

	// Do not answer for jobs of a previous serving generation.
	s.jobs = newJobCache()

	var memoryTracker *memoryTracker
	if s.memoryProbe != nil {
		memoryTracker = newMemoryTracker(s.jobs, s.logger, s.memoryProbe, defaultMemoryTrackerConfig)
	}
	resources := newResourceStore(maps.Clone(s.resourceFactories), s.logger)
	service := &companionService{
		computations: maps.Clone(s.computations),
		jobs:         s.jobs,
		resources:    resources,
		logger:       s.logger,
		memory:       memoryTracker,
	}
	if s.config.Transport == TransportYTRPC {
		service.maxBatchRequestSize = maxBatchRequestSize
		rpc = newYTRPCServer(service, listener, waitForHandlers)
	} else {
		rpc = newGRPCServer(service, waitForHandlers)
	}

	var cpuTracker *cpuTracker
	if s.cpuProfiler != nil {
		cpuTracker = newCPUTracker(s.jobs, s.logger, s.cpuProfiler, cpuProfileWindow)
		cpuTracker.Start()
	}
	if memoryTracker != nil {
		memoryTracker.Start()
	}
	s.rpc = rpc
	s.listener = listener
	s.cpuTracker = cpuTracker
	s.memoryTracker = memoryTracker
	s.resources = resources

	return rpc, listener, nil
}

func (s *Server) serve(rpc rpcServer, listener net.Listener) error {
	err := rpc.Serve(listener)
	// Stop can race with StartAsync before Serve takes ownership of the listener.
	_ = listener.Close()
	s.stopGeneration(rpc)

	if errors.Is(err, grpc.ErrServerStopped) {
		return nil
	}
	if err != nil {
		return xerrors.Errorf("flow: serve companion service: %w", err)
	}
	return nil
}

type companionService struct {
	computations        map[string]*Computation
	jobs                *jobCache
	resources           *resourceStore
	logger              log.Structured
	memory              *memoryTracker
	maxBatchRequestSize int
}

func newGRPCServer(service *companionService, waitForHandlers bool) *grpc.Server {
	// Rejecting a worker-accepted batch by size would make it retry forever.
	server := grpc.NewServer(
		grpc.WaitForHandlers(waitForHandlers),
		grpc.MaxRecvMsgSize(math.MaxInt32),
		grpc.MaxSendMsgSize(math.MaxInt32),
		grpc.UnaryInterceptor(func(
			ctx context.Context,
			req any,
			_ *grpc.UnaryServerInfo,
			handle grpc.UnaryHandler,
		) (rsp any, err error) {
			rsp, err = handle(ctx, req)
			if err == nil {
				return rsp, nil
			}
			if _, ok := status.FromError(err); ok {
				return nil, err
			}
			if ctx.Err() != nil {
				return nil, status.FromContextError(ctx.Err()).Err()
			}
			return nil, status.Error(codes.Internal, err.Error())
		}),
	)
	companion.RegisterCompanionServiceServer(server, service)
	healthServer := health.NewServer()
	healthServer.SetServingStatus("", grpc_health_v1.HealthCheckResponse_SERVING)
	grpc_health_v1.RegisterHealthServer(server, healthServer)
	return server
}

// CompanionInfo reports the served computations.
func (s *companionService) CompanionInfo(
	_ context.Context,
	_ *companion.TReqCompanionInfo,
) (*companion.TRspCompanionInfo, error) {
	computations := make(map[string]companionComputationInfo, len(s.computations))
	for id, computation := range s.computations {
		computations[id] = companionComputationInfo{
			ComputationID:   id,
			ComputationType: computation.typ.String(),
		}
	}

	payload, err := yson.Marshal(companionInfo{
		Computations:        computations,
		MaxBatchRequestSize: s.maxBatchRequestSize,
	})
	if err != nil {
		s.logger.Error("flow: companion info failed", log.Error(err))
		return &companion.TRspCompanionInfo{
			Payload: []byte{},
			Status:  companion.EResponseStatus_RS_ERROR.Enum(),
		}, nil
	}

	return &companion.TRspCompanionInfo{
		Payload: payload,
		Status:  companion.EResponseStatus_RS_OK.Enum(),
	}, nil
}

// PutJob caches a job configuration.
func (s *companionService) PutJob(
	ctx context.Context,
	req *companion.TReqPutJob,
) (*companion.TRspPutJob, error) {
	// The worker has abandoned this request; registering the job would leak
	// an entry nobody will remove.
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	jobID := misc.NewGUIDFromProto(req.GetJobId())
	requestID := misc.NewGUIDFromProto(req.GetRequestId())
	var err error
	s.withJobResources(ctx, jobID, func(context.Context) {
		_, err = s.cacheJob(jobID, req.GetComputationId(), req.GetJobInfo())
	})
	if err != nil {
		s.logger.Error("flow: put job failed",
			log.String("job_id", jobID.String()),
			log.String("computation_id", req.GetComputationId()),
			log.Error(err))
		return nil, xerrors.Errorf("flow: put job failed: %v", err)
	}

	memoryUsage := int64(0)
	if s.memory != nil {
		memoryUsage = s.jobs.ResponseMemoryUsage(jobID, requestID, s.memory.Usage(jobID))
	}
	return &companion.TRspPutJob{
		RequestId: misc.NewProtoFromGUID(requestID),
		JobId:     misc.NewProtoFromGUID(jobID),
		Metrics:   responseMetrics(0, memoryUsage),
		Status:    companion.EResponseStatus_RS_OK.Enum(),
	}, nil
}

// ProcessBatch runs a computation over one batch.
func (s *companionService) ProcessBatch(
	ctx context.Context,
	req *companion.TReqProcessBatch,
) (*companion.TRspProcessBatch, error) {
	// The worker has abandoned this request; the heal path must not register
	// a job nobody will remove.
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	jobID := misc.NewGUIDFromProto(req.GetJobId())
	requestID := misc.NewGUIDFromProto(req.GetRequestId())
	var outcome batchOutcome
	var err error
	s.withJobResources(ctx, jobID, func(ctx context.Context) {
		outcome, err = s.executeBatch(ctx, jobID, requestID, req)
	})
	if err != nil {
		fields := []log.Field{
			log.String("request_id", requestID.String()),
			log.String("job_id", jobID.String()),
			log.String("computation_id", req.GetComputationId()),
			log.Error(err),
		}
		if len(outcome.panicTrace) != 0 {
			fields = append(fields, log.String("stack_trace", string(outcome.panicTrace)))
		}
		s.logger.Error("flow: process batch failed", fields...)
		return nil, xerrors.Errorf("flow: process batch failed: %v", err)
	}

	cpuTime := int64(0)
	memoryUsage := int64(0)
	if outcome.status == companion.EResponseStatus_RS_OK {
		cpuTime = s.jobs.ResponseCPUTime(jobID, requestID)
	}
	if s.memory != nil {
		memoryUsage = s.memory.Usage(jobID)
		if outcome.status == companion.EResponseStatus_RS_OK {
			memoryUsage = s.jobs.ResponseMemoryUsage(jobID, requestID, memoryUsage)
		}
	}
	return &companion.TRspProcessBatch{
		RequestId: misc.NewProtoFromGUID(requestID),
		JobId:     misc.NewProtoFromGUID(jobID),
		Data:      outcome.data,
		Metrics:   responseMetrics(cpuTime, memoryUsage),
		Status:    outcome.status.Enum(),
	}, nil
}

// A batch reports retryable failures in status. On a panic, only panicTrace
// accompanies the error so the RPC handler can log the stack locally.
type batchOutcome struct {
	data       *companion.TResponseData
	status     companion.EResponseStatus
	panicTrace []byte
}

func (s *companionService) executeBatch(
	ctx context.Context,
	jobID, requestID guid.GUID,
	req *companion.TReqProcessBatch,
) (outcome batchOutcome, err error) {
	defer func() {
		if recovered := recover(); recovered != nil {
			outcome = batchOutcome{panicTrace: panicStack()}
			err = xerrors.Errorf("flow: computation %q panicked: %v", req.GetComputationId(), recovered)
		}
	}()

	job, ok, err := s.job(jobID, req)
	if err != nil {
		return batchOutcome{}, err
	}
	if !ok {
		return batchOutcome{status: companion.EResponseStatus_RS_JOB_NOT_FOUND}, nil
	}

	// A lifecycle command may advance a resource at any time, so a
	// mismatch is reported in-band and the worker heals with a re-init.
	lease := s.resources.acquire(job.CompanionResources())
	if lease == nil {
		return batchOutcome{status: companion.EResponseStatus_RS_RESOURCE_NOT_INITIALIZED}, nil
	}
	defer lease.Release()

	computation, ok := s.computations[req.GetComputationId()]
	if !ok {
		return batchOutcome{}, xerrors.Errorf("flow: computation %q is not served by this companion",
			req.GetComputationId())
	}

	rt, batch, err := processBatchFromProto(req, job)
	if err != nil {
		return batchOutcome{}, xerrors.Errorf("flow: request %v of job %v: %w", requestID, jobID, err)
	}
	rt.SetResources(lease.Resources())
	results, err := computation.Process(ctx, rt, batch)
	if err != nil {
		return batchOutcome{}, err
	}
	data, err := ResponseDataToProto(rt, results)
	if err != nil {
		return batchOutcome{}, err
	}
	return batchOutcome{data: data, status: companion.EResponseStatus_RS_OK}, nil
}

// RemoveJob removes a job from the registry; removal is idempotent.
func (s *companionService) RemoveJob(
	_ context.Context,
	req *companion.TReqRemoveJob,
) (*companion.TRspRemoveJob, error) {
	s.jobs.Delete(misc.NewGUIDFromProto(req.GetJobId()))

	return &companion.TRspRemoveJob{
		RequestId: req.GetRequestId(),
		JobId:     req.GetJobId(),
		Status:    companion.EResponseStatus_RS_OK.Enum(),
	}, nil
}

// ListJobs reports every job currently held by this process.
func (s *companionService) ListJobs(
	_ context.Context,
	req *companion.TReqListJobs,
) (*companion.TRspListJobs, error) {
	ids := s.jobs.ActiveIDs()
	jobIDs := make([]*misc.TGuid, 0, len(ids))
	for _, id := range ids {
		jobIDs = append(jobIDs, misc.NewProtoFromGUID(id))
	}

	return &companion.TRspListJobs{
		RequestId: req.GetRequestId(),
		JobIds:    jobIDs,
		ProcessId: proto.Int64(int64(os.Getpid())),
		Status:    companion.EResponseStatus_RS_OK.Enum(),
	}, nil
}

// ResourceExecute drives one companion-hosted resource through a lifecycle command.
func (s *companionService) ResourceExecute(
	ctx context.Context,
	req *companion.TReqResourceExecute,
) (*companion.TRspResourceExecute, error) {
	// User-code failures travel in-band; the RPC itself fails only on
	// companion bugs.
	outcome := s.resources.execute(ctx, req.GetResourceId(), req.GetCommand(), req.GetArgument())

	rsp := &companion.TRspResourceExecute{
		RequestId: misc.NewProtoFromGUID(misc.NewGUIDFromProto(req.GetRequestId())),
		Status:    outcome.status.Enum(),
	}
	if outcome.errorMessage != "" {
		rsp.Error = &misc.TError{
			Code:    proto.Int32(1),
			Message: proto.String(outcome.errorMessage),
		}
	}
	return rsp, nil
}

// OrderedSourceExecute is implemented by companions hosting ordered sources.
func (s *companionService) OrderedSourceExecute(
	_ context.Context,
	_ *companion.TReqOrderedSourceExecute,
) (rsp *companion.TRspOrderedSourceExecute, err error) {
	return nil, status.Error(codes.Unimplemented, "ordered sources are not supported by the Go companion")
}

// GetJfr collects a Java Flight Recorder profile, which only the Java companion can do.
func (s *companionService) GetJfr(
	_ context.Context,
	_ *companion.TReqGetJfr,
) (*companion.TRspGetJfr, error) {
	const message = "GetJfr is supported by the Java companion only: " +
		"this companion is written in Go and records no flight recording"

	return &companion.TRspGetJfr{
		Status:       companion.EResponseStatus_RS_ERROR.Enum(),
		ErrorMessage: proto.String(message),
	}, nil
}

func (s *companionService) job(jobID guid.GUID, req *companion.TReqProcessBatch) (job *Job, ok bool, err error) {
	if req.GetJobInfo() == nil {
		job, ok = s.jobs.Get(jobID)
		return job, ok, nil
	}

	job, err = s.cacheJob(jobID, req.GetComputationId(), req.GetJobInfo())
	return job, err == nil, err
}

func (s *companionService) cacheJob(
	jobID guid.GUID,
	computationID string,
	info *companion.TJobInfo,
) (*Job, error) {
	job, err := jobFromProto(jobID, computationID, info)
	if err != nil {
		return nil, err
	}
	s.jobs.Put(job)
	return job, nil
}

func (s *companionService) withJobResources(
	ctx context.Context,
	jobID guid.GUID,
	fn func(context.Context),
) {
	withJobCPU(ctx, jobID, func(ctx context.Context) {
		if s.memory == nil {
			fn(ctx)
			return
		}
		s.memory.WithJob(ctx, jobID, fn)
	})
}

type companionInfo struct {
	Computations        map[string]companionComputationInfo `yson:"computations"`
	MaxBatchRequestSize int                                 `yson:"max_batch_request_size,omitempty"`
}

type companionComputationInfo struct {
	ComputationID   string `yson:"computation_id"`
	ComputationType string `yson:"computation_type"`
}

func responseMetrics(cpuTime, memoryUsage int64) *companion.TResponseMetrics {
	return &companion.TResponseMetrics{
		AllocatedBytes: proto.Int64(memoryUsage),
		CpuTimeNs:      proto.Int64(cpuTime),
	}
}

func panicStack() []byte {
	buf := make([]byte, 8192)
	return buf[:runtime.Stack(buf, false)]
}
