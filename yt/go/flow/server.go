package flow

import (
	"context"
	"errors"
	"maps"
	"math"
	"net"
	"os"
	"runtime"
	"strconv"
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
	// Port is the port the companion serves on; 0 binds an ephemeral one.
	Port int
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

	return Config{
		Port: parsed.Port,
	}, nil
}

type rawConfig struct {
	Port                  int `yson:"port"`
	CompanionProcessCount int `yson:"companion_process_count"`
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
	running           bool
	grpcServer        *grpc.Server
	listener          net.Listener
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

	if s.running {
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

	if s.running {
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
	grpcServer, listener, err := s.listen()
	if err != nil {
		return err
	}
	return s.serve(grpcServer, listener)
}

// runUntilShutdown lets in-flight batches finish before serve unloads the
// resources. Bound the total wait, including user-defined unload hooks.
func (s *Server) runUntilShutdown(ctx context.Context, gracePeriod time.Duration) error {
	// Even a forced Stop must wait for canceled handlers to release their
	// leases before the companion process exits.
	grpcServer, listener, err := s.listen(grpc.WaitForHandlers(true))
	if err != nil {
		return err
	}
	done := make(chan error, 1)
	go func() { done <- s.serve(grpcServer, listener) }()
	select {
	case err := <-done:
		return err
	case <-ctx.Done():
	}

	// A resource hook may itself be waiting for its lifetime to end.
	s.mu.Lock()
	if s.grpcServer == grpcServer {
		s.resources.stop()
	}
	s.mu.Unlock()
	go grpcServer.GracefulStop()
	forceStop := time.AfterFunc(gracePeriod, grpcServer.Stop)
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
	grpcServer, listener, err := s.listen()
	if err != nil {
		return err
	}
	go func() {
		if err := s.serve(grpcServer, listener); err != nil {
			s.logger.Error("flow: companion server stopped", log.Error(err))
		}
	}()
	return nil
}

// Stop stops serving.
func (s *Server) Stop() {
	grpcServer, stopResources := s.detachGeneration(nil)
	if grpcServer != nil {
		grpcServer.Stop()
	}
	stopResources()
}

// detachGeneration clears the per-generation server state under the mutex and
// returns the detached gRPC server plus a function stopping the generation's
// trackers and resources. A non-nil match detaches only if it is still the
// current generation; nil detaches whatever is current.
func (s *Server) detachGeneration(match *grpc.Server) (grpcServer *grpc.Server, stopResources func()) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if match != nil && s.grpcServer != match {
		return nil, func() {}
	}
	grpcServer = s.grpcServer
	cpuTracker := s.cpuTracker
	memoryTracker := s.memoryTracker
	resources := s.resources
	if resources != nil {
		resources.stop()
	}
	s.grpcServer = nil
	s.listener = nil
	s.cpuTracker = nil
	s.memoryTracker = nil
	s.resources = nil
	s.running = false

	return grpcServer, func() {
		if cpuTracker != nil {
			cpuTracker.Stop()
		}
		if memoryTracker != nil {
			memoryTracker.Stop()
		}
		if resources != nil {
			// Unload the stopped generation's resources, so a restart does not
			// leave them running beside their replacements.
			resources.shutdown()
		}
	}
}

// Port returns the port the server is listening on, or 0 before it starts.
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

	return s.running
}

func (s *Server) listen(opts ...grpc.ServerOption) (grpcServer *grpc.Server, listener net.Listener, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.running {
		return nil, nil, xerrors.Errorf("flow: start companion server: %w", ErrServerRunning)
	}

	listener, err = net.Listen("tcp", net.JoinHostPort("::", strconv.Itoa(s.config.Port)))
	if err != nil {
		return nil, nil, xerrors.Errorf("flow: listen on port %d: %w", s.config.Port, err)
	}

	// Rejecting a worker-accepted batch by size would make it retry forever.
	grpcServer = grpc.NewServer(append(opts,
		grpc.MaxRecvMsgSize(math.MaxInt32),
		grpc.MaxSendMsgSize(math.MaxInt32),
	)...)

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
	companion.RegisterCompanionServiceServer(grpcServer, service)

	healthServer := health.NewServer()
	healthServer.SetServingStatus("", grpc_health_v1.HealthCheckResponse_SERVING)
	grpc_health_v1.RegisterHealthServer(grpcServer, healthServer)

	var cpuTracker *cpuTracker
	if s.cpuProfiler != nil {
		cpuTracker = newCPUTracker(s.jobs, s.logger, s.cpuProfiler, cpuProfileWindow)
		cpuTracker.Start()
	}
	if memoryTracker != nil {
		memoryTracker.Start()
	}
	s.grpcServer = grpcServer
	s.listener = listener
	s.cpuTracker = cpuTracker
	s.memoryTracker = memoryTracker
	s.resources = resources
	s.running = true

	return grpcServer, listener, nil
}

func (s *Server) serve(grpcServer *grpc.Server, listener net.Listener) error {
	err := grpcServer.Serve(listener)

	_, stopResources := s.detachGeneration(grpcServer)
	stopResources()

	if errors.Is(err, grpc.ErrServerStopped) {
		return nil
	}
	if err != nil {
		return xerrors.Errorf("flow: serve companion service: %w", err)
	}
	return nil
}

type companionService struct {
	computations map[string]*Computation
	jobs         *jobCache
	resources    *resourceStore
	logger       log.Structured
	memory       *memoryTracker
}

var _ companion.CompanionServiceServer = (*companionService)(nil)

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

	payload, err := yson.Marshal(companionInfo{Computations: computations})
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
		return nil, status.FromContextError(err).Err()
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
		return nil, status.Errorf(codes.Internal, "flow: put job failed: %v", err)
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
		return nil, status.FromContextError(err).Err()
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
		return nil, status.Errorf(codes.Internal, "flow: process batch failed: %v", err)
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
	Computations map[string]companionComputationInfo `yson:"computations"`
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
