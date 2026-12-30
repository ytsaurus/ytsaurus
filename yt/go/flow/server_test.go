package flow

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"runtime/pprof"
	"slices"
	"strconv"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"go.ytsaurus.tech/library/go/core/log"
	"go.ytsaurus.tech/library/go/core/log/nop"
	"go.ytsaurus.tech/yt/go/flow/proto/companion"
	"go.ytsaurus.tech/yt/go/guid"
	"go.ytsaurus.tech/yt/go/proto/core/misc"
	"go.ytsaurus.tech/yt/go/yson"
)

var testRequestID = guid.FromHalves(0xdeadbeefcafebabe, 0x0123456789abcdef)

const fullConfigYSON = `{
	port = 4242;
	monitoring_port = 4243;
	companion_process_count = 8;
	cluster_url = "hahn";
	pipeline_path = "//home/flow/pipeline";
}`

func TestParseConfigReadsWorkerConfig(t *testing.T) {
	config, err := ParseConfig(WorkerMode, []byte(fullConfigYSON))
	require.NoError(t, err)

	require.Equal(t, 4242, config.Port)
}

func TestParseConfigSelectsTransport(t *testing.T) {
	for _, transport := range []string{TransportGRPC, TransportYTRPC} {
		config, err := ParseConfig(WorkerMode, fmt.Appendf(nil, `{port=1234;transport=%q}`, transport))
		require.NoError(t, err)
		require.Equal(t, Config{Port: 1234, Transport: transport}, config)
	}

	config, err := ParseConfig(WorkerMode, []byte(`{transport=yt_rpc;unix_domain_socket_path="/tmp/flow.sock"}`))
	require.NoError(t, err)
	require.Equal(t, Config{Transport: TransportYTRPC, UnixDomainSocketPath: "/tmp/flow.sock"}, config)
}

func TestParseConfigIgnoresCompanionProcessCount(t *testing.T) {
	config, err := ParseConfig(WorkerMode, []byte(`{companion_process_count = 16}`))
	require.NoError(t, err)
	require.Equal(t, Config{}, config)
}

func TestParseConfigRejectsBadEnvironment(t *testing.T) {
	for _, tc := range []struct {
		name string
		mode string
		raw  string
	}{
		{name: "mode unset", mode: "", raw: fullConfigYSON},
		{name: "mode is not Worker", mode: "Controller", raw: fullConfigYSON},
		{name: "config unset", mode: WorkerMode, raw: ""},
		{name: "config is not a map", mode: WorkerMode, raw: `["port"]`},
		{name: "config is not yson", mode: WorkerMode, raw: `{port = }`},
		{name: "unknown transport", mode: WorkerMode, raw: `{port=1234;transport=unknown}`},
		{name: "YT RPC without endpoint", mode: WorkerMode, raw: `{transport=yt_rpc}`},
		{name: "gRPC with socket", mode: WorkerMode, raw: `{transport=grpc;unix_domain_socket_path="/tmp/flow.sock"}`},
		{name: "default with socket", mode: WorkerMode, raw: `{unix_domain_socket_path="/tmp/flow.sock"}`},
		{name: "empty socket", mode: WorkerMode, raw: `{port=1234;transport=yt_rpc;unix_domain_socket_path=""}`},
		{name: "relative socket", mode: WorkerMode, raw: `{transport=yt_rpc;unix_domain_socket_path="rpc.sock"}`},
		{name: "port is negative", mode: WorkerMode, raw: `{port = -1}`},
		{name: "port is out of range", mode: WorkerMode, raw: `{port = 65536}`},
		{name: "process count is negative", mode: WorkerMode, raw: `{companion_process_count = -1}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := ParseConfig(tc.mode, []byte(tc.raw))
			require.ErrorIs(t, err, ErrInvalidConfig)
		})
	}
}

func TestLoadConfigDefaultsOutsideWorker(t *testing.T) {
	unsetEnv(t, ModeEnvVar)
	unsetEnv(t, ConfigEnvVar)

	config, err := LoadConfig()
	require.NoError(t, err)
	require.Equal(t, Config{}, config)
}

func TestLoadConfigEnforcesContractOncePartlySet(t *testing.T) {
	unsetEnv(t, ModeEnvVar)
	unsetEnv(t, ConfigEnvVar)
	t.Setenv(ModeEnvVar, WorkerMode)

	_, err := LoadConfig()
	require.ErrorIs(t, err, ErrInvalidConfig)
}

func TestLoadConfigReadsEnvironment(t *testing.T) {
	t.Setenv(ModeEnvVar, WorkerMode)
	t.Setenv(ConfigEnvVar, fullConfigYSON)

	config, err := LoadConfig()
	require.NoError(t, err)
	require.Equal(t, 4242, config.Port)
}

func TestServerStartAsyncBindsEphemeralPort(t *testing.T) {
	s := NewServer(Config{})
	require.Zero(t, s.Port())
	require.False(t, s.Running())

	require.NoError(t, s.StartAsync())
	t.Cleanup(s.Stop)

	require.True(t, s.Running())
	require.NotZero(t, s.Port())
}

func TestServerStartBlocksUntilStopped(t *testing.T) {
	s := NewServer(Config{})

	stopped := make(chan error, 1)
	go func() { stopped <- s.Start() }()
	require.Eventually(t, s.Running, 5*time.Second, time.Millisecond)

	s.Stop()

	select {
	case err := <-stopped:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("Start did not return after Stop")
	}
	require.False(t, s.Running())
}

func TestServerRejectsSecondStart(t *testing.T) {
	s := NewServer(Config{})
	require.NoError(t, s.StartAsync())
	t.Cleanup(s.Stop)

	require.ErrorIs(t, s.StartAsync(), ErrServerRunning)
	require.ErrorIs(t, s.Start(), ErrServerRunning)
}

func TestServerStopIsIdempotent(t *testing.T) {
	s := NewServer(Config{})
	require.NoError(t, s.StartAsync())

	s.Stop()
	s.Stop()

	require.False(t, s.Running())
	require.Zero(t, s.Port())
}

func TestServerStopBeforeStart(t *testing.T) {
	s := NewServer(Config{})
	s.Stop()
	require.False(t, s.Running())
}

func TestServerRejectsDuplicateComputation(t *testing.T) {
	s := NewServer(Config{})
	require.NoError(t, s.Register(echoComputation()))
	require.ErrorIs(t, s.Register(echoComputation()), ErrDuplicateComputation)
}

func TestServerFreezesComputationsOnStart(t *testing.T) {
	s, client := startTestServer(t, echoComputation())

	require.ErrorIs(t, s.Register(NewRowComputation("late", noopRowFunc())), ErrServerRunning)

	require.Equal(t, map[string]string{"counter": "Transform"}, companionInfoOf(t, client))
}

func TestCompanionInfoReportsComputationTypes(t *testing.T) {
	_, client := startTestServer(t,
		echoComputation(),
		NewBatchSourceComputation("ingest", noopBatchFunc()),
	)

	require.Equal(t, map[string]string{
		"counter": "Transform",
		"ingest":  "Source",
	}, companionInfoOf(t, client))
}

func TestProcessBatchLoadsJobLazily(t *testing.T) {
	_, client := startTestServer(t, echoComputation())
	ctx := context.Background()

	req := processBatchRequest(t, nil)
	rsp, err := client.ProcessBatch(ctx, req)
	require.NoError(t, err)
	require.Equal(t, companion.EResponseStatus_RS_JOB_NOT_FOUND, rsp.GetStatus())
	require.Empty(t, rsp.GetData().GetOutput())
	requireAnswered(t, req.GetRequestId(), req.GetJobId(), rsp.GetRequestId(), rsp.GetJobId(), rsp.GetMetrics())

	req.JobInfo = protoJobInfo(t)
	rsp, err = client.ProcessBatch(ctx, req)
	require.NoError(t, err)
	require.Equal(t, companion.EResponseStatus_RS_OK, rsp.GetStatus())
	require.Len(t, rsp.GetData().GetOutput(), 1)
	requireAnswered(t, req.GetRequestId(), req.GetJobId(), rsp.GetRequestId(), rsp.GetJobId(), rsp.GetMetrics())

	next := processBatchRequest(t, nil)
	rsp, err = client.ProcessBatch(ctx, next)
	require.NoError(t, err)
	require.Equal(t, companion.EResponseStatus_RS_OK, rsp.GetStatus())
}

func TestProcessBatchToleratesRetriedRequest(t *testing.T) {
	server, client := startTestServer(t, echoComputation())
	ctx := context.Background()

	req := processBatchRequest(t, protoJobInfo(t))
	server.jobs.Put(cachedTestJob(t, protoJobID))
	server.jobs.AddCPUTime(protoJobID, 123)

	first, err := client.ProcessBatch(ctx, req)
	require.NoError(t, err)
	server.jobs.AddCPUTime(protoJobID, 456)
	second, err := client.ProcessBatch(ctx, req)
	require.NoError(t, err)

	require.Equal(t, companion.EResponseStatus_RS_OK, second.GetStatus())
	require.True(t, proto.Equal(first.GetData(), second.GetData()))
	require.EqualValues(t, 123, first.GetMetrics().GetCpuTimeNs())
	require.EqualValues(t, 123, second.GetMetrics().GetCpuTimeNs())

	next := processBatchRequest(t, nil)
	next.RequestId = misc.NewProtoFromGUID(guid.FromHalves(8, 9))
	rsp, err := client.ProcessBatch(ctx, next)
	require.NoError(t, err)
	require.EqualValues(t, 456, rsp.GetMetrics().GetCpuTimeNs())
}

func TestProcessBatchLabelsUserCodeWithJobID(t *testing.T) {
	type labelResult struct {
		value string
		ok    bool
	}
	observed := make(chan labelResult, 1)
	labeled := NewRowComputation("counter", RowFunc(
		func(ctx context.Context, _ Runtime, _ ExtendedMessage, _ OutputCollector) error {
			value, ok := pprof.Label(ctx, cpuJobLabel)
			observed <- labelResult{value: value, ok: ok}
			return nil
		}))
	_, client := startTestServer(t, labeled)

	_, err := client.ProcessBatch(context.Background(), processBatchRequest(t, protoJobInfo(t)))
	require.NoError(t, err)
	result := <-observed
	require.True(t, result.ok)
	require.Equal(t, protoJobID.String(), result.value)
}

func TestPutJobCachesJobForLaterBatches(t *testing.T) {
	server, client := startTestServer(t, echoComputation())
	ctx := context.Background()

	put := &companion.TReqPutJob{
		RequestId:     misc.NewProtoFromGUID(testRequestID),
		JobId:         misc.NewProtoFromGUID(protoJobID),
		ComputationId: proto.String("counter"),
		JobInfo:       protoJobInfo(t),
	}
	rsp, err := client.PutJob(ctx, put)
	require.NoError(t, err)
	require.Equal(t, companion.EResponseStatus_RS_OK, rsp.GetStatus())
	requireAnswered(t, put.GetRequestId(), put.GetJobId(), rsp.GetRequestId(), rsp.GetJobId(), rsp.GetMetrics())
	job, ok := server.jobs.Get(protoJobID)
	require.True(t, ok)
	require.Equal(t, protoJobID, job.ID())
	require.Equal(t, "counter", job.ComputationID())

	batch, err := client.ProcessBatch(ctx, processBatchRequest(t, nil))
	require.NoError(t, err)
	require.Equal(t, companion.EResponseStatus_RS_OK, batch.GetStatus())
}

func TestPutJobReportsReplayableMemoryGauge(t *testing.T) {
	jobs := newJobCache()
	memory := newTestMemoryTracker(jobs, &fakeMemoryProbe{})
	memory.trackedJobs[protoJobID] = &trackedMemoryJob{usage: 123}
	service := &companionService{
		jobs:   jobs,
		logger: (&nop.Logger{}).Structured(),
		memory: memory,
	}
	req := &companion.TReqPutJob{
		RequestId:     misc.NewProtoFromGUID(testRequestID),
		JobId:         misc.NewProtoFromGUID(protoJobID),
		ComputationId: proto.String("counter"),
		JobInfo:       protoJobInfo(t),
	}

	rsp, err := service.PutJob(context.Background(), req)
	require.NoError(t, err)
	require.EqualValues(t, 123, rsp.GetMetrics().GetAllocatedBytes())

	memory.trackedJobs[protoJobID].usage = 456
	rsp, err = service.PutJob(context.Background(), req)
	require.NoError(t, err)
	require.EqualValues(t, 123, rsp.GetMetrics().GetAllocatedBytes())

	req.RequestId = misc.NewProtoFromGUID(guid.FromHalves(7, 8))
	rsp, err = service.PutJob(context.Background(), req)
	require.NoError(t, err)
	require.EqualValues(t, 456, rsp.GetMetrics().GetAllocatedBytes())
}

func TestProcessBatchJobNotFoundPreservesMemoryGauge(t *testing.T) {
	jobs := newJobCache()
	memory := newTestMemoryTracker(jobs, &fakeMemoryProbe{})
	memory.trackedJobs[protoJobID] = &trackedMemoryJob{usage: 123}
	service := &companionService{
		jobs:   jobs,
		logger: (&nop.Logger{}).Structured(),
		memory: memory,
	}

	rsp, err := service.ProcessBatch(context.Background(), processBatchRequest(t, nil))
	require.NoError(t, err)
	require.Equal(t, companion.EResponseStatus_RS_JOB_NOT_FOUND, rsp.GetStatus())
	require.EqualValues(t, 123, rsp.GetMetrics().GetAllocatedBytes())
}

func TestPutJobReplacesCachedJob(t *testing.T) {
	observed := make(chan int64, 1)
	computation := NewRowComputation("counter", RowFunc(
		func(_ context.Context, rt Runtime, _ ExtendedMessage, _ OutputCollector) error {
			var windowSize int64
			if err := rt.DynamicParameters().Get("window_size", &windowSize); err != nil {
				return err
			}
			observed <- windowSize
			return nil
		}))
	_, client := startTestServer(t, computation)
	ctx := context.Background()

	for _, windowSize := range []int64{200, 300} {
		put, err := client.PutJob(ctx, &companion.TReqPutJob{
			RequestId:     misc.NewProtoFromGUID(testRequestID),
			JobId:         misc.NewProtoFromGUID(protoJobID),
			ComputationId: proto.String("counter"),
			JobInfo:       protoJobInfoWithWindowSize(t, windowSize),
		})
		require.NoError(t, err)
		require.Equal(t, companion.EResponseStatus_RS_OK, put.GetStatus())

		batch, err := client.ProcessBatch(ctx, processBatchRequest(t, nil))
		require.NoError(t, err)
		require.Equal(t, companion.EResponseStatus_RS_OK, batch.GetStatus())
		require.Equal(t, windowSize, <-observed)
	}
}

func TestPutJobReturnsInternalErrorOnUnparsableSpec(t *testing.T) {
	_, client := startTestServer(t, echoComputation())

	info := protoJobInfo(t)
	info.Spec = []byte(`{parameters = }`)

	rsp, err := client.PutJob(context.Background(), &companion.TReqPutJob{
		RequestId:     misc.NewProtoFromGUID(testRequestID),
		JobId:         misc.NewProtoFromGUID(protoJobID),
		ComputationId: proto.String("counter"),
		JobInfo:       info,
	})
	require.Nil(t, rsp)
	require.Equal(t, codes.Internal, status.Code(err))
	require.Contains(t, status.Convert(err).Message(), "flow: put job failed")
}

func TestProcessBatchRejectsMalformedJobInfo(t *testing.T) {
	logger := newRecordingLogger()
	s := NewServer(Config{}, WithLogger(logger), withoutCPUAccounting(), withoutMemoryAccounting())
	require.NoError(t, s.Register(echoComputation()))
	require.NoError(t, s.StartAsync())
	t.Cleanup(s.Stop)
	client := dial(t, s.Port())

	info := protoJobInfo(t)
	info.Spec = []byte(`{parameters = }`)
	req := processBatchRequest(t, info)

	rsp, err := client.ProcessBatch(context.Background(), req)
	require.Nil(t, rsp)
	require.Equal(t, codes.Internal, status.Code(err))
	require.Contains(t, status.Convert(err).Message(), "flow: process batch failed")

	require.Len(t, logger.messages(), 1)
	require.Contains(t, logger.messages()[0], "process batch failed")

	next, err := client.ProcessBatch(context.Background(), processBatchRequest(t, nil))
	require.NoError(t, err)
	require.Equal(t, companion.EResponseStatus_RS_JOB_NOT_FOUND, next.GetStatus())
}

func TestProcessBatchReportsMalformedRows(t *testing.T) {
	_, client := startTestServer(t, echoComputation())
	req := processBatchRequest(t, protoJobInfo(t))
	req.Messages[0].Key = []byte{0xff}

	rsp, err := client.ProcessBatch(context.Background(), req)
	require.Nil(t, rsp)
	require.Equal(t, codes.Internal, status.Code(err))
	require.ErrorContains(t, err, fmt.Sprintf("flow: request %v of job %v:", testRequestID, protoJobID))
	require.ErrorContains(t, err, "m-1")
}

func TestProcessBatchReturnsInternalErrorOnUnknownComputation(t *testing.T) {
	_, client := startTestServer(t, echoComputation())

	req := processBatchRequest(t, protoJobInfo(t))
	req.ComputationId = proto.String("absent")

	rsp, err := client.ProcessBatch(context.Background(), req)
	require.Nil(t, rsp)
	require.Equal(t, codes.Internal, status.Code(err))
	require.Contains(t, status.Convert(err).Message(), `computation "absent"`)
}

func TestRemoveJobMakesJobUnknown(t *testing.T) {
	_, client := startTestServer(t, echoComputation())

	first, err := client.ProcessBatch(context.Background(), processBatchRequest(t, protoJobInfo(t)))
	require.NoError(t, err)
	require.Equal(t, companion.EResponseStatus_RS_OK, first.GetStatus())

	removeJob := func() *companion.TRspRemoveJob {
		rsp, err := client.RemoveJob(context.Background(), &companion.TReqRemoveJob{
			RequestId: misc.NewProtoFromGUID(testRequestID),
			JobId:     misc.NewProtoFromGUID(protoJobID),
		})
		require.NoError(t, err)
		return rsp
	}

	require.Equal(t, companion.EResponseStatus_RS_OK, removeJob().GetStatus())

	// The removed job is unknown until the worker heals it with job info.
	next, err := client.ProcessBatch(context.Background(), processBatchRequest(t, nil))
	require.NoError(t, err)
	require.Equal(t, companion.EResponseStatus_RS_JOB_NOT_FOUND, next.GetStatus())

	// Removal is idempotent.
	require.Equal(t, companion.EResponseStatus_RS_OK, removeJob().GetStatus())

	// Job info heals the removed job: the entry is recreated, and the
	// worker's reconcile pass reclaims it if its job is gone.
	late, err := client.ProcessBatch(context.Background(), processBatchRequest(t, protoJobInfo(t)))
	require.NoError(t, err)
	require.Equal(t, companion.EResponseStatus_RS_OK, late.GetStatus())
}

func TestListJobsReportsRegistry(t *testing.T) {
	_, client := startTestServer(t, echoComputation())

	list := func() *companion.TRspListJobs {
		rsp, err := client.ListJobs(context.Background(), &companion.TReqListJobs{
			RequestId: misc.NewProtoFromGUID(testRequestID),
		})
		require.NoError(t, err)
		return rsp
	}

	rsp := list()
	require.Equal(t, companion.EResponseStatus_RS_OK, rsp.GetStatus())
	require.Empty(t, rsp.GetJobIds())
	require.EqualValues(t, os.Getpid(), rsp.GetProcessId())

	first, err := client.ProcessBatch(context.Background(), processBatchRequest(t, protoJobInfo(t)))
	require.NoError(t, err)
	require.Equal(t, companion.EResponseStatus_RS_OK, first.GetStatus())

	rsp = list()
	require.Len(t, rsp.GetJobIds(), 1)
	require.Equal(t, protoJobID, misc.NewGUIDFromProto(rsp.GetJobIds()[0]))

	_, err = client.RemoveJob(context.Background(), &companion.TReqRemoveJob{
		RequestId: misc.NewProtoFromGUID(testRequestID),
		JobId:     misc.NewProtoFromGUID(protoJobID),
	})
	require.NoError(t, err)
	require.Empty(t, list().GetJobIds())
}

func TestAbandonedRequestDoesNotRegisterJob(t *testing.T) {
	service := &companionService{
		jobs:   newJobCache(),
		logger: (&nop.Logger{}).Structured(),
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	_, err := service.PutJob(ctx, &companion.TReqPutJob{
		RequestId:     misc.NewProtoFromGUID(testRequestID),
		JobId:         misc.NewProtoFromGUID(protoJobID),
		ComputationId: proto.String("counter"),
		JobInfo:       protoJobInfo(t),
	})
	require.Error(t, err)
	require.Zero(t, service.jobs.Len())

	_, err = service.ProcessBatch(ctx, processBatchRequest(t, protoJobInfo(t)))
	require.Error(t, err)
	require.Zero(t, service.jobs.Len())
}

func TestProcessBatchSurvivesPanicInUserCode(t *testing.T) {
	panicking := NewRowComputation("counter", RowFunc(
		func(context.Context, Runtime, ExtendedMessage, OutputCollector) error {
			panic("user code exploded")
		}))
	logger := newRecordingLogger()
	s := NewServer(Config{}, WithLogger(logger), withoutCPUAccounting(), withoutMemoryAccounting())
	require.NoError(t, s.Register(panicking))
	require.NoError(t, s.StartAsync())
	t.Cleanup(s.Stop)
	client := dial(t, s.Port())

	req := processBatchRequest(t, protoJobInfo(t))
	rsp, err := client.ProcessBatch(context.Background(), req)
	require.Nil(t, rsp)
	require.Equal(t, codes.Internal, status.Code(err))
	require.Contains(t, status.Convert(err).Message(), "user code exploded")
	require.NotContains(t, status.Convert(err).Message(), "goroutine")
	require.Len(t, logger.messages(), 1)
	require.Contains(t, logger.lastString("stack_trace"), "goroutine")
	require.Equal(t, protoJobID.String(), logger.lastString("job_id"))
	require.Equal(t, testRequestID.String(), logger.lastString("request_id"))

	require.Equal(t, map[string]string{"counter": "Transform"}, companionInfoOf(t, client))
}

func TestProcessBatchReleasesResourcesOnPanic(t *testing.T) {
	f := newResourceFixture()
	require.Equal(t, resOK, f.execute("r", commandInit, initArg(t, defaultInitSpec())).status)
	panicking := NewRowComputation("counter", RowFunc(
		func(context.Context, Runtime, ExtendedMessage, OutputCollector) error {
			panic("batch failed")
		}))
	service := &companionService{
		computations: map[string]*Computation{"counter": panicking},
		jobs:         newJobCache(),
		resources:    f.store,
		logger:       nopLogger(),
	}

	// The gRPC interceptor converts the computation error to an RPC status.
	server := newGRPCServer(service, false)
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	served := make(chan error, 1)
	go func() { served <- server.Serve(listener) }()
	t.Cleanup(func() {
		server.Stop()
		require.NoError(t, <-served)
	})
	client := dial(t, listener.Addr().(*net.TCPAddr).Port)

	_, err = client.ProcessBatch(t.Context(), resourceProcessBatchRequest(t, 0))
	require.Equal(t, codes.Internal, status.Code(err))
	require.ErrorContains(t, err, "batch failed")
	require.False(t, f.instances[0].unloaded)
	require.Equal(t, resOK, f.execute("r", commandUnload, unloadArg(t, incarnationA)).status)
	require.Equal(t, 1, f.instances[0].unloadCount)
}

func TestProcessBatchHandsRequestContextToUserCode(t *testing.T) {
	entered := make(chan struct{})
	observed := make(chan error, 1)
	blocking := NewRowComputation("counter", RowFunc(
		func(ctx context.Context, _ Runtime, _ ExtendedMessage, _ OutputCollector) error {
			close(entered)
			<-ctx.Done()
			observed <- ctx.Err()
			return ctx.Err()
		}))
	_, client := startTestServer(t, blocking)

	req := processBatchRequest(t, protoJobInfo(t))
	ctx, cancel := context.WithCancel(context.Background())
	go func() { _, _ = client.ProcessBatch(ctx, req) }()

	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("the computation was never called")
	}
	cancel()

	select {
	case err := <-observed:
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(5 * time.Second):
		t.Fatal("cancelling the call did not reach user code")
	}
}

func TestProcessBatchReturnsHandlerErrorText(t *testing.T) {
	failing := NewRowComputation("counter", RowFunc(
		func(context.Context, Runtime, ExtendedMessage, OutputCollector) error {
			return errors.New("cannot update ledger")
		}))
	logger := newRecordingLogger()
	s := NewServer(Config{}, WithLogger(logger), withoutCPUAccounting(), withoutMemoryAccounting())
	require.NoError(t, s.Register(failing))
	require.NoError(t, s.StartAsync())
	t.Cleanup(s.Stop)

	client := dial(t, s.Port())
	rsp, err := client.ProcessBatch(context.Background(), processBatchRequest(t, protoJobInfo(t)))
	require.Nil(t, rsp)
	require.Equal(t, codes.Internal, status.Code(err))
	require.Contains(t, status.Convert(err).Message(), "cannot update ledger")

	require.Len(t, logger.messages(), 1)
	require.Contains(t, logger.messages()[0], "process batch failed")
	require.Empty(t, logger.lastString("stack_trace"))
}

type recordingLogger struct {
	log.Structured

	mu         sync.Mutex
	recorded   []string
	lastFields []log.Field
}

func newRecordingLogger() *recordingLogger {
	return &recordingLogger{Structured: (&nop.Logger{}).Structured()}
}

func (l *recordingLogger) Error(msg string, fields ...log.Field) {
	l.mu.Lock()
	defer l.mu.Unlock()

	l.recorded = append(l.recorded, msg)
	l.lastFields = slices.Clone(fields)
}

func (l *recordingLogger) lastString(key string) string {
	l.mu.Lock()
	defer l.mu.Unlock()

	for _, field := range l.lastFields {
		if field.Key() == key {
			return field.String()
		}
	}
	return ""
}

func (l *recordingLogger) messages() []string {
	l.mu.Lock()
	defer l.mu.Unlock()

	return slices.Clone(l.recorded)
}

func TestServerServesHealthProtocol(t *testing.T) {
	s := NewServer(Config{})
	require.NoError(t, s.StartAsync())
	t.Cleanup(s.Stop)

	rsp, err := grpc_health_v1.NewHealthClient(dialConn(t, s.Port())).
		Check(context.Background(), &grpc_health_v1.HealthCheckRequest{})
	require.NoError(t, err)
	require.Equal(t, grpc_health_v1.HealthCheckResponse_SERVING, rsp.GetStatus())
}

func TestGetJfrIsJavaOnly(t *testing.T) {
	_, client := startTestServer(t, echoComputation())

	rsp, err := client.GetJfr(context.Background(), &companion.TReqGetJfr{})
	require.NoError(t, err)
	require.Equal(t, companion.EResponseStatus_RS_ERROR, rsp.GetStatus())
	require.Contains(t, rsp.GetErrorMessage(), "Java")
}

func TestProcessBatchRejectsUninitializedResourceInBand(t *testing.T) {
	_, client := startResourceTestServer(t, resourceReadingComputation(nil))

	req := resourceProcessBatchRequest(t, 0)
	rsp, err := client.ProcessBatch(context.Background(), req)
	require.NoError(t, err)
	require.Equal(t, companion.EResponseStatus_RS_RESOURCE_NOT_INITIALIZED, rsp.GetStatus())
}

func TestProcessBatchSeesInitializedResource(t *testing.T) {
	observed := make(chan Resource, 1)
	_, client := startResourceTestServer(t, resourceReadingComputation(observed))
	ctx := context.Background()

	initRsp, err := client.ResourceExecute(ctx, &companion.TReqResourceExecute{
		RequestId:  misc.NewProtoFromGUID(testRequestID),
		ResourceId: proto.String("r"),
		Command:    companion.EResourceCommand_RC_INIT.Enum(),
		Argument:   initArg(t, defaultInitSpec()),
	})
	require.NoError(t, err)
	require.Equal(t, companion.EResourceExecuteStatus_RES_OK, initRsp.GetStatus())

	rsp, err := client.ProcessBatch(ctx, resourceProcessBatchRequest(t, 0))
	require.NoError(t, err)
	require.Equal(t, companion.EResponseStatus_RS_OK, rsp.GetStatus())

	resource := <-observed
	tracking, ok := resource.(*trackingResource)
	require.True(t, ok)
	require.True(t, tracking.loaded)

	// A reference at a stale configuration generation rejects the batch in-band.
	rsp, err = client.ProcessBatch(ctx, resourceProcessBatchRequest(t, 3))
	require.NoError(t, err)
	require.Equal(t, companion.EResponseStatus_RS_RESOURCE_NOT_INITIALIZED, rsp.GetStatus())
}

func TestProcessBatchKeepsResourceAliveUntilItFinishes(t *testing.T) {
	observed := make(chan Resource, 1)
	proceed := make(chan struct{})
	resume := sync.OnceFunc(func() { close(proceed) })
	defer resume()
	computation := NewRowComputation("counter", RowFunc(
		func(_ context.Context, rt Runtime, _ ExtendedMessage, _ OutputCollector) error {
			resource, err := rt.GetResource("view")
			if err != nil {
				return err
			}
			observed <- resource
			<-proceed
			return nil
		}))

	_, client := startResourceTestServer(t, computation)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	initRsp, err := client.ResourceExecute(ctx, &companion.TReqResourceExecute{
		RequestId:  misc.NewProtoFromGUID(testRequestID),
		ResourceId: proto.String("r"),
		Command:    companion.EResourceCommand_RC_INIT.Enum(),
		Argument:   initArg(t, defaultInitSpec()),
	})
	require.NoError(t, err)
	require.Equal(t, companion.EResourceExecuteStatus_RES_OK, initRsp.GetStatus())

	type batchResult struct {
		rsp *companion.TRspProcessBatch
		err error
	}
	results := make(chan batchResult, 1)
	request := resourceProcessBatchRequest(t, 0)
	go func() {
		rsp, err := client.ProcessBatch(ctx, request)
		results <- batchResult{rsp: rsp, err: err}
	}()

	var resource *trackingResource
	select {
	case value := <-observed:
		require.IsType(t, resource, value)
		resource = value.(*trackingResource)
	case result := <-results:
		t.Fatalf("batch returned before resource lookup: response=%v, error=%v", result.rsp, result.err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}

	// Retiring the resource under the running batch must not tear down the
	// instance the computation is still holding.
	unloadRsp, err := client.ResourceExecute(ctx, &companion.TReqResourceExecute{
		RequestId:  misc.NewProtoFromGUID(testRequestID),
		ResourceId: proto.String("r"),
		Command:    companion.EResourceCommand_RC_UNLOAD.Enum(),
		Argument:   unloadArg(t, incarnationA),
	})
	require.NoError(t, err)
	require.Equal(t, companion.EResourceExecuteStatus_RES_OK, unloadRsp.GetStatus())
	require.False(t, resource.unloaded)

	resume()
	result := <-results
	require.NoError(t, result.err)
	require.Equal(t, companion.EResponseStatus_RS_OK, result.rsp.GetStatus())

	// The batch released the last reference, so the hook has run by now.
	require.True(t, resource.unloaded)
}

func TestResourceExecuteReportsUnknownClass(t *testing.T) {
	_, client := startResourceTestServer(t, resourceReadingComputation(nil))

	spec := defaultInitSpec()
	spec.resourceClass = "Unknown"
	rsp, err := client.ResourceExecute(context.Background(), &companion.TReqResourceExecute{
		RequestId:  misc.NewProtoFromGUID(testRequestID),
		ResourceId: proto.String("r"),
		Command:    companion.EResourceCommand_RC_INIT.Enum(),
		Argument:   initArg(t, spec),
	})
	require.NoError(t, err)
	require.Equal(t, companion.EResourceExecuteStatus_RES_RESOURCE_NOT_FOUND, rsp.GetStatus())
	require.Contains(t, rsp.GetError().GetMessage(), "no factory")
}

func TestCompanionShutdownDrainsBatchBeforeResourceUnload(t *testing.T) {
	for _, transport := range []string{TransportGRPC, TransportYTRPC} {
		t.Run(transport+"/graceful", func(t *testing.T) { testCompanionShutdown(t, transport, false) })
		t.Run(transport+"/forced", func(t *testing.T) { testCompanionShutdown(t, transport, true) })
	}
}

func testCompanionShutdown(t *testing.T, transport string, force bool) {
	ctx, shutdown := context.WithCancel(context.Background())
	defer shutdown()
	inBatch := make(chan struct{})
	canceled := make(chan struct{})
	proceed := make(chan struct{})
	resume := sync.OnceFunc(func() { close(proceed) })
	defer resume()
	resource := &trackingResource{}
	s := NewServer(Config{Transport: transport}, withoutCPUAccounting(), withoutMemoryAccounting())
	require.NoError(t, s.RegisterResource("TrackingResource", func() Resource { return resource }))
	require.NoError(t, s.Register(NewRowComputation("counter", RowFunc(
		func(ctx context.Context, rt Runtime, _ ExtendedMessage, _ OutputCollector) error {
			if _, err := rt.GetResource("view"); err != nil {
				return err
			}
			close(inBatch)
			select {
			case <-proceed:
				return nil
			case <-ctx.Done():
				close(canceled)
				<-proceed
				return ctx.Err()
			}
		}))))

	done := make(chan error, 1)
	gracePeriod := 20 * time.Second
	if force {
		gracePeriod = 0
	}
	go func() { done <- s.runUntilShutdown(ctx, gracePeriod) }()
	require.Eventually(t, s.Running, 5*time.Second, time.Millisecond)
	port := s.Port()
	rpcCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	initReq := &companion.TReqResourceExecute{
		RequestId:  misc.NewProtoFromGUID(testRequestID),
		ResourceId: proto.String("r"),
		Command:    commandInit.Enum(),
		Argument:   initArg(t, defaultInitSpec()),
	}
	request := resourceProcessBatchRequest(t, 0)
	result := make(chan error, 1)
	if transport == TransportYTRPC {
		client := dialYTRPC(t, s)
		var initRsp companion.TRspResourceExecute
		require.NoError(t, client.Send(rpcCtx, companionServiceName, "ResourceExecute", initReq, &initRsp))
		require.Equal(t, resOK, initRsp.GetStatus())
		go func() {
			result <- client.Send(rpcCtx, companionServiceName, "ProcessBatch", request, &companion.TRspProcessBatch{})
		}()
	} else {
		client := dial(t, port)
		initRsp, err := client.ResourceExecute(rpcCtx, initReq)
		require.NoError(t, err)
		require.Equal(t, resOK, initRsp.GetStatus())
		go func() {
			_, err := client.ProcessBatch(rpcCtx, request)
			result <- err
		}()
	}
	select {
	case <-inBatch:
	case err := <-result:
		t.Fatalf("batch returned before entering user code: %v", err)
	}

	shutdown()
	select {
	case <-resource.rctx.Lifetime.Done():
	case <-rpcCtx.Done():
		t.Fatal("shutdown waited for the batch before canceling the resource")
	}
	if force {
		select {
		case <-canceled:
		case <-rpcCtx.Done():
			t.Fatal("forced stop did not cancel the handler")
		}
		require.Error(t, <-result)
		select {
		case err := <-done:
			t.Fatalf("shutdown returned while the canceled handler held the resource: %v", err)
		case <-time.After(100 * time.Millisecond):
		}
		resume()
	} else {
		// GracefulStop closes the listener before it waits for this batch.
		require.Eventually(t, func() bool {
			conn, err := net.DialTimeout("tcp", net.JoinHostPort("localhost", strconv.Itoa(port)), time.Second)
			if err != nil {
				return true
			}
			_ = conn.Close()
			return false
		}, 5*time.Second, time.Millisecond)
		resume()
		require.NoError(t, <-result)
	}
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-rpcCtx.Done():
		t.Fatal("shutdown did not finish after releasing the handler")
	}
	require.Equal(t, 1, resource.unloadCount)
}

// The subprocess uses the real signal handler installed by Pipeline.Run.
func TestPipelineRunUnloadsResourceOnSIGTERM(t *testing.T) {
	const readyEnv = "FLOW_TEST_COMPANION_READY"
	if ready := os.Getenv(readyEnv); ready != "" {
		p := NewPipeline()
		resource := &trackingResource{}
		p.AddResource("TrackingResource", func() Resource { return resource })
		server := make(chan *Server, 1)
		done := make(chan error, 1)
		go func() {
			done <- p.Run(withoutCPUAccounting(), withoutMemoryAccounting(), func(s *Server) { server <- s })
		}()
		s := <-server
		require.Eventually(t, s.Running, 5*time.Second, time.Millisecond)
		require.NoError(t, os.WriteFile(ready, []byte(strconv.Itoa(s.Port())), 0600))
		require.NoError(t, <-done)
		require.Equal(t, 1, resource.unloadCount)
		require.Equal(t, "sigterm-resource", resource.rctx.ResourceID)
		fmt.Println("unloaded", resource.rctx.ResourceID)
		return
	}

	ready := filepath.Join(t.TempDir(), "port")
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^"+t.Name()+"$")
	cmd.Env = append(os.Environ(), readyEnv+"="+ready, ModeEnvVar+"="+WorkerMode, ConfigEnvVar+"={port=0;}")
	var output bytes.Buffer
	cmd.Stdout, cmd.Stderr = &output, &output
	require.NoError(t, cmd.Start())
	defer func() {
		if cmd.ProcessState == nil {
			cancel()
			_ = cmd.Wait()
		}
		if t.Failed() {
			t.Log(output.String())
		}
	}()
	var port int
	require.Eventually(t, func() bool {
		raw, err := os.ReadFile(ready)
		if err != nil {
			return false
		}
		port, err = strconv.Atoi(string(raw))
		return err == nil && port > 0
	}, 10*time.Second, 10*time.Millisecond)
	rsp, err := dial(t, port).ResourceExecute(ctx, &companion.TReqResourceExecute{
		RequestId:  misc.NewProtoFromGUID(testRequestID),
		ResourceId: proto.String("sigterm-resource"),
		Command:    commandInit.Enum(),
		Argument:   initArg(t, defaultInitSpec()),
	})
	require.NoError(t, err)
	require.Equal(t, resOK, rsp.GetStatus())
	require.NoError(t, cmd.Process.Signal(syscall.SIGTERM))
	require.NoError(t, cmd.Wait())
	require.Contains(t, output.String(), "unloaded sigterm-resource")
}

func TestServerStopUnloadsHostedResources(t *testing.T) {
	instances := make(chan *trackingResource, 1)
	s := NewServer(Config{}, withoutCPUAccounting(), withoutMemoryAccounting())
	require.NoError(t, s.Register(resourceReadingComputation(nil)))
	require.NoError(t, s.RegisterResource("TrackingResource", func() Resource {
		resource := &trackingResource{}
		instances <- resource
		return resource
	}))
	require.NoError(t, s.StartAsync())
	t.Cleanup(s.Stop)
	client := dial(t, s.Port())

	initRsp, err := client.ResourceExecute(context.Background(), &companion.TReqResourceExecute{
		RequestId:  misc.NewProtoFromGUID(testRequestID),
		ResourceId: proto.String("r"),
		Command:    companion.EResourceCommand_RC_INIT.Enum(),
		Argument:   initArg(t, defaultInitSpec()),
	})
	require.NoError(t, err)
	require.Equal(t, companion.EResourceExecuteStatus_RES_OK, initRsp.GetStatus())
	resource := <-instances

	// The generation that stops takes its hosted instances with it, instead of
	// leaving their pools and goroutines running beside a restart's.
	s.Stop()
	require.Equal(t, 1, resource.unloadCount)

	s.Stop()
	require.Equal(t, 1, resource.unloadCount)
}

func startResourceTestServer(
	t *testing.T,
	computation *Computation,
) (server *Server, client companion.CompanionServiceClient) {
	t.Helper()

	server = NewServer(Config{}, withoutCPUAccounting(), withoutMemoryAccounting())
	require.NoError(t, server.Register(computation))
	require.NoError(t, server.RegisterResource("TrackingResource", func() Resource { return &trackingResource{} }))
	require.NoError(t, server.StartAsync())
	t.Cleanup(server.Stop)

	return server, dial(t, server.Port())
}

func resourceReadingComputation(observed chan Resource) *Computation {
	return NewRowComputation("counter", RowFunc(
		func(_ context.Context, rt Runtime, _ ExtendedMessage, _ OutputCollector) error {
			resource, err := rt.GetResource("view")
			if err != nil {
				return err
			}
			if observed != nil {
				observed <- resource
			}
			return nil
		}))
}

func resourceProcessBatchRequest(t *testing.T, configurationGeneration uint64) *companion.TReqProcessBatch {
	t.Helper()

	req := processBatchRequest(t, protoJobInfo(t))
	req.JobInfo.CompanionResources = []*companion.TCompanionResourceInstanceReference{{
		ResourceId:              proto.String("r"),
		IncarnationId:           misc.NewProtoFromGUID(mustParseGUID(t, incarnationA)),
		ConfigurationGeneration: proto.Uint64(configurationGeneration),
		Alias:                   proto.String("view"),
	}}
	return req
}

func TestUnsupportedOrderedSourceKeepsCompanionAvailable(t *testing.T) {
	_, client := startTestServer(t, echoComputation())
	_, err := client.OrderedSourceExecute(context.Background(), &companion.TReqOrderedSourceExecute{
		RequestId:      misc.NewProtoFromGUID(testRequestID),
		ConnectorClass: proto.String("yt_queue"),
		Parameters:     []byte("{}"),
		Operation:      &companion.TReqOrderedSourceExecute_ListPartitions{ListPartitions: &companion.TReqOrderedSourceExecute_TListPartitions{}},
	})
	require.Equal(t, codes.Unimplemented, status.Code(err))
	companionInfoOf(t, client)
}

func startTestServer(
	t *testing.T,
	computations ...*Computation,
) (server *Server, client companion.CompanionServiceClient) {
	t.Helper()

	server = NewServer(Config{}, withoutCPUAccounting(), withoutMemoryAccounting())
	require.NoError(t, server.Register(computations...))
	require.NoError(t, server.StartAsync())
	t.Cleanup(server.Stop)

	return server, dial(t, server.Port())
}

func withoutCPUAccounting() ServerOption {
	return func(s *Server) {
		s.cpuProfiler = nil
	}
}

func withoutMemoryAccounting() ServerOption {
	return func(s *Server) {
		s.memoryProbe = nil
	}
}

func dial(t *testing.T, port int) companion.CompanionServiceClient {
	t.Helper()
	return companion.NewCompanionServiceClient(dialConn(t, port))
}

func dialConn(t *testing.T, port int) *grpc.ClientConn {
	t.Helper()

	conn, err := grpc.NewClient(
		net.JoinHostPort("localhost", strconv.Itoa(port)),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })

	return conn
}

func echoComputation() *Computation {
	return NewRowComputation("counter", RowFunc(
		func(_ context.Context, rt Runtime, _ ExtendedMessage, out OutputCollector) error {
			b, err := rt.MessageBuilder("clicks")
			if err != nil {
				return err
			}
			msg, err := b.Set("url", "seen").Finish()
			if err != nil {
				return err
			}
			out.AddMessage(msg)
			return nil
		}))
}

func noopRowFunc() RowFunc {
	return func(context.Context, Runtime, ExtendedMessage, OutputCollector) error { return nil }
}

func noopBatchFunc() BatchFunc {
	return func(context.Context, Runtime, []ExtendedMessage, OutputCollector) error { return nil }
}

func protoJobInfoWithWindowSize(t *testing.T, windowSize int64) *companion.TJobInfo {
	t.Helper()

	info := protoJobInfo(t)
	info.DynamicSpec = fmt.Appendf(nil, `{parameters = {window_size = %d}}`, windowSize)
	return info
}

func processBatchRequest(t *testing.T, info *companion.TJobInfo) *companion.TReqProcessBatch {
	t.Helper()
	return &companion.TReqProcessBatch{
		RequestId:     misc.NewProtoFromGUID(testRequestID),
		JobId:         misc.NewProtoFromGUID(protoJobID),
		ComputationId: proto.String("counter"),
		JobInfo:       info,
		Messages: []*companion.TReqProcessBatch_TExtendedMessage{
			clickMessage(t, "m-1", "http://a", batchKey(t, 17, "user-1")),
		},
	}
}

func requireAnswered(t *testing.T, reqID, jobID, gotReqID, gotJobID *misc.TGuid, metrics *companion.TResponseMetrics) {
	t.Helper()

	require.Equal(t, reqID.GetFirst(), gotReqID.GetFirst())
	require.Equal(t, reqID.GetSecond(), gotReqID.GetSecond())
	require.Equal(t, jobID.GetFirst(), gotJobID.GetFirst())
	require.Equal(t, jobID.GetSecond(), gotJobID.GetSecond())

	require.NotNil(t, metrics)
	require.Zero(t, metrics.GetCpuTimeNs())
	require.Zero(t, metrics.GetAllocatedBytes())
}

func companionInfoOf(t *testing.T, client companion.CompanionServiceClient) map[string]string {
	t.Helper()

	rsp, err := client.CompanionInfo(context.Background(), &companion.TReqCompanionInfo{})
	require.NoError(t, err)
	require.Equal(t, companion.EResponseStatus_RS_OK, rsp.GetStatus())

	var info struct {
		Computations map[string]struct {
			ComputationID   string `yson:"computation_id"`
			ComputationType string `yson:"computation_type"`
		} `yson:"computations"`
	}
	require.NoError(t, yson.Unmarshal(rsp.GetPayload(), &info))

	types := map[string]string{}
	for id, computation := range info.Computations {
		require.Equal(t, id, computation.ComputationID)
		types[id] = computation.ComputationType
	}
	return types
}

func unsetEnv(t *testing.T, key string) {
	t.Helper()

	old, ok := os.LookupEnv(key)
	require.NoError(t, os.Unsetenv(key))
	t.Cleanup(func() {
		if ok {
			_ = os.Setenv(key, old)
		} else {
			_ = os.Unsetenv(key)
		}
	})
}
