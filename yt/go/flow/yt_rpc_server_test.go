package flow

import (
	"context"
	"fmt"
	"math"
	"net"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/protoadapt"

	"go.ytsaurus.tech/library/go/core/log/nop"
	"go.ytsaurus.tech/yt/go/bus"
	"go.ytsaurus.tech/yt/go/flow/proto/companion"
	"go.ytsaurus.tech/yt/go/proto/core/rpc"
	"go.ytsaurus.tech/yt/go/yson"
	"go.ytsaurus.tech/yt/go/yterrors"
)

func dialYTRPC(t *testing.T, s *Server) *bus.ClientConn {
	t.Helper()
	client := bus.NewClient(t.Context(), fmt.Sprintf("127.0.0.1:%d", s.Port()))
	t.Cleanup(client.Close)
	return client
}

func testSlice(index, offset, length uint32) *companion.TAttachmentSlice {
	return &companion.TAttachmentSlice{AttachmentIndex: &index, Offset: &offset, Length: &length}
}

func TestYTRPCUnixSocket(t *testing.T) {
	if runtime.GOOS != "linux" && runtime.GOOS != "darwin" {
		t.Skip("The C++ Bus does not support Unix sockets on this platform")
	}

	// The absolute path in the worker config exceeds the Unix socket path limit.
	root := t.TempDir()
	dir := filepath.Join(root, strings.Repeat("x", 120))
	require.NoError(t, os.MkdirAll(filepath.Join(dir, "@worker"), 0700))
	alias := filepath.Join(root, strings.Repeat("y", 120))
	require.NoError(t, os.Symlink(dir, alias))
	t.Chdir(dir)
	path := filepath.Join(alias, "@worker", "rpc.sock")
	config, err := ParseConfig(WorkerMode, fmt.Appendf(nil, `{transport=yt_rpc;port=1234;unix_domain_socket_path=%q}`, path))
	require.NoError(t, err)
	s := NewServer(config, withoutCPUAccounting(), withoutMemoryAccounting())
	t.Cleanup(s.Stop)

	// Only the worker may remove a stale socket before spawning a replacement.
	require.NoError(t, os.WriteFile(path, []byte("occupied"), 0600))
	require.Error(t, s.StartAsync())
	require.FileExists(t, path)
	require.NoError(t, os.Remove(path))

	other := t.TempDir()
	require.NoError(t, os.Mkdir(filepath.Join(other, "@worker"), 0700))
	unrelated := filepath.Join(other, "@worker", "rpc.sock")
	require.NoError(t, os.WriteFile(unrelated, []byte("unrelated"), 0600))
	for range 2 {
		require.NoError(t, s.StartAsync())
		require.Zero(t, s.Port())
		client := bus.NewClient(t.Context(), "./@worker/rpc.sock", bus.WithNetwork("unix"))
		t.Cleanup(client.Close)
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		err := client.Send(ctx, companionServiceName, "CompanionInfo", &companion.TReqCompanionInfo{}, &companion.TRspCompanionInfo{})
		cancel()
		require.NoError(t, err)
		t.Chdir(other)
		s.Stop()
		require.NoFileExists(t, path)
		require.FileExists(t, unrelated)
		t.Chdir(dir)
	}
}

func TestYTRPCProcessBatch(t *testing.T) {
	echo := NewRowComputation("counter", RowFunc(func(_ context.Context, rt Runtime, msg ExtendedMessage, out OutputCollector) error {
		out.AddMessage(msg.Message)
		internal, err := rt.InternalState("counters")
		if err != nil {
			return err
		}
		value, ok := internal.Get(msg.Key)
		if !ok {
			return fmt.Errorf("missing counter")
		}
		if err := internal.Set(msg.Key, value); err != nil {
			return err
		}
		joined, err := rt.JoinedExternalState("/joined")
		if err != nil {
			return err
		}
		row, ok := joined.Get(msg.Key)
		if !ok {
			return fmt.Errorf("missing joined state")
		}
		external, err := rt.ExternalState("/state")
		if err != nil {
			return err
		}
		if _, ok := external.Get(msg.Key); !ok {
			return fmt.Errorf("missing external state")
		}
		return external.Set(msg.Key, row)
	}))

	s := NewServer(Config{Transport: TransportYTRPC}, withoutCPUAccounting(), withoutMemoryAccounting())
	require.NoError(t, s.Register(echo))
	require.NoError(t, s.StartAsync())
	t.Cleanup(s.Stop)
	client := dialYTRPC(t, s)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	req := processBatchRequest(t, protoJobInfo(t))
	msg := req.Messages[0]
	payload := msg.Message.Payload
	msg.Message.Payload = []byte{}
	msg.PayloadAttachment = testSlice(0, 0, uint32(len(payload)))
	part := append([]byte(nil), payload...)
	part = append(part, "abc"...)
	large := encodeRow(t, externalStateRow(t, 5, strings.Repeat("x", 1024)))
	row := encodeRow(t, externalStateRow(t, 5, "gold"))
	state := func(name string, ref *companion.TAttachmentSlice) []*companion.TState {
		return []*companion.TState{{
			Name:       proto.String(name),
			StateItems: []*companion.TStateItem{{Key: msg.Key, Reset_: proto.Bool(false), StateAttachment: ref}},
		}}
	}
	req.InternalStates = state("counters", testSlice(0, uint32(len(payload)), 3))
	req.ExternalStates = state("/state", testSlice(1, 0, uint32(len(large))))
	req.JoinedExternalStates = state("/joined", testSlice(0, uint32(len(part)), uint32(len(row))))
	part = append(part, row...)
	req.ExternalStates[0].Schema = encodeSchema(t, externalStateSchema())
	req.JoinedExternalStates[0].Schema = req.ExternalStates[0].Schema

	var rsp companion.TRspProcessBatch
	var parts [][]byte
	require.NoError(t, client.Send(ctx, companionServiceName, "ProcessBatch", req, &rsp,
		bus.WithAttachments(part, large), bus.WithResponseAttachments(&parts)))
	require.Equal(t, [][]byte{part}, parts)
	require.Equal(t, companion.EResponseStatus_RS_OK, rsp.GetStatus())
	requireAnswered(t, req.RequestId, req.JobId, rsp.RequestId, rsp.JobId, rsp.Metrics)
	check := func(ref *companion.TAttachmentSlice, want []byte) {
		t.Helper()
		require.NotNil(t, ref)
		got, err := attachmentBytes(parts, ref)
		require.NoError(t, err)
		require.Equal(t, want, got)
	}
	require.Len(t, rsp.Data.Output, 1)
	group := rsp.Data.Output[0]
	require.Len(t, group.MessagePayloadAttachments, 1)
	require.Empty(t, group.Messages[0].Payload)
	check(group.MessagePayloadAttachments[0], payload)
	for _, states := range [][]*companion.TState{rsp.Data.InternalStates, rsp.Data.ExternalStates} {
		require.Len(t, states, 1)
		require.Len(t, states[0].StateItems, 1)
		require.Nil(t, states[0].StateItems[0].State)
	}
	check(rsp.Data.InternalStates[0].StateItems[0].StateAttachment, []byte("abc"))
	check(rsp.Data.ExternalStates[0].StateItems[0].StateAttachment, row)

	s.Stop()
	require.NoError(t, s.StartAsync())
	client = dialYTRPC(t, s)
	require.NoError(t, client.Send(ctx, companionServiceName, "ProcessBatch", processBatchRequest(t, nil), &rsp))
	require.Equal(t, companion.EResponseStatus_RS_JOB_NOT_FOUND, rsp.GetStatus())
}

func TestYTRPCJobLifecycleAndErrors(t *testing.T) {
	s := NewServer(Config{Transport: TransportYTRPC}, withoutCPUAccounting(), withoutMemoryAccounting())
	require.NoError(t, s.Register(echoComputation()))
	require.NoError(t, s.StartAsync())
	t.Cleanup(s.Stop)
	client := dialYTRPC(t, s)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	call := func(method string, req, rsp protoadapt.MessageV1) {
		t.Helper()
		require.NoError(t, client.Send(ctx, companionServiceName, method, req, rsp))
	}
	var info companion.TRspCompanionInfo
	call("CompanionInfo", &companion.TReqCompanionInfo{}, &info)
	var advertised companionInfo
	require.NoError(t, yson.Unmarshal(info.Payload, &advertised))
	require.Contains(t, advertised.Computations, "counter")
	require.Equal(t, 512<<20, advertised.MaxBatchRequestSize)

	req := processBatchRequest(t, nil)
	put := &companion.TReqPutJob{
		RequestId: req.RequestId, JobId: req.JobId, ComputationId: req.ComputationId, JobInfo: protoJobInfo(t),
	}
	call("PutJob", put, &companion.TRspPutJob{})
	var jobs companion.TRspListJobs
	list := &companion.TReqListJobs{RequestId: req.RequestId}
	call("ListJobs", list, &jobs)
	require.Len(t, jobs.JobIds, 1)
	require.True(t, proto.Equal(req.JobId, jobs.JobIds[0]))

	req.ComputationId = proto.String("absent")
	err := client.Send(ctx, companionServiceName, "ProcessBatch", req, &companion.TRspProcessBatch{})
	require.ErrorContains(t, err, "absent")
	call("RemoveJob", &companion.TReqRemoveJob{RequestId: req.RequestId, JobId: req.JobId}, &companion.TRspRemoveJob{})
	call("ListJobs", list, &jobs)
	require.Empty(t, jobs.JobIds)

	var resource companion.TRspResourceExecute
	call("ResourceExecute", &companion.TReqResourceExecute{
		RequestId: req.RequestId, ResourceId: proto.String("unused"), Command: companion.EResourceCommand_RC_INIT.Enum(),
		Argument: initArg(t, defaultInitSpec()),
	}, &resource)
	require.Equal(t, companion.EResourceExecuteStatus_RES_RESOURCE_NOT_FOUND, resource.GetStatus())
	var jfr companion.TRspGetJfr
	call("GetJfr", &companion.TReqGetJfr{}, &jfr)
	require.Equal(t, companion.EResponseStatus_RS_ERROR, jfr.GetStatus())
}

func TestYTRPCInvalidAttachments(t *testing.T) {
	req := processBatchRequest(t, nil)
	msg := req.Messages[0]
	msg.PayloadAttachment = testSlice(0, 0, 1)
	require.Error(t, resolveBatchAttachments(req, [][]byte{msg.Message.Payload}))
	msg.Message.Payload = []byte{}
	for _, ref := range []*companion.TAttachmentSlice{
		testSlice(1, 0, 0), testSlice(2, 0, 0), testSlice(0, 1, 1), testSlice(0, math.MaxUint32, 2),
	} {
		msg.PayloadAttachment = ref
		body, err := proto.Marshal(req)
		require.NoError(t, err)
		_, err = (&companionService{}).processYTRPCBatch(t.Context(), &bus.Request{Body: body, Attachments: [][]byte{{1}, nil}})
		require.True(t, yterrors.ContainsErrorCode(err, yterrors.CodeProtocolError))
	}
	req.Messages = nil
	item := &companion.TStateItem{StateAttachment: testSlice(0, 0, 0), Reset_: proto.Bool(true)}
	req.InternalStates = []*companion.TState{{StateItems: []*companion.TStateItem{item}}}
	require.Error(t, resolveBatchAttachments(req, [][]byte{{}}))
	item.Reset_ = proto.Bool(false)
	item.State = []byte{}
	require.Error(t, resolveBatchAttachments(req, [][]byte{{}}))
	item.State = nil
	require.NoError(t, resolveBatchAttachments(req, [][]byte{{}}))
	require.NotNil(t, item.State)
}

func TestYTRPCSharedAttachmentPreservesStateBuffers(t *testing.T) {
	buf := []byte("first-untouched")
	value := make([]byte, 32<<10)
	large := make([]byte, len(value)+1)
	tail := []byte("last")
	attachments := batchAttachments{blockIndex: -1, remaining: (256 << 10) + len(tail)}
	first := attachments.add(buf[:5])
	require.Same(t, &buf[0], &attachments.parts[0][0])
	standalone := attachments.add(large)
	second := attachments.add(value[5:])
	packed := attachments.parts[0]
	for range 7 {
		attachments.add(value)
	}
	require.Len(t, attachments.parts[0], 256<<10)
	require.Same(t, &packed[0], &attachments.parts[0][0])
	last := attachments.add(tail)
	require.Equal(t, "first-untouched", string(buf))
	parts := attachments.parts
	require.Len(t, parts, 3)
	require.Same(t, &large[0], &parts[1][0])
	require.Same(t, &tail[0], &parts[2][0])
	for ref, want := range map[*companion.TAttachmentSlice][]byte{
		first: buf[:5], second: value[5:], standalone: large, last: tail,
	} {
		got, err := attachmentBytes(parts, ref)
		require.NoError(t, err)
		require.Equal(t, want, got)
	}
}

func TestYTRPCReset(t *testing.T) {
	reset := &companion.TStateItem{Reset_: proto.Bool(true)}
	data := &companion.TResponseData{ExternalStates: []*companion.TState{{StateItems: []*companion.TStateItem{reset}}}}
	parts, err := detachBatchPayloads(&companion.TRspProcessBatch{Data: data})
	require.NoError(t, err)
	require.Empty(t, parts)
	require.Nil(t, reset.StateAttachment)
}

func testYTRPCBatch(t *testing.T, handler RowFunc) (service *companionService, request *bus.Request) {
	t.Helper()
	service = &companionService{
		computations: map[string]*Computation{"counter": NewRowComputation("counter", handler)},
		jobs:         newJobCache(),
		logger:       (&nop.Logger{}).Structured(),
	}
	body, err := proto.Marshal(processBatchRequest(t, protoJobInfo(t)))
	require.NoError(t, err)
	return service, &bus.Request{Body: body}
}

func TestYTRPCWorkerDeadline(t *testing.T) {
	var deadlines []time.Time
	service, req := testYTRPCBatch(t, func(ctx context.Context, _ Runtime, _ ExtendedMessage, _ OutputCollector) error {
		deadline, _ := ctx.Deadline()
		deadlines = append(deadlines, deadline)
		return nil
	})
	now := time.Now().Truncate(time.Microsecond)
	req.Header = &rpc.TRequestHeader{
		StartTime: proto.Int64(now.Add(-time.Minute).UnixMicro()),
		Timeout:   proto.Int64((30 * time.Second).Microseconds()),
	}
	process := withWorkerDeadline(service.processYTRPCBatch)
	_, err := process(t.Context(), req)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	_, err = withWorkerDeadline(unary(service.CompanionInfo))(t.Context(), req)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.Empty(t, deadlines)
	require.Zero(t, service.jobs.Len())

	req.Header.StartTime = proto.Int64(now.UnixMicro())
	_, err = process(t.Context(), req)
	require.NoError(t, err)
	earlier := now.Add(10 * time.Second)
	ctx, cancel := context.WithDeadline(t.Context(), earlier)
	defer cancel()
	_, err = process(ctx, req)
	require.NoError(t, err)
	require.Equal(t, []time.Time{now.Add(30 * time.Second), earlier}, deadlines)
}

func TestYTRPCBatchSizeLimits(t *testing.T) {
	// Reuse one immutable buffer to exercise the wire limits without allocating a GiB.
	value := make([]byte, 1<<20)
	calls, updates := 0, 0
	service, req := testYTRPCBatch(t, func(_ context.Context, rt Runtime, _ ExtendedMessage, _ OutputCollector) error {
		calls++
		state, err := rt.InternalState("counters")
		if err != nil {
			return err
		}
		for i := range updates {
			if err := state.Set(batchKey(t, uint64(i), "user"), InternalState{Data: value}); err != nil {
				return err
			}
		}
		return nil
	})
	for range 512 {
		req.Attachments = append(req.Attachments, value)
	}
	_, err := service.processYTRPCBatch(t.Context(), req)
	require.True(t, yterrors.ContainsErrorCode(err, 3312))
	require.Zero(t, calls)
	require.Zero(t, service.jobs.Len())

	req.Attachments = req.Attachments[:511]
	updates = 1023
	rsp, err := service.processYTRPCBatch(t.Context(), req)
	require.NoError(t, err)
	require.Len(t, rsp.Attachments, updates)
	require.Equal(t, 1, calls)

	// Exactly 1 GiB of payload fits the prepass, but the body puts it over the limit.
	updates = 1024
	_, err = service.processYTRPCBatch(t.Context(), req)
	require.True(t, yterrors.ContainsErrorCode(err, 3312))
	require.Equal(t, 2, calls)
}

func TestYTRPCRejectsOversizedPayloadBeforePacking(t *testing.T) {
	first := &companion.TStateItem{State: []byte("first")}
	state := &companion.TState{StateItems: []*companion.TStateItem{first, {State: []byte("second")}}}
	value := make([]byte, 1<<20)
	for range 1024 {
		state.StateItems = append(state.StateItems, &companion.TStateItem{State: value})
	}
	data := &companion.TResponseData{InternalStates: []*companion.TState{state}}
	_, err := detachBatchPayloads(&companion.TRspProcessBatch{Data: data})
	require.True(t, yterrors.ContainsErrorCode(err, 3312))
	require.Nil(t, first.StateAttachment)
	require.Equal(t, []byte("first"), first.State)
}

func TestYTRPCShortResponseBlock(t *testing.T) {
	first := &companion.TStateItem{State: []byte("first")}
	large := &companion.TStateItem{State: make([]byte, 1<<20)}
	last := &companion.TStateItem{State: []byte("last")}
	data := &companion.TResponseData{
		InternalStates: []*companion.TState{{StateItems: []*companion.TStateItem{first, large}}},
		ExternalStates: []*companion.TState{{StateItems: []*companion.TStateItem{last}}},
	}
	parts, err := detachBatchPayloads(&companion.TRspProcessBatch{Data: data})
	require.NoError(t, err)
	require.Len(t, parts, 2)
	require.Equal(t, "firstlast", string(parts[0]))
	require.Equal(t, len(parts[0]), cap(parts[0]))
}

func TestServerStopFromComputation(t *testing.T) {
	for _, transport := range []string{TransportGRPC, TransportYTRPC} {
		t.Run(transport+"/embedded", func(t *testing.T) {
			testStopFromComputation(t, transport, (*Server).Start)
		})
		t.Run(transport+"/worker", func(t *testing.T) {
			testStopFromComputation(t, transport, func(s *Server) error {
				return s.runUntilShutdown(t.Context(), time.Second)
			})
		})
	}
}

func testStopFromComputation(t *testing.T, transport string, run func(*Server) error) {
	s := NewServer(Config{Transport: transport}, withoutCPUAccounting(), withoutMemoryAccounting())
	stopped := make(chan struct{})
	require.NoError(t, s.Register(NewRowComputation("counter", RowFunc(
		func(ctx context.Context, _ Runtime, _ ExtendedMessage, _ OutputCollector) error {
			s.Stop()
			close(stopped)
			<-ctx.Done()
			return ctx.Err()
		}))))
	served := make(chan error, 1)
	go func() { served <- run(s) }()
	t.Cleanup(s.Stop)
	require.Eventually(t, s.Running, 5*time.Second, time.Millisecond)
	port := s.Port()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	req := processBatchRequest(t, protoJobInfo(t))
	done := make(chan error, 1)
	if transport == TransportYTRPC {
		client := dialYTRPC(t, s)
		go func() {
			done <- client.Send(ctx, companionServiceName, "ProcessBatch", req, &companion.TRspProcessBatch{})
		}()
	} else {
		client := dial(t, port)
		go func() {
			_, err := client.ProcessBatch(ctx, req)
			done <- err
		}()
	}
	select {
	case <-stopped:
	case <-ctx.Done():
		t.Fatal("Stop did not return to the computation")
	}
	require.False(t, s.Running())
	listener, err := net.Listen("tcp", fmt.Sprintf("[::]:%d", port))
	require.NoError(t, err)
	require.NoError(t, listener.Close())
	select {
	case err := <-served:
		require.NoError(t, err)
	case <-ctx.Done():
		t.Fatal("Start did not return after Stop")
	}
	require.Error(t, <-done)
}

func TestYTRPCStopCancelsComputation(t *testing.T) {
	entered := make(chan struct{})
	observed := make(chan error, 1)
	s := NewServer(Config{Transport: TransportYTRPC}, withoutCPUAccounting(), withoutMemoryAccounting())
	require.NoError(t, s.Register(NewRowComputation("counter", RowFunc(
		func(ctx context.Context, _ Runtime, _ ExtendedMessage, _ OutputCollector) error {
			close(entered)
			<-ctx.Done()
			observed <- ctx.Err()
			return ctx.Err()
		}))))
	require.NoError(t, s.StartAsync())
	t.Cleanup(s.Stop)
	client := dialYTRPC(t, s)
	req := processBatchRequest(t, protoJobInfo(t))
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		done <- client.Send(ctx, companionServiceName, "ProcessBatch", req, &companion.TRspProcessBatch{})
	}()
	select {
	case <-entered:
	case err := <-done:
		t.Fatalf("request finished before entering the computation: %v", err)
	}
	s.Stop()
	require.ErrorIs(t, <-observed, context.Canceled)
	require.Error(t, <-done)
}
