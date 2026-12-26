package flow

import (
	"bufio"
	"context"
	"errors"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"google.golang.org/protobuf/proto"

	"go.ytsaurus.tech/yt/go/bus"
	"go.ytsaurus.tech/yt/go/flow/proto/companion"
	"go.ytsaurus.tech/yt/go/yterrors"
)

const companionServiceName = "NYT.NFlow.NProto.NCompanion.CompanionService"

// Like the C++ Bus, shorten the worker's socket path to fit sockaddr_un.sun_path.
// The worker creates the socket directory inside the job's working directory.
func shortSocketPath(path string) string {
	// Short absolute paths already fit on both Darwin and Linux.
	if len(path) < 104 {
		return path
	}
	dir, name := filepath.Split(path)
	dir, err := filepath.EvalSymlinks(dir)
	if err != nil {
		return path
	}
	resolved := filepath.Join(dir, name)
	if len(resolved) < len(path) {
		path = resolved
	}
	cwd, err := os.Getwd()
	if err != nil {
		return path
	}
	cwd, err = filepath.EvalSymlinks(cwd)
	if err != nil {
		return path
	}
	relative, err := filepath.Rel(cwd, resolved)
	if err != nil {
		return path
	}
	// Go interprets a leading '@' as an abstract socket on Linux.
	if strings.HasPrefix(relative, "@") {
		relative = "./" + relative
	}
	if len(relative) < len(path) {
		return relative
	}
	return path
}

type ytRPCServer struct {
	*bus.Server
	listener        net.Listener
	waitForHandlers bool

	mu       sync.Mutex
	draining bool
	pending  sync.WaitGroup
}

func newYTRPCServer(service *companionService, listener net.Listener, waitForHandlers bool) *ytRPCServer {
	s := &ytRPCServer{
		Server:          bus.NewServer(),
		listener:        listener,
		waitForHandlers: waitForHandlers,
	}
	register := func(method string, handler bus.Handler) {
		handler = withWorkerDeadline(handler)
		if waitForHandlers {
			handler = s.trackRequest(handler)
		}
		s.RegisterMethod(companionServiceName, method, handler)
	}
	register("CompanionInfo", unary(service.CompanionInfo))
	register("PutJob", unary(service.PutJob))
	register("RemoveJob", unary(service.RemoveJob))
	register("ListJobs", unary(service.ListJobs))
	register("ResourceExecute", unary(service.ResourceExecute))
	register("GetJfr", unary(service.GetJfr))
	register("ProcessBatch", service.processYTRPCBatch)
	return s
}

// Bus cancels the request context after writing the reply (or on cancellation).
// Waiting only for the handler would let shutdown cut off the last response.
func (s *ytRPCServer) trackRequest(handler bus.Handler) bus.Handler {
	return func(ctx context.Context, req *bus.Request) (response *bus.Response, err error) {
		s.mu.Lock()
		if s.draining {
			s.mu.Unlock()
			return nil, bus.ErrServerStopped
		}
		s.pending.Add(1)
		s.mu.Unlock()
		context.AfterFunc(ctx, s.pending.Done)
		return handler(ctx, req)
	}
}

func (s *ytRPCServer) GracefulStop() {
	s.mu.Lock()
	s.draining = true
	s.mu.Unlock()
	_ = s.listener.Close()
}

// Bus reads each part separately. Buffer small reads so thousands of state
// attachments in the same batch do not require thousands of socket reads.
type bufferedListener struct {
	net.Listener
}

func (l bufferedListener) Accept() (conn net.Conn, err error) {
	conn, err = l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	return &bufferedConn{Conn: conn, reader: bufio.NewReaderSize(conn, 64<<10)}, nil
}

type bufferedConn struct {
	net.Conn
	reader *bufio.Reader
}

func (c *bufferedConn) Read(p []byte) (n int, err error) {
	return c.reader.Read(p)
}

func (s *ytRPCServer) Serve(listener net.Listener) error {
	err := s.Server.Serve(bufferedListener{listener})
	if s.waitForHandlers {
		s.mu.Lock()
		draining := s.draining
		s.mu.Unlock()
		if draining && errors.Is(err, net.ErrClosed) {
			s.pending.Wait()
			err = nil
		}
		// After a forced stop, canceled handlers may still hold resource leases.
		s.Close()
	}
	if errors.Is(err, bus.ErrServerStopped) {
		return nil
	}
	return err
}

func (s *ytRPCServer) Stop() {
	s.Close()
}

// Bus starts its timeout after reading the request. The worker runs on the
// same host, so its original deadline also accounts for time in transit.
func withWorkerDeadline(handler bus.Handler) bus.Handler {
	return func(ctx context.Context, request *bus.Request) (response *bus.Response, err error) {
		if h := request.Header; h != nil && h.StartTime != nil && h.Timeout != nil {
			deadline := time.UnixMicro(h.GetStartTime()).Add(time.Duration(h.GetTimeout()) * time.Microsecond)
			var cancel context.CancelFunc
			ctx, cancel = context.WithDeadline(ctx, deadline)
			defer cancel()
		}
		if err = ctx.Err(); err != nil {
			return nil, err
		}
		return handler(ctx, request)
	}
}

func unary[T any, Req interface {
	*T
	proto.Message
}, Rsp proto.Message](handle func(context.Context, Req) (rsp Rsp, err error)) bus.Handler {
	return func(ctx context.Context, request *bus.Request) (response *bus.Response, err error) {
		req := Req(new(T))
		if err = proto.Unmarshal(request.Body, req); err != nil {
			return nil, yterrors.Err(yterrors.CodeProtocolError, "Invalid companion request", err)
		}
		rsp, err := handle(ctx, req)
		if err != nil {
			return nil, err
		}
		body, err := proto.Marshal(rsp)
		if err != nil {
			return nil, err
		}
		return &bus.Response{Body: body}, nil
	}
}

func (s *companionService) processYTRPCBatch(
	ctx context.Context,
	request *bus.Request,
) (response *bus.Response, err error) {
	if err = checkBatchRequestSize(request.Body, request.Attachments); err != nil {
		return nil, err
	}
	var req companion.TReqProcessBatch
	if err = proto.Unmarshal(request.Body, &req); err != nil {
		return nil, yterrors.Err(yterrors.CodeProtocolError, "Invalid ProcessBatch request", err)
	}
	if err = resolveBatchAttachments(&req, request.Attachments); err != nil {
		return nil, yterrors.Err(yterrors.CodeProtocolError, "Invalid ProcessBatch attachment", err)
	}
	rsp, err := s.ProcessBatch(ctx, &req)
	if err != nil {
		return nil, err
	}
	attachments, err := detachBatchPayloads(rsp)
	if err != nil {
		return nil, err
	}
	body, err := proto.Marshal(rsp)
	if err != nil {
		return nil, err
	}
	return &bus.Response{Body: body, Attachments: attachments}, nil
}
