package multicell

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"path"
	"sync/atomic"
	"testing"
	"time"

	"github.com/golang/protobuf/proto"
	"github.com/stretchr/testify/require"

	"go.ytsaurus.tech/yt/go/bus"
	"go.ytsaurus.tech/yt/go/ypath"
	"go.ytsaurus.tech/yt/go/yt"
	"go.ytsaurus.tech/yt/go/yt/clienttest"
	"go.ytsaurus.tech/yt/go/yt/internal"
	"go.ytsaurus.tech/yt/go/yt/internal/httpclient"
	"go.ytsaurus.tech/yt/go/yt/internal/rpcclient"
	"go.ytsaurus.tech/yt/go/yttest"
)

func TestCrossCellCommandsRetries(t *testing.T) {
	env := yttest.New(t)

	portalEntrance := ypath.Path("//tmp/some-portal")
	portalCellID := 2
	yc := clienttest.NewHTTPClient(t, env.L)
	_, err := yc.CreateNode(env.Ctx, portalEntrance, yt.NodePortalEntrance,
		&yt.CreateNodeOptions{Attributes: map[string]any{"exit_cell_tag": portalCellID}})
	require.NoError(t, err)

	for _, tc := range []struct {
		name           string
		yc             yt.Client
		runCommand     func(ctx context.Context, yc yt.Client, src, dst ypath.YPath) (yt.NodeID, error)
		getPreparedCtx func(t *testing.T, ytEnv *yttest.Env, retriesCount *atomic.Uint32) (ctx context.Context, connect chan struct{})
	}{
		{
			name: "cross-cell-copy-http",
			yc:   clienttest.NewHTTPClient(t, env.L),
			runCommand: func(ctx context.Context, yc yt.Client, src, dst ypath.YPath) (yt.NodeID, error) {
				return yc.CopyNode(ctx, src, dst, nil)
			},
			getPreparedCtx: prepareCtxWithDisconnectedRoundTripper,
		},
		{
			name: "cross-cell-copy-rpc",
			yc:   clienttest.NewRPCClient(t, env.L),
			runCommand: func(ctx context.Context, yc yt.Client, src, dst ypath.YPath) (yt.NodeID, error) {
				return yc.CopyNode(ctx, src, dst, nil)
			},
			getPreparedCtx: prepareCtxWithDisconnectedRPCConnDialer,
		},
		{
			name: "cross-cell-move-http",
			yc:   clienttest.NewHTTPClient(t, env.L),
			runCommand: func(ctx context.Context, yc yt.Client, src, dst ypath.YPath) (yt.NodeID, error) {
				return yc.MoveNode(ctx, src, dst, nil)
			},
			getPreparedCtx: prepareCtxWithDisconnectedRoundTripper,
		},
		{
			name: "cross-cell-move-rpc",
			yc:   clienttest.NewRPCClient(t, env.L),
			runCommand: func(ctx context.Context, yc yt.Client, src, dst ypath.YPath) (yt.NodeID, error) {
				return yc.MoveNode(ctx, src, dst, nil)
			},
			getPreparedCtx: prepareCtxWithDisconnectedRPCConnDialer,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srcPath := portalEntrance.Child(fmt.Sprintf("src-table-%s", tc.name))
			_, err = yc.CreateNode(env.Ctx, srcPath, yt.NodeTable, nil)
			require.NoError(t, err)

			dstPath := env.TmpPath()

			var retriesCount atomic.Uint32
			ctx, connect := tc.getPreparedCtx(t, env, &retriesCount)
			commandErrors := make(chan error, 1)
			go func() {
				_, err := tc.runCommand(ctx, tc.yc, srcPath, dstPath)
				commandErrors <- err
			}()

			select {
			case err := <-commandErrors:
				t.Fatalf("command completed before connection is established: %s", err)
			case <-time.After(time.Second * 5):
			}

			rtCount := retriesCount.Load()
			require.Greater(t, rtCount, uint32(1))

			close(connect)

			select {
			case err := <-commandErrors:
				require.NoError(t, err)

				exists, err := tc.yc.NodeExists(env.Ctx, dstPath, nil)
				require.NoError(t, err)
				require.True(t, exists)
			case <-time.After(time.Second * 20):
				t.Fatal("command does not completed after connection is established")
			}
		})
	}
}

func TestCrossCellCopyingInTx(t *testing.T) {
	env := yttest.New(t)

	portalEntrance := ypath.Path("//home/some-portal-tx")
	portalCellID := 3
	yc := clienttest.NewHTTPClient(t, env.L)
	_, err := yc.CreateNode(env.Ctx, portalEntrance, yt.NodePortalEntrance,
		&yt.CreateNodeOptions{Attributes: map[string]any{"exit_cell_tag": portalCellID}})
	require.NoError(t, err)

	for _, tc := range []struct {
		name       string
		yc         yt.Client
		runCommand func(ctx context.Context, yc yt.CypressClient, src, dst ypath.YPath) (yt.NodeID, error)
	}{
		{
			name: "cross-cell-copy-in-tx-http",
			yc:   clienttest.NewHTTPClient(t, env.L),
			runCommand: func(ctx context.Context, yc yt.CypressClient, src, dst ypath.YPath) (yt.NodeID, error) {
				return yc.CopyNode(ctx, src, dst, nil)
			},
		},
		{
			name: "cross-cell-copy-in-tx-rpc",
			yc:   clienttest.NewRPCClient(t, env.L),
			runCommand: func(ctx context.Context, yc yt.CypressClient, src, dst ypath.YPath) (yt.NodeID, error) {
				return yc.CopyNode(ctx, src, dst, nil)
			},
		},
		{
			name: "cross-cell-move-in-tx-http",
			yc:   clienttest.NewHTTPClient(t, env.L),
			runCommand: func(ctx context.Context, yc yt.CypressClient, src, dst ypath.YPath) (yt.NodeID, error) {
				return yc.MoveNode(ctx, src, dst, nil)
			},
		},
		{
			name: "cross-cell-move-in-tx-rpc",
			yc:   clienttest.NewRPCClient(t, env.L),
			runCommand: func(ctx context.Context, yc yt.CypressClient, src, dst ypath.YPath) (yt.NodeID, error) {
				return yc.MoveNode(ctx, src, dst, nil)
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srcPath := portalEntrance.Child(fmt.Sprintf("src-table-%s", tc.name))
			_, err = yc.CreateNode(env.Ctx, srcPath, yt.NodeTable, nil)
			require.NoError(t, err)

			dstDir := ypath.Path(fmt.Sprintf("//tmp/dst-dir-%s", tc.name))
			tx, err := tc.yc.BeginTx(env.Ctx, nil)
			require.NoError(t, err)
			defer tx.Abort()

			_, err = tx.CreateNode(env.Ctx, dstDir, yt.NodeMap, nil)
			require.NoError(t, err)

			dstPath := dstDir.Child(fmt.Sprintf("dst-table-%s", tc.name))

			_, err = tc.runCommand(env.Ctx, tx, srcPath, dstPath)
			require.NoError(t, err)

			require.NoError(t, tx.Commit())

			exists, err := tc.yc.NodeExists(env.Ctx, dstPath, nil)
			require.NoError(t, err)
			require.True(t, exists)
		})
	}
}

func TestCrossCellCopyingRetryAfterLostResponse(t *testing.T) {
	env := yttest.New(t)

	portalEntrance := ypath.Path("//home/some-portal-retry")
	portalCellID := 3
	yc := clienttest.NewHTTPClient(t, env.L)
	_, err := yc.CreateNode(env.Ctx, portalEntrance, yt.NodePortalEntrance,
		&yt.CreateNodeOptions{Attributes: map[string]any{"exit_cell_tag": portalCellID}})
	require.NoError(t, err)

	srcPath := portalEntrance.Child("src-table")
	_, err = yc.CreateNode(env.Ctx, srcPath, yt.NodeTable, nil)
	require.NoError(t, err)

	for _, tc := range []struct {
		name string
		yc   yt.Client
		inTx bool
	}{
		{"http", clienttest.NewHTTPClient(t, env.L), false},
		{"http-in-tx", clienttest.NewHTTPClient(t, env.L), true},
		{"rpc", clienttest.NewRPCClient(t, env.L), false},
		{"rpc-in-tx", clienttest.NewRPCClient(t, env.L), true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var yc yt.CypressClient = tc.yc
			if tc.inTx {
				tx, err := tc.yc.BeginTx(env.Ctx, nil)
				require.NoError(t, err)
				defer tx.Abort()
				yc = tx
			}

			dstPath := env.TmpPath()
			transport := &lossyTransport{}
			_, err := yc.CopyNode(withLossyTransport(env.Ctx, transport), srcPath, dstPath, nil)
			require.NoError(t, err)
			require.Greater(t, transport.copies.Load(), uint32(2))

			exists, err := yc.NodeExists(env.Ctx, dstPath, nil)
			require.NoError(t, err)
			require.True(t, exists)

			exists, err = tc.yc.NodeExists(env.Ctx, dstPath, nil)
			require.NoError(t, err)
			require.Equal(t, !tc.inTx, exists)
		})
	}
}

type timeoutNetError struct {
}

func (e *timeoutNetError) Error() string {
	return "timeout net error"
}

func (e *timeoutNetError) Timeout() bool {
	return true
}

func (e *timeoutNetError) Temporary() bool {
	return true
}

var _ net.Error = &timeoutNetError{}

func prepareCtxWithDisconnectedRoundTripper(t *testing.T, ytEnv *yttest.Env, retriesCount *atomic.Uint32) (context.Context, chan struct{}) {
	t.Helper()

	drt := &disconnectedRoundTripper{
		connect: make(chan struct{}),
		rtCount: retriesCount,
	}
	ctx := httpclient.WithRoundTripper(ytEnv.Ctx, drt)

	return ctx, drt.connect
}

func prepareCtxWithDisconnectedRPCConnDialer(t *testing.T, ytEnv *yttest.Env, retriesCount *atomic.Uint32) (context.Context, chan struct{}) {
	t.Helper()

	connect := make(chan struct{})
	dialer := newDisconnectedRPCConnDialer(t, connect, retriesCount)
	ctx := rpcclient.WithDialer(ytEnv.Ctx, dialer)

	return ctx, connect
}

type disconnectedRoundTripper struct {
	connect chan struct{}
	rtCount *atomic.Uint32
}

func (d *disconnectedRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	d.rtCount.Add(1)
	select {
	case <-d.connect:
		return http.DefaultClient.Do(req)
	default:
		return nil, &timeoutNetError{}
	}
}

var _ http.RoundTripper = &disconnectedRoundTripper{}

type disconnectedRPCConn struct {
	conn    rpcclient.BusConn
	connect chan struct{}
}

func newDisconnectedRPCConn(ctx context.Context, addr string, connect chan struct{}) *disconnectedRPCConn {
	conn := rpcclient.DefaultDial(ctx, addr)

	ret := &disconnectedRPCConn{
		conn:    conn,
		connect: connect,
	}

	return ret
}

func (c *disconnectedRPCConn) Send(
	ctx context.Context,
	service, method string,
	request, reply proto.Message,
	opts ...bus.SendOption,
) error {
	select {
	case <-c.connect:
		return c.conn.Send(ctx, service, method, request, reply, opts...)
	default:
		return &timeoutNetError{}
	}
}

func (c *disconnectedRPCConn) Err() error {
	return c.conn.Err()
}

func (c *disconnectedRPCConn) Close() {
	c.conn.Close()
}

func (c *disconnectedRPCConn) Done() <-chan struct{} {
	return c.conn.Done()
}

func newDisconnectedRPCConnDialer(t *testing.T, connect chan struct{}, retriesCount *atomic.Uint32) rpcclient.Dialer {
	t.Helper()

	return func(ctx context.Context, addr string) rpcclient.BusConn {
		retriesCount.Add(1)
		return newDisconnectedRPCConn(ctx, addr, connect)
	}
}

func withLossyTransport(ctx context.Context, transport *lossyTransport) context.Context {
	ctx = httpclient.WithRoundTripper(ctx, &lossyRoundTripper{transport})
	return rpcclient.WithDialer(ctx, func(ctx context.Context, addr string) rpcclient.BusConn {
		return &lossyRPCConn{BusConn: rpcclient.DefaultDial(ctx, addr), lossyTransport: transport}
	})
}

// lossyTransport loses the response to the first copy in a new transaction and slows down the abort of that transaction.
type lossyTransport struct {
	copies atomic.Uint32
}

func (l *lossyTransport) onRequest(command string) (loseResponse bool) {
	switch command {
	case string(internal.VerbAbortTransaction), string(rpcclient.MethodAbortTransaction):
		time.Sleep(2 * time.Second) // Longer than the pause between attempts.
	case string(internal.VerbCopy), string(rpcclient.MethodCopyNode):
		// The first copy fails with a cross-cell error, only the second one runs in a new transaction.
		return l.copies.Add(1) == 2
	}
	return false
}

type lossyRoundTripper struct {
	*lossyTransport
}

func (l *lossyRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	loseResponse := l.onRequest(path.Base(req.URL.Path))
	rsp, err := http.DefaultClient.Do(req)
	if err == nil && loseResponse {
		_ = rsp.Body.Close()
		return nil, &timeoutNetError{}
	}
	return rsp, err
}

type lossyRPCConn struct {
	rpcclient.BusConn
	*lossyTransport
}

func (c *lossyRPCConn) Send(
	ctx context.Context,
	service, method string,
	request, reply proto.Message,
	opts ...bus.SendOption,
) error {
	loseResponse := c.onRequest(method)
	err := c.BusConn.Send(ctx, service, method, request, reply, opts...)
	if err == nil && loseResponse {
		return &timeoutNetError{}
	}
	return err
}
