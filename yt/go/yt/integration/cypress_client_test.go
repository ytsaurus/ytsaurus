package integration

import (
	"context"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/golang/protobuf/proto"
	"github.com/stretchr/testify/require"

	"go.ytsaurus.tech/yt/go/bus"
	"go.ytsaurus.tech/yt/go/guid"
	"go.ytsaurus.tech/yt/go/ypath"
	"go.ytsaurus.tech/yt/go/yt"
	"go.ytsaurus.tech/yt/go/yt/clienttest"
	"go.ytsaurus.tech/yt/go/yt/internal/httpclient"
	"go.ytsaurus.tech/yt/go/yt/internal/rpcclient"
	"go.ytsaurus.tech/yt/go/yterrors"
	"go.ytsaurus.tech/yt/go/yttest"
)

func TestCypressClient(t *testing.T) {
	suite := NewSuite(t)

	suite.RunClientTests(t, []ClientTest{
		{Name: "CreateNode", Test: suite.TestCreateNode},
		{Name: "NodeExists", Test: suite.TestNodeExists},
		{Name: "RemoveNode", Test: suite.TestRemoveNode},
		{Name: "GetNode", Test: suite.TestGetNode},
		{Name: "SetNode", Test: suite.TestSetNode},
		{Name: "ListNode", Test: suite.TestListNode},
		{Name: "MultisetAttributes", Test: suite.TestMultisetAttributes},
		{Name: "CopyNode", Test: suite.TestCopyNode},
		{Name: "MoveNode", Test: suite.TestMoveNode},
		{Name: "LinkNode", Test: suite.TestLinkNode},
		{Name: "Concatenate", Test: suite.TestConcatenate},
		{Name: "CreateObject", Test: suite.TestCreateObject},
		{Name: "BinaryPath", Test: suite.TestBinaryPath},
	})
}

func (s *Suite) TestCreateNode(ctx context.Context, t *testing.T, yc yt.Client) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(ctx, time.Second*30)
	defer cancel()

	p := tmpPath()

	id, err := yc.CreateNode(ctx, p, yt.NodeString, &yt.CreateNodeOptions{
		Recursive: true,
	})
	require.NoError(t, err)

	ok, err := yc.NodeExists(ctx, p, nil)
	require.NoError(t, err)
	require.True(t, ok)

	ok, err = yc.NodeExists(ctx, id.YPath(), nil)
	require.NoError(t, err)
	require.True(t, ok)
}

func (s *Suite) TestNodeExists(ctx context.Context, t *testing.T, yc yt.Client) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(ctx, time.Second*30)
	defer cancel()

	ok, err := yc.NodeExists(ctx, ypath.Path("/"), nil)
	require.NoError(t, err)
	require.True(t, ok)

	ok, err = yc.NodeExists(ctx, tmpPath(), nil)
	require.NoError(t, err)
	require.False(t, ok)
}

func (s *Suite) TestRemoveNode(ctx context.Context, t *testing.T, yc yt.Client) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(ctx, time.Second*30)
	defer cancel()

	root := tmpPath()

	err := yc.RemoveNode(ctx, root, nil)
	require.Error(t, err)
	require.True(t, yterrors.ContainsErrorCode(err, yterrors.ErrorCode(500)))

	p := root.Child(guid.New().String())

	_, err = yc.CreateNode(ctx, p, yt.NodeString, &yt.CreateNodeOptions{
		Recursive: true,
	})
	require.NoError(t, err)

	err = yc.RemoveNode(ctx, root, &yt.RemoveNodeOptions{
		Recursive: true,
		Force:     true,
	})
	require.NoError(t, err)

	ok, err := yc.NodeExists(ctx, root, nil)
	require.NoError(t, err)
	require.False(t, ok)
}

func (s *Suite) TestGetNode(ctx context.Context, t *testing.T, yc yt.Client) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(ctx, time.Second*30)
	defer cancel()

	var attrs struct {
		Account  string `yson:"account"`
		Revision uint64 `yson:"revision"`
	}

	err := yc.GetNode(ctx, ypath.Path("//@"), &attrs, nil)
	require.NoError(t, err)

	require.NotEqual(t, "", attrs.Account)
	require.NotZero(t, attrs.Revision)
}

func (s *Suite) TestSetNode(ctx context.Context, t *testing.T, yc yt.Client) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(ctx, time.Second*30)
	defer cancel()

	p := ypath.Path("/").Attr(guid.New().String())

	value := "Gopher!"
	err := yc.SetNode(ctx, p, value, nil)
	require.NoError(t, err)

	var cypressValue string
	err = yc.GetNode(ctx, p, &cypressValue, nil)
	require.NoError(t, err)
	require.Equal(t, value, cypressValue)
}

func (s *Suite) TestListNode(ctx context.Context, t *testing.T, yc yt.Client) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(ctx, time.Second*30)
	defer cancel()

	var list []struct {
		Owner string `yson:"owner,attr"`
		Name  string `yson:",value"`
	}

	err := yc.ListNode(ctx, ypath.Path("/"), &list, &yt.ListNodeOptions{
		Attributes: []string{"owner"},
	})
	require.NoError(t, err)

	require.NotEmpty(t, list)
	for _, node := range list {
		require.NotEqual(t, "", node.Name)
		require.NotEqual(t, "", node.Owner)
	}
}

func (s *Suite) TestMultisetAttributes(ctx context.Context, t *testing.T, yc yt.Client) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(ctx, time.Second*30)
	defer cancel()

	p := tmpPath()

	_, err := yc.CreateNode(ctx, p, yt.NodeString, &yt.CreateNodeOptions{
		Recursive: true,
	})
	require.NoError(t, err)

	attrs := map[string]any{
		"first_attr":  "some_value",
		"second_attr": 42,
	}
	err = yc.MultisetAttributes(ctx, p.Attrs(), attrs, nil)
	require.NoError(t, err)

	cypressAttrs := struct {
		FirstAttr  string `yson:"first_attr"`
		SecondAttr int    `yson:"second_attr"`
	}{}
	err = yc.GetNode(ctx, p.Attrs(), &cypressAttrs, nil)
	require.NoError(t, err)

	require.Equal(t, attrs["first_attr"], cypressAttrs.FirstAttr)
	require.Equal(t, attrs["second_attr"], cypressAttrs.SecondAttr)
}

func (s *Suite) TestCopyNode(ctx context.Context, t *testing.T, yc yt.Client) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(ctx, time.Second*30)
	defer cancel()

	p := tmpPath()
	dst := tmpPath()

	_, err := yc.CreateNode(ctx, p, yt.NodeString, &yt.CreateNodeOptions{
		Attributes: map[string]any{"foo": "bar"},
		Recursive:  true,
	})
	require.NoError(t, err)

	_, err = yc.CopyNode(ctx, p, dst, nil)
	require.NoError(t, err)

	ok, err := yc.NodeExists(ctx, dst.Attr("foo"), nil)
	require.NoError(t, err)
	require.True(t, ok)
}

func (s *Suite) TestMoveNode(ctx context.Context, t *testing.T, yc yt.Client) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(ctx, time.Second*30)
	defer cancel()

	p := tmpPath()
	dst := tmpPath()

	_, err := yc.CreateNode(ctx, p, yt.NodeString, &yt.CreateNodeOptions{
		Attributes: map[string]any{"foo": "bar"},
		Recursive:  true,
	})
	require.NoError(t, err)

	_, err = yc.MoveNode(ctx, p, dst, nil)
	require.NoError(t, err)

	ok, err := yc.NodeExists(ctx, dst.Attr("foo"), nil)
	require.NoError(t, err)
	require.True(t, ok)

	ok, err = yc.NodeExists(ctx, p, nil)
	require.NoError(t, err)
	require.False(t, ok)
}

func (s *Suite) TestLinkNode(ctx context.Context, t *testing.T, yc yt.Client) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(ctx, time.Second*30)
	defer cancel()

	p := tmpPath()
	link := tmpPath()

	_, err := yc.CreateNode(ctx, p, yt.NodeString, &yt.CreateNodeOptions{
		Recursive: true,
	})
	require.NoError(t, err)

	_, err = yc.LinkNode(ctx, p, link, nil)
	require.NoError(t, err)

	var typ yt.NodeType
	err = yc.GetNode(ctx, link.SuppressSymlink().Attr("type"), &typ, nil)
	require.NoError(t, err)
	require.Equal(t, yt.NodeLink, typ)
}

func (s *Suite) TestConcatenate(ctx context.Context, t *testing.T, yc yt.Client) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(ctx, time.Second*60)
	defer cancel()

	src1 := tmpPath()
	src2 := tmpPath()
	require.NoError(t, s.UploadSlice(src1, []exampleRow{{A: "a", B: 1}, {A: "b", B: 2}}))
	require.NoError(t, s.UploadSlice(src2, []exampleRow{{A: "c", B: 3}}))

	t.Run("Overwrite", func(t *testing.T) {
		dst := tmpPath()
		require.NoError(t, s.UploadSlice(dst, []exampleRow{{A: "old", B: 0}}))

		err := yc.Concatenate(ctx, []ypath.YPath{src1, src2}, dst, nil)
		require.NoError(t, err)

		var rows []exampleRow
		require.NoError(t, s.DownloadSlice(dst, &rows))
		require.Equal(t, []exampleRow{{A: "a", B: 1}, {A: "b", B: 2}, {A: "c", B: 3}}, rows)
	})

	t.Run("Append", func(t *testing.T) {
		dst := tmpPath()
		require.NoError(t, s.UploadSlice(dst, []exampleRow{{A: "old", B: 0}}))

		err := yc.Concatenate(ctx, []ypath.YPath{src2, src1}, ypath.NewRich(dst.String()).SetAppend(), nil)
		require.NoError(t, err)

		var rows []exampleRow
		require.NoError(t, s.DownloadSlice(dst, &rows))
		require.Equal(t, []exampleRow{{A: "old", B: 0}, {A: "c", B: 3}, {A: "a", B: 1}, {A: "b", B: 2}}, rows)
	})

	t.Run("Tx", func(t *testing.T) {
		dst := tmpPath()
		require.NoError(t, s.UploadSlice(dst, []exampleRow{{A: "old", B: 0}}))

		tx, err := yc.BeginTx(ctx, nil)
		require.NoError(t, err)
		defer func() { _ = tx.Abort() }()

		err = tx.Concatenate(ctx, []ypath.YPath{src1}, dst, nil)
		require.NoError(t, err)

		var rows []exampleRow
		require.NoError(t, s.DownloadSlice(dst, &rows))
		require.Equal(t, []exampleRow{{A: "old", B: 0}}, rows)

		require.NoError(t, tx.Commit())

		rows = nil
		require.NoError(t, s.DownloadSlice(dst, &rows))
		require.Equal(t, []exampleRow{{A: "a", B: 1}, {A: "b", B: 2}}, rows)
	})

	t.Run("MissingDestination", func(t *testing.T) {
		err := yc.Concatenate(ctx, []ypath.YPath{src1}, tmpPath(), nil)
		require.Error(t, err)
	})

	t.Run("NodeID", func(t *testing.T) {
		dst := tmpPath()
		require.NoError(t, s.UploadSlice(dst, []exampleRow{{A: "old", B: 0}}))

		var srcID, dstID yt.NodeID
		require.NoError(t, yc.GetNode(ctx, src2.Attr("id"), &srcID, nil))
		require.NoError(t, yc.GetNode(ctx, dst.Attr("id"), &dstID, nil))

		err := yc.Concatenate(ctx, []ypath.YPath{srcID, &srcID}, dstID, nil)
		require.NoError(t, err)

		var rows []exampleRow
		require.NoError(t, s.DownloadSlice(dst, &rows))
		require.Equal(t, []exampleRow{{A: "c", B: 3}, {A: "c", B: 3}}, rows)
	})

	t.Run("InvalidArguments", func(t *testing.T) {
		dst := tmpPath()
		require.NoError(t, s.UploadSlice(dst, []exampleRow{{A: "old", B: 0}}))

		for _, tc := range []struct {
			name        string
			sources     []ypath.YPath
			destination ypath.YPath
		}{
			{name: "NilSources", sources: nil, destination: dst},
			{name: "EmptySources", sources: []ypath.YPath{}, destination: dst},
			{name: "NilSource", sources: []ypath.YPath{nil}, destination: dst},
			{name: "NilRichSource", sources: []ypath.YPath{(*ypath.Rich)(nil)}, destination: dst},
			{name: "NilDestination", sources: []ypath.YPath{src1}, destination: nil},
		} {
			t.Run(tc.name, func(t *testing.T) {
				err := yc.Concatenate(ctx, tc.sources, tc.destination, nil)
				require.Error(t, err)
			})
		}

		var rows []exampleRow
		require.NoError(t, s.DownloadSlice(dst, &rows))
		require.Equal(t, []exampleRow{{A: "old", B: 0}}, rows)
	})
}

type wrappedPath struct {
	*ypath.Rich
}

func TestConcatenateRPCUnsupportedPathType(t *testing.T) {
	env := yttest.New(t)
	yc := clienttest.NewRPCClient(t, env.L)
	t.Cleanup(yc.Stop)

	src := env.TmpPath()
	dst := env.TmpPath()
	require.NoError(t, env.UploadSlice(src, []exampleRow{{A: "a", B: 1}}))
	require.NoError(t, env.UploadSlice(dst, []exampleRow{{A: "old", B: 0}}))

	err := yc.Concatenate(env.Ctx, []ypath.YPath{src}, wrappedPath{ypath.NewRich(dst.String()).SetAppend()}, nil)
	require.Error(t, err)

	var rows []exampleRow
	require.NoError(t, env.DownloadSlice(dst, &rows))
	require.Equal(t, []exampleRow{{A: "old", B: 0}}, rows)
}

type failingConcatenateRoundTripper struct {
	calls atomic.Int32
}

func (rt *failingConcatenateRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	if strings.HasSuffix(req.URL.Path, "/concatenate") {
		rt.calls.Add(1)
		return nil, yterrors.Err(yterrors.CodeProxyBanned, "injected error")
	}
	return http.DefaultClient.Do(req)
}

type failingConcatenateRPCConn struct {
	rpcclient.BusConn
	calls *atomic.Int32
}

type failingConcatenateRPCDialer struct {
	calls atomic.Int32

	mu    sync.Mutex
	conns []rpcclient.BusConn
}

func (d *failingConcatenateRPCDialer) Dial(ctx context.Context, addr string) rpcclient.BusConn {
	conn := rpcclient.DefaultDial(ctx, addr)

	d.mu.Lock()
	defer d.mu.Unlock()
	d.conns = append(d.conns, conn)

	return &failingConcatenateRPCConn{BusConn: conn, calls: &d.calls}
}

func (d *failingConcatenateRPCDialer) Close() {
	d.mu.Lock()
	defer d.mu.Unlock()
	for _, conn := range d.conns {
		conn.Close()
	}
}

func (c *failingConcatenateRPCConn) Send(
	ctx context.Context,
	service, method string,
	request, reply proto.Message,
	opts ...bus.SendOption,
) error {
	if method == "ConcatenateNodes" {
		c.calls.Add(1)
		return yterrors.Err(yterrors.CodeUnavailable, "injected error")
	}
	return c.BusConn.Send(ctx, service, method, request, reply, opts...)
}

func TestConcatenateIsNotRetried(t *testing.T) {
	env := yttest.New(t)

	src := env.TmpPath()
	dst := env.TmpPath()

	for _, tc := range []struct {
		name    string
		prepare func(t *testing.T) (yt.Client, context.Context, *atomic.Int32)
	}{
		{
			name: "http",
			prepare: func(t *testing.T) (yt.Client, context.Context, *atomic.Int32) {
				rt := &failingConcatenateRoundTripper{}
				yc := clienttest.NewHTTPClient(t, env.L)
				t.Cleanup(yc.Stop)
				return yc, httpclient.WithRoundTripper(env.Ctx, rt), &rt.calls
			},
		},
		{
			name: "rpc",
			prepare: func(t *testing.T) (yt.Client, context.Context, *atomic.Int32) {
				dialer := &failingConcatenateRPCDialer{}
				t.Cleanup(dialer.Close)
				yc := clienttest.NewRPCClient(t, env.L)
				t.Cleanup(yc.Stop)
				return yc, rpcclient.WithDialer(env.Ctx, dialer.Dial), &dialer.calls
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			yc, ctx, calls := tc.prepare(t)
			ctx, cancel := context.WithTimeout(ctx, time.Second*30)
			defer cancel()

			err := yc.Concatenate(ctx, []ypath.YPath{src}, dst, nil)
			require.Error(t, err)
			require.Equal(t, int32(1), calls.Load())
		})
	}
}

func (s *Suite) TestCreateObject(ctx context.Context, t *testing.T, yc yt.Client) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(ctx, time.Second*30)
	defer cancel()

	account := guid.New().String()
	_, err := yc.CreateObject(ctx, yt.NodeAccount, &yt.CreateObjectOptions{
		Attributes: map[string]any{
			"name": account,
		},
	})
	require.NoError(t, err)

	p := ypath.Path("//sys/accounts").Child(account)
	ok, err := yc.NodeExists(ctx, p, nil)
	require.NoError(t, err)
	require.True(t, ok)
}

func (s *Suite) TestBinaryPath(ctx context.Context, t *testing.T, yc yt.Client) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(ctx, time.Second*30)
	defer cancel()

	var value any
	err := yc.GetNode(ctx, ypath.Path("/привет"), &value, nil)
	require.Error(t, err)

	require.Contains(t, err.Error(), "привет")
}
