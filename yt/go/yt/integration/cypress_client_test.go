package integration

import (
	"context"
	"net/http"
	"slices"
	"strings"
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
	require.NoError(t, s.UploadSlice(src1, []exampleRow{{A: "a", B: 1}}))
	require.NoError(t, s.UploadSlice(src2, []exampleRow{{A: "b", B: 2}}))

	sources := append(slices.Repeat([]ypath.YPath{src1}, 20), src2)
	expected := append(slices.Repeat([]exampleRow{{A: "a", B: 1}}, 20), exampleRow{A: "b", B: 2})

	dst := tmpPath()
	for _, name := range []string{"Create", "Overwrite"} {
		t.Run(name, func(t *testing.T) {
			require.NoError(t, yc.Concatenate(ctx, sources, dst, nil))

			var rows []exampleRow
			require.NoError(t, s.DownloadSlice(dst, &rows))
			require.Equal(t, expected, rows)
		})
	}

	t.Run("Append", func(t *testing.T) {
		require.NoError(t, yc.Concatenate(ctx, []ypath.YPath{src2}, ypath.NewRich(dst.String()).SetAppend(), nil))
		expected = append(expected, exampleRow{A: "b", B: 2})

		var rows []exampleRow
		require.NoError(t, s.DownloadSlice(dst, &rows))
		require.Equal(t, expected, rows)
	})

	t.Run("FailedBatch", func(t *testing.T) {
		require.Error(t, yc.Concatenate(ctx, append(slices.Repeat([]ypath.YPath{src2}, 20), tmpPath()), dst, nil))

		var rows []exampleRow
		require.NoError(t, s.DownloadSlice(dst, &rows))
		require.Equal(t, expected, rows)
	})

	t.Run("Tx", func(t *testing.T) {
		tx, err := yc.BeginTx(ctx, nil)
		require.NoError(t, err)
		defer func() { _ = tx.Abort() }()

		require.NoError(t, tx.Concatenate(ctx, []ypath.YPath{src1}, dst, nil))

		var rows []exampleRow
		require.NoError(t, s.DownloadSlice(dst, &rows))
		require.Equal(t, expected, rows)

		require.NoError(t, tx.Commit())

		rows = nil
		require.NoError(t, s.DownloadSlice(dst, &rows))
		require.Equal(t, []exampleRow{{A: "a", B: 1}}, rows)
	})

	t.Run("EmptySources", func(t *testing.T) {
		require.Error(t, yc.Concatenate(ctx, nil, dst, nil))
	})
}

type lossyConcatenateRoundTripper struct {
	attempts *atomic.Int32
}

func (rt *lossyConcatenateRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	rsp, err := http.DefaultClient.Do(req)
	if err == nil && strings.HasSuffix(req.URL.Path, "/concatenate") && rt.attempts.Add(1) == 1 {
		_ = rsp.Body.Close()
		return nil, yterrors.Err(yterrors.CodeTransportError, "injected error")
	}
	return rsp, err
}

type lossyConcatenateRPCConn struct {
	rpcclient.BusConn
	attempts *atomic.Int32
}

func (c *lossyConcatenateRPCConn) Send(
	ctx context.Context,
	service, method string,
	request, reply proto.Message,
	opts ...bus.SendOption,
) error {
	err := c.BusConn.Send(ctx, service, method, request, reply, opts...)
	if err == nil && method == string(rpcclient.MethodConcatenateNodes) && c.attempts.Add(1) == 1 {
		return yterrors.Err(yterrors.CodeTransportError, "injected error")
	}
	return err
}

func TestConcatenateRetryAfterLostResponse(t *testing.T) {
	env := yttest.New(t)

	src := env.TmpPath()
	require.NoError(t, env.UploadSlice(src, []exampleRow{{A: "new", B: 1}}))

	for _, tc := range []struct {
		name          string
		yc            yt.Client
		withTransport func(ctx context.Context, attempts *atomic.Int32) context.Context
	}{
		{
			name: "http",
			yc:   clienttest.NewHTTPClient(t, env.L),
			withTransport: func(ctx context.Context, attempts *atomic.Int32) context.Context {
				return httpclient.WithRoundTripper(ctx, &lossyConcatenateRoundTripper{attempts: attempts})
			},
		},
		{
			name: "rpc",
			yc:   clienttest.NewRPCClient(t, env.L),
			withTransport: func(ctx context.Context, attempts *atomic.Int32) context.Context {
				return rpcclient.WithDialer(ctx, func(ctx context.Context, addr string) rpcclient.BusConn {
					return &lossyConcatenateRPCConn{BusConn: rpcclient.DefaultDial(ctx, addr), attempts: attempts}
				})
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dst := env.TmpPath()
			require.NoError(t, env.UploadSlice(dst, []exampleRow{{A: "old", B: 0}}))

			var attempts atomic.Int32
			ctx := tc.withTransport(env.Ctx, &attempts)
			sources := slices.Repeat([]ypath.YPath{src}, 21)
			require.NoError(t, tc.yc.Concatenate(ctx, sources, ypath.NewRich(dst.String()).SetAppend(), nil))
			require.Equal(t, int32(3), attempts.Load())

			var rows []exampleRow
			require.NoError(t, env.DownloadSlice(dst, &rows))
			require.Equal(t, append([]exampleRow{{A: "old", B: 0}}, slices.Repeat([]exampleRow{{A: "new", B: 1}}, 21)...), rows)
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
