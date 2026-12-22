package rpcclient

import (
	"context"
	"encoding/binary"
	"io"
	"net"
	"path/filepath"
	"testing"
	"time"

	"github.com/golang/protobuf/proto"
	"github.com/stretchr/testify/require"

	"go.ytsaurus.tech/yt/go/proto/core/rpc"
	"go.ytsaurus.tech/yt/go/ypath"
	"go.ytsaurus.tech/yt/go/yt"
)

func TestUnixConfig(t *testing.T) {
	t.Setenv("YT_PROXY", "")
	for _, conf := range []*yt.Config{
		{RPCProxyUnixSocket: "/tmp/proxy.sock"},
		{Proxy: "other", RPCProxyUnixSocket: "/tmp/proxy.sock", RPCProxy: "localhost:1"},
		{Proxy: "other", RPCProxyUnixSocket: "/tmp/proxy.sock", UseTLS: true},
	} {
		_, err := NewClient(conf)
		require.Error(t, err)
	}
	t.Setenv("YT_PROXY", "other")
	t.Setenv("YT_PROXY_URL_ALIASING_CONFIG", `{other="proxy.example.org"}`)
	c, err := NewClient(&yt.Config{RPCProxyUnixSocket: "/tmp/proxy.sock", UseTVMOnlyEndpoint: true})
	require.NoError(t, err)
	defer c.Stop()
	require.Equal(t, "other", c.targetCluster)
	// Even banning the endpoint must not cause discovery or a TCP fallback.
	c.proxySet.BanProxy("/tmp/proxy.sock")
	addr, err := c.pickRPCProxy(context.Background())
	require.NoError(t, err)
	require.Equal(t, "/tmp/proxy.sock", addr)
}

func TestUnixRequestDeadline(t *testing.T) {
	t.Setenv("YT_PROXY", "local")
	socket := filepath.Join(t.TempDir(), "rpc.sock")
	l, err := net.Listen("unix", socket)
	require.NoError(t, err)
	defer l.Close()
	accepted := make(chan net.Conn, 1)
	go func() {
		c, err := l.Accept()
		if err == nil {
			accepted <- c
		}
		close(accepted)
	}()
	t.Cleanup(func() {
		l.Close()
		for c := range accepted {
			c.Close()
		}
	})
	c, err := NewClient(&yt.Config{Proxy: "https://remote.yt.yandex.net:443", RPCProxyUnixSocket: socket})
	require.NoError(t, err)
	defer c.Stop()
	require.Equal(t, "remote", c.targetCluster)
	ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
	defer cancel()
	var value string
	start := time.Now()
	err = c.GetNode(ctx, ypath.Path("//sys/@cluster_name"), &value, nil)
	require.Error(t, err)
	require.ErrorIs(t, ctx.Err(), context.DeadlineExceeded)
	require.Less(t, time.Since(start), 2*time.Second)
}

// readBusPacket reads the fixed header, the part sizes and checksums, and the payload.
// Keep the original framing so the test can echo the unencrypted handshake.
func readBusPacket(t *testing.T, r io.Reader, parts int) (packet, firstPart []byte) {
	t.Helper()
	const fixedSize = 36
	header := make([]byte, fixedSize+12*parts+8)
	_, err := io.ReadFull(r, header)
	require.NoError(t, err)
	require.Equal(t, uint32(parts), binary.LittleEndian.Uint32(header[24:28]))
	packet = header
	for i := 0; i < parts; i++ {
		size := binary.LittleEndian.Uint32(header[fixedSize+4*i:])
		require.Less(t, size, uint32(1<<20))
		part := make([]byte, size)
		_, err = io.ReadFull(r, part)
		require.NoError(t, err)
		packet = append(packet, part...)
		if i == 0 {
			firstPart = part
		}
	}
	return packet, firstPart
}

func TestUnixRequestTarget(t *testing.T) {
	t.Setenv("YT_PROXY", "local")
	socket := filepath.Join(t.TempDir(), "rpc.sock")
	l, err := net.ListenUnix("unix", &net.UnixAddr{Name: socket, Net: "unix"})
	require.NoError(t, err)
	defer l.Close()

	c, err := NewClient(&yt.Config{Proxy: "remote", RPCProxyUnixSocket: socket})
	require.NoError(t, err)
	defer c.Stop()
	deadline := time.Now().Add(5 * time.Second)
	require.NoError(t, l.SetDeadline(deadline))
	ctx, cancel := context.WithDeadline(context.Background(), deadline)
	done := make(chan struct{})
	go func() {
		defer close(done)
		var value string
		_ = c.GetNode(ctx, ypath.Path("//sys/@cluster_name"), &value, nil)
	}()
	defer func() {
		cancel()
		<-done
	}()

	conn, err := l.Accept()
	require.NoError(t, err)
	defer conn.Close()
	require.NoError(t, conn.SetDeadline(deadline))
	handshake, _ := readBusPacket(t, conn, 1)
	_, err = conn.Write(handshake)
	require.NoError(t, err)

	_, part := readBusPacket(t, conn, 2)
	require.GreaterOrEqual(t, len(part), 4)
	header := &rpc.TRequestHeader{}
	require.NoError(t, proto.Unmarshal(part[4:], header)) // Skip the RPC message type.
	require.Equal(t, "GetNode", header.GetMethod())
	ext, err := proto.GetExtension(header, rpc.E_TMultiproxyTargetExt_MultiproxyTargetExt)
	require.NoError(t, err)
	require.Equal(t, "remote", ext.(*rpc.TMultiproxyTargetExt).GetCluster())
}
