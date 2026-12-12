package httpclient

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"

	"go.ytsaurus.tech/library/go/blockcodecs"
	"go.ytsaurus.tech/yt/go/ypath"
	"go.ytsaurus.tech/yt/go/yt"
)

type recordedBody struct {
	encoding string
	raw      []byte
}

func newRecordingServer(t *testing.T) (*httptest.Server, func() []recordedBody) {
	t.Helper()
	var mu sync.Mutex
	var bodies []recordedBody
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, err := io.ReadAll(r.Body)
		require.NoError(t, err)
		mu.Lock()
		bodies = append(bodies, recordedBody{encoding: r.Header.Get("Content-Encoding"), raw: raw})
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(srv.Close)
	return srv, func() []recordedBody {
		mu.Lock()
		defer mu.Unlock()
		return bodies
	}
}

// blockSizes returns the decoded size of every non-empty block of a blockcodecs stream.
func blockSizes(t *testing.T, stream []byte) []int {
	t.Helper()
	var sizes []int
	for len(stream) > 0 {
		require.GreaterOrEqual(t, len(stream), 10)
		codec := blockcodecs.FindCodec(blockcodecs.CodecID(binary.LittleEndian.Uint16(stream[:2])))
		require.NotNil(t, codec)
		n := int(binary.LittleEndian.Uint64(stream[2:10]))
		block := stream[10 : 10+n]
		stream = stream[10+n:]
		if n == 0 {
			continue
		}
		decoded, err := codec.DecodedLen(block)
		require.NoError(t, err)
		if decoded > 0 {
			sizes = append(sizes, decoded)
		}
	}
	return sizes
}

type testRow struct {
	Key   string `yson:"key"`
	Value string `yson:"value"`
}

func testRows() []any {
	rows := make([]any, 0, 3000)
	for i := 0; i < 3000; i++ {
		rows = append(rows, &testRow{Key: strings.Repeat("k", 10), Value: strings.Repeat("v", 1000)})
	}
	return rows
}

func TestCompressionBlockSize(t *testing.T) {
	for _, tc := range []struct {
		name      string
		blockSize int
		want      int
	}{
		{name: "default", want: yt.DefaultCompressionBlockSize},
		{name: "1 MiB", blockSize: 1 << 20, want: 1 << 20},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv, bodies := newRecordingServer(t)
			yc, err := NewHTTPClient(&yt.Config{
				Proxy:                    srv.URL,
				DisableProxyDiscovery:    true,
				CompressionCodec:         yt.ClientCodecZSTDFastest,
				CompressionBlockSize:     tc.blockSize,
				ReuseCompressionEncoders: true,
			})
			require.NoError(t, err)
			defer yc.Stop()

			require.NoError(t, yc.InsertRows(context.Background(), ypath.Path("//tmp/t"), testRows(), nil))

			bw := yc.NewRowBatchWriter()
			for _, row := range testRows() {
				require.NoError(t, bw.Write(row))
			}
			require.NoError(t, bw.Commit())
			require.NoError(t, yc.InsertRowBatch(context.Background(), ypath.Path("//tmp/t"), bw.Batch(), nil))

			got := bodies()
			require.Len(t, got, 2)
			for _, body := range got {
				require.Equal(t, "z-zstd_1", body.encoding)
				sizes := blockSizes(t, body.raw)
				require.Greater(t, len(sizes), 1)
				for _, size := range sizes[:len(sizes)-1] {
					require.Equal(t, tc.want, size)
				}
				decoded, err := io.ReadAll(blockcodecs.NewDecoder(bytes.NewReader(body.raw)))
				require.NoError(t, err)
				require.Equal(t, (len(decoded)+tc.want-1)/tc.want, len(sizes))
			}
		})
	}
}

func TestRequestBodyCodec(t *testing.T) {
	for _, tc := range []struct {
		codec  yt.ClientCompressionCodec
		name   string
		pooled bool
	}{
		{codec: yt.ClientCodecSnappy, name: "snappy"},
		{codec: yt.ClientCodecZSTDFastest, name: "zstd_1", pooled: true},
		{codec: yt.ClientCodecZSTDDefault, name: "zstd_3", pooled: true},
		{codec: yt.ClientCodecZSTDBetterCompression, name: "zstd_7", pooled: true},
		{codec: yt.ClientCodecBrotliFastest, name: "brotli_1"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			registered := blockcodecs.FindCodecByName(tc.name)
			require.NotNil(t, registered)

			plain := &httpClient{config: &yt.Config{CompressionCodec: tc.codec}}
			codec, err := plain.requestBodyCodec()
			require.NoError(t, err)
			require.Equal(t, registered, codec, "encoders are reused only when asked")

			c := &httpClient{config: &yt.Config{CompressionCodec: tc.codec, ReuseCompressionEncoders: true}}
			codec, err = c.requestBodyCodec()
			require.NoError(t, err)
			require.Equal(t, registered.ID(), codec.ID(), "same wire format")
			if tc.pooled {
				require.NotEqual(t, fmt.Sprintf("%p", registered), fmt.Sprintf("%p", codec))
			} else {
				require.Equal(t, registered, codec)
			}
			again, err := c.requestBodyCodec()
			require.NoError(t, err)
			require.Equal(t, fmt.Sprintf("%p", codec), fmt.Sprintf("%p", again), "one codec per client")
		})
	}
}
