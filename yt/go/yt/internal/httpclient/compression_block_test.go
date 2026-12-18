package httpclient

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"math"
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

type compressionTestRequest struct {
	encoding string
	body     []byte
}

func newCompressionTestServer(t *testing.T) (*httptest.Server, func() []compressionTestRequest) {
	t.Helper()
	var mu sync.Mutex
	var requests []compressionTestRequest
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		require.NoError(t, err)
		mu.Lock()
		requests = append(requests, compressionTestRequest{encoding: r.Header.Get("Content-Encoding"), body: body})
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(srv.Close)
	return srv, func() []compressionTestRequest {
		mu.Lock()
		defer mu.Unlock()
		return requests
	}
}

type compressionTestBlock struct {
	codec blockcodecs.CodecID
	size  int // decoded
}

// compressionTestBlocks parses a blockcodecs stream into its non-empty blocks.
func compressionTestBlocks(t *testing.T, stream []byte) []compressionTestBlock {
	t.Helper()
	var blocks []compressionTestBlock
	for len(stream) > 0 {
		require.GreaterOrEqual(t, len(stream), 10)
		id := blockcodecs.CodecID(binary.LittleEndian.Uint16(stream[:2]))
		codec := blockcodecs.FindCodec(id)
		require.NotNil(t, codec)
		n := int(binary.LittleEndian.Uint64(stream[2:10]))
		block := stream[10 : 10+n]
		stream = stream[10+n:]
		if n == 0 {
			continue
		}
		size, err := codec.DecodedLen(block)
		require.NoError(t, err)
		if size > 0 {
			blocks = append(blocks, compressionTestBlock{codec: id, size: size})
		}
	}
	return blocks
}

type compressionTestRow struct {
	Key   string `yson:"key"`
	Value string `yson:"value"`
}

func compressionTestRows() []any {
	rows := make([]any, 0, 3000)
	for i := 0; i < 3000; i++ {
		rows = append(rows, &compressionTestRow{Key: fmt.Sprintf("key-%d", i), Value: strings.Repeat("v", 1000)})
	}
	return rows
}

// writeCompressionTestRows sends the rows with InsertRows and with InsertRowBatch and returns both requests.
func writeCompressionTestRows(t *testing.T, config yt.Config) []compressionTestRequest {
	t.Helper()
	srv, requests := newCompressionTestServer(t)
	config.Proxy = srv.URL
	config.DisableProxyDiscovery = true
	yc, err := NewHTTPClient(&config)
	require.NoError(t, err)
	defer yc.Stop()

	require.NoError(t, yc.InsertRows(context.Background(), ypath.Path("//tmp/t"), compressionTestRows(), nil))

	bw := yc.NewRowBatchWriter()
	for _, row := range compressionTestRows() {
		require.NoError(t, bw.Write(row))
	}
	require.NoError(t, bw.Commit())
	require.NoError(t, yc.InsertRowBatch(context.Background(), ypath.Path("//tmp/t"), bw.Batch(), nil))

	got := requests()
	require.Len(t, got, 2)
	return got
}

func TestCompressionBlockSize(t *testing.T) {
	// The bodies of an uncompressed client are the reference the decoded bodies must match.
	plain := writeCompressionTestRows(t, yt.Config{CompressionCodec: yt.ClientCodecNone})
	for _, body := range plain {
		require.Empty(t, body.encoding)
		require.Greater(t, len(body.body), 2<<20, "several 1 MiB blocks")
	}

	for _, tc := range []struct {
		name      string
		config    yt.Config
		wantBlock int
	}{
		{name: "default", config: yt.Config{CompressionCodec: yt.ClientCodecZSTDFastest}, wantBlock: 32 << 10},
		{
			name:      "1 MiB",
			config:    yt.Config{CompressionCodec: yt.ClientCodecZSTDFastest, CompressionBlockSize: 1 << 20},
			wantBlock: 1 << 20,
		},
		{
			name: "1 MiB with reused encoders",
			config: yt.Config{
				CompressionCodec:         yt.ClientCodecZSTDFastest,
				CompressionBlockSize:     1 << 20,
				ReuseCompressionEncoders: true,
			},
			wantBlock: 1 << 20,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := writeCompressionTestRows(t, tc.config)
			for i, req := range got {
				require.Equal(t, "z-zstd_1", req.encoding)
				blocks := compressionTestBlocks(t, req.body)
				require.Len(t, blocks, (len(plain[i].body)+tc.wantBlock-1)/tc.wantBlock)
				for j, block := range blocks {
					if j < len(blocks)-1 {
						require.Equal(t, tc.wantBlock, block.size)
					}
				}
				decoded, err := io.ReadAll(blockcodecs.NewDecoder(bytes.NewReader(req.body)))
				require.NoError(t, err)
				require.Equal(t, plain[i].body, decoded)
			}
		})
	}
}

func TestCompressionBlockSizeLimit(t *testing.T) {
	for _, size := range []int{yt.MaxCompressionBlockSize + 1, math.MaxInt} {
		_, err := NewHTTPClient(&yt.Config{Proxy: "localhost", CompressionBlockSize: size})
		require.ErrorContains(t, err, "limit of the HTTP proxy")
	}
	yc, err := NewHTTPClient(&yt.Config{Proxy: "localhost", CompressionBlockSize: yt.MaxCompressionBlockSize})
	require.NoError(t, err)
	yc.Stop()
}

// The client keeps the block size it checked when it was created.
func TestCompressionBlockSizeFixedAtCreation(t *testing.T) {
	srv, requests := newCompressionTestServer(t)
	config := &yt.Config{Proxy: srv.URL, DisableProxyDiscovery: true, CompressionCodec: yt.ClientCodecZSTDFastest, CompressionBlockSize: 1 << 20}
	yc, err := NewHTTPClient(config)
	require.NoError(t, err)
	defer yc.Stop()

	config.CompressionBlockSize = math.MaxInt
	require.NoError(t, yc.InsertRows(context.Background(), ypath.Path("//tmp/t"), compressionTestRows(), nil))
	bw := yc.NewRowBatchWriter()
	require.NoError(t, bw.Write(compressionTestRows()[0]))
	require.NoError(t, bw.Commit())
	require.NoError(t, yc.InsertRowBatch(context.Background(), ypath.Path("//tmp/t"), bw.Batch(), nil))

	got := requests()
	require.Len(t, got, 2)
	require.Equal(t, 1<<20, compressionTestBlocks(t, got[0].body)[0].size)
}

// A row batch keeps the codec it was built with, and its request says so.
func TestCompressionCodecChangeAfterBatch(t *testing.T) {
	srv, requests := newCompressionTestServer(t)
	config := &yt.Config{Proxy: srv.URL, DisableProxyDiscovery: true, CompressionCodec: yt.ClientCodecSnappy}
	yc, err := NewHTTPClient(config)
	require.NoError(t, err)
	defer yc.Stop()

	bw := yc.NewRowBatchWriter()
	require.NoError(t, bw.Write(compressionTestRows()[0]))
	require.NoError(t, bw.Commit())
	config.CompressionCodec = yt.ClientCodecZSTDFastest
	require.NoError(t, yc.InsertRowBatch(context.Background(), ypath.Path("//tmp/t"), bw.Batch(), nil))

	got := requests()
	require.Len(t, got, 1)
	require.Equal(t, "z-snappy", got[0].encoding)
	require.Equal(t, blockcodecs.FindCodecByName("snappy").ID(), compressionTestBlocks(t, got[0].body)[0].codec)
}

// The Content-Encoding header and the body of a streamed write follow CompressionCodec at the time of the write.
func TestCompressionCodecChangeBetweenWrites(t *testing.T) {
	srv, requests := newCompressionTestServer(t)
	config := &yt.Config{Proxy: srv.URL, DisableProxyDiscovery: true, CompressionCodec: yt.ClientCodecSnappy, ReuseCompressionEncoders: true}
	yc, err := NewHTTPClient(config)
	require.NoError(t, err)
	defer yc.Stop()

	rows := compressionTestRows()[:10]
	require.NoError(t, yc.InsertRows(context.Background(), ypath.Path("//tmp/t"), rows, nil))
	config.CompressionCodec = yt.ClientCodecZSTDFastest
	require.NoError(t, yc.InsertRows(context.Background(), ypath.Path("//tmp/t"), rows, nil))

	got := requests()
	require.Len(t, got, 2)
	for i, want := range []string{"snappy", "zstd_1"} {
		require.Equal(t, "z-"+want, got[i].encoding)
		blocks := compressionTestBlocks(t, got[i].body)
		require.NotEmpty(t, blocks)
		require.Equal(t, blockcodecs.FindCodecByName(want).ID(), blocks[0].codec)
	}
}

// A client built without NewHTTPClient compresses in default blocks instead of a zero-sized buffer.
func TestCompressionBlockSizeOfBareClient(t *testing.T) {
	c := &httpClient{config: &yt.Config{CompressionCodec: yt.ClientCodecZSTDFastest}}
	bw := c.NewRowBatchWriter()
	for _, row := range compressionTestRows() {
		require.NoError(t, bw.Write(row))
	}
	require.NoError(t, bw.Commit())
	blocks := compressionTestBlocks(t, bw.Batch().(*rowBatch).buf.Bytes())
	require.Greater(t, len(blocks), 1)
	require.Equal(t, 32<<10, blocks[0].size)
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
			require.Equal(t, fmt.Sprintf("%p", codec), fmt.Sprintf("%p", again), "one codec per client and level")
		})
	}
}
