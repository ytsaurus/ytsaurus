package integration

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"go.ytsaurus.tech/library/go/blockcodecs"
	"go.ytsaurus.tech/library/go/core/log"
	"go.ytsaurus.tech/library/go/core/log/ctxlog"
	"go.ytsaurus.tech/yt/go/ypath"
	"go.ytsaurus.tech/yt/go/yt"
	"go.ytsaurus.tech/yt/go/yt/internal/httpclient"
	"go.ytsaurus.tech/yt/go/yt/ythttp"
	"go.ytsaurus.tech/yt/go/yttest"
)

func TestClientCompression(t *testing.T) {
	t.Parallel()

	env := yttest.New(t)

	for _, codec := range []yt.ClientCompressionCodec{
		yt.ClientCodecDefault,
		yt.ClientCodecGZIP,
		yt.ClientCodecNone,
		yt.ClientCodecSnappy,
		yt.ClientCodecZSTDFastest,
		yt.ClientCodecZSTDDefault,
		yt.ClientCodecZSTDBetterCompression,
		yt.ClientCodecBrotliFastest,
		yt.ClientCodecBrotliDefault,
		// TODO(prime@): fix codec select in HTTP proxy
		// yt.ClientCodecBrotliBestCompression,
	} {
		t.Run(fmt.Sprint(codec), func(t *testing.T) {
			yc, err := ythttp.NewClient(&yt.Config{
				CompressionCodec: codec,
				Logger:           env.L,
			})
			require.NoError(t, err)

			recorder := &uploadEncodingRecorder{}
			ctx := httpclient.WithRoundTripper(ctxlog.WithFields(env.Ctx, log.String("subtest_name", t.Name())), recorder)

			tmpPath := env.TmpPath()
			_, err = yc.CreateNode(ctx, tmpPath, yt.NodeTable, nil)
			require.NoError(t, err)

			w, err := yc.WriteTable(ctx, tmpPath, nil)
			require.NoError(t, err)
			defer w.Rollback()

			require.NoError(t, w.Write(testRow{Key: "a", Value: "b"}))
			require.NoError(t, w.Commit())

			r, err := yc.ReadTable(ctx, tmpPath, nil)
			require.NoError(t, err)
			defer r.Close()

			assert.True(t, r.Next())
			require.NoError(t, r.Err())
			require.NoError(t, r.Scan(new(testRow)))
			assert.False(t, r.Next())
			require.NoError(t, r.Err())

			rw, err := yt.WriteTable(ctx, yc, tmpPath, yt.WithExistingTable(), yt.WithRawRows("json"), yt.WithBatchSize(16))
			require.NoError(t, err)
			defer func() { _ = rw.Rollback() }()

			require.NoError(t, rw.Write([]byte(`{"table_key":"a","value":"b"}`)))
			require.NoError(t, rw.Write([]byte(`{"table_key":"c","value":"d"}`)))
			require.NoError(t, rw.Commit())

			rows, err := readRowsFormat[testRow](ctx, yc, tmpPath, nil)
			require.NoError(t, err)
			require.Equal(t, []testRow{{Key: "a", Value: "b"}, {Key: "c", Value: "d"}}, rows)

			rawWriter, ok := yc.(rawTableWriter)
			require.True(t, ok)
			require.NoError(t, rawWriter.WriteTableRaw(ctx, tmpPath, &yt.WriteTableOptions{Format: "json"}, new(bytes.Buffer)))
			rows, err = readRowsFormat[testRow](ctx, yc, tmpPath, nil)
			require.NoError(t, err)
			require.Empty(t, rows)

			filePath := env.TmpPath()
			fw, err := yt.WriteFile(ctx, yc, filePath)
			require.NoError(t, err)
			_, err = fw.Write([]byte("raw file content"))
			require.NoError(t, err)
			require.NoError(t, fw.Close())

			fr, err := yc.ReadFile(ctx, filePath, nil)
			require.NoError(t, err)
			defer fr.Close()

			content, err := io.ReadAll(fr)
			require.NoError(t, err)
			require.Equal(t, "raw file content", string(content))

			expectedEncoding := ""
			if block, ok := (&yt.Config{CompressionCodec: codec}).GetClientCompressionCodec().BlockCodec(); ok {
				expectedEncoding = "z-" + block
			}
			require.NotEmpty(t, recorder.encodings)
			for _, encoding := range recorder.encodings {
				require.Equal(t, expectedEncoding, encoding)
			}
		})
	}
}

type rawTableWriter interface {
	WriteTableRaw(ctx context.Context, path ypath.YPath, options *yt.WriteTableOptions, body *bytes.Buffer) error
}

type uploadEncodingRecorder struct {
	mu        sync.Mutex
	encodings []string
}

func (r *uploadEncodingRecorder) RoundTrip(req *http.Request) (*http.Response, error) {
	if strings.HasSuffix(req.URL.Path, "/write_table") || strings.HasSuffix(req.URL.Path, "/write_file") {
		r.mu.Lock()
		r.encodings = append(r.encodings, req.Header.Get("Content-Encoding"))
		r.mu.Unlock()
	}
	return http.DefaultTransport.RoundTrip(req)
}

func TestClientCompressionBlockSize(t *testing.T) {
	t.Parallel()

	env := yttest.New(t)

	for _, tc := range []struct {
		name   string
		config yt.Config
	}{
		{name: "1MiB", config: yt.Config{CompressionCodec: yt.ClientCodecZSTDFastest, CompressionBlockSize: 1 << 20}},
		{name: "1MiB_reused", config: yt.Config{CompressionCodec: yt.ClientCodecZSTDFastest, CompressionBlockSize: 1 << 20, ReuseCompressionEncoders: true}},
		{name: "16MiB_snappy", config: yt.Config{CompressionCodec: yt.ClientCodecSnappy, CompressionBlockSize: 16 << 20}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			config := tc.config
			config.Logger = env.L
			yc, err := ythttp.NewClient(&config)
			require.NoError(t, err)

			recorder := &uploadBlockRecorder{}
			ctx := httpclient.WithRoundTripper(env.Ctx, recorder)

			tmpPath := env.TmpPath()
			_, err = yc.CreateNode(ctx, tmpPath, yt.NodeTable, nil)
			require.NoError(t, err)

			// About 20 MiB, so the body has at least one full block of every tested size.
			var want []testRow
			for i := 0; i < 20000; i++ {
				want = append(want, testRow{Key: fmt.Sprintf("key-%d", i), Value: strings.Repeat("v", 1000)})
			}
			w, err := yc.WriteTable(ctx, tmpPath, nil)
			require.NoError(t, err)
			defer w.Rollback()
			for _, row := range want {
				require.NoError(t, w.Write(row))
			}
			require.NoError(t, w.Commit())

			require.Equal(t, config.CompressionBlockSize, recorder.firstBlockSize(t))

			rows, err := readRowsFormat[testRow](ctx, yc, tmpPath, nil)
			require.NoError(t, err)
			require.Equal(t, want, rows)
		})
	}
}

// uploadBlockRecorder keeps the beginning of the write_table bodies.
type uploadBlockRecorder struct {
	mu   sync.Mutex
	head []byte
}

func (r *uploadBlockRecorder) RoundTrip(req *http.Request) (*http.Response, error) {
	if strings.HasSuffix(req.URL.Path, "/write_table") && req.Body != nil {
		body, err := io.ReadAll(req.Body)
		if err != nil {
			return nil, err
		}
		r.mu.Lock()
		r.head = append([]byte(nil), body...)
		r.mu.Unlock()
		req.Body = io.NopCloser(bytes.NewReader(body))
		req.ContentLength = int64(len(body))
	}
	return http.DefaultTransport.RoundTrip(req)
}

// firstBlockSize returns the decoded size of the first block of the last write_table body.
func (r *uploadBlockRecorder) firstBlockSize(t *testing.T) int {
	t.Helper()
	r.mu.Lock()
	defer r.mu.Unlock()
	require.GreaterOrEqual(t, len(r.head), 10)
	codec := blockcodecs.FindCodec(blockcodecs.CodecID(binary.LittleEndian.Uint16(r.head[:2])))
	require.NotNil(t, codec)
	n := int(binary.LittleEndian.Uint64(r.head[2:10]))
	size, err := codec.DecodedLen(r.head[10 : 10+n])
	require.NoError(t, err)
	return size
}
