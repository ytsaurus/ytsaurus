package mapreduce

import (
	"bytes"
	"fmt"
	"io"
	"strings"
	"testing"
	"testing/iotest"

	"github.com/stretchr/testify/require"

	"go.ytsaurus.tech/yt/go/yson"
)

type statisticsOutput struct {
	bytes.Buffer
	writes int
}

func (o *statisticsOutput) Write(p []byte) (int, error) {
	o.writes++
	return o.Buffer.Write(p)
}

func TestWriteStatistics(t *testing.T) {
	var output statisticsOutput
	ctx := &jobContext{statistics: &output}
	first := map[string]int64{"skipped": 42, "zero": 0, "literal.name/part": 3}
	first[strings.Repeat("я", 252)] = 1
	second := map[string]int64{"skipped": -2}
	// Make the second batch larger than the YSON writer's buffer.
	for i := range 1024 {
		second[fmt.Sprintf("metric_%d", i)] = int64(i)
	}

	require.NoError(t, WriteStatistics(ctx, first))
	require.Equal(t, 1, output.writes)
	require.NoError(t, WriteStatistics(ctx, second))
	require.Equal(t, 2, output.writes)
	require.NoError(t, WriteStatistics(ctx, nil))
	require.Equal(t, 2, output.writes)

	reader := yson.NewReaderKind(&output.Buffer, yson.StreamListFragment)
	decoder := yson.Decoder{R: reader}
	for _, want := range []map[string]int64{first, second} {
		ok, err := reader.NextListItem()
		require.NoError(t, err)
		require.True(t, ok)
		var got map[string]int64
		require.NoError(t, decoder.Decode(&got))
		require.Equal(t, want, got)
	}
	ok, err := reader.NextListItem()
	require.NoError(t, err)
	require.False(t, ok)
}

func TestWriteStatisticsErrors(t *testing.T) {
	sample := map[string]int64{"skipped": 1}
	require.ErrorContains(t, WriteStatistics(nil, sample), "unavailable for this context")
	require.ErrorContains(t, WriteStatistics(&jobContext{}, sample), "pipe is unavailable")

	reader, writer := io.Pipe()
	require.NoError(t, reader.CloseWithError(iotest.ErrTimeout))
	t.Cleanup(func() { _ = writer.Close() })
	require.ErrorIs(t, WriteStatistics(&jobContext{statistics: writer}, sample), iotest.ErrTimeout)
}

func TestWriteStatisticsInvalidName(t *testing.T) {
	for _, test := range []struct {
		name    string
		key     string
		message string
	}{
		{name: "empty", key: "", message: "name must not be empty"},
		{name: "too long", key: strings.Repeat("я", 252) + "x", message: "name is too long: 505 bytes, maximum is 504"},
		{name: "NUL", key: "invalid\x00name", message: "contains an invalid character"},
		{name: "path delimiter", key: "invalid\x01name", message: "contains an invalid character"},
	} {
		t.Run(test.name, func(t *testing.T) {
			var output bytes.Buffer
			ctx := &jobContext{statistics: &output}
			err := WriteStatistics(ctx, map[string]int64{"skipped": 1, test.key: 2})
			require.ErrorContains(t, err, test.message)
			require.Empty(t, output.Bytes())
		})
	}
}
