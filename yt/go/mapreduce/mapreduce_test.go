package mapreduce_test

import (
	"testing"

	"github.com/stretchr/testify/require"

	"go.ytsaurus.tech/yt/go/mapreduce"
	"go.ytsaurus.tech/yt/go/mapreduce/spec"
	"go.ytsaurus.tech/yt/go/yson"
)

func TestVolumeDiskRequestZeroDiskSpace(t *testing.T) {
	request := spec.VolumeDiskRequest{Type: "local_disk"}
	data, err := yson.Marshal(request)
	require.NoError(t, err)

	var fields map[string]any
	require.NoError(t, yson.Unmarshal(data, &fields))
	require.Equal(t, int64(0), fields["disk_space"])
}

type WordCount struct {
	mapreduce.Untyped
}

func (c *WordCount) Do(ctx mapreduce.JobContext, in mapreduce.Reader, out []mapreduce.Writer) error {
	return nil
}

func init() {
	mapreduce.Register(&WordCount{})
}
