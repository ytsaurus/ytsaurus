//go:build linux
// +build linux

package mapreduce

import (
	"io"
	"os"
	"os/exec"
	"syscall"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestJobStatisticsPipe(t *testing.T) {
	const (
		childEnv = "YT_TEST_STATISTICS_FD_CASE"
		tableRow = "table row"
	)
	if name := os.Getenv(childEnv); name != "" {
		stdin, stdout := os.Stdin, os.Stdout
		ctx := &jobContext{}
		err := ctx.initPipes(1)
		os.Stdin, os.Stdout = stdin, stdout
		require.NoError(t, err)

		err = WriteStatistics(ctx, map[string]int64{"rows": 7})
		if name == "statistics" {
			require.NoError(t, err)
			return
		}
		require.EqualError(t, err, "job statistics pipe is unavailable")
		_, err = syscall.Write(jobStatisticsFD, []byte(tableRow))
		require.NoError(t, err)
		return
	}

	executable, err := os.Executable()
	require.NoError(t, err)
	for _, name := range []string{"statistics", "table-output"} {
		t.Run(name, func(t *testing.T) {
			reader, writer, err := os.Pipe()
			require.NoError(t, err)
			defer reader.Close()
			defer writer.Close()

			cmd := exec.Command(executable, "-test.run=^TestJobStatisticsPipe$")
			cmd.Env = []string{childEnv + "=" + name}
			if name == "statistics" {
				cmd.Env = append(cmd.Env, "YT_FIRST_OUTPUT_TABLE_FD=1")
			}
			cmd.ExtraFiles = []*os.File{nil, nil, writer}
			output, err := cmd.CombinedOutput()
			require.NoError(t, err, "%s", output)

			require.NoError(t, writer.Close())
			data, err := io.ReadAll(reader)
			require.NoError(t, err)
			if name == "statistics" {
				require.NotEmpty(t, data)
			} else {
				require.Equal(t, tableRow, string(data))
			}
		})
	}
}
