package mapreduce

import (
	"bytes"
	"errors"
	"fmt"
	"strings"

	"go.ytsaurus.tech/yt/go/yson"
)

// The custom prefix and two path delimiters use 8 bytes of JobProxy's 512-byte limit.
const maxJobStatisticNameLength = 504

// WriteStatistics sends integer samples from a job to YTsaurus custom job statistics.
func WriteStatistics(ctx JobContext, samples map[string]int64) error {
	if len(samples) == 0 {
		return nil
	}
	for name := range samples {
		if name == "" {
			return errors.New("job statistic name must not be empty")
		}
		if len(name) > maxJobStatisticNameLength {
			return fmt.Errorf("job statistic name is too long: %d bytes, maximum is %d", len(name), maxJobStatisticNameLength)
		}
		if strings.ContainsAny(name, "\x00\x01") {
			return fmt.Errorf("job statistic name %q contains an invalid character", name)
		}
	}

	writer, ok := ctx.(interface {
		WriteStatistics(map[string]int64) error
	})
	if !ok {
		return errors.New("job statistics are unavailable for this context")
	}
	return writer.WriteStatistics(samples)
}

func (c *jobContext) WriteStatistics(samples map[string]int64) error {
	if c.statistics == nil {
		return errors.New("job statistics pipe is unavailable")
	}

	var buffer bytes.Buffer
	writer := yson.NewWriterConfig(&buffer, yson.WriterConfig{
		Format: yson.FormatBinary,
		Kind:   yson.StreamListFragment,
	})
	writer.Any(samples)
	if err := writer.Finish(); err != nil {
		return fmt.Errorf("encode job statistics: %w", err)
	}
	if _, err := c.statistics.Write(buffer.Bytes()); err != nil {
		return fmt.Errorf("write job statistics: %w", err)
	}
	return nil
}
