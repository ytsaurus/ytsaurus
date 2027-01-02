package yt

import (
	"errors"
	"fmt"

	"go.ytsaurus.tech/yt/go/yson"
)

type JobStatistic struct {
	Tags    JobStatisticTags    `yson:"tags"`
	Summary JobStatisticSummary `yson:"summary"`
}

type JobStatisticTags struct {
	JobState JobState `yson:"job_state"`
	TaskName string `yson:"job_type"`
	PoolTree string `yson:"pool_tree"`
}

type JobStatisticSummary struct {
	Sum   int64  `yson:"sum"`
	Count int64  `yson:"count"`
	Min   int64  `yson:"min"`
	Max   int64  `yson:"max"`
	Last  *int64 `yson:"last,omitempty"`
}

// JobStatistics returns the summaries for a statistic in progress.job_statistics_v2.
// Request the "progress" attribute when calling GetOperation. Each argument is
// one literal map key. For example, JobStatistics("custom", "rows_skipped")
// reads a custom statistic named "rows_skipped".
//
// If progress is absent or a key in the path does not exist, JobStatistics returns nil and no error.
// A path that ends at a group of statistics returns an error.
func (s *OperationStatus) JobStatistics(path ...string) ([]JobStatistic, error) {
	if len(path) == 0 {
		return nil, errors.New("job statistic path must not be empty")
	}
	if len(s.Progress) == 0 {
		return nil, nil
	}

	var progress struct {
		Statistics map[string]yson.RawValue `yson:"job_statistics_v2"`
	}
	if err := yson.Unmarshal(s.Progress, &progress); err != nil {
		return nil, fmt.Errorf("decode operation progress: %w", err)
	}

	node := progress.Statistics
	leaf := len(path) - 1
	for i, name := range path[:leaf] {
		value, ok := node[name]
		if !ok {
			return nil, nil
		}
		node = nil
		if err := yson.Unmarshal(value, &node); err != nil {
			var typeError *yson.TypeError
			if errors.As(err, &typeError) && typeError.YSONType == yson.TypeList {
				return nil, nil
			}
			return nil, fmt.Errorf("decode job statistics at %q: %w", path[:i+1], err)
		}
	}

	value, ok := node[path[leaf]]
	if !ok {
		return nil, nil
	}
	var statistics []JobStatistic
	if err := yson.Unmarshal(value, &statistics); err != nil {
		return nil, fmt.Errorf("decode job statistic %q: %w", path, err)
	}
	return statistics, nil
}
