package spec

import (
	"testing"

	"github.com/stretchr/testify/require"

	"go.ytsaurus.tech/library/go/ptr"
	"go.ytsaurus.tech/yt/go/yson"
)

func TestCustomStatisticsCountLimit(t *testing.T) {
	const key = "custom_statistics_count_limit"

	for _, test := range []struct {
		name  string
		limit *int
	}{
		{name: "omitted"},
		{name: "configured", limit: ptr.Int(512)},
		{name: "zero", limit: ptr.Int(0)},
	} {
		t.Run(test.name, func(t *testing.T) {
			mapSpec := &Spec{
				Mapper: &UserScript{CustomStatisticsCountLimit: test.limit},
			}
			vanillaSpec := &Spec{
				Tasks: map[string]*UserScript{
					"statistics": {CustomStatisticsCountLimit: test.limit},
				},
			}

			for _, operation := range []struct {
				name    string
				spec    *Spec
				jobPath []string
			}{
				{name: "map", spec: mapSpec.Map(), jobPath: []string{"mapper"}},
				{name: "vanilla", spec: vanillaSpec.Vanilla().AddVanillaTask("statistics", 2), jobPath: []string{"tasks", "statistics"}},
			} {
				t.Run(operation.name, func(t *testing.T) {
					data, err := yson.Marshal(operation.spec)
					require.NoError(t, err)

					var job map[string]any
					require.NoError(t, yson.Unmarshal(data, &job))
					for _, component := range operation.jobPath {
						section, ok := job[component].(map[string]any)
						require.True(t, ok, "expected a YSON map at %q, got %T", component, job[component])
						job = section
					}

					if test.limit == nil {
						require.NotContains(t, job, key)
					} else {
						require.Equal(t, int64(*test.limit), job[key])
					}
				})
			}
		})
	}
}
