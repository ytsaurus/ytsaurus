package dq

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"

	"go.ytsaurus.tech/library/go/core/log/nop"
	"go.ytsaurus.tech/yt/chyt/controller/internal/api"
	"go.ytsaurus.tech/yt/chyt/controller/internal/strawberry"
	"go.ytsaurus.tech/yt/go/yson"
)

func TestDescribeDefaultOptions(t *testing.T) {
	c := &Controller{config: defaultSpecletConfig()}
	a := api.NewAPI(nil, api.APIConfig{}, c, &nop.Logger{})
	groups, err := a.DescribeDefaultOptions()
	require.NoError(t, err)
	var titles []string
	options := map[string]strawberry.OptionDescriptor{}
	for i, group := range groups {
		titles = append(titles, group.Title)
		require.Equal(t, i >= 2, group.Hidden, group.Title)
		for _, option := range group.Options {
			require.NotContains(t, options, option.Name)
			options[option.Name] = option
		}
	}
	require.Equal(t, []string{"General", "Resources", "DQ runtime", "Service", "Coordinator", "Backend", "Scheduler"}, titles)
	require.Equal(t, []string{"instance_count", "cpu_limit", "worker_capacity", "memory_limit"}, []string{
		groups[1].Options[0].Name, groups[1].Options[1].Name, groups[1].Options[2].Name, groups[1].Options[3].Name,
	})
	for _, tc := range []struct {
		name         string
		kind         strawberry.OptionType
		defaultValue any
		minValue     any
	}{
		{"worker_capacity", strawberry.TypeInt64, 1, 1},
		{"backend/cache_size", strawberry.TypeByteCount, int64(16_000_000_000), 0},
		{"service/log_level", strawberry.TypeString, "INFO", nil},
		{"backend/use_local_job_proxy_for_table_reads", strawberry.TypeBool, true, nil},
		{"backend/use_local_job_proxy_for_table_writes", strawberry.TypeBool, false, nil},
		{"backend/use_local_job_proxy_for_resource_downloads", strawberry.TypeBool, true, nil},
		{"scheduler/keep_reserve_for_literal_requests", strawberry.TypeBool, true, nil},
		{"scheduler/max_operations", strawberry.TypeInt64, 1000, 0},
		{"scheduler/max_operations_per_user", strawberry.TypeInt64, 100, 0},
		{"scheduler/enable_per_user_metrics", strawberry.TypeBool, false, nil},
	} {
		option := options[tc.name]
		require.Equal(t, tc.kind, option.Type, tc.name)
		require.Equal(t, tc.defaultValue, option.DefaultValue, tc.name)
		require.Equal(t, tc.minValue, option.MinValue, tc.name)
	}
	for _, section := range []string{"service", "coordinator", "backend", "scheduler"} {
		require.Equal(t, strawberry.TypeYson, options[section].Type, section)
	}
	for _, legacy := range []string{"yt_prefix", "interconnect_port", "same_actor_ports"} {
		require.NotContains(t, options, legacy)
	}
}

func TestDescribeOptionsWithDefaults(t *testing.T) {
	c := &Controller{config: parseConfig(yson.RawValue(`{default_speclet={
		cpu_limit=10; use_tmpfs=%true; tmpfs_size=4096;
		backend={worker_capacity=10;use_local_job_proxy_for_table_reads=%true;cache_size=4096;future={inherited=17;};};
		service={log_level="DEBUG";monitoring_port=31004;};
		scheduler={max_operations=200;enable_per_user_metrics=%true;};
	};}`))}
	parsed, err := c.ParseSpeclet(yson.RawValue(`{
		use_tmpfs=%false;tmpfs_size=0;
		backend={worker_capacity=20;use_local_job_proxy_for_table_reads=%false;cache_size=0;future={empty=[];};};
		service={log_level="ERROR";};coordinator={};scheduler={enable_per_user_metrics=%false;};
	}`))
	require.NoError(t, err)

	groups := c.DescribeOptions(parsed)
	for _, marshal := range []struct {
		name   string
		encode func(any) ([]byte, error)
		decode func([]byte, any) error
	}{
		{"json", json.Marshal, json.Unmarshal},
		{"yson", yson.Marshal, yson.Unmarshal},
	} {
		t.Run(marshal.name, func(t *testing.T) {
			data, err := marshal.encode(groups)
			require.NoError(t, err)
			var decoded []strawberry.OptionGroupDescriptor
			require.NoError(t, marshal.decode(data, &decoded))
			options := map[string]strawberry.OptionDescriptor{}
			for _, group := range decoded {
				for _, option := range group.Options {
					options[option.Name] = option
				}
			}
			require.EqualValues(t, 10, options["cpu_limit"].CurrentValue)
			require.EqualValues(t, 10, options["cpu_limit"].DefaultValue)
			require.Equal(t, false, options["use_tmpfs"].CurrentValue)
			require.Equal(t, true, options["use_tmpfs"].DefaultValue)
			require.EqualValues(t, 0, options["tmpfs_size"].CurrentValue)
			require.EqualValues(t, 20, options["worker_capacity"].CurrentValue)
			require.EqualValues(t, 10, options["worker_capacity"].DefaultValue)
			require.EqualValues(t, 0, options["backend/cache_size"].CurrentValue)
			require.Equal(t, false, options["backend/use_local_job_proxy_for_table_reads"].CurrentValue)
			require.Equal(t, false, options["scheduler/enable_per_user_metrics"].CurrentValue)
			require.Equal(t, "ERROR", options["service/log_level"].CurrentValue)
			require.Equal(t, "DEBUG", options["service/log_level"].DefaultValue)
			service := options["service"].CurrentValue.(map[string]any)
			require.Equal(t, "ERROR", service["log_level"])
			require.EqualValues(t, 31004, service["monitoring_port"])
			require.Equal(t, map[string]any{}, options["coordinator"].CurrentValue)
			backend := options["backend"].CurrentValue.(map[string]any)
			future := backend["future"].(map[string]any)
			require.Equal(t, []any{}, future["empty"])
			require.EqualValues(t, 17, future["inherited"])
			require.EqualValues(t, 17, options["backend"].DefaultValue.(map[string]any)["future"].(map[string]any)["inherited"])
		})
	}
}
