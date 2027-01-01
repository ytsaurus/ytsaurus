package chyt

import (
	"testing"

	"github.com/stretchr/testify/require"

	"go.ytsaurus.tech/yt/chyt/controller/internal/strawberry"
	"go.ytsaurus.tech/yt/go/yson"
)

func TestTimezoneConfig(t *testing.T) {
	for _, tc := range []struct {
		name       string
		config     string
		speclet    string
		want       string
		configured bool
	}{
		{
			name:    "server default",
			config:  "{}",
			speclet: "{}",
		},
		{
			name:       "explicit timezone",
			config:     "{}",
			speclet:    `{timezone="UTC";}`,
			want:       "UTC",
			configured: true,
		},
		{
			name:       "controller default",
			config:     `{default_speclet={timezone="Europe/Berlin";};}`,
			speclet:    "{}",
			want:       "Europe/Berlin",
			configured: true,
		},
		{
			name:       "override controller default",
			config:     `{default_speclet={timezone="Europe/Berlin";};}`,
			speclet:    `{timezone="Asia/Tokyo";}`,
			want:       "Asia/Tokyo",
			configured: true,
		},
		{
			name:       "legacy speclet timezone",
			config:     "{}",
			speclet:    `{clickhouse_config={timezone="America/New_York";};}`,
			want:       "America/New_York",
			configured: true,
		},
		{
			name:       "legacy speclet timezone overrides controller default",
			config:     `{default_speclet={timezone="UTC";};}`,
			speclet:    `{clickhouse_config={timezone="America/New_York";};}`,
			want:       "America/New_York",
			configured: true,
		},
		{
			name:       "explicit timezone overrides legacy speclet",
			config:     "{}",
			speclet:    `{timezone="UTC";clickhouse_config={timezone="Europe/Berlin";};}`,
			want:       "UTC",
			configured: true,
		},
		{
			name:       "legacy controller default",
			config:     `{default_speclet={clickhouse_config={timezone="Europe/Berlin";};};}`,
			speclet:    "{}",
			want:       "Europe/Berlin",
			configured: true,
		},
		{
			name:       "dedicated controller default overrides legacy default",
			config:     `{default_speclet={timezone="UTC";clickhouse_config={timezone="Europe/Berlin";};};}`,
			speclet:    "{}",
			want:       "UTC",
			configured: true,
		},
		{
			name:       "excluded legacy timezone falls back to controller default",
			config:     `{default_speclet={timezone="UTC";};speclet_config_exclusion_tree={clickhouse={timezone=%true;};};}`,
			speclet:    `{clickhouse_config={timezone="Europe/Berlin";};}`,
			want:       "UTC",
			configured: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			controller := &Controller{config: parseConfig(yson.RawValue(tc.config))}
			parsed, err := controller.ParseSpeclet(yson.RawValue(tc.speclet))
			require.NoError(t, err)
			speclet := parsed.(Speclet)
			cpu := uint64(1)
			speclet.InstanceCPU = &cpu

			config, err := controller.getPatchedClickHouseConfig(nil, &speclet)
			require.NoError(t, err)
			clickhouseConfig, err := asMapNode(config)
			require.NoError(t, err)
			if tc.configured {
				require.Equal(t, tc.want, clickhouseConfig["timezone"])
			} else {
				require.NotContains(t, clickhouseConfig, "timezone")
			}
		})
	}
}

func TestDescribeTimezone(t *testing.T) {
	controller := &Controller{
		config: parseConfig(yson.RawValue(`{default_speclet={timezone="Europe/Berlin";};}`)),
	}
	parsed, err := controller.ParseSpeclet(yson.RawValue(`{timezone="UTC";}`))
	require.NoError(t, err)

	// Exercise the same YSON encoding used by the describe_options API.
	data, err := yson.Marshal(controller.DescribeOptions(parsed))
	require.NoError(t, err)
	var groups []strawberry.OptionGroupDescriptor
	require.NoError(t, yson.Unmarshal(data, &groups))

	for _, group := range groups {
		for _, option := range group.Options {
			if option.Name == "timezone" {
				require.Equal(t, "Advanced", group.Title)
				require.Equal(t, strawberry.TypeString, option.Type)
				require.Equal(t, "UTC", option.CurrentValue)
				require.Equal(t, "Europe/Berlin", option.DefaultValue)
				return
			}
		}
	}
	t.Fatal("timezone option not found")
}
