package dq

import (
	"go.ytsaurus.tech/yt/go/ypath"
)

type Config struct {
	DefaultBinaryCypressPath *ypath.Path `yson:"default_binary_cypress_path"`
	DefaultYTPrefix          *ypath.Path `yson:"default_yt_prefix"`

	Credentials []CredentialsConfig `yson:"credentials"`

	// Empty lists allow arbitrary user paths. Controller defaults are trusted.
	// Allowed subtrees, including links inside them, must be managed by trusted owners.
	AllowedFilePathPrefixes  []string `yson:"allowed_file_path_prefixes"`
	AllowedLayerPathPrefixes []string `yson:"allowed_layer_path_prefixes"`

	EnableDiscoveryHealthCheck *bool `yson:"enable_discovery_health_check"`

	DefaultRuntimeDataPath *ypath.Path `yson:"default_runtime_data_path"`
	EnableRuntimeData      *bool       `yson:"enable_runtime_data"`

	DefaultSpeclet map[string]any `yson:"default_speclet,omitempty"`
}

type CredentialsConfig struct {
	ID       string   `yson:"id"`
	User     string   `yson:"user"`
	TokenEnv string   `yson:"token_env"`
	Clusters []string `yson:"clusters"`
}

const (
	DefaultEnableDiscoveryHealthCheck = true
	DefaultEnableRuntimeData          = true
)

func (c *Config) EnableDiscoveryHealthCheckOrDefault() bool {
	if c.EnableDiscoveryHealthCheck != nil {
		return *c.EnableDiscoveryHealthCheck
	}
	return DefaultEnableDiscoveryHealthCheck
}

func (c *Config) EnableRuntimeDataOrDefault() bool {
	if c.EnableRuntimeData != nil {
		return *c.EnableRuntimeData
	}
	return DefaultEnableRuntimeData
}

func (c *Config) DefaultRuntimeDataPathOrDefault(root ypath.Path) ypath.Path {
	if c.DefaultRuntimeDataPath != nil {
		return *c.DefaultRuntimeDataPath
	}
	return root
}

func (c *Config) DefaultBinaryCypressPathOrDefault() ypath.Path {
	if c.DefaultBinaryCypressPath != nil {
		return *c.DefaultBinaryCypressPath
	}
	return ypath.Path("//home/yql/dq_v2/bin/dq_service_process")
}

func (c *Config) DefaultYTPrefixOrDefault() ypath.Path {
	if c.DefaultYTPrefix != nil {
		return *c.DefaultYTPrefix
	}
	return ypath.Path("//home/yql/dq_v2")
}
