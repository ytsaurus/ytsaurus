package app

import (
	"fmt"

	"go.ytsaurus.tech/yt/chyt/controller/internal/agent"
	"go.ytsaurus.tech/yt/chyt/controller/internal/strawberry"
	"go.ytsaurus.tech/yt/go/ypath"
	"go.ytsaurus.tech/yt/go/yson"
	"go.ytsaurus.tech/yt/go/yt"
)

// Config is taken from yson config file. It contains both strawberry-specific options
// and controller-specific options; at this point they are opaque and passed as raw YSON.
type Config struct {
	// Token of the user for coordination, operation and state management.
	// If not present, it is taken from STRAWBERRY_TOKEN env var.
	Token string `yson:"token"`

	// CoordinationProxy defines coordination cluster if it is needed; e.g. locke.
	CoordinationProxy *string `yson:"coordination_proxy"`

	// CoordinationPath is the path for a lock at the coordination cluster.
	CoordinationPath ypath.Path `yson:"coordination_path"`

	// LocationProxies defines operating clusters HTTP proxy in form: name|[scheme://]fqdn[:port]
	LocationProxies []string `yson:"location_proxies"`

	// EnabledFamilies defaults to all registered controller families when omitted.
	// An empty list disables all families.
	EnabledFamilies *[]string `yson:"enabled_families"`

	// Strawberry contains strawberry-specific configuration.
	Strawberry agent.Config `yson:"strawberry"`

	// Agents contains partial Strawberry configs keyed by controller family.
	// The robot_username must match Strawberry because the token is shared.
	Agents map[string]yson.RawValue `yson:"agents"`

	LocationOverrides map[string]LocationOverrides `yson:"location_overrides"`

	// LocationStrawberryOverrides contains overrides of Strawberry configuration
	// for specified location from LocationProxies.
	LocationStrawberryOverrides map[string]agent.ConfigOverrides `yson:"location_strawberry_overrides"`

	// LocationControllerDefaultSpeclet contains default speclet for specified location
	// and controller family. It is used for more detailed definition of default configurations.
	LocationControllerDefaultSpeclet map[string]map[string]yson.RawValue `yson:"location_controller_default_speclet"`

	// Controllers contains a mapping from controller family to opaque controller configs.
	Controllers map[string]yson.RawValue `yson:"controllers"`

	// TODO(max42): deprecate option below.

	// Controller is a legacy way for defining CHYT controller config.
	Controller yson.RawValue `yson:"controller"`

	HTTPAPIEndpoint        *string `yson:"http_api_endpoint"`
	HTTPMonitoringEndpoint *string `yson:"http_monitoring_endpoint"`
	HTTPMetricsEndpoint    *string `yson:"http_metrics_endpoint"`
	// HTTPControllerMappings contains rules of mapping a host to a controller family.
	// See https://github.com/go-chi/hostrouter/blob/master/README.md for key examples.
	HTTPControllerMappings map[string]string `yson:"http_controller_mappings"`
	// HTTPLocationAliases contains aliases for location proxies,
	// under which the location is accessible through http api.
	HTTPLocationAliases map[string][]string `yson:"http_location_aliases"`

	BaseACL []yt.ACE `yson:"base_acl"`

	DisableAPIAuth bool `yson:"disable_api_auth"`
}

type LocationOverrides struct {
	// EnabledFamilies replaces the global list; an empty list disables all families.
	// When omitted, the global list is used.
	EnabledFamilies *[]string `yson:"enabled_families"`

	Agent       agent.ConfigOverrides    `yson:"agent"`
	Controllers map[string]yson.RawValue `yson:"controllers"`
}

const (
	DefaultHTTPAPIEndpoint        = ":80"
	DefaultHTTPMonitoringEndpoint = ":2223"
	DefaultHTTPMetricsEndpoint    = ":3423"
)

func (c *Config) HTTPAPIEndpointOrDefault() string {
	if c.HTTPAPIEndpoint != nil {
		return *c.HTTPAPIEndpoint
	}
	return DefaultHTTPAPIEndpoint
}

func (c *Config) HTTPMonitoringEndpointOrDefault() string {
	if c.HTTPMonitoringEndpoint != nil {
		return *c.HTTPMonitoringEndpoint
	}
	return DefaultHTTPMonitoringEndpoint
}

func (c *Config) HTTPMetricsEndpointOrDefault() string {
	if c.HTTPMetricsEndpoint != nil {
		return *c.HTTPMetricsEndpoint
	}
	return DefaultHTTPMetricsEndpoint
}

func (c *Config) agentConfig(proxy, family string) (agent.Config, error) {
	cfg := c.Strawberry
	if patch, ok := c.Agents[family]; ok {
		base, err := yson.Marshal(c.Strawberry)
		if err != nil {
			return agent.Config{}, fmt.Errorf("failed to marshal shared agent config: %w", err)
		}
		merged, err := strawberry.MergeConfigYSON(base, patch)
		if err != nil {
			return agent.Config{}, fmt.Errorf("invalid agent config for family %q: %w", family, err)
		}
		cfg = agent.Config{}
		if err := yson.Unmarshal(merged, &cfg); err != nil {
			return agent.Config{}, fmt.Errorf("invalid agent config for family %q: %w", family, err)
		}
		if cfg.RobotUsername != c.Strawberry.RobotUsername {
			return agent.Config{}, fmt.Errorf("agent config for family %q cannot override robot_username while the token is shared", family)
		}
		if cfg.RootOrDefault() != c.Strawberry.RootOrDefault() {
			return agent.Config{}, fmt.Errorf("agent config for family %q cannot override root", family)
		}
	}

	// COMPAT(buyval01): Remove after migrating agent settings to location_overrides.
	cfg = cfg.ApplyOverrides(c.LocationStrawberryOverrides[proxy])
	cfg = cfg.ApplyOverrides(c.LocationOverrides[proxy].Agent)
	cfg.BaseACL = c.BaseACL
	return cfg, nil
}
