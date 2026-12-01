package dq

import (
	"go.ytsaurus.tech/yt/chyt/controller/internal/strawberry"
	"go.ytsaurus.tech/yt/go/ypath"
	"go.ytsaurus.tech/yt/go/yson"
)

func (c *Controller) parseSpecletWithDefaults(raw yson.RawValue) (Speclet, error) {
	if len(raw) == 0 {
		raw = yson.RawValue("{}")
	}
	explicit, err := parseSpeclet(raw)
	if err != nil {
		return Speclet{}, err
	}
	if err := c.validateUserArtifactPaths(raw, explicit); err != nil {
		return Speclet{}, err
	}
	if c.config.DefaultSpeclet == nil {
		return explicit, nil
	}

	defaults, err := yson.Marshal(c.config.DefaultSpeclet)
	if err != nil {
		return Speclet{}, err
	}
	merged, err := strawberry.ApplyControllerConfigOverrides(defaults, raw)
	if err != nil {
		return Speclet{}, err
	}
	return parseSpeclet(merged)
}

func (s *Speclet) coordinatorPrefix(alias string) string {
	if s.YTCoordinatorPrefix == nil || *s.YTCoordinatorPrefix == "" {
		return ""
	}
	return ypath.Path(*s.YTCoordinatorPrefix).Child(alias).String()
}
