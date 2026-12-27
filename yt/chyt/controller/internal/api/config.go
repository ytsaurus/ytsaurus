package api

import (
	"go.ytsaurus.tech/yt/chyt/controller/internal/strawberry"
	"go.ytsaurus.tech/yt/go/yson"
	"go.ytsaurus.tech/yt/go/yt"
)

type APIConfig struct {
	AgentInfo                 strawberry.AgentInfo
	BaseACL                   []yt.ACE
	RobotUsername             string
	ValidatePoolAccess        *bool
	AssignAdministerToCreator bool
	Deprecated                bool
}

const (
	DefaultValidatePool = true
)

func (c *APIConfig) ValidatePoolAccessOrDefault() bool {
	if c.ValidatePoolAccess != nil {
		return *c.ValidatePoolAccess
	}
	return DefaultValidatePool
}

type HTTPAPIConfig struct {
	// ControllerFactories contains mapping from controller families to controller factories.
	ControllerFactories map[string]strawberry.ControllerFactory
	// ControllerMappings contains rules of mapping host to a particular controller.
	// See https://github.com/go-chi/hostrouter/blob/master/README.md for key examples.
	ControllerMappings map[string]string

	ClusterConfigs            []APIConfig
	LocationAliases           map[string][]string
	LocationControllerConfigs map[string]map[string]yson.RawValue
	Token                     string
	DisableAuth               bool
	Endpoint                  string
}

func (c *HTTPAPIConfig) ControllerMappingsOrDefault() map[string]string {
	if len(c.ControllerMappings) == 0 {
		return map[string]string{"*": "chyt"}
	}
	return c.ControllerMappings
}
