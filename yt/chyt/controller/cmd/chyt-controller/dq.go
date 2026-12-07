package main

import (
	"go.ytsaurus.tech/library/go/core/log"
	"go.ytsaurus.tech/yt/chyt/controller/internal/app"
	"go.ytsaurus.tech/yt/chyt/controller/internal/dq"
	"go.ytsaurus.tech/yt/chyt/controller/internal/strawberry"
	"go.ytsaurus.tech/yt/go/ypath"
	"go.ytsaurus.tech/yt/go/yson"
	"go.ytsaurus.tech/yt/go/yt"
)

func registerDQController(cfs map[string]strawberry.ControllerFactory, config app.Config) {
	if dqConfig, ok := config.Controllers["dq"]; ok {
		dqFactory := strawberry.ControllerFactory{
			Ctor:          dq.NewController,
			Config:        dqConfig,
			ExtraCommands: dq.AllCommands,
		}
		cfs["dq"] = dqFactory
	}
}

func registerDQClusterInitializer(
	familyToInitializerFactory map[string]strawberry.ClusterInitializerFactory,
	families []string,
	proxy string,
	dqConfig yson.RawValue,
) {
	for _, family := range families {
		if family == "dq" {
			familyToInitializerFactory["dq"] = func(l log.Logger, ytc yt.Client, familyRoot ypath.Path) strawberry.ClusterInitializer {
				return dq.NewClusterInitializer(l, ytc, familyRoot, proxy, dqConfig)
			}
		}
	}
}

func dqControllerCtor() func(l log.Logger, ytc yt.Client, root ypath.Path, cluster string, rawConfig yson.RawValue) strawberry.Controller {
	return dq.NewController
}

func isDQFamily(family string) bool {
	return family == "dq"
}
