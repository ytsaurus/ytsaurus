package main

import (
	"github.com/spf13/cobra"
	"golang.org/x/exp/slices"

	"go.ytsaurus.tech/yt/chyt/controller/internal/app"
	"go.ytsaurus.tech/yt/chyt/controller/internal/chyt"
	"go.ytsaurus.tech/yt/chyt/controller/internal/jupyt"
	"go.ytsaurus.tech/yt/chyt/controller/internal/livy"
	"go.ytsaurus.tech/yt/chyt/controller/internal/strawberry"
)

var initClusterCmd = &cobra.Command{
	Use: "init-cluster",
	Run: wrapRun(doInitCluster),
}

func init() {
	rootCmd.AddCommand(initClusterCmd)
}

func doInitCluster() error {
	var config app.ClusterInitializerConfig
	loadConfig(flagConfigPath, &config)
	config.StrawberryRoot = getStrawberryRoot(config.StrawberryRoot)

	familyToInitializerFactory := make(map[string]strawberry.ClusterInitializerFactory)
	if slices.Contains(config.Families, "chyt") {
		familyToInitializerFactory["chyt"] = chyt.NewClusterInitializer
	}
	if slices.Contains(config.Families, "jupyt") {
		familyToInitializerFactory["jupyt"] = jupyt.NewClusterInitializer
	}
	if slices.Contains(config.Families, "livy") {
		familyToInitializerFactory["livy"] = livy.NewClusterInitializer
	}
	registerDQClusterInitializer(familyToInitializerFactory, config.Families, config.Proxy, config.Controllers["dq"])

	clusterInitializer := app.NewClusterInitializer(&config, familyToInitializerFactory)
	return clusterInitializer.InitCluster()
}
