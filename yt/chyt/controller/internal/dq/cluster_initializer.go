package dq

import (
	"context"
	"fmt"

	"go.ytsaurus.tech/library/go/core/log"
	"go.ytsaurus.tech/yt/chyt/controller/internal/strawberry"
	"go.ytsaurus.tech/yt/go/ypath"
	"go.ytsaurus.tech/yt/go/yson"
	"go.ytsaurus.tech/yt/go/yt"
)

type ClusterInitializer struct {
	l          log.Logger
	ytc        yt.Client
	familyRoot ypath.Path
	cluster    string
	rawConfig  yson.RawValue
}

func (initializer *ClusterInitializer) InitializeCluster(_ string) error {
	var config Config
	if initializer.rawConfig != nil {
		if err := yson.Unmarshal(initializer.rawConfig, &config); err != nil {
			return fmt.Errorf("failed to parse DQ initializer config: %w", err)
		}
	}
	if err := config.validateCredentials(); err != nil {
		return fmt.Errorf("invalid DQ credentials: %w", err)
	}
	credentials := config.credentialsForCluster(initializer.cluster)
	if credentials == nil {
		return nil
	}

	// Clique nodes inherit worker permissions from the family root.
	// Only the user name is needed here; the DQ token is loaded by the controller.
	if err := strawberry.GrantMissingPermissions(
		context.Background(), initializer.l, initializer.ytc, credentials.User, initializer.familyRoot,
		yt.PermissionRead, yt.PermissionWrite, yt.PermissionRemove,
	); err != nil {
		return fmt.Errorf("failed to grant DQ worker %q permissions on %q: %w", credentials.User, initializer.familyRoot, err)
	}
	return nil
}

func (initializer *ClusterInitializer) ACONamespace() string {
	return "dq"
}

func NewClusterInitializer(l log.Logger, ytc yt.Client, familyRoot ypath.Path, cluster string, rawConfig yson.RawValue) strawberry.ClusterInitializer {
	return &ClusterInitializer{l: l, ytc: ytc, familyRoot: familyRoot, cluster: cluster, rawConfig: rawConfig}
}
