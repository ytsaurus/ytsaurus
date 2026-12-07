package app

import (
	"context"
	"fmt"

	"go.ytsaurus.tech/library/go/core/log"
	logzap "go.ytsaurus.tech/library/go/core/log/zap"
	"go.ytsaurus.tech/yt/chyt/controller/internal/strawberry"
	"go.ytsaurus.tech/yt/go/ypath"
	"go.ytsaurus.tech/yt/go/yson"
	"go.ytsaurus.tech/yt/go/yt"
	"go.ytsaurus.tech/yt/go/yt/ythttp"
	"go.ytsaurus.tech/yt/go/yterrors"
)

type ClusterInitializerConfig struct {
	BaseConfig

	// RobotUsername is the name of the robot from which all controller operations are done.
	RobotUsername string `yson:"robot_username"`

	Families []string `yson:"families"`

	// Controllers contains per-family configuration used during cluster initialization.
	Controllers map[string]yson.RawValue `yson:"controllers"`

	// DefaultNetworkProject is the default network project used for oplets.
	DefaultNetworkProject string `yson:"default_network_project"`
}

type ClusterInitializer struct {
	ytc                 yt.Client
	l                   *logzap.Logger
	config              ClusterInitializerConfig
	familyToInitializer map[string]strawberry.ClusterInitializer
}

func NewClusterInitializer(config *ClusterInitializerConfig, familyToInitializerFactory map[string]strawberry.ClusterInitializerFactory) (initializer ClusterInitializer) {
	l := newLogger("init_cluster", false /*stderr*/)
	initializer.l = l
	initializer.config = *config

	config.Token = getStrawberryToken(config.Token)

	var err error
	initializer.ytc, err = ythttp.NewClient(&yt.Config{
		Token:  config.Token,
		Proxy:  initializer.config.Proxy,
		Logger: l.WithName("yt").(log.Structured),
	})
	if err != nil {
		panic(err)
	}
	initializer.familyToInitializer = make(map[string]strawberry.ClusterInitializer)
	for family, initializerFactory := range familyToInitializerFactory {
		familyRoot := config.StrawberryRoot.Child(family)
		initializer.familyToInitializer[family] = initializerFactory(l, initializer.ytc, familyRoot)
	}
	return
}

func (initializer *ClusterInitializer) checkNetworkProject(ctx context.Context) error {
	if initializer.config.DefaultNetworkProject == "" {
		return nil
	}
	path := ypath.Path("//sys/network_projects").Child(initializer.config.DefaultNetworkProject)
	exists, err := initializer.ytc.NodeExists(ctx, path, nil)
	if err != nil {
		return err
	}
	if !exists {
		return yterrors.Err(fmt.Sprintf("network project %q does not exist", initializer.config.DefaultNetworkProject))
	}
	return nil
}

func (initializer *ClusterInitializer) setUpRobotPermissions(ctx context.Context) error {
	if initializer.config.RobotUsername == "" {
		return nil
	}
	userPath := ypath.Path("//sys/users").Child(initializer.config.RobotUsername)
	ok, err := initializer.ytc.NodeExists(ctx, userPath, nil)
	if err != nil {
		return err
	}
	if !ok {
		return yterrors.Err(fmt.Sprintf("user %v does not exist", initializer.config.RobotUsername))
	}

	commonPermissions := []yt.Permission{yt.PermissionRead, yt.PermissionWrite}
	pathToPermissions := map[ypath.Path][]yt.Permission{
		initializer.config.StrawberryRoot:                 commonPermissions,
		ypath.Path("//sys/schemas/access_control_object"): {yt.PermissionCreate},
	}
	if project := initializer.config.DefaultNetworkProject; project != "" {
		pathToPermissions[ypath.Path("//sys/network_projects").Child(project)] = []yt.Permission{yt.PermissionUse}
	}
	for _, family := range initializer.config.Families {
		pathToPermissions[initializer.config.StrawberryRoot.Child(family)] = []yt.Permission{
			yt.PermissionRead, yt.PermissionWrite, yt.PermissionRemove, yt.PermissionAdminister,
		}
	}
	for _, strawberryInitializer := range initializer.familyToInitializer {
		namespacePath := ypath.Path("//sys/access_control_object_namespaces").Child(strawberryInitializer.ACONamespace())
		pathToPermissions[namespacePath] = append(pathToPermissions[namespacePath], yt.PermissionRead, yt.PermissionWrite, yt.PermissionRemove)
	}

	for path, permissions := range pathToPermissions {
		if err := strawberry.GrantMissingPermissions(
			ctx, initializer.l, initializer.ytc, initializer.config.RobotUsername, path, permissions...,
		); err != nil {
			return err
		}
	}

	return nil
}

func (initializer *ClusterInitializer) createRootsIfNotExists(ctx context.Context) error {
	root := initializer.config.StrawberryRoot
	_, err := initializer.ytc.CreateNode(ctx, root, yt.NodeMap, &yt.CreateNodeOptions{
		Recursive:      true,
		IgnoreExisting: true,
	})
	if err != nil {
		return err
	}
	for _, family := range initializer.config.Families {
		_, err := initializer.ytc.CreateNode(ctx, root.Child(family), yt.NodeMap, &yt.CreateNodeOptions{
			IgnoreExisting: true,
			Attributes: map[string]any{
				"inherit_acl": false,
			},
		})
		if err != nil {
			return err
		}
	}

	return nil
}

func (initializer *ClusterInitializer) createACONamespaceIfNotExists(ctx context.Context) error {
	for _, strawberryInitializer := range initializer.familyToInitializer {
		_, err := initializer.ytc.CreateObject(ctx, yt.NodeAccessControlObjectNamespace, &yt.CreateObjectOptions{
			Attributes: map[string]any{
				"name": strawberryInitializer.ACONamespace(),
			},
			IgnoreExisting: true,
		})
		if err != nil {
			return err
		}
	}
	return nil
}

func (initializer *ClusterInitializer) InitCluster() error {
	// Flush asynchronous logs before the command exits, including on errors.
	defer initializer.l.L.Sync()

	ctx := context.Background()
	if err := initializer.checkNetworkProject(ctx); err != nil {
		return err
	}
	if err := initializer.createRootsIfNotExists(ctx); err != nil {
		return err
	}
	if err := initializer.createACONamespaceIfNotExists(ctx); err != nil {
		return err
	}
	for _, strawberryInitializer := range initializer.familyToInitializer {
		if err := strawberryInitializer.InitializeCluster(initializer.config.RobotUsername); err != nil {
			return err
		}
	}
	if err := initializer.setUpRobotPermissions(ctx); err != nil {
		return err
	}
	return nil
}
