package chyt

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"go.ytsaurus.tech/library/go/core/log/nop"

	"go.ytsaurus.tech/yt/chyt/controller/internal/strawberry"
	"go.ytsaurus.tech/yt/go/guid"
	"go.ytsaurus.tech/yt/go/ypath"
	"go.ytsaurus.tech/yt/go/yson"
	"go.ytsaurus.tech/yt/go/yt"
	"go.ytsaurus.tech/yt/go/yterrors"
)

type clusterSecretClient struct {
	yt.Client
	nodes     map[ypath.YPath]any
	operation *yt.OperationStatus
	login     string
}

func (c *clusterSecretClient) WhoAmI(_ context.Context, _ *yt.WhoAmIOptions) (*yt.WhoAmIResult, error) {
	login := c.login
	if login == "" {
		login = "controller"
	}
	return &yt.WhoAmIResult{Login: login}, nil
}

func (c *clusterSecretClient) CreateNode(_ context.Context, path ypath.YPath, _ yt.NodeType, opts *yt.CreateNodeOptions) (yt.NodeID, error) {
	// The SDK exposes CreateNode attributes in debug logs.
	if opts != nil {
		if _, unsafe := opts.Attributes["value"]; unsafe {
			return yt.NodeID{}, fmt.Errorf("secret values must not be sent in logged attributes")
		}
	}
	if _, exists := c.nodes[path]; exists {
		if opts == nil || !opts.IgnoreExisting {
			return yt.NodeID{}, yterrors.Err(yterrors.CodeAlreadyExists, "already exists")
		}
	} else {
		c.nodes[path] = nil
	}
	return yt.NodeID(guid.New()), nil
}

type clusterSecretTransaction struct {
	yt.Tx
	parent *clusterSecretClient
	shadow *clusterSecretClient
}

func (c *clusterSecretClient) BeginTx(_ context.Context, _ *yt.StartTxOptions) (yt.Tx, error) {
	nodes := make(map[ypath.YPath]any, len(c.nodes))
	for k, v := range c.nodes {
		nodes[k] = v
	}
	return &clusterSecretTransaction{parent: c, shadow: &clusterSecretClient{nodes: nodes}}, nil
}

func (tx *clusterSecretTransaction) CreateNode(ctx context.Context, path ypath.YPath, typ yt.NodeType, opts *yt.CreateNodeOptions) (yt.NodeID, error) {
	return tx.shadow.CreateNode(ctx, path, typ, opts)
}

func (tx *clusterSecretTransaction) SetNode(ctx context.Context, path ypath.YPath, value any, opts *yt.SetNodeOptions) error {
	return tx.shadow.SetNode(ctx, path, value, opts)
}

func (tx *clusterSecretTransaction) Commit() error {
	tx.parent.nodes = tx.shadow.nodes
	return nil
}

func (tx *clusterSecretTransaction) Abort() error { return nil }

func (c *clusterSecretClient) GetNode(_ context.Context, path ypath.YPath, dst any, _ *yt.GetNodeOptions) error {
	value, ok := c.nodes[path]
	if !ok {
		return fmt.Errorf("node not found")
	}
	raw, err := yson.Marshal(value)
	if err != nil {
		return err
	}
	return yson.Unmarshal(raw, dst)
}

func (c *clusterSecretClient) SetNode(_ context.Context, path ypath.YPath, value any, _ *yt.SetNodeOptions) error {
	c.nodes[path] = value
	return nil
}

func (c *clusterSecretClient) RemoveNode(_ context.Context, path ypath.YPath, _ *yt.RemoveNodeOptions) error {
	delete(c.nodes, path)
	return nil
}

func (c *clusterSecretClient) NodeExists(_ context.Context, path ypath.YPath, _ *yt.NodeExistsOptions) (bool, error) {
	_, ok := c.nodes[path]
	return ok, nil
}

func (c *clusterSecretClient) ListNode(_ context.Context, path ypath.YPath, dst any, _ *yt.ListNodeOptions) error {
	var names []string
	prefix := fmt.Sprint(path) + "/"
	for key := range c.nodes {
		name, ok := strings.CutPrefix(fmt.Sprint(key), prefix)
		if ok && !strings.Contains(name, "/") {
			names = append(names, name)
		}
	}
	raw, err := yson.Marshal(names)
	if err != nil {
		return err
	}
	return yson.Unmarshal(raw, dst)
}

func (c *clusterSecretClient) GetOperation(_ context.Context, _ yt.OperationID, _ *yt.GetOperationOptions) (*yt.OperationStatus, error) {
	return c.operation, nil
}

func TestClusterSecretSurvivesStartRetries(t *testing.T) {
	ctx := context.Background()
	path := ypath.Path("//tmp/clique")
	client := &clusterSecretClient{nodes: map[ypath.YPath]any{
		path.Attr("id"): yt.NodeID(guid.New()),
	}}
	controller := &Controller{ytc: client, root: "//tmp"}
	oplet := strawberry.NewOplet(strawberry.OpletOptions{Alias: "clique", Controller: controller, Logger: &nop.Logger{}, AgentInfo: strawberry.AgentInfo{StrawberryRoot: "//tmp"}})
	client.nodes[oplet.CypressNode().Attr("id")] = yt.NodeID(guid.New())
	first, err := controller.prepareClusterSecret(ctx, oplet)
	require.NoError(t, err)
	require.Len(t, first, 64)
	again, err := controller.prepareClusterSecret(ctx, oplet)
	require.NoError(t, err)
	require.Equal(t, first, again)

	operationID := yt.OperationID(guid.New())
	oplet.SetSecret("CHYT_CLUSTER_SECRET", first)
	require.NoError(t, controller.OnOperationStarted(ctx, oplet, operationID))
	operationPath := clusterSecretsPath(path).Child("operations").Child(operationID.String())
	require.Equal(t, first, client.nodes[operationPath])

	// Crash after publication but before Strawberry state is flushed: a retry
	// must not overwrite credentials belonging to the adopted operation.
	retry, err := controller.prepareClusterSecret(ctx, oplet)
	require.NoError(t, err)
	require.NotEqual(t, first, retry)
	oplet.SetSecret("CHYT_CLUSTER_SECRET", retry)
	require.NoError(t, controller.OnOperationStarted(ctx, oplet, operationID))
	require.Equal(t, first, client.nodes[operationPath])

	nextID := yt.OperationID(guid.New())
	next, err := controller.prepareClusterSecret(ctx, oplet)
	require.NoError(t, err)
	oplet.SetSecret("CHYT_CLUSTER_SECRET", next)
	require.NoError(t, controller.OnOperationStarted(ctx, oplet, nextID))
	require.NotEqual(t, client.nodes[operationPath],
		client.nodes[clusterSecretsPath(path).Child("operations").Child(nextID.String())])
}

func TestLegacyOperationClusterSecret(t *testing.T) {
	ctx := context.Background()
	cliquePath := ypath.Path("//tmp/clique")
	id := yt.OperationID(guid.New())
	client := &clusterSecretClient{
		nodes: map[ypath.YPath]any{},
		operation: &yt.OperationStatus{RuntimeParameters: yt.OperationRuntimeParameters{
			Annotations: map[string]any{},
		}},
	}
	controller := &Controller{ytc: client}
	require.NoError(t, controller.reconcileClusterSecret(ctx, cliquePath, id, yt.StateRunning))
	path := clusterSecretsPath(cliquePath).Child("operations").Child(id.String())
	secret := client.nodes[path]
	require.Len(t, secret, 64)
	require.NoError(t, controller.reconcileClusterSecret(ctx, cliquePath, id, yt.StateRunning))
	require.Equal(t, secret, client.nodes[path])

	// Legacy provisioning must not conceal a lost protected operation's key.
	delete(client.nodes, path)
	client.operation.RuntimeParameters.Annotations["chyt_cluster_secret_required"] = true
	require.ErrorContains(t, controller.reconcileClusterSecret(ctx, cliquePath, id, yt.StateRunning), "credentials are missing")
	require.NotContains(t, client.nodes, path)

	client.nodes[path] = secret
	require.NoError(t, controller.reconcileClusterSecret(ctx, cliquePath, id, yt.StateCompleted))
	require.NotContains(t, client.nodes, path)
}

func TestObsoleteClusterSecretsAreRemoved(t *testing.T) {
	ctx := context.Background()
	id := yt.OperationID(guid.New())
	removedOwner := guid.New().String()
	liveOwner := guid.New().String()
	root := ypath.Path("//tmp")
	cliquePath := root.Child("clique")
	path := clusterSecretsPath(cliquePath)
	operationPath := path.Child("operations").Child(id.String())
	orphanPath := path.Child("pending").Child(removedOwner + "-1")
	livePath := path.Child("pending").Child(liveOwner + "-1")
	client := &clusterSecretClient{
		nodes: map[ypath.YPath]any{
			cliquePath:                        nil,
			path:                              nil,
			operationPath:                     "operation-secret",
			orphanPath:                        "orphan-secret",
			livePath:                          "live-secret",
			ypath.Path("#" + liveOwner):       nil,
			root.Child("without_credentials"): nil,
		},
		operation: &yt.OperationStatus{State: yt.StateCompleted},
	}
	controller := &Controller{ytc: client, root: root}
	require.NoError(t, controller.cleanupClusterSecrets(ctx))
	require.NotContains(t, client.nodes, operationPath)
	require.NotContains(t, client.nodes, orphanPath)
	require.Contains(t, client.nodes, livePath)
}

func TestClusterSecretRegistryPermissions(t *testing.T) {
	cliquePath := ypath.Path("//tmp/clique")
	path := clusterSecretsPath(cliquePath)
	client := &clusterSecretClient{nodes: map[ypath.YPath]any{
		path:                     nil,
		path.Attr("inherit_acl"): true,
		path.Attr("acl"): []yt.ACE{
			{Action: yt.ActionAllow, Subjects: []string{"users"}, Permissions: []yt.Permission{yt.PermissionRead}},
		},
	}}
	controller := &Controller{ytc: client}
	require.NoError(t, controller.ensureClusterSecrets(context.Background(), cliquePath))
	require.Equal(t, false, client.nodes[path.Attr("inherit_acl")])
	acl := client.nodes[path.Attr("acl")].([]yt.ACE)
	require.Len(t, acl, 2)
	require.Contains(t, acl[0].Subjects, "controller")
	require.Equal(t, []string{CHYTHTTPProxyUser}, acl[1].Subjects)
	require.Equal(t, []yt.Permission{yt.PermissionRead}, acl[1].Permissions)
	client.login = CHYTHTTPProxyUser
	require.ErrorContains(t, controller.ensureClusterSecrets(context.Background(), cliquePath), "different service identities")
}

func TestClusterSecretsAreScopedToClique(t *testing.T) {
	ctx := context.Background()
	client := &clusterSecretClient{
		nodes: map[ypath.YPath]any{},
		operation: &yt.OperationStatus{RuntimeParameters: yt.OperationRuntimeParameters{
			Annotations: map[string]any{},
		}},
	}
	controller := &Controller{ytc: client}
	id := yt.OperationID(guid.New())
	first := ypath.Path("//tmp/first")
	second := ypath.Path("//tmp/second")
	require.NoError(t, controller.reconcileClusterSecret(ctx, first, id, yt.StateRunning))
	require.NoError(t, controller.reconcileClusterSecret(ctx, second, id, yt.StateRunning))
	firstPath := clusterSecretsPath(first).JoinChild("operations", id.String())
	secondPath := clusterSecretsPath(second).JoinChild("operations", id.String())
	require.NotEqual(t, client.nodes[firstPath], client.nodes[secondPath])
	require.NoError(t, controller.reconcileClusterSecret(ctx, first, id, yt.StateCompleted))
	require.NotContains(t, client.nodes, firstPath)
	require.Contains(t, client.nodes, secondPath)
}
