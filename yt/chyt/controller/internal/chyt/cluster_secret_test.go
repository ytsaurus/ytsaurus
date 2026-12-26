package chyt

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"sync/atomic"
	"testing"
	"time"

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
	nodes           map[ypath.YPath]any
	operation       *yt.OperationStatus
	login           string
	operationErrors map[yt.OperationID]error
	listErrors      map[ypath.YPath]error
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
		var id yt.NodeID
		_ = c.GetNode(context.Background(), ypath.Path(fmt.Sprint(path)).Attr("id"), &id, nil)
		return id, nil
	}
	id := yt.NodeID(guid.New())
	c.nodes[path] = nil
	c.nodes[ypath.Path(fmt.Sprint(path)).Attr("id")] = id
	if opts != nil {
		for key, value := range opts.Attributes {
			c.nodes[ypath.Path(fmt.Sprint(path)).Attr(key)] = value
		}
	}
	return id, nil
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

func (tx *clusterSecretTransaction) GetNode(ctx context.Context, path ypath.YPath, dst any, opts *yt.GetNodeOptions) error {
	return tx.shadow.GetNode(ctx, path, dst, opts)
}

func (tx *clusterSecretTransaction) LockNode(context.Context, ypath.YPath, yt.LockMode, *yt.LockNodeOptions) (yt.LockResult, error) {
	return yt.LockResult{}, nil
}

func (tx *clusterSecretTransaction) RemoveNode(ctx context.Context, path ypath.YPath, opts *yt.RemoveNodeOptions) error {
	return tx.shadow.RemoveNode(ctx, path, opts)
}

func (tx *clusterSecretTransaction) Commit() error {
	tx.parent.nodes = tx.shadow.nodes
	return nil
}

func (tx *clusterSecretTransaction) Abort() error { return nil }

func (c *clusterSecretClient) GetNode(_ context.Context, path ypath.YPath, dst any, _ *yt.GetNodeOptions) error {
	path = ypath.Path(strings.ReplaceAll(fmt.Sprint(path), "&/", "/"))
	value, ok := c.nodes[path]
	if !ok {
		return yterrors.Err(yterrors.CodeResolveError, "node not found")
	}
	raw, err := yson.Marshal(value)
	if err != nil {
		return err
	}
	return yson.Unmarshal(raw, dst)
}

func (c *clusterSecretClient) SetNode(_ context.Context, path ypath.YPath, value any, _ *yt.SetNodeOptions) error {
	c.nodes[path] = value
	if bindings, ok := value.(map[string]clusterSecretRootBinding); ok {
		for key := range c.nodes {
			if strings.HasPrefix(fmt.Sprint(key), fmt.Sprint(path)+"/") {
				delete(c.nodes, key)
			}
		}
		for key, binding := range bindings {
			c.nodes[ypath.Path(fmt.Sprint(path)).Child(key)] = binding
		}
	}
	return nil
}

func (c *clusterSecretClient) RemoveNode(_ context.Context, path ypath.YPath, _ *yt.RemoveNodeOptions) error {
	path = ypath.Path(strings.TrimSuffix(fmt.Sprint(path), "&"))
	for key := range c.nodes {
		if key == path || strings.HasPrefix(fmt.Sprint(key), fmt.Sprint(path)+"/") {
			delete(c.nodes, key)
		}
	}
	return nil
}

func (c *clusterSecretClient) NodeExists(_ context.Context, path ypath.YPath, _ *yt.NodeExistsOptions) (bool, error) {
	_, ok := c.nodes[path]
	return ok, nil
}

func (c *clusterSecretClient) ListNode(_ context.Context, path ypath.YPath, dst any, _ *yt.ListNodeOptions) error {
	if err := c.listErrors[path]; err != nil {
		return err
	}
	var names []string
	prefix := fmt.Sprint(path) + "/"
	for key := range c.nodes {
		name, ok := strings.CutPrefix(fmt.Sprint(key), prefix)
		if ok && !strings.Contains(name, "/") {
			names = append(names, name)
		}
	}
	sort.Strings(names)
	raw, err := yson.Marshal(names)
	if err != nil {
		return err
	}
	return yson.Unmarshal(raw, dst)
}

func (c *clusterSecretClient) GetOperation(_ context.Context, id yt.OperationID, _ *yt.GetOperationOptions) (*yt.OperationStatus, error) {
	return c.operation, c.operationErrors[id]
}

func TestClusterSecretSurvivesStartRetries(t *testing.T) {
	ctx := context.Background()
	path := ypath.Path("//tmp/clique")
	client := &clusterSecretClient{nodes: map[ypath.YPath]any{
		path.Attr("id"): yt.NodeID(guid.New()),
	}}
	controller := &Controller{ytc: client, root: "//tmp", l: &nop.Logger{}}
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
	client.nodes[cliquePath.Attr("id")] = yt.NodeID(guid.New())
	controller := &Controller{ytc: client, root: "//tmp", l: &nop.Logger{}}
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

func trustClusterSecretTestRoot(c *clusterSecretClient, familyRoot, cliquePath ypath.Path) {
	cliqueID, secretID := yt.NodeID(guid.New()), yt.NodeID(guid.New())
	c.nodes[cliquePath.Attr("id")] = cliqueID
	c.nodes[ypath.Path("#"+cliqueID.String())] = nil
	c.nodes[clusterSecretsPath(cliquePath).Attr("id")] = secretID
	path := familyRoot.Attr(clusterSecretRootsAttribute)
	var bindings map[string]clusterSecretRootBinding
	if value, ok := c.nodes[path]; ok {
		bindings = value.(map[string]clusterSecretRootBinding)
	} else {
		bindings = map[string]clusterSecretRootBinding{}
	}
	bindings[cliqueID.String()] = clusterSecretRootBinding{CliqueID: cliqueID, SecretsID: secretID}
	_ = c.SetNode(context.Background(), path, bindings, nil)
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
			path.Child("operations"):          nil,
			operationPath:                     "operation-secret",
			orphanPath:                        "orphan-secret",
			livePath:                          "live-secret",
			ypath.Path("#" + liveOwner):       nil,
			root.Child("without_credentials"): nil,
		},
		operation: &yt.OperationStatus{State: yt.StateCompleted},
	}
	controller := &Controller{ytc: client, root: root, l: &nop.Logger{}}
	trustClusterSecretTestRoot(client, root, root.Child("clique"))
	require.NoError(t, controller.cleanupClusterSecrets(ctx))
	require.NotContains(t, client.nodes, operationPath)
	require.Contains(t, client.nodes, orphanPath)
	require.Contains(t, client.nodes, livePath)
}

func TestObsoleteClusterSecretBindingsAreRemoved(t *testing.T) {
	root := ypath.Path("//tmp")
	clique := root.Child("clique")
	client := &clusterSecretClient{nodes: map[ypath.YPath]any{clique: nil}}
	trustClusterSecretTestRoot(client, root, clique)
	path := root.Attr(clusterSecretRootsAttribute)
	bindings := client.nodes[path].(map[string]clusterSecretRootBinding)
	staleID := yt.NodeID(guid.New())
	bindings[staleID.String()] = clusterSecretRootBinding{CliqueID: staleID, SecretsID: yt.NodeID(guid.New())}
	require.NoError(t, client.SetNode(context.Background(), path, bindings, nil))
	controller := &Controller{ytc: client, root: root, l: &nop.Logger{}}
	require.NoError(t, controller.cleanupClusterSecretBindings(context.Background()))
	require.Len(t, client.nodes[path], 1)
	require.NotContains(t, client.nodes[path], staleID.String())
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
	client.nodes[cliquePath.Attr("id")] = yt.NodeID(guid.New())
	controller := &Controller{ytc: client, root: "//tmp", l: &nop.Logger{}}
	require.NoError(t, controller.ensureClusterSecrets(context.Background(), cliquePath))
	require.Equal(t, false, client.nodes[path.Attr("inherit_acl")])
	acl := client.nodes[path.Attr("acl")].([]yt.ACE)
	require.Len(t, acl, 2)
	require.Contains(t, acl[0].Subjects, "controller")
	require.Equal(t, []string{CHYTHTTPProxyUser}, acl[1].Subjects)
	require.Equal(t, []yt.Permission{yt.PermissionRead}, acl[1].Permissions)
	client.login = CHYTHTTPProxyUser
	delete(client.nodes, path.Attr("id"))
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
	controller := &Controller{ytc: client, root: "//tmp", l: &nop.Logger{}}
	id := yt.OperationID(guid.New())
	first := ypath.Path("//tmp/first")
	second := ypath.Path("//tmp/second")
	client.nodes[first.Attr("id")] = yt.NodeID(guid.New())
	client.nodes[second.Attr("id")] = yt.NodeID(guid.New())
	require.NoError(t, controller.reconcileClusterSecret(ctx, first, id, yt.StateRunning))
	require.NoError(t, controller.reconcileClusterSecret(ctx, second, id, yt.StateRunning))
	firstPath := clusterSecretsPath(first).JoinChild("operations", id.String())
	secondPath := clusterSecretsPath(second).JoinChild("operations", id.String())
	require.NotEqual(t, client.nodes[firstPath], client.nodes[secondPath])
	require.NoError(t, controller.reconcileClusterSecret(ctx, first, id, yt.StateCompleted))
	require.NotContains(t, client.nodes, firstPath)
	require.Contains(t, client.nodes, secondPath)
}

func TestUntrustedClusterSecretsAreReplaced(t *testing.T) {
	ctx := context.Background()
	path := ypath.Path("//tmp/clique")
	id := yt.NodeID(guid.New())
	registry := clusterSecretsPath(path)
	forged := strings.Repeat("a", 64)
	client := &clusterSecretClient{nodes: map[ypath.YPath]any{
		path.Attr("id"):     id,
		registry:            nil,
		registry.Attr("id"): yt.NodeID(guid.New()),
		registry.JoinChild("pending", id.String()+"-1"): forged,
	}}
	controller := &Controller{ytc: client, root: "//tmp", l: &nop.Logger{}}
	oplet := strawberry.NewOplet(strawberry.OpletOptions{
		Alias: "clique", Controller: controller, Logger: &nop.Logger{},
		AgentInfo: strawberry.AgentInfo{StrawberryRoot: "//tmp"},
	})
	secret, err := controller.prepareClusterSecret(ctx, oplet)
	require.NoError(t, err)
	require.NotEqual(t, forged, secret)
	// Replacing a bound tree with a copy (same ACL/owner, different node ID)
	// must not make its forged pending value trusted either.
	client.nodes[registry.Attr("id")] = yt.NodeID(guid.New())
	client.nodes[registry.JoinChild("pending", id.String()+"-1")] = forged
	secret, err = controller.prepareClusterSecret(ctx, oplet)
	require.NoError(t, err)
	require.NotEqual(t, forged, secret)
}

func TestClusterSecretCleanupContinuesAfterErrors(t *testing.T) {
	ctx := context.Background()
	root := ypath.Path("//tmp")
	bad := clusterSecretsPath(root.Child("a_bad")).Child("operations")
	good := clusterSecretsPath(root.Child("z_good")).Child("operations")
	failedID := yt.OperationID(guid.New())
	finishedID := yt.OperationID(guid.New())
	client := &clusterSecretClient{
		nodes: map[ypath.YPath]any{
			root.Child("a_bad"): nil, root.Child("z_good"): nil,
			bad: nil, good: nil,
			good.Child("invalid-id"):        "unused",
			good.Child(failedID.String()):   "unused",
			good.Child(finishedID.String()): "unused",
		},
		listErrors:      map[ypath.YPath]error{bad: fmt.Errorf("unavailable clique")},
		operationErrors: map[yt.OperationID]error{failedID: fmt.Errorf("unavailable operation")},
		operation:       &yt.OperationStatus{State: yt.StateCompleted},
	}
	controller := &Controller{ytc: client, root: root, l: &nop.Logger{}}
	trustClusterSecretTestRoot(client, root, root.Child("a_bad"))
	trustClusterSecretTestRoot(client, root, root.Child("z_good"))
	require.NoError(t, controller.cleanupClusterSecrets(ctx))
	require.NotContains(t, client.nodes, good.Child(finishedID.String()))
	require.Contains(t, client.nodes, good.Child(failedID.String()))
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	require.ErrorIs(t, controller.cleanupClusterSecrets(cancelled), context.Canceled)
}

type blockedClusterSecretCleanupClient struct {
	yt.Client
	started chan context.Context
	release chan struct{}
	calls   atomic.Int32
}

func (c *blockedClusterSecretCleanupClient) ListNode(ctx context.Context, _ ypath.YPath, _ any, _ *yt.ListNodeOptions) error {
	c.calls.Add(1)
	c.started <- ctx
	select {
	case <-c.release:
	case <-ctx.Done():
	}
	return context.Canceled
}

func TestClusterSecretCleanupDoesNotBlock(t *testing.T) {
	client := &blockedClusterSecretCleanupClient{started: make(chan context.Context, 1), release: make(chan struct{})}
	controller := &Controller{ytc: client, root: "//tmp", l: &nop.Logger{}}
	controller.scheduleClusterSecretCleanup()
	var ctx context.Context
	select {
	case ctx = <-client.started:
	case <-time.After(5 * time.Second):
		t.Fatal("cleanup did not start asynchronously")
	}
	deadline, ok := ctx.Deadline()
	require.True(t, ok)
	require.LessOrEqual(t, time.Until(deadline), clusterSecretCleanupTimeout)
	// Even when the period expires, an unfinished pass must not overlap.
	controller.lastClusterSecretCleanup = time.Time{}
	controller.scheduleClusterSecretCleanup()
	require.EqualValues(t, 1, client.calls.Load())
	close(client.release)
	require.Eventually(t, func() bool { return !controller.clusterSecretCleanupRunning.Load() }, 5*time.Second, time.Millisecond)
}

func TestCleanupIgnoresUntrustedTree(t *testing.T) {
	root := ypath.Path("//tmp")
	clique := root.Child("clique")
	id := yt.OperationID(guid.New())
	path := clusterSecretsPath(clique).JoinChild("operations", id.String())
	client := &clusterSecretClient{nodes: map[ypath.YPath]any{
		clique: nil, clique.Attr("id"): yt.NodeID(guid.New()),
		clusterSecretsPath(clique).Child("operations"): nil, path: "untrusted",
	}, operation: &yt.OperationStatus{State: yt.StateCompleted}}
	controller := &Controller{ytc: client, root: root, l: &nop.Logger{}}
	require.NoError(t, controller.cleanupClusterSecrets(context.Background()))
	require.Contains(t, client.nodes, path)
}
