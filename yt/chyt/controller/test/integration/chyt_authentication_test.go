package integration

import (
	"context"
	"errors"
	"io"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"go.ytsaurus.tech/library/go/ptr"
	"go.ytsaurus.tech/yt/chyt/controller/internal/chyt"
	"go.ytsaurus.tech/yt/chyt/controller/internal/strawberry"
	"go.ytsaurus.tech/yt/chyt/controller/test/helpers"
	"go.ytsaurus.tech/yt/go/guid"
	"go.ytsaurus.tech/yt/go/ypath"
	"go.ytsaurus.tech/yt/go/yson"
	"go.ytsaurus.tech/yt/go/yt"
	"go.ytsaurus.tech/yt/go/yt/ythttp"
)

// Exercise the real Strawberry start/publication path without requiring a CHYT
// binary: the scheduler runs a small idle job with the prepared secure vault.
type chytIdleOperationClient struct {
	yt.Client
	spec        map[string]any
	operationID yt.OperationID
}

func (c *chytIdleOperationClient) StartOperation(ctx context.Context, typ yt.OperationType, raw any, opts *yt.StartOperationOptions) (yt.OperationID, error) {
	c.spec = raw.(map[string]any)
	c.spec["tasks"] = map[string]any{
		"idle": map[string]any{"command": "sleep 3600", "job_count": 1, "cpu_limit": 0.1, "memory_limit": 128 * 1024 * 1024},
	}
	id, err := c.Client.StartOperation(ctx, typ, c.spec, opts)
	c.operationID = id
	return id, err
}

type chytCredentialReadFailureClient struct {
	yt.Client
	path ypath.YPath
	err  error
}

func (c *chytCredentialReadFailureClient) NodeExists(ctx context.Context, path ypath.YPath, opts *yt.NodeExistsOptions) (bool, error) {
	if path == c.path {
		return false, c.err
	}
	return c.Client.NodeExists(ctx, path, opts)
}

func TestCHYTClusterSecretPublication(t *testing.T) {
	env := helpers.PrepareEnv(t, "chyt")
	initializer := chyt.NewClusterInitializer(env.L.Logger(), env.YT, env.StrawberryRoot)
	require.NoError(t, initializer.InitializeCluster(""))
	alias := helpers.GenerateAlias()
	root := env.StrawberryRoot.Child(alias)
	_, err := env.YT.CreateNode(env.Ctx, root, yt.NodeMap, nil)
	require.NoError(t, err)
	_, err = env.YT.CreateObject(env.Ctx, yt.NodeAccessControlObject, &yt.CreateObjectOptions{
		Attributes: map[string]any{"name": alias, "namespace": "chyt"},
	})
	require.NoError(t, err)
	_, err = env.YT.CreateNode(env.Ctx, root.Child("speclet"), yt.NodeDocument, &yt.CreateNodeOptions{
		Attributes: map[string]any{"value": map[string]any{
			"family": "chyt", "stage": "test", "active": true, "pool": "chyt",
			"instance_count": 1, "enable_runtime_data": false,
		}},
	})
	require.NoError(t, err)
	_, err = env.YT.CreateNode(env.Ctx, root.Child("secrets"), yt.NodeDocument, &yt.CreateNodeOptions{
		Attributes: map[string]any{"value": map[string]any{"CHYT_CLUSTER_SECRET": "user-supplied"}},
	})
	require.NoError(t, err)
	// Broad rights on the clique must not expose or allow replacing service keys.
	manager := "manager-" + alias
	_, err = env.YT.CreateObject(env.Ctx, yt.NodeUser, &yt.CreateObjectOptions{
		Attributes: map[string]any{"name": manager},
	})
	require.NoError(t, err)
	t.Cleanup(func() {
		_ = env.YT.RemoveNode(context.Background(), ypath.Path("//sys/users").Child(manager), &yt.RemoveNodeOptions{Force: true})
	})
	require.NoError(t, env.YT.SetNode(env.Ctx, root.Attr("acl"), []yt.ACE{{
		Action: yt.ActionAllow, Subjects: []string{manager},
		Permissions: []yt.Permission{yt.PermissionRead, yt.PermissionWrite, yt.PermissionRemove, yt.PermissionAdminister},
	}}, nil))
	managerClient, err := ythttp.NewTestClient(t, &yt.Config{ImpersonationUser: manager})
	require.NoError(t, err)
	t.Cleanup(managerClient.Stop)
	// The family root is controller-managed, even though managers may change
	// individual clique nodes. Its binding metadata must not be writable by them.
	require.NoError(t, env.YT.SetNode(env.Ctx, env.StrawberryRoot.Attr("inherit_acl"), false, nil))
	require.NoError(t, env.YT.SetNode(env.Ctx, env.StrawberryRoot.Attr("acl"), []yt.ACE{{
		Action: yt.ActionAllow, Subjects: []string{"users"}, Permissions: []yt.Permission{yt.PermissionRead},
	}}, nil))
	require.Error(t, managerClient.SetNode(env.Ctx, env.StrawberryRoot.Attr("chyt_cluster_secret_roots"), map[string]any{}, nil))

	// Even service-owned, apparently well-formed nodes are not proof that the
	// controller initialized this subtree: users may have had write access.
	unsafeACL := []yt.ACE{{Action: yt.ActionAllow, Subjects: []string{manager, "root"},
		Permissions: []yt.Permission{yt.PermissionRead, yt.PermissionWrite, yt.PermissionRemove, yt.PermissionAdminister}}}
	privateRoot := root.Child("cluster_secrets")
	var oldRootID yt.NodeID
	for _, path := range []ypath.Path{privateRoot, privateRoot.Child("pending"), privateRoot.Child("operations")} {
		id, err := env.YT.CreateNode(env.Ctx, path, yt.NodeMap, &yt.CreateNodeOptions{
			Attributes: map[string]any{"inherit_acl": false, "acl": unsafeACL},
		})
		require.NoError(t, err)
		if path == privateRoot {
			oldRootID = id
		}
	}
	var cliqueID yt.NodeID
	require.NoError(t, env.YT.GetNode(env.Ctx, root.Attr("id"), &cliqueID, nil))
	forged := strings.Repeat("a", 64)
	_, err = managerClient.CreateNode(env.Ctx, privateRoot.JoinChild("pending", cliqueID.String()+"-1"), yt.NodeDocument, &yt.CreateNodeOptions{
		Attributes: map[string]any{"value": forged, "inherit_acl": false, "acl": unsafeACL},
	})
	require.NoError(t, err)
	forgedOperationPath := privateRoot.JoinChild("operations", guid.New().String())
	_, err = managerClient.CreateNode(env.Ctx, forgedOperationPath, yt.NodeDocument, &yt.CreateNodeOptions{
		Attributes: map[string]any{"value": forged, "inherit_acl": false, "acl": unsafeACL},
	})
	require.NoError(t, err)

	rawConfig, err := yson.Marshal(chyt.Config{LocalBinariesDir: ptr.String(t.TempDir())})
	require.NoError(t, err)
	controller := chyt.NewController(env.L.Logger(), env.YT, env.StrawberryRoot, "testing", rawConfig)
	_, err = controller.UpdateState()
	require.NoError(t, err)
	client := &chytIdleOperationClient{Client: env.YT}
	t.Cleanup(func() {
		if client.operationID != yt.NullOperationID {
			_ = env.YT.AbortOperation(context.Background(), client.operationID, nil)
			_ = env.YT.RemoveNode(context.Background(),
				root.JoinChild("cluster_secrets", "operations", client.operationID.String()),
				&yt.RemoveNodeOptions{Force: true})
		}
	})
	oplet := strawberry.NewOplet(strawberry.OpletOptions{
		AgentInfo: strawberry.AgentInfo{StrawberryRoot: env.StrawberryRoot, Family: "chyt", Stage: "test"},
		Alias:     alias, Controller: controller, Logger: env.L.Logger(), SystemClient: client,
	})
	require.NoError(t, oplet.EnsureUpdatedFromCypress(env.Ctx))
	require.NoError(t, oplet.EnsureOperationInValidState(env.Ctx))
	secret := client.spec["secure_vault"].(map[string]any)["CHYT_CLUSTER_SECRET"].(string)
	require.Len(t, secret, 64)
	require.NotEqual(t, "user-supplied", secret)
	require.NotEqual(t, forged, secret)
	var newRootID yt.NodeID
	require.NoError(t, env.YT.GetNode(env.Ctx, privateRoot.Attr("id"), &newRootID, nil))
	require.NotEqual(t, oldRootID, newRootID)
	forgedExists, err := env.YT.NodeExists(env.Ctx, forgedOperationPath, nil)
	require.NoError(t, err)
	require.False(t, forgedExists)
	path := root.JoinChild("cluster_secrets", "operations", client.operationID.String())
	var published string
	require.NoError(t, env.YT.GetNode(env.Ctx, path, &published, nil))
	require.Equal(t, secret, published)
	read, err := env.YT.CheckPermission(env.Ctx, "chyt-http-proxy", yt.PermissionRead, path, nil)
	require.NoError(t, err)
	require.Equal(t, yt.ActionAllow, read.Action)
	write, err := env.YT.CheckPermission(env.Ctx, "chyt-http-proxy", yt.PermissionWrite, path, nil)
	require.NoError(t, err)
	require.Equal(t, yt.ActionDeny, write.Action)

	for _, permission := range []yt.Permission{yt.PermissionRead, yt.PermissionWrite, yt.PermissionRemove, yt.PermissionAdminister} {
		result, err := env.YT.CheckPermission(env.Ctx, manager, permission, path, nil)
		require.NoError(t, err)
		require.Equal(t, yt.ActionDeny, result.Action, "permission %s", permission)
	}
	var forbidden string
	require.Error(t, managerClient.GetNode(env.Ctx, path, &forbidden, nil))
	require.Error(t, managerClient.SetNode(env.Ctx, path, "replacement", nil))
	// Recursive reads of the public clique subtree must not disclose secrets.
	var public yson.RawValue
	require.NoError(t, managerClient.GetNode(env.Ctx, root, &public, nil))
	require.NotContains(t, string(public), secret)
	var userSecrets map[string]any
	require.NoError(t, env.YT.GetNode(env.Ctx, root.Child("secrets"), &userSecrets, nil))
	require.Equal(t, "user-supplied", userSecrets["CHYT_CLUSTER_SECRET"])

	proxyClient, err := ythttp.NewTestClient(t, &yt.Config{ImpersonationUser: chyt.CHYTHTTPProxyUser})
	require.NoError(t, err)
	t.Cleanup(proxyClient.Stop)
	require.NoError(t, proxyClient.GetNode(env.Ctx, path, &published, nil))
	require.Equal(t, secret, published)
	require.Error(t, proxyClient.SetNode(env.Ctx, path, "replacement", nil))

	artifact, err := env.YT.ReadFile(env.Ctx, root.JoinChild("artifacts", "config.yson"), nil)
	require.NoError(t, err)
	contents, err := io.ReadAll(artifact)
	require.NoError(t, artifact.Close())
	require.NoError(t, err)
	require.NotContains(t, string(contents), secret)

	// A transient metadata failure must not terminate a healthy operation.
	temporaryError := errors.New("temporary Cypress failure")
	failingController := chyt.NewController(env.L.Logger(), &chytCredentialReadFailureClient{
		Client: env.YT, path: path, err: temporaryError,
	}, env.StrawberryRoot, "testing", rawConfig)
	failedState, err := failingController.CheckState(env.Ctx, oplet)
	require.ErrorIs(t, err, temporaryError)
	require.False(t, failedState.NeedsRestart)

	// Missing credentials of a protected operation must not become legacy keys.
	require.NoError(t, env.YT.RemoveNode(env.Ctx, path, nil))
	state, err := controller.CheckState(env.Ctx, oplet)
	require.NoError(t, err)
	require.True(t, state.NeedsRestart)
	require.Contains(t, state.Reason, "credentials are missing")
	exists, err := env.YT.NodeExists(env.Ctx, path, nil)
	require.NoError(t, err)
	require.False(t, exists)

	previousID := client.operationID
	require.NoError(t, oplet.EnsureOperationInValidState(env.Ctx))
	require.NotEqual(t, previousID, client.operationID)
	nextSecret := client.spec["secure_vault"].(map[string]any)["CHYT_CLUSTER_SECRET"].(string)
	require.NotEqual(t, secret, nextSecret)
	nextPath := root.JoinChild("cluster_secrets", "operations", client.operationID.String())
	require.NoError(t, proxyClient.GetNode(env.Ctx, nextPath, &published, nil))
	require.Equal(t, nextSecret, published)
	state, err = controller.CheckState(env.Ctx, oplet)
	require.NoError(t, err)
	require.False(t, state.NeedsRestart)

	// Losing a key must not revive an explicitly stopped clique.
	require.NoError(t, env.YT.RemoveNode(env.Ctx, nextPath, nil))
	require.NoError(t, env.YT.SetNode(env.Ctx, root.JoinChild("speclet", "active"), false, nil))
	oplet.OnCypressNodeChanged()
	require.NoError(t, oplet.EnsureUpdatedFromCypress(env.Ctx))
	require.False(t, oplet.Active())
	state, err = controller.CheckState(env.Ctx, oplet)
	require.NoError(t, err)
	require.False(t, state.NeedsRestart)
	stoppedID := client.operationID
	require.NoError(t, oplet.EnsureOperationInValidState(env.Ctx))
	require.Equal(t, stoppedID, client.operationID)

	// Removing a clique also removes its private credential subtree.
	require.NoError(t, env.YT.RemoveNode(env.Ctx, root, &yt.RemoveNodeOptions{Recursive: true}))
	exists, err = env.YT.NodeExists(env.Ctx, root.Child("cluster_secrets"), nil)
	require.NoError(t, err)
	require.False(t, exists)
}
