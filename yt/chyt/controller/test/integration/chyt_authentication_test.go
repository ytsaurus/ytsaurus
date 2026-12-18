package integration

import (
	"context"
	"io"
	"testing"

	"github.com/stretchr/testify/require"

	"go.ytsaurus.tech/library/go/ptr"
	"go.ytsaurus.tech/yt/chyt/controller/internal/chyt"
	"go.ytsaurus.tech/yt/chyt/controller/internal/strawberry"
	"go.ytsaurus.tech/yt/chyt/controller/test/helpers"
	"go.ytsaurus.tech/yt/go/ypath"
	"go.ytsaurus.tech/yt/go/yson"
	"go.ytsaurus.tech/yt/go/yt"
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
				ypath.Path("//sys/clickhouse/cluster_secrets/operations").Child(client.operationID.String()),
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
	path := ypath.Path("//sys/clickhouse/cluster_secrets/operations").Child(client.operationID.String())
	var published string
	require.NoError(t, env.YT.GetNode(env.Ctx, path, &published, nil))
	require.Equal(t, secret, published)
	read, err := env.YT.CheckPermission(env.Ctx, "chyt-http-proxy", yt.PermissionRead, path, nil)
	require.NoError(t, err)
	require.Equal(t, yt.ActionAllow, read.Action)
	write, err := env.YT.CheckPermission(env.Ctx, "chyt-http-proxy", yt.PermissionWrite, path, nil)
	require.NoError(t, err)
	require.Equal(t, yt.ActionDeny, write.Action)

	artifact, err := env.YT.ReadFile(env.Ctx, root.JoinChild("artifacts", "config.yson"), nil)
	require.NoError(t, err)
	contents, err := io.ReadAll(artifact)
	require.NoError(t, artifact.Close())
	require.NoError(t, err)
	require.NotContains(t, string(contents), secret)

	// Missing credentials of a protected operation must not become legacy keys.
	require.NoError(t, env.YT.RemoveNode(env.Ctx, path, nil))
	_, err = controller.CheckState(env.Ctx, oplet)
	require.ErrorContains(t, err, "credentials are missing")
	exists, err := env.YT.NodeExists(env.Ctx, path, nil)
	require.NoError(t, err)
	require.False(t, exists)
}
