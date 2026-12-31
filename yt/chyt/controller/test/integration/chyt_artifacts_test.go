package integration

import (
	"context"
	"errors"
	"io"
	"testing"

	"github.com/stretchr/testify/require"

	"go.ytsaurus.tech/yt/chyt/controller/internal/api"
	"go.ytsaurus.tech/yt/chyt/controller/internal/auth"
	"go.ytsaurus.tech/yt/chyt/controller/internal/chyt"
	"go.ytsaurus.tech/yt/chyt/controller/internal/strawberry"
	"go.ytsaurus.tech/yt/chyt/controller/test/helpers"
	"go.ytsaurus.tech/yt/go/ypath"
	"go.ytsaurus.tech/yt/go/yson"
	"go.ytsaurus.tech/yt/go/yt"
)

var errCHYTArtifactsCaptured = errors.New("CHYT artifacts captured")

type chytArtifactCaptureClient struct {
	yt.Client
	spec map[string]any
}

func (c *chytArtifactCaptureClient) StartOperation(_ context.Context, _ yt.OperationType, spec any, _ *yt.StartOperationOptions) (yt.OperationID, error) {
	c.spec = spec.(map[string]any)
	return yt.NullOperationID, errCHYTArtifactsCaptured
}

func TestCHYTArtifactAccess(t *testing.T) {
	env := helpers.PrepareEnv(t, "chyt")
	manager := helpers.GenerateAlias()
	_, err := env.YT.CreateObject(env.Ctx, yt.NodeUser, &yt.CreateObjectOptions{Attributes: map[string]any{"name": manager}})
	require.NoError(t, err)
	ctx := auth.WithRequester(env.Ctx, manager)
	allowedDir := env.TmpPath().Child("allowed")
	privateDir := env.TmpPath().Child("private")
	for _, directory := range []ypath.Path{allowedDir, privateDir} {
		acl := []yt.ACE{}
		if directory == allowedDir {
			acl = append(acl, yt.ACE{Action: yt.ActionAllow, Subjects: []string{manager}, Permissions: []yt.Permission{yt.PermissionRead}})
		}
		_, err = env.YT.CreateNode(env.Ctx, directory, yt.NodeMap, &yt.CreateNodeOptions{
			Recursive: true, Attributes: map[string]any{"inherit_acl": false, "acl": acl},
		})
		require.NoError(t, err)
	}
	writeFile := func(path ypath.Path, content string) yt.NodeID {
		id, err := env.YT.CreateNode(env.Ctx, path, yt.NodeFile, &yt.CreateNodeOptions{Recursive: true})
		require.NoError(t, err)
		writer, err := env.YT.WriteFile(env.Ctx, path, nil)
		require.NoError(t, err)
		_, err = io.WriteString(writer, content)
		require.NoError(t, err)
		require.NoError(t, writer.Close())
		return id
	}
	allowedFile, secretFile := allowedDir.Child("file"), privateDir.Child("secret")
	allowedID := writeFile(allowedFile, "permitted artifact")
	secretID := writeFile(secretFile, "controller-only artifact")
	for _, tc := range []struct {
		path   ypath.Path
		action yt.SecurityAction
	}{{allowedFile, yt.ActionAllow}, {secretFile, yt.ActionDeny}} {
		permission, err := env.YT.CheckPermission(env.Ctx, manager, yt.PermissionRead, tc.path, nil)
		require.NoError(t, err)
		require.Equal(t, tc.action, permission.Action)
	}
	reader, err := env.YT.ReadFile(env.Ctx, secretFile, nil)
	require.NoError(t, err, "controller can read the private file")
	require.NoError(t, reader.Close())
	privateLink, directoryLink := allowedDir.Child("private-link"), allowedDir.Child("private-directory")
	_, err = env.YT.LinkNode(env.Ctx, secretFile, privateLink, nil)
	require.NoError(t, err)
	_, err = env.YT.LinkNode(env.Ctx, privateDir, directoryLink, nil)
	require.NoError(t, err)
	publicLink := allowedDir.Child("public-link")
	_, err = env.YT.LinkNode(env.Ctx, allowedFile, publicLink, nil)
	require.NoError(t, err)

	version := helpers.GenerateAlias()
	binaryID := writeFile(chyt.CHYTBinaryDirectory.Child(version), "dummy CHYT binary")
	trampolineID := writeFile(chyt.TrampolineBinaryDirectory.Child(version), "dummy trampoline")
	writeFile(chyt.ODBCDriversDirectory.Child(version), "dummy ODBC bridge")
	rawConfig, err := yson.Marshal(map[string]any{
		"allowed_artifact_path_prefixes": []ypath.Path{allowedDir, chyt.CHYTBinaryDirectory, chyt.TrampolineBinaryDirectory},
	})
	require.NoError(t, err)
	controller := chyt.NewController(env.L.Logger(), env.YT, env.StrawberryRoot, "test", rawConfig)
	_, err = controller.UpdateState()
	require.NoError(t, err)
	agentInfo := strawberry.AgentInfo{StrawberryRoot: env.StrawberryRoot, Family: "chyt", Stage: "test"}
	managerAPI := api.NewAPI(env.YT, api.APIConfig{AgentInfo: agentInfo, ValidatePoolAccess: new(false)}, controller, env.L.Logger())
	for _, tc := range []struct {
		name              string
		file              ypath.Path
		layer             ypath.Path
		wantError         string
		wantID            yt.NodeID
		wantContent       string
		overrideAllowlist bool
	}{
		{name: "permitted file", file: allowedFile, wantID: allowedID, wantContent: "permitted artifact"},
		{name: "controller-only file", file: secretFile, wantError: "outside allowed_artifact_path_prefixes"},
		{name: "symlink target outside prefix", file: privateLink, wantID: secretID, wantContent: "controller-only artifact"},
		{name: "intermediate symlink outside prefix", file: directoryLink.Child("secret"), wantID: secretID, wantContent: "controller-only artifact"},
		{name: "manager cannot override allowlist", file: secretFile, overrideAllowlist: true, wantError: "outside allowed_artifact_path_prefixes"},
		{name: "permitted layer", layer: allowedFile, wantID: allowedID},
		{name: "controller-only layer", layer: secretFile, wantError: "invalid layer_paths"},
		{name: "layer symlink outside prefix", layer: privateLink, wantID: secretID},
		{name: "pin symlink target", file: publicLink, wantID: allowedID, wantContent: "permitted artifact"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			alias := helpers.GenerateAlias()
			require.NoError(t, managerAPI.Create(ctx, alias, map[string]any{
				"active": true, "pool": "test", "chyt_version": version, "trampoline_version": version,
			}, nil))
			if tc.file != "" {
				require.NoError(t, managerAPI.SetOption(ctx, alias, "odbc_config", map[string]any{"enable": true, "bridge_version": version, "extra_files": []ypath.Path{tc.file}}))
			}
			if tc.overrideAllowlist {
				require.NoError(t, managerAPI.SetOption(ctx, alias, "allowed_artifact_path_prefixes", []ypath.Path{privateDir}))
			}
			if tc.layer != "" {
				require.NoError(t, managerAPI.SetOption(ctx, alias, "layer_paths", []ypath.Path{tc.layer}))
			}
			capture := &chytArtifactCaptureClient{Client: env.YT}
			oplet := strawberry.NewOplet(strawberry.OpletOptions{
				AgentInfo: agentInfo, Alias: alias, Controller: controller, Logger: env.L.Logger(), SystemClient: capture,
			})
			require.NoError(t, oplet.EnsureUpdatedFromCypress(env.Ctx))
			err := oplet.EnsureOperationInValidState(env.Ctx)
			if tc.wantError != "" {
				require.ErrorContains(t, err, tc.wantError)
				require.Nil(t, capture.spec, "do not start an operation with a forbidden artifact")
				return
			}
			require.ErrorIs(t, err, errCHYTArtifactsCaptured)
			task := capture.spec["tasks"].(map[string]any)["instances"].(map[string]any)
			files := task["file_paths"].([]ypath.Rich)
			require.Equal(t, binaryID.YPath(), files[0].Path)
			require.Equal(t, trampolineID.YPath(), files[1].Path)
			if tc.layer != "" {
				require.Equal(t, []ypath.Path{tc.wantID.YPath()}, task["layer_paths"], "Strawberry must preserve the validated layer ID")
			}
			if tc.file != "" {
				var fetchedPath ypath.Path
				for _, file := range files {
					if file.Path == tc.wantID.YPath() {
						fetchedPath = file.Path
					}
				}
				require.NotEmpty(t, fetchedPath)
				if tc.file == publicLink {
					require.NoError(t, env.YT.RemoveNode(env.Ctx, publicLink.SuppressSymlink(), nil))
					_, err = env.YT.LinkNode(env.Ctx, secretFile, publicLink, nil)
					require.NoError(t, err)
				}
				reader, err := env.YT.ReadFile(env.Ctx, fetchedPath, nil)
				require.NoError(t, err)
				content, err := io.ReadAll(reader)
				require.NoError(t, err)
				require.NoError(t, reader.Close())
				require.Equal(t, tc.wantContent, string(content))
			}
		})
	}
}
