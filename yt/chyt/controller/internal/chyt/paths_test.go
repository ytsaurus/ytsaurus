package chyt

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/require"

	"go.ytsaurus.tech/yt/go/guid"
	"go.ytsaurus.tech/yt/go/ypath"
	"go.ytsaurus.tech/yt/go/yson"
	"go.ytsaurus.tech/yt/go/yt"
)

func TestAllowedArtifactPaths(t *testing.T) {
	c := &Controller{config: Config{AllowedArtifactPathPrefixes: new([]ypath.Path{"//approved/bin"})}}
	for _, path := range []ypath.Path{"//approved/bin/file", "//approved/bin/subdir/file"} {
		require.NoError(t, c.validateAllowedArtifactPath(path))
	}
	for _, path := range []ypath.Path{
		"", "/", "//", "//private/file", "//approved/bin-other/file",
		"//approved/bin/../private/file", "//approved/bin/./file", "//approved/bin//file",
		"<file_name=file>//approved/bin/file", "#1-2-3-4", "//approved/bin/file/@value",
		"//approved/bin/link&", "//approved/bin/*", "//approved/bin/file[#0]",
		"//approved/bin/file{column}", `//approved/bin\/file`, "//approved/bin/\nfile",
	} {
		require.Error(t, c.validateAllowedArtifactPath(path), path)
	}
}

func TestArtifactPrefixDefaults(t *testing.T) {
	defaultController := &Controller{config: parseConfig(nil)}
	require.NoError(t, defaultController.validateAllowedArtifactPath(CHYTBinaryDirectory.Child("version")))
	require.NoError(t, defaultController.validateAllowedArtifactPath(JDBCDriversDirectory.Child("driver.jar")))
	require.NoError(t, defaultController.validateAllowedArtifactPath("//sys/clickhouse/geodata/geodata.tgz"))
	require.Error(t, defaultController.validateAllowedArtifactPath("//private/file"))

	deniedController := &Controller{config: parseConfig(yson.RawValue(`{allowed_artifact_path_prefixes=[];}`))}
	require.Error(t, deniedController.validateAllowedArtifactPath(CHYTBinaryDirectory.Child("version")))
	for _, prefix := range []string{"/", "//", "//approved/../private", "#1-2-3-4"} {
		raw, err := yson.Marshal(Config{AllowedArtifactPathPrefixes: new([]ypath.Path{ypath.Path(prefix)})})
		require.NoError(t, err)
		require.Panics(t, func() { parseConfig(raw) }, prefix)
	}
}

type artifactPathClient struct {
	yt.Client
	path      ypath.Path
	nodeType  yt.NodeType
	nodeID    yt.NodeID
	err       error
	requested []ypath.YPath
}

func (c *artifactPathClient) GetNode(_ context.Context, path ypath.YPath, value any, options *yt.GetNodeOptions) error {
	c.requested = append(c.requested, path)
	if c.err != nil {
		return c.err
	}
	data, err := yson.Marshal(yson.ValueWithAttrs{
		Attrs: map[string]any{"path": c.path, "type": c.nodeType, "id": c.nodeID},
	})
	if err != nil {
		return err
	}
	return yson.Unmarshal(data, value)
}

func TestResolveArtifactPath(t *testing.T) {
	for _, tc := range []struct {
		name, requested, resolved string
		nodeType                  yt.NodeType
		err                       error
		wantError                 string
	}{
		{name: "regular file", requested: "//approved/bin/file", resolved: "//approved/bin/file", nodeType: yt.NodeFile},
		{name: "allowed link", requested: "//approved/bin/latest", resolved: "//approved/bin/version", nodeType: yt.NodeFile},
		{name: "private target", requested: "//approved/bin/link", resolved: "//private/secret", nodeType: yt.NodeFile, wantError: "resolves to a forbidden path"},
		{name: "intermediate link", requested: "//approved/bin/link/secret", resolved: "//private/secret", nodeType: yt.NodeFile, wantError: "resolves to a forbidden path"},
		{name: "not a file", requested: "//approved/bin/dir", resolved: "//approved/bin/dir", nodeType: yt.NodeMap, wantError: "must be a Cypress file"},
		{name: "lookup failure", requested: "//approved/bin/file", err: errors.New("lookup failed"), wantError: "lookup failed"},
		{name: "private path", requested: "//private/secret", wantError: "outside allowed_artifact_path_prefixes"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client := &artifactPathClient{path: ypath.Path(tc.resolved), nodeType: tc.nodeType, nodeID: yt.NodeID(guid.New()), err: tc.err}
			c := &Controller{ytc: client, config: Config{AllowedArtifactPathPrefixes: new([]ypath.Path{"//approved/bin"})}}
			resolved, err := c.resolveArtifactPath(context.Background(), ypath.Path(tc.requested))
			if tc.wantError != "" {
				require.ErrorContains(t, err, tc.wantError)
				if tc.requested == "//private/secret" {
					require.Empty(t, client.requested, "do not read metadata of an unapproved artifact")
				}
				return
			}
			require.NoError(t, err)
			require.Equal(t, client.nodeID.YPath(), resolved)
			require.Equal(t, []ypath.YPath{ypath.Path(tc.requested)}, client.requested)
		})
	}
}

func TestResolveLayerPaths(t *testing.T) {
	client := &artifactPathClient{path: "//approved/layer", nodeType: yt.NodeFile, nodeID: yt.NodeID(guid.New())}
	c := &Controller{ytc: client, config: Config{AllowedArtifactPathPrefixes: new([]ypath.Path{"//approved"})}}
	paths, err := c.resolveLayerPaths(context.Background(), nil)
	require.NoError(t, err)
	require.Nil(t, paths)
	paths, err = c.resolveLayerPaths(context.Background(), []ypath.Path{})
	require.NoError(t, err)
	require.NotNil(t, paths)
	paths, err = c.resolveLayerPaths(context.Background(), []ypath.Path{"//approved/layer"})
	require.NoError(t, err)
	require.Equal(t, []ypath.Path{client.nodeID.YPath()}, paths)
	_, err = c.resolveLayerPaths(context.Background(), []ypath.Path{"//private/secret"})
	require.ErrorContains(t, err, "invalid layer_paths")
}

func TestResolvedBinaryVersionPath(t *testing.T) {
	client := &artifactPathClient{path: CHYTBinaryDirectory.Child("version"), nodeType: yt.NodeFile, nodeID: yt.NodeID(guid.New())}
	c := &Controller{ytc: client}
	var info chytOpletInfo
	c.resolveChytVersion(context.Background(), client.nodeID.YPath(), &info)
	require.Equal(t, client.path.String(), info.CHYTRunningVersionPath, "keep the human-readable path even though the operation uses the node ID")
	require.Equal(t, client.nodeID.String(), *info.BinaryNodeId)
}
