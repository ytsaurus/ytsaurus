package dq

import (
	"context"
	"errors"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"

	"go.ytsaurus.tech/library/go/core/log/nop"
	"go.ytsaurus.tech/yt/go/ypath"
	"go.ytsaurus.tech/yt/go/yson"
	"go.ytsaurus.tech/yt/go/yt"
)

type workerPermissionsClient struct {
	yt.Client
	t        *testing.T
	root     ypath.Path
	acl      []yt.ACE
	checkErr error
	setErr   error
}

func (c *workerPermissionsClient) CheckPermission(_ context.Context, user string, permission yt.Permission, path ypath.YPath, _ *yt.CheckPermissionOptions) (*yt.CheckPermissionResponse, error) {
	require.Equal(c.t, c.root, path)
	if c.checkErr != nil {
		return nil, c.checkErr
	}
	for _, ace := range c.acl {
		if slices.Contains(ace.Subjects, user) && slices.Contains(ace.Permissions, permission) {
			return &yt.CheckPermissionResponse{Action: ace.Action}, nil
		}
	}
	return &yt.CheckPermissionResponse{Action: yt.ActionDeny}, nil
}

func (c *workerPermissionsClient) SetNode(_ context.Context, path ypath.YPath, value any, _ *yt.SetNodeOptions) error {
	require.Equal(c.t, c.root.Attr("acl").Child("end"), path)
	if c.setErr != nil {
		return c.setErr
	}
	c.acl = append(c.acl, value.(yt.ACE))
	return nil
}

func TestInitializeClusterGrantsWorkerPermissions(t *testing.T) {
	// Initialization only needs the selected user, not either worker token.
	t.Setenv("DQ_TEST_YT_TOKEN_TESTING", "")
	t.Setenv("DQ_TEST_YT_TOKEN_PRODUCTION", "")
	rawConfig, err := yson.Marshal(credentialsConfig())
	require.NoError(t, err)
	existingACL := []yt.ACE{
		{Action: yt.ActionAllow, Subjects: []string{"robot-chyt"}, Permissions: []yt.Permission{yt.PermissionAdminister}},
		{Action: yt.ActionAllow, Subjects: []string{"robot-dq-test"}, Permissions: []yt.Permission{yt.PermissionRead}},
	}
	client := &workerPermissionsClient{t: t, root: "//custom/strawberry/dq", acl: slices.Clone(existingACL)}
	initializer := NewClusterInitializer(&nop.Logger{}, client, client.root, "pythia", rawConfig)

	require.NoError(t, initializer.InitializeCluster("robot-chyt"))
	expectedACL := append(slices.Clone(existingACL), yt.ACE{
		Action:      yt.ActionAllow,
		Subjects:    []string{"robot-dq-test"},
		Permissions: []yt.Permission{yt.PermissionWrite, yt.PermissionRemove},
	})
	require.Equal(t, expectedACL, client.acl)

	require.NoError(t, initializer.InitializeCluster("robot-chyt"))
	require.Equal(t, expectedACL, client.acl, "repeated initialization must not append duplicate ACL entries")

	// Preserve initialization without DQ credentials, including unmatched clusters.
	for _, tc := range []struct {
		cluster string
		config  yson.RawValue
	}{
		{"unknown", rawConfig},
		{"pythia", nil},
	} {
		initializer = NewClusterInitializer(&nop.Logger{}, nil, client.root, tc.cluster, tc.config)
		require.NoError(t, initializer.InitializeCluster("robot-chyt"))
	}
}

func TestInitializeClusterErrors(t *testing.T) {
	rawConfig, err := yson.Marshal(credentialsConfig())
	require.NoError(t, err)
	permissionErr := errors.New("permission request failed")
	for _, step := range []string{"check", "grant"} {
		t.Run(step, func(t *testing.T) {
			client := &workerPermissionsClient{t: t, root: "//sys/strawberry/dq"}
			if step == "check" {
				client.checkErr = permissionErr
			} else {
				client.setErr = permissionErr
			}
			initializer := NewClusterInitializer(&nop.Logger{}, client, client.root, "pythia", rawConfig)

			err := initializer.InitializeCluster("robot-chyt")
			require.ErrorIs(t, err, permissionErr)
			require.ErrorContains(t, err, "robot-dq-test")
			require.ErrorContains(t, err, client.root.String())
			require.Empty(t, client.acl)
		})
	}

	// Invalid configuration must fail before any permission checks or writes.
	for _, tc := range []struct {
		config yson.RawValue
		error  string
	}{
		{yson.RawValue(`{credentials=1;}`), "failed to parse DQ initializer config"},
		{yson.RawValue(`{credentials=[{id=testing;user=robot;token_env=TOKEN;clusters=[pythia;pythia;];};];}`), "duplicate cluster"},
	} {
		initializer := NewClusterInitializer(&nop.Logger{}, nil, "//sys/strawberry/dq", "pythia", tc.config)
		require.ErrorContains(t, initializer.InitializeCluster("robot-chyt"), tc.error)
	}
}
