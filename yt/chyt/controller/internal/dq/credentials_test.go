package dq

import (
	"testing"

	"github.com/stretchr/testify/require"

	"go.ytsaurus.tech/yt/go/yson"
)

func credentialsConfig() Config {
	return Config{
		Credentials: []CredentialsConfig{
			{ID: "testing", User: "robot-dq-test", TokenEnv: "DQ_TEST_YT_TOKEN_TESTING", Clusters: []string{"pythia", "freud"}},
			{ID: "production", User: "robot-dq", TokenEnv: "DQ_TEST_YT_TOKEN_PRODUCTION", Clusters: []string{"hahn"}},
		},
	}
}

func TestCredentialsConfig(t *testing.T) {
	t.Run("empty clusters", func(t *testing.T) {
		t.Setenv("DQ_TEST_YT_TOKEN_TESTING", "")
		config := credentialsConfig()
		config.Credentials[0].Clusters = []string{}
		raw, err := yson.Marshal(config)
		require.NoError(t, err)
		config = parseConfig(raw)
		credentials, err := config.loadCredentials("pythia")
		require.NoError(t, err)
		require.Nil(t, credentials, "an empty cluster list must not match any location or require a token")
	})

	for _, tc := range []struct {
		name   string
		modify func(*Config)
		error  string
	}{
		{"empty id", func(c *Config) { c.Credentials[0].ID = " " }, "id must not be empty"},
		{"duplicate id", func(c *Config) { c.Credentials[1].ID = "testing" }, "duplicate credentials id"},
		{"empty user", func(c *Config) { c.Credentials[0].User = "" }, "user must not be empty"},
		{"empty env", func(c *Config) { c.Credentials[0].TokenEnv = " " }, "token_env must not be empty"},
		{"empty cluster name", func(c *Config) { c.Credentials[0].Clusters[0] = " " }, "cluster name must not be empty"},
		{"duplicate cluster across entries", func(c *Config) { c.Credentials[1].Clusters[0] = "pythia" }, `duplicate cluster "pythia" in credentials "production" (already listed in "testing")`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			config := credentialsConfig()
			tc.modify(&config)
			require.ErrorContains(t, config.validateCredentials(), tc.error)
		})
	}
	require.Panics(t, func() { parseConfig(yson.RawValue(`{credentials=[{id="invalid";};];}`)) })
}

func TestLoadCredentials(t *testing.T) {
	t.Setenv("DQ_TEST_YT_TOKEN_TESTING", " testing-token\n")
	t.Setenv("DQ_TEST_YT_TOKEN_PRODUCTION", "production-token")
	config := credentialsConfig()
	for cluster, expected := range map[string]resolvedCredentials{
		"pythia": {ID: "testing", User: "robot-dq-test", Token: "testing-token"},
		"freud":  {ID: "testing", User: "robot-dq-test", Token: "testing-token"},
		"hahn":   {ID: "production", User: "robot-dq", Token: "production-token"},
	} {
		t.Run(cluster, func(t *testing.T) {
			actual, err := config.loadCredentials(cluster)
			require.NoError(t, err)
			require.Equal(t, expected, *actual)
		})
	}
	missing, err := config.loadCredentials("unknown")
	require.NoError(t, err)
	require.Nil(t, missing)

	t.Setenv("DQ_TEST_YT_TOKEN_TESTING", " \n")
	_, err = config.loadCredentials("pythia")
	require.ErrorContains(t, err, "DQ_TEST_YT_TOKEN_TESTING")
	// A location only requires its own token, even when it shares the global registry.
	_, err = config.loadCredentials("hahn")
	require.NoError(t, err)
}

func TestCredentialsSnapshot(t *testing.T) {
	controller := &Controller{credentials: &resolvedCredentials{ID: "testing", User: "robot-dq-test", Token: "testing-token"}}
	require.NoError(t, controller.updateSnapshot(controller.credentials))
	snapshot, err := controller.GetControllerSnapshot()
	require.NoError(t, err)
	require.NotContains(t, string(snapshot), "testing-token")
	var parsed controllerSnapshot
	require.NoError(t, yson.Unmarshal(snapshot, &parsed))
	binarySnapshot, err := yson.MarshalFormat(parsed, yson.FormatBinary)
	require.NoError(t, err)
	outdated, err := controller.IsControllerSnapshotOutdated(binarySnapshot, nil)
	require.NoError(t, err)
	require.False(t, outdated)

	for _, changed := range []*resolvedCredentials{
		{ID: "testing", User: "robot-dq-test", Token: "rotated-token"},
		{ID: "testing", User: "other-user", Token: "testing-token"},
		{ID: "other-id", User: "robot-dq-test", Token: "testing-token"},
		nil,
	} {
		controller = &Controller{credentials: changed}
		require.NoError(t, controller.updateSnapshot(controller.credentials))
		outdated, err = controller.IsControllerSnapshotOutdated(snapshot, nil)
		require.NoError(t, err)
		require.True(t, outdated)
	}
	controller = &Controller{credentials: &resolvedCredentials{ID: "testing", User: "robot-dq-test", Token: "testing-token"}}
	require.NoError(t, controller.updateSnapshot(controller.credentials))
	outdated, err = controller.IsControllerSnapshotOutdated(yson.RawValue("{}"), nil)
	require.NoError(t, err)
	require.True(t, outdated, "enabling automatic credentials must update existing cliques")
}
