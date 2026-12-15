package mapreduce

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestJobContextInitEnvSecureVault(t *testing.T) {
	t.Setenv("YT_SECURE_VAULT", `{"a"="x";"docker_auth"={"username"="iam";"password"="p"}}`)

	c := &jobContext{}
	require.NoError(t, c.initEnv())

	value, ok := c.LookupVault("a")
	require.True(t, ok)
	require.Equal(t, "x", value)

	value, ok = c.LookupVault("docker_auth")
	require.True(t, ok)
	require.Equal(t, `{"username"="iam";"password"="p"}`, value)

	_, ok = c.LookupVault("missing")
	require.False(t, ok)
}

func TestJobContextInitEnvCorruptedSecureVault(t *testing.T) {
	t.Setenv("YT_SECURE_VAULT", `{"a"=`)

	c := &jobContext{}
	require.Error(t, c.initEnv())
}
