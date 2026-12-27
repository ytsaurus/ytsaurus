package dq

import (
	"testing"

	"github.com/stretchr/testify/require"

	"go.ytsaurus.tech/yt/chyt/controller/internal/strawberry"
	"go.ytsaurus.tech/yt/go/yson"
)

func TestControllerSnapshotSurvivesPersistence(t *testing.T) {
	controller := &Controller{}
	snapshot, err := controller.GetControllerSnapshot()
	require.NoError(t, err)

	state := strawberry.PersistentState{YTOpControllerSnapshot: snapshot}
	for range 2 {
		encoded, err := yson.Marshal(state)
		require.NoError(t, err)

		var restored strawberry.PersistentState
		require.NoError(t, yson.Unmarshal(encoded, &restored))
		// A missing snapshot triggers another state modification and flush on every pass.
		require.NotNil(t, restored.YTOpControllerSnapshot)
		require.NotEmpty(t, restored.YTOpControllerSnapshot)

		outdated, err := controller.IsControllerSnapshotOutdated(restored.YTOpControllerSnapshot, nil)
		require.NoError(t, err)
		require.False(t, outdated)
		state = restored
	}
}

func TestProxyAddress(t *testing.T) {
	controller := &Controller{cluster: "pythia"}
	explicit := "https://custom-proxy.example:9443"
	proxy, err := controller.proxyAddress(Speclet{YTProxy: &explicit})
	require.NoError(t, err)
	require.Equal(t, explicit, proxy)
	controller.cluster = "http://["
	_, err = controller.proxyAddress(Speclet{})
	require.Error(t, err)
}

func TestConnectionSectionOverrides(t *testing.T) {
	controller := &Controller{root: "//sys/strawberry/dq", cluster: "pythia"}
	parsed, err := controller.ParseSpeclet(yson.RawValue(`{
		coordinator={user="coordinator-user";proxy_address="coordinator-proxy";prefix="//coordinator";};
		backend={user="backend-user";proxy_address="backend-proxy";prefix="//backend";upload_prefix="//uploads";};
	}`))
	require.NoError(t, err)
	speclet := parsed.(Speclet)
	content, err := controller.buildServiceConfig(speclet, "alias", "robot-dq-test")
	require.NoError(t, err)
	var config map[string]any
	require.NoError(t, yson.Unmarshal(content, &config))
	for _, name := range []string{"coordinator", "backend"} {
		section := config[name].(map[string]any)
		require.Equal(t, "robot-dq-test", section["user"])
		require.Equal(t, name+"-proxy", section["proxy_address"])
		require.Equal(t, "//sys/strawberry/dq/alias/coordinator", section["prefix"])
	}
	require.Equal(t, "//uploads", config["backend"].(map[string]any)["upload_prefix"])
	require.Equal(t, "coordinator-user", speclet.Coordinator["user"])
	require.Equal(t, "backend-user", speclet.Backend["user"])
}
