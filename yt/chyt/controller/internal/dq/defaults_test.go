package dq

import (
	"testing"

	"github.com/stretchr/testify/require"

	"go.ytsaurus.tech/yt/go/yson"
)

func defaultSpecletConfig() Config {
	return parseConfig(yson.RawValue(`{
		default_speclet = {
			enable_porto = "isolate";
			backend = {
				use_local_job_proxy_for_table_reads = %true;
				use_local_job_proxy_for_resource_downloads = %true;
				future_setting = {inherited = 17; overridden = "default";};
			};
			service = {monitoring_port = 31004;};
			future_section = {list = [1; 2;];};
			operation_layers = ["//layers/delta"; "//layers/base";];
			porto_layers = ["//layers/task-runner";];
			binary_cypress_path = "//bin/dq_service_process";
			yt_prefix = "//dq/artifacts";
			yt_coordinator_prefix = "//dq/cliques";
			instance_count = 3;
			extra_env = {A = "default"; B = "inherited";};
		};
	}`))
}

func TestDefaultSpeclet(t *testing.T) {
	controller := &Controller{config: defaultSpecletConfig()}
	parsed, err := controller.ParseSpeclet(yson.RawValue(`{instance_count = 5;}`))
	require.NoError(t, err)
	speclet := parsed.(Speclet)
	require.Equal(t, 5, speclet.InstanceCountOrDefault())
	optionDefaults := map[string]any{}
	for _, group := range controller.DescribeOptions(speclet) {
		for _, option := range group.Options {
			optionDefaults[option.Name] = option.DefaultValue
		}
	}
	require.Equal(t, 3, optionDefaults["instance_count"])
	require.Equal(t, "//bin/dq_service_process", optionDefaults["binary_cypress_path"])

	parsed, err = controller.ParseSpeclet(yson.RawValue(`{
		service = {monitoring_port = 0;};
		backend = {
			use_local_job_proxy_for_table_reads = %false;
			use_local_job_proxy_for_resource_downloads = %false;
			future_setting = {overridden = "explicit";};
		};
		future_section = {list = [];};
		operation_layers = [];
		porto_layers = ["//custom/layer";];
		extra_env = {A = "custom"; C = "new";};
		yt_coordinator_prefix = "//custom/cliques";
	}`))
	require.NoError(t, err)
	speclet = parsed.(Speclet)
	require.EqualValues(t, 0, speclet.Service["monitoring_port"])
	require.Equal(t, false, speclet.Backend["use_local_job_proxy_for_table_reads"])
	require.Equal(t, false, speclet.Backend["use_local_job_proxy_for_resource_downloads"])
	require.Empty(t, speclet.OperationLayers)
	require.Equal(t, []string{"//custom/layer"}, speclet.PortoLayers)
	require.Equal(t, map[string]string{"A": "custom", "B": "inherited", "C": "new"}, speclet.ExtraEnv)
	require.Equal(t, "//custom/cliques/one", speclet.coordinatorPrefix("one"))
	require.Equal(t, map[string]any{"inherited": int64(17), "overridden": "explicit"}, speclet.Backend["future_setting"])
	require.Empty(t, speclet.RawConfig["future_section"].(map[string]any)["list"])
	controller.cluster = "pythia"
	content, err := controller.buildServiceConfig(speclet, "one", "robot-dq")
	require.NoError(t, err)
	var generated map[string]any
	require.NoError(t, yson.Unmarshal(content, &generated))
	require.Equal(t, speclet.Backend["future_setting"], generated["backend"].(map[string]any)["future_setting"])
	require.Equal(t, speclet.RawConfig["future_section"], generated["future_section"])

	// Each parse must own its maps and lists, rather than modify controller defaults.
	speclet.Backend["future_setting"].(map[string]any)["inherited"] = int64(0)
	speclet.ExtraEnv["B"] = "modified"
	speclet.PortoLayers[0] = "//modified"
	parsed, err = controller.ParseSpeclet(yson.RawValue(`{}`))
	require.NoError(t, err)
	speclet = parsed.(Speclet)
	require.Equal(t, int64(17), speclet.Backend["future_setting"].(map[string]any)["inherited"])
	require.Equal(t, "inherited", speclet.ExtraEnv["B"])
	require.Equal(t, []string{"//layers/task-runner"}, speclet.PortoLayers)
}

func TestDefaultSpecletSnapshot(t *testing.T) {
	controller := &Controller{
		config:      defaultSpecletConfig(),
		credentials: &resolvedCredentials{ID: "testing", User: "robot-dq-test", Token: "token"},
	}
	require.NoError(t, controller.updateSnapshot(controller.credentials))
	snapshot, err := controller.GetControllerSnapshot()
	require.NoError(t, err)
	outdated, err := controller.IsControllerSnapshotOutdated(snapshot, nil)
	require.NoError(t, err)
	require.False(t, outdated)
	controller.config.DefaultSpeclet["operation_layers"] = []string{"//new/layer"}
	require.NoError(t, controller.updateSnapshot(controller.credentials))
	outdated, err = controller.IsControllerSnapshotOutdated(snapshot, nil)
	require.NoError(t, err)
	require.True(t, outdated)
	controller.config.DefaultSpeclet = nil
	require.NoError(t, controller.updateSnapshot(controller.credentials))
	outdated, err = controller.IsControllerSnapshotOutdated(snapshot, nil)
	require.NoError(t, err)
	require.True(t, outdated)
}

func TestDefaultSpecletSnapshotYSONNumbers(t *testing.T) {
	hashes := map[string]string{}
	for _, value := range []string{"1", "1u", "1.0", "%inf", "%-inf"} {
		t.Run(value, func(t *testing.T) {
			controller := &Controller{config: parseConfig(yson.RawValue(`{
				default_speclet = {backend = {future_number = ` + value + `;};};
			}`))}
			require.NoError(t, controller.updateSnapshot(controller.credentials))
			hash := controller.snapshot.DefaultSpecletHash
			require.NotContains(t, hashes, hash, "different YSON numbers must have different hashes")
			hashes[hash] = value
		})
	}
}

func TestCoordinatorAndArtifactPrefixes(t *testing.T) {
	controller := &Controller{root: "//sys/strawberry/dq", cluster: "pythia", config: defaultSpecletConfig()}
	for _, tc := range []struct{ options, coordinatorPrefix, backendPrefix, uploadPrefix string }{
		{`{}`, "//dq/cliques/alias", "//dq/cliques/alias", "//dq/artifacts"},
		{`{yt_prefix=#;}`, "//dq/cliques/alias", "//dq/cliques/alias", ""},
		{`{yt_coordinator_prefix="";}`, "//sys/strawberry/dq/alias", "//sys/strawberry/dq/alias", "//dq/artifacts"},
		{`{yt_prefix="//custom/artifacts"; yt_coordinator_prefix=""; coordinator={prefix="//custom/coordination";};}`, "//custom/coordination", "//sys/strawberry/dq/alias", "//custom/artifacts"},
		{`{backend={upload_prefix="//custom/uploads";};}`, "//dq/cliques/alias", "//dq/cliques/alias", "//custom/uploads"},
		{`{yt_prefix=#; yt_coordinator_prefix=#; coordinator={prefix="//coordinator";}; backend={prefix="//backend";};}`, "//coordinator", "//backend", ""},
	} {
		parsed, err := controller.ParseSpeclet(yson.RawValue(tc.options))
		require.NoError(t, err)
		content, err := controller.buildServiceConfig(parsed.(Speclet), "alias", "robot-dq")
		require.NoError(t, err)
		var config map[string]any
		require.NoError(t, yson.Unmarshal(content, &config))
		coordinator := config["coordinator"].(map[string]any)
		backend := config["backend"].(map[string]any)
		require.Equal(t, tc.coordinatorPrefix, coordinator["prefix"])
		require.Equal(t, tc.backendPrefix, backend["prefix"])
		require.Equal(t, tc.uploadPrefix, backend["upload_prefix"])
	}
}

func TestDefaultCoordinatorPrefix(t *testing.T) {
	controller := &Controller{root: "//custom/strawberry/dq", cluster: "pythia"}
	parsed, err := controller.ParseSpeclet(yson.RawValue(`{}`))
	require.NoError(t, err)
	content, err := controller.buildServiceConfig(parsed.(Speclet), "clique", "robot-dq")
	require.NoError(t, err)
	var config map[string]any
	require.NoError(t, yson.Unmarshal(content, &config))
	require.Equal(t, "//custom/strawberry/dq/clique", config["coordinator"].(map[string]any)["prefix"])
	require.Equal(t, "//custom/strawberry/dq/clique", config["backend"].(map[string]any)["prefix"])
	require.Equal(t, "", config["backend"].(map[string]any)["upload_prefix"])
	for _, group := range controller.DescribeOptions(parsed) {
		for _, option := range group.Options {
			if option.Name == "yt_coordinator_prefix" {
				require.Equal(t, "//custom/strawberry/dq", option.DefaultValue)
				return
			}
		}
	}
	t.Fatal("yt_coordinator_prefix option is missing")
}

func TestDefaultSpecletValidation(t *testing.T) {
	for _, raw := range []string{
		`{cpu_limit=0;}`,
		`{backend={token="secret";};}`,
	} {
		require.Panics(t, func() { parseConfig(yson.RawValue(`{default_speclet=` + raw + `;}`)) }, raw)
	}
}

func TestUserArtifactPaths(t *testing.T) {
	controller := &Controller{config: defaultSpecletConfig()}
	controller.config.AllowedFilePathPrefixes = []string{"//approved/bin"}
	controller.config.AllowedLayerPathPrefixes = []string{"//approved/layers"}
	for _, tc := range []struct{ config, error string }{
		{`{}`, ""}, // Trusted defaults are outside both allowlists.
		{`{binary_cypress_path="//approved/bin/dq"; porto_layers=["//approved/layers/porto";]; operation_layers=["//approved/layers/base";]; layer_paths=["//approved/layers/override";];}`, ""},
		{`{binary_cypress_path="//bin/dq_service_process";}`, "binary_cypress_path"}, // Explicitly repeating a default is still user input.
		{`{porto_layers=["//approved/bin/layer";];}`, "porto_layers"},
		{`{operation_layers=["//outside/base";];}`, "operation_layers"},
		{`{layer_paths=["//outside/override";];}`, "layer_paths"},
		{`{binary_cypress_path="//approved/bin-other/dq";}`, "outside allowed prefixes"},
		{`{binary_cypress_path="//approved/bin/../other/dq";}`, "components must not"},
		{`{binary_cypress_path="<file_name=dq>//approved/bin/dq";}`, "without YPath"},
		{`{binary_cypress_path="#1-2-3-4";}`, "without YPath"},
		{`{binary_cypress_path="//approved/bin\\/other/dq";}`, "without YPath"},
	} {
		_, err := controller.ParseSpeclet(yson.RawValue(tc.config))
		if tc.error == "" {
			require.NoError(t, err, tc.config)
		} else {
			require.ErrorContains(t, err, tc.error, tc.config)
		}
	}

	controller.config.AllowedFilePathPrefixes = nil
	_, err := controller.ParseSpeclet(yson.RawValue(`{binary_cypress_path="//any/binary";}`))
	require.NoError(t, err)
	_, err = controller.ParseSpeclet(yson.RawValue(`{layer_paths=["//any/layer";];}`))
	require.ErrorContains(t, err, "layer_paths")
	controller.config.AllowedLayerPathPrefixes = []string{}
	_, err = controller.ParseSpeclet(yson.RawValue(`{layer_paths=["//any/layer";];}`))
	require.NoError(t, err)
}
