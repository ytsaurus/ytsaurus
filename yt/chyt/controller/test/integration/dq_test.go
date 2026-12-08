package integration

import (
	"context"
	"errors"
	"io"
	"testing"

	"github.com/stretchr/testify/require"

	"go.ytsaurus.tech/yt/chyt/controller/internal/dq"
	"go.ytsaurus.tech/yt/chyt/controller/internal/strawberry"
	"go.ytsaurus.tech/yt/chyt/controller/test/helpers"
	"go.ytsaurus.tech/yt/go/ypath"
	"go.ytsaurus.tech/yt/go/yson"
	"go.ytsaurus.tech/yt/go/yt"
)

var errDQOperationCaptured = errors.New("DQ operation start captured")

// Capture the complete operation spec with the secure vault,
// without running a DQ service or allocating scheduler resources.
type dqOperationCaptureClient struct {
	yt.Client
	spec map[string]any
}

func (c *dqOperationCaptureClient) StartOperation(_ context.Context, _ yt.OperationType, spec any, _ *yt.StartOperationOptions) (yt.OperationID, error) {
	c.spec = spec.(map[string]any)
	return yt.NullOperationID, errDQOperationCaptured
}

func TestDQControllerInitializationError(t *testing.T) {
	env := helpers.PrepareEnv(t, "dq")
	t.Setenv("DQ_INTEGRATION_YT_TOKEN", "")
	controller := dq.NewController(env.L.Logger(), env.YT, env.StrawberryRoot, "pythia", yson.RawValue(`{
		credentials = [{id="testing"; user="robot-dq-test"; token_env="DQ_INTEGRATION_YT_TOKEN"; clusters=["pythia";];};];
	}`))
	_, err := controller.UpdateState()
	require.ErrorContains(t, err, `environment variable "DQ_INTEGRATION_YT_TOKEN" for credentials "testing" is missing or empty`)
	t.Setenv("DQ_INTEGRATION_YT_TOKEN", "controller-token")
	changed, err := controller.UpdateState()
	require.NoError(t, err)
	require.True(t, changed)
	snapshot, err := controller.GetControllerSnapshot()
	require.NoError(t, err)
	changed, err = controller.UpdateState()
	require.NoError(t, err)
	require.False(t, changed)
	t.Setenv("DQ_INTEGRATION_YT_TOKEN", "")
	_, err = controller.UpdateState()
	require.ErrorContains(t, err, "DQ_INTEGRATION_YT_TOKEN")
	previousSnapshot, err := controller.GetControllerSnapshot()
	require.NoError(t, err)
	require.Equal(t, snapshot, previousSnapshot, "a failed update must preserve the last valid state")
}

func TestDQOperationCredentials(t *testing.T) {
	t.Setenv("DQ_INTEGRATION_YT_TOKEN", "controller-token")
	for _, tc := range []struct {
		name               string
		noSecrets          bool
		missingCredentials bool
	}{
		{name: "without secrets document", noSecrets: true},
		{name: "controller replaces user token"},
		{name: "no credentials configured", missingCredentials: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			env := helpers.PrepareEnv(t, "dq")
			alias := helpers.GenerateAlias()
			root := env.StrawberryRoot.Child(alias)
			_, err := env.YT.CreateNode(env.Ctx, root, yt.NodeMap, nil)
			require.NoError(t, err)
			_, err = env.YT.CreateObject(env.Ctx, yt.NodeAccessControlObject, &yt.CreateObjectOptions{
				Attributes: map[string]any{"name": alias, "namespace": "dq"},
			})
			require.NoError(t, err)
			speclet := map[string]any{
				"family": "dq", "stage": "test", "active": true, "pool": "dq",
				"enable_runtime_data": false,
			}
			var secrets map[string]any
			if !tc.noSecrets {
				secrets = map[string]any{"OTHER": "other-token", "YT_TOKEN": "user-token"}
			}
			for name, value := range map[string]any{"speclet": speclet, "secrets": secrets} {
				if name == "secrets" && tc.noSecrets {
					continue
				}
				_, err = env.YT.CreateNode(env.Ctx, root.Child(name), yt.NodeDocument, &yt.CreateNodeOptions{
					Attributes: map[string]any{"value": value},
				})
				require.NoError(t, err)
			}

			var config dq.Config
			if !tc.missingCredentials {
				config.Credentials = []dq.CredentialsConfig{{ID: "testing", User: "robot-dq-test", TokenEnv: "DQ_INTEGRATION_YT_TOKEN", Clusters: []string{"pythia"}}}
			}
			rawConfig, err := yson.Marshal(config)
			require.NoError(t, err)
			controller := dq.NewController(env.L.Logger(), env.YT, env.StrawberryRoot, "pythia", rawConfig)
			_, err = controller.UpdateState()
			require.NoError(t, err)
			client := &dqOperationCaptureClient{Client: env.YT}
			oplet := strawberry.NewOplet(strawberry.OpletOptions{
				AgentInfo: strawberry.AgentInfo{StrawberryRoot: env.StrawberryRoot, Family: "dq", Stage: "test"},
				Alias:     alias, Controller: controller, Logger: env.L.Logger(), SystemClient: client,
			})
			require.NoError(t, oplet.EnsureUpdatedFromCypress(env.Ctx))
			snapshot, err := controller.GetControllerSnapshot()
			require.NoError(t, err)
			require.NotContains(t, string(snapshot), "controller-token")

			if tc.missingCredentials {
				require.ErrorContains(t, oplet.EnsureOperationInValidState(env.Ctx), `no credentials configured for DQ cluster "pythia"`)
				require.Nil(t, client.spec, "a user token must not allow starting without controller credentials")
				return
			}

			// Retry without rereading Cypress: the controller's pair must still be used.
			for range 2 {
				require.ErrorIs(t, oplet.EnsureOperationInValidState(env.Ctx), errDQOperationCaptured)
				vault := client.spec["secure_vault"].(map[string]any)
				if !tc.noSecrets {
					require.Equal(t, "other-token", vault["OTHER"])
				}
				require.Equal(t, "controller-token", vault["YT_TOKEN"])
				require.Equal(t, "controller-token", oplet.Secrets()["YT_TOKEN"])
			}
			if tc.noSecrets {
				exists, err := env.YT.NodeExists(env.Ctx, root.Child("secrets"), nil)
				require.NoError(t, err)
				require.False(t, exists)
			} else {
				var storedSecrets map[string]any
				require.NoError(t, env.YT.GetNode(env.Ctx, root.Child("secrets"), &storedSecrets, nil))
				require.Equal(t, secrets, storedSecrets)
			}
			var storedSpeclet map[string]any
			require.NoError(t, env.YT.GetNode(env.Ctx, root.Child("speclet"), &storedSpeclet, nil))
			require.NotContains(t, storedSpeclet, "yt_user")

			readArtifact := func(name string) []byte {
				r, err := env.YT.ReadFile(env.Ctx, root.JoinChild("artifacts", name), nil)
				require.NoError(t, err)
				defer r.Close()
				content, err := io.ReadAll(r)
				require.NoError(t, err)
				require.NotContains(t, string(content), "controller-token")
				require.NotContains(t, string(content), "user-token")
				return content
			}
			var generated map[string]any
			require.NoError(t, yson.Unmarshal(readArtifact("dq_service_process.yson"), &generated))
			coordinator := generated["coordinator"].(map[string]any)
			backend := generated["backend"].(map[string]any)
			require.Equal(t, "robot-dq-test", coordinator["user"])
			require.Equal(t, "robot-dq-test", backend["user"])
			require.Equal(t, "pythia", coordinator["cluster_name"])
			require.Equal(t, "pythia", backend["cluster_name"])
			require.Equal(t, "pythia.yt.yandex.net", coordinator["proxy_address"])
			require.Equal(t, coordinator["proxy_address"], backend["proxy_address"])
			require.NotContains(t, coordinator, "token")
			require.NotContains(t, backend, "token")

			t.Setenv("DQ_INTEGRATION_YT_TOKEN", "rotated-token")
			changed, err := controller.UpdateState()
			require.NoError(t, err)
			require.True(t, changed)
			outdated, err := controller.IsControllerSnapshotOutdated(snapshot, oplet)
			require.NoError(t, err)
			require.True(t, outdated)
			_, err = controller.Prepare(env.Ctx, oplet)
			require.NoError(t, err)
			require.Equal(t, "rotated-token", oplet.Secrets()["YT_TOKEN"])

			config.DefaultSpeclet = map[string]any{"operation_layers": []string{"//changed/default/layer"}}
			rawConfig, err = yson.Marshal(config)
			require.NoError(t, err)
			withDefaults := dq.NewController(env.L.Logger(), env.YT, env.StrawberryRoot, "pythia", rawConfig)
			_, err = withDefaults.UpdateState()
			require.NoError(t, err)
			outdated, err = withDefaults.IsControllerSnapshotOutdated(snapshot, oplet)
			require.NoError(t, err)
			require.True(t, outdated, "defaults must refresh cliques")
		})
	}
}

func TestDQDefaultSpeclet(t *testing.T) {
	t.Setenv("DQ_INTEGRATION_YT_TOKEN", "controller-token")
	for _, tc := range []struct {
		name              string
		options           yson.RawValue
		overrides         yson.RawValue
		binary            string
		layers            []string
		tableReads        bool
		resourceDownloads bool
		portoLayers       bool
	}{
		{name: "inherited", options: yson.RawValue(`{}`), binary: "//bin/dq_service_process", layers: []string{"//layers/delta", "//layers/base"}, tableReads: true, resourceDownloads: true, portoLayers: true},
		{name: "explicit", options: yson.RawValue(`{binary_cypress_path="//custom/bin"; operation_layers=[]; porto_layers=[]; backend = {use_local_job_proxy_for_table_reads=%false; use_local_job_proxy_for_resource_downloads=%false;}; yt_coordinator_prefix="//custom/cliques";}`), binary: "//custom/bin"},
		{name: "location override", options: yson.RawValue(`{}`), overrides: yson.RawValue(`{default_speclet={operation_layers=["//freud/layer";]; yt_coordinator_prefix="//freud/cliques";};}`), binary: "//bin/dq_service_process", layers: []string{"//freud/layer"}, tableReads: true, resourceDownloads: true, portoLayers: true},
		{name: "table reads only", options: yson.RawValue(`{backend={use_local_job_proxy_for_resource_downloads=%false;};}`), binary: "//bin/dq_service_process", layers: []string{"//layers/delta", "//layers/base"}, tableReads: true, portoLayers: true},
		{name: "resource downloads only", options: yson.RawValue(`{backend={use_local_job_proxy_for_table_reads=%false;};}`), binary: "//bin/dq_service_process", layers: []string{"//layers/delta", "//layers/base"}, resourceDownloads: true, portoLayers: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			env := helpers.PrepareEnv(t, "dq")
			alias := helpers.GenerateAlias()
			root := env.StrawberryRoot.Child(alias)
			_, err := env.YT.CreateNode(env.Ctx, root, yt.NodeMap, nil)
			require.NoError(t, err)
			_, err = env.YT.CreateObject(env.Ctx, yt.NodeAccessControlObject, &yt.CreateObjectOptions{Attributes: map[string]any{"name": alias, "namespace": "dq"}})
			require.NoError(t, err)
			var options map[string]any
			require.NoError(t, yson.Unmarshal(tc.options, &options))
			options["family"], options["stage"], options["active"], options["pool"] = "dq", "test", true, "dq"
			_, err = env.YT.CreateNode(env.Ctx, root.Child("speclet"), yt.NodeDocument, &yt.CreateNodeOptions{Attributes: map[string]any{"value": options}})
			require.NoError(t, err)
			var before map[string]any
			require.NoError(t, env.YT.GetNode(env.Ctx, root.Child("speclet"), &before, nil))
			config, err := strawberry.MergeConfigYSON(yson.RawValue(`{
				credentials = [{id="testing"; user="robot-dq-test"; token_env="DQ_INTEGRATION_YT_TOKEN"; clusters=["pythia";];};];
				allowed_file_path_prefixes = ["//custom";];
				allowed_layer_path_prefixes = ["//approved/layers";];
				default_speclet = {
					enable_porto="isolate";
					backend = {
						use_local_job_proxy_for_table_reads=%true;
						use_local_job_proxy_for_resource_downloads=%true;
					};
					operation_layers=["//layers/delta"; "//layers/base";];
					porto_layers=["//layers/task-runner";];
					binary_cypress_path="//bin/dq_service_process";
					yt_prefix="//dq/artifacts";
					yt_coordinator_prefix="//dq/cliques";
					enable_runtime_data=%false;
				};
			}`), tc.overrides)
			require.NoError(t, err)
			controller := dq.NewController(env.L.Logger(), env.YT, env.StrawberryRoot, "pythia", config)
			_, err = controller.UpdateState()
			require.NoError(t, err)
			client := &dqOperationCaptureClient{Client: env.YT}
			oplet := strawberry.NewOplet(strawberry.OpletOptions{
				AgentInfo: strawberry.AgentInfo{StrawberryRoot: env.StrawberryRoot, Family: "dq", Stage: "test"},
				Alias:     alias, Controller: controller, Logger: env.L.Logger(), SystemClient: client,
			})
			require.NoError(t, oplet.EnsureUpdatedFromCypress(env.Ctx))
			require.ErrorIs(t, oplet.EnsureOperationInValidState(env.Ctx), errDQOperationCaptured)
			task := client.spec["tasks"].(map[string]any)["yql_worker_1"].(map[string]any)
			require.Equal(t, "isolate", task["enable_porto"])
			if len(tc.layers) == 0 {
				require.NotContains(t, task, "layer_paths")
			} else {
				require.Equal(t, tc.layers, task["layer_paths"])
			}
			if tc.tableReads || tc.resourceDownloads {
				require.Equal(t, true, task["enable_rpc_proxy_in_job_proxy"])
			} else {
				require.NotContains(t, task, "enable_rpc_proxy_in_job_proxy")
			}
			files := task["file_paths"].([]ypath.Rich)
			require.Equal(t, ypath.Path(tc.binary), files[0].Path)
			if tc.portoLayers {
				require.Equal(t, ypath.Path("//layers/task-runner"), files[len(files)-1].Path)
			} else {
				require.Len(t, files, 2)
			}
			readArtifact := func(name string) []byte {
				r, err := env.YT.ReadFile(env.Ctx, root.JoinChild("artifacts", name), nil)
				require.NoError(t, err)
				defer r.Close()
				data, err := io.ReadAll(r)
				require.NoError(t, err)
				return data
			}
			var generated map[string]any
			require.NoError(t, yson.Unmarshal(readArtifact("dq_service_process.yson"), &generated))
			coordinator := generated["coordinator"].(map[string]any)
			backend := generated["backend"].(map[string]any)
			coordinationDir := root.Child("coordinator")
			require.Equal(t, coordinationDir.String(), coordinator["prefix"])
			var opaque bool
			require.NoError(t, env.YT.GetNode(env.Ctx, coordinationDir.Attr("opaque"), &opaque, nil))
			require.True(t, opaque)
			require.Equal(t, coordinator["prefix"], backend["prefix"])
			require.Equal(t, "//dq/artifacts", backend["upload_prefix"])
			require.Equal(t, tc.tableReads, backend["use_local_job_proxy_for_table_reads"])
			require.Equal(t, tc.resourceDownloads, backend["use_local_job_proxy_for_resource_downloads"])
			var after map[string]any
			require.NoError(t, env.YT.GetNode(env.Ctx, root.Child("speclet"), &after, nil))
			require.Equal(t, before, after, "controller defaults must not be written into the user speclet")
		})
	}
}

var _ yt.Client = (*dqOperationCaptureClient)(nil)
