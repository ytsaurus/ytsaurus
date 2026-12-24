package runner

import (
	"fmt"
	"os"
	"testing"

	"github.com/stretchr/testify/require"

	"go.ytsaurus.tech/yt/go/schema"
	"go.ytsaurus.tech/yt/go/yson"
)

func TestParseArgsDumpConfig(t *testing.T) {
	args, err := ParseArgs([]string{"pipeline", "--dump-config", "--config", "pipeline.yson"})
	require.NoError(t, err)
	require.True(t, args.DumpConfig)
	_, err = ParseArgs([]string{"pipeline", "--dump-config=false", "--config", "pipeline.yson"})
	require.Error(t, err)
}

func TestParseArgsAcceptsSeparateValues(t *testing.T) {
	args, err := ParseArgs([]string{"my_pipeline", "--config", "pipeline.yson", "--flow-bin", "/bin/flow_server"})
	require.NoError(t, err)
	require.Equal(t, Args{ConfigPath: "pipeline.yson", FlowBin: "/bin/flow_server"}, args)
}

func TestParseArgsAcceptsInlineValues(t *testing.T) {
	args, err := ParseArgs([]string{"my_pipeline", "--config=pipeline.yson", "--flow-bin=/bin/flow_server"})
	require.NoError(t, err)
	require.Equal(t, Args{ConfigPath: "pipeline.yson", FlowBin: "/bin/flow_server"}, args)
}

func TestParseArgsSkipsUnknownFlags(t *testing.T) {
	args, err := ParseArgs([]string{
		"my_pipeline",
		"--verbose",
		"--config", "pipeline.yson",
		"--threads=8",
		"--flow-bin", "/bin/flow_server",
	})
	require.NoError(t, err)
	require.Equal(t, "pipeline.yson", args.ConfigPath)
	require.Equal(t, "/bin/flow_server", args.FlowBin)
}

func TestParseArgsRequiresConfig(t *testing.T) {
	_, err := ParseArgs([]string{"my_pipeline", "--flow-bin", "/bin/flow_server"})
	require.ErrorIs(t, err, ErrMissingConfig)
}

func TestParseArgsLeavesFlowBinOptional(t *testing.T) {
	args, err := ParseArgs([]string{"my_pipeline", "--config", "pipeline.yson"})
	require.NoError(t, err)
	require.Equal(t, Args{ConfigPath: "pipeline.yson"}, args)
}

func TestResolveFlowBinPrefersExplicitFlag(t *testing.T) {
	t.Setenv(FlowBinEnvVar, "/env/flow_server")

	flowBin, err := ResolveFlowBin("/flag/flow_server")
	require.NoError(t, err)
	require.Equal(t, "/flag/flow_server", flowBin)
}

func TestResolveFlowBinTakesEnvVar(t *testing.T) {
	t.Setenv(FlowBinEnvVar, "/env/flow_server")

	flowBin, err := ResolveFlowBin("")
	require.NoError(t, err)
	require.Equal(t, "/env/flow_server", flowBin)
}

func TestResolveFlowBinFailsWithoutFlagAndEnvVar(t *testing.T) {
	t.Setenv(FlowBinEnvVar, "")
	require.NoError(t, os.Unsetenv(FlowBinEnvVar))

	_, err := ResolveFlowBin("")
	require.ErrorIs(t, err, ErrMissingFlowBin)
	require.ErrorContains(t, err, "--flow-bin")
	require.ErrorContains(t, err, FlowBinEnvVar)
}

func TestResolveFlowBinTreatsEmptyEnvVarAsUnset(t *testing.T) {
	t.Setenv(FlowBinEnvVar, "")

	_, err := ResolveFlowBin("")
	require.ErrorIs(t, err, ErrMissingFlowBin)
}

func TestParseArgsRejectsDanglingFlag(t *testing.T) {
	_, err := ParseArgs([]string{"my_pipeline", "--config"})
	require.ErrorContains(t, err, "expects a value")
}

const vanillaConfigYSON = `{
	vanilla = {
		enable = %true;
	};
	spec = {
		resources = {
			CompanionManager = {
				resource_class_name = "NYT::NFlow::NCompanion::TCompanionManager";
				parameters = {
					run_process = %false;
				};
			};
			Throttler = {
				resource_class_name = "NYT::NFlow::TDistributedThrottler";
				parameters = {
					limit = 100;
				};
			};
		};
	};
}`

func enrichToMap(t *testing.T, config string, companionPath string) map[string]any {
	t.Helper()

	extended, err := Enrich([]byte(config), companionPath, nil)
	require.NoError(t, err)

	var out map[string]any
	require.NoError(t, yson.Unmarshal(extended, &out))
	return out
}

func resourceParameters(t *testing.T, config map[string]any, id string) map[string]any {
	t.Helper()

	resources, ok := asMap(asMap2(t, config, "spec")["resources"])
	require.True(t, ok)
	resource, ok := asMap(resources[id])
	require.True(t, ok)
	parameters, ok := asMap(resource["parameters"])
	require.True(t, ok)
	return parameters
}

func asMap2(t *testing.T, node map[string]any, key string) map[string]any {
	t.Helper()

	m, ok := asMap(node[key])
	require.True(t, ok)
	return m
}

func TestEnrichPointsCompanionResourceAtShippedBinary(t *testing.T) {
	config := enrichToMap(t, vanillaConfigYSON, "/build/my_pipeline")

	parameters := resourceParameters(t, config, "CompanionManager")
	require.Equal(t, map[string]any{"executable": "./" + CompanionFileName}, asMap2(t, parameters, "entrypoint"))
	require.Equal(t, true, yson.ValueOf(parameters["run_process"]))
}

func TestEnrichShipsThePipelineBinary(t *testing.T) {
	config := enrichToMap(t, vanillaConfigYSON, "/build/my_pipeline")

	worker := asMap2(t, asMap2(t, config, "vanilla"), "worker")
	localFiles := asMap2(t, worker, "local_files")
	require.Equal(t, "/build/my_pipeline", yson.ValueOf(localFiles[CompanionFileName]))
	require.EqualValues(t, companionWorkerPortCount, yson.ValueOf(worker["port_count"]))
}

func TestEnrichReservesCompanionPort(t *testing.T) {
	for _, portCount := range []int{1, 2, companionWorkerPortCount, 5} {
		t.Run(fmt.Sprint(portCount), func(t *testing.T) {
			config := enrichToMap(t, fmt.Sprintf(`{
				vanilla = {
					enable = %%true;
					worker = {
						port_count = %d;
					};
				};
				spec = {
					resources = {
						CompanionManager = {
							resource_class_name = "NYT::NFlow::NCompanion::TCompanionManager";
						};
					};
				};
			}`, portCount), "/build/my_pipeline")

			worker := asMap2(t, asMap2(t, config, "vanilla"), "worker")
			expected := portCount
			if expected < companionWorkerPortCount {
				expected = companionWorkerPortCount
			}
			require.EqualValues(t, expected, yson.ValueOf(worker["port_count"]))
		})
	}
}

func TestEnrichLeavesOtherResourcesAlone(t *testing.T) {
	config := enrichToMap(t, vanillaConfigYSON, "/build/my_pipeline")

	parameters := resourceParameters(t, config, "Throttler")
	require.NotContains(t, parameters, "entrypoint")
	require.NotContains(t, parameters, "run_process")
	require.EqualValues(t, 100, yson.ValueOf(parameters["limit"]))
}

func TestEnrichIgnoresNonVanillaLaunch(t *testing.T) {
	for name, config := range map[string]string{
		"no vanilla block": `{spec = {resources = {CompanionManager = {resource_class_name = "NYT::NFlow::NCompanion::TCompanionManager"; parameters = {}}}}}`,
		"vanilla disabled": `{vanilla = {enable = %false}; spec = {resources = {CompanionManager = {resource_class_name = "NYT::NFlow::NCompanion::TCompanionManager"; parameters = {}}}}}`,
	} {
		t.Run(name, func(t *testing.T) {
			enriched := enrichToMap(t, config, "/build/my_pipeline")

			parameters := resourceParameters(t, enriched, "CompanionManager")
			require.NotContains(t, parameters, "entrypoint")
			require.NotContains(t, parameters, "run_process")
		})
	}
}

func TestEnrichCreatesMissingParameters(t *testing.T) {
	config := enrichToMap(t, `{
		vanilla = {enable = %true};
		spec = {resources = {CompanionManager = {
			resource_class_name = "NYT::NFlow::NCompanion::TCompanionManager";
		}}};
	}`, "/build/my_pipeline")

	parameters := resourceParameters(t, config, "CompanionManager")
	require.Equal(t, map[string]any{"executable": "./" + CompanionFileName}, asMap2(t, parameters, "entrypoint"))
}

func localFiles(t *testing.T, config map[string]any) map[string]any {
	t.Helper()

	worker := asMap2(t, asMap2(t, config, "vanilla"), "worker")
	files, _ := asMap(worker["local_files"])
	return files
}

func TestEnrichKeepsDeclaredEntrypointAndShipsNothing(t *testing.T) {
	config := enrichToMap(t, `{
		vanilla = {enable = %true};
		spec = {resources = {CompanionManager = {
			resource_class_name = "NYT::NFlow::NCompanion::TCompanionManager";
			parameters = {entrypoint = {executable = "/app/pipeline/companion"; args = ["--verbose"]}};
		}}};
	}`, "/build/my_pipeline")

	parameters := resourceParameters(t, config, "CompanionManager")
	require.Equal(t,
		map[string]any{"executable": "/app/pipeline/companion", "args": []any{"--verbose"}},
		asMap2(t, parameters, "entrypoint"))
	require.Equal(t, true, yson.ValueOf(parameters["run_process"]))
	require.NotContains(t, localFiles(t, config), CompanionFileName)
	worker := asMap2(t, asMap2(t, config, "vanilla"), "worker")
	require.EqualValues(t, companionWorkerPortCount, yson.ValueOf(worker["port_count"]))
}

func TestEnrichShipsForUndeclaredEntrypoint(t *testing.T) {
	for name, entrypoint := range map[string]string{
		"blank executable":   `{executable = "  "}`,
		"shipped executable": `{executable = "./go_companion"}`,
		"no executable":      `{args = ["--verbose"]}`,
	} {
		t.Run(name, func(t *testing.T) {
			config := enrichToMap(t, fmt.Sprintf(`{
				vanilla = {enable = %%true};
				spec = {resources = {CompanionManager = {
					resource_class_name = "NYT::NFlow::NCompanion::TCompanionManager";
					parameters = {entrypoint = %s};
				}}};
			}`, entrypoint), "/build/my_pipeline")

			parameters := resourceParameters(t, config, "CompanionManager")
			require.Equal(t, map[string]any{"executable": "./" + CompanionFileName}, asMap2(t, parameters, "entrypoint"))
			require.Equal(t, "/build/my_pipeline", yson.ValueOf(localFiles(t, config)[CompanionFileName]))
		})
	}
}

func TestEnrichShipsOnceForMixedSpec(t *testing.T) {
	config := enrichToMap(t, `{
		vanilla = {enable = %true};
		spec = {resources = {
			Declared = {
				resource_class_name = "NYT::NFlow::NCompanion::TCompanionManager";
				parameters = {entrypoint = {executable = "/app/pipeline/companion"}};
			};
			Undeclared = {
				resource_class_name = "NYT::NFlow::NCompanion::TCompanionManager";
			};
		}};
	}`, "/build/my_pipeline")

	require.Equal(t,
		map[string]any{"executable": "/app/pipeline/companion"},
		asMap2(t, resourceParameters(t, config, "Declared"), "entrypoint"))
	require.Equal(t,
		map[string]any{"executable": "./" + CompanionFileName},
		asMap2(t, resourceParameters(t, config, "Undeclared"), "entrypoint"))
	require.Equal(t, map[string]any{CompanionFileName: "/build/my_pipeline"}, localFiles(t, config))
}

func TestEnrichRejectsNonMapConfig(t *testing.T) {
	_, err := Enrich([]byte(`[1;2;3]`), "/build/my_pipeline", nil)
	require.ErrorIs(t, err, ErrMalformedConfig)
}

func TestEnrichRejectsMalformedYSON(t *testing.T) {
	_, err := Enrich([]byte(`{unterminated =`), "/build/my_pipeline", nil)
	require.Error(t, err)
}

func TestEnrichLeavesMissingSpecAbsent(t *testing.T) {
	registered := map[string]schema.Schema{"visits": {}}
	extended, err := Enrich([]byte(`{vanilla = {enable = %true}}`), "/build/my_pipeline", registered)
	require.NoError(t, err)

	var config map[string]any
	require.NoError(t, yson.Unmarshal(extended, &config))
	require.NotContains(t, config, "spec")
	worker := asMap2(t, asMap2(t, config, "vanilla"), "worker")
	require.NotContains(t, worker, "local_files")
}

func TestEnrichAddsRegisteredStreamSchemas(t *testing.T) {
	registered := map[string]schema.Schema{
		"visits": {
			Columns: []schema.Column{{Name: "key", Type: schema.TypeString}},
		},
	}

	extended, err := Enrich([]byte(`{
		spec = {
			streams = <version = 1>{
				keys = {schema = []};
				visits = <owner = "test">{};
			};
		};
	}`), "/build/my_pipeline", registered)
	require.NoError(t, err)

	var config map[string]any
	require.NoError(t, yson.Unmarshal(extended, &config))
	spec := asMap2(t, config, "spec")
	require.Equal(t, int64(1), yson.AttrsOf(spec["streams"])["version"])
	streams := asMap2(t, spec, "streams")
	require.Equal(t, "test", yson.AttrsOf(streams["visits"])["owner"])
	visits := asMap2(t, streams, "visits")

	var got schema.Schema
	raw, err := yson.Marshal(visits["schema"])
	require.NoError(t, err)
	require.NoError(t, yson.Unmarshal(raw, &got))
	require.Equal(t, registered["visits"].Columns, got.Columns)
	require.Contains(t, streams, "keys")
}

func TestEnrichKeepsMatchingConfiguredStreamSchema(t *testing.T) {
	registered := map[string]schema.Schema{
		"visits": {
			Columns: []schema.Column{{Name: "key", Type: schema.TypeString}},
		},
	}

	_, err := Enrich([]byte(`{
		spec = {
			streams = {
				visits = {
					schema = [{name = key; type = utf8}];
				};
			};
		};
	}`), "/build/my_pipeline", registered)
	require.NoError(t, err)
}

func TestEnrichRejectsConflictingConfiguredStreamSchema(t *testing.T) {
	registered := map[string]schema.Schema{
		"visits": {
			Columns: []schema.Column{{Name: "key", Type: schema.TypeString}},
		},
	}

	_, err := Enrich([]byte(`{
		spec = {
			streams = {
				visits = {
					schema = [{name = key; type = int64}];
				};
			};
		};
	}`), "/build/my_pipeline", registered)
	require.ErrorIs(t, err, ErrStreamSchemaConflict)
}

func TestEnrichPreservesRequiredColumnsOfRegisteredSchema(t *testing.T) {
	registered := map[string]schema.Schema{
		"visits": {
			Columns: []schema.Column{{Name: "data", Type: schema.TypeBytes, Required: true}},
		},
	}

	extended, err := Enrich([]byte(`{spec = {}}`), "/build/my_pipeline", registered)
	require.NoError(t, err)

	var config map[string]any
	require.NoError(t, yson.Unmarshal(extended, &config))
	visits := asMap2(t, asMap2(t, asMap2(t, config, "spec"), "streams"), "visits")

	var got schema.Schema
	raw, err := yson.Marshal(visits["schema"])
	require.NoError(t, err)
	require.NoError(t, yson.Unmarshal(raw, &got))
	require.Equal(t, registered["visits"].Columns, got.Columns)
}

func TestEnrichExplainsStreamSchemaConflict(t *testing.T) {
	for name, testCase := range map[string]struct {
		configured string
		expected   string
	}{
		"type mismatch": {
			configured: `[{name = data; type = string; required = %true}]`,
			expected:   `column "data" is string in the pipeline config but optional<string> in the schema registered by the Go program`,
		},
		"missing in config": {
			configured: `[]`,
			expected:   `column "data" is registered by the Go program but missing from the pipeline config`,
		},
		"missing in registered": {
			configured: `[{name = data; type = string}; {name = extra; type = int64}]`,
			expected:   `column "extra" is declared in the pipeline config but not registered by the Go program`,
		},
	} {
		t.Run(name, func(t *testing.T) {
			registered := map[string]schema.Schema{
				"visits": {
					Columns: []schema.Column{{Name: "data", Type: schema.TypeBytes}},
				},
			}

			_, err := Enrich([]byte(fmt.Sprintf(`{
				spec = {
					streams = {
						visits = {
							schema = %s;
						};
					};
				};
			}`, testCase.configured)), "/build/my_pipeline", registered)
			require.ErrorIs(t, err, ErrStreamSchemaConflict)
			require.ErrorContains(t, err, testCase.expected)
		})
	}
}
