#include "simple_runner_program.h"

#include "debug_build_warning.h"
#include "init.h"
#include "public.h"
#include "root_clients_cache.h"

#include <yt/yt/flow/library/cpp/common/internal_urls.h>
#include <yt/yt/flow/library/cpp/common/process_function_graph.h>
#include <yt/yt/flow/library/cpp/common/registry.h>
#include <yt/yt/flow/library/cpp/common/spec.h>
#include <yt/yt/flow/library/cpp/common/yson_message.h>
#include <yt/yt/flow/library/cpp/pipeline_helpers/flow_execute/flow_execute.h>
#include <yt/yt/flow/library/cpp/pipeline_helpers/pipeline.h>

#include <yt/yt/client/api/client.h>
#include <yt/yt/client/api/connection.h>
#include <yt/yt/client/api/options.h>

#include <yt/yt/core/concurrency/scheduler_api.h>
#include <yt/yt/core/logging/log_manager.h>
#include <yt/yt/core/net/address.h>

#include <yt/yt/library/program/program.h>
#include <yt/yt/library/program/program_config_mixin.h>

#include <library/cpp/colorizer/colors.h>
#include <library/cpp/iterator/concatenate.h>

#include <util/system/env.h>

namespace NYT::NFlow {

using namespace NYTree;
using namespace NLogging;

////////////////////////////////////////////////////////////////////////////////

namespace {

// Prints the pipeline graph URL in the YT UI as a colored, framed banner so the user can quickly
// open the running pipeline. Skipped when the cluster name cannot be inferred (e.g. a local
// cluster) or the UI prefix is not configured (open-source build).
void PrintPipelineUiUrl(const std::string& clusterUrl, const NYPath::TYPath& path)
{
    const std::string_view ytUrlPrefix = NInternalUrls::YtUrlPrefix;
    auto clusterName = NNet::InferYTClusterFromClusterUrl(clusterUrl);
    if (ytUrlPrefix.empty() || !clusterName || clusterName->empty()) {
        return;
    }

    auto url = Format("%v%v/flows/graph?path=%v", ytUrlPrefix, *clusterName, path);

    const auto& colors = NColorizer::StdErr();
    static constexpr TStringBuf frame = "========================================================================";
    Cerr << '\n'
         << frame << '\n'
         << colors.LightGreenColor() << "  Pipeline UI: " << url << colors.OldColor() << '\n'
         << frame << Endl;
}

} // namespace

////////////////////////////////////////////////////////////////////////////////

void TSimpleRunnerConfig::Register(TRegistrar registrar)
{
    registrar.Parameter("cluster_url", &TThis::ClusterUrl);
    registrar.Parameter("proxy_role", &TThis::ProxyRole);
    registrar.Parameter("path", &TThis::Path);
    registrar.Parameter("clients_cache", &TThis::ClientsCache)
        .DefaultNew();
    registrar.Parameter("clients_cache_factory", &TThis::ClientsCacheFactory)
        .Default();
    registrar.Parameter("spec", &TThis::Spec);
    registrar.Parameter("dynamic_spec", &TThis::DynamicSpec)
        .DefaultNew();
    registrar.Parameter("abort_on_unrecognized_options", &TThis::AbortOnUnrecognizedOptions)
        .Default(false);
    registrar.Parameter("abort_on_specs_parseability_error", &TThis::AbortOnSpecsParseabilityErrors)
        .Default(false);
    registrar.Parameter("vanilla", &TThis::Vanilla)
        .Default();
    registrar.Parameter("set_flow_core_target", &TThis::SetFlowCoreTarget)
        .Default(true);
    registrar.Parameter("direct_controller_commands", &TThis::DirectControllerCommands)
        .DefaultNew();
}

////////////////////////////////////////////////////////////////////////////////

TSimpleRunnerProgram::TSimpleRunnerProgram()
    : TSimpleRunnerProgram(TPrepareSpecCallback{})
{ }

TSimpleRunnerProgram::TSimpleRunnerProgram(TSimpleRunnerProgram::TPrepareSpecCallback prepareSpecCallback)
    : TProgramConfigMixin(Opts_)
    , Logger(TLogger("SimpleRunner"))
    , PrepareSpecCallback_(std::move(prepareSpecCallback))
{
    Opts_.AddLongOption("skip-set-flow-core-target",
        "One-shot override: do not set FlowCoreTarget on this invocation, "
        "overrides value of set_flow_core_target config field.")
        .NoArgument()
        .StoreValue(&SkipSetFlowCoreTarget_, true);
    Opts_.AddLongOption("validate-only",
        "Validate the pipeline spec and exit.")
        .NoArgument()
        .StoreValue(&ValidateOnly_, true);
    Opts_.AddLongOption("dump-config",
        "Print the prepared static pipeline spec to stdout as YSON and exit before connecting to YT.")
        .NoArgument()
        .StoreValue(&DumpConfig_, true);
    Opts_.MutuallyExclusive("validate-only", "dump-config");
}

void TSimpleRunnerProgram::DoRun()
{
    THROW_ERROR_EXCEPTION_IF(
        std::getenv(FlowModeEnvVarName.data()),
        "TSimpleRunnerProgram must not run with %v set; this is the Runner role",
        FlowModeEnvVarName);

    RunMixinCallbacks();
    ConfigureCrashHandler();

    TLogManager::Get()->ConfigureFromEnv();

    auto config = GetConfig();
    ConfigureSingletons(config);

    MaybeLogSlowBuild(Logger);

    if (config->AbortOnUnrecognizedOptions) {
        AbortOnUnrecognizedOptions(Logger(), config);
    } else {
        WarnForUnrecognizedOptions(Logger(), config);
    }

    if (PrepareSpecCallback_) {
        PrepareSpecCallback_(config->Spec, config->DynamicSpec);
    }
    ResolveProcessFunctionGraphs(config->Spec);

    if (DumpConfig_) {
        Cout << ConvertToYsonString(config->Spec, NYson::EYsonFormat::Pretty).ToString() << Endl;
        return;
    }

    NYPath::TRichYPath pipelinePath(config->Path);
    pipelinePath.SetCluster(config->ClusterUrl);

    auto clientsCache = CreateRootClientsCache({
        .PipelinePath = pipelinePath,
        .ClientsCacheConfig = config->ClientsCache,
        .ProxyRole = config->ProxyRole,
        .ClientOptions = NApi::GetClientOptionsFromEnvStatic(),
        .Parameters = config->ClientsCacheFactory,
    });

    auto client = clientsCache->GetClient(config->ClusterUrl);
    THROW_ERROR_EXCEPTION_UNLESS(client,
        "Root clients cache returned no client for cluster %Qv",
        config->ClusterUrl);

    {
        const TSpecValidationContext validationContext(client->GetConnection()->GetClusterName());

        {
            auto specErrors = TRegistry::Get()->ValidatePipelineSpecParseability(ConvertTo<IMapNodePtr>(config->Spec), /*parsedParameters*/ nullptr, validationContext);
            auto dynamicSpecErrors = TRegistry::Get()->ValidateDynamicPipelineSpecParseability(config->Spec, ConvertTo<IMapNodePtr>(config->DynamicSpec));
            for (const auto& error : Concatenate(specErrors, dynamicSpecErrors)) {
                YT_TLOG_ERROR("Found specs parseability error")
                    .With(error);
            }
            if (config->AbortOnSpecsParseabilityErrors && specErrors.size() + dynamicSpecErrors.size() > 0) {
                YT_ABORT(Format("Found specs parseability errors (ErrorCount: %v)", specErrors.size() + dynamicSpecErrors.size()));
            }
        }

        // Validate the full spec before any side effects (vanilla operation submission, prior-op
        // shutdown, pipeline spec update) so an invalid spec fails fast with nothing changed.
        // The pipeline cluster is the one #RunPipeline() validates with: the client's cluster name.
        ValidatePipelineSpec(config->Spec, validationContext);
        ValidateDynamicPipelineSpec(config->DynamicSpec);
        ValidateProcessFunctionGraphDynamicSpec(config->Spec, config->DynamicSpec);
    }

    if (ValidateOnly_) {
        YT_TLOG_INFO("Pipeline spec is valid; exiting without side effects because run with --validate-only");
        return;
    }

    TFlowExecuteTarget target(client, config->DirectControllerCommands);
    if (target.IsDirect()) {
        YT_TLOG_INFO("Pipeline commands go directly to the leader controller")
            .With("Pipeline", pipelinePath);
    }

    std::optional<TVanillaOperationHandle> vanillaOperation;
    if (config->Vanilla && config->Vanilla->Enable) {
        config->Vanilla->Controller->PortCount = NDetail::GetVanillaControllerPortCount(
            config->Vanilla->Controller->PortCount,
            config->Spec);
        vanillaOperation = LaunchInVanillaJob(
            pipelinePath,
            config->ProxyRole,
            config->Vanilla,
            clientsCache,
            config->DirectControllerCommands);
    }

    bool setFlowCoreTarget = true;
    if (!config->SetFlowCoreTarget) {
        YT_TLOG_WARNING(
            "FlowCoreTarget will not be updated because set_flow_core_target=%false in runner config; "
            "the pipeline is left without zombie-process protection");
        setFlowCoreTarget = false;
    } else if (SkipSetFlowCoreTarget_) {
        YT_TLOG_WARNING(
            "FlowCoreTarget will not be updated because --skip-set-flow-core-target was passed; "
            "the pipeline is left without zombie-process protection");
        setFlowCoreTarget = false;
    }

    RunPipeline(
        target,
        config->Path,
        config->Spec,
        config->DynamicSpec,
        setFlowCoreTarget,
        /*graceful*/ {},
        DefaultWaitPipelineTimeout,
        /*enablePipelineStopOrPause*/ true,
        vanillaOperation);

    PrintPipelineUiUrl(config->ClusterUrl, config->Path);

    if (FromString<bool>(GetEnv("YT_FLOW_WAIT", "1"))) {
        WaitPipeline(target, pipelinePath, DefaultWaitPipelineTimeout, vanillaOperation);
    }
}

////////////////////////////////////////////////////////////////////////////////

void TSimpleSpecBuilder::operator()(const TPipelineSpecPtr& spec, const TDynamicPipelineSpecPtr& /*dynamicSpec*/)
{
    for (const auto& [streamId, streamSpec] : Streams_) {
        if (spec->Streams.contains(streamId)) {
            THROW_ERROR_EXCEPTION("Spec already contains spec for stream %Qv", streamId);
        }
        spec->Streams[streamId] = streamSpec;
    }
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow
