#include "yql_ytflow_worker_runner.h"

#include <library/cpp/yson/node/node_io.h>
#include <library/cpp/yt/memory/new.h>

#include <yql/essentials/providers/common/proto/static_gateways_config.pb.h>
#include <yql/essentials/utils/log/log.h>
#include <yql/essentials/utils/yql_panic.h>

#include <util/stream/file.h>
#include <util/system/shellcommand.h>
#include <util/system/tempfile.h>


namespace NYql::NYtflow {

namespace {

class TYtflowWorkerRunner
    : public IYtflowWorkerRunner
{
public:
    explicit TYtflowWorkerRunner(std::shared_ptr<TYtflowStaticGatewayConfig> config)
        : Config_(std::move(config))
    { }

    NYT::TNode Run(
        const NYT::TNode& workerConfig,
        const THashMap<TString, TString>& environment) override
    {
        auto configFile = TTempFileHandle();

        {
            auto fileOutput = TFileOutput(configFile);

            NYT::NodeToYsonStream(
                workerConfig, &fileOutput, NYson::EYsonFormat::Pretty);
        }

        auto shellCommandOptions = TShellCommandOptions()
            .SetUseShell(false)
            .SetDetachSession(false);

        shellCommandOptions.Environment = environment;

        YQL_ENSURE(
            Config_ &&
            Config_->HasYtflowWorkerBin() &&
            !Config_->GetYtflowWorkerBin().empty(),
            "Static Ytflow.YtflowWorkerBin must be configured to launch a worker");

        auto shellCommand = TShellCommand(
            Config_->GetYtflowWorkerBin(),
            {"--config", configFile.Name()},
            std::move(shellCommandOptions));

        YQL_CLOG(INFO, ProviderYtflow)
            << "Starting command " << shellCommand.GetQuotedCommand()
            << " ...";

        shellCommand.Run();

        auto exitCode = shellCommand.GetExitCode().GetOrElse(0);

        YQL_CLOG(INFO, ProviderYtflow)
            << "Finished command " << shellCommand.GetQuotedCommand()
            << " with exit code " << exitCode;

        YQL_ENSURE(
            !exitCode,
            "Failure during command run, stderr: " << shellCommand.GetError());

        const auto& output = shellCommand.GetOutput();
        if (!output) {
            return NYT::TNode::CreateMap();
        }

        auto outputNode = NYT::NodeFromYsonString(output);
        YQL_ENSURE(outputNode.IsMap());

        return outputNode;
    }

private:
    const std::shared_ptr<TYtflowStaticGatewayConfig> Config_;
};

} // anonymous namespace

IYtflowWorkerRunnerPtr CreateYtflowWorkerRunner(
    std::shared_ptr<TYtflowStaticGatewayConfig> config)
{
    return NYT::New<TYtflowWorkerRunner>(std::move(config));
}

} // namespace NYql::NYtflow
