#include <yt/yt/flow/library/cpp/runner/vanilla_launcher.h>

#include <yt/yt/library/program/program.h>

#include <util/stream/output.h>

#include <util/system/env.h>

#include <chrono>
#include <thread>

namespace NYT::NFlow {

////////////////////////////////////////////////////////////////////////////////

class TVanillaLauncherProgram
    : public TProgram
{
public:
    TVanillaLauncherProgram()
    {
        Opts_.AddLongOption("cluster", "Runtime YT cluster")
            .StoreResult(&Cluster_)
            .Required();
        Opts_.AddLongOption("transaction-id", "User transaction ID")
            .StoreResult(&TransactionId_)
            .Required();
    }

protected:
    void DoRun() override
    {
        NYPath::TRichYPath pipelinePath("//tmp/pipeline");
        pipelinePath.SetCluster(Cluster_);

        TFlowVanillaOptions options;
        options.TransactionId = NTransactionClient::TTransactionId::FromString(TransactionId_);
        options.NodeConfig = BuildDefaultVanillaNodeConfig(
            pipelinePath,
            /*proxyRole*/ std::nullopt,
            /*portCount*/ std::nullopt);
        options.Controller.JobCount = 1;
        options.Controller.CpuLimit = 1;
        options.Controller.MemoryLimit = 1_GB;
        options.Worker = options.Controller;
        options.SecureVault["YT_TOKEN"] = "test-token";
        options.CachePath = "//tmp/vanilla_launcher_cache/files";

        Cout << StartFlowVanillaOperation(options) << Endl;
    }

private:
    std::string Cluster_;
    std::string TransactionId_;
};

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow

int main(int argc, const char** argv)
{
    // This branch runs inside a YT job; keep running until the operation is aborted.
    if (!GetEnv("YT_FLOW_MODE").empty()) {
        while (true) {
            std::this_thread::sleep_for(std::chrono::hours(1));
        }
    }

    return NYT::NFlow::TVanillaLauncherProgram().Run(argc, argv);
}
