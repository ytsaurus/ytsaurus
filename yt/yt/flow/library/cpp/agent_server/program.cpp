#include "program.h"

#include "bootstrap.h"
#include "config.h"

#include <yt/yt/library/fusion/service_directory.h>

#include <yt/yt/library/profiling/solomon/config.h>
#include <yt/yt/library/profiling/solomon/exporter.h>

#include <yt/yt/library/program/config.h>
#include <yt/yt/library/program/helpers.h>
#include <yt/yt/library/program/program.h>
#include <yt/yt/library/program/program_config_mixin.h>
#include <yt/yt/library/program/program_pdeathsig_mixin.h>
#include <yt/yt/library/program/program_setsid_mixin.h>

#include <yt/yt/core/concurrency/scheduler.h>

#include <util/system/thread.h>

namespace NYT::NFlow::NAgentServer {

////////////////////////////////////////////////////////////////////////////////

struct TFlowAgentProgramConfig
    : public TFlowAgentBootstrapConfig
    , public TSingletonsConfig
{
    NProfiling::TSolomonExporterConfigPtr SolomonExporter;

    REGISTER_YSON_STRUCT(TFlowAgentProgramConfig);

    static void Register(TRegistrar registrar)
    {
        registrar.Parameter("solomon_exporter", &TThis::SolomonExporter)
            .DefaultNew();
    }
};

DEFINE_REFCOUNTED_TYPE(TFlowAgentProgramConfig)

// Deliberately not a TServerProgram: yt/yt/library/server_program depends on modules
// outside the directories that Flow is allowed to depend on.
class TFlowAgentProgram
    : public virtual TProgram
    , public TProgramPdeathsigMixin
    , public TProgramSetsidMixin
    , public TProgramConfigMixin<TFlowAgentProgramConfig>
{
public:
    TFlowAgentProgram()
        : TProgramPdeathsigMixin(Opts_)
        , TProgramSetsidMixin(Opts_)
        , TProgramConfigMixin<TFlowAgentProgramConfig>(Opts_)
    { }

private:
    void DoRun() final
    {
        TThread::SetCurrentThreadName("FlowAgentProg");

        RunMixinCallbacks();

        ConfigureUids();
        ConfigureIgnoreSigpipe();
        ConfigureCrashHandler();
        ConfigureExitZeroOnSigterm();
        ConfigureAllocator();

        auto config = GetConfig();
        ConfigureSingletons(config);

        auto serviceDirectory = NFusion::CreateServiceDirectory();
        auto solomonExporter = New<NProfiling::TSolomonExporter>(config->SolomonExporter);
        solomonExporter->Start();
        serviceDirectory->RegisterService(solomonExporter);

        auto bootstrap = CreateFlowAgentBootstrap(config, GetConfigNode(), serviceDirectory);
        NConcurrency::WaitFor(bootstrap->Run())
            .ThrowOnError();

        Sleep(TDuration::Max());
        YT_ABORT();
    }
};

////////////////////////////////////////////////////////////////////////////////

void RunFlowAgentProgram(int argc, const char** argv)
{
    TFlowAgentProgram().Run(argc, argv);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow::NAgentServer
