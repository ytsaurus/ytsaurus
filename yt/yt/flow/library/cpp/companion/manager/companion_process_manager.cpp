#include "companion_process_manager.h"

#include "companion_entrypoint.h"

#include <yt/yt/flow/library/cpp/companion/client/config.h>

#include <yt/yt/flow/library/cpp/status_profiler/status_profiler.h>

#include <yt/yt/core/misc/fs.h>
#include <yt/yt/library/process/process.h>

namespace NYT::NFlow::NCompanion {

////////////////////////////////////////////////////////////////////////////////

TCompanionProcessManager::TCompanionProcessManager(
    const IInvokerPtr& invoker,
    const ICompanionClientPtr& companionClient,
    const TExponentialBackoffOptions& backoffOptions,
    const TDuration restartDelay,
    const TDuration healthCheckInterval,
    const TDuration startupGracePeriod,
    const TDuration metricsCollectionInterval,
    const NLogging::TLogger logger,
    const NProfiling::TProfiler profiler,
    const IStatusProfilerPtr& statusProfiler,
    const TCompanionEntrypointPtr& entrypoint,
    TCompanionExecutionConfigPtr companionConfig,
    std::shared_ptr<TTempDir> socketDirectory)
    : TProcessManagerBase(
        invoker,
        companionClient,
        backoffOptions,
        restartDelay,
        healthCheckInterval,
        startupGracePeriod,
        metricsCollectionInterval,
        logger,
        profiler,
        statusProfiler,
        std::move(companionConfig),
        std::move(socketDirectory))
    , Entrypoint_(entrypoint)
{ }

////////////////////////////////////////////////////////////////////////////////

void TCompanionProcessManager::ValidateParameters() const
{
    THROW_ERROR_EXCEPTION_UNLESS(Entrypoint_,
        "Companion entrypoint is not configured");
    THROW_ERROR_EXCEPTION_UNLESS(!Entrypoint_->Executable.empty(),
        "Companion entrypoint executable is empty");
    if (!NFS::Exists(Entrypoint_->Executable)) {
        THROW_ERROR_EXCEPTION("Companion entrypoint executable does not exist")
            .With("executable", Entrypoint_->Executable);
    }
}

////////////////////////////////////////////////////////////////////////////////

TIntrusivePtr<TProcessBase> TCompanionProcessManager::CreateProcessIncarnation(const TCompanionExecutionConfigPtr& config)
{
    YT_TLOG_INFO("Spawning companion process")
        .With("Executable", Entrypoint_->Executable)
        .With("Args", Entrypoint_->Args)
        .With("CompanionPort", config->Port)
        .With("UnixDomainSocketPath", config->UnixDomainSocketPath);

    auto process = CreateProcessWithEnvironment(Entrypoint_->Executable, Entrypoint_->Env, config);
    process->AddArguments(Entrypoint_->Args);
    return process;
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow::NCompanion
