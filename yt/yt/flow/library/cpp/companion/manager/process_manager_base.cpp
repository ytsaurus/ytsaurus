#include "process_manager_base.h"

#include <yt/yt/flow/library/cpp/companion/client/config.h>

#include <yt/yt/flow/library/cpp/status_profiler/status_profiler.h>

#include <yt/yt/core/concurrency/periodic_executor.h>

#include <yt/yt/core/misc/fs.h>
#include <yt/yt/core/misc/proc.h>

#include <yt/yt/core/net/address.h>

#include <yt/yt/core/ytree/convert.h>
#include <yt/yt/library/process/process.h>

#include <library/cpp/yt/misc/guid.h>

#include <util/string/ascii.h>
#include <util/string/strip.h>
#include <util/system/env.h>
#include <util/system/getpid.h>
#include <util/system/mem_info.h>
#include <util/system/shellcommand.h>

namespace NYT::NFlow::NCompanion {

//////////////////////////////////////////////////////////////////////////////////

i64 SumProcessFamilyRss(
    int parentPid,
    const std::vector<int>& descendantPids,
    const std::function<i64(int)>& getRss)
{
    i64 totalRss = 0;
    try {
        totalRss += getRss(parentPid);
    } catch (const std::exception&) {
        // Parent vanished between sampling moments; descendants are still worth summing.
    }

    for (auto pid : descendantPids) {
        if (pid == parentPid) {
            continue;
        }
        try {
            totalRss += getRss(pid);
        } catch (const std::exception&) {
            // Single child died between the listing and the RSS read; skip it.
        }
    }
    return totalRss;
}

i64 SumCompanionFamilyRss(int parentPid)
{
    return SumProcessFamilyRss(
        parentPid,
        GetPidsUnderParent(parentPid),
        [] (int pid) {
            return static_cast<i64>(NMemInfo::GetMemInfo(pid).RSS);
        });
}

//////////////////////////////////////////////////////////////////////////////////

TProcessManagerBase::TProcessManagerBase(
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
    TCompanionExecutionConfigPtr companionConfig,
    std::shared_ptr<TTempDir> socketDirectory)
    : Invoker_(invoker)
    , CompanionClient_(companionClient)
    , SocketDirectory_(std::move(socketDirectory))
    , BackoffOptions_(backoffOptions)
    , RestartDelay_(restartDelay)
    , HealthCheckInterval_(healthCheckInterval)
    , StartupGracePeriod_(startupGracePeriod)
    , MetricsCollectionInterval_(metricsCollectionInterval)
    , HealthCheckExecutor_(New<NConcurrency::TPeriodicExecutor>(
        Invoker_,
        BIND(&TProcessManagerBase::CheckCompanionAvailability, MakeWeak(this)),
        HealthCheckInterval_))
    , MetricsCollectionExecutor_(New<NConcurrency::TPeriodicExecutor>(
        Invoker_,
        BIND(&TProcessManagerBase::CollectCompanionMetrics, MakeWeak(this)),
        MetricsCollectionInterval_))
    , CompanionConfig_(std::move(companionConfig))
    , Logger(logger)
    , Profiler_(profiler)
    , RestartCounter_(Profiler_.Counter("/restarts"))
    , MemoryUsageGauge_(Profiler_.Gauge("/memory_usage"))
    , ThreadCountGauge_(Profiler_.Gauge("/thread_count"))
    , ErrorState_(statusProfiler->ErrorState("/companion_process"))
{ }

//////////////////////////////////////////////////////////////////////////////////

void TProcessManagerBase::Start()
{
    {
        auto guard = Guard(Lock_);
        if (Started_) {
            YT_TLOG_DEBUG("Auto-restartable companion process already started");
            return;
        }
        Started_ = true;
        RestartOnStop_ = true;
    }

    if (const auto& socketPath = CompanionConfig_->UnixDomainSocketPath) {
        THROW_ERROR_EXCEPTION_UNLESS(SocketDirectory_,
            "Companion Unix domain socket directory is not configured");
#if defined(_linux_) || defined(_darwin_)
        NNet::TNetworkAddress::CreateUnixDomainSocketAddress(
            NFS::GetShortestPath(*socketPath));
#else
        THROW_ERROR_EXCEPTION("Companion Unix domain sockets are not supported on this platform");
#endif
    } else {
        ValidateCompanionPort();
        KillZombieProcessesOnPort();
    }

    YT_TLOG_DEBUG("Starting auto-restartable companion process");
    DoStart();

    // Start async health checks without waiting for the first response.
    HealthCheckExecutor_->Start();
    // Start async metrics collection.
    MetricsCollectionExecutor_->Start();
    YT_TLOG_DEBUG("Started successfully");
}

void TProcessManagerBase::Restart()
{
    {
        auto guard = Guard(Lock_);
        if (!Started_) {
            YT_TLOG_DEBUG("Auto-restartable companion process not started");
            return;
        }
        RestartOnStop_ = true;
    }
    StopIncarnation();
}

void TProcessManagerBase::Shutdown()
{
    try {
        {
            auto guard = Guard(Lock_);
            // Set RestartOnStop_ to false first to prevent any pending restarts.
            RestartOnStop_ = false;
            // Set Started_ to false to signal all loops and callbacks to exit.
            // This must be done before StopIncarnation() to ensure that:
            // 1. ScheduleRestart() callbacks will not start new processes.
            // 2. CheckCompanionAvailability() loop will exit.
            // 3. DoStart() will not create new processes.
            Started_ = false;
        }
        StopIncarnation();
        // #TCompanionManager's destructor calls this, and a resource is released inside a
        // context-switch-forbidden region, so waiting for an in-flight callback would crash.
        // The executors hold only weak references, so an outstanding one is harmless.
        YT_UNUSED_FUTURE(HealthCheckExecutor_->Stop());
        YT_UNUSED_FUTURE(MetricsCollectionExecutor_->Stop());
    } catch (const std::exception& ex) {
        YT_TLOG_ERROR("Failed to shutdown auto-restartable companion process")
            .With(ex);
    }
}

//////////////////////////////////////////////////////////////////////////////////

TFuture<void> TProcessManagerBase::GetProcessExitFuture()
{
    auto guard = Guard(Lock_);
    return ProcessExitFuture_;
}

//////////////////////////////////////////////////////////////////////////////////

TIntrusivePtr<TProcessBase> TProcessManagerBase::CreateProcessWithEnvironment(
    const std::string& executable,
    const THashMap<std::string, std::string>& extraEnvironment,
    const TCompanionExecutionConfigPtr& config)
{
    auto process = New<TSimpleProcess>(executable, /*copyEnv*/ false);

    // Spec values override inherited variables. The runtime config belongs to this incarnation.
    auto environment = extraEnvironment;
    IterateEnv([&] (TStringBuf name, TStringBuf value) {
        environment.emplace(std::string(name), std::string(value));
    });
    // Flow nodes accept case-insensitive roles, while companion SDKs expect canonical names.
    if (auto it = environment.find("YT_FLOW_MODE"); it != environment.end()) {
        if (AsciiEqualsIgnoreCase(it->second, "Worker")) {
            it->second = "Worker";
        } else if (AsciiEqualsIgnoreCase(it->second, "Controller")) {
            it->second = "Controller";
        }
    }
    environment["YT_FLOW_COMPANION_CONFIG"] = NYson::ConvertToYsonString(config, NYson::EYsonFormat::Text).ToString();
    // Do not log environment values: they may contain credentials.
    for (const auto& [name, value] : environment) {
        process->AddEnvVar(Format("%v=%v", name, value));
    }
    return process;
}

//////////////////////////////////////////////////////////////////////////////////

TFuture<void> TProcessManagerBase::HealthCheck()
{
    return BIND([this, weakThis = MakeWeak(this)] () {
        if (auto strongThis = weakThis.Lock()) {
            CompanionClient_->GetCompanionInfo();
        }
    })
        .AsyncVia(Invoker_)
        .Run();
}

/////////////////////////////////////////////////////////////////////////////////

void TProcessManagerBase::CheckCompanionAvailability()
{
    // A freshly spawned companion may not answer health checks immediately.
    // While it is starting up, failed checks are expected and must not restart it,
    // nor be reported as an error.
    while (IsStarted() && IsWithinStartupGracePeriod()) {
        auto resultOrError = NConcurrency::WaitFor(HealthCheck());
        if (resultOrError.IsOK()) {
            YT_TLOG_DEBUG("Received heartbeat from companion");
            ErrorState_->ClearError();
            return;
        }
        YT_TLOG_DEBUG("Health check failed within startup grace period, waiting for companion to start")
            .With("StartupGracePeriod", StartupGracePeriod_)
            .With(resultOrError);
        NConcurrency::TDelayedExecutor::WaitForDuration(BackoffOptions_.MinBackoff);
    }

    // The startup grace period is over: a failed health check now means the companion
    // is unhealthy and must be restarted, escalating the backoff on each attempt.
    auto backoffStrategy = TBackoffStrategy(BackoffOptions_);
    // A scheduled restart will handle failures before the next spawn. Until
    // then, keep its error instead of replacing it with a connection error.
    while (IsStarted() && !IsRestartPending()) {
        auto resultOrError = NConcurrency::WaitFor(HealthCheck());
        if (IsRestartPending()) {
            return;
        }
        if (resultOrError.IsOK()) {
            YT_TLOG_DEBUG("Received heartbeat from companion");
            ErrorState_->ClearError();
            return;
        }
        ErrorState_->SetError(resultOrError);
        if (backoffStrategy.Next()) {
            auto backoff = backoffStrategy.GetBackoff();
            YT_TLOG_WARNING("Restarting companion process after a failed health check")
                .With("Attempt", backoffStrategy.GetInvocationIndex())
                .With("MaxRestarts", backoffStrategy.GetInvocationCount())
                .With("SleepDuration", backoff);
            Restart();
            NConcurrency::TDelayedExecutor::WaitForDuration(backoff);
        } else {
            YT_TLOG_FATAL("Failed to connect to companion process")
                .With(resultOrError);
        }
    }
}

std::string TProcessManagerBase::GetSessionId()
{
    auto guard = Guard(Lock_);
    return SessionId_;
}

bool TProcessManagerBase::IsStarted()
{
    auto guard = Guard(Lock_);
    return Started_;
}

bool TProcessManagerBase::IsRestartPending()
{
    auto guard = Guard(Lock_);
    return ProcessExitFuture_ && (!CurrentProcess_ || ProcessExitFuture_.IsSet());
}

bool TProcessManagerBase::IsWithinStartupGracePeriod()
{
    auto guard = Guard(Lock_);
    if (!CurrentProcess_ || CurrentProcess_->IsFinished()) {
        // There is no live incarnation to wait for.
        return false;
    }
    auto incarnationAge = TInstant::Now() - IncarnationSpawnTime_;
    return incarnationAge < StartupGracePeriod_;
}

void TProcessManagerBase::ValidateCompanionPort() const
{
    // Without a port the spawned process refuses to serve and the worker dials nowhere,
    // so say up front where the port comes from instead of looping over dead incarnations.
    THROW_ERROR_EXCEPTION_UNLESS(CompanionConfig_->Port > 0,
        "Companion port is not configured; set companion.port in the node config or request "
        "at least three ports for the vanilla task to receive it via YT_PORT_2; a fourth port "
        "enables companion monitoring via YT_PORT_3");
}

void TProcessManagerBase::DoStart()
{
    TFuture<void> spawnFuture;
    std::string commandLine;
    std::string sessionId;
    {
        auto guard = Guard(Lock_);
        // Check if we should still start the process.
        if (!Started_ || !RestartOnStop_) {
            YT_TLOG_DEBUG("Skipping process start")
                .With("Started", Started_)
                .With("RestartOnStop", RestartOnStop_);
            return;
        }
        try {
            ValidateParameters();
        } catch (const std::exception& ex) {
            auto error = TError("Companion process parameters are invalid").With(ex);
            ErrorState_->SetError(error);
            THROW_ERROR error;
        }

        // The first spawn owns a fresh directory. On restart the previous
        // process has exited, but a hard exit can leave its socket behind.
        if (const auto& socketPath = CompanionConfig_->UnixDomainSocketPath;
            SocketDirectory_ && socketPath && NFS::Exists(*socketPath))
        {
            NFS::Remove(*socketPath);
        }
        SessionId_ = ToString(TGuid::Create());
        sessionId = SessionId_;
        auto config = NYTree::CloneYsonStruct(CompanionConfig_);
        config->SessionId = sessionId;
        if (SocketDirectory_) {
            config->WorkerPid = GetPID();
        }
        auto processIncarnation = CreateProcessIncarnation(config);
        // Publish restarts metric.
        RestartCounter_.Increment();
        // Create process group for robust process termination.
        processIncarnation->CreateProcessGroup();
        CurrentProcess_ = processIncarnation;
        IncarnationSpawnTime_ = TInstant::Now();
        spawnFuture = processIncarnation->Spawn();
        ProcessExitFuture_ = spawnFuture;
        commandLine = processIncarnation->GetCommandLine();
    }
    spawnFuture.Subscribe(BIND([this, weakThis = MakeWeak(this), commandLine, sessionId, socketDirectory = SocketDirectory_] (const TError& error) {
        // Shutdown does not wait for the child, so keep its directory alive until exit.
        Y_UNUSED(socketDirectory);
        if (auto strongThis = weakThis.Lock()) {
            // The exit is observed on a shared timer thread, which subscribers must not block.
            Invoker_->Invoke(BIND([weakThis, sessionId] {
                if (auto this_ = weakThis.Lock()) {
                    this_->SessionFinished_.Fire(sessionId);
                }
            }));
            OnProcessStopped(error, commandLine);
            return;
        }
    }));
}

void TProcessManagerBase::OnProcessStopped(const TError& error, const std::string& commandLine)
{
    {
        auto guard = Guard(Lock_);
        if (!Started_ || !RestartOnStop_) {
            YT_TLOG_INFO("Companion process stopped during shutdown")
                .With(error);
            return;
        }
    }

    auto exitCode = error.Attributes().Find<int>("exit_code");

    // A companion that drains and exits on its own reports success, and an OK error cannot be attached as
    // an inner one. The stop is still worth surfacing: the process was supposed to keep running.
    auto stopError = TError("Companion process was stopped")
        .WithIf(!error.IsOK(), error);
    if (exitCode) {
        stopError.Add("exit_code", *exitCode);
    }

    ErrorState_->SetError(stopError);

    YT_TLOG_WARNING("Companion process was stopped, scheduling restart")
        .With("ExitCode", exitCode)
        .With("CommandLine", commandLine);

    // Schedule companion start even if it fails to avoid crashing worker.
    // User might be scared of worker coredump, instead we show error status in
    // UI through StatusProfiler.
    ScheduleRestart(RestartDelay_, TBackoffStrategy(BackoffOptions_));
}

void TProcessManagerBase::ScheduleRestart(TDuration delay, TBackoffStrategy backoff)
{
    // Check if we should still be restarting.
    bool shouldRestart = false;
    {
        auto guard = Guard(Lock_);
        shouldRestart = Started_ && RestartOnStop_;
    }
    if (shouldRestart) {
        // Use a delay to avoid rapid restart loops.
        // Note: DoStart() will re-check Started_ and RestartOnStop_ under lock
        // to handle race conditions with Shutdown().
        NConcurrency::TDelayedExecutor::Submit(
            BIND([this, weakThis = MakeWeak(this), backoff] () mutable {
                if (auto strongThis = weakThis.Lock()) {
                    try {
                        DoStart();
                    } catch (const std::exception& ex) {
                        auto error = TError("Failed to restart companion process").With(ex);
                        ErrorState_->SetError(error);
                        YT_TLOG_WARNING("Companion restart failed, scheduling another attempt")
                            .With(error);
                        if (backoff.GetInvocationIndex() < backoff.GetInvocationCount()) {
                            backoff.Next();
                        }
                        auto nextDelay = std::max(RestartDelay_, backoff.GetBackoff());
                        ScheduleRestart(nextDelay, backoff);
                    }
                }
            }),
            delay,
            Invoker_);
    }
}

void TProcessManagerBase::StopIncarnation()
{
    TIntrusivePtr<TProcessBase> processToKill;

    {
        auto guard = Guard(Lock_);
        if (CurrentProcess_) {
            processToKill = CurrentProcess_;
            CurrentProcess_.Reset();
        }
    }

    if (processToKill && processToKill->IsStarted()) {
        try {
            processToKill->Kill(SIGKILL);
        } catch (const std::exception& ex) {
            YT_TLOG_WARNING("Failed to kill process properly")
                .With("Pid", processToKill->GetProcessId())
                .With(ex);
            KillProcessWithChildren(processToKill->GetProcessId());
        }
    }
}

void TProcessManagerBase::KillZombieProcessesOnPort()
{
    std::vector<int> zombiePids;
    // Call lsof -ti:<port> command in order to find all processes using the port.
    try {
        // Get current process PID to avoid killing worker process.
        auto currentPid = GetPID();
        auto command = TShellCommand("lsof", {Format("-ti:%v", CompanionConfig_->Port)});
        command.Run().Wait();
        const auto& output = command.GetOutput();
        if (!output.empty()) {
            // Split output by newlines to get all PIDs.
            std::istringstream iss(output);
            std::string line;
            while (std::getline(iss, line)) {
                try {
                    int pid = std::stoi(line);
                    if (pid != currentPid) {
                        zombiePids.push_back(pid);
                    }
                } catch (const std::exception&) {
                    // Skip invalid PID lines.
                    continue;
                }
            }
        }
    } catch (const std::exception&) {
        // Command failed, do not add anything into zombiePids.
    }
    if (zombiePids.empty()) {
        return;
    }
    YT_TLOG_DEBUG("Zombie processes found. Going to kill them")
        .With("Pids", zombiePids);
    for (auto pid : zombiePids) {
        KillProcessWithChildren(pid);
    }
}

void TProcessManagerBase::KillProcessWithChildren(int pid)
{
    // Stop the main process for preventing new child processes spawning.
    YT_TLOG_DEBUG("Stopping process")
        .With("Pid", pid);
    if (!TryKillProcessByPid(pid, SIGSTOP)) {
        YT_TLOG_WARNING("Failed to stop parent process")
            .With("Pid", pid);
    }
    // Get all child processes.
    auto childPids = GetPidsUnderParent(pid);
    // Kill all child processes one by one.
    for (auto childPid : childPids) {
        if (childPid != pid) {
            YT_TLOG_DEBUG("Killing child job process")
                .With("Pid", childPid);
            if (!TryKillProcessByPid(childPid, SIGKILL)) {
                YT_TLOG_DEBUG("Failed to kill child job process")
                    .With("Pid", childPid);
            }
        }
    }
    // Kill the main process.
    YT_TLOG_DEBUG("Killing process")
        .With("Pid", pid);
    if (!TryKillProcessByPid(pid, SIGKILL)) {
        YT_TLOG_DEBUG("Failed to kill companion process")
            .With("Pid", pid);
    }
}

void TProcessManagerBase::CollectCompanionMetrics()
{
    try {
        int pid;
        {
            auto guard = Guard(Lock_);
            if (!CurrentProcess_) {
                return;
            }
            pid = CurrentProcess_->GetProcessId();
        }
        // RSS summed across the companion family; over-reports due to COW-shared
        // pages — switch to smaps_rollup Pss if an exact figure is needed.
        auto totalRss = SumCompanionFamilyRss(pid);
        MemoryUsageGauge_.Update(totalRss);

        // Get the number of threads in the process using command: ps -o thcount= -p <pid>.
        auto command = TShellCommand(Format("ps -o thcount= -p %v", pid));
        command.Run().Wait();
        const auto& output = command.GetOutput();
        int threadCount = -1;
        if (!output.empty()) {
            // ps command output contains leading and trailing spaces.
            auto threadCountStr = Strip(output);
            threadCount = std::stoi(threadCountStr);
            ThreadCountGauge_.Update(threadCount);
        }
        YT_TLOG_DEBUG("Collected companion process metrics")
            .With("Pid", pid)
            .With("RSS", totalRss)
            .With("ThreadCount", threadCount);
    } catch (const std::exception& ex) {
        YT_TLOG_DEBUG("Failed to collect companion process metrics")
            .With(ex);
    }
}

//////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow::NCompanion
