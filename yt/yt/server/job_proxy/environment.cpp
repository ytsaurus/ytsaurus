#include "environment.h"
#include "job.h"
#include "private.h"

#include <yt/yt/server/lib/exec_node/config.h>
#include <yt/yt/server/lib/exec_node/gpu_helpers.h>
#include <yt/yt/server/lib/exec_node/helpers.h>

#include <yt/yt/server/tools/proc.h>
#include <yt/yt/server/tools/tools.h>

#include <yt/yt/ytlib/job_proxy/job_spec_helper.h>
#include <yt/yt/ytlib/job_proxy/private.h>

#include <yt/yt/ytlib/scheduler/config.h>

#include <yt/yt/library/containers/porto_helpers.h>
#include <yt/yt/library/containers/public.h>

#include <util/system/fs.h>
#include <util/system/user.h>

#include <util/string/split.h>

#ifdef _linux_
#include <yt/yt/library/cgroup/process.h>
#include <yt/yt/library/cgroup/statistics.h>

#include <yt/yt/library/containers/config.h>
#include <yt/yt/library/containers/instance.h>
#include <yt/yt/library/containers/porto_executor.h>
#endif

#include <yt/yt/library/containers/cri/config.h>
#include <yt/yt/library/containers/cri/image_cache.h>

#include <yt/yt/library/process/process.h>

#include <yt/yt/core/logging/log_manager.h>

#include <yt/yt/core/misc/absolute_normalized_path.h>
#include <yt/yt/core/misc/collection_helpers.h>
#include <yt/yt/core/misc/fs.h>
#include <yt/yt/core/misc/proc.h>

#include <yt/yt/core/ytree/convert.h>

#include <yt/yt/core/concurrency/action_queue.h>
#include <yt/yt/core/concurrency/async_rw_lock.h>

#include <library/cpp/yt/memory/atomic_intrusive_ptr.h>

#include <library/cpp/yt/system/exit.h>

#include <library/cpp/yt/assert/assert.h>

#include <sys/stat.h>

namespace NYT::NJobProxy {

using namespace NConcurrency;
using namespace NContainers;
using namespace NExecNode;
using namespace NJobAgent;
using namespace NNet;
using namespace NScheduler;
using namespace NTools;
using namespace NYTree;

////////////////////////////////////////////////////////////////////////////////

namespace {

YT_DEFINE_LEAKY_GLOBAL(const NLogging::TLogger, Logger, "JobProxyEnvironment");

#ifdef _linux_
static constexpr auto ResourceUsageUpdatePeriod = TDuration::MilliSeconds(1000);

std::vector<TBind> MakePrivateDirectoryMaskBinds(const std::string& slotPath)
{
    auto emptyPath = NFS::CombinePaths(
        NFs::CurrentWorkingDirectory(),
        GetSandboxRelPath(ESandboxKind::Empty));

    return {
        TBind{
            .SourcePath = emptyPath,
            .TargetPath = NFS::CombinePaths(
                slotPath,
                GetSandboxRelPath(ESandboxKind::Empty)),
            .ReadOnly = true,
        },
        TBind{
            .SourcePath = emptyPath,
            .TargetPath = NFS::CombinePaths(
                slotPath,
                GetSandboxRelPath(ESandboxKind::Private)),
            .ReadOnly = true,
        },
    };
}

struct TPortoNetworkOptions
{
    std::optional<std::string> HostName;
    std::vector<TIP6Address> Addresses;
    bool EnableNat64;
    bool DisableNetwork;

    void ApplyTo(const IInstanceLauncherPtr& launcher) const
    {
        if (HostName) {
            launcher->SetHostName(*HostName);
        }

        if (DisableNetwork) {
            launcher->DisableNetwork();
        } else if (!Addresses.empty()) {
            launcher->SetIPAddresses(Addresses, EnableNat64);
        }

        launcher->SetNetworkInterface(std::string(JobNetworkInterface));
    }
};

struct TPortoSidecarOptions
{
    TAbsoluteNormalizedPath RootPath;
    std::optional<TPortoNetworkOptions> Network;
};
#endif

template <class T>
std::optional<T> ValueOrNullopt(const TErrorOr<T>& result) noexcept
{
    if (result.IsOK()) {
        return std::optional(result.Value());
    }

    // NB(arkady-e1ppa): Currently this method is only
    // used on fields obtained via GetFieldOrError
    // method from resource tracker, which print
    // field name in the error message.
    YT_TLOG_WARNING("Failed to extract value")
        .With(result);

    return std::nullopt;
}

} // namespace

////////////////////////////////////////////////////////////////////////////////

void Serialize(const TJobEnvironmentCpuStatistics& statistics, NYson::IYsonConsumer* consumer)
{
    NYTree::BuildYsonFluently(consumer)
        .BeginMap()
            .OptionalItem("burst", statistics.BurstUsageTime)
            .OptionalItem("user", statistics.UserUsageTime)
            .OptionalItem("system", statistics.SystemUsageTime)
            .OptionalItem("wait", statistics.WaitTime)
            .OptionalItem("throttled", statistics.ThrottledTime)
            .OptionalItem("cfs_throttled", statistics.CfsThrottledTime)
            .OptionalItem("context_switches", statistics.ContextSwitchesDelta)
            .OptionalItem("peak_thread_count", statistics.PeakThreadCount)
        .EndMap();
}

TErrorOr<TJobEnvironmentCpuStatistics> ExtractJobEnvironmentCpuStatistics(const TCpuStatistics& statistics)
{
    try {
        return TJobEnvironmentCpuStatistics {
            .BurstUsageTime = ValueOrNullopt(statistics.BurstUsageTime),
            .UserUsageTime = ValueOrNullopt(statistics.UserUsageTime),
            .SystemUsageTime = ValueOrNullopt(statistics.SystemUsageTime),
            .WaitTime = ValueOrNullopt(statistics.WaitTime),
            .ThrottledTime = ValueOrNullopt(statistics.ThrottledTime),
            .CfsThrottledTime = ValueOrNullopt(statistics.CfsThrottledTime),
            .ContextSwitchesDelta = ValueOrNullopt(statistics.ContextSwitchesDelta),
            .PeakThreadCount = ValueOrNullopt(statistics.PeakThreadCount),
        };
    } catch (const std::exception& ex) {
        return TError("Extract job cpu statistics failed")
            .With(ex);
    }
}

////////////////////////////////////////////////////////////////////////////////

void Serialize(const TJobEnvironmentMemoryStatistics& statistics, NYson::IYsonConsumer* consumer)
{
    //FIXME(khlebnikov): Give "rss" proper name.
    NYTree::BuildYsonFluently(consumer)
        .BeginMap()
            .Item("rss").Value(statistics.ResidentAnon)
            .Item("mapped_file").Value(statistics.MappedFile)
            .Item("major_page_faults").Value(statistics.MajorPageFaults)
        .EndMap();
}

TErrorOr<TJobEnvironmentMemoryStatistics> ExtractJobEnvironmentMemoryStatistics(const TMemoryStatistics& statistics)
{
    try {
        return TJobEnvironmentMemoryStatistics {
            .ResidentAnon = statistics.ResidentAnon.ValueOrThrow(),
            .MappedFile = statistics.MappedFile.ValueOrThrow(),
            .MajorPageFaults = statistics.MajorPageFaults.ValueOrThrow()
        };
    } catch (const std::exception& ex) {
        return TError("Extract job memory statistics failed")
            .With(ex);
    }
}

////////////////////////////////////////////////////////////////////////////////

void Serialize(const TJobEnvironmentBlockIOStatistics& statistics, NYson::IYsonConsumer* consumer)
{
    NYTree::BuildYsonFluently(consumer)
        .BeginMap()
            .OptionalItem("bytes_read", statistics.IOReadByte)
            .OptionalItem("bytes_written", statistics.IOWriteByte)
            .OptionalItem("io_read", statistics.IOReadOps)
            .OptionalItem("io_write", statistics.IOWriteOps)
            .OptionalItem("io_total", statistics.IOOps)
        .EndMap();
}

TErrorOr<TJobEnvironmentBlockIOStatistics> ExtractJobEnvironmentBlockIOStatistics(const TBlockIOStatistics& statistics) noexcept
{
    return TJobEnvironmentBlockIOStatistics {
        .IOReadByte = ValueOrNullopt(statistics.TotalIOStatistics.IOReadByte),
        .IOWriteByte = ValueOrNullopt(statistics.TotalIOStatistics.IOWriteByte),
        .IOReadOps = ValueOrNullopt(statistics.TotalIOStatistics.IOReadOps),
        .IOWriteOps = ValueOrNullopt(statistics.TotalIOStatistics.IOWriteOps),
        .IOOps = ValueOrNullopt(statistics.TotalIOStatistics.IOOps),
    };
}

////////////////////////////////////////////////////////////////////////////////

void Serialize(const TJobEnvironmentNetworkStatistics& statistics, NYson::IYsonConsumer* consumer)
{
    NYTree::BuildYsonFluently(consumer)
        .BeginMap()
            .OptionalItem("tx_bytes", statistics.TxBytes)
            .OptionalItem("tx_packets", statistics.TxPackets)
            .OptionalItem("tx_drops", statistics.TxDrops)
            .OptionalItem("rx_bytes", statistics.RxBytes)
            .OptionalItem("rx_packets", statistics.RxPackets)
            .OptionalItem("rx_drops", statistics.RxDrops)
        .EndMap();
}

TErrorOr<TJobEnvironmentNetworkStatistics> ExtractJobEnvironmentNetworkStatistics(const TNetworkStatistics& statistics)
{
    return TJobEnvironmentNetworkStatistics {
        .TxBytes = ValueOrNullopt(statistics.TxBytes),
        .TxPackets = ValueOrNullopt(statistics.TxPackets),
        .TxDrops = ValueOrNullopt(statistics.TxDrops),
        .RxBytes = ValueOrNullopt(statistics.RxBytes),
        .RxPackets = ValueOrNullopt(statistics.RxPackets),
        .RxDrops = ValueOrNullopt(statistics.RxDrops),
    };
}

////////////////////////////////////////////////////////////////////////////////

THashMap<std::string, std::string> TSidecarStartInfo::GetEnvironment() const
{
    THashMap<std::string, std::string> result;
    for (const auto& [name, value] : Environment) {
        if (value) {
            result.emplace(name, *value);
        }
    }
    return result;
}

////////////////////////////////////////////////////////////////////////////////

TSidecarEnvironmentBase::TSidecarEnvironmentBase(
    std::string name,
    NScheduler::TSidecarJobSpecPtr spec,
    TWeakPtr<IJobProxyEnvironment> jobProxy,
    std::function<void(TError)> failedSidecarCallback)
    : Name_(std::move(name))
    , Spec_(std::move(spec))
    , JobProxy_(std::move(jobProxy))
    , FailedSidecarCallback_(std::move(failedSidecarCallback))
{ }

void TSidecarEnvironmentBase::OnSidecarFinished(const TError& sidecarResult)
{
    switch(Spec_->RestartPolicy) {
        case ESidecarRestartPolicy::Always:
            // Restart in any case.
            RestartSidecar();
            break;
        case ESidecarRestartPolicy::OnFailure:
            // Restart only if sidecar failed.
            if (sidecarResult.IsOK()) {
                YT_TLOG_DEBUG("Not restarting the sidecar")
                    .With("SidecarName", Name_);
            } else {
                RestartSidecar();
            }
            break;
        case ESidecarRestartPolicy::FailOnError:
            // Do not restart in case of success, fail the whole job otherwise.
            if (sidecarResult.IsOK()) {
                YT_TLOG_DEBUG("Not restarting the sidecar")
                    .With("SidecarName", Name_);
                break;
            }

            YT_TLOG_DEBUG("Sidecar has failed, exiting the main job")
                .With("SidecarName", Name_)
                .With("RestartPolicy", Spec_->RestartPolicy)
                .With("ExitValue", sidecarResult);
            if (auto jobProxy = JobProxy_.Lock()) {
                jobProxy->ShutdownSidecars();
            }

            FailedSidecarCallback_(TError("Failing the job because sidecar with \"fail_on_error\" policy has failed")
                .With("sidecar_name", Name_)
                .With("sidecar_exit_value", sidecarResult));
            break;
    }
}

////////////////////////////////////////////////////////////////////////////////

#ifdef _linux_

class TPortoUserJobEnvironment
    : public IUserJobEnvironment
{
public:
    TPortoUserJobEnvironment(
        TJobId jobId,
        TPortoJobEnvironmentConfigPtr config,
        const TUserJobEnvironmentOptions& options,
        const std::string& slotContainerName,
        IPortoExecutorPtr portoExecutor)
        : JobId_(jobId)
        , Config_(std::move(config))
        , Options_(options)
        , SlotContainerName_(slotContainerName)
        , PortoExecutor_(std::move(portoExecutor))
    { }

    TErrorOr<std::optional<TJobEnvironmentCpuStatistics>> GetCpuStatistics() const override
    {
        if (auto resourceTracker = ResourceTracker_.Acquire()) {
            return ExtractJobEnvironmentCpuStatistics(resourceTracker->GetCpuStatistics());
        } else {
            return {};
        }
    }

    TErrorOr<std::optional<TJobEnvironmentMemoryStatistics>> GetMemoryStatistics() const override
    {
        auto resourceTracker = ResourceTracker_.Acquire();
        if (Options_.EnablePortoMemoryTracking && resourceTracker) {
            return ExtractJobEnvironmentMemoryStatistics(resourceTracker->GetMemoryStatistics());
        } else {
            return {};
        }
    }

    TErrorOr<std::optional<TJobEnvironmentBlockIOStatistics>> GetBlockIOStatistics() const override
    {
        if (auto resourceTracker = ResourceTracker_.Acquire()) {
            return ExtractJobEnvironmentBlockIOStatistics(resourceTracker->GetBlockIOStatistics());
        } else {
            return {};
        }
    }

    TErrorOr<std::optional<TJobEnvironmentNetworkStatistics>> GetNetworkStatistics() const override
    {
        auto resourceTracker = ResourceTracker_.Acquire();
        if (!Options_.NetworkAddresses.empty() && resourceTracker) {
            return ExtractJobEnvironmentNetworkStatistics(resourceTracker->GetNetworkStatistics());
        } else {
            return {};
        }
    }

    std::optional<TDuration> GetBlockIOWatchdogPeriod() const override
    {
        return Config_->BlockIOWatchdogPeriod;
    }

    void FinalizeStatistics() override
    {
        if (auto resourceTracker = ResourceTracker_.Acquire()) {
            resourceTracker->Finalize();
        }
    }

    void CleanProcesses() override
    {
        if (auto instance = GetUserJobInstance()) {
            FinalizeStatistics();

            try {
                instance->Stop();
            } catch (const std::exception& ex) {
                YT_TLOG_WARNING("Failed to stop user container")
                    .With(ex);
            }
        }
    }

    void SetIOThrottle(i64 operations) override
    {
        if (auto instance = GetUserJobInstance()) {
            instance->SetIOThrottle(operations);
        }
    }

    std::string HandleVolumeCreationError(TErrorOr<std::string> volumeCreationResult)
    {
        if (!volumeCreationResult.IsOK()) {
            THROW_ERROR_EXCEPTION(
                NJobProxy::EErrorCode::UserJobPortoApiError,
                "Creation of user job volume failed")
                .With(std::move(volumeCreationResult));
        } else {
            return volumeCreationResult.Value();
        }
    }

    TFuture<void> SpawnUserProcess(
        const std::string& path,
        const std::vector<std::string>& arguments,
        const std::string& workingDirectory) override
    {
        auto jobIdAsGuid = JobId_.Underlying();
        auto containerName = Config_->UseShortContainerNames
            ? Format("%v/uj", SlotContainerName_)
            : Format("%v/uj-%x-%x", SlotContainerName_, jobIdAsGuid.Parts32[3], jobIdAsGuid.Parts32[2]);

        auto launcher = CreatePortoInstanceLauncher(containerName, PortoExecutor_);

        if (Options_.TargetUserId) {
            YT_VERIFY(*Options_.TargetUserId > 0);
            launcher->SetUser("root");
        } else {
            auto portoUser = GetOrCrash(WaitFor(PortoExecutor_->GetContainerProperty(SlotContainerName_, "user"))
                .ValueOrThrow());
            launcher->SetUser(portoUser);
        }

        if (Options_.RootFS) {
            launcher->SetRoot(*Options_.RootFS);
        }

        launcher->SetBinds(MakePrivateDirectoryMaskBinds(NFS::GetDirectoryName(workingDirectory)));

        // TODO(severovv): List not only nvidia devices by calling to GpuManager
        std::vector<TDevice> devices;
        for (const auto& descriptor : ListNvidiaGpuDevices()) {
            int deviceIndex = descriptor.DeviceIndex;
            if (std::find(Options_.GpuIndexes.begin(), Options_.GpuIndexes.end(), deviceIndex) == Options_.GpuIndexes.end()) {
                devices.push_back(TDevice{
                    .DeviceName = GetNvidiaGpuDeviceName(deviceIndex),
                    .Access = "-",
                });
            }
        }

        if (NFS::Exists("/dev/kvm")) {
            devices.push_back(TDevice{
                .DeviceName = "/dev/kvm",
                .Access = "rw",
            });
        }

        if (NFS::Exists("/dev/net/tun")) {
            devices.push_back(TDevice{
                .DeviceName = "/dev/net/tun",
                .Access = "rw",
            });
        }

        if (Options_.EnableFuse && NFS::Exists("/dev/fuse")) {
            launcher->SetEnableFuse(true);
        }

        // Restrict access to devices, that are not explicitly granted.
        launcher->SetDevices(std::move(devices));

        if (Options_.SlotCoreWatcherDirectory) {
            // NB: Core watcher expects core info file to be created before
            // core pipe file.
            auto slotCoreDirectory = *Options_.SlotCoreWatcherDirectory;
            auto coreDirectory = *Options_.CoreWatcherDirectory;
            auto slotCoreInfoFile = slotCoreDirectory + "/core_\"${CORE_PID}\".info";
            auto slotCorePipeFile = slotCoreDirectory + "/core_\"${CORE_PID}\".pipe";
            auto bashCoreHandler =
                "echo \"${CORE_TASK_NAME}\" >" + slotCoreInfoFile + " && " +
                "echo \"${CORE_PID}\" >>" + slotCoreInfoFile + " && " +
                "echo \"${CORE_TID}\" >>" + slotCoreInfoFile + " && " +
                "echo \"${CORE_SIG}\" >>" + slotCoreInfoFile + " && " +
                "echo \"${CORE_CONTAINER}\" >>" + slotCoreInfoFile + " && " +
                "echo \"${CORE_DATETIME}\" >>" + slotCoreInfoFile + " && " +
                "mkfifo " + slotCorePipeFile + " && " +
                "cat >" + slotCorePipeFile;
            auto coreHandler = "bash -c \'" + bashCoreHandler + "\'";
            YT_TLOG_DEBUG("Enabling core forwarding for Porto container")
                .With("CoreHandler", coreHandler);
            launcher->SetCoreDumpHandler(coreHandler);

            if (Options_.EnableCudaGpuCoreDump) {
                auto slotGpuCorePipeFile = NFS::CombinePaths(slotCoreDirectory, CudaGpuCoreDumpPipeName);
                auto gpuCorePipeFile = NFS::CombinePaths(coreDirectory, CudaGpuCoreDumpPipeName);
                YT_TLOG_DEBUG("Creating pipe for GPU core dumps")
                    .With("SlotGpuCorePipeFile", slotGpuCorePipeFile)
                    .With("GpuCorePipeFile", gpuCorePipeFile);
                if (mkfifo(gpuCorePipeFile.c_str(), 0666) == -1) {
                    THROW_ERROR_EXCEPTION("Failed to create CUDA GPU core dump pipe")
                        .With("path", gpuCorePipeFile)
                        .With(TError::FromSystem());
                }
            }
        } else {
            launcher->SetCoreDumpHandler(std::nullopt);
        }

        TPortoNetworkOptions networkOptions{
            .HostName = Options_.HostName,
            .EnableNat64 = Options_.EnableNat64,
            .DisableNetwork = Options_.DisableNetwork,
        };
        networkOptions.Addresses.reserve(Options_.NetworkAddresses.size());
        for (const auto& address : Options_.NetworkAddresses) {
            networkOptions.Addresses.push_back(address->Address);
        }
        networkOptions.ApplyTo(launcher);

        launcher->SetEnablePorto(Options_.EnablePorto);
        launcher->SetIsolate(Options_.EnablePorto != NContainers::EEnablePorto::Full);

        if (Options_.EnablePortoMemoryTracking) {
            // NB(psushin): typically we don't use memory cgroups for memory usage tracking, since memory cgroups are expensive and
            // shouldn't be created too often. But for special reasons (e.g. Nirvana) we still make a backdoor to track memory via cgroups.
            // More about malicious cgroups here https://st.yandex-team.ru/YTADMIN-8554#1516791797000.
            // Future happiness here https://st.yandex-team.ru/KERNEL-141.
            launcher->EnableMemoryTracking();
        }

        if (!Options_.Places.empty()) {
            launcher->SetPlaces(Options_.Places);
        }

        launcher->SetThreadLimit(Options_.ThreadLimit);
        launcher->SetCwd(workingDirectory);

        auto adjustedPath = launcher->HasRoot()
            ? RootFSBinaryDirectory + path
            : ResolveBinaryPath(path).ValueOrThrow();

        auto instance = WaitFor(launcher->Launch(adjustedPath, arguments, {}))
            .ValueOrThrow();

        auto finishedFuture = instance->Wait();

        // Publish the resource tracker before the instance so any cleanup
        // that observes the instance is guaranteed to observe its tracker.
        ResourceTracker_.Store(New<TPortoResourceTracker>(
            instance,
            ResourceUsageUpdatePeriod,
            /*isDeltaTracker*/ false,
            /*isForceUpdate*/ false,
            ContainerStatFields));

        Instance_.Store(std::move(instance));
        return finishedFuture;
    }

    IInstancePtr GetUserJobInstance() const override
    {
        return Instance_.Acquire();
    }

    void ApplyEnvironmentVariables(TEnvironmentVariableSetter setVariable) const override
    {
        if (Options_.EnableCudaGpuCoreDump && Options_.SlotCoreWatcherDirectory) {
            setVariable("CUDA_ENABLE_COREDUMP_ON_EXCEPTION", "1", EEnvironmentVariableTarget::JobOnly);
            setVariable(
                "CUDA_COREDUMP_FILE",
                NFS::CombinePaths(*Options_.SlotCoreWatcherDirectory, CudaGpuCoreDumpPipeName),
                EEnvironmentVariableTarget::JobOnly);
        }
    }

    std::vector<pid_t> GetJobPids() const override
    {
        if (auto instance = GetUserJobInstance()) {
            return instance->GetPids();
        } else {
            return {};
        }
    }

    std::optional<pid_t> GetJobRootPid() const override
    {
        if (auto instance = GetUserJobInstance()) {
            return instance->GetPid();
        } else {
            return std::nullopt;
        }
    }

    bool IsPidNamespaceIsolationEnabled() const override
    {
        return true;
    }

    i64 GetMajorPageFaultCount() const override
    {
        return GetUserJobInstance()->GetMajorPageFaultCount();
    }

    std::optional<i64> GetJobOomKillCount() const noexcept override
    {
        return std::nullopt;
    }

    bool HasRootFS() const override
    {
        return Options_.RootFS.has_value();
    }

private:
    const TJobId JobId_;
    const TPortoJobEnvironmentConfigPtr Config_;
    const TUserJobEnvironmentOptions Options_;
    const std::string SlotContainerName_;
    const IPortoExecutorPtr PortoExecutor_;

    TAtomicIntrusivePtr<IInstance> Instance_;
    TAtomicIntrusivePtr<TPortoResourceTracker> ResourceTracker_;
};

DECLARE_REFCOUNTED_CLASS(TPortoUserJobEnvironment)
DEFINE_REFCOUNTED_TYPE(TPortoUserJobEnvironment)

////////////////////////////////////////////////////////////////////////////////

class TPortoSidecarEnvironment
    : public TSidecarEnvironmentBase
{
public:
    TPortoSidecarEnvironment(
        std::string name,
        NScheduler::TSidecarJobSpecPtr spec,
        TWeakPtr<IJobProxyEnvironment> jobProxy,
        std::function<void(TError)> failedSidecarCallback,
        IPortoExecutorPtr portoExecutor,
        const TRootFS& rootFS,
        const std::optional<TPortoNetworkOptions>& networkOptions)
        : TSidecarEnvironmentBase(std::move(name), std::move(spec), std::move(jobProxy), std::move(failedSidecarCallback))
        , Invoker_(GetCurrentInvoker())
        , Launcher_(CreatePortoInstanceLauncher(Name_, std::move(portoExecutor)))
    {
        YT_VERIFY(!rootFS.RootPath.empty());
        Launcher_->SetRoot(rootFS);
        Launcher_->SetBinds(MakePrivateDirectoryMaskBinds("/slot"));
        Launcher_->SetCwd(NFS::CombinePaths("/slot", GetSandboxRelPath(ESandboxKind::User)));

        if (networkOptions) {
            networkOptions->ApplyTo(Launcher_);
        }
    }

    TFuture<void> StartSidecar(const THashMap<std::string, std::string>& environment) final
    {
        YT_VERIFY(!Instance_);

        return Launcher_->Launch("/bin/bash", {"-c", Spec_->Command}, environment)
            .Apply(
                BIND([this, this_ = MakeStrong(this)] (IInstancePtr instance) {
                    auto guard = WaitFor(TAsyncLockWriterGuard::Acquire(&InstanceLock_))
                        .ValueOrThrow();
                    Instance_ = std::move(instance);
                    if (ShutdownStarted_) {
                        Instance_->Destroy();
                        Instance_.Reset();
                        return;
                    }
                    OnSidecarStarted();
                })
                .AsyncVia(Invoker_)
            );
    }

    TFuture<void> ShutdownSidecar() final
    {
        return BIND(&TPortoSidecarEnvironment::DoShutdownSidecar, MakeStrong(this))
            .AsyncVia(GetCurrentInvoker())
            .Run();
    }

    void RestartSidecar() final
    {
        auto guard = WaitFor(TAsyncLockWriterGuard::Acquire(&InstanceLock_))
            .ValueOrThrow();
        if (ShutdownStarted_) {
            return;
        }

        YT_VERIFY(Instance_);

        try {
            Instance_->Respawn();
            OnSidecarStarted();
        } catch (const std::exception& ex) {
            guard.Reset();
            FailedSidecarCallback_(TError("Failed to restart Porto sidecar %Qv", Name_)
                .With(ex));
        }
    }

private:
    const IInvokerPtr Invoker_;

    TAsyncReaderWriterLock InstanceLock_;
    bool ShutdownStarted_ = false;
    IInstancePtr Instance_;
    IInstanceLauncherPtr Launcher_;
    TFuture<void> SidecarFinished_;
    TFutureCallbackCookie FutureSidecarFinishedCallbackCookie_;

    void DoShutdownSidecar()
    {
        auto guard = WaitFor(TAsyncLockWriterGuard::Acquire(&InstanceLock_))
            .ValueOrThrow();
        if (std::exchange(ShutdownStarted_, true)) {
            return;
        }

        if (SidecarFinished_) {
            SidecarFinished_.Unsubscribe(FutureSidecarFinishedCallbackCookie_);
        }
        if (!Instance_) {
            return;
        }

        if (Spec_->GracefulShutdown) {
            auto signal = FindSignalIdBySignalName(Spec_->GracefulShutdown->Signal);

            YT_VERIFY(signal);

            YT_TLOG_INFO("Sending signal to sidecar")
                .With("Sidecar", Name_)
                .With("Signal", signal)
                .With("Timeout", Spec_->GracefulShutdown->Timeout);

            Instance_->Kill(*signal);

            auto future = Instance_->Wait();
            if (Spec_->GracefulShutdown->Timeout) {
                future = future.WithTimeout(*Spec_->GracefulShutdown->Timeout);
            }

            try {
                WaitFor(future)
                    .ThrowOnError();
            } catch (...) {
                YT_TLOG_INFO("Sidecar's shutdown timeout has expired")
                    .With("Sidecar", Name_)
                    .With("Timeout", Spec_->GracefulShutdown->Timeout);
            }
        }

        Instance_->Destroy();
        Instance_.Reset();
    }

    void OnSidecarStarted()
    {
        SidecarFinished_ = Instance_->Wait();
        FutureSidecarFinishedCallbackCookie_ = SidecarFinished_.Subscribe(BIND_NO_PROPAGATE(
            &TPortoSidecarEnvironment::OnSidecarFinished,
            MakeStrong(this)
        ).Via(Invoker_));
    }
};

DECLARE_REFCOUNTED_CLASS(TPortoSidecarEnvironment)
DEFINE_REFCOUNTED_TYPE(TPortoSidecarEnvironment)

///////////////////////////////////////////////////////////////////////////////

class TPortoJobProxyEnvironment
    : public IJobProxyEnvironment
{
public:
    TPortoJobProxyEnvironment(
        TPortoJobEnvironmentConfigPtr config,
        IInvokerPtr invoker,
        THashMap<std::string, TPortoSidecarOptions> sidecarOptions,
        std::function<void(TError)> failedSidecarCallback)
        : Config_(std::move(config))
        , PortoExecutor_(CreatePortoExecutor(Config_->PortoExecutor, "environ"))
        , Self_(GetSelfPortoInstance(PortoExecutor_))
        , ResourceTracker_(New<TPortoResourceTracker>(
            Self_,
            ResourceUsageUpdatePeriod,
            /*isDeltaTracker*/ false,
            /*isForceUpdate*/ false,
            ContainerStatFields))
        , SlotContainerName_(*Self_->GetParentName())
        , Invoker_(std::move(invoker))
        , SidecarOptions_(std::move(sidecarOptions))
        , FailedSidecarCallback_(std::move(failedSidecarCallback))
    {
        PortoExecutor_->SubscribeFailed(BIND_NO_PROPAGATE(&TPortoJobProxyEnvironment::OnFatalError, MakeWeak(this)));
    }

    TErrorOr<std::optional<TJobEnvironmentCpuStatistics>> GetCpuStatistics() const override
    {
        return ExtractJobEnvironmentCpuStatistics(ResourceTracker_->GetCpuStatistics());
    }

    TErrorOr<std::optional<TJobEnvironmentBlockIOStatistics>> GetBlockIOStatistics() const override
    {
        return ExtractJobEnvironmentBlockIOStatistics(ResourceTracker_->GetBlockIOStatistics());
    }

    std::optional<TJobEnvironmentMemoryStatistics> GetJobMemoryStatistics() const noexcept override
    {
        return std::nullopt;
    }

    std::optional<TJobEnvironmentBlockIOStatistics> GetJobBlockIOStatistics() const noexcept override
    {
        return std::nullopt;
    }

    std::optional<TJobEnvironmentCpuStatistics> GetJobCpuStatistics() const noexcept override
    {
        return std::nullopt;
    }

    std::optional<i64> GetJobOomKillCount() const noexcept override
    {
        return std::nullopt;
    }

    void SetCpuGuarantee(double value) override
    {
        WaitFor(PortoExecutor_->SetContainerProperty(SlotContainerName_, "cpu_guarantee", Format("%v%v", value, 'c')))
            .ThrowOnError();
    }

    void SetCpuLimit(double value) override
    {
        WaitFor(PortoExecutor_->SetContainerProperty(SlotContainerName_, "cpu_limit", Format("%v%v", value, 'c')))
            .ThrowOnError();
    }

    void SetCpuPolicy(const std::string& policy) override
    {
        WaitFor(PortoExecutor_->SetContainerProperty(SlotContainerName_, "cpu_policy", policy))
            .ThrowOnError();
    }

    bool UseExecFromLayer() const override
    {
        return Config_->UseExecFromLayer;
    }

    IUserJobEnvironmentPtr CreateUserJobEnvironment(
        TJobId jobId,
        const TUserJobEnvironmentOptions& options) override
    {
        return New<TPortoUserJobEnvironment>(
            jobId,
            Config_,
            options,
            SlotContainerName_,
            PortoExecutor_);
    }

    void StartSidecars(const THashMap<std::string, TSidecarStartInfo>& sidecars) override
    {
        std::vector<TFuture<void>> futures;
        futures.reserve(sidecars.size());
        RunningSidecars_.reserve(sidecars.size());
        for (const auto& [name, sidecar] : sidecars) {
            ValidatePortoContainerNameComponent(name);

            const auto& options = GetOrCrash(SidecarOptions_, name);
            TRootFS rootFS{
                .RootPath = options.RootPath.Path().string(),
                .IsRootReadOnly = false,
            };
            for (const auto& bind : Config_->TestSidecarBinds) {
                rootFS.Binds.push_back(TBind{
                    .SourcePath = bind->ExternalPath,
                    .TargetPath = bind->InternalPath,
                    .ReadOnly = bind->ReadOnly,
                });
            }

            auto newSidecar = New<TPortoSidecarEnvironment>(
                Format("%v/sd-%v-%v", SlotContainerName_, RunningSidecars_.size(), name),
                sidecar.Spec,
                MakeWeak(this),
                FailedSidecarCallback_,
                PortoExecutor_,
                rootFS,
                options.Network);

            futures.push_back(newSidecar->StartSidecar(sidecar.GetEnvironment()));
            RunningSidecars_.push_back(std::move(newSidecar));
        }

        try {
            auto results = WaitFor(AllSet(std::move(futures)))
                .ValueOrCrash();
            for (const auto& result : results) {
                result.ThrowOnError();
            }
        } catch (const std::exception& ex) {
            ShutdownSidecars();
            throw;
        }
    }

    void ShutdownSidecars() override
    {
        std::vector<TFuture<void>> futures;
        futures.reserve(RunningSidecars_.size());
        for (const auto& sidecar : RunningSidecars_) {
            futures.push_back(sidecar->ShutdownSidecar());
        }

        auto results = WaitFor(AllSet(std::move(futures)))
            .ValueOrCrash();
        for (const auto& result : results) {
            YT_TLOG_ERROR_UNLESS(result.IsOK(), "Failed to shut down sidecar")
                .With(result);
        }

        RunningSidecars_.clear();
    }

private:
    const TPortoJobEnvironmentConfigPtr Config_;
    const IPortoExecutorPtr PortoExecutor_;
    const IInstancePtr Self_;
    const TPortoResourceTrackerPtr ResourceTracker_;
    const std::string SlotContainerName_;
    const IInvokerPtr Invoker_;
    const THashMap<std::string, TPortoSidecarOptions> SidecarOptions_;

    std::function<void(TError)> FailedSidecarCallback_;

    TVector<TPortoSidecarEnvironmentPtr> RunningSidecars_;

    void OnFatalError(const TError& error)
    {
        // We can't abort the user job (the reason is we need Porto to do this),
        // so we will abort the job proxy.
        YT_TLOG_ERROR("Fatal error during Porto polling")
            .With(error);

        NLogging::TLogManager::Get()->Shutdown();
        AbortProcessSilently(EJobProxyExitCode::PortoManagementFailed);
    }
};

DECLARE_REFCOUNTED_CLASS(TPortoJobProxyEnvironment)
DEFINE_REFCOUNTED_TYPE(TPortoJobProxyEnvironment)

#endif

////////////////////////////////////////////////////////////////////////////////

class TSimpleUserJobEnvironment
    : public IUserJobEnvironment
{
public:
    std::optional<TDuration> GetBlockIOWatchdogPeriod() const override
    {
        // No IO watchdog for simple job environment.
        return std::nullopt;
    }

    TErrorOr<std::optional<TJobEnvironmentMemoryStatistics>> GetMemoryStatistics() const override
    {
        return {};
    }

    TErrorOr<std::optional<TJobEnvironmentNetworkStatistics>> GetNetworkStatistics() const override
    {
        return {};
    }

    TErrorOr<std::optional<TJobEnvironmentCpuStatistics>> GetCpuStatistics() const override
    {
        return {};
    }

    TErrorOr<std::optional<TJobEnvironmentBlockIOStatistics>> GetBlockIOStatistics() const override
    {
        return {};
    }

    void FinalizeStatistics() override
    { }

    void CleanProcesses() override
    {
        if (auto process = Process_.Acquire()) {
            auto pids = GetJobPids();
            process->Kill(9);
            for (auto pid : pids) {
                if (pid != process->GetProcessId()) {
                    if (TryKillProcessByPid(pid, 9)) {
                        YT_TLOG_DEBUG("Child job process killed")
                            .With("Pid", pid);
                    } else {
                        YT_TLOG_DEBUG("Failed to kill child job process")
                            .With("Pid", pid);
                    }
                }
            }
        }
    }

    void SetIOThrottle(i64 /*operations*/) override
    {
        // Noop.
    }

    TFuture<void> SpawnUserProcess(
        const std::string& path,
        const std::vector<std::string>& arguments,
        const std::string& workingDirectory) override
    {
        auto process = New<TSimpleProcess>(path, false);
        process->AddArguments(arguments);
        process->SetWorkingDirectory(workingDirectory);
        Process_.Store(process);
        return process->Spawn();
    }

    NContainers::IInstancePtr GetUserJobInstance() const override
    {
        return nullptr;
    }

    std::optional<pid_t> GetJobRootPid() const override
    {
        if (auto process = Process_.Acquire()) {
            return process->GetProcessId();
        } else {
            return std::nullopt;
        }
    }

    std::vector<pid_t> GetJobPids() const override
    {
        if (auto process = Process_.Acquire()) {
            auto pid = process->GetProcessId();
            return GetPidsUnderParent(pid);
        }

        return {};
    }

    bool IsPidNamespaceIsolationEnabled() const override
    {
        return false;
    }

    i64 GetMajorPageFaultCount() const override
    {
        return 0;
    }

    std::optional<i64> GetJobOomKillCount() const noexcept override
    {
        return std::nullopt;
    }

    bool HasRootFS() const override
    {
        return false;
    }

private:
    TAtomicIntrusivePtr<TProcessBase> Process_;
};

DECLARE_REFCOUNTED_CLASS(TSimpleUserJobEnvironment)
DEFINE_REFCOUNTED_TYPE(TSimpleUserJobEnvironment)

////////////////////////////////////////////////////////////////////////////////

class TSimpleJobProxyEnvironment
    : public IJobProxyEnvironment
{
public:
    void SetCpuGuarantee(double /*value*/) override
    {
        YT_TLOG_WARNING("CPU guarantees are not supported in simple job environment");
    }

    void SetCpuLimit(double /*value*/) override
    {
        YT_TLOG_WARNING("CPU limits are not supported in simple job environment");
    }

    void SetCpuPolicy(const std::string& /*value*/) override
    {
        YT_TLOG_WARNING("CPU policy is not supported in simple job environment");
    }

    TErrorOr<std::optional<TJobEnvironmentCpuStatistics>> GetCpuStatistics() const override
    {
        return {};
    }

    TErrorOr<std::optional<TJobEnvironmentBlockIOStatistics>> GetBlockIOStatistics() const override
    {
        return {};
    }

    std::optional<TJobEnvironmentMemoryStatistics> GetJobMemoryStatistics() const noexcept override
    {
        return std::nullopt;
    }

    std::optional<TJobEnvironmentBlockIOStatistics> GetJobBlockIOStatistics() const noexcept override
    {
        return std::nullopt;
    }

    std::optional<TJobEnvironmentCpuStatistics> GetJobCpuStatistics() const noexcept override
    {
        return std::nullopt;
    }

    std::optional<i64> GetJobOomKillCount() const noexcept override
    {
        return std::nullopt;
    }

    bool UseExecFromLayer() const override
    {
        return false;
    }

    IUserJobEnvironmentPtr CreateUserJobEnvironment(
        TJobId /*jobId*/,
        const TUserJobEnvironmentOptions& options) override
    {
        if (options.RootFS) {
            THROW_ERROR_EXCEPTION("Root FS isolation is not supported in simple job environment");
        }

        if (!options.GpuIndexes.empty()) {
            // This could only happen in tests, e.g. TestSchedulerGpu.
            YT_TLOG_WARNING("GPU devices are not supported in simple job environment");
        }

        if (options.EnablePortoMemoryTracking) {
            THROW_ERROR_EXCEPTION("Porto memory tracking is not supported in simple job environment");
        }

        return New<TSimpleUserJobEnvironment>();
    }

    void StartSidecars(const THashMap<std::string, TSidecarStartInfo>& /*sidecars*/) override
    {
        YT_UNIMPLEMENTED();
    }

    void ShutdownSidecars() override
    {
        YT_UNIMPLEMENTED();
    }
};

DECLARE_REFCOUNTED_CLASS(TSimpleJobProxyEnvironment)
DEFINE_REFCOUNTED_TYPE(TSimpleJobProxyEnvironment)

////////////////////////////////////////////////////////////////////////////////

class TTestingUserJobEnvironment
    : public TSimpleUserJobEnvironment
{
public:
    explicit TTestingUserJobEnvironment(
        TTestingJobEnvironmentConfigPtr config)
        : Config_(std::move(config))
    { }

    i64 GetMajorPageFaultCount() const override
    {
        if (Config_->TestingJobEnvironmentScenario == ETestingJobEnvironmentScenario::IncreasingMajorPageFaultCount) {
            MajorPageFaultCount_ += 1000;
        }

        return MajorPageFaultCount_;
    }

private:
    const TTestingJobEnvironmentConfigPtr Config_;

    mutable i64 MajorPageFaultCount_ = 0;
};

DECLARE_REFCOUNTED_CLASS(TTestingUserJobEnvironment)
DEFINE_REFCOUNTED_TYPE(TTestingUserJobEnvironment)

////////////////////////////////////////////////////////////////////////////////

class TTestingJobProxyEnvironment
    : public TSimpleJobProxyEnvironment
{
public:
    explicit TTestingJobProxyEnvironment(
        TTestingJobEnvironmentConfigPtr config)
        : Config_(std::move(config))
    { }

    IUserJobEnvironmentPtr CreateUserJobEnvironment(
        TJobId /*jobId*/,
        const TUserJobEnvironmentOptions& options) override
    {
        if (options.RootFS) {
            THROW_ERROR_EXCEPTION("Root FS isolation is not supported in testing job environment");
        }

        if (!options.GpuIndexes.empty()) {
            // This could only happen in tests, e.g. TestSchedulerGpu.
            YT_TLOG_WARNING("GPU devices are not supported in testing job environment");
        }

        if (options.EnablePortoMemoryTracking) {
            THROW_ERROR_EXCEPTION("Porto memory tracking is not supported in testing job environment");
        }

        return New<TTestingUserJobEnvironment>(Config_);
    }

private:
    const TTestingJobEnvironmentConfigPtr Config_;
};

////////////////////////////////////////////////////////////////////////////////

class TCriUserJobEnvironment
    : public IUserJobEnvironment
{
public:
    TCriUserJobEnvironment(IJobProxyEnvironmentPtr jobProxyEnvironment)
        : JobProxyEnvironment_(std::move(jobProxyEnvironment))
    { }

    std::optional<TDuration> GetBlockIOWatchdogPeriod() const override
    {
        // No IO watchdog for simple job environment.
        return std::nullopt;
    }

    TErrorOr<std::optional<TJobEnvironmentMemoryStatistics>> GetMemoryStatistics() const override
    {
        return {};
    }

    TErrorOr<std::optional<TJobEnvironmentNetworkStatistics>> GetNetworkStatistics() const override
    {
        return {};
    }

    TErrorOr<std::optional<TJobEnvironmentCpuStatistics>> GetCpuStatistics() const override
    {
        return {};
    }

    TErrorOr<std::optional<TJobEnvironmentBlockIOStatistics>> GetBlockIOStatistics() const override
    {
        return {};
    }

    void FinalizeStatistics() override
    { }

    void CleanProcesses() override
    {
        if (auto process = Process_.Acquire()) {
            auto pids = GetJobPids();
            if (process->IsStarted()) {
                process->Kill(SIGKILL);
            }
            for (auto pid : pids) {
                if (pid != process->GetProcessId()) {
                    if (TryKillProcessByPid(pid, SIGKILL)) {
                        YT_TLOG_DEBUG("Child job process killed")
                            .With("Pid", pid);
                    } else {
                        YT_TLOG_DEBUG("Failed to kill child job process")
                            .With("Pid", pid);
                    }
                }
            }
        }
    }

    void SetIOThrottle(i64 /*operations*/) override
    {
        // Noop.
    }

    TFuture<void> SpawnUserProcess(
        const std::string& path,
        const std::vector<std::string>& arguments,
        const std::string& workingDirectory) override
    {
        auto process = New<TSimpleProcess>(path, /*copyEnv*/ false);
        process->AddArguments(arguments);
        process->SetWorkingDirectory(workingDirectory);
        Process_.Store(process);
        return process->Spawn();
    }

    NContainers::IInstancePtr GetUserJobInstance() const override
    {
        return nullptr;
    }

    std::optional<pid_t> GetJobRootPid() const override
    {
        if (auto process = Process_.Acquire()) {
            return process->GetProcessId();
        } else {
            return std::nullopt;
        }
    }

    std::vector<pid_t> GetJobPids() const override
    {
        if (auto process = Process_.Acquire()) {
            auto pid = process->GetProcessId();
            return GetPidsUnderParent(pid);
        }

        return {};
    }

    bool IsPidNamespaceIsolationEnabled() const override
    {
        return false;
    }

    void ApplyEnvironmentVariables(TEnvironmentVariableSetter setVariable) const override
    {
        auto username = ::GetUsername();
        setVariable("USER", username, EEnvironmentVariableTarget::JobOnly);
        setVariable("LOGNAME", username, EEnvironmentVariableTarget::JobOnly);
    }

    i64 GetMajorPageFaultCount() const override
    {
        return 0;
    }

    std::optional<i64> GetJobOomKillCount() const noexcept override
    {
        return JobProxyEnvironment_->GetJobOomKillCount();
    }

    bool HasRootFS() const override
    {
        return false;
    }

private:
    const IJobProxyEnvironmentPtr JobProxyEnvironment_;
    TAtomicIntrusivePtr<TProcessBase> Process_;
};

DECLARE_REFCOUNTED_CLASS(TCriUserJobEnvironment)
DEFINE_REFCOUNTED_TYPE(TCriUserJobEnvironment)

////////////////////////////////////////////////////////////////////////////////

struct TCriJobProxyConfig
{
    TCriJobProxyConfig() = default;
    explicit TCriJobProxyConfig(const TJobProxyInternalConfigPtr& config)
        : DockerImage(config->DockerImage)
        , SlotPath(config->SlotPath)
        , Binds(config->Binds)
    { }

    std::optional<std::string> DockerImage;
    std::string SlotPath;
    std::vector<TBindConfigPtr> Binds;
};

struct TSidecarCriConfig
{
    TSidecarJobSpecPtr JobSpec;
    NCri::TCriContainerSpecPtr ContainerSpec;
    std::string Command;
};

class TCriJobProxyEnvironment
    : public IJobProxyEnvironment
{
public:
    TCriJobProxyEnvironment(
        TCriJobProxyConfig criJobProxyConfig,
        TCriJobEnvironmentConfigPtr criJobEnvironmentConfig,
        IInvokerPtr invoker,
        const std::string& jobProxySlotPath,
        std::function<void(TError)> failedSidecarCallback)
        : CriJobProxyConfig_(std::move(criJobProxyConfig))
        , CriJobEnvironmentConfig_(std::move(criJobEnvironmentConfig))
        , Invoker_(std::move(invoker))
        , ProcessWorkingDirectory_(NFS::CombinePaths(jobProxySlotPath, GetSandboxRelPath(ESandboxKind::User)))
        , FailedSidecarCallback_(std::move(failedSidecarCallback))
        , Executor_(CreateCriExecutor(CriJobEnvironmentConfig_->CriExecutor))
        , ImageCache_(NContainers::NCri::CreateCriImageCache(CriJobEnvironmentConfig_->CriImageCache, Executor_))
    { }

    void SetCpuGuarantee(double /*value*/) override
    {
        YT_TLOG_WARNING("CPU guarantees are not supported in CRI job environment");
    }

    void SetCpuLimit(double /*value*/) override
    {
        YT_TLOG_WARNING("CPU limits are not supported in CRI job environment");
    }

    void SetCpuPolicy(const std::string& /*value*/) override
    {
        YT_TLOG_WARNING("CPU policy is not supported in CRI job environment");
    }

    TErrorOr<std::optional<TJobEnvironmentCpuStatistics>> GetCpuStatistics() const override
    {
        return {};
    }

    TErrorOr<std::optional<TJobEnvironmentBlockIOStatistics>> GetBlockIOStatistics() const override
    {
        return {};
    }

    std::optional<TJobEnvironmentMemoryStatistics> GetJobMemoryStatistics() const noexcept override
    {
#ifdef _linux_
        auto statistics = NCGroups::TSelfCGroupsStatisticsFetcher::Get()->GetMemoryStatistics();
        return TJobEnvironmentMemoryStatistics{
            .ResidentAnon = statistics.AnonWithSwapCached,
            .TmpfsUsage = statistics.TmpfsUsage,
            .MappedFile = statistics.MappedFile,
            .MajorPageFaults = statistics.MajorPageFaults,
        };
#else
        return std::nullopt;
#endif
    }

    std::optional<TJobEnvironmentBlockIOStatistics> GetJobBlockIOStatistics() const noexcept override
    {
#ifdef _linux_
        auto statistics = NCGroups::TSelfCGroupsStatisticsFetcher::Get()->GetIOStatistics();
        return TJobEnvironmentBlockIOStatistics{
            .IOReadByte = statistics.IOReadByte,
            .IOWriteByte = statistics.IOWriteByte,
            .IOReadOps = statistics.IOReadOps,
            .IOWriteOps = statistics.IOWriteOps,
        };
#else
        return std::nullopt;
#endif
    }

    std::optional<TJobEnvironmentCpuStatistics> GetJobCpuStatistics() const noexcept override
    {
#ifdef _linux_
        auto statistics = NCGroups::TSelfCGroupsStatisticsFetcher::Get()->GetCpuStatistics();
        return TJobEnvironmentCpuStatistics{
            .UserUsageTime = statistics.UserTime,
            .SystemUsageTime = statistics.SystemTime,
        };
#else
        return std::nullopt;
#endif
    }

    std::optional<i64> GetJobOomKillCount() const noexcept override
    {
#ifdef _linux_
        try {
            return NCGroups::TSelfCGroupsStatisticsFetcher::Get()->GetOomKillCount();
        } catch (const std::exception& ex) {
            YT_TLOG_WARNING("Failed to get OOM kill count")
                .With(ex);
            return std::nullopt;
        }
#else
        return std::nullopt;
#endif
    }

    bool UseExecFromLayer() const override
    {
        return false;
    }

    IUserJobEnvironmentPtr CreateUserJobEnvironment(
        TJobId /*jobId*/,
        const TUserJobEnvironmentOptions& options) override
    {
        if (options.RootFS) {
            THROW_ERROR_EXCEPTION("Root FS isolation is not supported in CRI job environment");
        }

        if (!options.GpuIndexes.empty()) {
            // This could only happen in tests, e.g. TestSchedulerGpu.
            YT_TLOG_WARNING("GPU devices are not supported in CRI job environment");
        }

        if (options.EnablePortoMemoryTracking) {
            THROW_ERROR_EXCEPTION("Porto memory tracking is not supported in CRI job environment");
        }

        return New<TCriUserJobEnvironment>(this);
    }

    void PrepareSidecar(
        const std::string& sidecarName,
        const TSidecarStartInfo& sidecar)
    {
        const auto& podDescriptor = CriJobEnvironmentConfig_->PodDescriptor;
        const auto& podSpec = CriJobEnvironmentConfig_->PodSpec;
        const auto& sidecarSpec = sidecar.Spec;

        // Prepare the sidecar container spec.
        auto containerSpec = New<NCri::TCriContainerSpec>();

        containerSpec->Name = Format("sidecar-%v-%v-%v", podDescriptor->Name, podSpec->Name, sidecarName);
        containerSpec->Environment = sidecar.GetEnvironment();

        // If no Docker image is provided, use the one from the main job; fallback to the
        // job proxy image if none is available.
        containerSpec->Image.Image = sidecarSpec->DockerImage.value_or(
            CriJobProxyConfig_.DockerImage.value_or(
                CriJobEnvironmentConfig_->JobProxyImage));

        containerSpec->Resources.CpuLimit = sidecarSpec->CpuLimit;
        containerSpec->Resources.MemoryLimit = sidecarSpec->MemoryLimit;

        if (const auto& cpusetCpu = podSpec->Resources.CpusetCpus; cpusetCpu != EmptyCpuSet) {
            containerSpec->Resources.CpusetCpus = cpusetCpu;
        }

        containerSpec->CapabilitiesToAdd.push_back("SYS_PTRACE");

        containerSpec->BindMounts.push_back(NCri::TCriBindMount{
            .ContainerPath = CriJobProxyConfig_.SlotPath,
            .HostPath = CriJobProxyConfig_.SlotPath,
            .ReadOnly = false,
        });

        containerSpec->BindMounts.push_back(NCri::TCriBindMount{
            .ContainerPath = "/slot",
            .HostPath = CriJobProxyConfig_.SlotPath,
            .ReadOnly = false,
        });

        for (const auto& bindMount : CriJobEnvironmentConfig_->JobProxyBindMounts) {
            containerSpec->BindMounts.push_back(NCri::TCriBindMount{
                .ContainerPath = bindMount->InternalPath,
                .HostPath = bindMount->ExternalPath,
                .ReadOnly = bindMount->ReadOnly,
            });
        }

        for (const auto& bind : CriJobProxyConfig_.Binds) {
            containerSpec->BindMounts.push_back(NCri::TCriBindMount{
                .ContainerPath = bind->InternalPath,
                .HostPath = bind->ExternalPath,
                .ReadOnly = bind->ReadOnly,
            });
        }

        containerSpec->Credentials.Uid = ::getuid();
        containerSpec->Credentials.Gid = ::getgid();

        // More or less the same logic as in spawning of the job proxy, but it may change
        // pretty drastically when we get to the actual resource management implementation step.
        if (CriJobEnvironmentConfig_->GpuConfig) {
            const auto& gpuContainerConfig = CriJobEnvironmentConfig_->GpuConfig;
            containerSpec->Environment["NVIDIA_DRIVER_CAPABILITIES"] = gpuContainerConfig->NvidiaDriverCapabilities;
            containerSpec->Environment["NVIDIA_VISIBLE_DEVICES"] = gpuContainerConfig->NvidiaVisibleDevices;

            for (const auto& devicePath : gpuContainerConfig->InfinibandDevices) {
                containerSpec->BindDevices.push_back(NCri::TCriBindDevice{
                    .ContainerPath = devicePath,
                    .HostPath = devicePath,
                    .Permissions = NCri::ECriBindDevicePermissions::Read | NCri::ECriBindDevicePermissions::Write,
                });
            }

            if (!gpuContainerConfig->InfinibandDevices.empty()) {
                YT_TLOG_DEBUG("Binding InfiniBand devices to sidecar container")
                    .With("Devices", gpuContainerConfig->InfinibandDevices);

                // Code using InfiniBand devices usually requires CAP_IPC_LOCK.
                // See https://catalog.ngc.nvidia.com/orgs/hpc/containers/preflightcheck.
                containerSpec->CapabilitiesToAdd.push_back("IPC_LOCK");
            }
        }

        // Save them for later use.
        RunningSidecars_[sidecarName] = TRunningSidecar{
            .Config = TSidecarCriConfig{
                sidecarSpec,
                std::move(containerSpec),
                sidecarSpec->Command,
            },
        };
    }

    void StartSidecars(const THashMap<std::string, TSidecarStartInfo>& sidecars) override
    {
        for (const auto& [name, sidecar] : sidecars) {
            PrepareSidecar(name, sidecar);
        }
        for (const auto& [name, _] : RunningSidecars_) {
            Invoker_->Invoke(BIND(&TCriJobProxyEnvironment::StartSidecar, MakeStrong(this), name));
        }
    }

    void StartSidecar(const std::string& name)
    {
        // Sidecars can start in parallel. Shutdown must wait for both CreateContainer
        // and StartContainer inside Spawn() before calling Kill().
        auto guard = WaitFor(TAsyncLockReaderGuard::Acquire(&SidecarsLock_))
            .ValueOrThrow();
        if (ShutdownStarted_) {
            return;
        }

        auto& sidecar = GetOrCrash(RunningSidecars_, name);

        // The given command is passed into the containerd as:
        // - Command: /bin/bash
        // - Args: ["-c", "THE_COMMAND"]
        auto process = Executor_->CreateProcess(
            "/bin/bash",
            sidecar.Config.ContainerSpec,
            CriJobEnvironmentConfig_->PodDescriptor,
            CriJobEnvironmentConfig_->PodSpec);
        process->AddArguments(std::vector<std::string>{"-c", sidecar.Config.Command});
        process->SetWorkingDirectory(ProcessWorkingDirectory_);
        sidecar.Process = std::move(process);
        sidecar.Future = sidecar.Process->Spawn();
        sidecar.FutureCallbackCookie = sidecar.Future.Subscribe(BIND_NO_PROPAGATE(
            &TCriJobProxyEnvironment::OnSidecarFinished,
            MakeStrong(this),
            name)
            .Via(Invoker_));
    }

    void OnSidecarFinished(const std::string& sidecarName, const TErrorOr<void>& exitValue)
    {
        YT_TLOG_INFO("Sidecar has finished the execution")
            .With("SidecarName", sidecarName)
            .With("ExitValue", exitValue);

        // When a sidecar exits, we need to take an appropriate action depending on the RestartPolicy.
        auto restartPolicy = GetOrCrash(RunningSidecars_, sidecarName).Config.JobSpec->RestartPolicy;
        auto restartSidecar = [this, &sidecarName, restartPolicy, &exitValue] {
            YT_TLOG_DEBUG("Restarting the sidecar as part of the exit event processing")
                .With("SidecarName", sidecarName)
                .With("RestartPolicy", restartPolicy)
                .With("ExitValue", exitValue);
            StartSidecar(sidecarName);
        };

        switch (restartPolicy) {
            case ESidecarRestartPolicy::Always:
                // Restart in any case.
                restartSidecar();
                break;
            case ESidecarRestartPolicy::OnFailure:
                // Restart only if sidecar failed.
                if (exitValue.IsOK()) {
                    YT_TLOG_DEBUG("Not restarting the sidecar")
                        .With("SidecarName", sidecarName);
                } else {
                    restartSidecar();
                }
                break;
            case ESidecarRestartPolicy::FailOnError:
                // Do not restart in case of success, fail the whole job otherwise.
                if (exitValue.IsOK()) {
                    YT_TLOG_DEBUG("Not restarting the sidecar")
                        .With("SidecarName", sidecarName);
                    break;
                }

                YT_TLOG_DEBUG("Sidecar has failed, exiting the main job")
                    .With("SidecarName", sidecarName)
                    .With("RestartPolicy", restartPolicy)
                    .With("ExitValue", exitValue);
                if (TryShutdownSidecars()) {
                    FailedSidecarCallback_(TError("Failing the job because sidecar with \"fail_on_error\" policy has failed")
                        .With("sidecar_name", sidecarName)
                        .With("sidecar_exit_value", exitValue));
                }
                break;
        }
    }

    void ShutdownSidecars() override
    {
        TryShutdownSidecars();
    }

private:
    bool TryShutdownSidecars()
    {
        auto guard = WaitFor(TAsyncLockWriterGuard::Acquire(&SidecarsLock_))
            .ValueOrThrow();
        if (std::exchange(ShutdownStarted_, true)) {
            return false;
        }

        for (const auto& [name, sidecar] : RunningSidecars_) {
            if (!sidecar.Process) {
                continue;
            }
            sidecar.Future.Unsubscribe(sidecar.FutureCallbackCookie);
            if (sidecar.Process->IsStarted() && !sidecar.Process->IsFinished()) {
                YT_TLOG_DEBUG("Killing a CRI sidecar")
                    .With("Name", name);
                sidecar.Process->Kill(SIGKILL);
            }
        }
        return true;
    }

    const TCriJobProxyConfig CriJobProxyConfig_;
    const TCriJobEnvironmentConfigPtr CriJobEnvironmentConfig_;
    const IInvokerPtr Invoker_;
    const std::string ProcessWorkingDirectory_;
    const std::function<void(TError)> FailedSidecarCallback_;
    const NContainers::NCri::ICriExecutorPtr Executor_;
    const NContainers::NCri::ICriImageCachePtr ImageCache_;

    struct TRunningSidecar
    {
        TSidecarCriConfig Config;
        TProcessBasePtr Process;
        TFuture<void> Future;
        TFutureCallbackCookie FutureCallbackCookie;
    };

    TAsyncReaderWriterLock SidecarsLock_;
    bool ShutdownStarted_ = false;
    THashMap<std::string, TRunningSidecar> RunningSidecars_;
};

DECLARE_REFCOUNTED_CLASS(TCriJobProxyEnvironment)
DEFINE_REFCOUNTED_TYPE(TCriJobProxyEnvironment)

////////////////////////////////////////////////////////////////////////////////

IJobProxyEnvironmentPtr CreateJobProxyEnvironment(
    const TJobProxyInternalConfigPtr& config,
    IInvokerPtr invoker,
    const std::string& jobProxySlotPath,
    std::function<void(TError)> failedSidecarCallback)
{
    switch (config->JobEnvironment.GetType()) {
#ifdef _linux_
        case EJobEnvironmentType::Porto: {
            auto portoConfig = config->JobEnvironment.GetConcrete<TPortoJobEnvironmentConfig>();
            const bool hasIsolatedNetwork = config->DisableNetwork ||
                (!config->NetworkAddresses.empty() && portoConfig->PortoExecutor->EnableNetworkIsolation);

            THashMap<std::string, TPortoSidecarOptions> sidecarOptions;
            sidecarOptions.reserve(config->SidecarRootPaths.size());
            for (const auto& [name, path] : config->SidecarRootPaths) {
                TPortoSidecarOptions options{.RootPath = TAbsoluteNormalizedPath(path)};
                if (hasIsolatedNetwork) {
                    auto& network = options.Network.emplace();
                    network.HostName = config->HostName;
                    network.EnableNat64 = config->EnableNat64;
                    network.DisableNetwork = config->DisableNetwork;
                    if (!network.DisableNetwork) {
                        const auto* addresses = config->SidecarNetworkAddresses.FindPtr(name);
                        if (!addresses || addresses->empty()) {
                            THROW_ERROR_EXCEPTION("No IPv6 addresses assigned to sidecar %Qv", name);
                        }
                        YT_VERIFY(addresses->size() == config->NetworkAddresses.size());
                        network.Addresses = *addresses;
                    }
                }
                EmplaceOrCrash(sidecarOptions, name, std::move(options));
            }
            return New<TPortoJobProxyEnvironment>(
                std::move(portoConfig),
                invoker,
                std::move(sidecarOptions),
                failedSidecarCallback);
        }
#endif

        case EJobEnvironmentType::Simple:
            return New<TSimpleJobProxyEnvironment>();

        case EJobEnvironmentType::Testing:
            return New<TTestingJobProxyEnvironment>(config->JobEnvironment.GetConcrete<TTestingJobEnvironmentConfig>());

        case EJobEnvironmentType::Cri:
            return New<TCriJobProxyEnvironment>(
                TCriJobProxyConfig(config),
                config->JobEnvironment.GetConcrete<TCriJobEnvironmentConfig>(),
                std::move(invoker),
                jobProxySlotPath,
                std::move(failedSidecarCallback));

        default:
            THROW_ERROR_EXCEPTION("Unable to create resource controller for %Qlv environment",
                config->JobEnvironment.GetType());
    }
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NJobProxy
