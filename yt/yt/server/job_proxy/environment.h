#pragma once

#include "public.h"

#include <yt/yt/server/lib/job_proxy/config.h>

#include <yt/yt/library/cgroup/process.h>
#include <yt/yt/library/containers/porto_resource_tracker.h>
#include <yt/yt/library/containers/public.h>

#include <yt/yt/library/process/process.h>

#include <yt/yt/client/job_tracker_client/public.h>

#include <yt/yt/core/net/address.h>

#include <yt/yt/core/ytree/public.h>
#include <yt/yt/core/ytree/yson_struct.h>

#include <library/cpp/yt/memory/non_null_ptr.h>

#include <library/cpp/yt/misc/enum.h>

#include <util/generic/function_ref.h>

namespace NYT::NJobProxy {

////////////////////////////////////////////////////////////////////////////////

static const std::string RootFSBinaryDirectory("/ext_bin/");

////////////////////////////////////////////////////////////////////////////////

struct TJobEnvironmentCpuStatistics
{
    std::optional<TDuration> BurstUsageTime;
    std::optional<TDuration> UserUsageTime;
    std::optional<TDuration> SystemUsageTime;
    std::optional<TDuration> WaitTime;
    std::optional<TDuration> ThrottledTime;
    std::optional<TDuration> CfsThrottledTime;
    std::optional<i64> ContextSwitchesDelta;
    std::optional<i64> PeakThreadCount;
};

void Serialize(const TJobEnvironmentCpuStatistics& statistics, NYson::IYsonConsumer* consumer);

////////////////////////////////////////////////////////////////////////////////

// NB(arkady-e1ppa): All fields are used in memory_tracker
// and thus must be present (unlike block io stats for example)
// thus no optionals.
// TODO(arkady-e1ppa): Maybe use ValueOrDefault in
// ExtractJobEnvironmentMemoryStatistics?
struct TJobEnvironmentMemoryStatistics
{
    i64 ResidentAnon = 0;
    i64 TmpfsUsage = 0;
    i64 MappedFile = 0;
    i64 MajorPageFaults = 0;
};

void Serialize(const TJobEnvironmentMemoryStatistics& statistics, NYson::IYsonConsumer* consumer);

////////////////////////////////////////////////////////////////////////////////

struct TJobEnvironmentBlockIOStatistics
{
    std::optional<i64> IOReadByte;
    std::optional<i64> IOWriteByte;

    std::optional<i64> IOReadOps;
    std::optional<i64> IOWriteOps;
    std::optional<i64> IOOps;
};

void Serialize(const TJobEnvironmentBlockIOStatistics& statistics, NYson::IYsonConsumer* consumer);

////////////////////////////////////////////////////////////////////////////////

struct TJobEnvironmentNetworkStatistics
{
    std::optional<i64> TxBytes;
    std::optional<i64> TxPackets;
    std::optional<i64> TxDrops;

    std::optional<i64> RxBytes;
    std::optional<i64> RxPackets;
    std::optional<i64> RxDrops;
};

void Serialize(const TJobEnvironmentNetworkStatistics& statistics, NYson::IYsonConsumer* consumer);

////////////////////////////////////////////////////////////////////////////////

struct IProfiledEnvironment
    : public virtual TRefCounted
{
    virtual TErrorOr<std::optional<TJobEnvironmentCpuStatistics>> GetCpuStatistics() const = 0;
    virtual TErrorOr<std::optional<TJobEnvironmentBlockIOStatistics>> GetBlockIOStatistics() const = 0;
};

DEFINE_REFCOUNTED_TYPE(IProfiledEnvironment)

////////////////////////////////////////////////////////////////////////////////

class TSidecarEnvironmentBase
    : public virtual TRefCounted
{
public:
    TSidecarEnvironmentBase(
        std::string name,
        NScheduler::TSidecarJobSpecPtr spec,
        TWeakPtr<IJobProxyEnvironment> jobProxy,
        std::function<void(TError)> failedSidecarCallback);

    virtual TFuture<void> StartSidecar(const THashMap<std::string, std::string>& environment) = 0;
    virtual TFuture<void> ShutdownSidecar() = 0;
    virtual void RestartSidecar() = 0;

protected:
    const std::string Name_;
    const NScheduler::TSidecarJobSpecPtr Spec_;
    const TWeakPtr<IJobProxyEnvironment> JobProxy_;
    const std::function<void(TError)> FailedSidecarCallback_;

    virtual void OnSidecarFinished(const TError& sidecarResult);
};

DEFINE_REFCOUNTED_TYPE(TSidecarEnvironmentBase)

////////////////////////////////////////////////////////////////////////////////

struct TUserJobEnvironmentOptions
{
    //! Path to core watcher pipes directory relative to user job working directory.
    std::optional<std::string> SlotCoreWatcherDirectory;

    //! Path to core watcher pipes directory relative to job proxy working directory.
    std::optional<std::string> CoreWatcherDirectory;

    std::optional<NContainers::TRootFS> RootFS;

    std::vector<int> GpuIndexes;

    std::optional<std::string> HostName;
    std::vector<TUserJobNetworkAddressPtr> NetworkAddresses;
    bool EnableNat64;
    bool DisableNetwork;

    bool EnableFuse = false;

    bool EnableCudaGpuCoreDump = false;

    bool EnablePortoMemoryTracking = false;

    NContainers::EEnablePorto EnablePorto = NContainers::EEnablePorto::None;

    //! Non-root UID to which the trusted executor switches before executing
    //! user code. Its presence also requires starting the executor as root.
    std::optional<int> TargetUserId;

    i64 ThreadLimit;

    //! Allowed places for creation of volumes and layers. "***" means any place.
    std::vector<std::string> Places;
};

////////////////////////////////////////////////////////////////////////////////

struct TSidecarStartInfo
{
    NScheduler::TSidecarJobSpecPtr Spec;
    // Keep an unset shared name so a later assignment can restore it.
    THashMap<std::string, std::optional<std::string>> Environment;

    THashMap<std::string, std::string> GetEnvironment() const;
};

////////////////////////////////////////////////////////////////////////////////

DEFINE_ENUM(EEnvironmentVariableTarget,
    (JobOnly)
    (SidecarsOnly)
    (JobAndSidecars)
);

using TEnvironmentVariableSetter = TFunctionRef<void(
    TStringBuf name,
    TStringBuf value,
    EEnvironmentVariableTarget target)>;

struct IUserJobEnvironment
    : public virtual IProfiledEnvironment
{
    virtual std::optional<TDuration> GetBlockIOWatchdogPeriod() const = 0;

    virtual TErrorOr<std::optional<TJobEnvironmentMemoryStatistics>> GetMemoryStatistics() const = 0;

    virtual TErrorOr<std::optional<TJobEnvironmentNetworkStatistics>> GetNetworkStatistics() const = 0;

    virtual void FinalizeStatistics() = 0;

    virtual void CleanProcesses() = 0;

    virtual void SetIOThrottle(i64 operations) = 0;

    virtual TFuture<void> SpawnUserProcess(
        const std::string& path,
        const std::vector<std::string>& arguments,
        const std::string& workingDirectory) = 0;

    virtual NContainers::IInstancePtr GetUserJobInstance() const = 0;

    virtual std::optional<pid_t> GetJobRootPid() const = 0;
    virtual std::vector<pid_t> GetJobPids() const = 0;

    virtual bool IsPidNamespaceIsolationEnabled() const = 0;

    //! Assigns runtime-provided variables to their recipients during job preparation.
    virtual void ApplyEnvironmentVariables(TEnvironmentVariableSetter /*setVariable*/) const
    { }

    virtual i64 GetMajorPageFaultCount() const = 0;

    virtual std::optional<i64> GetJobOomKillCount() const noexcept = 0;

    virtual bool HasRootFS() const = 0;
};

DEFINE_REFCOUNTED_TYPE(IUserJobEnvironment)

////////////////////////////////////////////////////////////////////////////////

struct IJobProxyEnvironment
    : public virtual IProfiledEnvironment
{
    virtual void SetCpuGuarantee(double value) = 0;
    virtual void SetCpuLimit(double value) = 0;
    virtual void SetCpuPolicy(const std::string& policy) = 0;
    virtual IUserJobEnvironmentPtr CreateUserJobEnvironment(
        NJobTrackerClient::TJobId jobId,
        const TUserJobEnvironmentOptions& options) = 0;

    // TODO(gritukan, khlebnikov): For now job proxy and user job are run in the same cgroup
    // in CRI environment. This means that their statistics are indisguishable. Remove these methods
    // when separate container for job proxy is implemented.
    virtual std::optional<TJobEnvironmentBlockIOStatistics> GetJobBlockIOStatistics() const noexcept = 0;
    virtual std::optional<TJobEnvironmentMemoryStatistics> GetJobMemoryStatistics() const noexcept = 0;
    virtual std::optional<TJobEnvironmentCpuStatistics> GetJobCpuStatistics() const noexcept = 0;
    virtual std::optional<i64> GetJobOomKillCount() const noexcept = 0;

    virtual bool UseExecFromLayer() const = 0;

    virtual void StartSidecars(const THashMap<std::string, TSidecarStartInfo>& sidecars) = 0;
    virtual void ShutdownSidecars() = 0;
};

DEFINE_REFCOUNTED_TYPE(IJobProxyEnvironment)

////////////////////////////////////////////////////////////////////////////////

//! Creates a job proxy environment.
//! #failedSidecarCallback is invoked when a fatal error occurs in the sidecar(s),
//! and it is expected to fail the job.
IJobProxyEnvironmentPtr CreateJobProxyEnvironment(
    const TJobProxyInternalConfigPtr& config,
    IInvokerPtr invoker,
    const std::string& jobProxySlotPath,
    std::function<void(TError)> failedSidecarCallback);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NJobProxy
