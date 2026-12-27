#pragma once

#include "public.h"

#include <yt/yt/server/lib/job_agent/config.h>

#include <yt/yt/server/lib/job_proxy/config.h>

#include <yt/yt/server/lib/misc/config.h>

#include <yt/yt/ytlib/chunk_client/public.h>

#include <yt/yt/library/nbd/config.h>

#include <yt/yt/library/nbd/chunk/public.h>

#include <yt/yt/library/dns_over_rpc/client/config.h>

#include <yt/yt/library/gpu/config.h>

#include <yt/yt/library/tracing/jaeger/public.h>

#include <yt/yt/library/signature/components/public.h>

#include <yt/yt/core/concurrency/config.h>

#include <yt/yt/core/ytree/node.h>

#include <yt/yt/core/ytree/yson_struct.h>

namespace NYT::NExecNode {

////////////////////////////////////////////////////////////////////////////////

struct TSlotLocationConfig
    : public NServer::TDiskLocationConfig
{
    //! Maximum reported total disk capacity.
    std::optional<i64> DiskQuota;

    //! Reserve subtracted from disk capacity.
    i64 DiskUsageWatermark;

    std::string MediumName;

    //! Enforce disk space limits using disk quota.
    bool EnableDiskQuota;

    //! Watchdog threshold for heavy location queue.
    TDuration HeavyLocationQueueWatchdogThreshold;

    NServer::TDiskHealthCheckerConfigPtr DiskHealthChecker;

    REGISTER_YSON_STRUCT(TSlotLocationConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TSlotLocationConfig)

////////////////////////////////////////////////////////////////////////////////

struct TNumaNodeConfig
    : public virtual NYTree::TYsonStruct
{
    i64 NumaNodeId;
    i64 CpuCount;
    std::string CpuSet;

    REGISTER_YSON_STRUCT(TNumaNodeConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TNumaNodeConfig)

////////////////////////////////////////////////////////////////////////////////

struct TSlotManagerTestingConfig
    : public virtual NYTree::TYsonStruct
{
    //! If set, slot manager does not report JobProxyUnavailableAlert
    //! allowing scheduler to schedule jobs to current node. Such jobs are
    //! going to be aborted instead of failing; that is exactly what we test
    //! using this switch.
    bool SkipJobProxyUnavailableAlert;

    REGISTER_YSON_STRUCT(TSlotManagerTestingConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TSlotManagerTestingConfig)

struct TSlotManagerConfig
    : public virtual NYTree::TYsonStruct
{
    //! Root path for slot directories.
    std::vector<TSlotLocationConfigPtr> Locations;

    //! Use MNT_DETACH when tmpfs umount called. When option enabled the "Device is busy" error is impossible,
    //! because actual umount will be performed by Linux core asynchronously.
    bool DetachedTmpfsUmount;

    //! Polymorphic job environment configuration.
    NJobProxy::TJobEnvironmentConfig JobEnvironment;

    //! If set, user job will not receive uid.
    //! For testing purposes only.
    bool DoNotSetUserId;

    //! Chunk size used for copying chunks if #copy_chunks is set to %true in operation spec.
    i64 FileCopyChunkSize;

    TDuration DiskResourcesUpdatePeriod;

    TDuration SlotLocationStatisticsUpdatePeriod;

    //! Default medium used to run jobs without disk requests.
    std::string DefaultMediumName;

    TSlotManagerTestingConfigPtr Testing;

    std::vector<TNumaNodeConfigPtr> NumaNodes;

    //! Unfortunately, we cannot always allow non-root volumes to be created. I know of two cases where this flag must be disabled:
    //! 1) The node uses Simple environment but is not running as root.
    //! 2) The node runs in a CRI environment, but the Kubernetes configuration for the node container does not set mountPropagation: Bidirectional.
    bool EnableNonRootVolumes;

    REGISTER_YSON_STRUCT(TSlotManagerConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TSlotManagerConfig)

////////////////////////////////////////////////////////////////////////////////

struct TSlotManagerDynamicConfig
    : public NYTree::TYsonStruct
{
    TJobDirectoryManagerDynamicConfigPtr JobDirectoryManager;

    TVolumeManagerDynamicConfigPtr VolumeManager;

    bool DisableJobsOnGpuCheckFailure;

    //! Enforce disk space limits in periodic disk resources update.
    bool CheckDiskSpaceLimit;

    //! How to distribute cpu resources between 'common' and 'idle' slots.
    double IdleCpuFraction;

    bool EnableNumaNodeScheduling;

    bool EnableJobEnvironmentResurrection;

    int MaxConsecutiveGpuJobFailures;

    int MaxConsecutiveJobAborts;

    TConstantBackoffOptions DisableJobsBackoffStrategy;

    // COMPAT(psushin): temporary flag to disable CloseAllDescriptors machinery.
    bool ShouldCloseDescriptors;

    TDuration SlotInitTimeout;

    TDuration SlotReleaseTimeout;

    TDuration VolumeReleaseTimeout;

    //! Timeout for removing volumes from porto place during slot cleanup.
    TDuration RemoveVolumesFromPortoPlaceTimeout;

    //! Timeout for removing layers from porto place during slot cleanup.
    TDuration RemoveLayersFromPortoPlaceTimeout;

    bool AbortOnFreeVolumeSynchronizationFailed;

    bool AbortOnJobsDisabled;

    bool EnableContainerDeviceChecker;

    bool RestartContainerAfterFailedDeviceCheck;

    NServer::TDiskHealthCheckerDynamicConfigPtr DiskHealthChecker;

    //! Copy artifacts without blocking any of the slot location IO invokers.
    bool EnableAsyncArtifactCopy;

    TDuration CopyRateAggregatorHalfLife;

    //! Polymorphic job environment configuration.
    NJobProxy::TJobEnvironmentConfig JobEnvironment;

    //! This is applied to all locations.
    NServer::TDiskLocationDynamicConfigPtr LocationConfigPatch;

    REGISTER_YSON_STRUCT(TSlotManagerDynamicConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TSlotManagerDynamicConfig)

////////////////////////////////////////////////////////////////////////////////

struct TJobDirectoryManagerDynamicConfig
    : public NYTree::TYsonStruct
{
    NContainers::TPortoExecutorDynamicConfigPtr PortoExecutor;

    REGISTER_YSON_STRUCT(TJobDirectoryManagerDynamicConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TJobDirectoryManagerDynamicConfig)

////////////////////////////////////////////////////////////////////////////////

struct TVolumeManagerDynamicConfig
    : public NYTree::TYsonStruct
{;
    TLayerCacheDynamicConfigPtr LayerCache;

    //! For testing purpuses.
    bool ThrowOnPrepareVolume;

    //! For testing purposes.
    bool ThrowOnPrepareLayers;

    REGISTER_YSON_STRUCT(TVolumeManagerDynamicConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TVolumeManagerDynamicConfig)

////////////////////////////////////////////////////////////////////////////////

struct TLayerCacheDynamicConfig
    : public NYTree::TYsonStruct
{
    NContainers::TPortoExecutorDynamicConfigPtr VolumePortoExecutor;
    NContainers::TPortoExecutorDynamicConfigPtr LayerPortoExecutor;

    //! For testing.
    std::optional<TDuration> DelayAfterLayerImported;

    //! Node-wide limit on layer imports running concurrently across all locations.
    int LayerImportConcurrency;

    bool EnableAsyncLayerRemoval;

    bool AbortOnOperationWithVolumeFailed;

    bool AbortOnOperationWithLayerFailed;

    NServer::TDiskHealthCheckerDynamicConfigPtr DiskHealthChecker;

    TTmpfsLayerCacheDynamicConfigPtr TmpfsCache;

    NServer::TDiskLocationDynamicConfigPtr LocationConfigPatch;

    REGISTER_YSON_STRUCT(TLayerCacheDynamicConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TLayerCacheDynamicConfig)

////////////////////////////////////////////////////////////////////////////////

struct TTmpfsLayerCacheDynamicConfig
    : public NYTree::TYsonStruct
{
    NContainers::TPortoExecutorDynamicConfigPtr PortoExecutor;

    REGISTER_YSON_STRUCT(TTmpfsLayerCacheDynamicConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TTmpfsLayerCacheDynamicConfig)

////////////////////////////////////////////////////////////////////////////////

struct TUserJobSensor
    : public NYTree::TYsonStruct
{
    NProfiling::EMetricType Type;

    std::string ProfilingName;

    REGISTER_YSON_STRUCT(TUserJobSensor);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TUserJobSensor)

////////////////////////////////////////////////////////////////////////////////

//! Description of a user job monitoring sensor which is produced from a given job statistic.
struct TUserJobStatisticSensor
    : public TUserJobSensor
{
    NYPath::TYPath Path;

    REGISTER_YSON_STRUCT(TUserJobStatisticSensor);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TUserJobStatisticSensor)

////////////////////////////////////////////////////////////////////////////////

struct TUserJobMonitoringDynamicConfig
    : public NYTree::TYsonStruct
{
    THashMap<std::string, TUserJobStatisticSensorPtr> StatisticSensors;

    static const THashMap<std::string, TUserJobStatisticSensorPtr>& GetDefaultStatisticSensors();

    REGISTER_YSON_STRUCT(TUserJobMonitoringDynamicConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TUserJobMonitoringDynamicConfig)

////////////////////////////////////////////////////////////////////////////////

struct THeartbeatReporterDynamicConfigBase
    : public NYTree::TYsonStruct
{
    NConcurrency::TRetryingPeriodicExecutorOptions HeartbeatExecutor;

    //! Timeout of the exec node heartbeat RPC request.
    TDuration HeartbeatTimeout;

    bool EnableTracing;

    NTracing::TSamplerConfigPtr TracingSampler;

    REGISTER_YSON_STRUCT(THeartbeatReporterDynamicConfigBase);

    static void Register(TRegistrar registrar);
};

void FormatValue(TStringBuilderBase* builder, const THeartbeatReporterDynamicConfigBase& config, TStringBuf spec);

////////////////////////////////////////////////////////////////////////////////

struct TControllerAgentConnectorDynamicConfig
    : public THeartbeatReporterDynamicConfigBase
{
    TDuration JobStalenessDelay;

    TDuration SettleJobsTimeout;

    TDuration TestHeartbeatDelay;

    NConcurrency::TThroughputThrottlerConfigPtr StatisticsThrottler;
    TDuration RunningJobStatisticsSendingBackoff;

    bool ResendFullJobInfo;

    bool OmitDataStatisticsFromYson;
    bool CompactJobStatistics;

    REGISTER_YSON_STRUCT(TControllerAgentConnectorDynamicConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TControllerAgentConnectorDynamicConfig)

void FormatValue(TStringBuilderBase* builder, const TControllerAgentConnectorDynamicConfig& config, TStringBuf spec);

////////////////////////////////////////////////////////////////////////////////

struct TMasterConnectorDynamicConfig
    : public THeartbeatReporterDynamicConfigBase
{
    REGISTER_YSON_STRUCT(TMasterConnectorDynamicConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TMasterConnectorDynamicConfig)

////////////////////////////////////////////////////////////////////////////////

struct TChunkCacheDynamicConfig
    : public NYTree::TYsonStruct
{
    bool TestCacheLocationDisabling;

    // TODO(dann239): Move these into exec node cache location config.
    bool TestDisableOnOutOfDiskSpace;
    bool EnablePendingDownloadsTracker;
    bool EnforceCacheQuota;
    i64 DiskSpaceGapBytes;

    REGISTER_YSON_STRUCT(TChunkCacheDynamicConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TChunkCacheDynamicConfig)

////////////////////////////////////////////////////////////////////////////////

struct TSchedulerConnectorDynamicConfig
    : public THeartbeatReporterDynamicConfigBase
{
    bool SendHeartbeatOnResourcesReleased;

    bool IncludeReleasingResourcesInSchedulerHeartbeat;

    bool UseProfilingTagsFromScheduler;

    TDuration RequestNewAgentDelay;

    bool ConsiderUserJobFreeMemoryWatermark;

    REGISTER_YSON_STRUCT(TSchedulerConnectorDynamicConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TSchedulerConnectorDynamicConfig)

////////////////////////////////////////////////////////////////////////////////

struct TJobInputCacheDynamicConfig
    : public NYTree::TYsonStruct
{
    bool Enabled;

    std::optional<i64> JobCountThreshold;

    NChunkClient::TBlockCacheDynamicConfigPtr BlockCache;
    TSlruCacheDynamicConfigPtr MetaCache;
    NChunkClient::TErasureReaderConfigPtr Reader;

    i64 TotalInFlightBlockSize;

    double FallbackTimeoutFraction;

    REGISTER_YSON_STRUCT(TJobInputCacheDynamicConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TJobInputCacheDynamicConfig)

////////////////////////////////////////////////////////////////////////////////

struct TGpuManagerTestingConfig
    : public NYTree::TYsonStruct
{
    //! This is a special testing option.
    //! Instead of normal gpu discovery, it forces the node to believe the number of GPUs passed in the config.
    bool TestResource;

    //! These options enable testing gpu layers and setup commands.
    bool TestLayers;

    bool TestSetupCommands;

    bool TestExtraGpuCheckCommandFailure;

    int TestGpuCount;

    double TestUtilizationGpuRate;

    TDuration TestGpuInfoUpdatePeriod;

    REGISTER_YSON_STRUCT(TGpuManagerTestingConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TGpuManagerTestingConfig);

////////////////////////////////////////////////////////////////////////////////

struct TGpuManagerConfig
    : public NYTree::TYsonStruct
{
    bool Enable;

    std::optional<NYPath::TYPath> DriverLayerDirectoryPath;
    std::optional<std::string> DriverVersion;

    NGpu::TGpuInfoProviderConfig GpuInfoProvider;

    TGpuManagerTestingConfigPtr Testing;

    bool UseGpuInfoProviderForDeviceDiscovery;

    EGpuFlavor GpuFlavor;

    REGISTER_YSON_STRUCT(TGpuManagerConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TGpuManagerConfig)

////////////////////////////////////////////////////////////////////////////////

struct TGpuManagerDynamicConfig
    : public NYTree::TYsonStruct
{
    TDuration HealthCheckTimeout;
    TDuration HealthCheckPeriod;
    TDuration HealthCheckFailureBackoff;

    TDuration RdmaDeviceInfoUpdateTimeout;
    TDuration RdmaDeviceInfoUpdatePeriod;

    std::optional<TShellCommandConfigPtr> JobSetupCommand;

    NConcurrency::TPeriodicExecutorOptions DriverLayerFetching;

    THashMap<std::string, std::string> CudaToolkitMinDriverVersion;

    NGpu::TGpuInfoProviderConfig GpuInfoProvider;

    //! This option is specific to nvidia-container-runtime.
    std::string DefaultNvidiaDriverCapabilities;

    bool EnableNetworkServiceLevel;
    TDuration ApplyNetworkServiceLevelTimeout;

    std::optional<bool> UseGpuInfoProviderForDeviceDiscovery;

    REGISTER_YSON_STRUCT(TGpuManagerDynamicConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TGpuManagerDynamicConfig)

////////////////////////////////////////////////////////////////////////////////

struct TShellCommandConfig
    : public NYTree::TYsonStruct
{
    std::string Path;
    std::vector<std::string> Args;
    THashMap<std::string, std::string> EnvironmentVariables;

    REGISTER_YSON_STRUCT(TShellCommandConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TShellCommandConfig)

////////////////////////////////////////////////////////////////////////////////

struct TTestingConfig
    : public NYTree::TYsonStruct
{
    bool FailAddressResolve;

    std::optional<TDuration> DelayInArtifactsCaching;

    REGISTER_YSON_STRUCT(TTestingConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TTestingConfig)

struct TJobProbeConfig
    : public NYTree::TYsonStruct
{
    TDuration RpcTimeout;

    REGISTER_YSON_STRUCT(TJobProbeConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TJobProbeConfig)

struct TJobCommonConfig
    : public NYTree::TYsonStruct
{
    int NodeDirectoryPrepareRetryCount;

    TDuration NodeDirectoryPrepareBackoffTime;

    bool FilterInputNodeDirectory;

    TDuration JobProxyPreparationTimeout;

    TDuration WaitingForJobCleanupTimeout;

    std::optional<TDuration> JobPrepareTimeLimit;

    //! Job container host name is <pattern>.<node address>; supports $(SlotIndex).
    std::string JobHostNamePrefixPattern;

    //! This option is used for testing purposes only.
    //! Adds inner errors for failed jobs.
    bool TestJobErrorTruncation;

    TDuration MemoryTrackerCachePeriod;

    TDuration SMapsMemoryTrackerCachePeriod;

    TUserJobMonitoringDynamicConfigPtr UserJobMonitoring;

    TDuration SensorDumpTimeout;

    bool TreatJobProxyFailureAsAbort;

    // These are panic buttons.
    // They should not live for too long (we eventually should turn on
    // TreatJobProxyFailureAsAbort).
    bool TreatJobProxyPreparationFailureAsAbort;
    bool TreatJobProxyIOErrorAsAbort;

    std::optional<TShellCommandConfigPtr> JobSetupCommand;
    std::string SetupCommandUser;

    std::optional<int> StatisticsOutputTableCountLimit;

    //! Job throttler config, eg. its RPC timeout and backoff.
    NJobProxy::TJobThrottlerConfigPtr JobThrottler;

    i64 VirtualSandboxSquashFSBlockSize;

    TJobProbeConfigPtr JobProbe;

    TTestingConfigPtr Testing;

    TDuration JobCleanupTimeout;

    TDuration JobFinishTimeoutAfterInterruptionCallFailed;

    //! Period between statistics reports to operations archive for running jobs.
    std::optional<TDuration> StatisticsReportingPeriod;

    REGISTER_YSON_STRUCT(TJobCommonConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TJobCommonConfig)

////////////////////////////////////////////////////////////////////////////////

struct TAllocationConfig
    : public NYTree::TYsonStruct
{
    bool EnableMultipleJobs;

    REGISTER_YSON_STRUCT(TAllocationConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TAllocationConfig)

////////////////////////////////////////////////////////////////////////////////

struct TJobControllerTestingConfig
    : public NYTree::TYsonStruct
{
    std::optional<TDuration> ResourceAcquisitionDelay;

    bool ReleaseJobCleanupDelays;

    REGISTER_YSON_STRUCT(TJobControllerTestingConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TJobControllerTestingConfig)

////////////////////////////////////////////////////////////////////////////////

struct TJobControllerDynamicConfig
    : public NYTree::TYsonStruct
{
    TDuration WaitingForResourcesTimeout;

    TDuration CpuOverdraftTimeout;

    //! Default disk space request.
    i64 MinRequiredDiskSpace;

    TDuration MemoryOverdraftTimeout;

    TDuration ResourceAdjustmentPeriod;

    TDuration RecentlyRemovedJobsCleanPeriod;
    TDuration RecentlyRemovedJobsStoreTimeout;

    TDuration JobProxyBuildInfoUpdatePeriod;

    bool DisableJobProxyProfiling;

    NJobProxy::TJobProxyDynamicConfigPtr JobProxy;

    TDuration UnknownOperationJobsRemovalDelay;

    TDuration DisabledJobsInterruptionTimeout;

    TJobCommonConfigPtr JobCommon;

    TDuration ProfilingPeriod;

    bool ProfileJobProxyProcessExit;

    TJobControllerTestingConfigPtr Testing;

    TAllocationConfigPtr Allocation;

    REGISTER_YSON_STRUCT(TJobControllerDynamicConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TJobControllerDynamicConfig)

////////////////////////////////////////////////////////////////////////////////

struct TNbdClientConfig
    : public NYTree::TYsonStruct
{
    TDuration IOTimeout;
    TDuration ReconnectTimeout;
    int ConnectionCount;

    REGISTER_YSON_STRUCT(TNbdClientConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TNbdClientConfig)

////////////////////////////////////////////////////////////////////////////////

struct TNbdConfig
    : public NYTree::TYsonStruct
{
    bool Enabled;
    bool ReadWriteEnabled;
    TNbdClientConfigPtr Client;
    NNbd::TNbdServerConfigPtr Server;
    //! Read-only Cypress layers pick up reader settings on a volume cache miss.
    //! Existing volumes keep their settings.
    NChunkClient::TReplicationReaderConfigPtr Reader;
    i64 BlockCacheCompressedDataCapacity;

    //! Optional write-back cache for each chunk-backed RW NBD device.
    NNbd::NChunk::TPageCacheConfigPtr PageCache;

    REGISTER_YSON_STRUCT(TNbdConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TNbdConfig)

////////////////////////////////////////////////////////////////////////////////

struct TJobProxyLoggingConfig
    : public NYTree::TYsonStruct
{
    EJobProxyLoggingMode Mode;

    NLogging::TLogManagerConfigPtr LogManagerTemplate;

    std::optional<std::string> JobProxyStderrPath;
    std::optional<std::string> ExecutorStderrPath;

    REGISTER_YSON_STRUCT(TJobProxyLoggingConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TJobProxyLoggingConfig)

////////////////////////////////////////////////////////////////////////////////

struct TJobProxyConfig
    : public NYTree::TYsonStruct
{
    TJobProxyLoggingConfigPtr JobProxyLogging;

    NTracing::TJaegerTracerConfigPtr JobProxyJaeger;

    NDns::TDnsOverRpcResolverConfigPtr JobProxyDnsOverRpcResolver;

    NAuth::TAuthenticationManagerConfigPtr JobProxyAuthenticationManager;

    NJobProxy::TCoreWatcherConfigPtr CoreWatcher;

    NApi::NNative::TConnectionCompoundConfigPtr ClusterConnection;

    NBus::NTcp::TBusClientConfigPtr SupervisorConnection;

    TDuration SupervisorRpcTimeout;

    TDuration JobProxyHeartbeatPeriod;

    bool JobProxySendHeartbeatBeforeAbort;

    //! This option is used for testing purposes only.
    //! It runs job shell under root user instead of slot user.
    bool TestPollJobShell;

    //! This option can disable memory limit check for user jobs.
    //! Used in arcadia tests, since it's almost impossible to set
    //! proper memory limits for asan builds.
    bool CheckUserJobMemoryLimit;

    //! Enables job abort on violated memory reserve.
    bool AlwaysAbortOnMemoryReserveOverdraft;

    //! Forward variables from job proxy environment to user job.
    bool ForwardAllEnvironmentVariables;

    //! Defines environment variables for job proxy, optionally exported to user job.
    std::vector<NJobProxy::TEnvironmentVariableConfigPtr> EnvironmentVariables;

    REGISTER_YSON_STRUCT(TJobProxyConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TJobProxyConfig)

////////////////////////////////////////////////////////////////////////////////

struct TLogDumpConfig
    : public NYTree::TYsonStruct
{
    i64 BufferSize;

    // Name of the log writer which is used for dump.
    std::string LogWriterName;

    REGISTER_YSON_STRUCT(TLogDumpConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TLogDumpConfig)

////////////////////////////////////////////////////////////////////////////////

struct TJobProxyLogManagerConfig
    : public NYTree::TYsonStruct
{
    int ShardingKeyLength;

    TDuration LogsStoragePeriod;

    // Value std::nullopt means unlimited concurrency.
    int DirectoryTraversalConcurrency;

    TDuration LocationCheckPeriod;

    TLogDumpConfigPtr LogDump;

    std::string JobProxyLogSymlinksPath;

    std::vector<TJobProxyLogManagerLocationConfigPtr> Locations;

    REGISTER_YSON_STRUCT(TJobProxyLogManagerConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TJobProxyLogManagerConfig)

////////////////////////////////////////////////////////////////////////////////

struct TLogDumpDynamicConfig
    : public NYTree::TYsonStruct
{
    std::optional<i64> BufferSize;

    // Name of the log writer which is used for dump.
    std::optional<std::string> LogWriterName;

    REGISTER_YSON_STRUCT(TLogDumpDynamicConfig);

    static void Register(TRegistrar registrar);
};

DECLARE_REFCOUNTED_STRUCT(TLogDumpDynamicConfig)

DEFINE_REFCOUNTED_TYPE(TLogDumpDynamicConfig)

struct TJobProxyLogManagerDynamicConfig
    : public NYTree::TYsonStruct
{
    std::optional<TDuration> LocationCheckPeriod;
    std::optional<TDuration> LogsStoragePeriod;
    std::optional<int> DirectoryTraversalConcurrency;

    TLogDumpDynamicConfigPtr LogDump;

    REGISTER_YSON_STRUCT(TJobProxyLogManagerDynamicConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TJobProxyLogManagerDynamicConfig);

////////////////////////////////////////////////////////////////////////////////

struct TJobProxyLogManagerLocationConfig
    : public NYTree::TYsonStruct
{
    std::string Path;

    REGISTER_YSON_STRUCT(TJobProxyLogManagerLocationConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TJobProxyLogManagerLocationConfig);

////////////////////////////////////////////////////////////////////////////////

struct TExecNodeConfig
    : public NYTree::TYsonStruct
{
    //! Bind mounts added for all user job containers.
    //! Should include ChunkCache if artifacts are passed by symlinks.
    std::vector<NJobProxy::TBindConfigPtr> RootFSBinds;

    TSlotManagerConfigPtr SlotManager;

    TGpuManagerConfigPtr GpuManager;

    NProfiling::TSolomonExporterConfigPtr JobProxySolomonExporter;

    TJobProxyConfigPtr JobProxy;

    TJobProxyLogManagerConfigPtr JobProxyLogManager;

    NSignature::TSignatureComponentsConfigPtr SignatureComponents;

    REGISTER_YSON_STRUCT(TExecNodeConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TExecNodeConfig)

////////////////////////////////////////////////////////////////////////////////

struct TExecNodeDynamicConfig
    : public NYTree::TYsonStruct
{
    TMasterConnectorDynamicConfigPtr MasterConnector;

    TSlotManagerDynamicConfigPtr SlotManager;

    TGpuManagerDynamicConfigPtr GpuManager;

    TJobProxyLogManagerDynamicConfigPtr JobProxyLogManager;

    TJobControllerDynamicConfigPtr JobController;

    NServer::TJobReporterConfigPtr JobReporter;

    TSchedulerConnectorDynamicConfigPtr SchedulerConnector;

    TControllerAgentConnectorDynamicConfigPtr ControllerAgentConnector;

    NConcurrency::TThroughputThrottlerConfigPtr UserJobContainerCreationThrottler;

    TChunkCacheDynamicConfigPtr ChunkCache;

    TJobInputCacheDynamicConfigPtr JobInputCache;

    TNbdConfigPtr Nbd;

    NSignature::TSignatureComponentsConfigPtr SignatureComponents;

    REGISTER_YSON_STRUCT(TExecNodeDynamicConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TExecNodeDynamicConfig)

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NExecNode
