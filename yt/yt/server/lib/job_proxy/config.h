#pragma once

#include "public.h"

#include <yt/yt/server/lib/misc/config.h>

#include <yt/yt/server/lib/api_service/config.h>

#include <yt/yt/ytlib/auth/config.h>

#include <yt/yt/ytlib/hydra/config.h>

#include <yt/yt/ytlib/api/native/config.h>

#include <yt/yt/ytlib/job_proxy/public.h>
#include <yt/yt/ytlib/job_proxy/config.h>

#include <yt/yt/library/server_program/config.h>

#include <yt/yt/library/containers/config.h>

#include <yt/yt/library/containers/cri/config.h>

#include <yt/yt/library/tracing/jaeger/config.h>

#include <yt/yt/client/file_client/config.h>

#include <yt/yt/core/bus/tcp/config.h>

#include <yt/yt/core/http/config.h>

#include <yt/yt/core/concurrency/public.h>

#include <yt/yt/core/net/address.h>

#include <yt/yt/core/ytree/fluent.h>
#include <yt/yt/core/ytree/node.h>
#include <yt/yt/core/ytree/polymorphic_yson_struct.h>
#include <yt/yt/core/ytree/yson_struct.h>

#include <yt/yt/library/dns_over_rpc/client/config.h>

namespace NYT::NJobProxy {

////////////////////////////////////////////////////////////////////////////////

struct TJobProxyTestingConfig
    : public NYTree::TYsonStruct
{
    bool FailOnJobProxySpawnedCall;

    bool FailPreparation;

    bool HaltWhenMaterializingArtifact;

    REGISTER_YSON_STRUCT(TJobProxyTestingConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TJobProxyTestingConfig)

////////////////////////////////////////////////////////////////////////////////

struct TJobThrottlerConfig
    : public NYTree::TYsonStruct
{
    TDuration MinBackoffTime;
    TDuration MaxBackoffTime;
    double BackoffMultiplier;

    TDuration RpcTimeout;

    NConcurrency::TPrefetchingThrottlerConfigPtr BandwidthPrefetch;
    NConcurrency::TPrefetchingThrottlerConfigPtr RpsPrefetch;

    REGISTER_YSON_STRUCT(TJobThrottlerConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TJobThrottlerConfig)

////////////////////////////////////////////////////////////////////////////////

struct TCoreWatcherConfig
    : public NYTree::TYsonStruct
{
    //! Cores lookup period.
    TDuration Period;

    //! Input/output operations timeout.
    TDuration IOTimeout;

    //! Finalization timeout.
    TDuration FinalizationTimeout;

    //! Cumulative timeout for cores processing.
    TDuration CoresProcessingTimeout;

    REGISTER_YSON_STRUCT(TCoreWatcherConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TCoreWatcherConfig)

////////////////////////////////////////////////////////////////////////////////

struct TUserJobNetworkAddress
    : public NYTree::TYsonStruct
{
    NNet::TIP6Address Address;

    std::string Name;

    REGISTER_YSON_STRUCT(TUserJobNetworkAddress);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TUserJobNetworkAddress)

////////////////////////////////////////////////////////////////////////////////

struct TTmpfsManagerConfig
    : public NYTree::TYsonStruct
{
    std::vector<std::string> TmpfsPaths;

    REGISTER_YSON_STRUCT(TTmpfsManagerConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TTmpfsManagerConfig)

////////////////////////////////////////////////////////////////////////////////

struct TMemoryTrackerConfig
    : public NYTree::TYsonStruct
{
    bool IncludeMemoryMappedFiles;

    bool UseSMapsMemoryTracker;

    TDuration MemoryStatisticsCachePeriod;

    REGISTER_YSON_STRUCT(TMemoryTrackerConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TMemoryTrackerConfig)

////////////////////////////////////////////////////////////////////////////////

struct TBindConfig
    : public NYTree::TYsonStruct
{
    std::string ExternalPath;
    std::string InternalPath;
    bool ReadOnly;

    REGISTER_YSON_STRUCT(TBindConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TBindConfig)

////////////////////////////////////////////////////////////////////////////////

struct TEnvironmentVariableConfig
    : public NYTree::TYsonStruct
{
    std::string Name;

    //! Load value from present variable, have priority if specified and defined.
    std::optional<std::string> EnvironmentVariable;

    //! Load value from file content.
    std::optional<std::string> FileName;

    //! Exact value, cannot be combined with file_name.
    std::optional<std::string> Value;

    //! Forward or not this variable into user job environment.
    //! Default behavior is controlled by option "forward_all_environment_variables".
    std::optional<bool> ForwardToUserJob;

    std::string LoadValue() const;

    REGISTER_YSON_STRUCT(TEnvironmentVariableConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TEnvironmentVariableConfig)

////////////////////////////////////////////////////////////////////////////////

struct TContainerGpuConfig
    : public NYTree::TYsonStruct
{
    std::string NvidiaDriverCapabilities;
    std::string NvidiaVisibleDevices;
    std::vector<std::string> InfinibandDevices;

    REGISTER_YSON_STRUCT(TContainerGpuConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TContainerGpuConfig)

////////////////////////////////////////////////////////////////////////////////

struct TJobTraceEventProcessorConfig
    : public NYTree::TYsonStruct
{
    NServer::TJobReporterConfigPtr Reporter;

    int LoggingInterval;

    REGISTER_YSON_STRUCT(TJobTraceEventProcessorConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TJobTraceEventProcessorConfig)

////////////////////////////////////////////////////////////////////////////////

struct TJobThrashingDetectorConfig
    : public NYTree::TYsonStruct
{
    bool Enabled;

    TDuration CheckPeriod;

    int MajorPageFaultCountLimit;

    // Job will be aborted upon violating MajorPageFaultCountLimit this number of times in a row.
    int LimitOverflowCountThresholdToAbortJob;

    REGISTER_YSON_STRUCT(TJobThrashingDetectorConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TJobThrashingDetectorConfig)

//! Describes configuration of a single environment.
struct TJobEnvironmentConfigBase
    : public NYTree::TYsonStruct
{
    //! When job control is enabled, system runs user jobs under fake
    //! uids in range [StartUid, StartUid + SlotCount - 1].
    int StartUid;

    TDuration MemoryWatchdogPeriod;

    TJobThrashingDetectorConfigPtr JobThrashingDetector;

    REGISTER_YSON_STRUCT(TJobEnvironmentConfigBase);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TJobEnvironmentConfigBase)

////////////////////////////////////////////////////////////////////////////////

struct TSimpleJobEnvironmentConfig
    : public TJobEnvironmentConfigBase
{
    REGISTER_YSON_STRUCT(TSimpleJobEnvironmentConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TSimpleJobEnvironmentConfig)

////////////////////////////////////////////////////////////////////////////////

DEFINE_ENUM(ETestingJobEnvironmentScenario,
    (None)
    (IncreasingMajorPageFaultCount)
);

////////////////////////////////////////////////////////////////////////////////

struct TTestingJobEnvironmentConfig
    : public TSimpleJobEnvironmentConfig
{
    ETestingJobEnvironmentScenario TestingJobEnvironmentScenario;

    REGISTER_YSON_STRUCT(TTestingJobEnvironmentConfig);

    static void Register(TRegistrar);
};

DEFINE_REFCOUNTED_TYPE(TTestingJobEnvironmentConfig)

////////////////////////////////////////////////////////////////////////////////

struct TPortoJobEnvironmentConfig
    : public TJobEnvironmentConfigBase
{
    NContainers::TPortoExecutorDynamicConfigPtr PortoExecutor;

    TDuration BlockIOWatchdogPeriod;

    THashMap<std::string, std::string> ExternalBinds;

    //! Bind mounts for sidecars, used only by integration tests.
    std::vector<TBindConfigPtr> TestSidecarBinds;

    double JobsIOWeight;
    std::optional<double> JobProxyCpuWeight;
    double NodeDedicatedCpu;

    bool UseShortContainerNames;

    // COMPAT(psushin): this is compatibility option between different versions of ytcfgen and yt_node.
    //! Used by ytcfgen, when it creates "yt_daemon" subcontainer inside iss_hook_start.
    bool UseDaemonSubcontainer;

    //! For testing purposes only.
    bool UseExecFromLayer;

    //! Backoff time between container destruction attempts.
    TDuration ContainerDestructionBackoff;

    REGISTER_YSON_STRUCT(TPortoJobEnvironmentConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TPortoJobEnvironmentConfig)

////////////////////////////////////////////////////////////////////////////////

struct TCriJobEnvironmentConfig
    : public TJobEnvironmentConfigBase
{
    NContainers::NCri::TCriExecutorConfigPtr CriExecutor;

    NContainers::NCri::TCriImageCacheConfigPtr CriImageCache;

    std::string JobProxyImage;

    //! Bind mounts for job proxy container.
    //! For now works as "root_fs_binds" because user job runs in the same container.
    std::vector<NJobProxy::TBindConfigPtr> JobProxyBindMounts;

    //! Do not bind mount jobproxy binary into container
    bool UseJobProxyFromImage;

    //! Name of the user group which has access to container management. For instance, this group
    //! should have access to containerd socket in case CRI is used. This value will only be used
    //! if sidecars are to be spawned as part of the user job. If nothing is specified, it implies
    //! that the process, running inside the sidecar, has access to the socket; for instance,
    //! it's a root.
    std::optional<std::string> ContainerUserGroupName;

    NContainers::NCri::TCriPodDescriptorPtr PodDescriptor;
    NContainers::NCri::TCriPodSpecPtr PodSpec;
    TContainerGpuConfigPtr GpuConfig;

    REGISTER_YSON_STRUCT(TCriJobEnvironmentConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TCriJobEnvironmentConfig)

////////////////////////////////////////////////////////////////////////////////

DEFINE_POLYMORPHIC_YSON_STRUCT_FOR_ENUM(JobEnvironmentConfig, EJobEnvironmentType, TJobEnvironmentConfigBase,
    ((Base)         (TJobEnvironmentConfigBase))
    ((Simple)     (TSimpleJobEnvironmentConfig))
    ((Porto)       (TPortoJobEnvironmentConfig))
    ((Testing)   (TTestingJobEnvironmentConfig))
    ((Cri)           (TCriJobEnvironmentConfig))
);

////////////////////////////////////////////////////////////////////////////////

struct TJobProxyPeakMemoryProfilerConfig
    : public NYTree::TYsonStruct
{
    bool Enabled;

    //! NB(coteeq): This is probably what you want to get symbolized profiles,
    //! but external symbolizer is very slow and consumes large amounts
    //! of memory (this is a process, so think of 30M+ of additional memory).
    //! Because of this, external symbolizer is disabled by default.
    bool RunExternalSymbolizer;

    //! If set, JP will synchronously wait for the last profile before reporting
    //! result to exec node.
    bool WaitLastProfile;

    REGISTER_YSON_STRUCT(TJobProxyPeakMemoryProfilerConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TJobProxyPeakMemoryProfilerConfig)

////////////////////////////////////////////////////////////////////////////////

struct TJobProxyInternalConfig
    : public NServer::TNativeServerBootstrapConfig
    , public TServerProgramConfig
{
    // Job-specific parameters.
    int SlotIndex = -1;

    //! Absolute path to the slot on the container runtime host.
    std::string SlotPath;

    TTmpfsManagerConfigPtr TmpfsManager;

    TMemoryTrackerConfigPtr MemoryTracker;

    //! Bind mounts for user job container.
    //! Includes "root_fs_binds" and artifacts if they are passed as bind mounts.
    std::vector<TBindConfigPtr> Binds;

    std::vector<int> GpuIndexes;

    //! Path for container root, if root volume is already prepared.
    std::optional<std::string> RootPath;

    //! Absolute path to the root filesystem of the user job container on the Porto host.
    std::optional<std::string> JobRootPathOnHost;

    //! Prepared root volume paths indexed by sidecar name.
    THashMap<std::string, std::string> SidecarRootPaths;

    //! Docker image to build root volume as part of a container.
    std::optional<std::string> DockerImage;

    //! Docker image id in local cache.
    std::optional<std::string> DockerImageId;

    // COMPAT(artemagafonov): RootFS is always writable, so the flag should be removed after the update of all nodes.
    bool MakeRootFSWritable;

    //! Enable mount of fuse device to user job container.
    bool EnableFuse;

    //! Path to write job proxy stderr (for testing purposes).
    std::optional<std::string> StderrPath;
    //! Path to write executor stderr (for testing purposes).
    std::optional<std::string> ExecutorStderrPath;

    NBus::NTcp::TBusClientConfigPtr SupervisorConnection;
    TDuration SupervisorRpcTimeout;

    NBus::NTcp::TBusClientConfigPtr TvmBridgeConnection;
    NAuth::TTvmBridgeConfigPtr TvmBridge;

    TDuration HeartbeatPeriod;
    TDuration InputPipeBlinkerPeriod;

    //! Enables reporting per-job I/O statistics to data nodes.
    //! When disabled, neither io_consumed nor io_fair_share_weight is sent,
    //! including an explicitly configured reader or writer weight.
    bool EnableJobIoStatistics;

    //! Sliding window for reporting disk I/O in jobs started by this exec node.
    TDuration IOConsumedReportWindow;

    //! Time span over which the job I/O meter retains accounted I/O history.
    TDuration JobIoMeterMaxHistoryDuration;

    TJobEnvironmentConfig JobEnvironment;

    //! Addresses derived from node local descriptor to leverage locality.
    NNodeTrackerClient::TAddressMap Addresses;
    std::string LocalHostName;
    std::optional<std::string> Rack;
    std::optional<std::string> DataCenter;

    i64 AheadMemoryReserve;

    bool AlwaysAbortOnMemoryReserveOverdraft;

    TJobThrottlerConfigPtr JobThrottler;

    //! Hostname to set in container.
    std::optional<std::string> HostName;

    bool EnableNat64;
    bool DisableNetwork;

    //! Network addresses to bind into container.
    std::vector<TUserJobNetworkAddressPtr> NetworkAddresses;
    THashMap<std::string, std::vector<NNet::TIP6Address>> SidecarNetworkAddresses;

    bool AbortOnUnrecognizedOptions;

    bool AbortOnUncaughtException;

    TCoreWatcherConfigPtr CoreWatcher;

    bool TestPollJobShell;

    //! If set, user job will not receive uid.
    //! For testing purposes only.
    bool DoNotSetUserId;

    //! This option can disable memory limit check for user jobs.
    //! Used in arcadia tests, since it's almost impossible to set
    //! proper memory limits for asan builds.
    bool CheckUserJobMemoryLimit;

    //! If set, abort user job at detecting OOM kill inside container.
    bool CheckUserJobOomKill;

    //! Compat option for urgent disable of job shell audit.
    bool EnableJobShellSeccopm;

    //! Enabled using Porto kill for signalling instead of manual discovery of process pid.
    bool UsePortoKillForSignalling;

    bool ForceIdleCpuPolicy;

    bool SendHeartbeatBeforeAbort;

    //! If set, lightweight chunk specs for stderr and core tables
    //! will be sent in heartbeats to the controller agent.
    bool EnableStderrAndCoreLivePreview;

    //! Forward variables from job proxy environment to user job.
    bool ForwardAllEnvironmentVariables;

    //! Defines environment variables for job proxy, optionally exported to user job.
    std::vector<TEnvironmentVariableConfigPtr> EnvironmentVariables;

    std::optional<double> ContainerCpuLimit;

    std::optional<i64> SlotContainerMemoryLimit;

    NRpc::TServerDynamicConfigPtr RpcServerDynamic;

    NYT::NRpcProxy::TApiServiceConfigPtr JobProxyApiServiceStatic;
    NYT::NRpcProxy::TApiServiceDynamicConfigPtr JobProxyApiService;

    std::optional<int> StatisticsOutputTableCountLimit;

    NDns::TDnsOverRpcResolverConfigPtr DnsOverRpcResolver;

    NJobProxy::TJobTestingOptionsPtr JobTestingOptions;

    NAuth::TAuthenticationManagerConfigPtr AuthenticationManager;

    //! Supports ability to use direct connection to masters.
    NApi::NNative::TConnectionCompoundConfigPtr OriginalClusterConnection;

    TJobProxyTestingConfigPtr TestingConfig;

    bool UseRetryingChannels;

    NRpc::TRetryingChannelConfigPtr RetryingChannel;

    TJobTraceEventProcessorConfigPtr JobTraceEventProcessor;

    std::optional<int> OperationsArchiveVersion;
    TDuration PipeReaderTimeoutThreshold;

    i64 AdaptiveRowCountUpperBound;

    std::optional<int> OomScoreAdjOnExceededMemoryReserve;
    bool ReadOomScoreAdjBeforeUpdate;

    bool UseNewDeliveryFencedConnection;

    bool DisableRbindRootVolume;

    //! Restrict places allowed for porto volumes and layers.
    bool RestrictPortoPlace;

    bool StartQueueConsumerRegistrationManager;

    bool EnableSignatureGeneration;
    bool EnableSignatureValidation;

    bool EnablePerClusterChunkReaderStatistics;
    bool DumpSingleLocalClusterStatistics;

    bool EnableGrpcServer;
    bool EnableHttpServer;

    NBus::NTcp::TBusServerConfigPtr PrivateBusServer;

    NRpc::NGrpc::TServerConfigPtr GrpcServer;

    NHttp::TServerConfigPtr HttpServer;
    std::string HttpServerUdsPath;
    int HttpServerPollerThreadCount;

    TJobApiServiceConfigPtr JobApiService;

    TJobProxyPeakMemoryProfilerConfigPtr JobProxyPeakMemoryProfiler;

    REGISTER_YSON_STRUCT(TJobProxyInternalConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TJobProxyInternalConfig)

////////////////////////////////////////////////////////////////////////////////

struct TJobProxyDynamicConfig
    : public NYTree::TYsonStruct
{
    NTracing::TJaegerTracerDynamicConfigPtr Jaeger;

    bool EnableJobIoStatistics;

    //! Sliding window for reporting disk I/O in jobs started by this exec node.
    TDuration IOConsumedReportWindow;

    bool EnableJobShellSeccopm;

    bool UsePortoKillForSignalling;

    bool ForceIdleCpuPolicy;

    bool AbortOnUncaughtException;

    bool EnableStderrAndCoreLivePreview;

    //! If set, abort user job at detecting OOM kill inside container.
    bool CheckUserJobOomKill;

    TJobEnvironmentConfig JobEnvironment;

    TJobProxyTestingConfigPtr TestingConfig;

    bool UseRetryingChannels;

    NRpc::TRetryingChannelConfigPtr RetryingChannel;

    TDuration PipeReaderTimeoutThreshold;

    NJobProxy::TJobTraceEventProcessorConfigPtr JobTraceEventProcessor;

    i64 AdaptiveRowCountUpperBound;

    std::optional<int> OomScoreAdjOnExceededMemoryReserve;
    bool ReadOomScoreAdjBeforeUpdate;

    bool UseNewDeliveryFencedConnection;

    std::optional<std::string> MemoryProfileDumpPath;

    NRpc::TServerDynamicConfigPtr RpcServer;

    NRpcProxy::TApiServiceDynamicConfigPtr JobProxyApiService;

    bool EnablePerClusterChunkReaderStatistics;
    bool DumpSingleLocalClusterStatistics;

    bool EnableGrpcServer;
    bool EnableHttpServer;

    TJobProxyPeakMemoryProfilerConfigPtr JobProxyPeakMemoryProfiler;

    REGISTER_YSON_STRUCT(TJobProxyDynamicConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TJobProxyDynamicConfig)

////////////////////////////////////////////////////////////////////////////////

struct TJobApiServiceConfig
    : public NYTree::TYsonStruct
{
    REGISTER_YSON_STRUCT(TJobApiServiceConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TJobApiServiceConfig)

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NJobProxy
