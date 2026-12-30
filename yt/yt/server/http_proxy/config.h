#pragma once

#include "private.h"
#include "component_discovery.h"

#include <yt/yt/server/http_proxy/clickhouse/public.h>

#include <yt/yt/server/lib/misc/config.h>
#include <yt/yt/server/lib/misc/versioned_blob_storage.h>

#include <yt/yt/server/lib/cypress_registrar/public.h>

#include <yt/yt/server/lib/security_server/public.h>

#include <yt/yt/ytlib/api/native/public.h>

#include <yt/yt/ytlib/cell_master_client/public.h>

#include <yt/yt/ytlib/dynamic_table_access_log/public.h>

#include <yt/yt/ytlib/node_tracker_client/public.h>

#include <yt/yt/ytlib/security_client/public.h>

#include <yt/yt/library/dynamic_config/config.h>

#include <yt/yt/library/server_program/config.h>

#include <yt/yt/library/auth_server/public.h>

#include <yt/yt/library/tracing/jaeger/config.h>

#include <yt/yt/library/profiling/solomon/proxy.h>

#include <yt/yt/library/program/config.h>

#include <yt/yt/library/server_program/config.h>

#include <yt/yt/library/signature/components/public.h>

#include <yt/yt/client/driver/public.h>

#include <yt/yt/client/formats/public.h>

#include <yt/yt/client/api/public.h>

#include <yt/yt/core/https/public.h>

#include <yt/yt/core/ypath/public.h>

namespace NYT::NHttpProxy {

////////////////////////////////////////////////////////////////////////////////

//! Provides endpoints used for proxying metrics from internal cluster components.
struct TProfilingEndpointProviderConfig
    : public NYTree::TYsonStruct
{
    EClusterComponentType ComponentType;
    //! Name this provider is registered and filtered by, defaults to the component type.
    std::optional<std::string> Name;
    //! This monitoring port will be used with all hosts discovered for the configured component.
    int MonitoringPort;
    //! A list of native solomon shards names to pull.
    //! The endpoint provider will produce a separate endpoint with each shard and a corresponding instance tag for each discovered host.
    //! Defaults to the `all` shard.
    std::vector<std::string> Shards;

    //! If set to true, instance names will contain the discovered main port of the corresponding service.
    //! Set to false by default. Mostly useful in tests, real clusters have anti-affinity rules.
    bool IncludePortInInstanceName;

    std::string GetName() const;

    REGISTER_YSON_STRUCT(TProfilingEndpointProviderConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TProfilingEndpointProviderConfig)

////////////////////////////////////////////////////////////////////////////////

//! TODO(achulkov2): Dynamic config.
struct TSolomonProxyConfig
    : public NProfiling::TSolomonProxyConfig
{
    //! No endpoints are specified by default, which leads to an empty result.
    std::vector<TProfilingEndpointProviderConfigPtr> EndpointProviders;

    REGISTER_YSON_STRUCT(TSolomonProxyConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TSolomonProxyConfig)

////////////////////////////////////////////////////////////////////////////////

struct TCoordinatorConfig
    : public NYTree::TYsonStruct
{
    bool Enable;
    bool Announce;

    std::optional<std::string> PublicFqdn;
    std::optional<std::string> DefaultRoleFilter;

    TDuration HeartbeatInterval;
    TDuration DeathAge;
    TDuration ReadOnlyDeathAge;
    TDuration CypressTimeout;
    TDuration OrchidTimeout;

    bool ShowPorts;

    double LoadAverageWeight;
    double NetworkLoadWeight;
    double RandomnessWeight;
    double DampeningWeight;

    TCypressRegistrarConfigPtr CypressRegistrar;

    REGISTER_YSON_STRUCT(TCoordinatorConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TCoordinatorConfig)

////////////////////////////////////////////////////////////////////////////////

struct TDelayBeforeCommand
    : public NYTree::TYsonStruct
{
    TDuration Delay;
    NYPath::TYPath ParameterPath;
    std::string Substring;

    REGISTER_YSON_STRUCT(TDelayBeforeCommand);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TDelayBeforeCommand)

////////////////////////////////////////////////////////////////////////////////

struct TApiTestingOptions
    : public NYTree::TYsonStruct
{
    THashMap<std::string, TIntrusivePtr<TDelayBeforeCommand>> DelayBeforeCommand;

    NServer::THeapProfilerTestingOptionsPtr HeapProfiler;

    REGISTER_YSON_STRUCT(TApiTestingOptions);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TApiTestingOptions)

////////////////////////////////////////////////////////////////////////////////

struct TFramingConfig
    : public NYTree::TYsonStruct
{
    bool Enable;
    std::optional<TDuration> KeepAlivePeriod;

    REGISTER_YSON_STRUCT(TFramingConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TFramingConfig)

////////////////////////////////////////////////////////////////////////////////

struct TMemoryLimitRatiosConfig
    : public NYTree::TYsonStruct
{
    //! Fraction of total memory the proxy may use.
    //! If memory usage is higher then new requests will be rejected.
    //!
    //! Expressed as a value between 0 and 1.
    double TotalMemoryLimitRatio;

    //! Fraction of total memory for heavy requests.
    //! If heavy requests use more then new heavy requests will be rejected.
    //!
    //! Expressed as a value between 0 and 1.
    double HeavyRequestMemoryLimitRatio;

    //! Represents the ratio of total available memory that can be utilized by each user (if user is not specified in "UserToMemoryLimitRatio").
    //!
    //! Expressed as a value between 0 and 1.
    std::optional<double> DefaultUserMemoryLimitRatio;
    THashMap<std::string, double> UserToMemoryLimitRatio;

    REGISTER_YSON_STRUCT(TMemoryLimitRatiosConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TMemoryLimitRatiosConfig)

struct TMemoryLimitsConfig
    : public NYTree::TYsonStruct
{
    std::optional<i64> Total;

    REGISTER_YSON_STRUCT(TMemoryLimitsConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TMemoryLimitsConfig)

struct TCommandMemoryReservationConfig
    : public NYTree::TYsonStruct
{
    //! Explicit reservation; overrides the estimate.
    std::optional<i64> Reservation;

    REGISTER_YSON_STRUCT(TCommandMemoryReservationConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TCommandMemoryReservationConfig)

struct THeavyRequestMemoryReservationConfig
    : public NYTree::TYsonStruct
{
    bool Enable;

    //! Added to every reservation; covers response compression and transport buffers.
    i64 Overhead;

    //! Reservation for heavy commands without a known estimate.
    i64 DefaultReservation;

    THashMap<std::string, TCommandMemoryReservationConfigPtr> Commands;

    REGISTER_YSON_STRUCT(THeavyRequestMemoryReservationConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(THeavyRequestMemoryReservationConfig)

////////////////////////////////////////////////////////////////////////////////

struct TApiConfig
    : public NYTree::TYsonStruct
{
    TDuration BanCacheExpirationTime;
    int ConcurrencyLimit;

    NHttp::TCorsConfigPtr Cors;

    bool ForceTracing;

    TDuration CpuUpdatePeriod;
    NSecurityServer::TUserAccessValidatorDynamicConfigPtr UserAccessValidator;

    TApiTestingOptionsPtr TestingOptions;

    REGISTER_YSON_STRUCT(TApiConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TApiConfig)

////////////////////////////////////////////////////////////////////////////////

struct TApiDynamicConfig
    : public NYTree::TYsonStruct
{
    TFramingConfigPtr Framing;

    double DefaultUserConcurrencyLimitRatio;
    THashMap<std::string, double> UserToConcurrencyLimitRatio;

    THashMap<NFormats::EFormatType, NServer::TFormatConfigPtr> Formats;

    bool EnableAllocationTags;

    NSecurityServer::TUserAccessValidatorDynamicConfigPtr UserAccessValidator;

    TMemoryLimitRatiosConfigPtr DefaultMemoryLimitRatios;
    THashMap<std::string, TMemoryLimitRatiosConfigPtr> RoleToMemoryLimitRatios;

    THeavyRequestMemoryReservationConfigPtr HeavyRequestMemoryReservation;

    // COMPAT(ignat): drop the option after 25.2.
    bool UseCompressionThreadPool;

    REGISTER_YSON_STRUCT(TApiDynamicConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TApiDynamicConfig)

////////////////////////////////////////////////////////////////////////////////

struct TAccessCheckerConfig
    : public NYTree::TYsonStruct
{
    //! Whether access checker is enabled.
    bool Enabled;

    //! Access checker will check use permission for
    //! PathPrefix/ProxyRole path or
    //! PathPrefix/ProxyRole/principal if UseAccessControlObjects is set.
    NYPath::TYPath PathPrefix;

    // COMPAT(verytable): Drop it after migration to aco roles everywhere.
    bool UseAccessControlObjects;

    REGISTER_YSON_STRUCT(TAccessCheckerConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TAccessCheckerConfig)

////////////////////////////////////////////////////////////////////////////////

struct TAccessCheckerDynamicConfig
    : public NYTree::TYsonStruct
{
    //! Whether access checker is enabled.
    std::optional<bool> Enabled;

    REGISTER_YSON_STRUCT(TAccessCheckerDynamicConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TAccessCheckerDynamicConfig)

////////////////////////////////////////////////////////////////////////////////

struct TProxyBootstrapConfig
    : public NServer::TNativeServerBootstrapConfig
{
    int Port;
    int ThreadCount;

    //! If set, heavy driver commands (see NDriver::TCommandDescriptor::Heavy) are executed
    //! in a dedicated thread pool of this size instead of the cluster connection thread pool.
    std::optional<int> HeavyCommandThreadPoolSize;

    NHttp::TServerConfigPtr HttpServer;
    NHttps::TServerConfigPtr HttpsServer;
    NHttp::TServerConfigPtr TvmOnlyHttpServer;
    NHttps::TServerConfigPtr TvmOnlyHttpsServer;
    NHttp::TServerConfigPtr ChytHttpServer;
    NHttps::TServerConfigPtr ChytHttpsServer;

    //! Known HTTP proxy addresses.
    NNodeTrackerClient::TNetworkAddressList Addresses;

    NDriver::TDriverConfigPtr Driver;

    NAuth::TAuthenticationManagerConfigPtr Auth;
    NAuth::TAuthenticationManagerConfigPtr TvmOnlyAuth;

    bool RetryRequestQueueSizeLimitExceeded;

    std::string Role;

    TCoordinatorConfigPtr Coordinator;
    TApiConfigPtr Api;

    TAccessCheckerConfigPtr AccessChecker;

    TMemoryLimitsConfigPtr MemoryLimits;

    NClickHouse::TStaticClickHouseConfigPtr ClickHouse;

    std::string UIRedirectUrl;

    NYTree::IMapNodePtr CypressAnnotations;

    bool AbortOnUnrecognizedOptions;

    //! Sets default value for option `cancel_fiber_on_connection_close` in all http-servers (http/https/tvm/chyt/etc)
    bool CancelFiberOnConnectionClose;

    std::string DefaultNetwork;
    THashMap<std::string, std::vector<NNet::TIP6Network>> Networks;

    NDynamicConfig::TDynamicConfigManagerConfigPtr DynamicConfigManager;

    std::optional<std::string> PersistentStatePath;
    TDuration PersistentStateMasterCheckTimeout;
    NServer::TVersionedBlobStorageConfigPtr VersionedBlobStorage;

    // COMPAT(gritukan): Drop it after migration to tagged configs.
    NYPath::TYPath DynamicConfigPath;
    bool UseTaggedDynamicConfig;

    //! Configuration for solomon proxy, which allows collecting merged metrics from other YT components through HTTP proxies.
    TSolomonProxyConfigPtr SolomonProxy;

    THeapProfilerConfigPtr HeapProfiler;

    //! Configuration for signature components.
    NSignature::TSignatureComponentsConfigPtr SignatureComponents;

    REGISTER_YSON_STRUCT(TProxyBootstrapConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TProxyBootstrapConfig)

////////////////////////////////////////////////////////////////////////////////

struct TProxyProgramConfig
    : public TProxyBootstrapConfig
    , public TServerProgramConfig
{
    REGISTER_YSON_STRUCT(TProxyProgramConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TProxyProgramConfig)

////////////////////////////////////////////////////////////////////////////////

// TDynamicConfig is part of proxy configuration stored in Cypress.
//
// NOTE: config might me unavalable. Users must handle such cases
// gracefully.
struct TProxyDynamicConfig
    : public TSingletonsDynamicConfig
{
    TApiDynamicConfigPtr Api;

    NTracing::TSamplerConfigPtr Tracing;

    std::string FitnessFunction;
    double CpuWeight;
    double CpuWaitWeight;
    double ConcurrentRequestsWeight;

    bool RelaxCsrfCheck;

    NClickHouse::TDynamicClickHouseConfigPtr ClickHouse;

    TAccessCheckerDynamicConfigPtr AccessChecker;

    NDynamicTableAccessLog::TAccessLoggerConfigPtr AccessLogger;

    NBus::NTcp::TBusServerDynamicConfigPtr BusServer;

    TMemoryLimitsConfigPtr MemoryLimits;

    NSignature::TSignatureComponentsConfigPtr SignatureComponents;

    NCellMasterClient::TCellDirectorySynchronizerOverrideDynamicConfigPtr MasterCellDirectorySynchronizer;

    TNodeMemoryTrackerConfigPtr MemoryTracker;

    NAuth::TAuthenticationManagerDynamicConfigPtr Auth;

    //! Overrides the size of the heavy command thread pool.
    //! Has no effect unless the pool is enabled in the static config.
    std::optional<int> HeavyCommandThreadPoolSize;

    NProfiling::TSolomonExporterDynamicConfigPtr SolomonExporter;

    REGISTER_YSON_STRUCT(TProxyDynamicConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TProxyDynamicConfig)

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NHttpProxy
