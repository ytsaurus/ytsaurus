#pragma once

#include "public.h"

#include <yt/yt/server/lib/cypress_registrar/config.h>

#include <yt/yt/server/lib/cross_cluster_replicated_state/config.h>

#include <yt/yt/server/lib/misc/config.h>

#include <yt/yt/server/lib/api_service/config.h>

#include <yt/yt/ytlib/api/internal_proxy/public.h>

#include <yt/yt/ytlib/api/native/public.h>

#include <yt/yt/ytlib/distributed_throttler/config.h>

#include <yt/yt/library/dynamic_config/config.h>

#include <yt/yt/library/server_program/config.h>

#include <yt/yt/core/bus/tcp/config.h>

namespace NYT::NCypressProxy {

////////////////////////////////////////////////////////////////////////////////

struct TTestConfig
    : public NYTree::TYsonStruct
{
    //! Synchronization with components for testing purposes.
    bool EnableGroundUpdateQueuesSync;

    bool EnableUserDirectoryPerRequestSync;

    TDuration GroundUpdateQueuesSyncRequestTimeout;

    REGISTER_YSON_STRUCT(TTestConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TTestConfig);

////////////////////////////////////////////////////////////////////////////////

struct TCypressProxyBootstrapConfig
    : public NServer::TNativeServerBootstrapConfig
{
    bool AbortOnUnrecognizedOptions;

    TUserDirectorySynchronizerConfigPtr UserDirectorySynchronizer;

    NDynamicConfig::TDynamicConfigManagerConfigPtr DynamicConfigManager;

    TDuration HeartbeatPeriod;

    NRpcProxy::TApiServiceConfigPtr ApiService;

    TTestConfigPtr Testing;

    REGISTER_YSON_STRUCT(TCypressProxyBootstrapConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TCypressProxyBootstrapConfig)

////////////////////////////////////////////////////////////////////////////////

struct TCypressProxyProgramConfig
    : public TCypressProxyBootstrapConfig
    , public TServerProgramConfig
{
    REGISTER_YSON_STRUCT(TCypressProxyProgramConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TCypressProxyProgramConfig)

////////////////////////////////////////////////////////////////////////////////

struct TUserDirectorySynchronizerConfig
    : public NYTree::TYsonStruct
{
    //! Interval between consequent directory updates.
    TDuration SyncPeriod;

    TDuration SyncSplay;

    REGISTER_YSON_STRUCT(TUserDirectorySynchronizerConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TUserDirectorySynchronizerConfig)

////////////////////////////////////////////////////////////////////////////////

struct TObjectServiceDynamicConfig
    : public NYTree::TYsonStruct
{
    //! Skip the first phase in the two-phase request execution at master.
    //! When set to |true|, all requests are resolved at Sequoia first.
    bool AllowBypassMasterResolve;

    NDistributedThrottler::TDistributedThrottlerConfigPtr DistributedThrottler;

    bool EnablePerUserRequestWeightThrottling;

    NConcurrency::TThroughputThrottlerConfigPtr DefaultPerUserReadRequestWeightThrottler;
    NConcurrency::TThroughputThrottlerConfigPtr DefaultPerUserWriteRequestWeightThrottler;

    TDuration ForwardedRequestTimeoutReserve;

    // For testing purposes.
    bool EnableFastPathPrerequisiteTransactionCheck;

    bool SyncGroundUpdateQueueOnEveryRequest;

    REGISTER_YSON_STRUCT(TObjectServiceDynamicConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TObjectServiceDynamicConfig)

////////////////////////////////////////////////////////////////////////////////

struct TSequoiaResponseKeeperDynamicConfig
    : public NYTree::TYsonStruct
{
    //! If set to false, writing requests to Sequoia cannot be idempotent.
    bool Enable;

    REGISTER_YSON_STRUCT(TSequoiaResponseKeeperDynamicConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TSequoiaResponseKeeperDynamicConfig)

////////////////////////////////////////////////////////////////////////////////

struct TBanServiceDynamicConfig
    : public NYTree::TYsonStruct
{
    bool Enable;
    bool UseInObjectService;
    TDuration CacheRefreshPeriod;
    NCrossClusterReplicatedState::TCrossClusterReplicatedStateConfigPtr CrossClusterReplicatedState;

    REGISTER_YSON_STRUCT(TBanServiceDynamicConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TBanServiceDynamicConfig)

////////////////////////////////////////////////////////////////////////////////

struct TCypressProxyDynamicConfig
    : public TSingletonsDynamicConfig
{
    TObjectServiceDynamicConfigPtr ObjectService;

    TSequoiaResponseKeeperDynamicConfigPtr ResponseKeeper;

    TBanServiceDynamicConfigPtr BanService;

    NRpcProxy::TApiServiceDynamicConfigPtr ApiService;

    //! Configures queue exports served by the internal API service.
    NApi::NInternalProxy::TQueueExportConfigPtr QueueExport;

    int ThreadPoolSize;

    int DefaultGetResponseSizeLimit;

    int SelectSubtreeRowsLimit;

    int DefaultVectorizedSubbatchSize;

    THashMap<ETreeScope, int> VectorizedSubbatchSizeOverrides;

    bool EnableAccessLog;
    bool EnableRecursiveCopyAccessLog;

    NProfiling::TSolomonExporterDynamicConfigPtr SolomonExporter;

    constexpr static int DefaultThreadPoolSize = 2;

    REGISTER_YSON_STRUCT(TCypressProxyDynamicConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TCypressProxyDynamicConfig)

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NCypressProxy
