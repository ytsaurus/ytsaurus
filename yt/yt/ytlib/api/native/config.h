#pragma once

#include "public.h"

#include <yt/yt/client/api/config.h>

#include <yt/yt/ytlib/cell_master_client/config.h>

#include <yt/yt/ytlib/hive/public.h>

#include <yt/yt/ytlib/hydra/config.h>

#include <yt/yt/ytlib/object_client/config.h>

#include <yt/yt/library/query/engine_api/public.h>

#include <yt/yt/ytlib/bundle_controller/public.h>

#include <yt/yt/ytlib/offshore_data_gateway/public.h>

#include <yt/yt/library/discovery_client/public.h>

#include <yt/yt/ytlib/scheduler/public.h>

#include <yt/yt/ytlib/queue_client/public.h>

#include <yt/yt/ytlib/query_tracker_client/public.h>

#include <yt/yt/ytlib/yql_client/public.h>

#include <yt/yt/ytlib/tablet_balancer_client/public.h>

#include <yt/yt/ytlib/table_client/public.h>

#include <yt/yt/ytlib/transaction_client/public.h>

#include <yt/yt/ytlib/node_tracker_client/public.h>

#include <yt/yt/ytlib/security_client/public.h>

#include <yt/yt/ytlib/chunk_client/config.h>

#include <yt/yt/ytlib/chaos_client/public.h>

#include <yt/yt/ytlib/sequoia_client/public.h>

#include <yt/yt/library/auth_server/public.h>

#include <yt/yt/core/bus/tcp/public.h>

#include <yt/yt/core/compression/public.h>

#include <yt/yt/core/misc/public.h>

#include <yt/yt/core/rpc/config.h>

#include <yt/yt/core/ytree/yson_struct.h>

namespace NYT::NApi::NNative {

////////////////////////////////////////////////////////////////////////////////

struct TMasterConnectionConfig
    : public NHydra::TPeerConnectionConfig
    , public NRpc::TRetryingChannelConfig
{
    //! Timeout for RPC requests to masters.
    TDuration RpcTimeout;

    REGISTER_YSON_STRUCT(TMasterConnectionConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TMasterConnectionConfig)

////////////////////////////////////////////////////////////////////////////////

struct TMasterCacheConnectionConfig
    : public TMasterConnectionConfig
{
    bool EnableMasterCacheDiscovery;
    TDuration MasterCacheDiscoveryPeriod;
    TDuration MasterCacheDiscoveryPeriodSplay;

    REGISTER_YSON_STRUCT(TMasterCacheConnectionConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TMasterCacheConnectionConfig)

////////////////////////////////////////////////////////////////////////////////

struct TClockServersConfig
    : public NHydra::TPeerConnectionConfig
    , public NRpc::TRetryingChannelConfig
{
    //! Timeout for RPC requests to clock servers.
    TDuration RpcTimeout;

    REGISTER_YSON_STRUCT(TClockServersConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TClockServersConfig)

////////////////////////////////////////////////////////////////////////////////

struct TDistributedWriteDynamicConfig
    : public NYTree::TYsonStruct
{
    //! Maximum number of chunk trees to attach per request.
    int MaxChildrenPerAttachRequest;

    REGISTER_YSON_STRUCT(TDistributedWriteDynamicConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TDistributedWriteDynamicConfig)

////////////////////////////////////////////////////////////////////////////////

struct TCypressProxyConnectionConfig
    : public NRpc::TBalancingChannelConfig
    , public NRpc::TRetryingChannelConfig
{
    //! Timeout for RPC requests to Cypress proxies.
    TDuration RpcTimeout;

    REGISTER_YSON_STRUCT(TCypressProxyConnectionConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TCypressProxyConnectionConfig)

////////////////////////////////////////////////////////////////////////////////

struct TSequoiaRetriesConfig
    : public virtual NYTree::TYsonStruct
    , protected NObjectClient::TReqExecuteBatchRetriesConfig
{
    bool Enable;

    //! If retries are disabled returns config with zero retry count.
    // TODO(kvk1920): replace with TReqExecuteBatchRetriesOptions.
    NObjectClient::TReqExecuteBatchRetriesConfigPtr ToRetriesConfig() const;

    REGISTER_YSON_STRUCT(TSequoiaRetriesConfig)

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TSequoiaRetriesConfig)

////////////////////////////////////////////////////////////////////////////////

// Consider adding inheritance from TRetryingChannelConfig and/or TBalancingChannelConfig.
struct TSequoiaConnectionConfig
    : public virtual NYTree::TYsonStruct
{
    std::string GroundClusterName;
    bool EnableGroundReignValidation;
    NYTree::TYPath SequoiaRootPath;
    TDuration SequoiaTransactionTimeout;

    TSlruCacheConfigPtr ClientCache;

    REGISTER_YSON_STRUCT(TSequoiaConnectionConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TSequoiaConnectionConfig)

////////////////////////////////////////////////////////////////////////////////

//! A static cluster connection configuration.
/*!
 *  For primary cluster connections (i.e. those created in bootstraps of native servers)
 *  these options are taken from the static configuration file.
 *
 *  For secondary cluster connections (i.e. those taken from cluster directory or other
 *  dynamic sources) these options are taken from the configuration node as well as dynamic one.
 *
 *  NB: We try to keep the size of a statically generated cluster connection (by ytcfgen, YTInstance
 *  or k8s operator) as small as possible, so do not add new fields here unless it is absolutely necessary.
 *  A good reason for an option to be here is when it is required for fetching //sys/@cluster_connection.
 *  In other situations prefer adding fields only to dynamic config.
 */
struct TConnectionStaticConfig
    : public NApi::TConnectionConfig
    , public NCellMasterClient::TCellDirectoryConfig
{
    std::optional<NNodeTrackerClient::TNetworkPreferenceList> Networks;

    NTransactionClient::TRemoteTimestampProviderConfigPtr TimestampProvider;
    TClockServersConfigPtr ClockServers;

    //! If |nullptr|, requests are passed directly to masters.
    TCypressProxyConnectionConfigPtr CypressProxy;

    NCellMasterClient::TCellDirectorySynchronizerConfigPtr MasterCellDirectorySynchronizer;

    NChaosClient::TChaosCellDirectorySynchronizerConfigPtr ChaosCellDirectorySynchronizer;

    NTransactionClient::TClockManagerConfigPtr ClockManager;

    TAsyncExpiringCacheConfigPtr SyncReplicaCache;

    NChunkClient::TChunkReplicaCacheConfigPtr ChunkReplicaCache;

    NChaosClient::TChaosResidencyCacheConfigPtr ChaosResidencyCache;

    //! Visible in profiling as tag `connection_name`.
    std::string ConnectionName;

    std::optional<std::string> Datacenter;

    //! Region defines geographical location, largest tier in cloud hierarchy.
    std::optional<std::string> Region;

    TSlruCacheConfigPtr BannedReplicaTrackerCache;

    //! Replaces all master addresses with given master cache addresses.
    //! Used to proxy all job requests through cluster nodes.
    void OverrideMasterAddresses(const std::vector<std::string>& addresses);

    REGISTER_YSON_STRUCT(TConnectionStaticConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TConnectionStaticConfig)

////////////////////////////////////////////////////////////////////////////////

//! A dynamic cluster connection configuration which is designed to be taken from //sys/@cluster_connection.
/*!
 *  NB: The word "dynamic" represents the origin of this config rather than the ability
 *  to reconfigure on the fly. Change of some of the options here will not take effect
 *  for an already existing connection; this may be fixed by writing reconfiguration code in
 *  #TConnection::Reconfigure method.
 *
 *  NB: During the transition period in order to keep the old behavior some of the components may take
 *  the dynamic config from the static configuration.
 *
 */
struct TConnectionDynamicConfig
    : public NApi::TConnectionDynamicConfig
    , public NChunkClient::TChunkTeleporterConfig
{
    // TODO(max42): distribute these options into two groups: dynamically reconfigurable and not.

    NHiveClient::TCellDirectoryConfigPtr CellDirectory;
    NHiveClient::TCellDirectorySynchronizerConfigPtr CellDirectorySynchronizer;
    NHiveClient::TDownedCellTrackerConfigPtr DownedCellTracker;
    NDiscoveryClient::TDiscoveryConnectionConfigPtr DiscoveryConnection;
    NQueueClient::TQueueAgentConnectionConfigPtr QueueAgent;
    NQueryTrackerClient::TQueryTrackerConnectionConfigPtr QueryTracker;
    NYqlClient::TYqlAgentConnectionConfigPtr YqlAgent;
    NScheduler::TSchedulerConnectionConfigPtr Scheduler;
    NBundleController::TBundleControllerChannelConfigPtr BundleController;
    NTabletBalancerClient::TTabletBalancerChannelConfigPtr TabletBalancer;
    NOffshoreDataGateway::TOffshoreDataGatewayChannelConfigPtr OffshoreDataGateway;
    NTransactionClient::TTransactionManagerConfigPtr TransactionManager;
    NChunkClient::TBlockCacheConfigPtr BlockCache;
    NChunkClient::TClientChunkMetaCacheConfigPtr ChunkMetaCache;
    NChunkClient::TChunkReplicaCacheDynamicConfigPtr ChunkReplicaCache;
    NChaosClient::TReplicationCardCacheDynamicConfigPtr ReplicationCardCache;
    NChaosClient::TChaosLeaseCacheDynamicConfigPtr ChaosLeaseCache;
    NHiveClient::TClusterDirectorySynchronizerConfigPtr ClusterDirectorySynchronizer;
    NChunkClient::TMediumDirectorySynchronizerConfigPtr MediumDirectorySynchronizer;
    NNodeTrackerClient::TNodeDirectorySynchronizerConfigPtr NodeDirectorySynchronizer;
    NChunkClient::TChunkSliceFetcherConfigPtr ChunkSliceFetcher;

    //! If set, every CreateTableReader / CreateTablePartitionReader call
    //! runs a one-off NodeDirectory sync via INodeDirectorySynchronizer::SyncOnce if periodic synchronizer is not active.
    bool EnableNodeDirectorySynchronizationOnTableRead;
    //! Minimum interval between successful one-off syncs triggered by EnableNodeDirectorySynchronizationOnTableRead.
    TDuration NodeDirectorySynchronizationOnTableReadStalenessThreshold;

    //! Limits the number of ranges accepted by a single PartitionFile call.
    int MaxFilePartitionCount;
    //! Limits the number of chunk specs packed into a single file partition cookie.
    int MaxChunkSpecsPerFilePartition;

    //! Limits the total number of row ranges accepted by a single PartitionTables call.
    int MaxTableRowRangePartitionCount;
    //! Limits the total number of chunk specs in cookies for one PartitionTables call with user-specified row ranges.
    i64 MaxChunkSpecsPerTableRowRangePartitionRequest;

    NQueryClient::TExecutorConfigPtr QueryEvaluator;
    NQueryClient::TColumnEvaluatorCacheConfigPtr ColumnEvaluatorCache;
    NQueryClient::TExpressionEvaluatorCacheConfigPtr ExpressionEvaluatorCache;
    TDuration DefaultSelectRowsTimeout;
    TDuration CumulativeSelectRowsFailedResponseWaitTime;
    NCompression::ECodec SelectRowsResponseCodec;
    i64 DefaultInputRowLimit;
    i64 DefaultOutputRowLimit;

    TDuration DistributedQuerySessionPingPeriod;
    TDuration DistributedQuerySessionRetentionTime;
    TDuration DistributedQuerySessionControlRpcTimeout;

    TDuration WriteRowsTimeout;
    NCompression::ECodec WriteRowsRequestCodec;
    int MaxRowsPerWriteRequest;
    i64 MaxDataWeightPerWriteRequest;
    int MaxRowsPerTransaction;

    TDuration DefaultLookupRowsTimeout;
    NCompression::ECodec LookupRowsRequestCodec;
    NCompression::ECodec LookupRowsResponseCodec;
    int MaxRowsPerLookupRequest;
    //! Slack between client-side timeout and timeout of internal subrequests.
    //! Is used if |EnablePartialResult| is set for a lookup request so it
    //! will not completely timeout because of slow subrequests.
    TDuration LookupRowsRequestTimeoutSlack;
    std::optional<TDuration> LookupRowsInMemoryLoggingSuppressionTimeout;
    std::optional<TDuration> LookupRowsExtMemoryLoggingSuppressionTimeout;

    std::optional<NCompression::ECodec> PullQueueResponseCodec;

    int DefaultGetTabletErrorsLimit;

    NYPath::TYPath UdfRegistryPath;
    TAsyncExpiringCacheConfigPtr FunctionRegistryCache;
    TSlruCacheConfigPtr FunctionImplCache;

    int ThreadPoolSize;

    NBus::NTcp::TBusConfigPtr BusClient;
    TDuration IdleChannelTtl;

    TDuration DefaultGetInSyncReplicasTimeout;
    TDuration DefaultGetTabletInfosTimeout;
    TDuration DefaultTrimTableTimeout;
    TDuration DefaultGetOperationTimeout;

    // TODO(bystrovserg): Remove in 27.1
    TDuration DefaultGetOperationRetryInterval;

    TDuration DefaultListJobsTimeout;
    TDuration DefaultGetJobTimeout;
    TDuration DefaultGetJobTraceTimeout;
    TDuration DefaultListOperationsTimeout;
    TDuration DefaultListOperationEventsTimeout;
    TDuration DefaultPullRowsTimeout;
    TDuration DefaultSyncAlienCellsTimeout;
    TDuration DefaultChaosNodeServiceTimeout;
    TDuration DefaultChaosLeaseTimeout;
    TDuration DefaultChaosWatcherClientRequestTimeout;
    TDuration DefaultFetchTableRowsTimeout;
    TDuration DefaultRegisterTransactionActionsTimeout;
    TDuration DefaultGetOrderedTabletSafeTrimRowCountTimeout;
    TDuration DefaultChaosReplicatedTableGetTabletCountTimeout;
    TDuration DefaultShuffleServiceTimeout;
    TDuration DefaultDisableChunkLocationsTimeout;
    TDuration DefaultDestroyChunkLocationsTimeout;
    TDuration DefaultResurrectChunkLocationsTimeout;
    TDuration DefaultRequestRestartTimeout;
    TDuration DefaultWriteOperationControllerCoreDumpTimeout;
    TDuration DefaultAbandonJobTimeout;
    TDuration DefaultAbortJobTimeout;
    TDuration DefaultBanRequestTimeout;

    int CypressWriteYsonNestingLevelLimit;

    TDuration JobProberRpcTimeout;

    int DefaultCacheStickyGroupSize;
    bool EnableDynamicCacheStickyGroupSize;
    TDuration StickyGroupSizeCacheExpirationTimeout;

    ssize_t MaxRequestWindowSize;

    TDuration UploadTransactionTimeout;
    std::optional<TDuration> UploadTransactionPingPeriod;
    TDuration HiveSyncRpcTimeout;

    TAsyncExpiringCacheConfigPtr JobShellDescriptorCache;

    NSecurityClient::TPermissionCacheConfigPtr PermissionCache;
    NSecurityClient::TUserAttributeCacheConfigPtr UserAttributeCache;

    int MaxChunksPerFetch;
    int MaxChunksPerLocateRequest;

    //! Configuration for (Start/Ping/Finish)DistributedWriteSession
    TDistributedWriteDynamicConfigPtr DistributedWriteDynamicConfig;

    TDuration NestedInputTransactionTimeout;
    TDuration NestedInputTransactionPingPeriod;

    TDuration ClusterLivenessCheckTimeout;

    NObjectClient::TReqExecuteBatchRetriesConfigPtr ChunkFetchRetries;

    TSlruCacheDynamicConfigPtr BannedReplicaTrackerCache;

    NChaosClient::TChaosObjectChannelConfigPtr ChaosCellChannel;

    NRpc::TRetryingChannelConfigPtr HydraAdminChannel;

    TSequoiaConnectionConfigPtr SequoiaConnection;
    TSequoiaRetriesConfigPtr SequoiaRetries;
    THashMap<NSequoiaClient::ESequoiaTransactionType, std::optional<TDuration>> SequoiaTransactionTypeToTimeout;

    bool UseFollowersForWriteTargetsAllocation;

    //! TVM application id corresponding to the cluster.
    //! If set, should (and hopefully will) be used for authentication in all native protocol RPC requests.
    std::optional<NAuth::TTvmId> TvmId;

    NChaosClient::TChaosResidencyCacheDynamicConfigPtr ChaosResidencyCache;

    TDuration ObjectLifeStageCheckPeriod;
    int ObjectLifeStageCheckRetryCount;
    TDuration ObjectLifeStageCheckTimeout;

    TAsyncExpiringCacheDynamicConfigPtr SyncReplicaCache;

    NTransactionClient::TDynamicClockManagerConfigPtr ClockManager;

    int ReplicationCardRetryCount;
    TDuration ReplicationCardRetrySlackPeriod;
    int ReplicaFallbackRetryCount;

    int LocalTabletWriteRetryCount;

    bool DisableNewRangeInference;

    bool DisableAdaptiveOrderedSchemafulReader;

    bool AllowWebAssembly;

    // COMPAT(sabdenovch)
    bool GroupByWithLimitIsUnordered;

    TDuration FlowPipelineControllerRpcTimeout;

    //! If true, every RPC request to Flow Controller is signed with proxy signature.
    bool FlowProxySignatureEnabled;

    EMasterChannelKind ReadOperationsArchiveStateFrom;

    bool EnableDistributedReplicationCollocationAttachment;

    bool EnableReadFromInSyncAsyncReplicas;

    // COMPAT(sabdenovch)
    THashSet<std::string> BannedInSyncReplicaClusters;
    THashSet<std::string> PreferredInSyncReplicaClusters;

    bool RequestFullStatisticsForBriefStatisticsInListJobs;

    //! Enables strict access validation in operation info commands.
    bool StrictOperationInfoAccessValidation;

    bool EnableReshardWithSlicingByDefault;

    bool UseCypressProxyForTwoPhaseTableOperations;

    i64 GetJobTraceBatchSize;

    //! Enable base ACO check when validating operation access.
    bool CheckOperationBaseAco;
    std::string OperationBaseAcoName;

    // COMPAT(atalmenev)
    bool UseUniformPrepareSignatures;

    // COMPAT(ifsmirnov)
    bool UseTwoPhaseDynamicityAlter;

    // COMPAT(shamteev)
    bool EnableChaosLeaseTransactionParticipants;

    // COMPAT(godgiven)
    bool UsePrecomputedInputSizeInPartitionTables;

    REGISTER_YSON_STRUCT(TConnectionDynamicConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TConnectionDynamicConfig)

////////////////////////////////////////////////////////////////////////////////

//! A helper over INodePtr to provide access both to static and dynamic parts of cluster connection config.
//! Used in scenarios when cluster config is deserialized from a single node; in particular
//! Note that we cannot simply inherit from both TConnectionStaticConfig and TConnectionDynamicConfig
//! since they share some fields with different types (e.g. SyncReplicaCache).
struct TConnectionCompoundConfig
    : public TRefCounted
{
    TConnectionStaticConfigPtr Static;
    TConnectionDynamicConfigPtr Dynamic;

    TConnectionCompoundConfig() = default;
    TConnectionCompoundConfig(
        TConnectionStaticConfigPtr staticConfig,
        TConnectionDynamicConfigPtr dynamicConfig);

    explicit TConnectionCompoundConfig(const NYTree::INodePtr& node);

    TConnectionCompoundConfigPtr Clone() const;
};

DEFINE_REFCOUNTED_TYPE(TConnectionCompoundConfig)

void Serialize(const TConnectionCompoundConfigPtr& connectionConfig, NYson::IYsonConsumer* consumer);
void Deserialize(TConnectionCompoundConfigPtr& connectionConfig, const NYTree::INodePtr& node);
void Deserialize(TConnectionCompoundConfigPtr& connectionConfig, NYson::TYsonPullParserCursor* cursor);

////////////////////////////////////////////////////////////////////////////////

NTransactionClient::TRemoteTimestampProviderConfigPtr CreateRemoteTimestampProviderConfig(TMasterConnectionConfigPtr config);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NApi::NNative
