#include "connection.h"

#include "client.h"
#include "config.h"
#include "private.h"
#include "sync_replica_cache.h"
#include "table_replica_synchronicity_cache.h"
#include "tablet_sync_replica_cache.h"
#include "transaction_participant.h"

#include <yt/yt/ytlib/auth/native_authentication_manager.h>
#include <yt/yt/ytlib/auth/native_authenticating_channel.h>

#include <yt/yt/ytlib/cell_master_client/cell_directory.h>
#include <yt/yt/ytlib/cell_master_client/cell_directory_synchronizer.h>

#include <yt/yt/ytlib/chaos_client/banned_replica_tracker.h>
#include <yt/yt/ytlib/chaos_client/chaos_cell_directory_synchronizer.h>
#include <yt/yt/ytlib/chaos_client/chaos_cell_channel_factory.h>
#include <yt/yt/ytlib/chaos_client/config.h>
#include <yt/yt/ytlib/chaos_client/native_chaos_lease_cache.h>
#include <yt/yt/ytlib/chaos_client/native_replication_card_cache_detail.h>
#include <yt/yt/ytlib/chaos_client/chaos_object_channel_factory.h>
#include <yt/yt/ytlib/chaos_client/chaos_residency_cache.h>

#include <yt/yt/ytlib/chunk_client/chunk_meta_cache.h>
#include <yt/yt/ytlib/chunk_client/client_block_cache.h>
#include <yt/yt/ytlib/chunk_client/medium_directory.h>
#include <yt/yt/ytlib/chunk_client/medium_directory_synchronizer.h>
#include <yt/yt/ytlib/chunk_client/chunk_replica_cache.h>

#include <yt/yt/ytlib/cypress_client/proto/rpc.pb.h>

#include <yt/yt/ytlib/dynamic_table_access_log/access_logger.h>

#include <yt/yt/ytlib/hive/config.h>
#include <yt/yt/ytlib/hive/cell_directory.h>
#include <yt/yt/ytlib/hive/cell_directory_synchronizer.h>
#include <yt/yt/ytlib/hive/cluster_directory.h>
#include <yt/yt/ytlib/hive/cluster_directory_synchronizer.h>
#include <yt/yt/ytlib/hive/downed_cell_tracker.h>
#include <yt/yt/ytlib/hive/hive_service_proxy.h>

#include <yt/yt/ytlib/hydra/peer_channel.h>

#include <yt/yt/library/query/engine_api/column_evaluator.h>
#include <yt/yt/library/query/engine_api/evaluator.h>
#include <yt/yt/library/query/engine_api/expression_evaluator.h>

#include <yt/yt/ytlib/query_client/functions_cache.h>

#include <yt/yt/ytlib/queue_client/config.h>
#include <yt/yt/ytlib/queue_client/registration_manager.h>

#include <yt/yt/ytlib/query_tracker_client/config.h>

#include <yt/yt/ytlib/yql_client/config.h>

#include <yt/yt/library/discovery_client/discovery_client.h>
#include <yt/yt/library/discovery_client/member_client.h>
#include <yt/yt/library/discovery_client/request_session.h>

#include <yt/yt/ytlib/node_tracker_client/channel.h>
#include <yt/yt/ytlib/node_tracker_client/node_addresses_provider.h>
#include <yt/yt/ytlib/node_tracker_client/node_directory_synchronizer.h>
#include <yt/yt/ytlib/node_tracker_client/node_status_directory.h>

#include <yt/yt/ytlib/job_prober_client/job_shell_descriptor_cache.h>

#include <yt/yt/ytlib/object_client/object_service_proxy.h>

#include <yt/yt/ytlib/scheduler/config.h>
#include <yt/yt/ytlib/scheduler/scheduler_channel.h>

#include <yt/yt/ytlib/misc/memory_usage_tracker.h>

#include <yt/yt/ytlib/bundle_controller/bundle_controller_channel.h>

#include <yt/yt/ytlib/offshore_data_gateway/offshore_data_gateway_channel.h>

#include <yt/yt/ytlib/security_client/permission_cache.h>
#include <yt/yt/ytlib/security_client/query_pool_permission_cache.h>
#include <yt/yt/ytlib/security_client/user_attribute_cache.h>

#include <yt/yt/ytlib/tablet_balancer_client/tablet_balancer_channel.h>

#include <yt/yt/ytlib/tablet_client/native_table_mount_cache.h>

#include <yt/yt/ytlib/transaction_client/config.h>
#include <yt/yt/ytlib/transaction_client/clock_manager.h>

#include <yt/yt/ytlib/sequoia_client/connection.h>

#include <yt/yt/flow/library/cpp/client/controller_channel.h>

#include <yt/yt/client/tablet_client/table_mount_cache.h>

#include <yt/yt/client/api/sticky_transaction_pool.h>

#include <yt/yt/client/object_client/helpers.h>

#include <yt/yt/client/sequoia_client/public.h>

#include <yt/yt/client/signature/generator.h>
#include <yt/yt/client/signature/provided.h>

#include <yt/yt/client/transaction_client/config.h>
#include <yt/yt/client/transaction_client/noop_timestamp_provider.h>
#include <yt/yt/client/transaction_client/remote_timestamp_provider.h>
#include <yt/yt/client/transaction_client/timestamp_provider.h>

#include <yt/yt/library/tvm/service/tvm_service.h>

#include <yt/yt/core/concurrency/action_queue.h>
#include <yt/yt/core/concurrency/thread_pool.h>
#include <yt/yt/core/concurrency/lease_manager.h>
#include <yt/yt/core/concurrency/periodic_executor.h>

#include <yt/yt/core/ytree/fluent.h>

#include <yt/yt/core/rpc/bus/channel.h>

#include <yt/yt/core/rpc/caching_channel_factory.h>
#include <yt/yt/core/rpc/channel_detail.h>
#include <yt/yt/core/rpc/balancing_channel.h>
#include <yt/yt/core/rpc/retrying_channel.h>
#include <yt/yt/core/rpc/helpers.h>

#include <yt/yt/core/misc/checksum.h>
#include <yt/yt/core/misc/lazy_ptr.h>
#include <yt/yt/core/misc/memory_usage_tracker.h>

#include <library/cpp/yt/system/atomic_object.h>

#include <library/cpp/iterator/enumerate.h>

namespace NYT::NApi::NNative {

using namespace NAuth;
using namespace NChaosClient;
using namespace NChunkClient;
using namespace NConcurrency;
using namespace NDiscoveryClient;
using namespace NDynamicTableAccessLog;
using namespace NHiveClient;
using namespace NHydra;
using namespace NJobProberClient;
using namespace NNodeTrackerClient;
using namespace NObjectClient;
using namespace NProfiling;
using namespace NQueryClient;
using namespace NQueryTrackerClient;
using namespace NQueueClient;
using namespace NRpc;
using namespace NScheduler;
using namespace NSecurityClient;
using namespace NSequoiaClient;
using namespace NSignature;
using namespace NTabletClient;
using namespace NThreading;
using namespace NTransactionClient;
using namespace NYPath;
using namespace NYTree;
using namespace NYqlClient;
using namespace NYson;

using std::placeholders::_1;

////////////////////////////////////////////////////////////////////////////////

namespace {

std::string MakeConnectionClusterId(const TConnectionStaticConfigPtr& config)
{
    if (config->ClusterName) {
        return Format("Native(Name=%v)", *config->ClusterName);
    } else {
        return Format("Native(PrimaryCellTag=%v)",
            CellTagFromId(config->PrimaryMaster->CellId));
    }
}

class TTargetMasterPeerInjectingChannel
    : public TChannelWrapper
{
public:
    TTargetMasterPeerInjectingChannel(
        IChannelPtr underlying,
        TCellTag cellTag,
        EMasterChannelKind kind)
        : TChannelWrapper(std::move(underlying))
        , CellTag_(cellTag)
        , Kind_(kind)
    { }

    IClientRequestControlPtr Send(
        IClientRequestPtr request,
        IClientResponseHandlerPtr responseHandler,
        const TSendOptions& options) override
    {
        auto* ext = request->Header().MutableExtension(NCypressClient::NProto::TTargetMasterPeerExt::target_master_peer_ext);
        ext->set_cell_tag(ToProto(CellTag_));
        ext->set_master_channel_kind(ToProto(Kind_));

        return TChannelWrapper::Send(
            std::move(request),
            std::move(responseHandler),
            options);
    }

private:
    const TCellTag CellTag_;
    const EMasterChannelKind Kind_;
};

} // namespace

class TConnection
    : public IConnection
{
public:
    DEFINE_SIGNAL_OVERRIDE(TReconfiguredSignature, Reconfigured);

public:
    TConnection(
        TConnectionStaticConfigPtr staticConfig,
        TConnectionDynamicConfigPtr dynamicConfig,
        const TConnectionOptions& options,
        INodeMemoryTrackerPtr memoryTracker,
        TWeakPtr<NHiveClient::TClusterDirectory> clusterDirectoryOverride)
        : StaticConfig_(std::move(staticConfig))
        , Config_(std::move(dynamicConfig))
        , Options_(options)
        , LoggingTags_(NLogging::TLoggingTagList()
            .With("PrimaryCellTag", CellTagFromId(StaticConfig_->PrimaryMaster->CellId))
            .With("ConnectionId", TGuid::Create())
            .With("ConnectionName", StaticConfig_->ConnectionName))
        , ClusterId_(MakeConnectionClusterId(StaticConfig_))
        , Logger(ApiLogger().WithTags(LoggingTags_))
        , Profiler_(TProfiler("/connection").WithTag("connection_name", StaticConfig_->ConnectionName))
        , TabletSyncReplicaCache_(New<TTabletSyncReplicaCache>())
        , BannedReplicaTrackerCache_(CreateBannedReplicaTrackerCache(StaticConfig_->BannedReplicaTrackerCache, Logger))
        , TableReplicaStatusCache_(CreateTableReplicaSynchronicityCache())
        , FlowControllerChannelCache_(BIND([this] {
            return New<NFlow::TControllerChannelCache>(
                Config_.Acquire()->IdleChannelTtl,
                GetInvoker(),
                GetMemoryUsageTracker(EMemoryCategory::Rpc));
        }))
        , QueryEvaluator_(BIND([this] {
            auto config = Config_.Acquire();
            return CreateEvaluator(config->QueryEvaluator);
        }))
        , ColumnEvaluatorCache_(BIND([this] {
            auto config = Config_.Acquire();
            return CreateColumnEvaluatorCache(config->ColumnEvaluatorCache);
        }))
        , ExpressionEvaluatorCache_(BIND([this] {
            auto config = Config_.Acquire();
            return CreateExpressionEvaluatorCache(config->ExpressionEvaluatorCache);
        }))
        , DownedCellTracker_(New<TDownedCellTracker>(Config_.Acquire()->DownedCellTracker))
        , MemoryTracker_(std::move(memoryTracker))
        , ClusterDirectoryOverride_(std::move(clusterDirectoryOverride))
        , NodeStatusDirectory_(CreateNodeStatusDirectory(Logger))
        // NB(pavook): we can't hurt anybody by generating fake signatures.
        , SignatureGenerator_(Options_.SignatureGenerator
            ? Options_.SignatureGenerator
            : GetDummySignatureGenerator())
        , AccessLogger_(Options_.AccessLogger)
    { }

    void Initialize()
    {
        auto config = Config_.Acquire();

        if (!Options_.ConnectionInvoker) {
            ConnectionThreadPool_ = CreateThreadPool(config->ThreadPoolSize, "Connection");
            Options_.ConnectionInvoker = ConnectionThreadPool_->GetInvoker();
        }

        if (config->EnableDynamicCacheStickyGroupSize) {
            YT_TLOG_INFO("Dynamic cache sticky group size enabled");
            StickyGroupSizeCache_ = New<TStickyGroupSizeCache>(
                config->StickyGroupSizeCacheExpirationTimeout,
                GetInvoker());
        }

        ChannelFactory_ = CreateNativeAuthenticationInjectingChannelFactory(
            CreateCachingChannelFactory(
                NRpc::NBus::CreateTcpBusChannelFactory(
                    config->BusClient,
                    GetMemoryUsageTracker(EMemoryCategory::Rpc)),
                config->IdleChannelTtl),
            config->TvmId,
            Options_.TvmService);

        InitializeConnectionDirectories();

        MasterCellDirectorySynchronizer_ = NCellMasterClient::CreateCellDirectorySynchronizer(
            StaticConfig_->MasterCellDirectorySynchronizer,
            MasterCellDirectory_);

        InitializeTimestampProvider();

        InitializeCypressProxyChannel();

        ClockManager_ = CreateClockManager(
            StaticConfig_->ClockManager,
            this,
            Logger);

        SchedulerChannel_ = CreateSchedulerChannel(
            config->Scheduler,
            ChannelFactory_,
            GetMasterChannelOrThrow(EMasterChannelKind::Follower),
            GetNetworks());

        BundleControllerChannel_ = NBundleController::CreateBundleControllerChannel(
            config->BundleController,
            ChannelFactory_,
            GetMasterChannelOrThrow(EMasterChannelKind::Leader),
            GetNetworks());

        TabletBalancerChannel_ = NTabletBalancerClient::CreateTabletBalancerChannel(
            config->TabletBalancer,
            ChannelFactory_,
            GetMasterChannelOrThrow(EMasterChannelKind::Follower),
            GetNetworks());

        OffshoreDataGatewayChannelManager_ = NOffshoreDataGateway::CreateOffshoreDataGatewayChannelManager(
            config->OffshoreDataGateway,
            ChannelFactory_,
            this);

        InitializeQueueAgentChannels();

        if (Options_.CreateQueueConsumerRegistrationManager) {
            QueueConsumerRegistrationManager_ = CreateQueueConsumerRegistrationManager(
                config->QueueAgent->QueueConsumerRegistrationManager,
                MakeWeak(this),
                GetClusterName(),
                GetInvoker(),
                Profiler_.WithPrefix("/queue_consumer_registration_manager"),
                Logger);
        }

        PermissionCache_ = New<TPermissionCache>(
            config->PermissionCache,
            this,
            Profiler_.WithPrefix("/permission_cache"));

        QueryPoolPermissionCache_ = New<TQueryPoolPermissionCache>(
            config->PermissionCache,
            this,
            Profiler_.WithPrefix("/query_pool_permission_cache"));

        UserAttributeCache_ = New<TUserAttributeCache>(
            config->UserAttributeCache,
            MakeWeak(this),
            GetInvoker(),
            Logger,
            Profiler_.WithPrefix("/user_attribute_cache"));

        JobShellDescriptorCache_ = New<TJobShellDescriptorCache>(
            config->JobShellDescriptorCache,
            MakeWeak(this),
            CreateNodeChannelFactory(ChannelFactory_, GetNetworks()));

        ClusterDirectorySynchronizer_ = CreateClusterDirectorySynchronizer(
            config->ClusterDirectorySynchronizer,
            this,
            ClusterDirectory_);

        MediumDirectorySynchronizer_ = New<TMediumDirectorySynchronizer>(
            config->MediumDirectorySynchronizer,
            this,
            MediumDirectory_);
        ConfigureMasterCells();

        CellDirectorySynchronizer_ = CreateCellDirectorySynchronizer(
            config->CellDirectorySynchronizer,
            CellDirectory_,
            GetCellDirectorySynchronizerSourceOfTruthCellIds(),
            Logger);

        if (Options_.CreateChaosCellDirectorySynchronizer) {
            ChaosCellDirectorySynchronizer_ = CreateChaosCellDirectorySynchronizer(
                StaticConfig_->ChaosCellDirectorySynchronizer,
                CellDirectory_,
                this,
                GetCellDirectorySynchronizerSourceOfTruthCellIds(),
                Logger);

            if (StaticConfig_->ReplicationCardCache || StaticConfig_->ChaosCellDirectorySynchronizer->SyncAllChaosCells) {
                ChaosCellDirectorySynchronizer_->Start();
            }
        } else {
            ChaosCellDirectorySynchronizer_ = CreateDummyChaosCellDirectorySynchronizer();
        }

        ChaosResidencyCache_ = CreateChaosResidencyCache(
            StaticConfig_->ChaosResidencyCache,
            StaticConfig_->ReplicationCardCache, // Nullptr is ok
            this,
            Options_.ChaosResidencyCacheMode,
            Logger);

        ChaosObjectChannelFactory_ = CreateChaosObjectChannelFactory(
            CellDirectory_,
            ChaosResidencyCache_,
            ChaosCellDirectorySynchronizer_,
            config->ChaosCellChannel);

        ChaosCellChannelFactory_ = CreateChaosCellChannelFactory(
            CellDirectory_,
            ChaosCellDirectorySynchronizer_);

        BannedReplicaTrackerCache_->Reconfigure(config->BannedReplicaTrackerCache);

        if (Options_.BlockCache) {
            BlockCache_ = Options_.BlockCache;
        } else {
            BlockCache_ = CreateClientBlockCache(
                config->BlockCache,
                EBlockType::CompressedData | EBlockType::UncompressedData,
                GetNullMemoryUsageTracker(),
                Profiler_.WithPrefix("/block_cache"));
        }

        if (Options_.ChunkMetaCache) {
            ChunkMetaCache_ = Options_.ChunkMetaCache;
        } else if (config->ChunkMetaCache) {
            ChunkMetaCache_ = CreateClientChunkMetaCache(
                config->ChunkMetaCache,
                GetNullMemoryUsageTracker(),
                Profiler_.WithPrefix("/chunk_meta_cache"));
        } else {
            ChunkMetaCache_ = nullptr;
        }

        TableMountCache_ = CreateNativeTableMountCache(
            StaticConfig_->TableMountCache,
            this,
            CellDirectory_,
            Logger,
            Profiler_);

        if (const auto& replicationCardCacheConfig = StaticConfig_->ReplicationCardCache) {
            ReplicationCardCache_ = CreateNativeReplicationCardCache(
                replicationCardCacheConfig,
                this,
                Logger);
        }

        if (const auto& chaosLeaseCacheConfig = StaticConfig_->ChaosLeaseCache) {
            ChaosLeaseCache_ = CreateNativeChaosLeaseCache(
                chaosLeaseCacheConfig,
                this,
                Logger);
        }

        SequoiaConnection_ = CreateSequoiaConnection(
            config->SequoiaConnection,
            MakeWeak(this));

        SyncReplicaCache_ = New<TSyncReplicaCache>(
            StaticConfig_->SyncReplicaCache,
            this,
            Logger);

        NodeDirectorySynchronizer_ = CreateNodeDirectorySynchronizer(
            MakeStrong(this),
            NodeDirectory_);

        ChunkReplicaCache_ = CreateChunkReplicaCache(
            this,
            Profiler_.WithPrefix("/chunk_replica_cache"),
            GetMemoryUsageTracker(EMemoryCategory::ChunkReplicaCache));

        SetupTvmIdSynchronization();
        SetupSequoiaConnectionSynchronization();
    }

    void InitializeDiscoveryServerAddressPool() override
    {
        auto config = Config_.Acquire();

        if (config->DiscoveryConnection) {
            DiscoveryServerAddressPool_ = New<TServerAddressPool>(
                Logger,
                config->DiscoveryConnection);
        }
    }

    // IConnection implementation.

    TClusterTag GetClusterTag() const override
    {
        return GetPrimaryMasterCellTag();
    }

    const NLogging::TLoggingTagList& GetLoggingTags() const override
    {
        return LoggingTags_;
    }

    const std::string& GetClusterId() const override
    {
        return ClusterId_;
    }

    const std::optional<std::string>& GetClusterName() const override
    {
        return StaticConfig_->ClusterName;
    }

    const std::optional<NAuth::TTvmId>& GetTvmId() const override
    {
        return Config_.Acquire()->TvmId;
    }

    bool IsSameCluster(const NApi::IConnectionPtr& other) const override
    {
        return GetClusterTag() == other->GetClusterTag();
    }

    const ITableMountCachePtr& GetTableMountCache() override
    {
        return TableMountCache_;
    }

    const IReplicationCardCachePtr& GetReplicationCardCache() override
    {
        if (!ReplicationCardCache_) {
            THROW_ERROR_EXCEPTION("Replication card cache is not configured");
        }
        return ReplicationCardCache_;
    }

    const IReplicationCardCachePtr& FindReplicationCardCache() override
    {
        return ReplicationCardCache_;
    }

    const IChaosLeaseCachePtr& GetChaosLeaseCache() override
    {
        if (!ChaosLeaseCache_) {
            THROW_ERROR_EXCEPTION("Chaos lease cache is not configured");
        }
        return ChaosLeaseCache_;
    }

    const ITimestampProviderPtr& GetTimestampProvider() override
    {
        return TimestampProvider_;
    }

    const IClockManagerPtr& GetClockManager() override
    {
        return ClockManager_;
    }

    const TJobShellDescriptorCachePtr& GetJobShellDescriptorCache() override
    {
        return JobShellDescriptorCache_;
    }

    const TPermissionCachePtr& GetPermissionCache() override
    {
        return PermissionCache_;
    }

    const TQueryPoolPermissionCachePtr& GetQueryPoolPermissionCache() override
    {
        return QueryPoolPermissionCache_;
    }

    const TUserAttributeCachePtr& GetUserAttributeCache() override
    {
        return UserAttributeCache_;
    }

    const TStickyGroupSizeCachePtr& GetStickyGroupSizeCache() override
    {
        return StickyGroupSizeCache_;
    }

    const TSyncReplicaCachePtr& GetSyncReplicaCache() override
    {
        return SyncReplicaCache_;
    }

    const TTabletSyncReplicaCachePtr& GetTabletSyncReplicaCache() override
    {
        return TabletSyncReplicaCache_;
    }

    const NChaosClient::IBannedReplicaTrackerCachePtr& GetBannedReplicaTrackerCache() override
    {
        return BannedReplicaTrackerCache_;
    }

    const NChaosClient::IChaosResidencyCachePtr& GetChaosResidencyCache() override
    {
        return ChaosResidencyCache_;
    }

    const ITableReplicaSynchronicityCachePtr& GetTableReplicaSynchronicityCache() override
    {
        return TableReplicaStatusCache_;
    }

    IInvokerPtr GetInvoker() override
    {
        return Options_.ConnectionInvoker;
    }

    NApi::IClientPtr CreateClient(const NApi::TClientOptions& options) override
    {
        return NNative::CreateClient(this, TClientOptions(options), MemoryTracker_);
    }

    void ClearMetadataCaches() override
    {
        TableMountCache_->Clear();
        PermissionCache_->Clear();
        QueryPoolPermissionCache_->Clear();
        UserAttributeCache_->Clear();
    }

    // NNative::IConnection implementation.

    const TConnectionStaticConfigPtr& GetStaticConfig() const override
    {
        return StaticConfig_;
    }

    TConnectionCompoundConfigPtr GetCompoundConfig() const override
    {
        return New<TConnectionCompoundConfig>(StaticConfig_, Config_.Acquire());
    }

    TConnectionDynamicConfigPtr GetConfig() const override
    {
        return Config_.Acquire();
    }

    const TNetworkPreferenceList& GetNetworks() const override
    {
        // NB: value_or is not applicable here due to cref return value.
        return StaticConfig_->Networks ? *StaticConfig_->Networks : DefaultNetworkPreferences;
    }

    TCellId GetPrimaryMasterCellId() const override
    {
        return MasterCellDirectory_->GetPrimaryMasterCellId();
    }

    TCellTag GetPrimaryMasterCellTag() const override
    {
        return MasterCellDirectory_->GetPrimaryMasterCellTag();
    }

    TCellTagList GetSecondaryMasterCellTags() const override
    {
        return MasterCellDirectory_->GetSecondaryMasterCellTags();
    }

    TCellTag GetRandomMasterCellTagWithRoleOrThrow(NCellMasterClient::EMasterCellRole role) const override
    {
        auto cellId = MasterCellDirectory_->GetRandomMasterCellWithRoleOrThrow(role);
        return CellTagFromId(cellId);
    }

    TCellId GetMasterCellId(TCellTag cellTag) const override
    {
        return ReplaceCellTagInId(GetPrimaryMasterCellId(), cellTag);
    }

    IChannelPtr FindMasterChannel(
        EMasterChannelKind kind,
        TCellTag cellTag = PrimaryMasterCellTagSentinel) override
    {
        auto effectiveKind = GetEffectiveMasterChannelKind(kind);
        return MasterCellDirectory_->FindMasterChannel(effectiveKind, cellTag);
    }

    IChannelPtr GetMasterChannelOrThrow(
        EMasterChannelKind kind,
        TCellTag cellTag = PrimaryMasterCellTagSentinel) override
    {
        auto effectiveKind = GetEffectiveMasterChannelKind(kind);
        return MasterCellDirectory_->GetMasterChannelOrThrow(effectiveKind, cellTag);
    }

    IChannelPtr GetMasterChannelOrThrow(
        EMasterChannelKind kind,
        TCellId cellId) override
    {
        auto effectiveKind = GetEffectiveMasterChannelKind(kind);
        return MasterCellDirectory_->GetMasterChannelOrThrow(effectiveKind, cellId);
    }

    IChannelPtr GetCypressChannelOrThrow(
        EMasterChannelKind kind,
        TCellTag cellTag = PrimaryMasterCellTagSentinel) override
    {
        return CreateCypressChannelOrThrow(CypressProxyChannel_, kind, cellTag);
    }

    IChannelPtr WrapAsCypressChannelOrThrow(
        const IChannelPtr& localChannel,
        EMasterChannelKind kind,
        TCellTag cellTag = PrimaryMasterCellTagSentinel) override
    {
        YT_VERIFY(localChannel);
        YT_VERIFY(localChannel->GetEndpointAttributes().Get<bool>("local", false));
        return CreateCypressChannelOrThrow(localChannel, kind, cellTag);
    }

    EMasterChannelKind GetEffectiveMasterChannelKind(EMasterChannelKind kind) const
    {
        if (kind == EMasterChannelKind::ClientSideCache &&
            !MasterCellDirectory_->IsClientSideCacheEnabled())
        {
            kind = EMasterChannelKind::Cache;
        }

        if (kind == EMasterChannelKind::Cache &&
            !MasterCellDirectory_->IsMasterCacheEnabled())
        {
            kind = EMasterChannelKind::Follower;
        }

        return kind;
    }

    const IChannelPtr& GetCypressProxyChannel() override
    {
        return CypressProxyChannel_;
    }

    const IChannelPtr& GetSchedulerChannel() override
    {
        return SchedulerChannel_;
    }

    const IChannelPtr& GetBundleControllerChannel() override
    {
        return BundleControllerChannel_;
    }

    const IChannelPtr& GetTabletBalancerChannel() override
    {
        return TabletBalancerChannel_;
    }

    IChannelPtr GetStickyOffshoreDataGatewayChannel() override
    {
        return OffshoreDataGatewayChannelManager_->GetStickyChannel();
    }

    const IChannelPtr& GetNonStickyOffshoreDataGatewayChannel() override
    {
        return OffshoreDataGatewayChannelManager_->GetNonStickyChannel();
    }

    IChannelPtr GetChaosChannelByCellId(TCellId cellId, EPeerKind peerKind) override
    {
        return WrapChaosChannel(ChaosCellChannelFactory_->CreateChannel(cellId, peerKind));
    }

    IChannelPtr GetChaosChannelByCellTag(TCellTag cellTag, EPeerKind peerKind) override
    {
        return WrapChaosChannel(ChaosCellChannelFactory_->CreateChannel(cellTag, peerKind));
    }

    IChannelPtr GetChaosChannelByObjectIdOrThrow(TChaosObjectId chaosObjectId, EPeerKind peerKind) override
    {
        if (TypeFromId(chaosObjectId) != EObjectType::ReplicationCard &&
            TypeFromId(chaosObjectId) != EObjectType::ChaosLease)
        {
            THROW_ERROR_EXCEPTION("Malformed chaos object id %v",
                chaosObjectId);
        }

        return WrapChaosChannel(ChaosObjectChannelFactory_->CreateChannel(chaosObjectId, peerKind));
    }

    IChannelPtr FindQueueAgentChannel(TStringBuf stage) const override
    {
        auto it = QueueAgentChannels_.find(stage);
        if (it == QueueAgentChannels_.end()) {
            return nullptr;
        }
        return it->second;
    }

    const IQueueConsumerRegistrationManagerPtr& GetQueueConsumerRegistrationManagerOrThrow() const override
    {
        if (!QueueConsumerRegistrationManager_) {
            THROW_ERROR_EXCEPTION("Queue consumer registration manager is not configured for this connection");
        }
        return QueueConsumerRegistrationManager_;
    }

    std::pair<IRoamingChannelProviderPtr, TYqlAgentChannelConfigPtr> GetYqlAgentChannelProviderOrThrow(TStringBuf stage) const override
    {
        auto clusterConnection = MakeStrong(this);
        auto clusterStage = stage;
        if (auto semicolonPosition = stage.find(":"); semicolonPosition != TString::npos) {
            auto cluster = stage.substr(0, semicolonPosition);
            clusterStage = stage.substr(semicolonPosition + 1);
            // TODO(babenko): migrate to TStringBuf
            clusterConnection = DynamicPointerCast<TConnection>(GetClusterDirectory()->GetConnectionOrThrow(std::string(cluster)));
            YT_VERIFY(clusterConnection);
        }
        auto config = clusterConnection->Config_.Acquire();
        const auto& stages = config->YqlAgent->Stages;
        if (auto iter = stages.find(clusterStage); iter != stages.end()) {
            return { CreateYqlAgentChannelProvider(iter->second->Channel), iter->second->Channel };
        } else {
            THROW_ERROR_EXCEPTION("YQL agent stage %Qv is not found in cluster directory", stage);
        }
    }

    const IChannelFactoryPtr& GetChannelFactory() override
    {
        return ChannelFactory_;
    }

    IChannelPtr GetFlowControllerChannel(
        const std::string& address,
        const std::optional<std::string>& certificatePem) override
    {
        auto config = Config_.Acquire();
        return FlowControllerChannelCache_->GetChannel(
            address,
            certificatePem,
            config->BusClient,
            config->IdleChannelTtl);
    }

    const IBlockCachePtr& GetBlockCache() override
    {
        return BlockCache_;
    }

    const IClientChunkMetaCachePtr& GetChunkMetaCache() override
    {
        return ChunkMetaCache_;
    }

    const IEvaluatorPtr& GetQueryEvaluator() override
    {
        return QueryEvaluator_.Value();
    }

    const IColumnEvaluatorCachePtr& GetColumnEvaluatorCache() override
    {
        return ColumnEvaluatorCache_.Value();
    }

    const IExpressionEvaluatorCachePtr& GetExpressionEvaluatorCache() override
    {
        return ExpressionEvaluatorCache_.Value();
    }

    const NCellMasterClient::ICellDirectoryPtr& GetMasterCellDirectory() override
    {
        return MasterCellDirectory_;
    }

    const NCellMasterClient::ICellDirectorySynchronizerPtr& GetMasterCellDirectorySynchronizer() override
    {
        return MasterCellDirectorySynchronizer_;
    }

    const NHiveClient::ICellDirectoryPtr& GetCellDirectory() override
    {
        return CellDirectory_;
    }

    const NHiveClient::ICellDirectorySynchronizerPtr& GetCellDirectorySynchronizer() override
    {
        return CellDirectorySynchronizer_;
    }

    const NChaosClient::IChaosCellDirectorySynchronizerPtr& GetChaosCellDirectorySynchronizer() override
    {
        return ChaosCellDirectorySynchronizer_;
    }

    const TNodeDirectoryPtr& GetNodeDirectory() override
    {
        return NodeDirectory_;
    }

    const INodeDirectorySynchronizerPtr& GetNodeDirectorySynchronizer() override
    {
        return NodeDirectorySynchronizer_;
    }

    const INodeStatusDirectoryPtr& GetNodeStatusDirectory() override
    {
        return NodeStatusDirectory_;
    }

    const NChunkClient::IChunkReplicaCachePtr& GetChunkReplicaCache() override
    {
        return ChunkReplicaCache_;
    }

    const TDownedCellTrackerPtr& GetDownedCellTracker() override
    {
        return DownedCellTracker_;
    }

    NHiveClient::TClusterDirectoryPtr GetClusterDirectory() const override
    {
        if (auto strongOverride = ClusterDirectoryOverride_.Load().Lock()) {
            return strongOverride;
        }
        return ClusterDirectory_;
    }

    const NHiveClient::IClusterDirectorySynchronizerPtr& GetClusterDirectorySynchronizer() override
    {
        return ClusterDirectorySynchronizer_;
    }

    const NChunkClient::TMediumDirectoryPtr& GetMediumDirectory() override
    {
        return MediumDirectory_;
    }

    const NChunkClient::TMediumDirectorySynchronizerPtr& GetMediumDirectorySynchronizer() override
    {
        return MediumDirectorySynchronizer_;
    }

    IClientPtr CreateNativeClient(const TClientOptions& options) override
    {
        return NNative::CreateClient(this, options, MemoryTracker_);
    }

    NHiveClient::ITransactionParticipantPtr CreateTransactionParticipant(
        TCellId cellId,
        const TTransactionParticipantOptions& options) override
    {
        // For tablet writes, manual sync is not needed since Table Mount Cache
        // is responsible for populating cell directory. Transaction participants,
        // on the other hand, have no other way to keep cell directory up-to-date.
        CellDirectorySynchronizer_->Start();
        return NNative::CreateTransactionParticipant(
            CellDirectory_,
            CellDirectorySynchronizer_,
            TimestampProvider_,
            this,
            cellId,
            options);
    }

    std::vector<std::string> GetDiscoveryServerAddresses() const override
    {
        if (!DiscoveryServerAddressPool_) {
            THROW_ERROR_EXCEPTION("Missing discovery server address pool");
        }
        if (!DiscoveryServerAddressPool_->GetReadyEvent().IsSet()) {
            THROW_ERROR_EXCEPTION("Discovery server address pool is not ready");
        }
        return DiscoveryServerAddressPool_->GetProbationAddresses();
    }

    NDiscoveryClient::IDiscoveryClientPtr CreateDiscoveryClient(
        TDiscoveryClientConfigPtr clientConfig,
        IChannelFactoryPtr channelFactory) override
    {
        auto config = Config_.Acquire();
        if (!config->DiscoveryConnection) {
            THROW_ERROR_EXCEPTION("Missing \"discovery_connection\" parameter in connection configuration");
        }

        return NDiscoveryClient::CreateDiscoveryClient(
            config->DiscoveryConnection,
            std::move(clientConfig),
            std::move(channelFactory));
    }

    virtual NDiscoveryClient::IMemberClientPtr CreateMemberClient(
        TMemberClientConfigPtr clientConfig,
        IChannelFactoryPtr channelFactory,
        IInvokerPtr invoker,
        NDiscoveryClient::TMemberId id,
        NDiscoveryClient::TGroupId groupId) override
    {
        auto config = Config_.Acquire();
        if (!config->DiscoveryConnection) {
            THROW_ERROR_EXCEPTION("Missing \"discovery_connection\" parameter in connection configuration");
        }

        return NDiscoveryClient::CreateMemberClient(
            config->DiscoveryConnection,
            std::move(clientConfig),
            std::move(channelFactory),
            std::move(invoker),
            std::move(id),
            std::move(groupId));
    }

    IYPathServicePtr GetOrchidService() override
    {
        auto producer = BIND(&TConnection::BuildOrchid, MakeStrong(this));
        return IYPathService::FromProducer(producer);
    }

    void Terminate() override
    {
        Terminated_ = true;

        if (QueueConsumerRegistrationManager_) {
            QueueConsumerRegistrationManager_->Clear();
            QueueConsumerRegistrationManager_->StopSync();
        }

        ClusterDirectory_->Clear();
        ClusterDirectoryOverride_.Store(nullptr);
        ClusterDirectorySynchronizer_->Stop();

        CellDirectory_->Clear();
        CellDirectorySynchronizer_->Stop();
        ChaosCellDirectorySynchronizer_->Stop();

        MediumDirectory_->Clear();
        MediumDirectorySynchronizer_->Stop();

        YT_UNUSED_FUTURE(NodeDirectorySynchronizer_->Stop());

        if (ReplicationCardCache_) {
            ReplicationCardCache_->Clear();
        }
        if (ChaosLeaseCache_) {
            ChaosLeaseCache_->Clear();
        }
    }

    bool IsTerminated() const override
    {
        return Terminated_;
    }

    TFuture<void> SyncHiveCellWithOthers(
        const std::vector<TCellId>& srcCellIds,
        TCellId dstCellId) override
    {
        YT_TLOG_DEBUG("Started synchronizing Hive cell with others")
            .With("SrcCellIds", srcCellIds)
            .With("DstCellId", dstCellId);

        auto channel = CellDirectory_->GetChannelByCellIdOrThrow(dstCellId);
        THiveServiceProxy proxy(std::move(channel));

        auto req = proxy.SyncWithOthers();
        req->SetTimeout(Config_.Acquire()->HiveSyncRpcTimeout);
        ToProto(req->mutable_src_cell_ids(), srcCellIds);

        return req->Invoke()
            .Apply(BIND([=, this, this_ = MakeStrong(this)] (const THiveServiceProxy::TErrorOrRspSyncWithOthersPtr& rspOrError) {
                THROW_ERROR_EXCEPTION_IF_FAILED(
                    rspOrError,
                    "Error synchronizing Hive cell %v with %v",
                    dstCellId,
                    srcCellIds);
                YT_TLOG_DEBUG("Finished synchronizing Hive cell with others")
                    .With("SrcCellIds", srcCellIds)
                    .With("DstCellId", dstCellId);
            }));
    }

    const NLogging::TLogger& GetLogger() override
    {
        return Logger;
    }

    void Reconfigure(const TConnectionDynamicConfigPtr& dynamicConfig) override
    {
        DownedCellTracker_->Reconfigure(dynamicConfig->DownedCellTracker);
        SyncReplicaCache_->Reconfigure(StaticConfig_->SyncReplicaCache->ApplyDynamic(dynamicConfig->SyncReplicaCache));
        TableMountCache_->Reconfigure(StaticConfig_->TableMountCache->ApplyDynamic(dynamicConfig->TableMountCache));
        if (dynamicConfig->TimestampProvider) {
            TimestampProvider_->Reconfigure(
                GetTimestampProviderStaticConfig()->ApplyDynamic(dynamicConfig->TimestampProvider));
        }

        ClockManager_->Reconfigure(StaticConfig_->ClockManager->ApplyDynamic(dynamicConfig->ClockManager));
        ChunkReplicaCache_->Reconfigure(StaticConfig_->ChunkReplicaCache->ApplyDynamic(dynamicConfig->ChunkReplicaCache));
        ChaosResidencyCache_->Reconfigure(StaticConfig_->ChaosResidencyCache->ApplyDynamic(dynamicConfig->ChaosResidencyCache));
        if (ReplicationCardCache_ && dynamicConfig->ReplicationCardCache) {
            ReplicationCardCache_->Reconfigure(StaticConfig_->ReplicationCardCache->ApplyDynamic(dynamicConfig->ReplicationCardCache));
        }
        if (ChaosLeaseCache_ && dynamicConfig->ChaosLeaseCache) {
            ChaosLeaseCache_->Reconfigure(StaticConfig_->ChaosLeaseCache->ApplyDynamic(dynamicConfig->ChaosLeaseCache));
        }

        SequoiaConnection_->Reconfigure(dynamicConfig->SequoiaConnection);

        Config_.Store(dynamicConfig);
        Reconfigured_.Fire(dynamicConfig);
    }

    TYsonString GetConfigYson() const override
    {
        return ConvertToYsonString(GetCompoundConfig());
    }

    bool IsSequoiaConfigured() override
    {
        return static_cast<bool>(Config_.Acquire()->SequoiaConnection);
    }

    const ISequoiaConnectionPtr& GetSequoiaConnection() override
    {
        return SequoiaConnection_;
    }

private:
    const TConnectionStaticConfigPtr StaticConfig_;
    // TODO(max42): switch to atomic intrusive ptr.
    TConnectionDynamicConfigAtomicPtr Config_ = TConnectionDynamicConfigAtomicPtr(New<TConnectionDynamicConfig>());

    TConnectionOptions Options_;

    const NLogging::TLoggingTagList LoggingTags_;
    const std::string ClusterId_;

    NRpc::IChannelFactoryPtr ChannelFactory_;
    TStickyGroupSizeCachePtr StickyGroupSizeCache_;

    const NLogging::TLogger Logger;
    const TProfiler Profiler_;

    const TTabletSyncReplicaCachePtr TabletSyncReplicaCache_;
    const IBannedReplicaTrackerCachePtr BannedReplicaTrackerCache_;
    const ITableReplicaSynchronicityCachePtr TableReplicaStatusCache_;

    const TLazyIntrusivePtr<NFlow::TControllerChannelCache> FlowControllerChannelCache_;
    const TLazyIntrusivePtr<IEvaluator> QueryEvaluator_;
    const TLazyIntrusivePtr<IColumnEvaluatorCache> ColumnEvaluatorCache_;
    const TLazyIntrusivePtr<IExpressionEvaluatorCache> ExpressionEvaluatorCache_;

    // NB: There're also CellDirectory_ and CellDirectorySynchronizer_, which are completely different from these.
    NCellMasterClient::ICellDirectoryPtr MasterCellDirectory_;
    NCellMasterClient::ICellDirectorySynchronizerPtr MasterCellDirectorySynchronizer_;

    IChannelPtr CypressProxyChannel_;

    IChannelPtr SchedulerChannel_;
    IChannelPtr BundleControllerChannel_;
    IChannelPtr TabletBalancerChannel_;

    NOffshoreDataGateway::IOffshoreDataGatewayChannelManagerPtr OffshoreDataGatewayChannelManager_;

    THashMap<std::string, IChannelPtr> QueueAgentChannels_;
    IQueueConsumerRegistrationManagerPtr QueueConsumerRegistrationManager_;
    IBlockCachePtr BlockCache_;
    IClientChunkMetaCachePtr ChunkMetaCache_;
    ITableMountCachePtr TableMountCache_;
    IReplicationCardCachePtr ReplicationCardCache_;
    IChaosLeaseCachePtr ChaosLeaseCache_;
    IChannelPtr TimestampProviderChannel_;
    ITimestampProviderPtr TimestampProvider_;
    IClockManagerPtr ClockManager_;
    TJobShellDescriptorCachePtr JobShellDescriptorCache_;
    TPermissionCachePtr PermissionCache_;
    TQueryPoolPermissionCachePtr QueryPoolPermissionCache_;
    TUserAttributeCachePtr UserAttributeCache_;
    TSyncReplicaCachePtr SyncReplicaCache_;

    ICellDirectoryPtr CellDirectory_;
    ICellDirectorySynchronizerPtr CellDirectorySynchronizer_;
    IChaosCellDirectorySynchronizerPtr ChaosCellDirectorySynchronizer_;
    const TDownedCellTrackerPtr DownedCellTracker_;

    const INodeMemoryTrackerPtr MemoryTracker_;

    TClusterDirectoryPtr ClusterDirectory_;
    TAtomicObject<TWeakPtr<TClusterDirectory>> ClusterDirectoryOverride_;
    IClusterDirectorySynchronizerPtr ClusterDirectorySynchronizer_;

    TMediumDirectoryPtr MediumDirectory_;
    TMediumDirectorySynchronizerPtr MediumDirectorySynchronizer_;

    TNodeDirectoryPtr NodeDirectory_;
    INodeDirectorySynchronizerPtr NodeDirectorySynchronizer_;

    const INodeStatusDirectoryPtr NodeStatusDirectory_;

    IChunkReplicaCachePtr ChunkReplicaCache_;

    IThreadPoolPtr ConnectionThreadPool_;

    IChaosResidencyCachePtr ChaosResidencyCache_;
    IChaosObjectChannelFactoryPtr ChaosObjectChannelFactory_;
    IChaosCellChannelFactoryPtr ChaosCellChannelFactory_;

    TServerAddressPoolPtr DiscoveryServerAddressPool_;

    std::string ShuffleServiceAddress_;

    TAtomicIntrusivePtr<ISignatureGenerator> SignatureGenerator_;

    const IAccessLoggerPtr AccessLogger_;

    NSequoiaClient::ISequoiaConnectionPtr SequoiaConnection_;

    std::atomic<bool> Terminated_ = false;

    IMemoryUsageTrackerPtr GetMemoryUsageTracker(EMemoryCategory category) const
    {
        return MemoryTracker_
            ? MemoryTracker_->WithCategory(category)
            : GetNullMemoryUsageTracker();
    }

    IChannelPtr CreateCypressChannelOrThrow(
        const IChannelPtr& cypressProxyChannel,
        EMasterChannelKind kind,
        TCellTag cellTag)
    {
        auto effectiveKind = GetEffectiveMasterChannelKind(kind);
        auto effectiveCellTag = cellTag == PrimaryMasterCellTagSentinel
            ? GetPrimaryMasterCellTag()
            : cellTag;

        auto canUseCypressProxy =
            effectiveKind == EMasterChannelKind::Leader ||
            effectiveKind == EMasterChannelKind::Follower;

        return canUseCypressProxy && cypressProxyChannel
            ? New<TTargetMasterPeerInjectingChannel>(cypressProxyChannel, effectiveCellTag, effectiveKind)
            : GetMasterChannelOrThrow(effectiveKind, effectiveCellTag);
    }

    void ConfigureMasterCells()
    {
        CellDirectory_->ReconfigureCell(StaticConfig_->PrimaryMaster);
        for (const auto& cellConfig : StaticConfig_->SecondaryMasters) {
            CellDirectory_->ReconfigureCell(cellConfig);
        }
    }

    TCellIdList GetCellDirectorySynchronizerSourceOfTruthCellIds()
    {
        // For single-cell clusters we have to sync with the primary cell.
        // For multicell clusters we sync with a random secondary cell each time
        // to reduce load on the primary cell.
        TCellIdList cellIds;
        auto config = Config_.Acquire();
        if (config->CellDirectorySynchronizer->SyncCellsWithSecondaryMasters) {
            auto secondaryMasterCellIds = MasterCellDirectory_->GetSecondaryMasterCellIds();
            cellIds = TCellIdList(secondaryMasterCellIds.begin(), secondaryMasterCellIds.end());
        }
        if (cellIds.empty()) {
            cellIds.push_back(GetPrimaryMasterCellId());
        }
        return cellIds;
    }

    void BuildOrchid(IYsonConsumer* consumer)
    {
        bool hasMasterCache = static_cast<bool>(StaticConfig_->MasterCache);
        BuildYsonFluently(consumer)
            .BeginMap()
                .Item("static_config").Value(StaticConfig_)
                .Item("dynamic_config").Value(Config_.Acquire())
                .Item("clock_manager").Do([this] (TFluentAny fluent) {
                    ClockManager_->BuildOrchid(fluent);
                })
                .Item("master_cache")
                    .BeginMap()
                        .Item("enabled").Value(hasMasterCache)
                        .DoIf(hasMasterCache, [this] (auto fluent) {
                            auto masterCacheChannel = MasterCellDirectory_->GetMasterChannelOrThrow(
                                EMasterChannelKind::Cache,
                                MasterCellDirectory_->GetPrimaryMasterCellId());
                            fluent
                                .Item("channel_attributes").Value(masterCacheChannel->GetEndpointAttributes());
                        })
                    .EndMap()
                .Item("timestamp_provider")
                    .BeginMap()
                        .Item("channel_attributes").Value(TimestampProviderChannel_->GetEndpointAttributes())
                    .EndMap()
                .Item("queue_consumer_registration_manager").Do([this] (TFluentAny fluent) {
                    if (!QueueConsumerRegistrationManager_) {
                        fluent.Entity();
                        return;
                    }

                    QueueConsumerRegistrationManager_->BuildOrchid(fluent);
                })
            .EndMap();
    }

    TRemoteTimestampProviderConfigPtr GetTimestampProviderStaticConfig() const
    {
        auto timestampProviderConfig = StaticConfig_->TimestampProvider;
        if (!timestampProviderConfig) {
            timestampProviderConfig = CreateRemoteTimestampProviderConfig(StaticConfig_->PrimaryMaster);
        }

        return timestampProviderConfig;
    }

    void InitializeTimestampProvider()
    {
        auto timestampProviderConfig = GetTimestampProviderStaticConfig();

        TimestampProviderChannel_ = timestampProviderConfig->EnableTimestampProviderDiscovery ?
            CreateNodeAddressesChannel(
                timestampProviderConfig->TimestampProviderDiscoveryPeriod,
                timestampProviderConfig->TimestampProviderDiscoveryPeriodSplay,
                MakeWeak(MasterCellDirectory_),
                ENodeRole::TimestampProvider,
                BIND(&CreateTimestampProviderChannelFromAddresses, timestampProviderConfig, ChannelFactory_)) :
            CreateTimestampProviderChannel(timestampProviderConfig, ChannelFactory_);
        TimestampProvider_ = CreateBatchingRemoteTimestampProvider(timestampProviderConfig, TimestampProviderChannel_);
    }

    void InitializeConnectionDirectories()
    {
        auto config = Config_.Acquire();

        auto clusterDirectoryOptions = Options_;
        clusterDirectoryOptions.SignatureGenerator =
            New<NSignature::TProvidedSignatureGenerator>(
                BIND_NO_PROPAGATE([weakThis = MakeWeak(this)] {
                    if (auto this_ = weakThis.Lock()) {
                        return this_->GetSignatureGenerator();
                    }
                    return GetDummySignatureGenerator();
                }));

        // NB(apachee): We only use queue consumer registration manager from the bootstrapped connection (exception are multi proxies).
        // TODO(apachee): Fix this for multi proxies.
        clusterDirectoryOptions.CreateQueueConsumerRegistrationManager = false;

        // Alien cluster connections should always use RPC calls to the masters of the alien cluster.
        clusterDirectoryOptions.CreateChaosCellDirectorySynchronizer = true;

        ClusterDirectory_ = New<TClusterDirectory>(std::move(clusterDirectoryOptions));

        MediumDirectory_ = New<TMediumDirectory>();

        CellDirectory_ = NHiveClient::CreateCellDirectory(
            config->CellDirectory,
            ChannelFactory_,
            GetClusterDirectory(),
            GetNetworks(),
            Logger);

        MasterCellDirectory_ = NCellMasterClient::CreateCellDirectory(
            StaticConfig_,
            Options_,
            ChannelFactory_,
            CellDirectory_,
            Logger);

        NodeDirectory_ = New<TNodeDirectory>();
    }

    void InitializeCypressProxyChannel()
    {
        const auto& config = StaticConfig_->CypressProxy;
        if (!config) {
            return;
        }

        auto endpointDescription = Format("CypressProxy");
        auto endpointAttributes = ConvertToAttributes(BuildYsonStringFluently()
            .BeginMap()
                .Item("cypress_proxy").Value(true)
            .EndMap());
        auto channel = CreateBalancingChannel(
            config,
            ChannelFactory_,
            endpointDescription,
            std::move(endpointAttributes));
        channel = CreateRetryingChannel(
            config,
            std::move(channel),
            BIND_NO_PROPAGATE([options = Options_] (const TError& error) {
                // TODO(kvk1920): YT-25518.
                const auto* effectiveError = &error;
                if (error.GetCode() == NObjectClient::EErrorCode::ForwardedRequestFailed &&
                    !error.InnerErrors().empty())
                {
                    effectiveError = &error.InnerErrors().front();
                }

                if (effectiveError->GetNonTrivialCode() == NSequoiaClient::EErrorCode::SequoiaRetriableError) {
                    return true;
                }

                if (options.RetryRequestQueueSizeLimitExceeded &&
                    effectiveError->GetCode() == NSecurityClient::EErrorCode::RequestQueueSizeLimitExceeded)
                {
                    return true;
                }

                return NRpc::IsRetriableError(*effectiveError);
            }));
        channel = CreateDefaultTimeoutChannel(std::move(channel), config->RpcTimeout);
        CypressProxyChannel_ = std::move(channel);
    }

    void InitializeQueueAgentChannels()
    {
        auto config = Config_.Acquire();
        for (const auto& [stage, channelConfig] : config->QueueAgent->Stages) {
            auto endpointDescription = Format("QueueAgent/%v", stage);
            auto endpointAttributes = ConvertToAttributes(BuildYsonStringFluently()
                .BeginMap()
                    .Item("queue_agent").Value(true)
                    .Item("stage").Value(stage)
                .EndMap());

            auto channel = CreateBalancingChannel(
                channelConfig,
                ChannelFactory_,
                endpointDescription,
                std::move(endpointAttributes));

            auto retryChecker = BIND([] (const TError& error) -> bool {
                if (NRpc::IsRetriableError(error)) {
                    return true;
                }

                return error.FindMatching(NQueueClient::EErrorCode::QueueAgentRetriableError).has_value();
            });

            channel = CreateRetryingChannel(channelConfig, std::move(channel), std::move(retryChecker));
            channel = CreateDefaultTimeoutChannel(std::move(channel), channelConfig->DefaultRequestTimeout);

            QueueAgentChannels_[stage] = std::move(channel);
        }
    }

    IRoamingChannelProviderPtr CreateYqlAgentChannelProvider(TYqlAgentChannelConfigPtr config) const
    {
        auto endpointDescription = "YqlAgent";
        auto endpointAttributes = ConvertToAttributes(BuildYsonStringFluently()
            .BeginMap()
                .Item("yql_agent").Value(true)
            .EndMap());

        return CreateBalancingChannelProvider(
            config,
            ChannelFactory_,
            endpointDescription,
            std::move(endpointAttributes));
    }

    IChannelPtr CreateQueryTrackerChannel(TQueryTrackerChannelConfigPtr config) const
    {
        if (!config) {
            THROW_ERROR_EXCEPTION("Missing \"channel\" parameter in query tracker connection configuration");
        }

        auto endpointDescription = "QueryTracker";
        auto endpointAttributes = ConvertToAttributes(BuildYsonStringFluently()
            .BeginMap()
                .Item("query_tracker").Value(true)
            .EndMap());

        auto channel = CreateBalancingChannel(
            config,
            ChannelFactory_,
            endpointDescription,
            std::move(endpointAttributes));

        return CreateDefaultTimeoutChannel(channel, config->Timeout);
    }

    void SetupTvmIdSynchronization()
    {
        auto config = Config_.Acquire();
        auto tvmService = Options_.TvmService;
        if (!tvmService) {
            tvmService = TNativeAuthenticationManager::Get()->TryGetTvmService();
        }
        if (!tvmService) {
            return;
        }
        if (config->TvmId) {
            tvmService->AddDestinationServiceIds({*config->TvmId});
        }
        ClusterDirectory_->SubscribeOnClusterUpdated(
            BIND_NO_PROPAGATE([tvmService] (const std::string& name, INodePtr nativeConnectionConfig) {
                const auto& Logger = TvmSynchronizerLogger();

                NNative::TConnectionDynamicConfigPtr config;
                try {
                    config = ConvertTo<NNative::TConnectionDynamicConfigPtr>(nativeConnectionConfig);
                } catch (const std::exception& ex) {
                    YT_TLOG_ERROR("Cannot update cluster TVM ids because of invalid connection config")
                        .With("Name", name)
                        .With(ex);
                    return;
                }

                if (config->TvmId) {
                    YT_TLOG_INFO("Adding cluster service ticket to TVM client")
                        .With("Name", name)
                        .With("TvmId", *config->TvmId);
                    tvmService->AddDestinationServiceIds({*config->TvmId});
                }
            }));
    }

    std::pair<IClientPtr, TQueryTrackerStageConfigPtr> FindQueryTrackerStage(TStringBuf stage)
    {
        auto findStage = [&stage, this] (const std::string& cluster) -> std::pair<IClientPtr, TQueryTrackerStageConfigPtr> {
            auto clusterConnection = FindRemoteConnection(MakeStrong(this), cluster);
            if (!clusterConnection) {
                // NB(apachee): Between GetClusterNames and FindRemoteConnection cluster directory synced
                // and lost one of the clusters, so this cluster should just be ignored.
                return {nullptr, nullptr};
            }

            auto config = clusterConnection->GetConfig();
            const auto& stages = config->QueryTracker->Stages;
            if (auto iter = stages.find(stage); iter != stages.end()) {
                const auto& stage = iter->second;
                auto client = NNative::CreateClient(clusterConnection, NNative::TClientOptions::FromUser(stage->User));
                return {client, stage};
            }

            return {nullptr, nullptr};
        };

        std::pair<IClientPtr, TQueryTrackerStageConfigPtr> resultStage;
        std::string resultCluster;
        for (const auto& cluster : GetClusterDirectory()->GetClusterNames()) {
            if (auto existingStage = findStage(cluster); existingStage.first) {
                if (resultStage.first) {
                    THROW_ERROR_EXCEPTION("Query tracker stage %Qv is found in multiple connection configs, in clusters: %Qv, %Qv", stage, resultCluster, cluster);
                }
                resultStage = existingStage;
                resultCluster = cluster;
            }
        }

        if (!resultStage.first) {
            THROW_ERROR_EXCEPTION("Query tracker stage %Qv is not found in cluster directory", stage);
        }
        return resultStage;
    }

    //! Returns a pair consisting of the client for the Query Tracker cluster and the path to the Query Tracker root in Cypress.
    std::pair<IClientPtr, TYPath> GetQueryTrackerStage(TStringBuf stage) override
    {
        auto resultStage = FindQueryTrackerStage(stage);
        return {resultStage.first, resultStage.second->Root};
    }

    IChannelPtr GetQueryTrackerChannelOrThrow(TStringBuf stage) override
    {
        return CreateQueryTrackerChannel(FindQueryTrackerStage(stage).second->Channel);
    }

    IChannelPtr WrapChaosChannel(IChannelPtr channel)
    {
        return CreateRetryingChannel(
            GetConfig()->ChaosCellChannel,
            std::move(channel),
            BIND([] (const TError& error) {
                if (IsRetriableError(error)) {
                    return true;
                }

                auto code = error.GetCode();
                return code == NChaosClient::EErrorCode::ReplicationCardMigrated ||
                    code == NChaosClient::EErrorCode::ReplicationCardNotKnown;
            }));
    }

    void RegisterShuffleService(const std::string& address) override
    {
        ShuffleServiceAddress_ = address;
    }

    NRpc::IChannelPtr GetShuffleServiceChannelOrThrow() override
    {
        THROW_ERROR_EXCEPTION_IF(
            ShuffleServiceAddress_.empty(),
            "Shuffle service is not registered");

        return CreateChannelByAddress(ShuffleServiceAddress_);
    }

    IChannelPtr CreateChannelByAddress(const std::string& address) override
    {
        return ChannelFactory_->CreateChannel(address);
    }

    ISignatureGeneratorPtr GetSignatureGenerator() const override
    {
        return SignatureGenerator_.Acquire();
    }

    void SetSignatureGenerator(ISignatureGeneratorPtr signatureGenerator) override
    {
        SignatureGenerator_.Store(signatureGenerator);
    }

    const IAccessLoggerPtr& TryGetAccessLoggerIfEnabled() override
    {
        static const IAccessLoggerPtr NullAccessLogger;
        return AccessLogger_ && AccessLogger_->IsEnabled() ? AccessLogger_ : NullAccessLogger;
    }

    void SetupSequoiaConnectionSynchronization()
    {
        ClusterDirectory_->SubscribeOnClusterUpdated(
            BIND_NO_PROPAGATE([weakThis = MakeWeak(this)] (const std::string& clusterName, INodePtr /*config*/) {
                if (auto strongThis = weakThis.Lock()) {
                    strongThis->MaybeReconfigureSequoiaConnection(clusterName);
                }
            }));
        ClusterDirectory_->SubscribeOnClusterUnregistered(
            BIND_NO_PROPAGATE(&TConnection::MaybeReconfigureSequoiaConnection, MakeWeak(this)));
    }

    void MaybeReconfigureSequoiaConnection(const std::string& updatedClusterName)
    {
        // Sequoia transaction uses cell directory in 2 different places:
        // 1) Ground client uses cell directory associated with Ground cluster
        //    connection to send rows to tablet cells;
        // 2) transaction manager takes Ground cluster connection from (local
        //    connection's) cluster directory and uses cell directory associated
        //    with it to send transaction abort to tablet cells.
        // (1) uses mount cache which is responsible for populating cell
        // directory. In contrast, (2) just tries to find tablet cell channel
        // and does nothing if there is no such channel. (2) usually can find
        // the channel because (2) happens strictly after (1). So current
        // behavior heavily relies on the fact that (1) and (2) use the same cell
        // directory. Since ground client caches remote connection on creation
        // it has to be manually reconfigured on cluster directory change.
        // Otherwise, (1) and (2) end up using different cell directories, which
        // leads to failures of sending of transaction abort requests to tablet
        // cells.

        if (auto sequoiaConnectionConfig = Config_.Acquire()->SequoiaConnection) {
            if (sequoiaConnectionConfig->GroundClusterName == updatedClusterName) {
                SequoiaConnection_->Reconfigure(sequoiaConnectionConfig);
            }
        }
    }
};

TConnectionOptions::TConnectionOptions(IInvokerPtr invoker)
{
    ConnectionInvoker = std::move(invoker);
}

IConnectionPtr CreateConnection(
    TConnectionStaticConfigPtr staticConfig,
    TConnectionDynamicConfigPtr dynamicConfig,
    TConnectionOptions options,
    TWeakPtr<NHiveClient::TClusterDirectory> clusterDirectoryOverride,
    INodeMemoryTrackerPtr memoryTracker)
{
    NTracing::TNullTraceContextGuard nullTraceContext;

    if (!staticConfig->PrimaryMaster) {
        THROW_ERROR_EXCEPTION("Missing \"primary_master\" parameter in connection configuration");
    }
    auto connection = New<TConnection>(
        std::move(staticConfig),
        std::move(dynamicConfig),
        std::move(options),
        std::move(memoryTracker),
        std::move(clusterDirectoryOverride));

    connection->Initialize();
    return connection;
}

IConnectionPtr CreateConnection(
    TConnectionCompoundConfigPtr compoundConfig,
    TConnectionOptions options,
    TWeakPtr<NHiveClient::TClusterDirectory> clusterDirectoryOverride,
    INodeMemoryTrackerPtr memoryTracker)
{
    return CreateConnection(
        compoundConfig->Static,
        compoundConfig->Dynamic,
        std::move(options),
        std::move(clusterDirectoryOverride),
        std::move(memoryTracker));
}

////////////////////////////////////////////////////////////////////////////////

TStickyGroupSizeCache::TKey::operator size_t() const
{
    size_t result = 0;
    HashCombine(result, Key);
    for (const auto& part : Message) {
        HashCombine(result, GetChecksum(part));
    }
    return result;
}

bool TStickyGroupSizeCache::TKey::operator==(const TKey& other) const
{
    return
        Key == other.Key &&
        TSharedRefArray::AreBitwiseEqual(Message, other.Message);
}

////////////////////////////////////////////////////////////////////////////////

TStickyGroupSizeCache::TStickyGroupSizeCache(
    TDuration expirationTimeout,
    IInvokerPtr invoker)
    : Underlying_(New<TUnderlying>(
        expirationTimeout,
        invoker))
{ }

std::optional<int> TStickyGroupSizeCache::UpdateAdvisedStickyGroupSize(const TKey& key, int stickyGroupSize)
{
    return Underlying_->Put(key, stickyGroupSize).value_or(std::nullopt);
}

std::optional<int> TStickyGroupSizeCache::GetAdvisedStickyGroupSize(const TKey& key)
{
    return Underlying_->Find(key).value_or(std::nullopt);
}

////////////////////////////////////////////////////////////////////////////////

IConnectionPtr FindRemoteConnection(
    const IConnectionPtr& connection,
    const std::string& clusterName)
{
    return connection->GetClusterDirectory()->FindConnection(clusterName);
}

IConnectionPtr FindRemoteConnection(
    const IConnectionPtr& connection,
    const std::optional<std::string>& clusterName)
{
    if (clusterName) {
        if (auto remoteConnection = connection->GetClusterDirectory()->FindConnection(*clusterName)) {
            return remoteConnection;
        }
    }
    return connection;
}

TFuture<IConnectionPtr> InsistentGetRemoteConnection(
    IConnectionPtr connection,
    std::string clusterName,
    EInsistentGetRemoteConnectionMode mode)
{
    // Fast path.
    if (auto remoteConnection = connection->GetClusterDirectory()->FindConnection(clusterName)) {
        return MakeFuture(remoteConnection);
    }

    // Slow path.
    TFuture<void> waitDone = [&] {
        switch (mode)  {
            case EInsistentGetRemoteConnectionMode::Sync:
                return connection->GetClusterDirectorySynchronizer()->TrySync(/*force*/ true)
                    .Apply(BIND_NO_PROPAGATE([clusterName] (const TErrorOr<TClusterDirectoryUpdateResult>& result) {
                        if (!result.IsOK()) {
                            return TError(result);
                        }
                        const auto& clusterToErrorMapping = result.Value().ClusterToErrorMapping;
                        auto it = clusterToErrorMapping.find(clusterName);
                        if (it != clusterToErrorMapping.end() && !it->second.IsOK()) {
                            return it->second;
                        }
                        return TError();
                    }));
            case EInsistentGetRemoteConnectionMode::WaitFirstSuccessfulSync:
                return connection->GetClusterDirectorySynchronizer()->GetFirstSuccessfulClusterSyncFuture(clusterName);
        }

        auto Logger = ApiLogger();
        TError error = TError("Unknown insistent get remote connection mode %v", mode);
        YT_TLOG_ALERT("Unknown insistent get remote connection mode")
            .With("Mode", mode);
        return MakeFuture(error);
    }();

    return waitDone.Apply(BIND([
            weakConnection = MakeWeak(connection),
            clusterName = std::move(clusterName)
        ] {
            auto connection = weakConnection.Lock();
            if (!connection) {
                THROW_ERROR_EXCEPTION("Connection has been destroyed while resolving remote cluster %Qv",
                    clusterName);
            }
            return connection->GetClusterDirectory()->GetConnectionOrThrow(clusterName);
        }));
}

TFuture<std::vector<IConnectionPtr>> InsistentGetMultipleRemoteConnections(
    NApi::NNative::IConnectionPtr connection,
    std::vector<std::string> clusterNames,
    EInsistentGetRemoteConnectionMode mode)
{
    std::vector<IConnectionPtr> result(clusterNames.size());
    std::vector<std::pair<i64, std::string>> missingConnections;

    // Fast path.
    {
        for (const auto& [index, clusterName] : Enumerate(clusterNames)) {
            if (auto remoteConnection = connection->GetClusterDirectory()->FindConnection(clusterName)) {
                result[index] = remoteConnection;
            } else {
                missingConnections.emplace_back(index, clusterName);
            }
        }
        if (missingConnections.empty()) {
            return MakeFuture(result);
        }
    }

    // Slow path.
    TFuture<void> waitDone = [&] {
        switch (mode)  {
            case EInsistentGetRemoteConnectionMode::Sync: {
                return connection->GetClusterDirectorySynchronizer()->TrySync(/*force*/ true)
                    .Apply(BIND_NO_PROPAGATE([clusterNames] (const TErrorOr<TClusterDirectoryUpdateResult>& result) {
                        if (!result.IsOK()) {
                            return TError(result);
                        }
                        std::vector<TError> errors;
                        const auto& clusterToErrorMapping = result.Value().ClusterToErrorMapping;
                        for (const auto& clusterName : clusterNames) {
                            auto it = clusterToErrorMapping.find(clusterName);
                            if (it != clusterToErrorMapping.end() && !it->second.IsOK()) {
                                errors.push_back(it->second);
                            }
                        }

                        if (errors.empty()) {
                            return TError();
                        }

                        return TError("Failed to get remote connections for some clusters")
                            .With(std::move(errors));
                    }));
            }
            case EInsistentGetRemoteConnectionMode::WaitFirstSuccessfulSync: {
                std::vector<TFuture<void>> futures;
                for (const auto& clusterName : clusterNames) {
                    futures.push_back(connection->GetClusterDirectorySynchronizer()->GetFirstSuccessfulClusterSyncFuture(clusterName));
                }
                return AllSucceeded(std::move(futures));
            }
        }

        auto Logger = ApiLogger();
        TError error = TError("Unknown insistent get remote connection mode %v", mode);
        YT_TLOG_ALERT("Unknown insistent get remote connection mode")
            .With("Mode", mode);
        return MakeFuture(error);
    }();

    return waitDone.Apply(BIND([
            connection = std::move(connection),
            clusterNames = std::move(clusterNames),
            result = std::move(result),
            missingConnections = std::move(missingConnections)
        ] () mutable {
            for (const auto& [index, clusterName] : missingConnections) {
                YT_VERIFY(!result[index]);
                result[index] = connection->GetClusterDirectory()->GetConnectionOrThrow(clusterName);
            }

            return std::move(result);
        }));
}

IConnectionPtr FindRemoteConnection(
    const IConnectionPtr& connection,
    TCellTag cellTag)
{
    if (cellTag == connection->GetPrimaryMasterCellTag()) {
        return connection;
    }

    const auto& secondaryCellTags = connection->GetSecondaryMasterCellTags();
    if (std::find(secondaryCellTags.begin(), secondaryCellTags.end(), cellTag) != secondaryCellTags.end()) {
        return connection;
    }

    return connection->GetClusterDirectory()->FindConnection(cellTag);
}

IConnectionPtr GetRemoteConnectionOrThrow(
    const IConnectionPtr& connection,
    TCellTag cellTag)
{
    auto remoteConnection = FindRemoteConnection(connection, cellTag);
    if (!remoteConnection) {
        THROW_ERROR_EXCEPTION("Cannot find cluster with cell tag %v", cellTag);
    }
    return remoteConnection;
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NApi::NNative
