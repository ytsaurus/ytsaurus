#include "bootstrap.h"

#include "alien_cluster_client_cache.h"
#include "backing_store_cleaner.h"
#include "chunk_replica_cache_pinger.h"
#include "compaction_hint_fetching.h"
#include "compression_dictionary_builder.h"
#include "compression_dictionary_manager.h"
#include "distributed_throttler_manager.h"
#include "error_manager.h"
#include "global_stores_update_throttler.h"
#include "hedging_manager_registry.h"
#include "hint_manager.h"
#include "hunk_chunk_sweeper.h"
#include "in_memory_manager.h"
#include "in_memory_service.h"
#include "lsm_interop.h"
#include "master_connector.h"
#include "medium_throttler_manager.h"
#include "overload_reporter.h"
#include "partition_balancer.h"
#include "row_cache.h"
#include "row_cache_controller.h"
#include "serialize.h"
#include "slot_manager.h"
#include "statistics_reporter.h"
#include "store_compactor.h"
#include "store_flusher.h"
#include "store_rotator.h"
#include "store_trimmer.h"
#include "structured_logger.h"
#include "table_config_manager.h"
#include "tablet.h"
#include "tablet_cell_service.h"
#include "tablet_manager.h"
#include "tablet_slot.h"
#include "tablet_snapshot_store.h"

#include <yt/yt/server/node/cellar_node/bootstrap.h>
#include <yt/yt/server/node/cellar_node/bundle_dynamic_config_manager.h>
#include <yt/yt/server/node/cellar_node/config.h>

#include <yt/yt/server/node/cluster_node/bootstrap.h>
#include <yt/yt/server/node/cluster_node/config.h>
#include <yt/yt/server/node/cluster_node/dynamic_config_manager.h>

#include <yt/yt/server/node/data_node/bootstrap.h>

#include <yt/yt/server/node/query_agent/config.h>
#include <yt/yt/server/node/query_agent/query_service.h>

#include <yt/yt/server/lib/cellar_agent/cellar.h>
#include <yt/yt/server/lib/cellar_agent/cellar_manager.h>
#include <yt/yt/server/lib/cellar_agent/occupant.h>

#include <yt/yt/server/lib/tablet_node/performance_counters.h>

#include <yt/yt/ytlib/api/native/client_cache.h>
#include <yt/yt/ytlib/api/native/pool_weight_provider.h>

#include <yt/yt/ytlib/chaos_client/config.h>
#include <yt/yt/ytlib/chaos_client/replication_card_updates_batcher.h>

#include <yt/yt/ytlib/chunk_client/dispatcher.h>

#include <yt/yt/ytlib/misc/memory_usage_tracker.h>

#include <yt/yt/library/query/engine_api/column_evaluator.h>

#include <yt/yt/library/disk_manager/hotswap_manager.h>

#include <yt/yt/core/bus/tcp/dispatcher.h>

#include <yt/yt/core/ytree/virtual.h>
#include <yt/yt/core/ytree/ypath_service.h>

#include <yt/yt/core/concurrency/periodic_executor.h>
#include <yt/yt/core/concurrency/fair_share_thread_pool.h>
#include <yt/yt/core/concurrency/two_level_fair_share_thread_pool.h>
#include <yt/yt/core/concurrency/poller.h>

#include <yt/yt/core/misc/async_expiring_cache.h>

#include <yt/yt/core/net/address.h>

#include <yt/yt/core/profiling/timing.h>

#include <yt/yt/core/rpc/dispatcher.h>
#include <yt/yt/core/rpc/overload_controller.h>

namespace NYT::NTabletNode {

using namespace NApi::NNative;
using namespace NCellarAgent;
using namespace NCellarClient;
using namespace NCellarNode;
using namespace NChaosClient;
using namespace NClusterNode;
using namespace NConcurrency;
using namespace NDataNode;
using namespace NQueryClient;
using namespace NSecurityServer;
using namespace NTransactionSupervisor;
using namespace NTabletNode;
using namespace NYTree;
using namespace NYson;

////////////////////////////////////////////////////////////////////////////////

constinit const auto Logger = TabletNodeLogger;

static const std::string BusXferThreadPoolName = "BusXfer";
static const std::string CompressionThreadPoolName = "Compression";
static const std::string LookupThreadPoolName = "TabletLookup";
static const std::string QueryThreadPoolName = "Query";
static const std::string PullRowsThreadPoolName = "PullRows";

////////////////////////////////////////////////////////////////////////////////

class TBootstrap
    : public IBootstrap
    , public TBootstrapBase
{
public:
    DEFINE_SIGNAL_OVERRIDE(
        void(
            const TTabletNodeDynamicConfigPtr& oldConfig,
            const TTabletNodeDynamicConfigPtr& newConfig),
        TabletNodeConfigChanged);

public:
    explicit TBootstrap(NClusterNode::IBootstrap* bootstrap)
        : TBootstrapBase(bootstrap)
        , ClusterNodeBootstrap_(bootstrap)
    { }

    void Initialize() override
    {
        YT_TLOG_INFO("Initializing tablet node");

        // Cycles are fine for bootstrap.
        GetDynamicConfigManager()
            ->SubscribeBeforeConfigChanged(BIND_NO_PROPAGATE(&TBootstrap::OnDynamicConfigChanged, MakeStrong(this)));
        GetBundleDynamicConfigManager()
            ->SubscribeBeforeConfigChanged(BIND_NO_PROPAGATE(&TBootstrap::OnBundleDynamicConfigChanged, MakeStrong(this)));

        OverloadController_ = NRpc::CreateOverloadController(
            New<NRpc::TOverloadControllerConfig>(),
            TabletNodeProfiler().WithPrefix("/overload_controller"));

        MasterConnector_ = CreateMasterConnector(this);

        TabletSnapshotStore_ = CreateTabletSnapshotStore(GetConfig()->TabletNode, this);

        SlotManager_ = CreateSlotManager(this);

        InMemoryManager_ = CreateInMemoryManager(this);
        GetRpcServer()->RegisterService(CreateInMemoryService(this));

        StructuredLogger_ = CreateStructuredLogger(this);

        HintManager_ = CreateHintManager(this);

        HedgingManagerRegistry_ = CreateHedgingManagerRegistry(
            NChunkClient::TDispatcher::Get()->GetReaderInvoker());

        TableDynamicConfigManager_ = New<TTableDynamicConfigManager>(this);

        QueryPoolWeightProvider_ = CreateCachingCypressPoolWeightProvider(
            GetConfig()->QueryAgent->PoolWeightCache,
            GetClient(),
            GetControlInvoker(),
            Logger());

        QueryThreadPool_ = CreateTwoLevelFairShareThreadPool(
            GetConfig()->QueryAgent->QueryThreadPoolSize,
            QueryThreadPoolName,
            {
                .PoolWeightProvider = QueryPoolWeightProvider_,
            });

        PullRowsThreadPool_ = CreateFairShareThreadPool(
            GetConfig()->QueryAgent->PullRowsThreadPoolSize,
            PullRowsThreadPoolName);

        TableReplicatorThreadPool_ = CreateThreadPool(
            GetConfig()->TabletNode->TabletManager->ReplicatorThreadPoolSize,
            "Replicator");
        TabletLookupThreadPool_ = CreateThreadPool(
            GetConfig()->QueryAgent->LookupThreadPoolSize,
            LookupThreadPoolName);
        TabletFetchThreadPool_ = CreateThreadPool(
            GetConfig()->QueryAgent->FetchThreadPoolSize,
            "TabletFetch");
        TableRowFetchThreadPool_ = CreateThreadPool(
            GetConfig()->QueryAgent->TableRowFetchThreadPoolSize,
            "TableRowFetch");

        TabletStatisticsActionQueue_ = New<TActionQueue>("TabletStatistics");

        if (GetConfig()->EnableFairThrottler) {
            for (auto kind : {
                ETabletNodeThrottlerKind::StoreCompactionAndPartitioningIn,
                ETabletNodeThrottlerKind::ReplicationIn,
                ETabletNodeThrottlerKind::StaticStorePreloadIn,
                ETabletNodeThrottlerKind::UserBackendIn,
            }) {
                Throttlers_[kind] = ClusterNodeBootstrap_->CreateInThrottler(FormatEnum(kind));
            }

            for (auto kind : {
                ETabletNodeThrottlerKind::StoreCompactionAndPartitioningOut,
                ETabletNodeThrottlerKind::StoreFlushOut,
                ETabletNodeThrottlerKind::ReplicationOut,
                ETabletNodeThrottlerKind::DynamicStoreReadOut,
                ETabletNodeThrottlerKind::UserBackendOut,
            }) {
                Throttlers_[kind] = ClusterNodeBootstrap_->CreateOutThrottler(FormatEnum(kind));
            }
        } else {
            for (auto kind : TEnumTraits<ETabletNodeThrottlerKind>::GetDomainValues()) {
                auto throttlerConfig = GetConfig()->TabletNode->Throttlers[kind];
                throttlerConfig = ClusterNodeBootstrap_->PatchRelativeNetworkThrottlerConfig(throttlerConfig);
                LegacyRawThrottlers_[kind] = CreateNamedReconfigurableThroughputThrottler(
                    std::move(throttlerConfig),
                    ToString(kind),
                    TabletNodeLogger(),
                    TabletNodeProfiler().WithPrefix("/throttlers"));
            }

            static const THashSet<ETabletNodeThrottlerKind> InCombinedTabletNodeThrottlerKinds = {
                ETabletNodeThrottlerKind::StoreCompactionAndPartitioningIn,
                ETabletNodeThrottlerKind::ReplicationIn,
                ETabletNodeThrottlerKind::StaticStorePreloadIn,
            };

            static const THashSet<ETabletNodeThrottlerKind> OutCombinedTabletNodeThrottlerKinds = {
                ETabletNodeThrottlerKind::StoreCompactionAndPartitioningOut,
                ETabletNodeThrottlerKind::StoreFlushOut,
                ETabletNodeThrottlerKind::ReplicationOut,
                ETabletNodeThrottlerKind::DynamicStoreReadOut,
                ETabletNodeThrottlerKind::UserBackendOut,
            };

            static const THashSet<ETabletNodeThrottlerKind> InStealingTabletNodeThrottlerKinds = {
                ETabletNodeThrottlerKind::UserBackendIn,
            };

            for (auto kind : TEnumTraits<ETabletNodeThrottlerKind>::GetDomainValues()) {
                auto throttler = IThroughputThrottlerPtr(LegacyRawThrottlers_[kind]);
                if (InCombinedTabletNodeThrottlerKinds.contains(kind)) {
                    throttler = CreateCombinedThrottler({GetDefaultInThrottler(), throttler});
                }
                if (OutCombinedTabletNodeThrottlerKinds.contains(kind)) {
                    throttler = CreateCombinedThrottler({GetDefaultOutThrottler(), throttler});
                }
                if (InStealingTabletNodeThrottlerKinds.contains(kind)) {
                    throttler = CreateStealingThrottler(throttler, GetDefaultInThrottler());
                }
                Throttlers_[kind] = throttler;
            }
        }

        CompactionHintFetchThrottlers_ = New<TCompactionHintFetchThrottlers>(
            GetTabletNodeDynamicConfig()->StoreCompactor->CompactionHintFetchers);

        GlobalStoresUpdateThrottler_ = New<TGlobalStoresUpdateThrottler>(
            GetTabletNodeDynamicConfig()->GlobalStoresUpdateThrottler,
            GetConnection(),
            TabletNodeProfiler().WithPrefix("/global_stores_update_throttler"));

        auto selfAddress = NNet::BuildServiceAddress(GetLocalHostName(), GetConfig()->RpcPort);
        DistributedThrottlerManager_ = CreateDistributedThrottlerManager(
            this,
            NDiscoveryClient::TMemberId(selfAddress));
        MediumThrottlerManagerFactory_ = CreateMediumThrottlerManagerFactory(
            GetBundleDynamicConfigManager(),
            DistributedThrottlerManager_);

        ColumnEvaluatorCache_ = NQueryClient::CreateColumnEvaluatorCache(GetConfig()->TabletNode->ColumnEvaluatorCache);

        RowComparerProvider_ = NQueryClient::CreateRowComparerProvider(GetConfig()->TabletNode->ColumnEvaluatorCache->CGCache);

        StatisticsReporter_ = CreateStatisticsReporter(this);
        OverloadReporter_ = CreateOverloadReporter(this);
        StoreCompactor_ = CreateStoreCompactor(this);
        StoreFlusher_ = CreateStoreFlusher(this);
        StoreRotator_ = CreateStoreRotator(this);
        StoreTrimmer_ = CreateStoreTrimmer(this);
        HunkChunkSweeper_ = CreateHunkChunkSweeper(this);
        PartitionBalancer_ = CreatePartitionBalancer(this);
        BackingStoreCleaner_ = CreateBackingStoreCleaner(this);
        LsmInterop_ = CreateLsmInterop(this, StoreCompactor_, PartitionBalancer_, StoreRotator_);
        ChunkReplicaCachePinger_ = CreateChunkReplicaCachePinger(this);
        CompressionDictionaryBuilder_ = CreateCompressionDictionaryBuilder(this);
        ErrorManager_ = CreateErrorManager(this);
        RowCacheController_ = New<TRowCacheController>(
            New<TRowCacheControllerDynamicConfig>(),
            this);
        CompressionDictionaryManager_ = CreateCompressionDictionaryManager(
            GetConfig()->TabletNode->CompressionDictionaryCache,
            this);

        ReplicatorClientCache_ = CreateAlienClusterClientCache(
            GetConnection(),
            NApi::NNative::TClientOptions::FromUser(NSecurityClient::ReplicatorUserName),
            GetConfig()->TabletNode->AlienClusterClientCacheEvictionPeriod);
        ReplicationCardUpdatesBatcher_ = CreateClientReplicationCardUpdatesBatcher(
            GetConfig()->TabletNode->ChaosReplicationCardUpdatesBatcher,
            GetConnection(),
            Logger());
        if (ReplicationCardUpdatesBatcher_) {
            ReplicationCardUpdatesBatcher_->Start();
        }
        ClientCache_ = New<TClientCache>(
            GetConfig()->TabletNode->ClientCache,
            GetConnection());

        InitializeOverloadController();

        GetRpcServer()->RegisterService(CreateQueryService(GetConfig()->QueryAgent, this));
        GetRpcServer()->RegisterService(CreateTabletCellService(this));

        SlotManager_->Initialize();
        MasterConnector_->Initialize();

        if (auto hotswapManager = ClusterNodeBootstrap_->TryGetHotswapManager()) {
            SubscribePopulateAlerts(BIND_NO_PROPAGATE(&NDiskManager::IHotswapManager::PopulateAlerts, hotswapManager));
        }

        if (!GetConfig()->TabletNode->AllowReignChange) {
            YT_TLOG_DEBUG("Tablet cell reign change is forbidden by config");
            SetReignChangeAllowed(false);
        }
    }

    void InitializeOverloadController()
    {
        OverloadController_->TrackInvoker(BusXferThreadPoolName, NBus::NTcp::TDispatcher::Get()->GetXferPoller()->GetInvoker());
        OverloadController_->TrackInvoker(CompressionThreadPoolName, NRpc::TDispatcher::Get()->GetCompressionPoolInvoker());
        OverloadController_->TrackInvoker(LookupThreadPoolName, TabletLookupThreadPool_->GetInvoker());
        OverloadController_->TrackFSHThreadPool(QueryThreadPoolName, QueryThreadPool_);
    }

    void Run() override
    {
        SetNodeByYPath(
            GetOrchidRoot(),
            "/performance_counter_names",
            BuildYsonNodeFluently()
                .BeginAttributes()
                    .Item("opaque").Value(true)
                .EndAttributes()
                .BeginList()
                    #define XX(name, Name) .Item().Value(#name)
                    ITERATE_TABLET_PERFORMANCE_COUNTERS(XX)
                    ITERATE_NODE_TABLET_PERFORMANCE_COUNTERS(XX)
                    #undef XX
                .EndList());

        SetNodeByYPath(
            GetOrchidRoot(),
            "/tablet_cells",
            CreateVirtualNode(GetCellarManager()->GetCellar(ECellarType::Tablet)->GetOrchidService()));
        SetNodeByYPath(
            GetOrchidRoot(),
            "/store_compactor",
            CreateVirtualNode(StoreCompactor_->GetOrchidService()));
        SetNodeByYPath(
            GetOrchidRoot(),
            "/store_flusher",
            CreateVirtualNode(StoreFlusher_->GetOrchidService()));
        SetNodeByYPath(
            GetOrchidRoot(),
            "/tablet_slot_manager",
            CreateVirtualNode(SlotManager_->GetOrchidService()));
        SetNodeByYPath(
            GetOrchidRoot(),
            "/tablet_snapshot_store",
            CreateVirtualNode(TabletSnapshotStore_->GetOrchidService()));
        SetNodeByYPath(
            GetOrchidRoot(),
            "/tablet_node_thread_pools",
            CreateVirtualNode(CreateThreadPoolsOrchidService()));
        SetNodeByYPath(
            GetOrchidRoot(),
            "/replication_hint_manager",
            CreateVirtualNode(HintManager_->GetOrchidService()));
        SetNodeByYPath(
            GetOrchidRoot(),
            "/tablet_reign",
            ConvertTo<INodePtr>(GetCurrentReign()));
        if (auto hotswapManager = ClusterNodeBootstrap_->TryGetHotswapManager()) {
            SetNodeByYPath(
                GetOrchidRoot(),
                "/disk_monitoring",
                CreateVirtualNode(hotswapManager->GetOrchidService()));
        }

        StoreFlusher_->Start();
        StoreTrimmer_->Start();
        HunkChunkSweeper_->Start();
        StatisticsReporter_->Start();
        OverloadReporter_->Start();
        BackingStoreCleaner_->Start();
        LsmInterop_->Start();
        ChunkReplicaCachePinger_->Start();
        HintManager_->Start();
        TableDynamicConfigManager_->Start();
        SlotManager_->Start();
        CompressionDictionaryBuilder_->Start();
        OverloadController_->Start();
        ErrorManager_->Start();
        RowCacheController_->Start();
    }

    NYTree::IYPathServicePtr CreateThreadPoolsOrchidService()
    {
        YT_ASSERT_THREAD_AFFINITY_ANY();

        return IYPathService::FromProducer(BIND(&TBootstrap::BuildThreadPoolsOrchid, MakeStrong(this)))
            ->Via(GetControlInvoker());
    }

    void BuildThreadPoolsOrchid(IYsonConsumer* consumer)
    {
        YT_ASSERT_INVOKER_AFFINITY(GetControlInvoker());

        BuildYsonFluently(consumer)
            .BeginMap()
                .Item("table_replicator_thread_pool_size").Value(TableReplicatorThreadPool_->GetThreadCount())
                .Item("tablet_lookup_thread_pool_size").Value(TabletLookupThreadPool_->GetThreadCount())
                .Item("tablet_fetch_thread_pool_size").Value(TabletFetchThreadPool_->GetThreadCount())
                .Item("table_row_fetch_thread_pool_size").Value(TableRowFetchThreadPool_->GetThreadCount())
                .Item("query_thread_pool_size").Value(QueryThreadPool_->GetThreadCount())
            .EndMap();
    }

    const ITabletSnapshotStorePtr& GetTabletSnapshotStore() const override
    {
        return TabletSnapshotStore_;
    }

    const IInMemoryManagerPtr& GetInMemoryManager() const override
    {
        return InMemoryManager_;
    }

    const IResourceLimitsManagerPtr& GetResourceLimitsManager() const override
    {
        return GetCellarNodeBootstrap()->GetResourceLimitsManager();
    }

    const IStructuredLoggerPtr& GetStructuredLogger() const override
    {
        return StructuredLogger_;
    }

    const IHintManagerPtr& GetHintManager() const override
    {
        return HintManager_;
    }

    const IHedgingManagerRegistryPtr& GetHedgingManagerRegistry() const override
    {
        return HedgingManagerRegistry_;
    }

    const TTableDynamicConfigManagerPtr& GetTableDynamicConfigManager() const override
    {
        return TableDynamicConfigManager_;
    }

    const IErrorManagerPtr& GetErrorManager() const override
    {
        return ErrorManager_;
    }

    const ISlotManagerPtr& GetSlotManager() const override
    {
        return SlotManager_;
    }

    const ICellarManagerPtr& GetCellarManager() const override
    {
        return GetCellarNodeBootstrap()->GetCellarManager();
    }

    const ITransactionLeaseTrackerThreadPoolPtr& GetTransactionLeaseTrackerThreadPool() const override
    {
        return GetCellarNodeBootstrap()->GetTransactionLeaseTrackerThreadPool();
    }

    const IInvokerPtr& GetTableReplicatorPoolInvoker() const override
    {
        return TableReplicatorThreadPool_->GetInvoker();
    }

    const IInvokerPtr& GetTabletLookupPoolInvoker() const override
    {
        return TabletLookupThreadPool_->GetInvoker();
    }

    const IInvokerPtr& GetTabletFetchPoolInvoker() const override
    {
        return TabletFetchThreadPool_->GetInvoker();
    }

    const IInvokerPtr& GetTableRowFetchPoolInvoker() const override
    {
        return TableRowFetchThreadPool_->GetInvoker();
    }

    const IInvokerPtr& GetTabletStatisticsInvoker() const override
    {
        return TabletStatisticsActionQueue_->GetInvoker();
    }

    IInvokerPtr GetQueryPoolInvoker(
        const std::string& poolName,
        const TFairShareThreadPoolTag& tag) const override
    {
        return QueryThreadPool_->GetInvoker(poolName, tag);
    }

    IInvokerPtr GetPullRowsInvoker(const NConcurrency::TFairShareThreadPoolTag& tag) const override
    {
        return PullRowsThreadPool_->GetInvoker(tag);
    }

    const IThroughputThrottlerPtr& GetThrottler(NTabletNode::ETabletNodeThrottlerKind kind) const override
    {
        return Throttlers_[kind];
    }

    const IThroughputThrottlerPtr& GetInThrottler(EWorkloadCategory category) const override
    {
        static const THashMap<EWorkloadCategory, ETabletNodeThrottlerKind> WorkloadCategoryToThrottlerKind = {
            {EWorkloadCategory::SystemTabletCompaction,      ETabletNodeThrottlerKind::StoreCompactionAndPartitioningIn},
            {EWorkloadCategory::SystemTabletPartitioning,    ETabletNodeThrottlerKind::StoreCompactionAndPartitioningIn},
            {EWorkloadCategory::SystemTabletPreload,         ETabletNodeThrottlerKind::StaticStorePreloadIn},
            // NB: |UserBatch| is intentionally not accounted in |UserBackendIn|.
            {EWorkloadCategory::UserInteractive,             ETabletNodeThrottlerKind::UserBackendIn},
            {EWorkloadCategory::UserRealtime,                ETabletNodeThrottlerKind::UserBackendIn},
        };
        auto it = WorkloadCategoryToThrottlerKind.find(category);
        return it == WorkloadCategoryToThrottlerKind.end()
            ? GetDefaultInThrottler()
            : Throttlers_[it->second];
    }

    const IThroughputThrottlerPtr& GetOutThrottler(EWorkloadCategory category) const override
    {
        static const THashMap<EWorkloadCategory, ETabletNodeThrottlerKind> WorkloadCategoryToThrottlerKind = {
            {EWorkloadCategory::SystemTabletCompaction,      ETabletNodeThrottlerKind::StoreCompactionAndPartitioningOut},
            {EWorkloadCategory::SystemTabletPartitioning,    ETabletNodeThrottlerKind::StoreCompactionAndPartitioningOut},
            {EWorkloadCategory::SystemTabletStoreFlush,      ETabletNodeThrottlerKind::StoreFlushOut},
            {EWorkloadCategory::SystemTabletReplication,     ETabletNodeThrottlerKind::ReplicationOut},
            {EWorkloadCategory::UserDynamicStoreRead,        ETabletNodeThrottlerKind::DynamicStoreReadOut},
            {EWorkloadCategory::UserInteractive,             ETabletNodeThrottlerKind::UserBackendOut},
        };
        auto it = WorkloadCategoryToThrottlerKind.find(category);
        return it == WorkloadCategoryToThrottlerKind.end()
            ? GetDefaultOutThrottler()
            : Throttlers_[it->second];
    }

    const TCompactionHintFetchThrottlersPtr& GetCompactionHintFetchThrottlers() const override
    {
        return CompactionHintFetchThrottlers_;
    }

    const TGlobalStoresUpdateThrottlerPtr& GetGlobalStoresUpdateThrottler() const override
    {
        return GlobalStoresUpdateThrottler_;
    }

    const IDistributedThrottlerManagerPtr& GetDistributedThrottlerManager() const override
    {
        return DistributedThrottlerManager_;
    }

    IMediumThrottlerManagerFactoryPtr& GetMediumThrottlerManagerFactory() override
    {
        return MediumThrottlerManagerFactory_;
    }

    const IColumnEvaluatorCachePtr& GetColumnEvaluatorCache() const override
    {
        return ColumnEvaluatorCache_;
    }

    const NQueryClient::IRowComparerProviderPtr& GetRowComparerProvider() const override
    {
        return RowComparerProvider_;
    }

    const IMasterConnectorPtr& GetMasterConnector() const override
    {
        return MasterConnector_;
    }

    const NCellarNode::IMasterConnectorPtr& GetCellarNodeMasterConnector() const override
    {
        return GetCellarNodeBootstrap()->GetMasterConnector();
    }

    const TTabletNodeConfigPtr& GetTabletNodeConfig() const override
    {
        return GetConfig()->TabletNode;
    }

    TTabletNodeDynamicConfigPtr GetTabletNodeDynamicConfig() const override
    {
        return GetDynamicConfigManager()->GetConfig()->TabletNode;
    }

    const IChunkRegistryPtr& GetChunkRegistry() const override
    {
        if (ClusterNodeBootstrap_->IsDataNode()) {
            return ClusterNodeBootstrap_
                ->GetDataNodeBootstrap()
                ->GetChunkRegistry();
        } else {
            const static IChunkRegistryPtr NullChunkRegistry;
            return NullChunkRegistry;
        }
    }

    const TRowCacheControllerPtr& GetRowCacheController() const override
    {
        return RowCacheController_;
    }

    const ICompressionDictionaryManagerPtr& GetCompressionDictionaryManager() const override
    {
        return CompressionDictionaryManager_;
    }

    const IAlienClusterClientCachePtr& GetReplicatorClientCache() const override
    {
        return ReplicatorClientCache_;
    }

    const IReplicationCardUpdatesBatcherPtr& GetReplicationCardUpdatesBatcher() const override
    {
        return ReplicationCardUpdatesBatcher_;
    }

    const NApi::NNative::TClientCachePtr& GetClientCache() const override
    {
        return ClientCache_;
    }

private:
    NClusterNode::IBootstrap* const ClusterNodeBootstrap_;

    IMasterConnectorPtr MasterConnector_;

    ITabletSnapshotStorePtr TabletSnapshotStore_;
    IInMemoryManagerPtr InMemoryManager_;
    IStructuredLoggerPtr StructuredLogger_;
    IHintManagerPtr HintManager_;
    IHedgingManagerRegistryPtr HedgingManagerRegistry_;
    TTableDynamicConfigManagerPtr TableDynamicConfigManager_;
    ISlotManagerPtr SlotManager_;

    IThreadPoolPtr TableReplicatorThreadPool_;
    IThreadPoolPtr TabletLookupThreadPool_;
    IThreadPoolPtr TabletFetchThreadPool_;
    IThreadPoolPtr TableRowFetchThreadPool_;

    TActionQueuePtr TabletStatisticsActionQueue_;

    NApi::NNative::ICypressPoolWeightProviderPtr QueryPoolWeightProvider_;
    ITwoLevelFairShareThreadPoolPtr QueryThreadPool_;
    IFairShareThreadPoolPtr PullRowsThreadPool_;

    TEnumIndexedArray<ETabletNodeThrottlerKind, IReconfigurableThroughputThrottlerPtr> LegacyRawThrottlers_;
    TEnumIndexedArray<ETabletNodeThrottlerKind, IThroughputThrottlerPtr> Throttlers_;
    TCompactionHintFetchThrottlersPtr CompactionHintFetchThrottlers_;
    TGlobalStoresUpdateThrottlerPtr GlobalStoresUpdateThrottler_;
    IDistributedThrottlerManagerPtr DistributedThrottlerManager_;
    IMediumThrottlerManagerFactoryPtr MediumThrottlerManagerFactory_;

    NQueryClient::IColumnEvaluatorCachePtr ColumnEvaluatorCache_;
    NQueryClient::IRowComparerProviderPtr RowComparerProvider_;

    IStoreCompactorPtr StoreCompactor_;
    IStoreFlusherPtr StoreFlusher_;
    IStoreRotatorPtr StoreRotator_;
    IStoreTrimmerPtr StoreTrimmer_;
    IHunkChunkSweeperPtr HunkChunkSweeper_;
    IPartitionBalancerPtr PartitionBalancer_;
    IStatisticsReporterPtr StatisticsReporter_;
    IOverloadReporterPtr OverloadReporter_;
    IBackingStoreCleanerPtr BackingStoreCleaner_;
    ILsmInteropPtr LsmInterop_;
    IChunkReplicaCachePingerPtr ChunkReplicaCachePinger_;
    ICompressionDictionaryBuilderPtr CompressionDictionaryBuilder_;
    IErrorManagerPtr ErrorManager_;
    TRowCacheControllerPtr RowCacheController_;
    ICompressionDictionaryManagerPtr CompressionDictionaryManager_;
    NRpc::IOverloadControllerPtr OverloadController_;
    IAlienClusterClientCachePtr ReplicatorClientCache_;
    IReplicationCardUpdatesBatcherPtr ReplicationCardUpdatesBatcher_;
    TClientCachePtr ClientCache_;

    DECLARE_THREAD_AFFINITY_SLOT(ControlThread);

    void OnDynamicConfigChanged(
        const TClusterNodeDynamicConfigPtr& oldConfig,
        const TClusterNodeDynamicConfigPtr& newConfig)
    {
        YT_ASSERT_THREAD_AFFINITY(ControlThread);

        const auto& tabletNodeConfig = newConfig->TabletNode;

        if (!GetConfig()->EnableFairThrottler) {
            for (auto kind : TEnumTraits<NTabletNode::ETabletNodeThrottlerKind>::GetDomainValues()) {
                const auto& initialThrottlerConfig = tabletNodeConfig->Throttlers[kind]
                    ? tabletNodeConfig->Throttlers[kind]
                    : GetConfig()->TabletNode->Throttlers[kind];
                auto throttlerConfig = ClusterNodeBootstrap_->PatchRelativeNetworkThrottlerConfig(initialThrottlerConfig);
                LegacyRawThrottlers_[kind]->Reconfigure(std::move(throttlerConfig));
            }
        }

        CompactionHintFetchThrottlers_->Reconfigure(
            tabletNodeConfig->StoreCompactor->CompactionHintFetchers);

        GlobalStoresUpdateThrottler_->Reconfigure(tabletNodeConfig->GlobalStoresUpdateThrottler);

        TableReplicatorThreadPool_->SetThreadCount(
            tabletNodeConfig->TabletManager->ReplicatorThreadPoolSize.value_or(
                GetConfig()->TabletNode->TabletManager->ReplicatorThreadPoolSize));
        ColumnEvaluatorCache_->Configure(tabletNodeConfig->ColumnEvaluatorCache);

        auto bundleConfig = GetBundleDynamicConfigManager()->GetConfig();
        ReconfigureQueryAgent(bundleConfig, newConfig);

        OverloadController_->Reconfigure(tabletNodeConfig->OverloadController);

        StatisticsReporter_->Reconfigure(tabletNodeConfig);
        OverloadReporter_->Reconfigure(tabletNodeConfig);

        CompressionDictionaryManager_->OnDynamicConfigChanged(tabletNodeConfig->CompressionDictionaryCache);

        ErrorManager_->Reconfigure(tabletNodeConfig);

        RowCacheController_->Reconfigure(tabletNodeConfig->RowCacheController);

        if (ReplicationCardUpdatesBatcher_) {
            ReplicationCardUpdatesBatcher_->Reconfigure(
                GetConfig()->TabletNode->ChaosReplicationCardUpdatesBatcher->ApplyDynamic(
                    tabletNodeConfig->ChaosReplicationCardUpdatesBatcher));
        }

        ClientCache_->Reconfigure(newConfig->TabletNode->ClientCache);

        NTesting::SetCurrentReignOverride(newConfig->TabletNode->Testing.ReignOverride);

        NBus::NTcp::TDispatcher::Get()->GetXferPoller()->SetWorkerPool(
            tabletNodeConfig->UseQueryPoolForBusXfer
                ? QueryThreadPool_
                : nullptr);

        NRpc::TDispatcher::Get()->SetWorkerPool(
            tabletNodeConfig->UseQueryPoolForRpc
                ? QueryThreadPool_
                : nullptr);

        TabletNodeConfigChanged_.Fire(
            oldConfig->TabletNode,
            newConfig->TabletNode);
    }

    void OnBundleDynamicConfigChanged(
        const TBundleDynamicConfigPtr& /*oldConfig*/,
        const TBundleDynamicConfigPtr& newConfig)
    {
        auto nodeConfig = GetDynamicConfigManager()->GetConfig();
        ReconfigureQueryAgent(newConfig, nodeConfig);
    }

    void ReconfigureQueryAgent(
        const TBundleDynamicConfigPtr& bundleConfig,
        const TClusterNodeDynamicConfigPtr& nodeConfig)
    {
        TabletFetchThreadPool_->SetThreadCount(
            nodeConfig->QueryAgent->FetchThreadPoolSize.value_or(GetConfig()->QueryAgent->FetchThreadPoolSize));
        TableRowFetchThreadPool_->SetThreadCount(
            nodeConfig->QueryAgent->TableRowFetchThreadPoolSize.value_or(GetConfig()->QueryAgent->TableRowFetchThreadPoolSize));

        {
            auto fallbackQueryThreadCount = nodeConfig->QueryAgent->QueryThreadPoolSize.value_or(
                GetConfig()->QueryAgent->QueryThreadPoolSize);
            QueryThreadPool_->SetThreadCount(
                bundleConfig->CpuLimits->QueryThreadPoolSize.value_or(fallbackQueryThreadCount));
        }

        {
            auto fallbackLookupThreadCount = nodeConfig->QueryAgent->LookupThreadPoolSize.value_or(
                GetConfig()->QueryAgent->LookupThreadPoolSize);
            TabletLookupThreadPool_->SetThreadCount(
                bundleConfig->CpuLimits->LookupThreadPoolSize.value_or(fallbackLookupThreadCount));
        }

        {
            auto fallbackPullRowsThreadCount = nodeConfig->QueryAgent->PullRowsThreadPoolSize.value_or(
                GetConfig()->QueryAgent->PullRowsThreadPoolSize);
            PullRowsThreadPool_->SetThreadCount(
                bundleConfig->CpuLimits->PullRowsThreadPoolSize.value_or(fallbackPullRowsThreadCount));
        }

        {
            QueryPoolWeightProvider_->SetOverrides(bundleConfig->FairSharePoolWeights);
        }
    }

    const NRpc::IOverloadControllerPtr& GetOverloadController() const override
    {
        return OverloadController_;
    }
};

////////////////////////////////////////////////////////////////////////////////

IBootstrapPtr CreateBootstrap(NClusterNode::IBootstrap* bootstrap)
{
    return New<TBootstrap>(bootstrap);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NTabletNode
