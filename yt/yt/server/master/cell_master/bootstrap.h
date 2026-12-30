#pragma once

#include "public.h"

#include <yt/yt/server/master/chaos_server/public.h>

#include <yt/yt/server/master/chunk_server/public.h>

#include <yt/yt/server/master/cypress_server/public.h>

#include <yt/yt/server/master/cell_server/public.h>

#include <yt/yt/server/master/incumbent_server/public.h>

#include <yt/yt/server/master/journal_server/public.h>

#include <yt/yt/server/master/hive/public.h>

#include <yt/yt/server/master/maintenance_tracker_server/public.h>

#include <yt/yt/server/master/node_tracker_server/public.h>

#include <yt/yt/server/master/object_server/public.h>

#include <yt/yt/server/master/plugin_server/public.h>

#include <yt/yt/server/master/scheduler_pool_server/public.h>

#include <yt/yt/server/master/security_server/public.h>

#include <yt/yt/server/master/sequoia_server/public.h>

#include <yt/yt/server/master/table_server/public.h>

#include <yt/yt/server/master/tablet_server/public.h>

#include <yt/yt/server/master/transaction_server/public.h>

#include <yt/yt/server/master/journal_server/public.h>

#include <yt/yt/server/master/transaction_server/public.h>

#include <yt/yt/server/lib/hive/public.h>

#include <yt/yt/server/lib/hydra/public.h>

#include <yt/yt/server/lib/lease_server/public.h>

#include <yt/yt/server/lib/tablet_server/public.h>

#include <yt/yt/server/lib/timestamp_server/public.h>

#include <yt/yt/server/lib/discovery_server/public.h>

#include <yt/yt/server/lib/misc/bootstrap.h>

#include <yt/yt/ytlib/api/native/public.h>

#include <yt/yt/ytlib/election/public.h>

#include <yt/yt/library/monitoring/public.h>

#include <yt/yt/ytlib/hive/public.h>

#include <yt/yt/ytlib/distributed_throttler/public.h>

#include <yt/yt/ytlib/sequoia_client/public.h>

#include <yt/yt/client/hydra/version.h>

#include <yt/yt/core/concurrency/action_queue.h>

#include <yt/yt/core/rpc/public.h>

#include <yt/yt/core/http/public.h>

#include <yt/yt/core/https/public.h>

#include <yt/yt/core/misc/public.h>

#include <library/cpp/yt/memory/atomic_intrusive_ptr.h>

namespace NYT::NCellMaster {

////////////////////////////////////////////////////////////////////////////////

class TBootstrap
    : public NServer::IDaemonBootstrap
{
public:
    TBootstrap();
    TBootstrap(
        TCellMasterBootstrapConfigPtr config,
        NYTree::INodePtr configNode,
        NFusion::IServiceLocatorPtr serviceLocator);

    ~TBootstrap();

    const TCellMasterBootstrapConfigPtr& GetConfig() const;

    bool IsPrimaryMaster() const;
    bool IsSecondaryMaster() const;
    bool IsMulticell() const;
    bool IsDynamicallyPropagatedMaster() const;

    void VerifyPersistentStateRead() const;

    NObjectClient::TCellId GetCellId() const;
    NObjectClient::TCellTag GetCellTag() const;

    NObjectClient::TCellId GetPrimaryCellId() const;
    NObjectClient::TCellTag GetPrimaryCellTag() const;

    const NObjectClient::TCellTagSet& GetSecondaryCellTags() const;

    const IAlertManagerPtr& GetAlertManager() const;
    const IConfigManagerPtr& GetConfigManager() const;
    const TDynamicClusterConfigPtr& GetDynamicConfig() const;
    const IMasterCellGroupManagerPtr& GetMasterCellGroupManager() const;
    const IMulticellManagerPtr& GetMulticellManager() const;
    const IMulticellStatisticsCollectorPtr& GetMulticellStatisticsCollector() const;
    const NCypressServer::ISequoiaActionsExecutorPtr& GetSequoiaActionsExecutor() const;
    const NIncumbentServer::IIncumbentManagerPtr& GetIncumbentManager() const;
    const NRpc::IServerPtr& GetRpcServer() const;
    const NRpc::IChannelPtr& GetLocalRpcChannel() const;
    const NApi::NNative::IConnectionPtr& GetClusterConnection() const;
    const NApi::NNative::IClientPtr& GetRootClient() const;
    bool IsSequoiaConfigured() const;
    NSequoiaClient::ISequoiaClientCachePtr GetSequoiaClientCache() const;
    NSequoiaClient::ISequoiaClientPtr GetRootSequoiaClient() const;
    const NElection::TCellManagerPtr& GetCellManager() const;
    const NHydra::IChangelogStoreFactoryPtr& GetChangelogStoreFactory() const;
    const NHydra::ISnapshotStorePtr& GetSnapshotStore() const;
    const NMaintenanceTrackerServer::IMaintenanceTrackerPtr& GetMaintenanceTracker() const;
    const NNodeTrackerServer::INodeTrackerPtr& GetNodeTracker() const;
    const NChunkServer::IDataNodeTrackerPtr& GetDataNodeTracker() const;
    const NNodeTrackerServer::IExecNodeTrackerPtr& GetExecNodeTracker() const;
    const NCellServer::ICellarNodeTrackerPtr& GetCellarNodeTracker() const;
    const NTabletServer::ITabletNodeTrackerPtr& GetTabletNodeTracker() const;
    const NNodeTrackerServer::INodeTrackerCachePtr& GetNodeTrackerCache() const;
    const NTransactionServer::ITransactionManagerPtr& GetTransactionManager() const;
    const NTransactionServer::ITransactionFinisherPtr& GetTransactionFinisher() const;
    const NTransactionClient::ITimestampProviderPtr& GetTimestampProvider() const;
    const NTransactionSupervisor::ITransactionLeaseTrackerThreadPoolPtr& GetTransactionLeaseTrackerThreadPool() const;
    const NTransactionSupervisor::ITransactionSupervisorPtr& GetTransactionSupervisor() const;
    const NLeaseServer::ILeaseManagerPtr& GetLeaseManager() const;
    const NCypressServer::ICypressManagerPtr& GetCypressManager() const;
    const NCypressServer::IPortalManagerPtr& GetPortalManager() const;
    const NPluginServer::IPluginManagerPtr& GetPluginManager() const;
    const NCypressServer::IGraftingManagerPtr& GetGraftingManager() const;
    const NCypressServer::IExpirationTrackerPtr& GetExpirationTracker() const;
    const IHydraFacadePtr& GetHydraFacade() const;
    const IEpochHistoryManagerPtr& GetEpochHistoryManager() const;
    const IWorldInitializerPtr& GetWorldInitializer() const;
    const NObjectServer::IObjectManagerPtr& GetObjectManager() const;
    const NObjectServer::IObjectServicePtr& GetObjectService() const;
    const NObjectServer::IYsonInternRegistryPtr& GetYsonInternRegistry() const;
    const NObjectServer::IRequestProfilingManagerPtr& GetRequestProfilingManager() const;
    const NChunkServer::IChunkManagerPtr& GetChunkManager() const;
    const NJournalServer::IJournalManagerPtr& GetJournalManager() const;
    const NSecurityServer::ISecurityManagerPtr& GetSecurityManager() const;
    const NSchedulerPoolServer::ISchedulerPoolManagerPtr& GetSchedulerPoolManager() const;
    const NCellServer::ITamedCellManagerPtr& GetTamedCellManager() const;
    const NTableServer::ITableManagerPtr& GetTableManager() const;
    const NTabletServer::ITabletManagerPtr& GetTabletManager() const;
    const NTabletServer::IBackupManagerPtr& GetBackupManager() const;
    const NChaosServer::IChaosManagerPtr& GetChaosManager() const;
    const NSequoiaServer::ISequoiaManagerPtr& GetSequoiaManager() const;
    const NSequoiaServer::IPrelockTrackerPtr& GetPrelockTracker() const;
    const NSequoiaServer::ICypressProxyTrackerPtr& GetCypressProxyTracker() const;
    const NSequoiaServer::IGroundUpdateQueueManagerPtr& GetGroundUpdateQueueManager() const;
    const NHiveServer::IHiveManagerPtr& GetHiveManager() const;
    const NHiveClient::ICellDirectoryPtr& GetCellDirectory() const;
    const NHiveServer::TSimpleAvenueDirectoryPtr& GetAvenueDirectory() const;
    const IInvokerPtr& GetControlInvoker() const;
    const IInvokerPtr& GetSnapshotIOInvoker() const;
    const NNodeTrackerClient::INodeChannelFactoryPtr& GetNodeChannelFactory() const;
    const NRpc::IAuthenticatorPtr& GetNativeAuthenticator() const;
    const NTabletServer::IReplicatedTableTrackerStateProviderPtr& GetReplicatedTableTrackerStateProvider() const;

    NDistributedThrottler::IDistributedThrottlerFactoryPtr CreateDistributedThrottlerFactory(
        NDistributedThrottler::TDistributedThrottlerConfigPtr config,
        IInvokerPtr invoker,
        const NDiscoveryClient::TGroupId& groupIdPrefix,
        NLogging::TLogger logger,
        NProfiling::TProfiler profiler) const;

    void Initialize();
    TFuture<void> Run() final;

    void LoadSnapshot(
        const std::string& fileName,
        ESerializationDumpMode dumpMode,
        TSerializationDumpScopeFilter dumpScopeFilter,
        bool checkInvariants);
    void ReplayChangelogs(
        std::vector<std::string> changelogFileNames,
        std::optional<NHydra::TReachableState> targetState = {});
    void FinishRecoveryDryRun();
    void BuildSnapshot();
    void FinishDryRun();

protected:
    const TCellMasterBootstrapConfigPtr Config_;
    const NYTree::INodePtr ConfigNode_;
    const NFusion::IServiceLocatorPtr ServiceLocator_;

    const NConcurrency::TActionQueuePtr ControlQueue_;
    const NConcurrency::TActionQueuePtr SnapshotIOQueue_;
    const NConcurrency::TActionQueuePtr DiscoveryQueue_;

    bool PrimaryMaster_ = false;
    bool SecondaryMaster_ = false;
    bool Multicell_ = false;

    NObjectClient::TCellId CellId_;
    NObjectClient::TCellTag CellTag_;
    NObjectClient::TCellId PrimaryCellId_;
    NObjectClient::TCellTag PrimaryCellTag_;

    // Strong deterministic order is important here.
    NObjectClient::TCellTagSet SecondaryCellTags_;

    IAlertManagerPtr AlertManager_;
    IConfigManagerPtr ConfigManager_;
    IMasterCellGroupManagerPtr MasterCellGroupManager_;
    IMulticellManagerPtr MulticellManager_;
    IMulticellStatisticsCollectorPtr MulticellStatisticsCollector_;
    IHiveProfilingManagerPtr HiveProfilingManager_;
    NIncumbentServer::IIncumbentManagerPtr IncumbentManager_;
    NRpc::IServerPtr RpcServer_;
    NRpc::IChannelPtr LocalRpcChannel_;
    NApi::NNative::IConnectionPtr ClusterConnection_;
    NApi::NNative::IClientPtr RootClient_;
    TAtomicIntrusivePtr<NSequoiaClient::ISequoiaClientCache> SequoiaClientCache_;
    NMonitoring::IMonitoringManagerPtr MonitoringManager_;
    NHttp::IServerPtr HttpServer_;
    NHttp::IServerPtr HttpsServer_;
    NElection::TCellManagerPtr CellManager_;
    NHydra::IChangelogStoreFactoryPtr ChangelogStoreFactory_;
    NHydra::ISnapshotStorePtr SnapshotStore_;
    NMaintenanceTrackerServer::IMaintenanceTrackerPtr MaintenanceTracker_;
    NNodeTrackerServer::INodeTrackerPtr NodeTracker_;
    NChunkServer::IDataNodeTrackerPtr DataNodeTracker_;
    NNodeTrackerServer::IExecNodeTrackerPtr ExecNodeTracker_;
    NCellServer::ICellarNodeTrackerPtr CellarNodeTracker_;
    NTabletServer::ITabletNodeTrackerPtr TabletNodeTracker_;
    NNodeTrackerServer::INodeTrackerCachePtr NodeTrackerCache_;
    NTransactionServer::ITransactionManagerPtr TransactionManager_;
    NTransactionServer::ITransactionFinisherPtr TransactionFinisher_;
    NTimestampServer::TTimestampManagerPtr TimestampManager_;
    NTransactionClient::ITimestampProviderPtr TimestampProvider_;
    NTransactionSupervisor::ITransactionLeaseTrackerThreadPoolPtr TransactionLeaseTrackerThreadPool_;
    NTransactionSupervisor::ITransactionSupervisorPtr TransactionSupervisor_;
    NLeaseServer::ILeaseManagerPtr LeaseManager_;
    NCypressServer::ICypressManagerPtr CypressManager_;
    NCypressServer::IPortalManagerPtr PortalManager_;
    NPluginServer::IPluginManagerPtr PluginManager_;
    NCypressServer::IGraftingManagerPtr GraftingManager_;
    NCypressServer::IExpirationTrackerPtr ExpirationTracker_;
    NCypressServer::ISequoiaActionsExecutorPtr SequoiaActionsExecutor_;
    IHydraFacadePtr HydraFacade_;
    IEpochHistoryManagerPtr EpochHistoryManager_;
    IWorldInitializerPtr WorldInitializer_;
    IResponseKeeperManagerPtr ResponseKeeperManager_;
    NObjectServer::IObjectManagerPtr ObjectManager_;
    NObjectServer::IObjectServicePtr ObjectService_;
    NObjectServer::IYsonInternRegistryPtr YsonInternRegistry_;
    NObjectServer::IRequestProfilingManagerPtr RequestProfilingManager_;
    NChunkServer::IChunkManagerPtr ChunkManager_;
    NJournalServer::IJournalManagerPtr JournalManager_;
    NSecurityServer::ISecurityManagerPtr SecurityManager_;
    NCellServer::ITamedCellManagerPtr TamedCellManager_;
    NCellServer::ICellHydraJanitorPtr CellHydraJanitor_;
    NTableServer::ITableManagerPtr TableManager_;
    NTabletServer::ITabletManagerPtr TabletManager_;
    NTabletServer::IBackupManagerPtr BackupManager_;
    NSchedulerPoolServer::ISchedulerPoolManagerPtr SchedulerPoolManager_;
    NTabletServer::IMasterReplicatedTableTrackerPtr ReplicatedTableTracker_;
    NConcurrency::TActionQueuePtr ReplicatedTableTrackerActionQueue_;
    NTabletServer::IReplicatedTableTrackerStateProviderPtr ReplicatedTableTrackerStateProvider_;
    NChaosServer::IChaosManagerPtr ChaosManager_;
    NSequoiaServer::ISequoiaManagerPtr SequoiaManager_;
    NSequoiaServer::IPrelockTrackerPtr PrelockTracker_;
    NSequoiaServer::ICypressProxyTrackerPtr CypressProxyTracker_;
    NSequoiaServer::IGroundUpdateQueueManagerPtr GroundUpdateQueueManager_;
    NHiveServer::IHiveManagerPtr HiveManager_;
    NHiveClient::ICellDirectoryPtr CellDirectory_;
    NHiveServer::TSimpleAvenueDirectoryPtr AvenueDirectory_;
    NHiveClient::ICellDirectorySynchronizerPtr CellDirectorySynchronizer_;
    NDiscoveryServer::IDiscoveryServerPtr DiscoveryServer_;
    NRpc::IChannelFactoryPtr ChannelFactory_;
    NProfiling::ISensorProducerPtr DiskSpaceSensorProducer_;

    NNodeTrackerClient::INodeChannelFactoryPtr NodeChannelFactory_;

    NRpc::IAuthenticatorPtr NativeAuthenticator_;

    NObjectClient::TCellTagList GetKnownParticipantCellTags() const;

    void DoRun();
    void DoInitialize();
    void DoStart();

    void InitializeTimestampProvider();

    void DoLoadSnapshot(
        const std::string& fileName,
        ESerializationDumpMode dumpMode,
        TSerializationDumpScopeFilter dumpScopeFilter,
        bool checkInvariants);
    void DoReplayChangelogs(
        const std::vector<std::string>& changelogFileNames,
        std::optional<NHydra::TReachableState> targetState);
    void DoFinishRecoveryDryRun();
    void DoBuildSnapshot();
    void DoFinishDryRun();

    void OnSequoiaConnectionReconfigured(const NApi::NNative::TSequoiaConnectionConfigPtr& config);
    void OnDynamicConfigChanged(const TDynamicClusterConfigPtr& oldConfig);
};

DEFINE_REFCOUNTED_TYPE(TBootstrap)

////////////////////////////////////////////////////////////////////////////////

TBootstrapPtr CreateMasterBootstrap(
    TCellMasterBootstrapConfigPtr config,
    NYTree::INodePtr configNode,
    NFusion::IServiceLocatorPtr serviceLocator);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NCellMaster
