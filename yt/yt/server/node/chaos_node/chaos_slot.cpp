#include "chaos_slot.h"

#include "automaton.h"
#include "bootstrap.h"
#include "private.h"
#include "chaos_manager.h"
#include "chaos_lease_manager.h"
#include "chaos_node_service.h"
#include "coordinator_manager.h"
#include "coordinator_service.h"
#include "transaction_manager.h"
#include "replicated_table_tracker.h"
#include "shortcut_snapshot_store.h"

#include <yt/yt/server/lib/cellar_agent/automaton_invoker_hood.h>
#include <yt/yt/server/lib/cellar_agent/occupant.h>

#include <yt/yt/server/lib/hive/public.h>

#include <yt/yt/server/lib/hydra/distributed_hydra_manager.h>

#include <yt/yt/server/lib/tablet_server/config.h>
#include <yt/yt/server/lib/tablet_server/replicated_table_tracker.h>

#include <yt/yt/server/lib/chaos_node/config.h>

#include <yt/yt/ytlib/api/public.h>

#include <yt/yt/ytlib/api/native/connection.h>

#include <yt/yt/ytlib/chaos_client/chaos_leases_watcher.h>
#include <yt/yt/ytlib/chaos_client/replication_cards_watcher.h>

#include <yt/yt/ytlib/hive/cluster_directory.h>

#include <yt/yt/client/security_client/public.h>

#include <yt/yt/core/concurrency/fair_share_action_queue.h>
#include <yt/yt/core/concurrency/thread_affinity.h>

#include <yt/yt/core/ytree/composite_map.h>
#include <yt/yt/core/ytree/virtual.h>
#include <yt/yt/core/ytree/helpers.h>

#include <yt/yt/library/profiling/resource_tracker/resource_tracker.h>

namespace NYT::NChaosNode {

using namespace NCellarAgent;
using namespace NCellarClient;
using namespace NChaosClient;
using namespace NClusterNode;
using namespace NConcurrency;
using namespace NHiveClient;
using namespace NHiveServer;
using namespace NHydra;
using namespace NObjectClient;
using namespace NProfiling;
using namespace NTabletServer;
using namespace NTransactionClient;
using namespace NTransactionSupervisor;
using namespace NYTree;
using namespace NYson;

using NHydra::EPeerState;

////////////////////////////////////////////////////////////////////////////////

struct TChaosSlotCreationContext
{
    TChaosSlotCreationContext(int slotIndex, const std::string& cellBundleName)
        : AutomatonThreadName(Format("ChaosSlot/%v", slotIndex))
        , SnapshotThreadName(Format("ChaosSnap/%v", slotIndex))
        , BundleNameTags(TTagSet().WithTag({"chaos_cell_bundle", cellBundleName}))
    { }

    const std::string AutomatonThreadName;
    const std::string SnapshotThreadName;
    const TTagSet BundleNameTags;
};

class TChaosSlot
    : public IChaosSlot
    , public TAutomatonInvokerHood<EAutomatonThreadQueue>
{
    using THood = TAutomatonInvokerHood<EAutomatonThreadQueue>;

public:
    TChaosSlot(
        const TChaosSlotCreationContext& creationContext,
        TChaosNodeConfigPtr config,
        IBootstrap* bootstrap)
        : THood(
            creationContext.AutomatonThreadName,
            ChaosNodeProfiler.GetRegistry(),
            creationContext.BundleNameTags)
        , Config_(config)
        , Profiler_(ChaosNodeProfiler.WithTags(creationContext.BundleNameTags))
        , ShortcutSnapshotStore_(CreateShortcutSnapshotStore())
        , Bootstrap_(bootstrap)
        , SnapshotQueue_(New<TActionQueue>(creationContext.SnapshotThreadName))
        , ReplicationCardsWatcher_(CreateReplicationCardsWatcher(
            Config_->ReplicationCardsWatcher,
            bootstrap->GetConnection()->GetInvoker()))
        , ChaosLeasesWatcher_(CreateChaosLeasesWatcher(
            Config_->ChaosLeasesWatcher,
            bootstrap->GetConnection()->GetInvoker()))
        , AutomatonThreadTagsGuard_(RegisterThreadGuard(
            creationContext.AutomatonThreadName,
            creationContext.BundleNameTags))
        , SnapThreadTagsGuard_(RegisterThreadGuard(
            creationContext.SnapshotThreadName,
            creationContext.BundleNameTags))
        , Logger(ChaosNodeLogger().WithTag("SlotName", creationContext.AutomatonThreadName))
    {
        YT_ASSERT_INVOKER_THREAD_AFFINITY(GetAutomatonInvoker(), AutomatonThread);

        ResetEpochInvokers();
        ResetGuardedInvokers();
    }

    void SetOccupant(ICellarOccupantPtr occupant) override
    {
        YT_ASSERT_THREAD_AFFINITY(ControlThread);
        YT_VERIFY(!Occupant_);

        Occupant_ = std::move(occupant);
        Logger
            .AddTag("CellId", Occupant_->GetCellId())
            .AddTag("PeerId", Occupant_->GetPeerId());
    }

    TCellId GetCellId() const override
    {
        YT_ASSERT_THREAD_AFFINITY_ANY();

        return Occupant_->GetCellId();
    }

    const std::string& GetCellBundleName() const override
    {
        YT_ASSERT_THREAD_AFFINITY_ANY();

        return Occupant_->GetCellBundleName();
    }

    EPeerState GetAutomatonState() const override
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        auto hydraManager = GetHydraManager();
        return hydraManager ? hydraManager->GetAutomatonState() : EPeerState::None;
    }

    IDistributedHydraManagerPtr GetHydraManager() const override
    {
        YT_ASSERT_THREAD_AFFINITY_ANY();

        return Occupant_->GetHydraManager();
    }

    const TCompositeAutomatonPtr& GetAutomaton() const override
    {
        YT_ASSERT_THREAD_AFFINITY(ControlThread);

        return Occupant_->GetAutomaton();
    }

    const IHiveManagerPtr& GetHiveManager() const override
    {
        YT_ASSERT_THREAD_AFFINITY_ANY();

        return Occupant_->GetHiveManager();
    }

    TMailboxHandle GetMasterMailbox() override
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        return Occupant_->GetMasterMailbox();
    }

    ITransactionManagerPtr GetTransactionManager() const override
    {
        YT_ASSERT_THREAD_AFFINITY_ANY();

        return TransactionManager_;
    }

    NTransactionSupervisor::ITransactionManagerPtr GetOccupierTransactionManager() override
    {
        YT_ASSERT_THREAD_AFFINITY_ANY();

        return TransactionManager_;
    }

    const ITimestampProviderPtr& GetTimestampProvider() const override
    {
        YT_ASSERT_THREAD_AFFINITY_ANY();

        return Occupant_->GetTimestampProvider();
    }

    const ITransactionSupervisorPtr& GetTransactionSupervisor() const override
    {
        YT_ASSERT_THREAD_AFFINITY_ANY();

        return Occupant_->GetTransactionSupervisor();
    }

    const NLeaseServer::ILeaseManagerPtr& GetLeaseManager() const override
    {
        YT_ASSERT_THREAD_AFFINITY_ANY();

        return Occupant_->GetLeaseManager();
    }

    const IChaosManagerPtr& GetChaosManager() const override
    {
        YT_ASSERT_THREAD_AFFINITY_ANY();

        return ChaosManager_;
    }

    const IChaosLeaseManagerPtr& GetChaosLeaseManager() const override
    {
        YT_ASSERT_THREAD_AFFINITY_ANY();

        return ChaosLeaseManager_;
    }

    const IReplicationCardsWatcherPtr& GetReplicationCardsWatcher() const override
    {
        YT_ASSERT_THREAD_AFFINITY_ANY();

        return ReplicationCardsWatcher_;
    }

    const IChaosLeasesWatcherPtr& GetChaosLeasesWatcher() const override
    {
        YT_ASSERT_THREAD_AFFINITY_ANY();

        return ChaosLeasesWatcher_;
    }

    const ICoordinatorManagerPtr& GetCoordinatorManager() const override
    {
        YT_ASSERT_THREAD_AFFINITY_ANY();

        return CoordinatorManager_;
    }

    const IShortcutSnapshotStorePtr& GetShortcutSnapshotStore() const override
    {
        YT_ASSERT_THREAD_AFFINITY_ANY();

        return ShortcutSnapshotStore_;
    }

    const IInvokerPtr& GetSnapshotStoreReadPoolInvoker() const override
    {
        YT_ASSERT_THREAD_AFFINITY_ANY();

        return Bootstrap_->GetSnapshotStoreReadPoolInvoker();
    }

    const IInvokerPtr& GetAsyncSnapshotInvoker() const override
    {
        YT_ASSERT_THREAD_AFFINITY_ANY();

        return SnapshotQueue_->GetInvoker();
    }

    TObjectId GenerateId(EObjectType type) override
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        return Occupant_->GenerateId(type);
    }

    TCompositeAutomatonPtr CreateAutomaton() override
    {
        YT_ASSERT_THREAD_AFFINITY(ControlThread);

        return New<TChaosAutomaton>(this);
    }

    void Configure(IDistributedHydraManagerPtr hydraManager) override
    {
        YT_ASSERT_THREAD_AFFINITY(ControlThread);

        hydraManager->SubscribeStartLeading(BIND(&TChaosSlot::OnStartEpoch, MakeWeak(this)));
        hydraManager->SubscribeStartFollowing(BIND(&TChaosSlot::OnStartEpoch, MakeWeak(this)));

        hydraManager->SubscribeStopLeading(BIND(&TChaosSlot::OnStopEpoch, MakeWeak(this)));
        hydraManager->SubscribeStopFollowing(BIND(&TChaosSlot::OnStopEpoch, MakeWeak(this)));

        InitGuardedInvokers(hydraManager);

        ChaosManager_ = CreateChaosManager(
            Config_->ChaosManager,
            this,
            Bootstrap_);

        ChaosLeaseManager_ = CreateChaosLeaseManager(
            Config_->ChaosLeaseManager,
            this,
            Bootstrap_);

        CoordinatorManager_ = CreateCoordinatorManager(
            Config_->CoordinatorManager,
            this,
            Bootstrap_);

        auto occupantClockClusterTag = Occupant_->GetOptions()->ClockClusterTag;
        auto clockClusterTag = occupantClockClusterTag != InvalidCellTag
            ? occupantClockClusterTag
            : Bootstrap_->GetConnection()->GetClusterTag();

        TransactionManager_ = CreateTransactionManager(
            Config_->TransactionManager,
            this,
            clockClusterTag,
            Bootstrap_);

        ReplicatedTableTracker_ = CreateReplicatedTableTracker(
            CreateReplicatedTableTrackerHost(this),
            Bootstrap_->GetReplicatedTableTrackerConfig(),
            GetProfiler().WithPrefix("/rtt"));
    }

    void Initialize() override
    {
        YT_ASSERT_THREAD_AFFINITY(ControlThread);

        ChaosNodeService_ = CreateChaosNodeService(this, Bootstrap_->GetNativeAuthenticator());
        CoordinatorService_ = CreateCoordinatorService(this, Bootstrap_->GetNativeAuthenticator());

        ChaosManager_->Initialize();
        ChaosLeaseManager_->Initialize();
        CoordinatorManager_->Initialize();
    }

    void RegisterRpcServices() override
    {
        const auto& rpcServer = Bootstrap_->GetRpcServer();
        rpcServer->RegisterService(ChaosNodeService_);
        rpcServer->RegisterService(CoordinatorService_);
    }

    void Stop() override
    {
        YT_ASSERT_THREAD_AFFINITY(ControlThread);

        ResetEpochInvokers();
        ResetGuardedInvokers();
    }

    void Finalize() override
    {
        YT_ASSERT_THREAD_AFFINITY(ControlThread);

        if (CoordinatorService_) {
            const auto& rpcServer = Bootstrap_->GetRpcServer();
            rpcServer->UnregisterService(CoordinatorService_);
        }
        CoordinatorService_.Reset();

        if (ChaosNodeService_) {
            const auto& rpcServer = Bootstrap_->GetRpcServer();
            rpcServer->UnregisterService(ChaosNodeService_);
        }
        ChaosNodeService_.Reset();

        ReplicatedTableTracker_.Reset();
        TransactionManager_.Reset();
        CoordinatorManager_.Reset();
        ChaosLeaseManager_.Reset();
        ChaosManager_.Reset();

        AutomatonThreadTagsGuard_.Release();
        SnapThreadTagsGuard_.Release();
    }

    ICompositeMapServicePtr PopulateOrchidService(ICompositeMapServicePtr orchid) override
    {
        YT_ASSERT_THREAD_AFFINITY(ControlThread);

        return orchid
            ->AddChild("transactions", TransactionManager_->GetOrchidService())
            ->AddChild("chaos_manager", ChaosManager_->GetOrchidService())
            ->AddChild("chaos_lease_manager", ChaosLeaseManager_->GetOrchidService())
            ->AddChild("coordinator_manager", CoordinatorManager_->GetOrchidService())
            ->AddChild("replicated_table_tracker", ReplicatedTableTracker_->GetOrchidService());
    }

    TRegistry GetProfiler() override
    {
        YT_ASSERT_THREAD_AFFINITY_ANY();

        return Profiler_;
    }

    IInvokerPtr GetAutomatonInvoker(EAutomatonThreadQueue queue = EAutomatonThreadQueue::Default) const override
    {
        YT_ASSERT_THREAD_AFFINITY_ANY();

        return TAutomatonInvokerHood<EAutomatonThreadQueue>::GetAutomatonInvoker(queue);
    }

    IInvokerPtr GetOccupierAutomatonInvoker() override
    {
        YT_ASSERT_THREAD_AFFINITY_ANY();

        return GetAutomatonInvoker();
    }

    IInvokerPtr GetMutationAutomatonInvoker() override
    {
        return GetAutomatonInvoker(EAutomatonThreadQueue::Mutation);
    }

    IInvokerPtr GetEpochAutomatonInvoker(EAutomatonThreadQueue queue = EAutomatonThreadQueue::Default) const override
    {
        YT_ASSERT_THREAD_AFFINITY_ANY();

        return TAutomatonInvokerHood<EAutomatonThreadQueue>::GetEpochAutomatonInvoker(queue);
    }

    IInvokerPtr GetGuardedAutomatonInvoker(EAutomatonThreadQueue queue = EAutomatonThreadQueue::Default) const override
    {
        YT_ASSERT_THREAD_AFFINITY_ANY();

        return TAutomatonInvokerHood<EAutomatonThreadQueue>::GetGuardedAutomatonInvoker(queue);
    }

    ECellarType GetCellarType() override
    {
        YT_ASSERT_THREAD_AFFINITY_ANY();

        return IChaosSlot::CellarType;
    }

    NApi::IClientPtr CreateClusterClient(const std::string& clusterName) const override
    {
        YT_ASSERT_THREAD_AFFINITY_ANY();

        const auto& clusterDirectory = Bootstrap_->GetClusterConnection()->GetClusterDirectory();
        auto connection = clusterDirectory->FindConnection(clusterName);
        // TODO(akozhikhov): Switch to ChaosReplicatedTableTrackerUserName in the next version.
        return connection
            ? connection->CreateClient(NApi::TClientOptions::FromUser(NSecurityClient::ReplicatedTableTrackerUserName))
            : nullptr;
    }

    const NTabletServer::IReplicatedTableTrackerPtr& GetReplicatedTableTracker() const override
    {
        return ReplicatedTableTracker_;
    }

    TDynamicReplicatedTableTrackerConfigPtr GetReplicatedTableTrackerConfig() const override
    {
        return Bootstrap_->GetReplicatedTableTrackerConfig();
    }

    bool IsVerboseLoggingEnabled() const override
    {
        YT_ASSERT_THREAD_AFFINITY_ANY();

        return VerboseLoggingEnabled_;
    }

    void Reconfigure(const TChaosNodeDynamicConfigPtr& config) override
    {
        YT_ASSERT_THREAD_AFFINITY(ControlThread);

        if (auto it = config->PerBundleConfigs.find(GetCellBundleName()); it != config->PerBundleConfigs.end()) {
            VerboseLoggingEnabled_ = it->second->EnableVerboseLogging;
        } else {
            VerboseLoggingEnabled_ = false;
        }
    }

    TChaosNodeDynamicConfigPtr GetDynamicConfig() const override
    {
        return Bootstrap_->GetDynamicConfig();
    }

private:
    const TChaosNodeConfigPtr Config_;
    const TRegistry Profiler_;
    const IShortcutSnapshotStorePtr ShortcutSnapshotStore_;

    IBootstrap* const Bootstrap_;

    ICellarOccupantPtr Occupant_;

    const TActionQueuePtr SnapshotQueue_;
    const IReplicationCardsWatcherPtr ReplicationCardsWatcher_;
    const IChaosLeasesWatcherPtr ChaosLeasesWatcher_;

    TResourceTrackerTagsGuard AutomatonThreadTagsGuard_;
    TResourceTrackerTagsGuard SnapThreadTagsGuard_;

    IChaosManagerPtr ChaosManager_;
    IChaosLeaseManagerPtr ChaosLeaseManager_;
    ICoordinatorManagerPtr CoordinatorManager_;

    ITransactionManagerPtr TransactionManager_;

    IReplicatedTableTrackerPtr ReplicatedTableTracker_;

    NRpc::IServicePtr ChaosNodeService_;
    NRpc::IServicePtr CoordinatorService_;

    std::atomic<bool> VerboseLoggingEnabled_ = false;

    NLogging::TLogger Logger;

    static TResourceTrackerTagsGuard RegisterThreadGuard(const std::string& threadName, const TTagSet& bundleNameTags)
    {
        auto result = TResourceTracker::RegisterPerThreadExtraTags(threadName, bundleNameTags);
        YT_VERIFY(result);
        return result;
    }

    void OnStartEpoch()
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        auto hydraManager = GetHydraManager();
        if (!hydraManager) {
            return;
        }

        InitEpochInvokers(hydraManager);
    }

    void OnStopEpoch()
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        ResetEpochInvokers();
    }

    DECLARE_THREAD_AFFINITY_SLOT(ControlThread);
    DECLARE_THREAD_AFFINITY_SLOT(AutomatonThread);
};

////////////////////////////////////////////////////////////////////////////////

IChaosSlotPtr CreateChaosSlot(
    int slotIndex,
    TChaosNodeConfigPtr config,
    IBootstrap* bootstrap,
    const std::string& cellBundleName)
{
    return New<TChaosSlot>(
        TChaosSlotCreationContext(slotIndex, cellBundleName),
        config,
        bootstrap);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NChaosNode
