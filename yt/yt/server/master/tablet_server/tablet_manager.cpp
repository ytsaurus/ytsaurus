#include "tablet_manager.h"

#include "backup_manager.h"
#include "balancing_helpers.h"
#include "chaos_helpers.h"
#include "config.h"
#include "helpers.h"
#include "hunk_storage_node.h"
#include "hunk_tablet.h"
#include "hunk_tablet_type_handler.h"
#include "private.h"
#include "table_replica.h"
#include "table_replica_type_handler.h"
#include "table_settings.h"
#include "tablet.h"
#include "tablet_action.h"
#include "tablet_action_manager.h"
#include "tablet_balancer.h"
#include "tablet_cell.h"
#include "tablet_cell_bundle.h"
#include "tablet_cell_bundle_type_handler.h"
#include "tablet_cell_decommissioner.h"
#include "tablet_cell_type_handler.h"
#include "tablet_chunk_manager.h"
#include "tablet_node_tracker.h"
#include "tablet_resources.h"
#include "tablet_service.h"
#include "tablet_type_handler.h"
#include "replicated_table_tracker.h"

#include <yt/yt/server/master/cell_master/alert_manager.h>
#include <yt/yt/server/master/cell_master/config.h>
#include <yt/yt/server/master/cell_master/config_manager.h>
#include <yt/yt/server/master/cell_master/bootstrap.h>
#include <yt/yt/server/master/cell_master/gossip_value_helpers.h>
#include <yt/yt/server/master/cell_master/hydra_facade.h>
#include <yt/yt/server/master/cell_master/serialize.h>

#include <yt/yt/server/master/cell_server/tamed_cell_manager.h>

#include <yt/yt/server/master/chunk_server/chunk_list.h>
#include <yt/yt/server/master/chunk_server/chunk_view.h>
#include <yt/yt/server/master/chunk_server/chunk_manager.h>
#include <yt/yt/server/master/chunk_server/chunk_tree_traverser.h>
#include <yt/yt/server/master/chunk_server/config.h>
#include <yt/yt/server/master/chunk_server/dynamic_store.h>
#include <yt/yt/server/master/chunk_server/helpers.h>
#include <yt/yt/server/master/chunk_server/domestic_medium.h>

#include <yt/yt/server/master/cypress_server/cypress_manager.h>

#include <yt/yt/server/lib/hive/avenue_directory.h>
#include <yt/yt/server/lib/hive/helpers.h>
#include <yt/yt/server/lib/hive/hive_manager.h>
#include <yt/yt/server/lib/hive/persistent_mailbox_state_cookie.h>

#include <yt/yt/server/lib/misc/interned_attributes.h>
#include <yt/yt/server/lib/misc/profiling_helpers.h>

#include <yt/yt/server/master/node_tracker_server/node.h>
#include <yt/yt/server/master/node_tracker_server/node_tracker.h>

#include <yt/yt/server/master/object_server/object_manager.h>

#include <yt/yt/server/master/security_server/security_manager.h>
#include <yt/yt/server/master/security_server/group.h>
#include <yt/yt/server/master/security_server/subject.h>
#include <yt/yt/server/master/security_server/user.h>

#include <yt/yt/server/lib/hydra/hydra_janitor_helpers.h>
#include <yt/yt/server/lib/hydra/mutation.h>

#include <yt/yt/server/master/table_server/helpers.h>
#include <yt/yt/server/master/table_server/master_table_schema.h>
#include <yt/yt/server/master/table_server/replicated_table_node.h>
#include <yt/yt/server/master/table_server/table_collocation.h>
#include <yt/yt/server/master/table_server/table_manager.h>
#include <yt/yt/server/master/table_server/table_node.h>

// COMPAT(babenko)
#include <yt/yt/server/node/tablet_node/serialize.h>

#include <yt/yt/server/lib/tablet_node/config.h>
#include <yt/yt/server/lib/tablet_node/public.h>
#include <yt/yt/server/lib/tablet_node/proto/tablet_manager.pb.h>

#include <yt/yt/server/lib/tablet_server/replicated_table_tracker.h>
#include <yt/yt/server/lib/tablet_server/proto/tablet_manager.pb.h>

#include <yt/yt/ytlib/chunk_client/chunk_meta_extensions.h>
#include <yt/yt/ytlib/chunk_client/config.h>

#include <yt/yt/ytlib/election/config.h>

#include <yt/yt/ytlib/hive/cell_directory.h>

#include <yt/yt/ytlib/table_client/proto/table_ypath.pb.h>

#include <yt/yt/ytlib/tablet_client/backup.h>
#include <yt/yt/ytlib/tablet_client/config.h>
#include <yt/yt/ytlib/tablet_client/helpers.h>

#include <yt/yt/ytlib/transaction_client/helpers.h>

#include <yt/yt/client/chaos_client/replication_card_serialization.h>
#include <yt/yt/client/chaos_client/helpers.h>

#include <yt/yt/client/object_client/helpers.h>

#include <yt/yt/client/table_client/helpers.h>
#include <yt/yt/client/table_client/schema.h>

#include <yt/yt/client/tablet_client/helpers.h>

#include <yt/yt/core/concurrency/periodic_executor.h>

#include <yt/yt/core/misc/collection_helpers.h>
#include <yt/yt/core/misc/tls_cache.h>

#include <yt/yt/core/ypath/token.h>

#include <yt/yt/core/rpc/authentication_identity.h>

#include <yt/yt/core/ytree/tree_builder.h>
#include <yt/yt/core/ytree/ypath_client.h>

#include <yt/yt/core/misc/protobuf_helpers.h>
#include <yt/yt/core/yson/protobuf_helpers.h>

#include <library/cpp/yt/misc/numeric_helpers.h>

#include <library/cpp/iterator/zip.h>

#include <algorithm>

namespace NYT::NTabletServer {

using namespace NCellMaster;
using namespace NCellServer;
using namespace NCellarClient;
using namespace NChunkClient::NProto;
using namespace NChunkClient;
using namespace NChaosClient;
using namespace NChunkServer;
using namespace NConcurrency;
using namespace NCypressClient;
using namespace NCypressServer;
using namespace NHiveClient;
using namespace NHiveServer;
using namespace NHydra;
using namespace NNodeTrackerClient::NProto;
using namespace NNodeTrackerClient;
using namespace NNodeTrackerServer::NProto;
using namespace NNodeTrackerServer;
using namespace NObjectClient::NProto;
using namespace NObjectClient;
using namespace NObjectServer;
using namespace NProfiling;
using namespace NSecurityServer;
using namespace NTableClient::NProto;
using namespace NTableClient;
using namespace NTableServer;
using namespace NTabletClient;
using namespace NTabletNode::NProto;
using namespace NTabletNodeTrackerClient::NProto;
using namespace NTransactionClient;
using namespace NTransactionServer;
using namespace NTransactionSupervisor;
using namespace NYPath;
using namespace NYTree;
using namespace NYson;

using NTabletNode::EStoreType;
using NTabletNode::TBuiltinTableMountConfigPtr;
using NTabletNode::TCustomTableMountConfigPtr;
using NTabletNode::TTableMountConfigPtr;
using NTabletNode::TTableConfigPatchPtr;
using NTabletNode::DynamicStoreIdPoolSize;

using NTransactionServer::TTransaction;

using NSecurityServer::ConvertToClusterResources;
using NYT::FromProto;
using NYT::ToProto;
using TTabletResources = NTabletServer::TTabletResources;

////////////////////////////////////////////////////////////////////////////////

constinit const auto Logger = TabletServerLogger;

////////////////////////////////////////////////////////////////////////////////

namespace {

INodePtr ComputeNonDefaultConfigPatch(
    const INodePtr& configNode,
    const INodePtr& defaultNode)
{
    // COMPAT(ifsmirnov): Delete this function when the reign is removed.
    static_cast<void>(EMasterReign::LegacyBaseIOConfigs);

    if (defaultNode && AreNodesEqual(configNode, defaultNode)) {
        return nullptr;
    }

    if (configNode->GetType() == ENodeType::Map &&
        defaultNode &&
        defaultNode->GetType() == ENodeType::Map)
    {
        auto result = GetEphemeralNodeFactory()->CreateMap();
        const auto& defaultMap = defaultNode->AsMap();
        for (const auto& [key, child] : configNode->AsMap()->GetChildren()) {
            auto childPatch = ComputeNonDefaultConfigPatch(
                child,
                defaultMap->FindChild(key));
            if (childPatch) {
                result->AddChild(key, childPatch);
            }
        }
        return result->GetChildCount() > 0 ? result : nullptr;
    }

    return CloneNode(configNode);
}

template <class TConfigPtr>
IMapNodePtr ComputeNonDefaultConfigPatch(
    const TConfigPtr& config,
    const TConfigPtr& defaultConfig)
{
    auto patch = ComputeNonDefaultConfigPatch(
        ConvertToNode(config),
        ConvertToNode(defaultConfig));
    return patch
        ? patch->AsMap()
        : GetEphemeralNodeFactory()->CreateMap();
}

} // namespace

////////////////////////////////////////////////////////////////////////////////

class TTabletManager
    : public ITabletManager
    , public ITabletActionManagerHost
    , public TMasterAutomatonPart
{
public:
    explicit TTabletManager(NCellMaster::TBootstrap* bootstrap)
        : TMasterAutomatonPart(bootstrap, NCellMaster::EAutomatonThreadQueue::TabletManager)
        , TabletService_(CreateTabletService(Bootstrap_))
        , TabletBalancer_(CreateTabletBalancer(Bootstrap_))
        , TabletCellDecommissioner_(CreateTabletCellDecommissioner(Bootstrap_))
        , StoresUpdateThrottlerActionQueue_(New<TActionQueue>("StoresUpdThrt"))
        , TabletActionManager_(CreateTabletActionManager(
            Bootstrap_,
            this,
            Bootstrap_->GetHydraFacade()->GetHydraManager(),
            Bootstrap_->GetHydraFacade()->GetAutomatonInvoker(EAutomatonThreadQueue::TabletManager)))
        , TabletChunkManager_(CreateTabletChunkManager(Bootstrap_, StoresUpdateThrottlerActionQueue_->GetInvoker()))
        , TabletMap_(TEntityMapTypeTraits<TTabletBase>(Bootstrap_))
    {
        YT_ASSERT_INVOKER_THREAD_AFFINITY(Bootstrap_->GetHydraFacade()->GetAutomatonInvoker(EAutomatonThreadQueue::Default), AutomatonThread);

        RegisterLoader(
            "TabletManager.Keys",
            BIND_NO_PROPAGATE(&TTabletManager::LoadKeys, Unretained(this)));
        RegisterLoader(
            "TabletManager.Values",
            BIND_NO_PROPAGATE(&TTabletManager::LoadValues, Unretained(this)));

        RegisterSaver(
            ESyncSerializationPriority::Keys,
            "TabletManager.Keys",
            BIND_NO_PROPAGATE(&TTabletManager::SaveKeys, Unretained(this)));
        RegisterSaver(
            ESyncSerializationPriority::Values,
            "TabletManager.Values",
            BIND_NO_PROPAGATE(&TTabletManager::SaveValues, Unretained(this)));

        auto primaryCellTag = Bootstrap_->GetMulticellManager()->GetPrimaryCellTag();
        DefaultTabletCellBundleId_ = MakeWellKnownId(EObjectType::TabletCellBundle, primaryCellTag, 0xffffffffffffffff);
        // NB(danilalexeev): YT-25348. The "0xfffffffffffffffe" counter is reserved.

        RegisterMethod(BIND_NO_PROPAGATE(&TTabletManager::HydraOnTabletMounted, Unretained(this)));
        RegisterMethod(BIND_NO_PROPAGATE(&TTabletManager::HydraOnTabletUnmounted, Unretained(this)));
        RegisterMethod(BIND_NO_PROPAGATE(&TTabletManager::HydraOnTabletFrozen, Unretained(this)));
        RegisterMethod(BIND_NO_PROPAGATE(&TTabletManager::HydraOnTabletUnfrozen, Unretained(this)));
        RegisterMethod(BIND_NO_PROPAGATE(&TTabletManager::HydraOnTabletProvisionallyFlushed, Unretained(this)));
        RegisterMethod(BIND_NO_PROPAGATE(&TTabletManager::HydraOnTabletTransitionCanceled, Unretained(this)));
        RegisterMethod(BIND_NO_PROPAGATE(&TTabletManager::HydraUpdateTableReplicaStatistics, Unretained(this)));
        RegisterMethod(BIND_NO_PROPAGATE(&TTabletManager::HydraOnTableReplicaEnabled, Unretained(this)));
        RegisterMethod(BIND_NO_PROPAGATE(&TTabletManager::HydraOnTableReplicaDisabled, Unretained(this)));
        RegisterMethod(BIND_NO_PROPAGATE(&TTabletManager::HydraUpdateTabletTrimmedRowCount, Unretained(this)));
        RegisterMethod(BIND_NO_PROPAGATE(&TTabletManager::HydraOnTabletLocked, Unretained(this)));
        RegisterMethod(BIND_NO_PROPAGATE(&TTabletManager::HydraSetTabletCellStatistics, Unretained(this)));
        RegisterMethod(BIND_NO_PROPAGATE(&TTabletManager::HydraUpdateUpstreamTabletState, Unretained(this)));
        RegisterMethod(BIND_NO_PROPAGATE(&TTabletManager::HydraUpdateTabletState, Unretained(this)));
        RegisterMethod(BIND_NO_PROPAGATE(&TTabletManager::HydraAllocateDynamicStore, Unretained(this)));
        RegisterMethod(BIND_NO_PROPAGATE(&TTabletManager::HydraSetTabletCellBundleResourceUsage, Unretained(this)));
        RegisterMethod(BIND_NO_PROPAGATE(&TTabletManager::HydraUpdateTabletCellBundleResourceUsage, Unretained(this)));
        RegisterMethod(BIND_NO_PROPAGATE(&TTabletManager::HydraOnHunkTabletMounted, Unretained(this)));
        RegisterMethod(BIND_NO_PROPAGATE(&TTabletManager::HydraOnHunkTabletUnmounted, Unretained(this)));
        RegisterMethod(BIND_NO_PROPAGATE(&TTabletManager::HydraSwitchServant, Unretained(this)));
        RegisterMethod(BIND_NO_PROPAGATE(&TTabletManager::HydraDeallocateServant, Unretained(this)));
        RegisterMethod(BIND_NO_PROPAGATE(&TTabletManager::HydraReportSmoothMovementProgress, Unretained(this)));
        RegisterMethod(BIND_NO_PROPAGATE(&TTabletManager::HydraReportSmoothMovementAborted, Unretained(this)));
        // COMPAT(ifsmirnov): 25.2 masters may send this mutation via hive so drop it after 25.3.
        RegisterMethod(BIND_NO_PROPAGATE(&TTabletManager::HydraMaterializeExtraMountConfigKeys, Unretained(this)));

        const auto& tabletNodeTracker = Bootstrap_->GetTabletNodeTracker();
        tabletNodeTracker->SubscribeHeartbeat(BIND_NO_PROPAGATE(&TTabletManager::OnTabletNodeHeartbeat, MakeWeak(this)));
    }

    void Initialize() override
    {
        const auto& configManager = Bootstrap_->GetConfigManager();
        configManager->SubscribeConfigChanged(BIND_NO_PROPAGATE(&TTabletManager::OnDynamicConfigChanged, MakeWeak(this)));

        const auto& objectManager = Bootstrap_->GetObjectManager();
        objectManager->RegisterHandler(CreateTabletCellBundleTypeHandler(Bootstrap_));
        objectManager->RegisterHandler(CreateTabletCellTypeHandler(Bootstrap_));
        objectManager->RegisterHandler(CreateTabletTypeHandler(Bootstrap_));
        objectManager->RegisterHandler(CreateHunkTabletTypeHandler(Bootstrap_));
        objectManager->RegisterHandler(CreateTableReplicaTypeHandler(Bootstrap_, &TableReplicaMap_));

        const auto& transactionManager = Bootstrap_->GetTransactionManager();
        transactionManager->SubscribeTransactionAborted(BIND_NO_PROPAGATE(&TTabletManager::OnTransactionAborted, MakeWeak(this)));

        transactionManager->RegisterTransactionActionHandlers<NProto::TReqUpdateTabletStores>({
            .Prepare = BIND_NO_PROPAGATE(&TTabletManager::HydraPrepareUpdateTabletStores, Unretained(this)),
            .Commit = BIND_NO_PROPAGATE(&TTabletManager::HydraCommitUpdateTabletStores, Unretained(this)),
            .Abort = BIND_NO_PROPAGATE(&TTabletManager::HydraAbortUpdateTabletStores, Unretained(this)),
        });

        transactionManager->RegisterTransactionActionHandlers<NProto::TReqUpdateHunkTabletStores>({
            .Prepare = BIND_NO_PROPAGATE(&TTabletManager::HydraPrepareUpdateHunkTabletStores, Unretained(this)),
            .Commit = BIND_NO_PROPAGATE(&TTabletManager::HydraCommitUpdateHunkTabletStores, Unretained(this)),
            .Abort = BIND_NO_PROPAGATE(&TTabletManager::HydraAbortUpdateHunkTabletStores, Unretained(this)),
        });

        const auto& cellManager = Bootstrap_->GetTamedCellManager();
        cellManager->SubscribeAfterSnapshotLoaded(BIND_NO_PROPAGATE(&TTabletManager::OnAfterCellManagerSnapshotLoaded, MakeWeak(this)));
        cellManager->SubscribeCellBundleDestroyed(BIND_NO_PROPAGATE(&TTabletManager::OnTabletCellBundleDestroyed, MakeWeak(this)));
        cellManager->SubscribeCellDecommissionStarted(BIND_NO_PROPAGATE(&TTabletManager::OnTabletCellDecommissionStarted, MakeWeak(this)));

        TabletService_->Initialize();
        TabletActionManager_->Initialize();
        TabletChunkManager_->Initialize();
    }

    IYPathServicePtr GetOrchidService() override
    {
        YT_ASSERT_THREAD_AFFINITY_ANY();

        return IYPathService::FromMethod(&TTabletManager::BuildOrchidYson, MakeWeak(this))
            ->Via(Bootstrap_->GetHydraFacade()->GetGuardedAutomatonInvoker(EAutomatonThreadQueue::TabletManager));
    }

    const ITabletChunkManagerPtr& GetTabletChunkManager() const override
    {
        return TabletChunkManager_;
    }

    const ITabletActionManagerPtr& GetTabletActionManager() const override
    {
        return TabletActionManager_;
    }

    const IInvokerPtr& GetStoresUpdateThrottlerInvoker() const override
    {
        return StoresUpdateThrottlerActionQueue_->GetInvoker();
    }

    void OnTabletCellBundleDestroyed(TCellBundle* cellBundle)
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        if (cellBundle->GetType() != EObjectType::TabletCellBundle) {
            return;
        }

        auto* tabletCellBundle = cellBundle->As<TTabletCellBundle>();

        // Unbind tablet actions associated with the bundle.
        for (auto* action : tabletCellBundle->TabletActions()) {
            action->SetTabletCellBundle(nullptr);
        }

        BundleIdToProfilingCounters_.erase(tabletCellBundle->GetId());
    }

    TTabletBase* GetTabletOrThrow(TTabletId id) override
    {
        auto* tablet = FindTablet(id);
        if (!IsObjectAlive(tablet)) {
            THROW_ERROR_EXCEPTION(
                NYTree::EErrorCode::ResolveError,
                "No tablet %v",
                id);
        }
        return tablet;
    }

    TTabletBase* CreateTablet(TTabletOwnerBase* table, EObjectType type)
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);
        YT_VERIFY(table->IsTrunk());
        YT_VERIFY(IsTabletType(type));

        const auto& objectManager = Bootstrap_->GetObjectManager();
        auto id = objectManager->GenerateId(type);

        std::unique_ptr<TTabletBase> tabletHolder;
        switch (type) {
            case EObjectType::Tablet:
                tabletHolder = TPoolAllocator::New<TTablet>(id);
                break;
            case EObjectType::HunkTablet:
                tabletHolder = TPoolAllocator::New<THunkTablet>(id);
                break;
            default:
                YT_ABORT();
        }

        tabletHolder->SetOwner(table);

        auto* tablet = TabletMap_.Insert(id, std::move(tabletHolder));
        objectManager->RefObject(tablet);

        YT_TLOG_DEBUG("Tablet created")
            .With("TableId", table->GetId())
            .With("TabletId", tablet->GetId())
            .With("Type", type)
            .With("Account", table->Account()->GetName());

        return tablet;
    }

    void DestroyTablet(TTabletBase* tablet) override
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        // XXX(savrus): this is a workaround for YTINCIDENTS-42
        if (auto* cell = tablet->GetCell()) {
            YT_TLOG_ALERT("Destroying tablet with non-null tablet cell")
                .With("TabletId", tablet->GetId())
                .With("CellId", cell->GetId());

            // Replicated table not supported.
            if (tablet->GetType() == EObjectType::Tablet) {
                YT_VERIFY(tablet->As<TTablet>()->Replicas().empty());
            }

            if (cell->Tablets().erase(tablet) > 0) {
                YT_TLOG_ALERT("Unbinding tablet from tablet cell since tablet is destroyed")
                    .With("TabletId", tablet->GetId())
                    .With("CellId", cell->GetId());
            }

            if (tablet->GetState() == ETabletState::Mounted) {
                YT_TLOG_ALERT("Sending force unmount request to node since tablet is destroyed")
                    .With("TabletId", tablet->GetId())
                    .With("CellId", cell->GetId());

                TReqUnmountTablet request;
                ToProto(request.mutable_tablet_id(), tablet->GetId());
                request.set_force(true);

                const auto& hiveManager = Bootstrap_->GetHiveManager();
                auto mailbox = hiveManager->GetMailbox(cell->GetId());
                hiveManager->PostMessage(mailbox, request);
            }
        }

        YT_VERIFY(!tablet->GetOwner());

        if (auto action = tablet->GetAction()) {
            TabletActionManager_->OnTabletActionTabletsTouched(
                action,
                THashSet<TTabletBase*>{tablet},
                TError("Tablet %v has been removed", tablet->GetId()));
        }

        if (tablet->GetType() == EObjectType::Tablet) {
            auto dynamicStoreCount = tablet->As<TTablet>()->DynamicStores().size();
            if (dynamicStoreCount > 0) {
                YT_TLOG_ALERT("Tablet has dynamic stores upon destruction")
                    .With("TabletId", tablet->GetId())
                    .With("StoreCount", dynamicStoreCount);
            }
        }

        Y_UNUSED(TabletMap_.Release(tablet->GetId()).release());
    }

    TTableReplica* CreateTableReplica(
        TReplicatedTableNode* table,
        const std::string& clusterName,
        const TYPath& replicaPath,
        ETableReplicaMode mode,
        bool preserveTimestamps,
        EAtomicity atomicity,
        bool enabled,
        TTimestamp startReplicationTimestamp,
        const std::optional<std::vector<i64>>& startReplicationRowIndexes,
        bool enableReplicatedTableTracker) override
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        for (auto replica : GetValuesSortedByKey(table->Replicas())) {
            if (replica->GetClusterName() == clusterName &&
                replica->GetReplicaPath() == replicaPath)
            {
                THROW_ERROR_EXCEPTION(
                    NTabletClient::EErrorCode::TableReplicaAlreadyExists,
                    "Replica table %v at cluster %Qv already exists",
                    replicaPath,
                    clusterName);
            }
        }

        if (!preserveTimestamps && atomicity == EAtomicity::None) {
            THROW_ERROR_EXCEPTION(
                NTabletClient::EErrorCode::InvalidTabletState,
                "Cannot create replica table: incompatible atomicity and preserve_timestamps")
                .With("\"atomicity\"", atomicity)
                .With("\"preserve_timestamps\"", preserveTimestamps);
        }

        YT_VERIFY(!startReplicationRowIndexes || startReplicationRowIndexes->size() == table->Tablets().size());

        const auto& objectManager = Bootstrap_->GetObjectManager();
        auto id = objectManager->GenerateId(EObjectType::TableReplica);
        auto replicaHolder = TPoolAllocator::New<TTableReplica>(id);
        replicaHolder->SetTable(table);
        replicaHolder->SetClusterName(clusterName);
        replicaHolder->SetReplicaPath(replicaPath);
        replicaHolder->SetMode(mode);
        replicaHolder->SetPreserveTimestamps(preserveTimestamps);
        replicaHolder->SetAtomicity(atomicity);
        replicaHolder->SetStartReplicationTimestamp(startReplicationTimestamp);
        auto state = enabled
            ? ETableReplicaState::Enabled
            : ETableReplicaState::Disabled;
        replicaHolder->SetState(state);
        replicaHolder->SetEnableReplicatedTableTracker(enableReplicatedTableTracker);

        auto* replica = TableReplicaMap_.Insert(id, std::move(replicaHolder));
        objectManager->RefObject(replica);

        InsertOrCrash(table->Replicas(), replica);

        YT_TLOG_DEBUG("Table replica created")
            .With("TableId", table->GetId())
            .With("ReplicaId", replica->GetId())
            .With("Mode", mode)
            .With("StartReplicationTimestamp", startReplicationTimestamp);

        const auto& hiveManager = Bootstrap_->GetHiveManager();
        for (int tabletIndex = 0; tabletIndex < std::ssize(table->Tablets()); ++tabletIndex) {
            auto* tablet = table->Tablets()[tabletIndex]->As<TTablet>();
            auto pair = tablet->Replicas().emplace(replica, TTableReplicaInfo());
            YT_VERIFY(pair.second);
            auto& replicaInfo = pair.first->second;

            if (startReplicationRowIndexes) {
                replicaInfo.SetCommittedReplicationRowIndex((*startReplicationRowIndexes)[tabletIndex]);
            }

            if (!tablet->IsActive()) {
                replicaInfo.SetState(ETableReplicaState::None);
                continue;
            }

            replicaInfo.SetState(ETableReplicaState::Disabled);

            auto mailbox = hiveManager->GetMailbox(tablet->GetNodeEndpointId());
            TReqAddTableReplica req;
            ToProto(req.mutable_tablet_id(), tablet->GetId());
            PopulateTableReplicaDescriptor(req.mutable_replica(), replica, replicaInfo);
            hiveManager->PostMessage(mailbox, req);
        }

        ReplicaCreated_.Fire(TReplicaData{
            .TableId = table->GetId(),
            .Id = id,
            .Mode = mode,
            .Enabled = state == ETableReplicaState::Enabled,
            .ClusterName = clusterName,
            .TablePath = replicaPath,
            .TrackingEnabled = replica->GetEnableReplicatedTableTracker(),
            .ContentType = ETableReplicaContentType::Data,
        });

        return replica;
    }

    void ZombifyTableReplica(TTableReplica* replica) override
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        if (auto table = replica->GetTable()) {
            EraseOrCrash(table->Replicas(), replica);

            const auto& hiveManager = Bootstrap_->GetHiveManager();
            for (auto tablet : table->Tablets()) {
                EraseOrCrash(tablet->As<TTablet>()->Replicas(), replica);

                if (!tablet->IsActive()) {
                    continue;
                }

                auto mailbox = hiveManager->GetMailbox(tablet->GetNodeEndpointId());
                TReqRemoveTableReplica req;
                ToProto(req.mutable_tablet_id(), tablet->GetId());
                ToProto(req.mutable_replica_id(), replica->GetId());
                hiveManager->PostMessage(mailbox, req);
            }

            replica->SetTable(nullptr);
        }

        replica->TransitioningTablets().clear();

        ReplicaDestroyed_.Fire(replica->GetId());
    }

    void AlterTableReplica(
        TTableReplica* replica,
        std::optional<bool> enabled,
        std::optional<ETableReplicaMode> mode,
        std::optional<EAtomicity> atomicity,
        std::optional<bool> preserveTimestamps,
        std::optional<bool> enableReplicatedTableTracker) override
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        if (mode && !IsStableReplicaMode(*mode)) {
            THROW_ERROR_EXCEPTION("Invalid replica mode %Qlv", *mode);
        }

        auto table = replica->GetTable();
        auto state = replica->GetState();

        table->ValidateNotBackup("Cannot alter replica of a backup table");

        if (table->GetAggregatedTabletBackupState() != ETabletBackupState::None) {
            THROW_ERROR_EXCEPTION("Cannot alter replica since its table is being backed up")
                .With("table_id", table->GetId())
                .With("tablet_backup_state", table->GetAggregatedTabletBackupState());
        }

        if (enabled) {
            if (*enabled) {
                switch (state) {
                    case ETableReplicaState::Enabled:
                    case ETableReplicaState::Enabling:
                        enabled = std::nullopt;
                        break;
                    case ETableReplicaState::Disabled:
                        break;
                    default:
                        replica->ThrowInvalidState();
                        break;
                }
            } else {
                switch (state) {
                    case ETableReplicaState::Disabled:
                    case ETableReplicaState::Disabling:
                        enabled = std::nullopt;
                        break;
                    case ETableReplicaState::Enabled:
                        break;
                    default:
                        replica->ThrowInvalidState();
                        break;
                }
            }

            for (auto tablet : table->Tablets()) {
                if (tablet->GetState() == ETabletState::Unmounting) {
                    THROW_ERROR_EXCEPTION("Cannot alter \"enabled\" replica flag since tablet %v is in %Qlv state",
                        tablet->GetId(),
                        tablet->GetState());
                }
            }
        }

        if (!preserveTimestamps && atomicity == EAtomicity::None) {
            THROW_ERROR_EXCEPTION(
                NTabletClient::EErrorCode::InvalidTabletState,
                "Cannot set atomicity %v with preserveTimestamps %v",
                atomicity,
                preserveTimestamps);
        }

        if (mode && replica->GetMode() == *mode) {
            mode = std::nullopt;
        }

        if (atomicity && replica->GetAtomicity() == *atomicity) {
            atomicity = std::nullopt;
        }

        if (preserveTimestamps && replica->GetPreserveTimestamps() == *preserveTimestamps) {
            preserveTimestamps = std::nullopt;
        }

        YT_TLOG_DEBUG("Table replica updated")
            .With("TableId", table->GetId())
            .With("ReplicaId", replica->GetId())
            .With("Enabled", enabled)
            .With("Mode", mode)
            .With("Atomicity", atomicity)
            .With("PreserveTimestamps", preserveTimestamps)
            .With("EnableReplicatedTableTracker", enableReplicatedTableTracker);

        if (mode) {
            replica->SetMode(*mode);
            FireUponTableReplicaUpdate(
                replica,
                NRpc::GetCurrentAuthenticationIdentity().User == NSecurityClient::ReplicatedTableTrackerUserName);
        }

        if (atomicity) {
            replica->SetAtomicity(*atomicity);
        }

        if (preserveTimestamps) {
            replica->SetPreserveTimestamps(*preserveTimestamps);
        }

        if (enableReplicatedTableTracker) {
            replica->SetEnableReplicatedTableTracker(*enableReplicatedTableTracker);
            FireUponTableReplicaUpdate(
                replica,
                /*initiatedByTracker*/ false);
        }

        if (enabled) {
            if (*enabled) {
                YT_TLOG_DEBUG("Enabling table replica")
                    .With("TableId", table->GetId())
                    .With("ReplicaId", replica->GetId());
                replica->SetState(ETableReplicaState::Enabling);
            } else {
                YT_TLOG_DEBUG("Disabling table replica")
                    .With("TableId", table->GetId())
                    .With("ReplicaId", replica->GetId());
                replica->SetState(ETableReplicaState::Disabling);
            }
        }

        const auto& hiveManager = Bootstrap_->GetHiveManager();
        for (auto tabletBase : table->Tablets()) {
            if (!tabletBase->IsActive()) {
                continue;
            }

            auto* tablet = tabletBase->As<TTablet>();
            auto* replicaInfo = tablet->GetReplicaInfo(replica);

            auto mailbox = hiveManager->GetMailbox(tablet->GetNodeEndpointId());
            TReqAlterTableReplica req;
            ToProto(req.mutable_tablet_id(), tablet->GetId());
            ToProto(req.mutable_replica_id(), replica->GetId());

            if (enabled) {
                std::optional<ETableReplicaState> newState;
                if (*enabled && replicaInfo->GetState() != ETableReplicaState::Enabled) {
                    newState = ETableReplicaState::Enabling;
                }
                if (!*enabled && replicaInfo->GetState() != ETableReplicaState::Disabled) {
                    newState = ETableReplicaState::Disabling;
                }
                if (newState) {
                    req.set_enabled(*newState == ETableReplicaState::Enabling);
                    StartReplicaTransition(tablet, replica, replicaInfo, *newState);
                }
            }

            if (mode) {
                req.set_mode(ToProto(*mode));
            }
            if (atomicity) {
                req.set_atomicity(ToProto(*atomicity));
            }
            if (preserveTimestamps) {
                req.set_preserve_timestamps(*preserveTimestamps);
            }

            hiveManager->PostMessage(mailbox, req);
        }

        if (enabled) {
            CheckTransitioningReplicaTablets(replica);
        }
    }

    void PrepareMount(
        TTabletOwnerBase* table,
        int firstTabletIndex,
        int lastTabletIndex,
        TTabletCellId hintCellId,
        const std::vector<TTabletCellId>& targetCellIds,
        bool freeze) override
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);
        YT_VERIFY(table->IsTrunk());

        table->ValidateMount();

        if (table->IsNative()) {
            const auto& securityManager = Bootstrap_->GetSecurityManager();
            securityManager->ValidatePermission(table, EPermission::Mount);
        }

        if (table->IsExternal()) {
            return;
        }

        auto validateCellBundle = [table] (const TTabletCell* cell) {
            if (cell->CellBundle() != table->GetTabletCellBundle()) {
                THROW_ERROR_EXCEPTION("Cannot mount tablets into cell %v since it belongs to bundle %Qv while the %v "
                    "is configured to use bundle %Qv",
                    cell->GetId(),
                    cell->CellBundle()->GetName(),
                    table->GetLowercaseObjectName(),
                    table->GetTabletCellBundle()->GetName());
            }
        };

        ParseTabletRangeOrThrow(table, &firstTabletIndex, &lastTabletIndex); // may throw

        if (hintCellId || !targetCellIds.empty()) {
            if (hintCellId && !targetCellIds.empty()) {
                THROW_ERROR_EXCEPTION("At most one of \"cell_id\" and \"target_cell_ids\" must be specified");
            }

            if (hintCellId) {
                auto hintCell = GetTabletCellOrThrow(hintCellId);
                validateCellBundle(hintCell);
            } else {
                int tabletCount = lastTabletIndex - firstTabletIndex + 1;
                if (!targetCellIds.empty() && std::ssize(targetCellIds) != tabletCount) {
                    THROW_ERROR_EXCEPTION("\"target_cell_ids\" must either be empty or contain exactly "
                        "\"last_tablet_index\" - \"first_tablet_index\" + 1 entries (%v != %v - %v + 1)",
                        targetCellIds.size(),
                        lastTabletIndex,
                        firstTabletIndex);
                }

                for (auto cellId : targetCellIds) {
                    auto targetCell = GetTabletCellOrThrow(cellId);
                    if (!IsCellActive(targetCell)) {
                        THROW_ERROR_EXCEPTION("Cannot mount tablet into cell %v since it is not active",
                            cellId);
                    }
                    validateCellBundle(targetCell);
                }
            }
        } else {
            ValidateHasHealthyCells(table->GetTabletCellBundle()); // may throw
        }

        const auto& allTablets = table->Tablets();

        for (int index = firstTabletIndex; index <= lastTabletIndex; ++index) {
            auto tabletBase = allTablets[index];
            tabletBase->ValidateMount(freeze);
        }

        if (IsTableType(table->GetType())) {
            PrepareMountTable(table->As<TTableNode>(), firstTabletIndex, lastTabletIndex);
        } else if (table->GetType() == EObjectType::HunkStorage) {
            PrepareMountHunkStorage(table->As<THunkStorageNode>());
        }

        ValidateTabletStaticMemoryUpdate(
            table,
            firstTabletIndex,
            lastTabletIndex);

        // Do after all validations.
        TabletActionManager_->TouchAffectedTabletActions(table, firstTabletIndex, lastTabletIndex, "mount_table");
    }

    void PrepareMountTable(
        TTableNode* table,
        int firstTabletIndex,
        int lastTabletIndex)
    {
        auto tableSettings = GetTableSettings(table);
        ValidateTableMountConfig(table, tableSettings.EffectiveMountConfig, GetDynamicConfig());

        const auto& tableManager = Bootstrap_->GetTableManager();
        auto schema = tableManager->GetHeavyTableSchemaSync(table->GetSchema());

        const auto& dynamicConfig = GetDynamicConfig();

        if (table->GetReplicationCardId()) {
            if (!table->IsSorted()) {
                if (table->GetCommitOrdering() != ECommitOrdering::Strong) {
                    THROW_ERROR_EXCEPTION("Ordered dynamic table bound for chaos replication should have %Qlv commit ordering",
                        ECommitOrdering::Strong);
                }

                if (!schema->FindColumn(TimestampColumnName)) {
                    THROW_ERROR_EXCEPTION("Ordered dynamic table bound for chaos replication should have %Qlv column",
                        TimestampColumnName);
                }

                for (const auto& tablet : table->Tablets()) {
                    if (const auto& replicationProgress = tablet->As<TTablet>()->ReplicationProgress();
                        !replicationProgress.Segments.empty())
                    {
                        ValidateOrderedTabletReplicationProgress(replicationProgress);
                    }
                }
            }

            auto bundle = table->GetTabletCellBundle();

            if (dynamicConfig->EnableClockCellTagValidationOnChaosReplicaMount && bundle->GetOptions()->ClockClusterTag == InvalidCellTag) {
                THROW_ERROR_EXCEPTION("Chaos replicas should be part of tablet cell bundle configured with relevant clock cell tag;"
                    " Please reconfigure bundle or move table to bundle properly configured with respect to clock source");
            }
        }

        for (const auto& column : schema->Columns()) {
            if (column.GetWireType() == EValueType::Null) {
                THROW_ERROR_EXCEPTION("Cannot mount table since it has column %Qv with value type %Qlv",
                    column.Name(),
                    EValueType::Null);
            }
        }

        if (auto backupState = table->GetAggregatedTabletBackupState();
            backupState != ETabletBackupState::None)
        {
            THROW_ERROR_EXCEPTION("Cannot mount table since it has invalid backup state %Qlv",
                backupState);
        }

        auto maxChunkCount = dynamicConfig->MaxChunksPerMountedTablet;
        auto maxChunkSize = dynamicConfig->MaxUnversionedChunkSize;
        auto maxBlockSize = tableSettings.EffectiveMountConfig->MaxUnversionedBlockSize;

        auto enableConstraintValidation = dynamicConfig->EnableUnversionedChunkConstraintValidation;
        const auto* authenticatedUser = Bootstrap_->GetSecurityManager()->GetAuthenticatedUser();
        if (auto* yson = authenticatedUser->FindAttribute("suppress_dynamic_table_chunk_size_validation")) {
            try {
                enableConstraintValidation &= !ConvertTo<bool>(*yson);
            } catch (const std::exception& ex) {
                YT_TLOG_WARNING("Failed to parse \"suppress_dynamic_table_chunk_size_validation\" attribute of an authenticated user")
                    .With("User", authenticatedUser->GetName())
                    .With(ex);
            }
        }

        TError error;
        for (int index = firstTabletIndex; index <= lastTabletIndex; ++index) {
            auto* tablet = table->Tablets()[index]->As<TTablet>();
            auto* chunkList = tablet->GetChunkList();
            auto chunkCount = chunkList->Statistics().ChunkCount;

            if (chunkCount > maxChunkCount) {
                THROW_ERROR_EXCEPTION("Cannot mount tablet %v since it has too many chunks",
                    tablet->GetId())
                    .With("chunk_count", chunkCount)
                    .With("max_chunks_per_mounted_tablet", maxChunkCount);
            }

            if (!table->IsPhysicallySorted()) {
                continue;
            }

            auto chunks = EnumerateChunksInChunkTree(chunkList);
            for (const auto& chunk : chunks) {
                if (IsTableChunkFormatVersioned(chunk->GetChunkFormat())) {
                    continue;
                }

                if (auto miscExt = chunk->ChunkMeta()->FindExtension<TMiscExt>();
                    miscExt &&
                        miscExt->has_is_compatible_with_dynamic_table_constraints() &&
                        !miscExt->is_compatible_with_dynamic_table_constraints())
                {
                    error = TError("Cannot mount tablet %v since chunk %v has too large row or value size",
                        tablet->GetId(),
                        chunk->GetId());
                }

                if (auto chunkMaxBlockSize = chunk->GetMaxBlockSize();
                    maxBlockSize.has_value() && chunkMaxBlockSize > *maxBlockSize)
                {
                    error = TError("Cannot mount tablet %v since it has chunks with too large block size",
                        tablet->GetId())
                        .With("chunk_max_block_size", chunkMaxBlockSize)
                        .With("max_unversioned_block_size", *maxBlockSize);
                }

                if (auto chunkCompressedDataSize = chunk->GetCompressedDataSize();
                    chunkCompressedDataSize > maxChunkSize)
                {
                    error = TError("Cannot mount tablet %v since it has too large chunks",
                        tablet->GetId())
                        .With("chunk_compressed_data_size", chunkCompressedDataSize)
                        .With("max_unversioned_chunk_size", maxChunkSize);
                }
            }
        }

        if (!error.IsOK()) {
            YT_TLOG_DEBUG("Validation of chunk constraints failed during table mount")
                .With("TableId", table->GetId())
                .With("User", authenticatedUser->GetName())
                .With(error);
            GetUserChunkConstraintValidationErrorCounter(authenticatedUser->GetName()).Increment();
            THROW_ERROR_EXCEPTION_IF(enableConstraintValidation, error);
        }
    }

    void PrepareMountHunkStorage(THunkStorageNode* hunkStorage)
    {
        Y_UNUSED(ValidateAndGetHunkStorageSettings(hunkStorage));
    }

    void Mount(
        TTabletOwnerBase* table,
        const TYPath& path,
        int firstTabletIndex,
        int lastTabletIndex,
        TTabletCellId hintCellId,
        const std::vector<TTabletCellId>& targetCellIds,
        bool freeze,
        TTimestamp mountTimestamp) override
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);
        YT_VERIFY(table->IsTrunk());

        if (table->IsExternal()) {
            UpdateTabletState(table);
            return;
        }

        TTabletCell* hintCell = nullptr;
        if (hintCellId) {
            hintCell = FindTabletCell(hintCellId);
        }

        table->SetMountPath(path);

        const auto& allTablets = table->Tablets();

        ParseTabletRange(table, &firstTabletIndex, &lastTabletIndex);

        std::vector<std::pair<TTabletBase*, TTabletCell*>> assignment;

        if (!targetCellIds.empty()) {
            for (int index = firstTabletIndex; index <= lastTabletIndex; ++index) {
                auto tablet = allTablets[index];
                if (!tablet->GetCell()) {
                    auto* cell = FindTabletCell(targetCellIds[index - firstTabletIndex]);
                    assignment.emplace_back(tablet, cell);
                }
            }
        } else {
            std::vector<TTabletBaseRawPtr> tabletsToMount;
            for (int index = firstTabletIndex; index <= lastTabletIndex; ++index) {
                auto tablet = allTablets[index];
                if (!tablet->GetCell()) {
                    tabletsToMount.push_back(tablet);
                }
            }

            assignment = ComputeTabletAssignment(
                table,
                hintCell,
                std::move(tabletsToMount),
                GetDynamicConfig()->TabletDataSizeFootprint);
        }

        auto tableSettings = GetTabletOwnerSettings(
            table,
            Bootstrap_->GetObjectManager(),
            Bootstrap_->GetChunkManager(),
            GetDynamicConfig());
        auto serializedTableSettings = SerializeTabletOwnerSettings(tableSettings);

        DoMountTablets(
            table,
            serializedTableSettings,
            assignment,
            freeze,
            /*useRetainedPreloadedChunks*/ false,
            mountTimestamp);

        UpdateTabletState(table);
    }

    void PrepareUnmount(
        TTabletOwnerBase* table,
        bool force,
        int firstTabletIndex,
        int lastTabletIndex) override
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);
        YT_VERIFY(table->IsTrunk());

        table->ValidateUnmount();

        if (table->IsNative()) {
            const auto& securityManager = Bootstrap_->GetSecurityManager();
            securityManager->ValidatePermission(table, EPermission::Mount);
        }

        if (table->IsExternal()) {
            return;
        }

        ParseTabletRangeOrThrow(table, &firstTabletIndex, &lastTabletIndex); // may throw

        if (!force) {
            for (int index = firstTabletIndex; index <= lastTabletIndex; ++index) {
                auto tablet = table->Tablets()[index];
                tablet->ValidateUnmount();
            }
        }

        // Do after all validations.
        TabletActionManager_->TouchAffectedTabletActions(table, firstTabletIndex, lastTabletIndex, "unmount_table");
    }

    void Unmount(
        TTabletOwnerBase* table,
        bool force,
        int firstTabletIndex,
        int lastTabletIndex) override
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);
        YT_VERIFY(table->IsTrunk());

        if (table->IsExternal()) {
            UpdateTabletState(table);
            return;
        }

        ParseTabletRange(table, &firstTabletIndex, &lastTabletIndex);

        DoUnmount(table, force, firstTabletIndex, lastTabletIndex, /*onDestroy*/ false);
        UpdateTabletState(table);
    }

    void PrepareRemount(
        TTabletOwnerBase* table,
        int firstTabletIndex,
        int lastTabletIndex) override
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);
        YT_VERIFY(table->IsTrunk());

        table->ValidateRemount();

        if (table->IsNative()) {
            const auto& securityManager = Bootstrap_->GetSecurityManager();
            securityManager->ValidatePermission(table, EPermission::Mount);
        }

        if (table->IsExternal()) {
            return;
        }

        ParseTabletRangeOrThrow(table, &firstTabletIndex, &lastTabletIndex); // may throw

        if (IsTableType(table->GetType())) {
            PrepareRemountTable(table->As<TTableNode>(), firstTabletIndex, lastTabletIndex);
        }
    }

    void PrepareRemountTable(
        TTableNode* table,
        int /*firstTabletIndex*/,
        int lastTabletIndex)
    {
        if (!table->IsSorted() && table->GetReplicationCardId() && lastTabletIndex != std::ssize(table->Tablets()) - 1) {
            THROW_ERROR_EXCEPTION("Invalid last tablet index: expected %v, got %v",
                std::ssize(table->Tablets()) - 1,
                lastTabletIndex);
        }

        auto tableSettings = GetTableSettings(table);
        ValidateTableMountConfig(table, tableSettings.EffectiveMountConfig, GetDynamicConfig());
    }

    void Remount(
        TTabletOwnerBase* table,
        int firstTabletIndex,
        int lastTabletIndex) override
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);
        YT_VERIFY(table->IsTrunk());

        if (table->IsExternal()) {
            UpdateTabletState(table);
            return;
        }

        ParseTabletRange(table, &firstTabletIndex, &lastTabletIndex);

        auto resourceUsageBefore = table->GetTabletResourceUsage();

        DoRemount(table, firstTabletIndex, lastTabletIndex);

        if (resourceUsageBefore != table->GetTabletResourceUsage()) {
            YT_TLOG_ALERT("Tablet resource usage changed during table remount")
                .With("TableId", table->GetId())
                .With("UsageBefore", resourceUsageBefore)
                .With("UsageAfter", table->GetTabletResourceUsage());
        }
        UpdateResourceUsage(table, table->GetTabletResourceUsage() - resourceUsageBefore);
    }

    void PrepareFreeze(
        TTabletOwnerBase* table,
        int firstTabletIndex,
        int lastTabletIndex) override
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);
        YT_VERIFY(table->IsTrunk());

        table->ValidateFreeze();

        if (table->IsNative()) {
            const auto& securityManager = Bootstrap_->GetSecurityManager();
            securityManager->ValidatePermission(table, EPermission::Mount);
        }

        if (table->IsExternal()) {
            return;
        }

        ParseTabletRangeOrThrow(table, &firstTabletIndex, &lastTabletIndex); // may throw

        for (int index = firstTabletIndex; index <= lastTabletIndex; ++index) {
            auto tablet = table->Tablets()[index];
            tablet->ValidateFreeze();
        }

        // Do after all validations.
        TabletActionManager_->TouchAffectedTabletActions(table, firstTabletIndex, lastTabletIndex, "freeze_table");
    }

    void Freeze(
        TTabletOwnerBase* table,
        int firstTabletIndex,
        int lastTabletIndex) override
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);
        YT_VERIFY(table->IsTrunk());

        if (table->IsExternal()) {
            UpdateTabletState(table);
            return;
        }

        ParseTabletRange(table, &firstTabletIndex, &lastTabletIndex);

        for (int index = firstTabletIndex; index <= lastTabletIndex; ++index) {
            auto tablet = table->Tablets()[index];
            DoFreezeTablet(tablet);
        }

        UpdateTabletState(table);
    }

    void PrepareUnfreeze(
        TTabletOwnerBase* table,
        int firstTabletIndex,
        int lastTabletIndex) override
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);
        YT_VERIFY(table->IsTrunk());

        table->ValidateUnfreeze();

        if (table->IsNative()) {
            const auto& securityManager = Bootstrap_->GetSecurityManager();
            securityManager->ValidatePermission(table, EPermission::Mount);
        }

        if (table->IsExternal()) {
            return;
        }

        ParseTabletRangeOrThrow(table, &firstTabletIndex, &lastTabletIndex); // may throw

        for (int index = firstTabletIndex; index <= lastTabletIndex; ++index) {
            auto tablet = table->Tablets()[index];
            tablet->ValidateUnfreeze();
        }

        // Do after all validations.
        TabletActionManager_->TouchAffectedTabletActions(table, firstTabletIndex, lastTabletIndex, "unfreeze_table");
    }

    void Unfreeze(
        TTabletOwnerBase* table,
        int firstTabletIndex,
        int lastTabletIndex) override
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);
        YT_VERIFY(table->IsTrunk());

        if (table->IsExternal()) {
            UpdateTabletState(table);
            return;
        }

        ParseTabletRange(table, &firstTabletIndex, &lastTabletIndex);

        for (int index = firstTabletIndex; index <= lastTabletIndex; ++index) {
            auto tablet = table->Tablets()[index];
            DoUnfreezeTablet(tablet);
        }

        UpdateTabletState(table);
    }

    void PrepareReshard(
        TTabletOwnerBase* table,
        int firstTabletIndex,
        int lastTabletIndex,
        int newTabletCount,
        const std::vector<TLegacyOwningKey>& pivotKeys,
        const std::vector<i64>& trimmedRowCounts,
        const std::vector<i64>& cumulativeDataWeights,
        bool create = false) override
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);
        YT_VERIFY(table->IsTrunk());

        table->ValidateReshard(
            Bootstrap_,
            firstTabletIndex,
            lastTabletIndex,
            newTabletCount,
            pivotKeys,
            trimmedRowCounts,
            cumulativeDataWeights);

        if (!create && !table->IsForeign()) {
            const auto& securityManager = Bootstrap_->GetSecurityManager();
            securityManager->ValidatePermission(table, EPermission::Mount);
        }

        if (create) {
            int oldTabletCount = table->IsExternal() ? 0 : 1;
            ValidateResourceUsageIncrease(
                table,
                TTabletResources().SetTabletCount(newTabletCount - oldTabletCount));
        }

        if (table->IsExternal()) {
            return;
        }

        // Now check against tablets.
        // This is a job of secondary master in a two-phase commit.
        // Should not throw when table is created.

        const auto& tablets = table->Tablets();
        for (auto contentType : TEnumTraits<EChunkListContentType>::GetDomainValues()) {
            if (auto* chunkList = table->GetChunkList(contentType)) {
                YT_VERIFY(tablets.size() == chunkList->Children().size());
            }
        }

        ParseTabletRangeOrThrow(table, &firstTabletIndex, &lastTabletIndex); // may throw

        int oldTabletCount = lastTabletIndex - firstTabletIndex + 1;

        if (tablets.size() - oldTabletCount + newTabletCount > MaxTabletCount) {
            THROW_ERROR_EXCEPTION("Tablet count cannot exceed the limit of %v",
                MaxTabletCount);
        }

        ValidateResourceUsageIncrease(
            table,
            TTabletResources().SetTabletCount(newTabletCount - oldTabletCount));

        for (int index = firstTabletIndex; index <= lastTabletIndex; ++index) {
            auto tablet = tablets[index];
            tablet->ValidateReshard();
        }

        if (newTabletCount < oldTabletCount) {
            for (int index = firstTabletIndex + newTabletCount; index < firstTabletIndex + oldTabletCount; ++index) {
                auto tablet = tablets[index];
                tablet->ValidateReshardRemove();
            }
        }

        if (IsTableType(table->GetType())) {
            i64 maxReshardComplexity = GetDynamicConfig()->MaxReshardComplexity;

            i64 chunkCount = 0;
            for (int index = firstTabletIndex; index <= lastTabletIndex; ++index) {
                auto* tablet = table->Tablets()[index]->As<TTablet>();

                chunkCount += tablet->GetChunkList()->Statistics().ChunkCount;
            }

            i64 keyColumnCount = table->As<TTableNode>()->GetSchema()->AsCompactTableSchema()->GetKeyColumnCount();

            i64 complexity = keyColumnCount * chunkCount;

            if (complexity >= maxReshardComplexity) {
                THROW_ERROR_EXCEPTION("Reshard complexity exceeds maximum allowed complexity, reshard table gradually")
                    .With("chunk_count", chunkCount)
                    .With("key_column_count", keyColumnCount)
                    .With("reshard_complexity", complexity)
                    .With("max_reshard_complexity", maxReshardComplexity);
            }
        }

        // Do after all validations.
        if (IsTableType(table->GetType())) {
            TabletActionManager_->TouchAffectedTabletActions(table, firstTabletIndex, lastTabletIndex, "reshard_table");
        }
    }

    void PrepareAlter(TTableNode* table, bool dynamic) override
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);
        YT_VERIFY(table->IsTrunk());

        if (table->IsNative()) {
            if (table->GetSchema()->AsCompactTableSchema()->HasNontrivialSchemaModification()) {
                THROW_ERROR_EXCEPTION("Cannot alter table with nontrivial schema modification");
            }

            if (table->IsPhysicallyLog()) {
                THROW_ERROR_EXCEPTION("Cannot alter table of type %Qlv", table->GetType());
            }

            const auto& tableManager = Bootstrap_->GetTableManager();
            const auto& config = Bootstrap_->GetConfigManager()->GetConfig();
            auto schema = tableManager->GetHeavyTableSchemaSync(table->GetSchema());
            ValidateTableSchemaAlter(tableManager, config, table, *schema, *schema, dynamic);
        }

        if (dynamic) {
            ValidateMakeTableDynamic(table);
        } else {
            ValidateMakeTableStatic(table);
        }
    }

    void Reshard(
        TTabletOwnerBase* table,
        int firstTabletIndex,
        int lastTabletIndex,
        int newTabletCount,
        const std::vector<TLegacyOwningKey>& pivotKeys,
        const std::vector<i64>& trimmedRowCounts,
        const std::vector<i64>& cumulativeDataWeights) override
    {
        if (table->IsExternal()) {
            UpdateTabletState(table);
            return;
        }

        DoReshard(
            table,
            firstTabletIndex,
            lastTabletIndex,
            newTabletCount,
            pivotKeys,
            trimmedRowCounts,
            cumulativeDataWeights);

        UpdateTabletState(table);
    }

    void Alter(TTableNode* table, bool dynamic) override
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);
        YT_VERIFY(table->IsTrunk());

        bool wasTrackedQueueObject = table->IsTrackedQueueObject();

        if (dynamic) {
            MakeTableDynamic(
                table,
                /*trimmedRowCount*/ 0,
                /*cumulativeDataWeight*/ 0);
        } else {
            MakeTableStatic(table);
        }

        bool isTrackedQueueObject = table->IsTrackedQueueObject();
        if (isTrackedQueueObject != wasTrackedQueueObject) {
            const auto& tableManager = Bootstrap_->GetTableManager();
            if (isTrackedQueueObject) {
                tableManager->RegisterQueue(table);
            } else {
                tableManager->UnregisterQueue(table);
            }
        }
    }

    void CancelTabletTransition(TTablet* tablet) override
    {
        auto* table = tablet->GetTable();
        const auto& securityManager = Bootstrap_->GetSecurityManager();
        securityManager->ValidatePermission(table, EPermission::Mount);

        switch (tablet->GetState()) {
            case ETabletState::Mounting:
            case ETabletState::FrozenMounting:
            case ETabletState::Unfreezing:
                THROW_ERROR_EXCEPTION("Cannot cancel transition of tablet %v in state %Qlv",
                    tablet->GetId(),
                    tablet->GetState());
                break;

            case ETabletState::Freezing:
            case ETabletState::Unmounting:
                break;

            default:
                YT_TLOG_DEBUG("Attempted to cancel transition of tablet in inappropriate state, ignored")
                    .With("TabletId", tablet->GetId())
                    .With("State", tablet->GetState());
                return;
        }

        tablet->ValidateNotSmoothlyMoved("Cannot cancel transition");

        const auto& hiveManager = Bootstrap_->GetHiveManager();

        if (auto action = tablet->GetAction()) {
            tablet->SetAction(nullptr);
            auto& tablets = action->Tablets();
            auto it = std::find(tablets.begin(), tablets.end(), tablet);
            YT_VERIFY(it != tablets.end());
            tablets.erase(it);

            TabletActionManager_->OnTabletActionDisturbed(
                action,
                TError("Tablet transition was canceled by user request")
                    .With("tablet_id", tablet->GetId()));
        }

        NTabletNode::NProto::TReqCancelTabletTransition req;
        ToProto(req.mutable_tablet_id(), tablet->GetId());

        if (IsDynamicStoreReadEnabled(table, GetDynamicConfig())) {
            CreateAndAttachDynamicStores(tablet, &req);
        }

        YT_TLOG_DEBUG("Canceling tablet transition")
            .With("TabletId", tablet->GetId())
            .With("TableId", table->GetId())
            .With("State", tablet->GetState())
            .WithFormat("MountRevision", "%x", tablet->Servant().GetMountRevision());

        auto mailbox = hiveManager->GetMailbox(tablet->GetNodeEndpointId());
        hiveManager->PostMessage(mailbox, req);
    }

    void SetCustomRuntimeData(TTableNode* table, NYson::TYsonString data) override
    {
        if (table->IsExternal()) {
            return;
        }

        const auto& hiveManager = Bootstrap_->GetHiveManager();

        for (auto tablet : table->Tablets()) {
            if (tablet->GetState() == ETabletState::Unmounted) {
                continue;
            }

            auto mailbox = hiveManager->GetMailbox(tablet->GetNodeEndpointId());
            TReqSetCustomRuntimeData req;
            ToProto(req.mutable_tablet_id(), tablet->GetId());
            if (data) {
                req.set_custom_runtime_data(ToProto(data));
            }
            hiveManager->PostMessage(mailbox, req);
        }
    }

    void DestroyTabletOwner(TTabletOwnerBase* table) override
    {
        const auto& objectManager = Bootstrap_->GetObjectManager();

        if (!table->Tablets().empty()) {
            int firstTabletIndex = 0;
            int lastTabletIndex = std::ssize(table->Tablets()) - 1;

            TabletActionManager_->TouchAffectedTabletActions(table, firstTabletIndex, lastTabletIndex, "remove");

            DoUnmount(
                table,
                /*force*/ true,
                firstTabletIndex,
                lastTabletIndex,
                /*onDestroy*/ true);

            for (auto tablet : table->Tablets()) {
                tablet->SetOwner(nullptr);
                YT_VERIFY(tablet->GetState() == ETabletState::Unmounted);
                objectManager->UnrefObject(tablet);
            }

            YT_VERIFY(!table->IsExternal());

            auto bundle = table->GetTabletCellBundle();
            bundle->UpdateResourceUsage(-table->GetTabletResourceUsage());

            table->MutableTablets().clear();

            // NB: Security manager has already been informed when node's account was reset.
        }

        if (table->GetType() == EObjectType::ReplicatedTable) {
            auto* replicatedTable = table->As<TReplicatedTableNode>();
            for (auto replica : GetValuesSortedByKey(replicatedTable->Replicas())) {
                objectManager->UnrefObject(replica);
            }
            YT_VERIFY(replicatedTable->Replicas().empty());
        }

        const auto& transactionManager = Bootstrap_->GetTransactionManager();

        if (IsTableType(table->GetType())) {
            auto* typedTable = table->As<TTableNode>();
            for (auto [transactionId, lock] : typedTable->DynamicTableLocks()) {
                auto* transaction = transactionManager->FindTransaction(transactionId);
                if (!IsObjectAlive(transaction)) {
                    continue;
                }

                transaction->BulkInsertState().LockedDynamicTables().erase(typedTable);
            }

            if (auto replicationCollocation = typedTable->GetReplicationCollocation()) {
                YT_VERIFY(table->GetType() == EObjectType::ReplicatedTable);
                const auto& tableManager = Bootstrap_->GetTableManager();
                tableManager->RemoveTableFromCollocation(typedTable, replicationCollocation);
            }
        }
    }

    void MergeTable(TTableNode* originatingNode, TTableNode* branchedNode) override
    {
        YT_VERIFY(originatingNode->IsTrunk());

        auto updateMode = branchedNode->GetUpdateMode();
        if (updateMode == EUpdateMode::Append) {
            TabletChunkManager_->CopyChunkListsIfShared(originatingNode, 0, originatingNode->Tablets().size() - 1);
        }

        TChunkLists originatingChunkLists;
        TChunkLists branchedChunkLists;
        for (auto contentType : TEnumTraits<EChunkListContentType>::GetDomainValues()) {
            originatingChunkLists[contentType] = originatingNode->GetChunkList(contentType);
            branchedChunkLists[contentType] = branchedNode->GetChunkList(contentType);
        }

        auto* transaction = branchedNode->GetTransaction();

        YT_VERIFY(originatingNode->IsPhysicallySorted());

        const auto& chunkManager = Bootstrap_->GetChunkManager();
        const auto& hiveManager = Bootstrap_->GetHiveManager();
        const auto& transactionManager = Bootstrap_->GetTransactionManager();

        transaction->BulkInsertState().LockedDynamicTables().erase(originatingNode);

        i64 totalMemorySizeDelta = 0;

        // Deaccumulate old tablet statistics.
        for (int index = 0; index < std::ssize(originatingNode->Tablets()); ++index) {
            auto tablet = originatingNode->Tablets()[index];

            auto tabletStatistics = tablet->GetTabletStatistics();
            originatingNode->DiscountTabletStatistics(tabletStatistics);

            if (tablet->GetState() != ETabletState::Unmounted) {
                totalMemorySizeDelta -= tablet->GetTabletStaticMemorySize();

                auto* cell = tablet->GetCell();
                cell->GossipStatistics().Local() -= tabletStatistics;
            }
        }

        // Replace root chunk list.
        if (updateMode == EUpdateMode::Overwrite) {
            for (auto contentType : TEnumTraits<EChunkListContentType>::GetDomainValues()) {
                originatingChunkLists[contentType]->RemoveOwningNode(originatingNode);
                branchedChunkLists[contentType]->AddOwningNode(originatingNode);
                originatingNode->SetChunkList(contentType, branchedChunkLists[contentType]);
            }
        }

        // Merge tablet chunk lists and accumulate new tablet statistics.
        for (int index = 0; index < std::ssize(branchedChunkLists[EChunkListContentType::Main]->Children()); ++index) {
            auto* tablet = originatingNode->Tablets()[index]->As<TTablet>();
            if (updateMode == EUpdateMode::Overwrite) {
                AbandonDynamicStores(tablet);
            }

            std::vector<TChunkTreeRawPtr> stores;
            for (auto contentType : TEnumTraits<EChunkListContentType>::GetDomainValues()) {
                if (updateMode == EUpdateMode::Append && contentType == EChunkListContentType::Hunk) {
                    continue;
                }

                auto* appendChunkList = branchedChunkLists[contentType]->Children()[index]->AsChunkList();
                auto* tabletChunkList = originatingChunkLists[contentType]->Children()[index]->AsChunkList();

                if (updateMode == EUpdateMode::Append) {
                    // COMPAT(dave11ar): Remove when all branched append chunk lists will be in new format.
                    if (appendChunkList->IsNewAppendTabletChunkList()) {
                        appendChunkList = appendChunkList->GetAppendTabletChunkLists().AppendDeltaChunkList;
                    }

                    if (!appendChunkList->Children().empty()) {
                        chunkManager->AttachToChunkList(tabletChunkList, {appendChunkList});
                    }
                }

                if (tablet->GetState() != ETabletState::Unmounted &&
                    contentType == EChunkListContentType::Main)
                {
                    EnumerateStoresInChunkTree(appendChunkList, &stores);

                    if (originatingNode->GetInMemoryMode() != EInMemoryMode::None) {
                        auto& nodeStatistics = tablet->NodeStatistics();
                        nodeStatistics.set_preload_pending_store_count(updateMode == EUpdateMode::Append
                            ? nodeStatistics.preload_pending_store_count() + ssize(stores)
                            : ssize(stores));
                    }
                }
            }

            auto newStatistics = tablet->GetTabletStatistics();
            originatingNode->AccountTabletStatistics(newStatistics);

            if (tablet->GetState() == ETabletState::Unmounted) {
                continue;
            }

            totalMemorySizeDelta += tablet->GetTabletStaticMemorySize();

            if (updateMode == EUpdateMode::Overwrite) {
                tablet->SetStoresUpdatePreparedTransaction(nullptr);
            }

            auto* cell = tablet->GetCell();
            cell->GossipStatistics().Local() += newStatistics;

            TReqUnlockTablet req;
            ToProto(req.mutable_tablet_id(), tablet->GetId());
            ToProto(req.mutable_transaction_id(), transaction->GetId());
            req.set_commit_timestamp(static_cast<i64>(
                transactionManager->GetTimestampHolderTimestamp(transaction->GetId()).Underlying()));
            req.set_update_mode(ToProto(updateMode));

            i64 startingRowIndex = 0;
            for (auto store : stores) {
                auto* descriptor = req.add_stores_to_add();
                FillStoreDescriptor(originatingNode, store, descriptor, &startingRowIndex);
            }

            if (updateMode == EUpdateMode::Overwrite &&
                IsDynamicStoreReadEnabled(originatingNode, GetDynamicConfig()))
            {
                switch (tablet->GetState()) {
                    case ETabletState::Mounted:
                    case ETabletState::Mounting:
                    case ETabletState::Freezing:
                    case ETabletState::Unfreezing:
                    case ETabletState::Unmounting:
                        CreateAndAttachDynamicStores(tablet, &req);
                        break;

                    default:
                        break;
                }
            }

            auto mailbox = hiveManager->GetMailbox(tablet->GetNodeEndpointId());
            hiveManager->PostMessage(mailbox, req);
        }

        // The rest of TChunkOwner::DoMerge later unconditionally replaces statistics of
        // originating node with the ones of branched node. Since dynamic stores are already
        // attached, we have to account them this way.
        branchedNode->SnapshotStatistics() = {};
        branchedNode->SnapshotStatistics() += originatingNode->GetChunkList()->Statistics().ToDataStatistics();
        branchedNode->SnapshotStatistics() += originatingNode->GetHunkChunkList()->HunkStatistics().ToDataStatistics();

        auto resourceUsageDelta = TTabletResources()
            .SetTabletStaticMemory(totalMemorySizeDelta);

        UpdateResourceUsage(originatingNode, resourceUsageDelta);

        originatingNode->RemoveDynamicTableLock(transaction->GetId());

        if (updateMode == EUpdateMode::Append) {
            chunkManager->ClearChunkList(branchedChunkLists[EChunkListContentType::Main]);
        }
    }

    TGuid GenerateTabletBalancerCorrelationId() const
    {
        auto* mutationContext = GetCurrentMutationContext();
        const auto& generator = mutationContext->RandomGenerator();
        ui64 lo = generator->Generate<ui64>();
        ui64 hi = generator->Generate<ui64>();
        return TGuid(lo, hi);
    }

    TTabletActionId SpawnTabletAction(const TReshardDescriptor& descriptor)
    {
        std::vector<TTabletId> tabletIds;
        for (const auto& tablet : descriptor.Tablets) {
            tabletIds.push_back(tablet->GetId());
        }

        auto* tablet = descriptor.Tablets[0];
        YT_VERIFY(tablet->GetType() == EObjectType::Tablet);

        auto* table = descriptor.Tablets[0]->As<TTablet>()->GetTable();

        auto correlationId = GenerateTabletBalancerCorrelationId();

        YT_TLOG_DEBUG("Automatically resharding tablets")
            .With("TableId", table->GetId())
            .With("TabletIds", tabletIds)
            .With("NewTabletCount", descriptor.TabletCount)
            .With("TotalSize", descriptor.DataSize)
            .With("Bundle", table->GetTabletCellBundle()->GetName())
            .With("TabletBalancerCorrelationId", correlationId)
            .With("Sync", true);

        const auto& tablets = descriptor.Tablets;
        try {
            auto* action = TabletActionManager_->CreateTabletAction(
                TObjectId{},
                ETabletActionKind::Reshard,
                std::vector<TTabletBaseRawPtr>(tablets.begin(), tablets.end()),
                /*cells*/ {},
                /*pivotKeys*/ {},
                descriptor.TabletCount,
                TCreateTabletActionOptions{
                    .CorrelationId = correlationId,
                });
            return action->GetId();
        } catch (const std::exception& ex) {
            YT_TLOG_DEBUG("Failed to create tablet action during sync reshard")
                .With("TabletBalancerCorrelationId", correlationId)
                .With(ex);
            return NullObjectId;
        }
    }

    TTabletActionId SpawnTabletAction(const TTabletMoveDescriptor& descriptor)
    {
        auto* tablet = descriptor.Tablet;
        YT_VERIFY(tablet->GetType() == EObjectType::Tablet);

        auto* table = tablet->GetTable();

        auto correlationId = GenerateTabletBalancerCorrelationId();

        YT_TLOG_DEBUG("Moving tablet during cell balancing")
            .With("TableId", table->GetId())
            .With("InMemoryMode", table->GetInMemoryMode())
            .With("TabletId", descriptor.Tablet->GetId())
            .With("SrcCellId", descriptor.Tablet->GetCell()->GetId())
            .With("DstCellId", descriptor.TabletCellId)
            .With("Bundle", table->GetTabletCellBundle()->GetName())
            .With("TabletBalancerCorrelationId", correlationId)
            .With("Sync", true);

        try {
            auto* action = TabletActionManager_->CreateTabletAction(
                TObjectId{},
                ETabletActionKind::Move,
                {tablet},
                {GetTabletCellOrThrow(descriptor.TabletCellId)},
                /*pivotKeys*/ {},
                /*tabletCount*/ std::nullopt,
                TCreateTabletActionOptions{
                    .CorrelationId = correlationId,
                });
            return action->GetId();
        } catch (const std::exception& ex) {
            YT_TLOG_DEBUG("Failed to create tablet action during sync cells balancing")
                .With("TabletBalancerCorrelationId", correlationId);
            return NullObjectId;
        }
    }

    std::vector<TTabletActionId> SyncBalanceCells(
        TTabletCellBundle* bundle,
        const std::optional<std::vector<TTableNode*>>& tables,
        bool keepActions) override
    {
        if (bundle->GetActiveTabletActionCount() > 0) {
            THROW_ERROR_EXCEPTION("Bundle is already being balanced, try again later");
        }

        std::optional<THashSet<const TTableNode*>> tablesSet;
        if (tables) {
            tablesSet = THashSet<const TTableNode*>(tables->begin(), tables->end());
        }

        auto descriptors = ReassignInMemoryTablets(
            bundle,
            tablesSet,
            /*ignoreConfig*/ true);

        std::vector<TTabletActionId> actionIds;
        actionIds.reserve(descriptors.size());
        for (const auto& descriptor : descriptors) {
            if (auto actionId = SpawnTabletAction(descriptor)) {
                actionIds.push_back(actionId);
            }
        }

        if (keepActions) {
            SetSyncTabletActionsKeepalive(actionIds);
        }

        return actionIds;
    }

    std::vector<TTabletActionId> SyncBalanceTablets(
        TTableNode* table,
        bool keepActions) override
    {
        ValidateSyncBalanceTablets(table);

        for (const auto& tablet : table->Tablets()) {
            if (tablet->GetAction()) {
                THROW_ERROR_EXCEPTION("Table is already being balanced, try again later")
                    .With("tablet_id", tablet->GetId());
            }
        }

        std::vector<TTablet*> tablets;
        tablets.reserve(table->Tablets().size());
        for (auto tablet : table->Tablets()) {
            tablets.push_back(tablet->As<TTablet>());
        }

        TTabletBalancerContext context;
        auto descriptors = MergeSplitTabletsOfTable(
            tablets,
            &context);

        std::vector<TTabletActionId> actionIds;
        actionIds.reserve(descriptors.size());
        for (const auto& descriptor : descriptors) {
            if (auto actionId = SpawnTabletAction(descriptor)) {
                actionIds.push_back(actionId);
            }
        }

        if (keepActions) {
            SetSyncTabletActionsKeepalive(actionIds);
        }

        return actionIds;
    }

    void ValidateSyncBalanceTablets(TTableNode* table)
    {
        if (!table->IsDynamic()) {
            THROW_ERROR_EXCEPTION("Cannot reshard a static table");
        }

        if (table->IsPhysicallyLog()) {
            THROW_ERROR_EXCEPTION("Cannot automatically reshard table of type %Qlv",
                table->GetType());
        }
    }

    void ValidateCloneTabletOwner(
        TTabletOwnerBase* sourceNode,
        ENodeCloneMode mode,
        TAccount* account) override
    {
        if (sourceNode->IsForeign()) {
            return;
        }

        auto* trunkSourceNode = sourceNode->GetTrunkNode();

        ValidateNodeCloneMode(trunkSourceNode, mode);

        if (auto cellBundle = trunkSourceNode->GetTabletCellBundle()) {
            ValidateObjectActive(cellBundle.Get());
        }

        ValidateResourceUsageIncrease(
            trunkSourceNode,
            TTabletResources().SetTabletCount(
                trunkSourceNode->GetTabletResourceUsage().GetTabletCount()),
            account);
    }

    void ValidateSerializeTabletOwner(
        TTabletOwnerBase* sourceNode,
        ENodeCloneMode mode) override
    {
        YT_VERIFY(sourceNode->IsNative());

        auto* trunkSourceNode = sourceNode->GetTrunkNode();
        if (auto cellBundle = trunkSourceNode->GetTabletCellBundle()) {
            ValidateObjectActive(cellBundle.Get());
        }

        if (IsTableType(sourceNode->GetType())) {
            ValidateSerializeTable(sourceNode->As<TTableNode>(), mode);
        } else {
            YT_ABORT();
        }
    }

    void ValidateSerializeTable(
        TTableNode* sourceTable,
        ENodeCloneMode mode)
    {
        auto* trunkSourceTable = sourceTable->GetTrunkNode();
        ValidateNodeCloneMode(trunkSourceTable, mode);
    }

    void CloneTabletOwner(
        TTabletOwnerBase* sourceNode,
        TTabletOwnerBase* clonedNode,
        ENodeCloneMode mode) override
    {
        if (IsTableType(sourceNode->GetType())) {
            CloneTable(
                sourceNode->As<TTableNode>(),
                clonedNode->As<TTableNode>(),
                mode);
        } else {
            YT_ABORT();
        }
    }

    void CloneTable(
        TTableNode* sourceTable,
        TTableNode* clonedTable,
        ENodeCloneMode mode)
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);
        YT_VERIFY(sourceTable->IsExternal() == clonedTable->IsExternal());

        auto* trunkSourceTable = sourceTable->GetTrunkNode();
        auto* trunkClonedTable = clonedTable; // sic!
        bool isBackupAction = mode == ENodeCloneMode::Backup || mode == ENodeCloneMode::Restore;

        SetTabletCellBundle(clonedTable, trunkSourceTable->GetTabletCellBundle());

        if (!sourceTable->IsDynamic()) {
            return;
        }

        if (mode == ENodeCloneMode::Backup) {
            trunkClonedTable->SetBackupState(ETableBackupState::BackupCompleted);
        } else if (mode == ENodeCloneMode::Restore) {
            trunkClonedTable->SetBackupState(ETableBackupState::None);
        } else {
            trunkClonedTable->SetBackupState(trunkSourceTable->GetTrunkNode()->GetBackupState());
        }

        if (sourceTable->IsExternal()) {
            return;
        }

        YT_VERIFY(!trunkSourceTable->Tablets().empty());
        YT_VERIFY(trunkClonedTable->Tablets().empty());

        try {
            switch (mode) {
                case ENodeCloneMode::Copy:
                    sourceTable->ValidateAllTabletsFrozenOrUnmounted("Cannot copy dynamic table");
                    break;

                case ENodeCloneMode::Move:
                    sourceTable->ValidateAllTabletsUnmounted("Cannot move dynamic table");
                    break;

                case ENodeCloneMode::Backup:
                case ENodeCloneMode::Restore:
                    break;

                default:
                    YT_ABORT();
            }
        } catch (const std::exception& ex) {
            YT_TLOG_ALERT("Error cloning table")
                .With("TableId", sourceTable->GetId())
                .With("AuthenticationIdentity", NRpc::GetCurrentAuthenticationIdentity())
                .With(ex);
        }

        // Undo the harm done in TChunkOwnerTypeHandler::DoClone.
        auto fakeClonedRootChunkLists = trunkClonedTable->GetChunkLists();
        for (auto* fakeClonedRootChunkList : fakeClonedRootChunkLists) {
            fakeClonedRootChunkList->RemoveOwningNode(trunkClonedTable);
        }

        const auto& sourceTablets = trunkSourceTable->Tablets();
        YT_VERIFY(!sourceTablets.empty());
        auto& clonedTablets = trunkClonedTable->MutableTablets();
        YT_VERIFY(clonedTablets.empty());

        const auto& chunkManager = Bootstrap_->GetChunkManager();

        TChunkLists clonedRootChunkLists;
        for (auto contentType : TEnumTraits<EChunkListContentType>::GetDomainValues()) {
            auto* fakeClonedRootChunkList = fakeClonedRootChunkLists[contentType];
            auto* clonedRootChunkList = chunkManager->CreateChunkList(fakeClonedRootChunkList->GetKind());
            clonedRootChunkLists[contentType] = clonedRootChunkList;

            trunkClonedTable->SetChunkList(contentType, clonedRootChunkList);
            clonedRootChunkList->AddOwningNode(trunkClonedTable);

            if (contentType == EChunkListContentType::Hunk) {
                clonedRootChunkLists[contentType]->CopyHunkStatistics(trunkSourceTable->GetChunkList(contentType));
            }
        }

        const auto& backupManager = Bootstrap_->GetBackupManager();

        clonedTablets.reserve(sourceTablets.size());

        for (auto contentType : TEnumTraits<EChunkListContentType>::GetDomainValues()) {
            auto* sourceRootChunkList = trunkSourceTable->GetChunkList(contentType);
            YT_VERIFY(sourceRootChunkList->Children().size() == sourceTablets.size());
        }

        for (int index = 0; index < std::ssize(sourceTablets); ++index) {
            auto sourceTablet = sourceTablets[index];

            auto* clonedTablet = CreateTablet(trunkClonedTable, EObjectType::Tablet)->As<TTablet>();
            clonedTablet->CopyFrom(*sourceTablet);

            for (auto contentType : TEnumTraits<EChunkListContentType>::GetDomainValues()) {
                auto* sourceRootChunkList = trunkSourceTable->GetChunkList(contentType);
                auto tabletChunkList = sourceRootChunkList->Children()[index];
                chunkManager->AttachToChunkList(
                    clonedRootChunkLists[contentType],
                    {tabletChunkList},
                    /*updateChunkListStatistics*/ contentType != EChunkListContentType::Hunk);
            }

            clonedTablets.push_back(clonedTablet);
            trunkClonedTable->AccountTabletStatistics(clonedTablet->GetTabletStatistics());

            backupManager->SetClonedTabletBackupState(
                clonedTablet,
                sourceTablet->As<TTablet>(),
                mode);
        }
        trunkClonedTable->RecomputeTabletMasterMemoryUsage();

        if (mode == ENodeCloneMode::Backup) {
            trunkClonedTable->SetBackupCheckpointTimestamp(
                trunkSourceTable->GetBackupCheckpointTimestamp());
            trunkSourceTable->SetBackupCheckpointTimestamp(NullTimestamp);

            trunkClonedTable->SetBackupMode(trunkSourceTable->GetBackupMode());
            trunkSourceTable->SetBackupMode(EBackupMode::None);
        } else if (mode != ENodeCloneMode::Restore) {
            trunkClonedTable->SetBackupCheckpointTimestamp(
                trunkSourceTable->GetBackupCheckpointTimestamp());
        }

        if (sourceTable->IsReplicated()) {
            auto* trunkReplicatedSourceTable = trunkSourceTable->As<TReplicatedTableNode>();
            auto* replicatedClonedTable = clonedTable->As<TReplicatedTableNode>();

            YT_VERIFY(mode != ENodeCloneMode::Move);

            for (auto replica : GetValuesSortedByKey(trunkReplicatedSourceTable->Replicas())) {
                const TTableReplicaBackupDescriptor* replicaBackupDescriptor = nullptr;

                if (isBackupAction) {
                    const auto& backupDescriptors = trunkReplicatedSourceTable->ReplicaBackupDescriptors();
                    for (const auto& descriptor : backupDescriptors) {
                        if (descriptor.ReplicaId == replica->GetId()) {
                            replicaBackupDescriptor = &descriptor;
                            break;
                        }
                    }

                    if (!replicaBackupDescriptor) {
                        YT_TLOG_DEBUG("Will not clone table replica since it does not participate in backup")
                            .With("TableId", trunkReplicatedSourceTable->GetId())
                            .With("ReplicaId", replica->GetId());
                        continue;
                    }
                }

                std::vector<i64> committedReplicationRowIndexes;
                committedReplicationRowIndexes.reserve(sourceTablets.size());

                for (int tabletIndex = 0; tabletIndex < std::ssize(sourceTablets); ++tabletIndex) {
                    auto* tablet = trunkReplicatedSourceTable->Tablets()[tabletIndex]->As<TTablet>();
                    YT_VERIFY(tablet == sourceTablets[tabletIndex]);

                    TTableReplicaInfo* replicaInfo;
                    if (mode == ENodeCloneMode::Backup && tablet->GetCell()) {
                        if (tablet->BackedUpReplicaInfos().contains(replica->GetId())) {
                            replicaInfo = &GetOrCrash(tablet->BackedUpReplicaInfos(), replica->GetId());
                        } else {
                            YT_TLOG_ALERT("Tablet does not contain replica info during backup")
                                .With("TabletId", tablet->GetId())
                                .With("TableId", trunkReplicatedSourceTable->GetId())
                                .With("ReplicaId", replica->GetId());
                            replicaInfo = tablet->GetReplicaInfo(replica);
                        }
                    } else {
                        replicaInfo = tablet->GetReplicaInfo(replica);
                    }

                    auto replicationRowIndex = replicaInfo->GetCommittedReplicationRowIndex();
                    committedReplicationRowIndexes.push_back(replicationRowIndex);
                }

                auto newReplicaPath = isBackupAction
                    ? replicaBackupDescriptor->ReplicaPath
                    : replica->GetReplicaPath();

                auto* clonedReplica = CreateTableReplica(
                    replicatedClonedTable,
                    replica->GetClusterName(),
                    newReplicaPath,
                    replica->GetMode(),
                    replica->GetPreserveTimestamps(),
                    replica->GetAtomicity(),
                    /*enabled*/ false,
                    replica->GetStartReplicationTimestamp(),
                    committedReplicationRowIndexes,
                    replica->GetEnableReplicatedTableTracker());

                YT_TLOG_DEBUG("Table replica cloned")
                    .With("OriginalReplicaId", replica->GetId())
                    .With("ClonedReplicaId", clonedReplica->GetId())
                    .With("OriginalTableId", sourceTable->GetId())
                    .With("ClonedTableId", clonedTable->GetId())
                    .With("OriginalReplicaPath", replica->GetReplicaPath())
                    .With("ClonedReplicaPath", clonedReplica->GetReplicaPath());
            }

            if (isBackupAction) {
                trunkSourceTable->MutableReplicaBackupDescriptors().clear();
                trunkClonedTable->MutableReplicaBackupDescriptors().clear();

                for (auto& tablet : sourceTablets) {
                    tablet->As<TTablet>()->BackedUpReplicaInfos().clear();
                }
            }
        }

        if (mode == ENodeCloneMode::Backup) {
            backupManager->ReleaseBackupCheckpoint(
                trunkSourceTable,
                sourceTable->GetTransaction());
        }

        UpdateResourceUsage(
            trunkClonedTable,
            trunkClonedTable->GetTabletResourceUsage(),
            /*scheduleTableDataStatisticsUpdate*/ false);

        backupManager->UpdateAggregatedBackupState(trunkClonedTable);
    }


    void ValidateMakeTableDynamic(TTableNode* table) override
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);
        YT_VERIFY(table->IsTrunk());

        if (table->IsDynamic()) {
            return;
        }

        ValidateResourceUsageIncrease(table, TTabletResources().SetTabletCount(1));
    }

    void MakeTableDynamic(TTableNode* table, i64 trimmedRowCount, i64 cumulativeDataWeight) override
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);
        YT_VERIFY(table->IsTrunk());

        if (table->IsDynamic()) {
            return;
        }

        table->SetDynamic(true);

        if (table->IsExternal()) {
            return;
        }

        auto* tablet = CreateTablet(table, EObjectType::Tablet)->As<TTablet>();
        tablet->SetIndex(0);
        if (table->IsSorted()) {
            tablet->SetPivotKey(EmptyKey());
        }
        tablet->SetTrimmedRowCount(trimmedRowCount);
        table->MutableTablets() = {tablet};
        table->RecomputeTabletMasterMemoryUsage();

        TabletChunkManager_->MakeTableDynamic(table, cumulativeDataWeight);

        const auto& securityManager = this->Bootstrap_->GetSecurityManager();
        securityManager->UpdateMasterMemoryUsage(table);
        UpdateResourceUsage(
            table,
            table->GetTabletResourceUsage(),
            /*scheduleTableDataStatisticsUpdate*/ false);

        table->AccountTabletStatistics(tablet->GetTabletStatistics());

        YT_TLOG_DEBUG("Table is switched to dynamic mode")
            .With("TableId", table->GetId());
    }

    void ValidateMakeTableStatic(TTableNode* table) override
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);
        YT_VERIFY(table->IsTrunk());

        if (!table->IsDynamic()) {
            return;
        }

        table->ValidateNotBackup("Cannot switch backup table to static mode");

        if (table->IsPhysicallyLog()) {
            THROW_ERROR_EXCEPTION("Cannot switch mode from dynamic to static for table type %Qlv",
                table->GetType());
        }

        if (table->IsSorted()) {
            THROW_ERROR_EXCEPTION("Cannot switch mode from dynamic to static: table is sorted");
        }

        table->ValidateAllTabletsUnmounted("Cannot switch mode from dynamic to static");

        if (table->GetSchema()->AsCompactTableSchema()->HasHunkColumns() || table->GetHunkStorage()) {
            if (!GetDynamicConfig()->EnableAlterToStaticWithHunks ||
                table->IsSorted() ||
                table->IsPhysicallyLog())
            {
                THROW_ERROR_EXCEPTION("Cannot switch mode from dynamic to static for a table that has hunks")
                    .With("alter_to_static_with_hunks_enabled", GetDynamicConfig()->EnableAlterToStaticWithHunks);
            }
        }

        if (auto* hunkChunkList = table->GetHunkChunkList()) {
            auto hunkChunks = EnumerateChunksInChunkTree(hunkChunkList);
            for (auto hunkChunk : hunkChunks) {
                if (!hunkChunk->IsSealed()) {
                    THROW_ERROR_EXCEPTION("Cannot switch mode from dynamic to static: table contains unsealed hunk chunk %v",
                        hunkChunk->GetId());
                }
            }
        }
    }

    void MakeTableStatic(TTableNode* table) override
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);
        YT_VERIFY(table->IsTrunk());

        if (!table->IsDynamic()) {
            return;
        }

        // NB: This is safe because all captured hunk chunks produced by hunk storage
        // shall already be referenced by regular chunks as table must be unmounted before alter.
        table->ResetHunkStorage();

        table->SetDynamic(false);

        if (table->IsExternal()) {
            return;
        }

        for (auto tablet : table->Tablets()) {
            table->DiscountTabletStatistics(tablet->GetTabletStatistics());
        }

        auto tabletResourceUsage = table->GetTabletResourceUsage();

        TabletChunkManager_->MakeTableStatic(table);

        const auto& objectManager = Bootstrap_->GetObjectManager();
        for (auto tablet : table->Tablets()) {
            tablet->SetOwner(nullptr);
            objectManager->UnrefObject(tablet);
        }
        table->MutableTablets().clear();
        table->RecomputeTabletMasterMemoryUsage();

        table->SetLastCommitTimestamp(NullTimestamp);

        const auto& securityManager = Bootstrap_->GetSecurityManager();
        securityManager->UpdateMasterMemoryUsage(table);
        UpdateResourceUsage(
            table,
            -tabletResourceUsage,
            /*scheduleTableDataStatisticsUpdate*/ false);

        YT_TLOG_DEBUG("Table is switched to static mode")
            .With("TableId", table->GetId());
    }

    void SetTableClipTimestamp(TTableNode* table, TTimestamp clipTimestamp) override
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);
        YT_VERIFY(table->IsTrunk());

        if (table->IsExternal()) {
            return;
        }

        for (auto tabletBase : table->Tablets()) {
            TabletChunkManager_->WrapWithClipTimestampChunkViews(
                tabletBase->As<TTablet>(),
                clipTimestamp,
                /*isBackup*/ false);
        }
    }

    void LockDynamicTable(
        TTableNode* table,
        TTransaction* transaction,
        TTimestamp timestamp) override
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);
        YT_VERIFY(table->IsTrunk());

        if (!GetDynamicConfig()->EnableBulkInsert) {
            THROW_ERROR_EXCEPTION("Bulk insert is disabled");
        }

        if (table->DynamicTableLocks().contains(transaction->GetId())) {
            THROW_ERROR_EXCEPTION("Dynamic table is already locked by this transaction")
                .With("transaction_id", transaction->GetId());
        }

        table->ValidateNotBackup("Bulk insert into backup tables is not supported");

        const auto& hiveManager = Bootstrap_->GetHiveManager();
        int pendingTabletCount = 0;

        for (auto tablet : table->Tablets()) {
            if (tablet->GetState() == ETabletState::Unmounted) {
                continue;
            }

            ++pendingTabletCount;
            YT_VERIFY(tablet->As<TTablet>()->UnconfirmedDynamicTableLocks().emplace(transaction->GetId()).second);

            auto mailbox = hiveManager->GetMailbox(tablet->GetNodeEndpointId());
            TReqLockTablet req;
            ToProto(req.mutable_tablet_id(), tablet->GetId());
            ToProto(req.mutable_lock()->mutable_transaction_id(), transaction->GetId());
            req.mutable_lock()->set_timestamp(ToProto(timestamp));
            hiveManager->PostMessage(mailbox, req);
        }

        transaction->BulkInsertState().LockedDynamicTables().insert(table);
        table->AddDynamicTableLock(transaction->GetId(), timestamp, pendingTabletCount);

        YT_TLOG_DEBUG("Waiting for tablet lock confirmation")
            .With("TableId", table->GetId())
            .With("TransactionId", transaction->GetId())
            .With("PendingTabletCount", pendingTabletCount);
    }

    void CheckDynamicTableLock(
        TTableNode* table,
        TTransaction* transaction,
        NTableClient::NProto::TRspCheckDynamicTableLock* response) override
    {
        VerifyPersistentStateRead();

        YT_VERIFY(table->IsTrunk());

        auto it = table->DynamicTableLocks().find(transaction->GetId());
        response->set_confirmed(it && it->second.PendingTabletCount == 0);
    }

    void RecomputeTableTabletStatistics(TTabletOwnerBase* table)
    {
        table->ResetTabletStatistics();
        for (auto tablet : table->Tablets()) {
            table->AccountTabletStatistics(tablet->GetTabletStatistics());
        }
    }

    void OnNodeStorageParametersUpdated(TChunkOwnerBase* node) override
    {
        if (!IsTabletOwnerType(node->GetType())) {
            return;
        }
        if (IsTableType(node->GetType()) && !node->As<TTableNode>()->IsDynamic()) {
            return;
        }

        auto* tabletOwner = node->As<TTabletOwnerBase>();

        YT_TLOG_DEBUG("Tablet owner replication changed, will recompute tablet statistics")
            .With("NodeId", tabletOwner->GetId());
        RecomputeTableTabletStatistics(tabletOwner);
    }

    TTabletCell* GetTabletCellOrThrow(TTabletCellId id) override
    {
        auto* cell = FindTabletCell(id);
        if (!IsObjectAlive(cell)) {
            THROW_ERROR_EXCEPTION(
                NYTree::EErrorCode::ResolveError,
                "No such tablet cell %v",
                id);
        }
        return cell;
    }

    void ZombifyTabletCell(TTabletCell* cell) override
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        auto actions = cell->Actions();
        for (auto action : actions) {
            // NB: If destination cell disappears, don't drop action - let it continue with some other cells.
            TabletActionManager_->UnbindTabletActionFromCells(action);
            TabletActionManager_->OnTabletActionDisturbed(action, TError("Tablet cell %v has been removed", cell->GetId()));
        }
        YT_VERIFY(cell->Actions().empty());
    }

    TNode* FindTabletLeaderNode(const TTabletBase* tablet) const override
    {
        if (!tablet) {
            return nullptr;
        }

        auto* cell = tablet->GetCell();
        if (!cell) {
            return nullptr;
        }

        int leadingPeerId = cell->GetLeadingPeerId();
        if (leadingPeerId == InvalidPeerId) {
            return nullptr;
        }

        YT_VERIFY(leadingPeerId < std::ssize(cell->Peers()));

        return cell->Peers()[leadingPeerId].Node;
    }

    TTabletCellBundle* FindTabletCellBundle(TTabletCellBundleId id) override
    {
        const auto& cellManager = Bootstrap_->GetTamedCellManager();
        auto* cellBundle = cellManager->FindCellBundle(id);
        if (!cellBundle) {
            return nullptr;
        }
        return cellBundle->GetType() == EObjectType::TabletCellBundle
            ? cellBundle->As<TTabletCellBundle>()
            : nullptr;
    }

    TTabletCellBundle* GetTabletCellBundleOrThrow(TTabletCellBundleId id, bool activeLifeStageOnly) override
    {
        auto* cellBundle = FindTabletCellBundle(id);
        if (!cellBundle) {
            THROW_ERROR_EXCEPTION(
                NYTree::EErrorCode::ResolveError,
                "No such tablet cell bundle %v",
                id);
        }

        if (activeLifeStageOnly) {
            ValidateObjectActive(cellBundle);
        }

        return cellBundle;
    }

    TTabletCellBundle* GetTabletCellBundleByNameOrThrow(const std::string& name, bool activeLifeStageOnly) override
    {
        auto* cellBundle = DoFindTabletCellBundleByName(name);
        if (!cellBundle) {
            THROW_ERROR_EXCEPTION(
                NYTree::EErrorCode::ResolveError,
                "No such tablet cell bundle %Qv",
                name);
        }

        if (activeLifeStageOnly) {
            ValidateObjectActive(cellBundle);
        }

        return cellBundle;
    }

    TTabletCellBundle* GetDefaultTabletCellBundle() override
    {
        return GetBuiltin(DefaultTabletCellBundle_);
    }

    void SetTabletCellBundle(TTabletOwnerBase* table, TTabletCellBundle* newBundle) override
    {
        YT_VERIFY(table->IsTrunk());

        auto* oldBundle = table->GetTabletCellBundle().Get();
        if (oldBundle == newBundle) {
            return;
        }

        if (IsTableType(table->GetType())) {
            DoSetTabletCellBundle(
                table->As<TTableNode>(),
                oldBundle,
                newBundle);
        } else if (table->GetType() == EObjectType::HunkStorage) {
            DoSetTabletCellBundle(
                table->As<THunkStorageNode>(),
                oldBundle,
                newBundle);
        } else {
            YT_ABORT();
        }

        table->SetTabletCellBundle(newBundle);
    }

    void DoSetTabletCellBundle(
        TTableNode* table,
        TTabletCellBundle* oldBundle,
        TTabletCellBundle* newBundle)
    {
        YT_VERIFY(table->IsTrunk());

        if (table->IsDynamic()) {
            DoSetTabletCellBundleImpl(table, oldBundle, newBundle);
        }
    }

    void DoSetTabletCellBundle(
        THunkStorageNode* hunkStorage,
        TTabletCellBundle* oldBundle,
        TTabletCellBundle* newBundle)
    {
        YT_VERIFY(hunkStorage->IsTrunk());

        DoSetTabletCellBundleImpl(hunkStorage, oldBundle, newBundle);
    }

    void DoSetTabletCellBundleImpl(
        TTabletOwnerBase* table,
        TTabletCellBundle* oldBundle,
        TTabletCellBundle* newBundle)
    {
        YT_VERIFY(table->IsTrunk());

        auto resourceUsageDelta = table->GetTabletResourceUsage();

        if (table->IsNative()) {
            table->ValidateAllTabletsUnmounted("Cannot change tablet cell bundle");
            if (newBundle && GetDynamicConfig()->EnableTabletResourceValidation) {
                newBundle->ValidateResourceUsageIncrease(resourceUsageDelta);
            }
        }

        if (!table->IsExternal()) {
            if (oldBundle) {
                oldBundle->UpdateResourceUsage(-resourceUsageDelta);
            }
            if (newBundle) {
                newBundle->UpdateResourceUsage(resourceUsageDelta);
            }
        }
    }

    void TransferTabletCellBundleResources(
        TTabletCellBundle* srcBundle,
        TTabletCellBundle* dstBundle,
        const TTabletCellBundleResources& resourceDelta) override
    {
        YT_VERIFY(srcBundle);
        YT_VERIFY(dstBundle);

        try {
            const auto& securityManager = Bootstrap_->GetSecurityManager();
            securityManager->ValidatePermission(srcBundle, EPermission::Write);
            securityManager->ValidatePermission(dstBundle, EPermission::Write);

            srcBundle->ValidateResourceLimitsChange(resourceDelta, /*increase*/ false);
            dstBundle->ValidateResourceLimitsChange(resourceDelta, /*increase*/ true);

            if (srcBundle == dstBundle) {
                return;
            }

            srcBundle->ResourceLimits() -= resourceDelta;
            dstBundle->ResourceLimits() += resourceDelta;
        } catch (const std::exception& ex) {
            if (IsHiveMutation()) {
                YT_TLOG_ALERT("Failed to transfer resources between bundles")
                    .With("SrcBundle", srcBundle->GetName())
                    .With("DstBundle", dstBundle->GetName())
                    .With("ResourceDelta", resourceDelta)
                    .With(ex);
            } else {
                THROW_ERROR_EXCEPTION("Failed to transfer resources from bundle %Qv to bundle %Qv",
                    srcBundle->GetName(),
                    dstBundle->GetName())
                    .With(ex);
            }
        }
    }

    void RecomputeTabletCellStatistics(TCellBase* cellBase) override
    {
        if (!IsObjectAlive(cellBase) || cellBase->GetType() != EObjectType::TabletCell) {
            return;
        }

        auto* cell = cellBase->As<TTabletCell>();
        cell->RecomputeClusterStatistics();
    }

    void RecomputeAllTabletCellStatistics()
    {
        const auto& cellManager = Bootstrap_->GetTamedCellManager();
        for (auto* cellBase : cellManager->Cells(ECellarType::Tablet)) {
            YT_VERIFY(cellBase->GetType() == EObjectType::TabletCell);
            auto* cell = cellBase->As<TTabletCell>();
            cell->GossipStatistics().Local() = TTabletCellStatistics();
            for (auto tablet : cell->Tablets()) {
                if (tablet->Servant().GetCell() == cell) {
                    cell->GossipStatistics().Local() += tablet->GetTabletStatistics();
                } else if (tablet->AuxiliaryServant().GetCell() == cell) {
                    cell->GossipStatistics().Local() += tablet->GetTabletStatistics(/*fromAuxiliaryCell*/ true);
                } else {
                    YT_TLOG_ALERT("Tablet belongs to a cell by neither of its servants")
                        .With("CellId", cell->GetId())
                        .With("TabletId", tablet->GetId())
                        .With("TableId", tablet->GetOwner()->GetId());
                }
            }
        }
    }

    void OnHunkJournalChunkSealed(TChunk* chunk) override
    {
        YT_VERIFY(chunk->IsSealed());
        YT_VERIFY(IsHunkChunkFormat(chunk->GetChunkFormat()));

        auto owningNodes = GetOwningNodes(chunk);
        std::vector<TTableNode*> tableNodes;

        for (auto* node : owningNodes) {
            // NB: We skip hunk storage here, because there shall not be any shared chunk lists,
            // also tablet (both regular and cumulative) statistics does not make sense anyway, because
            // sealed journal hunk chunks get removed from corresponding chunk lists almost immediately.
            if (!IsTableType(node->GetType())) {
                continue;
            }

            auto* tableNode = node->As<TTableNode>();
            if (!tableNode->IsDynamic()) {
                YT_TLOG_ALERT("Static parent table node was encountered upon sealing of hunk journal chunk")
                    .With("ChunkId", chunk->GetId())
                    .With("OwningNodeId", node->GetId());
                continue;
            }

            tableNodes.push_back(tableNode);
        }

        SortBy(tableNodes, [] (TTableNode* tableNode) {
            return tableNode->GetId();
        });

        for (auto* table : tableNodes) {
            for (auto tablet : table->Tablets()) {
                table->DiscountTabletStatistics(tablet->GetTabletStatistics());
            }
        }

        VisitHunkTreeAncestors(chunk, [&] (TChunkList* chunkList, bool firstOccurrence) {
            if (firstOccurrence) {
                chunkList->AccumulateHunkStatistics(chunk, /*force*/ true);
            }
        });

        for (auto* table : tableNodes) {
            RecomputeTableSnapshotStatistics(table);

            for (auto tablet : table->Tablets()) {
                table->AccountTabletStatistics(tablet->GetTabletStatistics());
            }
        }

        const auto& tableManager = Bootstrap_->GetTableManager();
        for (auto* table : tableNodes) {
            tableManager->ScheduleStatisticsUpdate(
                table,
                TStatisticsUpdateRequest{
                    .UpdateDataStatistics = true,
                    .UpdateTabletResourceUsage = false,
                    .UpdateModificationTime = true,
                    .UpdateAccessTime = false,
                    .UseNativeContentRevisionCas = false,
                });
        }
    }

    void AttachDynamicStoreToTablet(TTablet* tablet, TDynamicStore* dynamicStore) override
    {
        auto* table = tablet->GetTable();

        TabletChunkManager_->CopyChunkListsIfShared(table, tablet->GetIndex(), tablet->GetIndex());

        const auto& chunkManager = Bootstrap_->GetChunkManager();
        chunkManager->AttachToChunkList(tablet->GetChunkList(), {dynamicStore});
        YT_TLOG_DEBUG("Dynamic store attached to tablet")
            .With("TabletId", tablet->GetId())
            .With("DynamicStoreId", dynamicStore->GetId());

        RecomputeTableSnapshotStatistics(table);

        const auto& tableManager = Bootstrap_->GetTableManager();
        tableManager->ScheduleStatisticsUpdate(
            table,
            TStatisticsUpdateRequest{
                .UpdateDataStatistics = true,
                .UpdateTabletResourceUsage = false,
                .UpdateModificationTime = true,
                .UpdateAccessTime = true,
                .UseNativeContentRevisionCas = false,
            });

        TTabletStatistics statisticsDelta;
        statisticsDelta.ChunkCount = 1;

        tablet->GetTable()->AccountTabletStatisticsDelta(statisticsDelta);

        tablet->GetCell()->GossipStatistics().Local() += statisticsDelta;
        if (auto cell = tablet->AuxiliaryServant().GetCell()) {
            cell->GossipStatistics().Local() += statisticsDelta;
        }
    }

    void FireUponTableReplicaUpdate(
        TTableReplica* replica,
        bool initiatedByTracker) override
    {
        ReplicaCreated_.Fire(TReplicaData{
            .TableId = replica->GetTable()->GetId(),
            .Id = replica->GetId(),
            .Mode = replica->GetMode(),
            .Enabled = replica->GetState() == ETableReplicaState::Enabled,
            .ClusterName = replica->GetClusterName(),
            .TablePath = replica->GetReplicaPath(),
            .TrackingEnabled = replica->GetEnableReplicatedTableTracker(),
            .ContentType = ETableReplicaContentType::Data,
            .ModeChangeInitiatedByTracker = initiatedByTracker,
        });
    }

    DECLARE_ENTITY_MAP_ACCESSORS_OVERRIDE(Tablet, TTabletBase);
    DECLARE_ENTITY_MAP_ACCESSORS_OVERRIDE(TableReplica, TTableReplica);

    DEFINE_SIGNAL_WITH_ACCESSOR_OVERRIDE(void(TReplicatedTableData), ReplicatedTableCreated);
    DEFINE_SIGNAL_WITH_ACCESSOR_OVERRIDE(void(TTableId), ReplicatedTableDestroyed);
    DEFINE_SIGNAL_OVERRIDE(void(TReplicaData), ReplicaCreated);
    DEFINE_SIGNAL_OVERRIDE(void(TTableReplicaId), ReplicaDestroyed);

private:
    template <class T>
    class TEntityMapTypeTraits
    {
    public:
        explicit TEntityMapTypeTraits(TBootstrap* bootstrap)
            : Bootstrap_(bootstrap)
        { }

        std::unique_ptr<T> Create(TObjectId id) const
        {
            auto type = TypeFromId(id);
            const auto& objectManager = Bootstrap_->GetObjectManager();
            const auto& handler = objectManager->FindHandler(type);
            auto objectHolder = handler->InstantiateObject(id);
            return std::unique_ptr<T>(objectHolder.release()->As<T>());
        }

    private:
        TBootstrap* const Bootstrap_;
    };

    const ITabletServicePtr TabletService_;
    const ITabletBalancerPtr TabletBalancer_;
    const ITabletCellDecommissionerPtr TabletCellDecommissioner_;
    const TActionQueuePtr StoresUpdateThrottlerActionQueue_;
    const ITabletActionManagerPtr TabletActionManager_;
    const ITabletChunkManagerPtr TabletChunkManager_;

    TEntityMap<TTabletBase, TEntityMapTypeTraits<TTabletBase>> TabletMap_;
    TEntityMap<TTableReplica> TableReplicaMap_;

    TPeriodicExecutorPtr TabletCellStatisticsGossipExecutor_;
    TPeriodicExecutorPtr BundleResourceUsageGossipExecutor_;
    TPeriodicExecutorPtr ProfilingExecutor_;

    TTimeCounter TabletNodeHeartbeatCounter_ = TabletServerProfiler().TimeCounter("/tablet_node_heartbeat");

    INodePtr BuildOrchidYson() const
    {
        return BuildYsonNodeFluently()
            .BeginMap()
                .Item("non_avenue_tablet_count").Value(NonAvenueTabletCount_)
            .EndMap();
    }

    THashMap<std::string, TCounter> UserChunkConstraintValidationErrorCounters_;
    THashMap<TTabletCellBundleId, TTabletCellBundleProfilingCounters>
        BundleIdToProfilingCounters_;

    TTabletCellBundleId DefaultTabletCellBundleId_;
    TTabletCellBundle* DefaultTabletCellBundle_ = nullptr;


    bool EnableUpdateStatisticsOnHeartbeat_ = true;

    //! Hash parts of the avenue ids generated in current mutation.
    THashSet<ui32> GeneratedAvenueIdEntropies_;

    // COMPAT(ifsmirnov)
    int NonAvenueTabletCount_ = 0;

    // COMPAT(ifsmirnov): LegacyBaseIOConfigs.
    bool MigrateLegacyBaseIOConfigs_ = false;

    // COMPAT(sabdenovch)
    bool RecomputeAllTabletCellStatistics_ = false;

    DECLARE_THREAD_AFFINITY_SLOT(AutomatonThread);

    TCounter& GetUserChunkConstraintValidationErrorCounter(const std::string& userName)
    {
        auto it = UserChunkConstraintValidationErrorCounters_.find(userName);
        if (it != UserChunkConstraintValidationErrorCounters_.end()) {
            return it->second;
        }

        auto profiler = TabletServerProfiler()
            .WithSparse()
            .WithTag("user", userName);
        it = UserChunkConstraintValidationErrorCounters_.emplace(
            userName,
            profiler.Counter("/chunk_constraint_validation_errors")).first;
        return it->second;
    }

    TTabletCellBundleProfilingCounters GetOrCreateBundleProfilingCounters(
        TTabletCellBundle* bundle)
    {
        auto it = BundleIdToProfilingCounters_.find(bundle->GetId());
        if (it != BundleIdToProfilingCounters_.end()) {
            if (it->second.BundleName == bundle->GetName()) {
                return it->second;
            } else {
                BundleIdToProfilingCounters_.erase(it);
            }
        }

        TTabletCellBundleProfilingCounters counters(bundle->GetName());
        BundleIdToProfilingCounters_.emplace(bundle->GetId(), counters);
        return counters;
    }

    void OnTabletCellDecommissionStarted(TCellBase* cellBase)
    {
        if (cellBase->GetType() != EObjectType::TabletCell) {
            return;
        }

        auto* cell = cellBase->As<TTabletCell>();
        auto actions = cell->Actions();
        for (auto action : actions) {
            // NB: If destination cell disappears, don't drop action - let it continue with some other cells.
            TabletActionManager_->UnbindTabletActionFromCells(action);
            TabletActionManager_->OnTabletActionDisturbed(action, TError("Tablet cell %v has been decommissioned", cell->GetId()));
        }

        CheckIfFullyUnmounted(cell);
    }

    void CheckIfFullyUnmounted(TTabletCell* tabletCell)
    {
        if (!tabletCell->IsDecommissionStarted()) {
            return;
        }
        if (tabletCell->GossipStatistics().Local().TabletCount == 0) {
            tabletCell->GossipStatus().Local().Decommissioned = true;
        }
    }

    TTabletCellBundle* DoFindTabletCellBundleByName(const std::string& name)
    {
        const auto& cellManager = Bootstrap_->GetTamedCellManager();
        auto* bundle = cellManager->FindCellBundleByName(name, ECellarType::Tablet, false);
        if (!bundle) {
            return nullptr;
        }
        YT_VERIFY(bundle->GetType() == EObjectType::TabletCellBundle);
        return bundle->As<TTabletCellBundle>();
    }

    TTabletCellBundle* FindTabletCellBundleByName(const std::string& name, bool activeLifeStageOnly)
    {
        auto* bundle = DoFindTabletCellBundleByName(name);
        if (!bundle) {
            return bundle;
        }

        if (activeLifeStageOnly) {
            return IsObjectActive(bundle) ? bundle : nullptr;
        } else {
            return bundle;
        }
    }

    std::vector<TLegacyOwningKey> CalculatePivotKeys(
        TTableNode* table,
        int firstTabletIndex,
        int lastTabletIndex,
        int newTabletCount)
    {
        ParseTabletRangeOrThrow(table, &firstTabletIndex, &lastTabletIndex);

        if (newTabletCount <= 0) {
            THROW_ERROR_EXCEPTION("Tablet count must be positive");
        }

        struct TEntry
        {
            TLegacyOwningKey MinKey;
            TLegacyOwningKey MaxKey;
            i64 Size;

            bool operator<(const TEntry& other) const
            {
                return MinKey < other.MinKey;
            }
        };

        std::vector<TEntry> entries;
        i64 totalSize = 0;

        for (int index = firstTabletIndex; index <= lastTabletIndex; ++index) {
            auto* tablet = table->Tablets()[index]->As<TTablet>();
            THashSet<TStoreId> edenStoreIds(
                tablet->EdenStoreIds().begin(),
                tablet->EdenStoreIds().end());

            auto chunksOrViews = EnumerateStoresInChunkTree(tablet->GetChunkList());
            for (auto chunkOrView : chunksOrViews) {
                const auto* chunk = chunkOrView->GetType() == EObjectType::ChunkView
                    ? chunkOrView->AsChunkView()->GetUnderlyingTree()->AsChunk()
                    : chunkOrView->AsChunk();
                if (chunk->GetChunkType() != EChunkType::Table) {
                    continue;
                }
                auto miscExt = chunk->ChunkMeta()->FindExtension<TMiscExt>();
                auto eden = miscExt && miscExt->eden();
                if (eden || edenStoreIds.contains(chunkOrView->GetId())) {
                    continue;
                }

                auto size = chunk->GetUncompressedDataSize();
                entries.push_back({
                    GetMinKeyOrThrow(chunkOrView),
                    GetUpperBoundKeyOrThrow(chunkOrView),
                    size,
                });
                totalSize += size;
            }
        }

        std::sort(entries.begin(), entries.end());

        i64 desired = DivCeil<i64>(totalSize, newTabletCount);
        auto* tablet = table->Tablets()[firstTabletIndex]->As<TTablet>();
        std::vector<TLegacyOwningKey> pivotKeys{tablet->GetPivotKey()};
        TLegacyOwningKey lastKey;
        i64 current = 0;

        for (const auto& entry : entries) {
            if (lastKey && lastKey <= entry.MinKey) {
                if (current >= desired) {
                    current = 0;
                    pivotKeys.push_back(entry.MinKey);
                    lastKey = entry.MaxKey;
                    if (ssize(pivotKeys) == newTabletCount) {
                        break;
                    }
                }
            } else if (entry.MaxKey > lastKey) {
                lastKey = entry.MaxKey;
            }
            current += entry.Size;
        }

        return pivotKeys;
    }

    THashSet<TCellBundle*> ListHealthyTabletCellBundles() override
    {
        const auto& cellManager = Bootstrap_->GetTamedCellManager();
        THashSet<TCellBundle*> healthyBundles;
        for (auto* bundle : cellManager->CellBundles(ECellarType::Tablet)) {
            if (!IsObjectAlive(bundle)) {
                continue;
            }

            for (auto* cellBase : bundle->Cells()) {
                YT_VERIFY(cellBase->GetType() == EObjectType::TabletCell);
                auto* cell = cellBase->As<TTabletCell>();
                if (IsCellActive(cell)) {
                    healthyBundles.insert(cell->CellBundle().Get());
                    continue;
                }
            }
        }

        return healthyBundles;
    }

    void MountTablet(
        TTabletBase* tablet,
        TTabletCell* cell,
        bool freeze) override
    {
        auto* table = tablet->GetOwner();
        auto tableSettings = GetTabletOwnerSettings(
            table,
            Bootstrap_->GetObjectManager(),
            Bootstrap_->GetChunkManager(),
            GetDynamicConfig());
        auto serializedTableSettings = SerializeTabletOwnerSettings(tableSettings);
        auto assignment = ComputeTabletAssignment(
            table,
            cell,
            std::vector<TTabletBaseRawPtr>{tablet},
            GetDynamicConfig()->TabletDataSizeFootprint);

        DoMountTablets(table, serializedTableSettings, assignment, freeze);
    }

    TReqMountTablet PrepareMountRequestStem(
        TTablet* tablet,
        const TSerializedTableSettings& serializedTableSettings)
    {
        const auto* table = tablet->GetTable();

        TReqMountTablet req;
        auto& reqEssential = *req.mutable_essential_content();

        reqEssential.set_path(table->GetMountPath());
        ToProto(req.mutable_tablet_id(), tablet->GetId());
        ToProto(req.mutable_table_id(), table->GetId());
        req.set_serialization_type(ToProto(table->GetSerializationType()));

        ToProto(reqEssential.mutable_schema_id(), table->GetSchema()->GetId());
        ToProto(reqEssential.mutable_schema(), table->GetSchema()->AsCompactTableSchema());

        FillTableSettings(req.mutable_replicatable_content(), serializedTableSettings);

        const auto& allTablets = table->Tablets();
        int tabletIndex = tablet->GetIndex();
        if (table->IsSorted() && !table->IsReplicated()) {
            ToProto(reqEssential.mutable_pivot_key(), tablet->GetPivotKey());
            ToProto(reqEssential.mutable_next_pivot_key(), tablet->GetIndex() + 1 == std::ssize(allTablets)
                ? MaxKey()
                : allTablets[tabletIndex + 1]->As<TTablet>()->GetPivotKey());
        } else if (!table->IsSorted()) {
            auto lower = tabletIndex == 0
                ? EmptyKey()
                : MakeUnversionedOwningRow(tablet->GetIndex());
            auto upper = tabletIndex + 1 == std::ssize(allTablets)
                ? MaxKey()
                : MakeUnversionedOwningRow(tablet->GetIndex() + 1);
            ToProto(reqEssential.mutable_pivot_key(), lower);
            ToProto(reqEssential.mutable_next_pivot_key(), upper);
        }

        reqEssential.set_atomicity(ToProto(table->GetAtomicity()));
        reqEssential.set_commit_ordering(ToProto(table->GetCommitOrdering()));
        ToProto(reqEssential.mutable_upstream_replica_id(), table->GetUpstreamReplicaId());

        return req;
    }

    void DoMountTablets(
        TTabletOwnerBase* table,
        const TSerializedTabletOwnerSettings& serializedSettings,
        const std::vector<std::pair<TTabletBase*, TTabletCell*>>& assignment,
        bool freeze,
        bool useRetainedPreloadedChunks = false,
        TTimestamp mountTimestamp = NullTimestamp) override
    {
        if (IsTableType(table->GetType())) {
            auto* typedTable = table->As<TTableNode>();
            typedTable->SetMountedWithEnabledDynamicStoreRead(
                IsDynamicStoreReadEnabled(typedTable, GetDynamicConfig()));
        }

        GeneratedAvenueIdEntropies_.clear();

        const auto& objectManager = Bootstrap_->GetObjectManager();
        TTabletResources resourceUsageDelta;
        const auto& allTablets = table->Tablets();
        for (auto [tablet, cell] : assignment) {
            YT_VERIFY(tablet->GetState() == ETabletState::Unmounted);

            if (!IsCellActive(cell) ||
                (GetDynamicConfig()->Testing->MountViaOrphanedTabletActions &&
                !tablet->GetAction()))
            {
                TabletActionManager_->CreateOrphanedTabletAction(tablet, freeze);
                continue;
            }

            for (auto contentType : TEnumTraits<EChunkListContentType>::GetDomainValues()) {
                if (auto* chunkList = table->GetChunkList(contentType)) {
                    const auto& chunkLists = chunkList->Children();
                    YT_VERIFY(allTablets.size() == chunkLists.size());
                }
            }

            tablet->Servant().SetCell(cell);
            InsertOrCrash(cell->Tablets(), tablet);
            objectManager->RefObject(cell);

            table->DiscountTabletStatistics(tablet->GetTabletStatistics());

            {
                auto newState = freeze ? ETabletState::FrozenMounting : ETabletState::Mounting;
                tablet->Servant().SetState(newState);
                tablet->SetState(newState);
            }

            tablet->SetInMemoryMode(table->GetInMemoryMode());
            resourceUsageDelta.SetTabletStaticMemory(
                resourceUsageDelta.GetTabletStaticMemory() + tablet->GetTabletStaticMemorySize());

            cell->GossipStatistics().Local() += tablet->GetTabletStatistics();
            table->AccountTabletStatistics(tablet->GetTabletStatistics());

            const auto* context = GetCurrentMutationContext();
            auto revision = context->GetVersion().ToRevision();
            tablet->Servant().SetMountRevision(revision);
            tablet->Servant().SetLogicalMountRevision(revision);
            tablet->SetSettingsRevision(revision);
            tablet->SetWasForcefullyUnmounted(false);
            tablet->Servant().SetMountTime(context->GetTimestamp());

            switch (tablet->GetType()) {
                case EObjectType::Tablet:
                    DoMountTableTablet(
                        tablet->As<TTablet>(),
                        table->As<TTableNode>(),
                        std::get<TSerializedTableSettings>(serializedSettings),
                        cell,
                        freeze,
                        useRetainedPreloadedChunks,
                        mountTimestamp);
                    break;

                case EObjectType::HunkTablet:
                    DoMountHunkTablet(
                        tablet->As<THunkTablet>(),
                        std::get<TSerializedHunkStorageSettings>(serializedSettings),
                        cell);
                    break;

                default:
                    YT_ABORT();
            }
        }

        UpdateResourceUsage(table, resourceUsageDelta);
    }

    TAvenueEndpointId GenerateAvenueEndpointId(TTabletBase* tablet)
    {
        ui32 entropy = EntropyFromId(tablet->GetId());

        // Try to keep as many lower bits as possible.
        {
            ui32 salt = 0;
            ui32 upperBitMask = 0;
            ui32 saltOffset = 32;

            while (GeneratedAvenueIdEntropies_.contains(entropy)) {
                if (salt == upperBitMask) {
                    --saltOffset;
                    upperBitMask ^= 1u << saltOffset;
                }
                ++salt;
                entropy = (entropy & ~upperBitMask) ^ (salt << saltOffset);
            }
        }

        GeneratedAvenueIdEntropies_.insert(entropy);

        auto* mutationContext = GetCurrentMutationContext();

        auto result = MakeRegularId(
            EObjectType::AliceAvenueEndpoint,
            CellTagFromId(tablet->GetId()),
            mutationContext->GetVersion(),
            entropy);

        mutationContext->CombineStateHash(result);

        return result;
    }

    bool AreAvenuesEnabledForTablet(TTabletBase* tablet)
    {
        if (GetDynamicConfig()->UseAvenues) {
            return true;
        }

        auto* owner = tablet->GetOwner();
        auto bundle = owner->GetTabletCellBundle();
        if (auto* yson = bundle->FindAttribute("use_avenues")) {
            try {
                return ConvertTo<bool>(*yson);
            } catch (const std::exception& ex) {
                YT_TLOG_WARNING("Failed to parse \"use_avenues\" attribute of a tablet cell bundle")
                    .With("BundleName", bundle->GetName());
            }
        }

        return false;
    }

    template <class TReq>
    void MaybeSetTabletAvenueEndpointId(TTabletBase* tablet, TCellId cellId, TReq* mountReq)
    {
        // COMPAT(ifsmirnov): remove "Maybe" from method name when avenues are adopted.
        if (!AreAvenuesEnabledForTablet(tablet)) {
            return;
        }

        auto masterEndpointId = GenerateAvenueEndpointId(tablet);
        auto nodeEndpointId = GetSiblingAvenueEndpointId(masterEndpointId);

        tablet->SetNodeAvenueEndpointId(nodeEndpointId);
        ToProto(mountReq->mutable_master_avenue_endpoint_id(), masterEndpointId);

        const auto& hiveManager = Bootstrap_->GetHiveManager();
        hiveManager->RegisterAvenueEndpoint(masterEndpointId, /*cookie*/ {});

        hiveManager->GetOrCreateCellMailbox(cellId);
        Bootstrap_->GetAvenueDirectory()->UpdateEndpoint(nodeEndpointId, cellId);
    }

    void DoMountTableTablet(
        TTablet* tablet,
        TTableNode* table,
        const TSerializedTableSettings& serializedTableSettings,
        TTabletCell* cell,
        bool freeze,
        bool useRetainedPreloadedChunks,
        TTimestamp mountTimestamp)
    {
        const auto& hiveManager = Bootstrap_->GetHiveManager();
        auto mailbox = hiveManager->GetMailbox(cell->GetId());

        auto tabletIndex = tablet->GetIndex();
        const auto& allTablets = table->Tablets();

        int preloadPendingStoreCount = 0;

        {
            auto req = PrepareMountRequestStem(tablet, serializedTableSettings);
            auto& reqReplicatable = *req.mutable_replicatable_content();
            // NB: Essential content must be filled in PrepareMountRequestStem.

            MaybeSetTabletAvenueEndpointId(tablet, cell->GetId(), &req);

            reqReplicatable.set_retained_timestamp(ToProto(tablet->GetRetainedTimestamp()));
            if (table->IsPhysicallySorted()) {
                reqReplicatable.set_conflict_horizon_timestamp(ToProto(tablet->GetConflictHorizonTimestamp()));
            }

            if (!table->IsPhysicallySorted()) {
                reqReplicatable.set_trimmed_row_count(tablet->GetTrimmedRowCount());
            }

            if (const auto& customRuntimeData = table->CustomRuntimeData()) {
                reqReplicatable.set_custom_runtime_data(ToProto(customRuntimeData));
            }

            ToProto(reqReplicatable.mutable_originator_tablets(), tablet->OriginatorTablets());

            req.set_mount_revision(ToProto(tablet->Servant().GetMountRevision()));
            req.set_freeze(freeze);
            req.set_use_retained_preloaded_chunks(useRetainedPreloadedChunks);

            if (table->IsReplicated()) {
                auto* replicatedTable = table->As<TReplicatedTableNode>();
                for (auto replica : GetValuesSortedByKey(replicatedTable->Replicas())) {
                    const auto* replicaInfo = tablet->GetReplicaInfo(replica);
                    PopulateTableReplicaDescriptor(reqReplicatable.add_replicas(), replica, *replicaInfo);
                }
            }

            if (table->GetReplicationCardId()) {
                if (tablet->ReplicationProgress().Segments.empty()) {
                    if (table->IsSorted()) {
                        tablet->ReplicationProgress().Segments.push_back({tablet->GetPivotKey(), MinTimestamp});
                        tablet->ReplicationProgress().UpperKey = tabletIndex + 1 == std::ssize(allTablets)
                            ? MaxKey()
                            : allTablets[tabletIndex + 1]->As<TTablet>()->GetPivotKey();
                    } else {
                        auto lower = tabletIndex == 0
                            ? EmptyKey()
                            : MakeUnversionedOwningRow(tablet->GetIndex());
                        auto upper = tabletIndex + 1 == std::ssize(allTablets)
                            ? MaxKey()
                            : MakeUnversionedOwningRow(tablet->GetIndex() + 1);
                        tablet->ReplicationProgress().Segments.push_back({std::move(lower), MinTimestamp});
                        tablet->ReplicationProgress().UpperKey = std::move(upper);
                    }
                }

                ToProto(reqReplicatable.mutable_replication_progress(), tablet->ReplicationProgress());
            }

            // COMPAT(ifsmirnov)
            reqReplicatable.set_has_replicas_and_replication_progress(true);

            const auto& chunkListStatistics = tablet->GetChunkList()->Statistics();
            i64 startingRowIndex = chunkListStatistics.LogicalRowCount - chunkListStatistics.RowCount;

            std::vector<TChunkTreeRawPtr> chunksOrViews;
            EnumerateStoresInChunkTree(tablet->GetChunkList(), &chunksOrViews);
            if (table->GetInMemoryMode() != EInMemoryMode::None) {
                preloadPendingStoreCount = chunksOrViews.size();
            }
            EnumerateStoresInChunkTree(tablet->GetHunkChunkList(), &chunksOrViews);

            for (auto chunkOrView : chunksOrViews) {
                if (IsHunkChunk(tablet, chunkOrView)) {
                    FillHunkChunkDescriptor(chunkOrView->AsChunk(), reqReplicatable.add_hunk_chunks());
                } else {
                    FillStoreDescriptor(table, chunkOrView, reqReplicatable.add_stores(), &startingRowIndex);
                }
            }

            for (auto [transactionId, lock] : table->DynamicTableLocks()) {
                auto* protoLock = reqReplicatable.add_locks();
                ToProto(protoLock->mutable_transaction_id(), transactionId);
                protoLock->set_timestamp(ToProto(lock.Timestamp));
            }

            if (!freeze && IsDynamicStoreReadEnabled(table, GetDynamicConfig())) {
                CreateAndAttachDynamicStores(tablet, &req);
            }

            auto* mountHint = req.mutable_mount_hint();
            ToProto(mountHint->mutable_eden_store_ids(), tablet->EdenStoreIds());

            // NB: Hunk values are stored as references within the stores, so their data weight
            // is accounted for separately.
            i64 cumulativeDataWeight =
                chunkListStatistics.LogicalDataWeight +
                chunkListStatistics.LogicalHunkDataWeight;
            reqReplicatable.set_cumulative_data_weight(cumulativeDataWeight);

            YT_TLOG_DEBUG("Mounting tablet")
                .With("TableId", table->GetId())
                .With("TabletId", tablet->GetId())
                .With("CellId", cell->GetId())
                .With("ChunkCount", chunksOrViews.size())
                .With("Atomicity", table->GetAtomicity())
                .With("CommitOrdering", table->GetCommitOrdering())
                .With("Freeze", freeze)
                .With("UpstreamReplicaId", table->GetUpstreamReplicaId())
                .With("NodeEndpointId", tablet->GetNodeEndpointId())
                .With("ConflictHorizonTimestamp", tablet->GetConflictHorizonTimestamp());

            if (!tablet->IsMountedWithAvenue()) {
                ++NonAvenueTabletCount_;
            }

            hiveManager->PostMessage(mailbox, req);
        }

        {
            TTabletStatistics delta;

            // The latter should be zero, but we observe the formalities.
            delta.PreloadPendingStoreCount = preloadPendingStoreCount -
                tablet->NodeStatistics().preload_pending_store_count();
            table->AccountTabletStatisticsDelta(delta);

            cell->GossipStatistics().Local() += delta;

            tablet->NodeStatistics().set_preload_pending_store_count(preloadPendingStoreCount);
        }

        for (auto it : GetIteratorsSortedByKey(tablet->Replicas())) {
            auto& [weakReplica, replicaInfo] = *it;
            if (!IsObjectAlive(weakReplica)) {
                YT_TLOG_ALERT("Found zombie replica during tablet mount")
                    .With("TabletId", tablet->GetId())
                    .With("ReplicaId", weakReplica->GetId());
                continue;
            }
            auto* replica = weakReplica.Get();
            switch (replica->GetState()) {
                case ETableReplicaState::Enabled:
                case ETableReplicaState::Enabling: {
                    TReqAlterTableReplica req;
                    ToProto(req.mutable_tablet_id(), tablet->GetId());
                    ToProto(req.mutable_replica_id(), replica->GetId());
                    req.set_enabled(true);
                    hiveManager->PostMessage(mailbox, req);

                    if (replica->GetState() == ETableReplicaState::Enabled) {
                        StartReplicaTransition(tablet, replica, &replicaInfo, ETableReplicaState::Enabling);
                    }
                    break;
                }

                case ETableReplicaState::Disabled:
                case ETableReplicaState::Disabling:
                    replicaInfo.SetState(ETableReplicaState::Disabled);
                    break;

                default:
                    YT_ABORT();
            }
        }

        if (mountTimestamp != NullTimestamp) {
            tablet->NodeStatistics().set_unflushed_timestamp(ToProto(mountTimestamp));
        }
    }

    void DoMountHunkTablet(
        THunkTablet* tablet,
        const TSerializedHunkStorageSettings& serializedSettings,
        TTabletCell* cell)
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);
        YT_VERIFY(HasHydraContext());

        TReqMountHunkTablet request;
        ToProto(request.mutable_tablet_id(), tablet->GetId());
        request.set_mount_revision(ToProto(tablet->Servant().GetMountRevision()));
        request.set_path(tablet->GetOwner()->GetMountPath());

        MaybeSetTabletAvenueEndpointId(tablet, cell->GetId(), &request);

        FillHunkStorageSettings(&request, serializedSettings);

        auto chunks = EnumerateChunksInChunkTree(tablet->GetChunkList());
        for (auto chunk : chunks) {
            ToProto(request.add_store_ids(), chunk->GetId());
        }

        const auto& hiveManager = Bootstrap_->GetHiveManager();
        auto mailbox = hiveManager->GetMailbox(cell->GetId());
        hiveManager->PostMessage(mailbox, request);

        YT_TLOG_DEBUG("Mounting hunk tablet")
            .With("TabletId", tablet->GetId())
            .With("CellId", cell->GetId())
            .With("NodeEndpointId", tablet->GetNodeEndpointId());

        if (!tablet->IsMountedWithAvenue()) {
            ++NonAvenueTabletCount_;
        }
    }

    void AllocateAuxiliaryServant(
        TTablet* tablet,
        TTabletCell* cell,
        const TSerializedTableSettings& serializedTableSettings) override
    {
        YT_VERIFY(tablet->GetState() == ETabletState::Mounted);

        GeneratedAvenueIdEntropies_.clear();

        auto revision = GetCurrentMutationContext()->GetVersion().ToRevision();
        auto avenueEndpointId = GenerateAvenueEndpointId(tablet);

        YT_TLOG_DEBUG("Mounting tablet to auxiliary cell")
            .With("TableId", tablet->GetTable()->GetId())
            .With("TabletId", tablet->GetId())
            .With("CellId", tablet->GetCell()->GetId())
            .WithFormat("MountRevision", "%x", tablet->Servant().GetMountRevision())
            .With("AuxiliaryCellId", cell->GetId())
            .WithFormat("AuxiliaryMountRevision", "%x", revision)
            .With("TabletwiseAvenueEndpointId", avenueEndpointId);

        YT_VERIFY(!tablet->GetTabletwiseAvenueEndpointId());
        tablet->SetTabletwiseAvenueEndpointId(avenueEndpointId);

        auto& auxiliaryServant = tablet->AuxiliaryServant();
        YT_VERIFY(!auxiliaryServant);

        auxiliaryServant.SetCell(cell);
        auxiliaryServant.SetState(ETabletState::Mounting);
        auxiliaryServant.SetMountRevision(revision);
        auxiliaryServant.SetLogicalMountRevision(tablet->Servant().GetLogicalMountRevision());
        auxiliaryServant.SetMountTime(GetCurrentMutationContext()->GetTimestamp());

        auxiliaryServant.SetMovementRole(NTabletNode::ESmoothMovementRole::Target);
        auxiliaryServant.SetMovementStage(NTabletNode::ESmoothMovementStage::None);

        auto& mainServant = tablet->Servant();
        mainServant.SetMovementRole(NTabletNode::ESmoothMovementRole::Source);
        mainServant.SetMovementStage(NTabletNode::ESmoothMovementStage::None);

        const auto& objectManager = Bootstrap_->GetObjectManager();
        objectManager->RefObject(cell);
        InsertOrCrash(cell->Tablets(), tablet);

        tablet->AuxiliaryNodeStatistics() = tablet->NodeStatistics();
        cell->GossipStatistics().Local() += tablet->GetTabletStatistics(/*fromAuxiliaryCell*/ true);

        auto req = PrepareMountRequestStem(tablet, serializedTableSettings);
        ToProto(req.mutable_movement_source_cell_id(), tablet->GetCell()->GetId());
        req.set_mount_revision(ToProto(auxiliaryServant.GetMountRevision()));
        req.set_movement_source_mount_revision(ToProto(tablet->Servant().GetMountRevision()));
        ToProto(req.mutable_movement_source_avenue_endpoint_id(), avenueEndpointId);

        const auto& hiveManager = Bootstrap_->GetHiveManager();
        auto mailbox = hiveManager->GetMailbox(cell->GetId());
        hiveManager->PostMessage(mailbox, req);
    }

    bool ShouldAllocateDynamicStoreForSmoothMovement(TTablet* tablet) const
    {
        // Smooth movement initiates store rotation. If DSR is enabled, we should
        // send dynamic store id so that rotation succeeds. However, ordered
        // tablet will not perform rotation if active store is empty. If there
        // are too many dynamic stores in the chunk list then likely they correspond
        // to the id pool and not to real dynamic stores, so we do not send extra
        // dynamic stores in this case. If the pool happens to be empty,
        // movement will fail on the node side.
        const auto* table = tablet->GetTable();

        if (!IsDynamicStoreReadEnabled(table, GetDynamicConfig())) {
            return false;
        }

        if (!table->IsPhysicallySorted() &&
            ssize(tablet->DynamicStores()) >= DynamicStoreIdPoolSize + 1)
        {
            YT_TLOG_DEBUG("Ordered tablet has enough dynamic stores, will not send dynamic store id for smooth movement")
                .With("TabletId", tablet->GetId())
                .With("DynamicStoreCount", ssize(tablet->DynamicStores()));
            return false;
        }

        return true;
    }

    void StartSmoothMovement(TTabletBase* tablet, TTabletCell* cell) override
    {
        YT_VERIFY(tablet->GetType() == EObjectType::Tablet);
        YT_VERIFY(tablet->AuxiliaryServant().GetCell() == cell);

        TReqStartSmoothMovement req;
        ToProto(req.mutable_tablet_id(), tablet->GetId());
        ToProto(req.mutable_target_cell_id(), cell->GetId());
        req.set_source_mount_revision(ToProto(tablet->Servant().GetMountRevision()));
        req.set_target_mount_revision(ToProto(tablet->AuxiliaryServant().GetMountRevision()));
        ToProto(
            req.mutable_source_avenue_endpoint_id(),
            tablet->GetTabletwiseAvenueEndpointId());

        if (ShouldAllocateDynamicStoreForSmoothMovement(tablet->As<TTablet>())) {
            auto* dynamicStore = TabletChunkManager_->CreateDynamicStore(
                tablet->As<TTablet>());
            AttachDynamicStoreToTablet(tablet->As<TTablet>(), dynamicStore);
            ToProto(req.mutable_dynamic_store_id(), dynamicStore->GetId());
        }

        const auto& hiveManager = Bootstrap_->GetHiveManager();
        auto mailbox = hiveManager->GetMailbox(tablet->GetNodeEndpointId());
        hiveManager->PostMessage(mailbox, req);
    }

    void AbortSmoothMovement(TTabletBase* tablet) override
    {
        YT_VERIFY(tablet->GetType() == EObjectType::Tablet);

        TReqAbortSmoothMovement req;
        ToProto(req.mutable_tablet_id(), tablet->GetId());
        // NB: Not necessary here but added for consistency with the case when
        // the same mutation is scheduled by the node itself.
        req.set_mount_revision(ToProto(tablet->Servant().GetMountRevision()));

        const auto& hiveManager = Bootstrap_->GetHiveManager();
        auto mailbox = hiveManager->GetMailbox(tablet->GetNodeEndpointId());
        hiveManager->PostMessage(mailbox, req);
    }

    void DoFreezeTablet(TTabletBase* tablet) override
    {
        YT_VERIFY(tablet->GetType() == EObjectType::Tablet);

        const auto& hiveManager = Bootstrap_->GetHiveManager();
        auto* cell = tablet->GetCell();
        auto state = tablet->GetState();
        YT_VERIFY(state == ETabletState::Mounted ||
            state == ETabletState::FrozenMounting ||
            state == ETabletState::Frozen ||
            state == ETabletState::Freezing);

        if (tablet->GetState() == ETabletState::Mounted) {
            YT_TLOG_DEBUG("Freezing tablet")
                .With("TableId", tablet->GetOwner()->GetId())
                .With("TabletId", tablet->GetId())
                .With("CellId", cell->GetId());

            tablet->SetState(ETabletState::Freezing);

            tablet->Servant().SetState(ETabletState::Freezing);
            if (auto& auxiliaryServant = tablet->AuxiliaryServant()) {
                YT_TLOG_DEBUG("Freezing auxiliary tablet servant")
                    .With("TabletId", tablet->GetId());
                auxiliaryServant.SetState(ETabletState::Freezing);
            }

            TReqFreezeTablet request;
            ToProto(request.mutable_tablet_id(), tablet->GetId());

            auto mailbox = hiveManager->GetMailbox(tablet->GetNodeEndpointId());
            hiveManager->PostMessage(mailbox, request);
        }
    }

    void DoUnfreezeTablet(TTabletBase* tablet) override
    {
        YT_VERIFY(tablet->GetType() == EObjectType::Tablet);
        auto* table = tablet->As<TTablet>()->GetTable();

        const auto& hiveManager = Bootstrap_->GetHiveManager();
        auto* cell = tablet->GetCell();
        auto state = tablet->GetState();
        YT_VERIFY(state == ETabletState::Mounted ||
            state == ETabletState::Frozen ||
            state == ETabletState::Unfreezing);

        if (tablet->GetState() == ETabletState::Frozen) {
            YT_TLOG_DEBUG("Unfreezing tablet")
                .With("TableId", table->GetId())
                .With("TabletId", tablet->GetId())
                .With("CellId", cell->GetId());

            tablet->Servant().SetState(ETabletState::Unfreezing);
            YT_VERIFY(!tablet->AuxiliaryServant());
            tablet->SetState(ETabletState::Unfreezing);

            TReqUnfreezeTablet request;

            if (IsDynamicStoreReadEnabled(table, GetDynamicConfig())) {
                CreateAndAttachDynamicStores(tablet->As<TTablet>(), &request);
            }

            ToProto(request.mutable_tablet_id(), tablet->GetId());

            auto mailbox = hiveManager->GetMailbox(tablet->GetNodeEndpointId());
            hiveManager->PostMessage(mailbox, request);
        }
    }

    void RequestProvisionalFlush(TTabletBase* tablet) override
    {
        YT_VERIFY(tablet->GetType() == EObjectType::Tablet);
        auto* table = tablet->As<TTablet>()->GetTable();

        if (tablet->GetState() != ETabletState::Mounted) {
            return;
        }

        YT_TLOG_DEBUG("Provisionally flushing tablet")
            .With("TableId", table->GetId())
            .With("TabletId", tablet->GetId())
            .With("CellId", tablet->GetCell()->GetId());

        TReqProvisionalFlush request;
        ToProto(request.mutable_tablet_id(), tablet->GetId());

        if (IsDynamicStoreReadEnabled(table, GetDynamicConfig())) {
            auto* dynamicStore = TabletChunkManager_->CreateDynamicStore(tablet->As<TTablet>());
            AttachDynamicStoreToTablet(tablet->As<TTablet>(), dynamicStore);

            ToProto(request.mutable_dynamic_store_id(), dynamicStore->GetId());
        }

        const auto& hiveManager = Bootstrap_->GetHiveManager();
        auto mailbox = hiveManager->GetMailbox(tablet->GetNodeEndpointId());
        hiveManager->PostMessage(mailbox, request);
    }

    void HydraOnTabletLocked(NProto::TRspLockTablet* response)
    {
        auto tabletId = FromProto<TTabletId>(response->tablet_id());
        YT_VERIFY(TypeFromId(tabletId) == EObjectType::Tablet);

        auto* tabletBase = FindTablet(tabletId);
        if (!IsObjectAlive(tabletBase)) {
            return;
        }
        auto* tablet = tabletBase->As<TTablet>();
        auto* table = tablet->GetTable();

        auto transactionIds = FromProto<std::vector<TTransactionId>>(response->transaction_ids());

        for (auto transactionId : transactionIds) {
            if (auto it = tablet->UnconfirmedDynamicTableLocks().find(transactionId)) {
                tablet->UnconfirmedDynamicTableLocks().erase(it);
                table->ConfirmDynamicTableLock(transactionId);

                int pendingTabletCount = 0;
                if (auto it = table->DynamicTableLocks().find(transactionId)) {
                    pendingTabletCount = it->second.PendingTabletCount;
                }

                YT_TLOG_DEBUG("Confirmed tablet lock")
                    .With("TabletId", tabletId)
                    .With("TableId", table->GetId())
                    .With("TransactionId", transactionId)
                    .With("PendingTabletCount", pendingTabletCount);
            }
        }
    }

    void OnTransactionAborted(TTransaction* transaction)
    {
        const auto& hiveManager = Bootstrap_->GetHiveManager();

        for (auto tableIt : GetSortedIterators(
            transaction->BulkInsertState().LockedDynamicTables(),
            TObjectIdComparer()))
        {
            auto table = *tableIt;
            if (!IsObjectAlive(table)) {
                continue;
            }

            for (auto tablet : table->Tablets()) {
                if (tablet->GetState() == ETabletState::Unmounted) {
                    continue;
                }

                tablet->As<TTablet>()->UnconfirmedDynamicTableLocks().erase(transaction->GetId());

                auto mailbox = hiveManager->GetMailbox(tablet->GetNodeEndpointId());
                TReqUnlockTablet req;
                ToProto(req.mutable_tablet_id(), tablet->GetId());
                ToProto(req.mutable_transaction_id(), transaction->GetId());
                req.set_mount_revision(ToProto(tablet->Servant().GetMountRevision()));
                // Aborted bulk insert should not conflict with concurrent tablet transactions.
                req.set_commit_timestamp(ToProto(MinTimestamp));

                hiveManager->PostMessage(mailbox, req);
            }

            table->RemoveDynamicTableLock(transaction->GetId());
        }

        transaction->BulkInsertState().LockedDynamicTables().clear();
    }

    void DoRemount(
        TTabletOwnerBase* table,
        int firstTabletIndex,
        int lastTabletIndex)
    {
        auto currentRevision = GetCurrentMutationContext()->GetVersion().ToRevision();

        for (int index = firstTabletIndex; index <= lastTabletIndex; ++index) {
            auto tablet = table->Tablets()[index];

            if (tablet->GetState() == ETabletState::Unmounted) {
                continue;
            }

            if (tablet->GetSettingsRevision() < table->GetSettingsUpdateRevision()) {
                int newCount = table->GetRemountNeededTabletCount() - 1;
                YT_ASSERT(newCount >= 0);
                table->SetRemountNeededTabletCount(newCount);
            }

            tablet->SetSettingsRevision(currentRevision);
        }

        if (IsTableType(table->GetType())) {
            return DoRemountTable(
                table->As<TTableNode>(),
                firstTabletIndex,
                lastTabletIndex);
        } else {
            YT_ABORT();
        }
    }

    void DoRemountTable(
        TTableNode* table,
        int firstTabletIndex,
        int lastTabletIndex)
    {
        auto tableSettings = GetTableSettings(table);
        auto serializedTableSettings = SerializeTableSettings(tableSettings);

        for (int index = firstTabletIndex; index <= lastTabletIndex; ++index) {
            auto tablet = table->Tablets()[index];
            auto* cell = tablet->GetCell();
            auto state = tablet->GetState();

            if (state != ETabletState::Unmounted) {
                YT_TLOG_DEBUG("Remounting tablet")
                    .With("TableId", table->GetId())
                    .With("TabletId", tablet->GetId())
                    .With("CellId", cell->GetId());

                YT_VERIFY(tablet->GetInMemoryMode() == tableSettings.EffectiveMountConfig->InMemoryMode);

                const auto& hiveManager = Bootstrap_->GetHiveManager();

                TReqRemountTablet request;
                ToProto(request.mutable_tablet_id(), tablet->GetId());
                FillTableSettings(&request, serializedTableSettings);

                auto mailbox = hiveManager->GetMailbox(tablet->GetNodeEndpointId());
                hiveManager->PostMessage(mailbox, request);
            }
        }
    }

    int DoReshard(
        TTabletOwnerBase* table,
        int firstTabletIndex,
        int lastTabletIndex,
        int newTabletCount,
        const std::vector<TLegacyOwningKey>& pivotKeys,
        const std::vector<i64>& trimmedRowCounts,
        const std::vector<i64>& cumulativeDataWeights)
    {
        if (IsTableType(table->GetType())) {
            return DoReshardTable(
                table->As<TTableNode>(),
                firstTabletIndex,
                lastTabletIndex,
                newTabletCount,
                pivotKeys,
                trimmedRowCounts,
                cumulativeDataWeights);
        } else if (table->GetType() == EObjectType::HunkStorage) {
            return DoReshardHunkStorage(
                table->As<THunkStorageNode>(),
                firstTabletIndex,
                lastTabletIndex,
                newTabletCount);
        } else {
            YT_ABORT();
        }
    }

    int TrySyncReshard(
        TTabletOwnerBase* owner,
        int firstTabletIndex,
        int lastTabletIndex,
        int newTabletCount,
        const std::vector<NTableClient::TLegacyOwningKey>& pivotKeys) override
    {
        YT_VERIFY(IsTableType(owner->GetType()));
        auto* table = owner->As<TTableNode>();

        // TODO(ifsmirnov) Use custom locking to allow reshard when locked by operation and upload has not been started yet.
        const auto& cypressManager = Bootstrap_->GetCypressManager();
        cypressManager->LockNode(table, nullptr, ELockMode::Exclusive);

        PrepareReshard(
            table,
            firstTabletIndex,
            lastTabletIndex,
            newTabletCount,
            pivotKeys,
            /*trimmedRowCounts*/ {},
            /*cumulativeDataWeights*/ {});
        return DoReshard(
            table,
            firstTabletIndex,
            lastTabletIndex,
            newTabletCount,
            pivotKeys,
            /*trimmedRowCounts*/ {},
            /*cumulativeDataWeights*/ {});
    }

    int DoReshardTable(
        TTableNode* table,
        int firstTabletIndex,
        int lastTabletIndex,
        int newTabletCount,
        const std::vector<TLegacyOwningKey>& pivotKeys,
        const std::vector<i64>& trimmedRowCounts,
        const std::vector<i64>& cumulativeDataWeights)
    {
        if (!pivotKeys.empty() || !table->IsPhysicallySorted()) {
            ReshardTableImpl(
                table,
                firstTabletIndex,
                lastTabletIndex,
                newTabletCount,
                pivotKeys,
                trimmedRowCounts,
                cumulativeDataWeights);
            return newTabletCount;
        } else {
            auto newPivotKeys = CalculatePivotKeys(table, firstTabletIndex, lastTabletIndex, newTabletCount);
            newTabletCount = std::ssize(newPivotKeys);
            ReshardTableImpl(
                table,
                firstTabletIndex,
                lastTabletIndex,
                newTabletCount,
                newPivotKeys,
                /*trimmedRowCounts*/ {},
                /*cumulativeDataWeights*/ {});
            return newTabletCount;
        }
    }

    int DoReshardHunkStorage(
        THunkStorageNode* hunkStorage,
        int firstTabletIndex,
        int lastTabletIndex,
        int newTabletCount)
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);
        YT_VERIFY(HasHydraContext());
        YT_VERIFY(hunkStorage->IsTrunk());
        YT_VERIFY(!hunkStorage->IsExternal());

        const auto& objectManager = Bootstrap_->GetObjectManager();

        auto& tablets = hunkStorage->MutableTablets();

        ParseTabletRange(hunkStorage, &firstTabletIndex, &lastTabletIndex);

        YT_TLOG_DEBUG("Resharding hunk storage")
            .With("HunkStorageId", hunkStorage->GetId())
            .With("FirstTabletIndex", firstTabletIndex)
            .With("LastTabletIndex", lastTabletIndex)
            .With("TabletCount", newTabletCount);

        auto resourceUsageBefore = hunkStorage->GetTabletResourceUsage();

        // Create new tablets.
        std::vector<THunkTablet*> newTablets;
        newTablets.reserve(newTabletCount);
        for (int index = 0; index < newTabletCount; ++index) {
            auto* newTablet = CreateTablet(hunkStorage, EObjectType::HunkTablet)->As<THunkTablet>();
            newTablets.push_back(newTablet);
        }

        // Drop old tablets.
        for (int index = firstTabletIndex; index <= lastTabletIndex; ++index) {
            auto tablet = tablets[index];
            hunkStorage->DiscountTabletStatistics(tablet->GetTabletStatistics());
            tablet->SetOwner(nullptr);

            objectManager->UnrefObject(tablet);
        }

        // Replace old tablets with new.
        tablets.erase(tablets.begin() + firstTabletIndex, tablets.begin() + (lastTabletIndex + 1));
        tablets.insert(tablets.begin() + firstTabletIndex, newTablets.begin(), newTablets.end());

        // Update tablet indices.
        for (int index = 0; index < std::ssize(tablets); ++index) {
            auto tablet = tablets[index];
            tablet->SetIndex(index);
        }

        TabletChunkManager_->ReshardHunkStorage(
            hunkStorage,
            firstTabletIndex,
            lastTabletIndex,
            newTabletCount);

        // Account new tablet statistics.
        for (auto* newTablet : newTablets) {
            hunkStorage->AccountTabletStatistics(newTablet->GetTabletStatistics());
        }

        auto resourceUsageDelta = hunkStorage->GetTabletResourceUsage() - resourceUsageBefore;
        UpdateResourceUsage(hunkStorage, resourceUsageDelta);

        return newTabletCount;
    }

    void ReshardTableImpl(
        TTableNode* table,
        int firstTabletIndex,
        int lastTabletIndex,
        int newTabletCount,
        const std::vector<TLegacyOwningKey>& pivotKeys,
        const std::vector<i64>& trimmedRowCounts,
        const std::vector<i64>& cumulativeDataWeights)
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);
        YT_VERIFY(table->IsTrunk());
        YT_VERIFY(!table->IsExternal());

        const auto& objectManager = Bootstrap_->GetObjectManager();
        const auto& chunkManager = Bootstrap_->GetChunkManager();

        ParseTabletRange(table, &firstTabletIndex, &lastTabletIndex);

        auto resourceUsageBefore = table->GetTabletResourceUsage();

        auto& tablets = table->MutableTablets();
        for (auto contentType : TEnumTraits<EChunkListContentType>::GetDomainValues()) {
            YT_VERIFY(tablets.size() == table->GetChunkList(contentType)->Children().size());
        }

        int oldTabletCount = lastTabletIndex - firstTabletIndex + 1;

        YT_TLOG_DEBUG("Resharding table")
            .With("TableId", table->GetId())
            .With("FirstTabletIndex", firstTabletIndex)
            .With("LastTabletIndex", lastTabletIndex)
            .With("TabletCount", newTabletCount)
            .With("PivotKeys", pivotKeys);

        // Calculate retained, conflict horizon and unflushed timestamps for removed tablets.
        auto retainedTimestamp = MinTimestamp;
        auto conflictHorizonTimestamp = MinTimestamp;
        auto unflushedTimestamp = MaxTimestamp;
        for (int index = firstTabletIndex; index <= lastTabletIndex; ++index) {
            auto* tablet = tablets[index]->As<TTablet>();
            retainedTimestamp = std::max(retainedTimestamp, tablet->GetRetainedTimestamp());
            conflictHorizonTimestamp = std::max(conflictHorizonTimestamp, tablet->GetConflictHorizonTimestamp());
            unflushedTimestamp = std::min(unflushedTimestamp, FromProto<NTransactionClient::TTimestamp>(tablet->NodeStatistics().unflushed_timestamp()));
        }

        // Save eden stores of removed tablets.
        // NB. Since new chunk views may be created over existing chunks, we mark underlying
        // chunks themselves as eden. It gives different result only in rare cases when a chunk
        // under a chunk view was in eden in some tablet but not in the adjacent tablet.
        THashSet<TStoreId> oldEdenStoreIds;
        for (int index = firstTabletIndex; index <= lastTabletIndex; ++index) {
            for (auto storeId : tablets[index]->As<TTablet>()->EdenStoreIds()) {
                if (auto chunkView = chunkManager->FindChunkView(storeId)) {
                    oldEdenStoreIds.insert(chunkView->GetUnderlyingTree()->GetId());
                } else {
                    oldEdenStoreIds.insert(storeId);
                }
            }
        }

        // Create new tablets.
        std::vector<TTablet*> newTablets;
        for (int index = 0; index < newTabletCount; ++index) {
            auto* newTablet = CreateTablet(table, EObjectType::Tablet)->As<TTablet>();
            auto* oldTablet = index < oldTabletCount ? tablets[index + firstTabletIndex]->As<TTablet>() : nullptr;
            if (table->IsSorted()) {
                newTablet->SetPivotKey(pivotKeys[index]);
            } else {
                if (oldTablet) {
                    newTablet->SetTrimmedRowCount(oldTablet->GetTrimmedRowCount());
                } else if (!trimmedRowCounts.empty()) {
                    int relativeIndex = index - oldTabletCount;
                    YT_VERIFY(relativeIndex < ssize(trimmedRowCounts));
                    newTablet->SetTrimmedRowCount(trimmedRowCounts[relativeIndex]);
                }
            }
            newTablet->SetRetainedTimestamp(retainedTimestamp);
            newTablet->SetConflictHorizonTimestamp(conflictHorizonTimestamp);
            newTablet->NodeStatistics().set_unflushed_timestamp(ToProto(unflushedTimestamp));
            newTablets.push_back(newTablet);

            if (table->IsReplicated()) {
                const auto* replicatedTable = table->As<TReplicatedTableNode>();
                for (auto replica : GetValuesSortedByKey(replicatedTable->Replicas())) {
                    YT_VERIFY(newTablet->Replicas().emplace(replica, TTableReplicaInfo()).second);
                }
            }
        }

        // Copy replication progress.
        {
            std::vector<TReplicationProgress> progresses;
            std::vector<TLegacyKey> pivotKeys;
            std::vector<TLegacyOwningKey> buffer;
            bool nonEmpty = false;

            for (int index = firstTabletIndex; index <= lastTabletIndex; ++index) {
                auto* tablet = tablets[index]->As<TTablet>();
                if (!tablet->ReplicationProgress().Segments.empty()) {
                    nonEmpty = true;
                }
                progresses.push_back(std::move(tablet->ReplicationProgress()));
                pivotKeys.push_back(GetTabletReplicationProgressPivotKey(tablet, index, &buffer));
            }

            if (nonEmpty) {
                auto upperKey = lastTabletIndex + 1 < std::ssize(tablets)
                    ? tablets[lastTabletIndex + 1]->As<TTablet>()->GetPivotKey().Get()
                    : MaxKey().Get();
                auto progress = NChaosClient::GatherReplicationProgress(
                    std::move(progresses),
                    pivotKeys,
                    upperKey);
                pivotKeys.clear();
                for (int index = 0; index < std::ssize(newTablets); ++index) {
                    auto* tablet = newTablets[index];
                    pivotKeys.push_back(GetTabletReplicationProgressPivotKey(tablet, firstTabletIndex + index, &buffer));
                }

                auto newProgresses = NChaosClient::ScatterReplicationProgress(
                    std::move(progress),
                    pivotKeys,
                    upperKey);
                for (int index = 0; index < std::ssize(newTablets); ++index) {
                    auto* tablet = newTablets[index];
                    tablet->ReplicationProgress() = std::move(newProgresses[index]);
                }
            }
        }

        std::vector<TOwningKeyBound> oldPivotKeyBounds;
        std::vector<TTabletId> oldTabletIds;
        oldTabletIds.reserve(lastTabletIndex - firstTabletIndex + 1);

        // Drop old tablets.
        for (int index = firstTabletIndex; index <= lastTabletIndex; ++index) {
            auto* tablet = tablets[index]->As<TTablet>();
            oldTabletIds.push_back(tablet->GetId());

            if (table->IsPhysicallySorted()) {
                oldPivotKeyBounds.push_back(tablet->GetPivotKeyBound());
            }
            table->DiscountTabletStatistics(tablet->GetTabletStatistics());
            tablet->SetOwner(nullptr);
            objectManager->UnrefObject(tablet);
        }

        if (table->IsPhysicallySorted()) {
            if (lastTabletIndex + 1 < std::ssize(tablets)) {
                oldPivotKeyBounds.push_back(tablets[lastTabletIndex + 1]->As<TTablet>()->GetPivotKeyBound());
            } else {
                oldPivotKeyBounds.push_back(TOwningKeyBound::MakeEmpty(/*isUpper*/ false));
            }
        }

        // NB: Evaluation order is important here, consider the case lastTabletIndex == -1.
        tablets.erase(tablets.begin() + firstTabletIndex, tablets.begin() + (lastTabletIndex + 1));
        tablets.insert(tablets.begin() + firstTabletIndex, newTablets.begin(), newTablets.end());
        // Update all indexes.
        for (int index = 0; index < std::ssize(tablets); ++index) {
            auto tablet = tablets[index];
            tablet->SetIndex(index);
        }

        TabletChunkManager_->ReshardTable(
            table,
            firstTabletIndex,
            lastTabletIndex,
            newTabletCount,
            oldTabletIds,
            oldPivotKeyBounds,
            pivotKeys,
            cumulativeDataWeights,
            oldEdenStoreIds);

        // Account new tablet statistics.
        for (auto* newTablet : newTablets) {
            table->AccountTabletStatistics(newTablet->GetTabletStatistics());
        }

        // TODO(savrus) Looks like this is unnecessary. Need to check.
        RecomputeTableSnapshotStatistics(table);

        auto resourceUsageDelta = table->GetTabletResourceUsage() - resourceUsageBefore;
        UpdateResourceUsage(table, resourceUsageDelta);

        table->RecomputeTabletMasterMemoryUsage();
        const auto& securityManager = Bootstrap_->GetSecurityManager();
        securityManager->UpdateMasterMemoryUsage(table);
    }

    void RecomputeTableSnapshotStatistics(TTableNode* table)
    {
        table->SnapshotStatistics() = {};
        table->SnapshotStatistics() += table->GetChunkList()->Statistics().ToDataStatistics();
        table->SnapshotStatistics() += table->GetHunkChunkList()->HunkStatistics().ToDataStatistics();
    }

    void SetSyncTabletActionsKeepalive(const std::vector<TTabletActionId>& actionIds)
    {
        for (auto actionId : actionIds) {
            auto* action = TabletActionManager_->GetTabletAction(actionId);
            action->SetExpirationTimeout(DefaultSyncTabletActionKeepalivePeriod);
        }
    }

    const TDynamicTabletManagerConfigPtr& GetDynamicConfig() const override
    {
        return Bootstrap_->GetConfigManager()->GetConfig()->TabletManager;
    }

    void OnDynamicConfigChanged(TDynamicClusterConfigPtr /*oldConfig*/)
    {
        const auto& config = GetDynamicConfig();

        {
            const auto& gossipConfig = config->MulticellGossip;

            if (TabletCellStatisticsGossipExecutor_) {
                TabletCellStatisticsGossipExecutor_->SetPeriod(gossipConfig->TabletCellStatisticsGossipPeriod);
            }
            if (BundleResourceUsageGossipExecutor_) {
                BundleResourceUsageGossipExecutor_->SetPeriod(gossipConfig->BundleResourceUsageGossipPeriod);
            }
            EnableUpdateStatisticsOnHeartbeat_ = gossipConfig->EnableUpdateStatisticsOnHeartbeat;
        }

        TabletCellDecommissioner_->Reconfigure(config->TabletCellDecommissioner);
        TabletActionManager_->Reconfigure(config->TabletActionManager);
        TabletBalancer_->Reconfigure(config->TabletBalancer);

        if (ProfilingExecutor_) {
            ProfilingExecutor_->SetPeriod(config->ProfilingPeriod);
        }
    }


    void SaveKeys(NCellMaster::TSaveContext& context) const
    {
        TabletMap_.SaveKeys(context);
        TableReplicaMap_.SaveKeys(context);
    }

    void SaveValues(NCellMaster::TSaveContext& context) const
    {
        TabletMap_.SaveValues(context);
        TableReplicaMap_.SaveValues(context);
    }


    void LoadKeys(NCellMaster::TLoadContext& context)
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        TabletMap_.LoadKeys(context);
        TableReplicaMap_.LoadKeys(context);
    }

    void LoadValues(NCellMaster::TLoadContext& context)
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        TabletMap_.LoadValues(context);
        TableReplicaMap_.LoadValues(context);

        if (context.GetVersion() < EMasterReign::LegacyBaseIOConfigs) {
            MigrateLegacyBaseIOConfigs_ = true;
        }

        if (context.GetVersion() < EMasterReign::RecomputeAllTabletCellStatistics) {
            RecomputeAllTabletCellStatistics_ = true;
        }
    }

    void OnAfterSnapshotLoaded() override
    {
        TMasterAutomatonPart::OnAfterSnapshotLoaded();

        // COMPAT(ifsmirnov): LegacyBaseIOConfigs.
        const auto& multicellManager = Bootstrap_->GetMulticellManager();
        if (MigrateLegacyBaseIOConfigs_ && multicellManager->IsPrimaryMaster()) {
            static const std::string LegacyExperimentName = "legacy_base_io_configs";

            const auto& configManager = Bootstrap_->GetConfigManager();
            auto dynamicConfig = CloneYsonStruct(configManager->GetConfig());
            const auto& config = dynamicConfig->TabletManager;
            auto ioConfigTemplatePatch = New<NTabletNode::TTableIOConfigPatch>();
            ioConfigTemplatePatch->StoreReaderConfig = ComputeNonDefaultConfigPatch(
                config->StoreChunkReader,
                New<NTabletNode::TTabletStoreReaderConfig>());
            ioConfigTemplatePatch->HunkReaderConfig = ComputeNonDefaultConfigPatch(
                config->HunkChunkReader,
                New<NTabletNode::TTabletHunkReaderConfig>());
            ioConfigTemplatePatch->StoreWriterConfig = ComputeNonDefaultConfigPatch(
                config->StoreChunkWriter,
                New<NTabletNode::TTabletStoreWriterConfig>());
            ioConfigTemplatePatch->HunkWriterConfig = ComputeNonDefaultConfigPatch(
                config->HunkChunkWriter,
                New<NTabletNode::TTabletHunkWriterConfig>());

            auto experiment = ConvertTo<NTabletNode::TTableConfigExperimentPtr>(
                BuildYsonNodeFluently()
                    .BeginMap()
                        .Item("fraction").Value(1.0)
                        .Item("auto_apply").Value(false)
                        .Item("patch").BeginMap()
                            .Item("io_config_template_patch").Value(ioConfigTemplatePatch)
                        .EndMap()
                    .EndMap());
            config->TableConfigExperiments[LegacyExperimentName] = std::move(experiment);
            configManager->SetConfig(ConvertToNode(dynamicConfig));

            YT_TLOG_INFO("Migrated legacy base IO configs to table config experiment")
                .With("ExperimentName", LegacyExperimentName)
                .With("IOConfigTemplatePatch", ConvertToYsonString(ioConfigTemplatePatch, EYsonFormat::Text));
        }

        InitBuiltins();

        const auto& avenueDirectory = Bootstrap_->GetAvenueDirectory();
        for (auto [id, tabletBase] : Tablets()) {
            if (tabletBase->IsMountedWithAvenue()) {
                YT_VERIFY(tabletBase->Servant().GetCell());
                avenueDirectory->UpdateEndpoint(
                    tabletBase->GetNodeEndpointId(),
                    tabletBase->Servant().GetCell()->GetId());
            }
        }

        NonAvenueTabletCount_ = 0;
        for (auto [id, tablet] : Tablets()) {
            if (tablet->GetState() != ETabletState::Unmounted && !tablet->IsMountedWithAvenue()) {
                ++NonAvenueTabletCount_;
            }
        }
    }

    void OnAfterCellManagerSnapshotLoaded()
    {
        InitBuiltins();

        const auto& cellManager = Bootstrap_->GetTamedCellManager();

        for (auto* cellBase : cellManager->Cells(ECellarType::Tablet)) {
            YT_VERIFY(cellBase->GetType() == EObjectType::TabletCell);
            auto* cell = cellBase->As<TTabletCell>();
            InitializeGossipValue(&cell->GossipStatistics(), Bootstrap_);
        }

        for (auto* bundleBase : cellManager->CellBundles(ECellarType::Tablet)) {
            YT_VERIFY(bundleBase->GetType() == EObjectType::TabletCellBundle);
            auto* bundle = bundleBase->As<TTabletCellBundle>();
            InitializeGossipValue(&bundle->ResourceUsage(), Bootstrap_);
        }

        if (RecomputeAllTabletCellStatistics_) {
            RecomputeAllTabletCellStatistics();
        }

        TabletActionManager_->OnAfterCellManagerSnapshotLoaded();
    }

    void Clear() override
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        TMasterAutomatonPart::Clear();

        TabletMap_.Clear();
        TableReplicaMap_.Clear();

        DefaultTabletCellBundle_ = nullptr;
        NonAvenueTabletCount_ = 0;
        MigrateLegacyBaseIOConfigs_ = false;
        RecomputeAllTabletCellStatistics_ = false;
    }

    void SetZeroState() override
    {
        InitBuiltins();
    }

    void CheckInvariants() override
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        TMasterAutomatonPart::CheckInvariants();

        YT_TLOG_INFO("Started validating table replica weak ref counters");

        THashMap<TTableReplica*, int> replicaToExpectedWeakRefCounter;
        for (auto [id, tabletBase] : Tablets()) {
            if (tabletBase->GetType() == EObjectType::Tablet) {
                auto* tablet = tabletBase->As<TTablet>();
                for (const auto& [replica, _] : tablet->Replicas()) {
                    ++replicaToExpectedWeakRefCounter[replica.Get()];
                }
            }
        }

        for (const auto& [_, replica] : TableReplicaMap_) {
            auto expectedWeakRefCount = GetOrDefault(replicaToExpectedWeakRefCounter, replica);
            auto actualWeakRefCount = replica->GetObjectWeakRefCounter();
            YT_TLOG_FATAL_UNLESS(actualWeakRefCount == expectedWeakRefCount, "Table replica has wrong weak ref counter")
                .With("ReplicaId", replica->GetId())
                .With("ExpectedWeakRefCount", expectedWeakRefCount)
                .With("ActualWeakRefCount", actualWeakRefCount);
        }

        YT_TLOG_INFO("Finished validating table replica weak ref counters");
    }

    template <class T>
    T* GetBuiltin(T*& builtin)
    {
        if (!builtin) {
            InitBuiltins();
        }
        YT_VERIFY(builtin);
        return builtin;
    }

    void InitBuiltins()
    {
        const auto& securityManager = Bootstrap_->GetSecurityManager();

        // Cell bundles

        // default
        if (EnsureBuiltinCellBundleInitialized(DefaultTabletCellBundle_, DefaultTabletCellBundleId_, DefaultTabletCellBundleName)) {
            DefaultTabletCellBundle_->Acd().AddEntry(TAccessControlEntry(
                ESecurityAction::Allow,
                securityManager->GetUsersGroup(),
                EPermission::Use));
            DefaultTabletCellBundle_->ResourceLimits().SetTabletCount(100'000);
            DefaultTabletCellBundle_->ResourceLimits().SetTabletStaticMemory(1_TB);
        }
    }

    bool EnsureBuiltinCellBundleInitialized(TTabletCellBundle*& cellBundle, TTabletCellBundleId id, const std::string& name)
    {
        if (cellBundle) {
            return false;
        }
        const auto& cellManager = Bootstrap_->GetTamedCellManager();
        if (auto* bundle = cellManager->FindCellBundle(id)) {
            YT_VERIFY(bundle->GetType() == EObjectType::TabletCellBundle);
            cellBundle = bundle->As<TTabletCellBundle>();
            return false;
        }
        auto options = New<TTabletCellOptions>();
        options->ChangelogAccount = DefaultStoreAccountName;
        options->SnapshotAccount = DefaultStoreAccountName;

        auto holder = TPoolAllocator::New<TTabletCellBundle>(id);
        InitializeGossipValue(&holder->ResourceUsage(), Bootstrap_);
        cellBundle = cellManager->CreateCellBundle(name, std::move(holder), std::move(options))
            ->As<TTabletCellBundle>();
        return true;
    }

    void OnTabletCellStatisticsGossip()
    {
        const auto& multicellManager = Bootstrap_->GetMulticellManager();
        if (!multicellManager->IsLocalMasterCellRegistered()) {
            return;
        }

        YT_TLOG_INFO("Sending tablet cell statistics gossip message");

        NProto::TReqSetTabletCellStatistics request;
        request.set_cell_tag(ToProto(multicellManager->GetCellTag()));

        const auto& cellManager = Bootstrap_->GetTamedCellManager();
        for (auto* cellBase : GetValuesSortedByKey(cellManager->Cells(ECellarType::Tablet))) {
            if (!IsObjectAlive(cellBase)) {
                continue;
            }

            YT_VERIFY(cellBase->GetType() == EObjectType::TabletCell);
            auto* cell = cellBase->As<TTabletCell>();
            auto* entry = request.add_entries();
            ToProto(entry->mutable_tablet_cell_id(), cell->GetId());

            if (multicellManager->IsPrimaryMaster()) {
                ToProto(entry->mutable_statistics(), cell->GossipStatistics().Cluster());
            } else {
                ToProto(entry->mutable_statistics(), cell->GossipStatistics().Local());
            }
        }

        if (multicellManager->IsPrimaryMaster()) {
            multicellManager->PostToSecondaryMasters(request, false);
        } else {
            multicellManager->PostToPrimaryMaster(request, false);
        }
    }

    void HydraSetTabletCellStatistics(NProto::TReqSetTabletCellStatistics* request)
    {
        auto cellTag = FromProto<TCellTag>(request->cell_tag());

        const auto& multicellManager = Bootstrap_->GetMulticellManager();
        YT_VERIFY(multicellManager->IsPrimaryMaster() || cellTag == multicellManager->GetPrimaryCellTag());

        if (!multicellManager->IsRegisteredMasterCell(cellTag)) {
            YT_TLOG_ERROR("Received tablet cell statistics gossip message from unknown cell")
                .With("CellTag", cellTag);
            return;
        }

        YT_TLOG_INFO("Received tablet cell statistics gossip message")
            .With("CellTag", cellTag);

        for (const auto& entry : request->entries()) {
            auto cellId = FromProto<TTabletCellId>(entry.tablet_cell_id());
            auto* cell = FindTabletCell(cellId);
            if (!IsObjectAlive(cell)) {
                continue;
            }

            auto newStatistics = FromProto<TTabletCellStatistics>(entry.statistics());

            if (multicellManager->IsPrimaryMaster()) {
                *cell->GossipStatistics().Remote(cellTag) = newStatistics;
            } else {
                cell->GossipStatistics().Cluster() = newStatistics;
            }
        }
    }

    void OnTabletNodeHeartbeat(
        TNode* node,
        NTabletNodeTrackerClient::NProto::TReqHeartbeat* request,
        NTabletNodeTrackerClient::NProto::TRspHeartbeat* /*response*/)
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        NProfiling::TWallTimer timer;

        const auto& tableManager = Bootstrap_->GetTableManager();

        // Copy tablet statistics, update performance counters and table replica statistics.
        auto now = TInstant::Now();

        for (auto& tabletInfo : request->tablets()) {
            auto tabletId = FromProto<TTabletId>(tabletInfo.tablet_id());
            auto mountRevision = FromProto<NHydra::TRevision>(tabletInfo.mount_revision());

            auto* tabletBase = FindTablet(tabletId);
            if (!IsObjectAlive(tabletBase)) {
                continue;
            }

            auto* servant = tabletBase->FindServant(mountRevision);
            if (!servant || servant->GetState() == ETabletState::Unmounted) {
                continue;
            }

            YT_VERIFY(tabletBase->GetType() == EObjectType::Tablet);
            auto* tablet = tabletBase->As<TTablet>();

            auto cell = servant->GetCell();
            if (!IsObjectAlive(cell)) {
                continue;
            }

            auto* slot = node->FindCellSlot(cell);
            if (!slot || (slot->PeerState != EPeerState::Leading && slot->PeerState != EPeerState::LeaderRecovery)) {
                continue;
            }

            auto tabletStatistics = tablet->GetTabletStatistics(servant->IsAuxiliary());
            if (!servant->IsAuxiliary()) {
                tablet->GetTable()->DiscountTabletStatistics(tabletStatistics);
            }
            cell->GossipStatistics().Local() -= tabletStatistics;

            if (servant->IsAuxiliary()) {
                tablet->AuxiliaryNodeStatistics() = tabletInfo.statistics();
            } else {
                tablet->NodeStatistics() = tabletInfo.statistics();
            }

            tabletStatistics = tablet->GetTabletStatistics(servant->IsAuxiliary());
            if (!servant->IsAuxiliary()) {
                tablet->GetTable()->AccountTabletStatistics(tabletStatistics);
            }
            cell->GossipStatistics().Local() += tabletStatistics;

            auto* table = tablet->GetTable();
            if (table) {
                table->SetLastCommitTimestamp(std::max(
                    table->GetLastCommitTimestamp(),
                    FromProto<NTransactionClient::TTimestamp>(tablet->NodeStatistics().last_commit_timestamp())));

                if (tablet->NodeStatistics().has_modification_time()) {
                    auto modificationTime = FromProto<TInstant>(tablet->NodeStatistics().modification_time());
                    if (modificationTime > table->GetModificationTime()) {
                        table->SetModificationTime(modificationTime);
                        if (GetDynamicConfig()->UpdateTableContentRevisionOnHeartbeat) {
                            Bootstrap_->GetCypressManager()->SetModified(table, EModificationType::Content);
                        }
                    }
                }

                if (tablet->NodeStatistics().has_access_time()) {
                    table->SetAccessTime(std::max(
                        table->GetAccessTime(),
                        FromProto<TInstant>(tablet->NodeStatistics().access_time())));
                }

                if (EnableUpdateStatisticsOnHeartbeat_) {
                    tableManager->ScheduleStatisticsUpdate(
                        table,
                        TStatisticsUpdateRequest{
                            .UpdateDataStatistics = true,
                            .UpdateTabletResourceUsage = false,
                            .UpdateModificationTime = true,
                            .UpdateAccessTime = true,
                            .UseNativeContentRevisionCas = false,
                        });
                }
            }

            #define XX(name, Name) tablet->PerformanceCounters().Name.Update( \
                tabletInfo.performance_counters().name ## _count(), \
                now);
            ITERATE_TABLET_PERFORMANCE_COUNTERS(XX)
            #undef XX

            tablet->SetTabletErrorCount(tabletInfo.error_count());

            int replicationErrorCount = 0;
            for (const auto& protoReplicaInfo : tabletInfo.replicas()) {
                auto replicaId = FromProto<TTableReplicaId>(protoReplicaInfo.replica_id());
                auto* replica = FindTableReplica(replicaId);
                if (!replica) {
                    continue;
                }

                auto* replicaInfo = tablet->FindReplicaInfo(replica);
                if (!replicaInfo) {
                    continue;
                }

                PopulateTableReplicaInfoFromStatistics(replicaInfo, protoReplicaInfo.statistics());

                replicaInfo->SetHasError(protoReplicaInfo.has_error());
                replicationErrorCount += protoReplicaInfo.has_error();
            }
            tablet->SetReplicationErrorCount(replicationErrorCount);

            TabletBalancer_->OnTabletHeartbeat(tablet);
        }

        TabletNodeHeartbeatCounter_.Add(timer.GetElapsedTime());
    }

    void HydraUpdateUpstreamTabletState(NProto::TReqUpdateUpstreamTabletState* request)
    {
        auto tableId = FromProto<TTableId>(request->table_id());
        auto transactionId = FromProto<TTransactionId>(request->last_mount_transaction_id());
        auto actualState = request->has_actual_tablet_state()
            ? std::optional(FromProto<ETabletState>(request->actual_tablet_state()))
            : std::nullopt;
        auto expectedState = request->has_expected_tablet_state()
            ? std::optional(FromProto<ETabletState>(request->expected_tablet_state()))
            : std::nullopt;

        const auto& cypressManager = Bootstrap_->GetCypressManager();
        auto* node = cypressManager->FindNode(TVersionedNodeId(tableId));
        if (!IsObjectAlive(node)) {
            return;
        }

        YT_VERIFY(IsTabletOwnerType(node->GetType()));
        auto* tabletOwner = node->As<TTabletOwnerBase>();

        YT_TLOG_DEBUG("Received update upstream tablet state request")
            .With("TableId", tableId)
            .With("ActualTabletState", actualState)
            .With("ExpectedTabletState", expectedState)
            .With("ExpectedLastMountTransactionId", transactionId)
            .With("ActualLastMountTransactionId", tabletOwner->GetLastMountTransactionId());

        if (actualState) {
            tabletOwner->SetActualTabletState(*actualState);
        }

        if (transactionId == tabletOwner->GetLastMountTransactionId()) {
            if (expectedState) {
                tabletOwner->SetExpectedTabletState(*expectedState);
            }
            tabletOwner->SetLastMountTransactionId(TTransactionId());
        }
    }

    void HydraUpdateTabletState(NProto::TReqUpdateTabletState* request)
    {
        const auto& multicellManager = Bootstrap_->GetMulticellManager();
        YT_VERIFY(multicellManager->IsSecondaryMaster());

        auto tableId = FromProto<TTableId>(request->table_id());
        const auto& cypressManager = Bootstrap_->GetCypressManager();
        auto* node = cypressManager->FindNode(TVersionedNodeId(tableId));
        if (!IsObjectAlive(node)) {
            return;
        }

        YT_VERIFY(IsTabletOwnerType(node->GetType()));
        auto* tabletOwner = node->As<TTabletOwnerBase>();
        auto transactionId = FromProto<TTransactionId>(request->last_mount_transaction_id());
        tabletOwner->SetPrimaryLastMountTransactionId(transactionId);

        YT_TLOG_DEBUG("Table tablet state check request received")
            .With("TableId", tabletOwner->GetId())
            .With("LastMountTransactionId", tabletOwner->GetLastMountTransactionId())
            .With("PrimaryLastMountTransactionId", tabletOwner->GetPrimaryLastMountTransactionId());

        UpdateTabletState(tabletOwner);
    }

    void SendReshardRedirectionHint(
        TTabletCellId cellId,
        const std::vector<TTabletBaseRawPtr>& newTablets,
        const std::vector<TTabletBaseRawPtr>& oldTablets,
        const std::vector<NHydra::TRevision>& oldTabletMountRevisions) override
    {
        NTabletNode::NProto::TReqSetReshardRedirectionHint request;

        for (const auto& [tablet, mountRevision] : Zip(oldTablets, oldTabletMountRevisions)) {
            ToProto(request.add_old_tablet_ids(), tablet->GetId());
            request.add_old_tablet_mount_revisions(ToProto(mountRevision));
        }

        for (const auto& tablet : newTablets) {
            ToProto(request.add_new_tablet_ids(), tablet->GetId());
            ToProto(request.add_new_tablet_pivot_keys(), tablet->As<TTablet>()->GetPivotKey());
        }

        request.set_new_tablets_mount_revision(ToProto(GetCurrentMutationContext()->GetVersion().ToRevision()));

        const auto& hiveManager = Bootstrap_->GetHiveManager();
        auto mailbox = hiveManager->GetMailbox(cellId);
        hiveManager->PostMessage(mailbox, request);
    }

    void UpdateTabletState(TTabletOwnerBase* table)
    {
        if (!IsObjectAlive(table)) {
            return;
        }

        if (table->IsExternal()) {
            // Primary master is the coordinator of 2pc and commits after secondary to hold the exclusive lock.
            // (It is necessary for primary master to hold the lock longer to prevent
            // user from locking the node while secondary master still performs 2pc.)
            // Thus, secondary master can commit and send updates when primary master is not ready yet.
            // Here we ask secondary master to resend tablet state.

            NProto::TReqUpdateTabletState request;
            ToProto(request.mutable_table_id(), table->GetId());
            ToProto(request.mutable_last_mount_transaction_id(), table->GetLastMountTransactionId());

            const auto& multicellManager = Bootstrap_->GetMulticellManager();
            multicellManager->PostToMaster(request, table->GetExternalCellTag());

            YT_TLOG_DEBUG("Table tablet state check requested")
                .With("TableId", table->GetId())
                .With("LastMountTransactionId", table->GetLastMountTransactionId());
            return;
        }

        // TODO(savrus): Remove this after testing multicell on real cluster is done.
        YT_TLOG_DEBUG("Table tablet state check started")
            .With("TableId", table->GetId())
            .With("LastMountTransactionId", table->GetLastMountTransactionId())
            .With("PrimaryLastMountTransactionId", table->GetPrimaryLastMountTransactionId())
            .With("TabletCountByState", ConvertToYsonString(table->TabletCountByState(), EYsonFormat::Text).ToString())
            .With("TabletCountByExpectedState", ConvertToYsonString(table->TabletCountByExpectedState(), EYsonFormat::Text).ToString());


        if (table->TabletCountByExpectedState()[ETabletState::Unmounting] > 0 ||
            table->TabletCountByExpectedState()[ETabletState::Freezing] > 0 ||
            table->TabletCountByExpectedState()[ETabletState::FrozenMounting] > 0 ||
            table->TabletCountByExpectedState()[ETabletState::Mounting] > 0 ||
            table->TabletCountByExpectedState()[ETabletState::Unfreezing] > 0)
        {
            return;
        }

        {
            // Just sanity check.
            auto tabletCount =
                table->TabletCountByExpectedState()[ETabletState::Mounted] +
                table->TabletCountByExpectedState()[ETabletState::Unmounted] +
                table->TabletCountByExpectedState()[ETabletState::Frozen];
            YT_VERIFY(tabletCount == std::ssize(table->Tablets()));
        }

        auto actualState = table->ComputeActualTabletState();
        std::optional<ETabletState> expectedState;

        if (table->GetLastMountTransactionId()) {
            if (table->TabletCountByExpectedState()[ETabletState::Mounted] > 0) {
                expectedState = ETabletState::Mounted;
            } else if (table->TabletCountByExpectedState()[ETabletState::Frozen] > 0) {
                expectedState = ETabletState::Frozen;
            } else {
                expectedState = ETabletState::Unmounted;
            }
        }

        YT_TLOG_DEBUG("Table tablet state updated")
            .With("TableId", table->GetId())
            .With("ActualTabletState", actualState)
            .With("ExpectedTabletState", expectedState)
            .With("LastMountTransactionId", table->GetLastMountTransactionId())
            .With("PrimaryLastMountTransactionId", table->GetPrimaryLastMountTransactionId());

        table->SetActualTabletState(actualState);
        if (expectedState) {
            table->SetExpectedTabletState(*expectedState);
        }

        if (table->IsNative()) {
            YT_VERIFY(!table->GetPrimaryLastMountTransactionId());
            table->SetLastMountTransactionId(TTransactionId());
        } else {
            const auto& multicellManager = Bootstrap_->GetMulticellManager();
            YT_VERIFY(multicellManager->IsSecondaryMaster());

            // Check that primary master is waiting to clear LastMountTransactionId.
            bool clearLastMountTransactionId = table->GetLastMountTransactionId() &&
                table->GetLastMountTransactionId() == table->GetPrimaryLastMountTransactionId();

            // Statistics should be correct before setting the tablet state.
            const auto& tableManager = Bootstrap_->GetTableManager();
            tableManager->SendStatisticsUpdate(table);

            NProto::TReqUpdateUpstreamTabletState request;
            ToProto(request.mutable_table_id(), table->GetId());
            request.set_actual_tablet_state(ToProto(actualState));
            if (clearLastMountTransactionId) {
                ToProto(request.mutable_last_mount_transaction_id(), table->GetLastMountTransactionId());
            }
            if (expectedState) {
                request.set_expected_tablet_state(ToProto(*expectedState));
            }

            multicellManager->PostToMaster(request, table->GetNativeCellTag());

            if (clearLastMountTransactionId) {
                table->SetLastMountTransactionId(TTransactionId());
                table->SetPrimaryLastMountTransactionId(TTransactionId());
            }
        }
    }

    TTabletServant* FindServantForStateTransition(
        TTabletBase* tablet,
        TRevision mountRevision,
        TCellId senderId,
        bool senderIsCell,
        TStringBuf changeType)
    {
        if (tablet->GetState() == ETabletState::Unmounted) {
            if (!tablet->GetWasForcefullyUnmounted()) {
                // NB: This may happen if the tablet was unmounted while the smooth movement auxiliary
                // servant was mounting. Although auxiliary servant is forcefully unmounted, its
                // "mounted" notification may still arrive after the tablet has been completely
                // unmounted.
                YT_TLOG_WARNING("Unexpected notification received by an unmounted tablet, ignored")
                    .With("TabletId", tablet->GetId())
                    .With("SenderId", senderId)
                    .With("NotificationType", changeType)
                    .WithFormat("MountRevision", "%x", mountRevision);
            }
            return nullptr;
        }

        TTabletServant* servant = nullptr;

        YT_VERIFY(mountRevision);

        servant = tablet->FindServant(mountRevision);
        if (!servant) {
            YT_TLOG_WARNING("Notification received by a tablet with wrong mount revision, ignored")
                .With("TabletId", tablet->GetId())
                .WithFormat("MainServantMountRevision", "%x", tablet->Servant().GetMountRevision())
                .WithFormat("RequestMountRevision", "%x", mountRevision)
                .With("SenderId", senderId)
                .With("NotificationType", changeType);
            return nullptr;
        }

        auto expectedSenderId = senderIsCell
            ? GetObjectId(servant->GetCell())
            : tablet->GetNodeEndpointId();

        // This condition should never be violated given that mount revision check passed.
        if (senderId != expectedSenderId) {
            YT_TLOG_ALERT("Notification received from unexpected sender, ignored")
                .With("TabletId", tablet->GetId())
                .With("State", tablet->GetState())
                .With("SenderId", senderId)
                .With("TabletCellId", GetObjectId(tablet->Servant().GetCell()))
                .WithFormat("MountRevision", "%x", servant->GetMountRevision())
                .With("NotificationType", changeType);
            return nullptr;
        }

        return servant;
    }

    void HydraOnTabletMounted(NProto::TRspMountTablet* response)
    {
        auto tabletId = FromProto<TTabletId>(response->tablet_id());
        YT_VERIFY(TypeFromId(tabletId) == EObjectType::Tablet);

        auto frozen = response->frozen();
        OnTabletMounted(tabletId, frozen, FromProto<NHydra::TRevision>(response->mount_revision()));
    }

    void HydraOnHunkTabletMounted(NProto::TRspMountHunkTablet* response)
    {
        auto tabletId = FromProto<TTabletId>(response->tablet_id());
        YT_VERIFY(TypeFromId(tabletId) == EObjectType::HunkTablet);
        OnTabletMounted(tabletId, /*frozen*/ false, FromProto<NHydra::TRevision>(response->mount_revision()));
    }

    void OnTabletMounted(TTabletId tabletId, bool frozen, TRevision mountRevision)
    {
        auto* tablet = FindTablet(tabletId);
        if (!IsObjectAlive(tablet)) {
            return;
        }

        auto senderId = GetHiveMutationSenderId();
        auto* servant = FindServantForStateTransition(
            tablet,
            mountRevision,
            senderId,
            /*senderIsCell*/ true,
            "Mounted");
        if (!servant) {
            return;
        }

        if (servant->IsAuxiliary()) {
            YT_VERIFY(tablet->GetState() == ETabletState::Mounted);
            YT_VERIFY(servant->GetState() == ETabletState::Mounting);
            servant->SetState(ETabletState::Mounted);

            TabletActionManager_->OnTabletActionStateChanged(tablet->GetAction());

            YT_TLOG_DEBUG("Auxiliary servant mounted")
                .With("TableId", tablet->GetOwner()->GetId())
                .With("TabletId", tablet->GetId());

            return;
        }

        auto state = tablet->GetState();
        if (state != ETabletState::Mounting && state != ETabletState::FrozenMounting) {
            if (!tablet->GetWasForcefullyUnmounted()) {
                YT_TLOG_ALERT("Mounted notification received for a tablet in wrong state, ignored")
                    .With("TabletId", tabletId)
                    .With("State", state);
            }
            return;
        }

        auto* table = tablet->GetOwner();
        auto* cell = tablet->GetCell();

        YT_TLOG_DEBUG("Tablet mounted")
            .With("TableId", table->GetId())
            .With("TabletId", tablet->GetId())
            .WithFormat("MountRevision", "%x", tablet->Servant().GetMountRevision())
            .With("CellId", cell->GetId())
            .With("Frozen", frozen);

        {
            auto newState = frozen ? ETabletState::Frozen : ETabletState::Mounted;
            servant->SetState(newState);
            tablet->SetState(newState);
        }

        TabletActionManager_->OnTabletActionStateChanged(tablet->GetAction());
        UpdateTabletState(table);
    }

    void HydraOnTabletUnmounted(NProto::TRspUnmountTablet* response)
    {
        auto tabletId = FromProto<TTabletId>(response->tablet_id());
        YT_VERIFY(TypeFromId(tabletId) == EObjectType::Tablet);

        auto* tablet = FindTablet(tabletId);
        if (!IsObjectAlive(tablet)) {
            return;
        }

        auto senderId = GetHiveMutationSenderId();
        auto* servant = FindServantForStateTransition(
            tablet,
            FromProto<NHydra::TRevision>(response->mount_revision()),
            senderId,
            /*senderIsCell*/ false,
            "Unmounted");
        if (!servant) {
            return;
        }

        if (!ValidateTabletServantUnmounted(tablet, servant, senderId)) {
            return;
        }

        if (auto& auxiliaryServant = tablet->AuxiliaryServant()) {
            DeallocateAuxiliaryServant(tablet);
        }

        auto* typedTablet = tablet->As<TTablet>();

        // COMPAT(ponasenko-rs): Assume physically sorted tablets always have has_conflict_horizon_timestamp
        // after EMasterReign::AddPerTabletConflictHorizonTimestamp is removed.
        if (response->has_conflict_horizon_timestamp()) {
            YT_VERIFY(typedTablet->GetTable()->IsPhysicallySorted());
            typedTablet->SetConflictHorizonTimestamp(FromProto<NTransactionClient::TTimestamp>(response->conflict_horizon_timestamp()));
        }

        if (response->has_replication_progress()) {
            typedTablet->ReplicationProgress() = FromProto<TReplicationProgress>(response->replication_progress());
        }

        TabletChunkManager_->SetTabletEdenStoreIds(
            typedTablet,
            FromProto<std::vector<TStoreId>>(response->mount_hint().eden_store_ids()));
        DiscardDynamicStores(typedTablet);

        const auto& chunkManager = Bootstrap_->GetChunkManager();
        for (const auto& protoChunkId : response->prolonged_chunks_to_remove()) {
            auto chunkId = FromProto<TChunkId>(protoChunkId);
            chunkManager->ExpireProlongedChunk(chunkId, TChunkProlongationCookie(tabletId));
            bool erased = typedTablet->ProlongedChunks().erase(chunkId);

            YT_TLOG_DEBUG_UNLESS(erased, "Expired prolonged chunk missing from tablet")
                .With("ChunkId", chunkId)
                .With("TabletId", tabletId);
        }
        if (!typedTablet->ProlongedChunks().empty()) {
            YT_TLOG_ALERT("Tablet contains prolonged chunks after unmount, clearing")
                .With("TabletId", tabletId)
                .With("ChunkIds", typedTablet->ProlongedChunks());

            typedTablet->ProlongedChunks().clear();
        }

        DoTabletServantUnmounted(tablet, servant, /*force*/ false);

        TabletActionManager_->OnTabletActionStateChanged(tablet->GetAction());
    }

    void HydraOnHunkTabletUnmounted(NProto::TRspUnmountHunkTablet* response)
    {
        auto tabletId = FromProto<TTabletId>(response->tablet_id());
        YT_VERIFY(TypeFromId(tabletId) == EObjectType::HunkTablet);

        auto* tablet = FindTablet(tabletId);
        if (!IsObjectAlive(tablet)) {
            return;
        }

        if (!ValidateTabletServantUnmounted(tablet, &tablet->Servant(), GetHiveMutationSenderId())) {
            return;
        }

        auto* hunkTablet = tablet->As<THunkTablet>();
        DoTabletServantUnmounted(hunkTablet, &hunkTablet->Servant(), /*force*/ false);

        TabletActionManager_->OnTabletActionStateChanged(hunkTablet->GetAction());
    }

    void HydraOnTabletFrozen(NProto::TRspFreezeTablet* response)
    {
        auto tabletId = FromProto<TTabletId>(response->tablet_id());
        YT_VERIFY(TypeFromId(tabletId) == EObjectType::Tablet);
        auto* tabletBase = FindTablet(tabletId);
        if (!IsObjectAlive(tabletBase)) {
            return;
        }

        auto* tablet = tabletBase->As<TTablet>();
        auto senderId = GetHiveMutationSenderId();
        auto* servant = FindServantForStateTransition(
            tablet,
            FromProto<NHydra::TRevision>(response->mount_revision()),
            senderId,
            /*senderIsCell*/ false,
            "Frozen");
        if (!servant) {
            return;
        }

        YT_VERIFY(!tablet->AuxiliaryServant());

        auto* table = tablet->GetTable();
        auto* cell = tablet->GetCell();

        auto state = tablet->GetState();
        if (state != ETabletState::Freezing) {
            if (!tablet->GetWasForcefullyUnmounted()) {
                YT_TLOG_ALERT("Frozen notification received for a tablet in wrong state, ignored")
                    .With("TabletId", tabletId)
                    .With("State", state);
            }
            return;
        }

        TabletChunkManager_->SetTabletEdenStoreIds(
            tablet,
            FromProto<std::vector<TStoreId>>(response->mount_hint().eden_store_ids()));

        DiscardDynamicStores(tablet);

        YT_TLOG_DEBUG("Tablet frozen")
            .With("TableId", table->GetId())
            .With("TabletId", tablet->GetId())
            .With("CellId", cell->GetId());

        servant->SetState(ETabletState::Frozen);
        tablet->SetState(ETabletState::Frozen);

        // COMPAT(ponasenko-rs): Assume physically sorted tablets always have has_conflict_horizon_timestamp
        // after EMasterReign::AddPerTabletConflictHorizonTimestamp is removed.
        if (response->has_conflict_horizon_timestamp()) {
            YT_VERIFY(table->IsPhysicallySorted());
            tablet->SetConflictHorizonTimestamp(FromProto<NTransactionClient::TTimestamp>(response->conflict_horizon_timestamp()));
        }

        TabletActionManager_->OnTabletActionStateChanged(tablet->GetAction());
        UpdateTabletState(table);
    }

    void HydraOnTabletUnfrozen(NProto::TRspUnfreezeTablet* response)
    {
        auto tabletId = FromProto<TTabletId>(response->tablet_id());
        YT_VERIFY(TypeFromId(tabletId) == EObjectType::Tablet);
        auto* tablet = FindTablet(tabletId);
        if (!IsObjectAlive(tablet)) {
            return;
        }

        auto senderId = GetHiveMutationSenderId();
        auto* servant = FindServantForStateTransition(
            tablet,
            FromProto<NHydra::TRevision>(response->mount_revision()),
            senderId,
            /*senderIsCell*/ false,
            "Unfrozen");
        if (!servant) {
            return;
        }

        auto* table = tablet->GetOwner();
        auto* cell = tablet->GetCell();

        auto state = tablet->GetState();
        if (state != ETabletState::Unfreezing) {
            if (!tablet->GetWasForcefullyUnmounted()) {
                YT_TLOG_ALERT("Unfrozen notification received for a tablet in wrong state, ignored")
                    .With("TabletId", tabletId)
                    .With("State", state);
            }
            return;
        }

        YT_TLOG_DEBUG("Tablet unfrozen")
            .With("TableId", table->GetId())
            .With("TabletId", tablet->GetId())
            .With("CellId", cell->GetId());

        servant->SetState(ETabletState::Mounted);
        tablet->SetState(ETabletState::Mounted);
        TabletActionManager_->OnTabletActionStateChanged(tablet->GetAction());
        UpdateTabletState(table);
    }

    void HydraOnTabletProvisionallyFlushed(NProto::TRspProvisionalFlush* response)
    {
        auto tabletId = FromProto<TTabletId>(response->tablet_id());
        auto* tablet = FindTablet(tabletId);
        if (!IsObjectAlive(tablet)) {
            return;
        }

        if (!tablet->GetAction()) {
            return;
        }

        tablet->GetAction()->FlushingTablets().erase(tabletId);

        YT_TLOG_DEBUG("Tablet has been provisionally flushed")
            .With("TableId", tablet->GetOwner()->GetId())
            .With("TabletId", tablet->GetId())
            .With("CellId", tablet->GetCell()->GetId());

        TabletActionManager_->OnTabletActionStateChanged(tablet->GetAction());
    }

    void HydraOnTabletTransitionCanceled(NProto::TRspCancelTabletTransition* response)
    {
        auto tabletId = FromProto<TTabletId>(response->tablet_id());
        YT_VERIFY(TypeFromId(tabletId) == EObjectType::Tablet);

        auto* tablet = FindTablet(tabletId);
        if (!IsObjectAlive(tablet)) {
            return;
        }

        auto senderId = GetHiveMutationSenderId();
        auto* servant = FindServantForStateTransition(
            tablet,
            FromProto<NHydra::TRevision>(response->mount_revision()),
            senderId,
            /*senderIsCell*/ false,
            "Cancel");
        if (!servant) {
            YT_TLOG_DEBUG("Failed to cancel tablet transition: invalid mount revision")
                .With("TabletId", tablet->GetId())
                .WithFormat("TabletMountRevision", "%x", tablet->Servant().GetMountRevision())
                .WithFormat("RequestMountRevision", "%x", response->mount_revision());
            return;
        }

        if (tablet->GetState() != ETabletState::Freezing && tablet->GetState() != ETabletState::Unmounting) {
            YT_TLOG_ALERT("Tablet transition cancelation response received by a tablet in wrong state, ignored")
                .With("TabletId", tablet->GetId())
                .With("State", tablet->GetState());
            return;
        }

        YT_VERIFY(!tablet->AuxiliaryServant());
        YT_VERIFY(!tablet->GetAction());

        auto previousState = tablet->GetState();
        auto newState = FromProto<ETabletState>(response->actual_tablet_state());

        tablet->SetState(newState);
        servant->SetState(newState);

        YT_TLOG_DEBUG("Tablet transition canceled")
            .With("TableId", tablet->GetOwner()->GetId())
            .With("TabletId", tablet->GetId())
            .With("PreviousState", previousState)
            .With("NewState", newState);

        UpdateTabletState(tablet->GetOwner());
    }

    void HydraSwitchServant(NProto::TReqSwitchServant* request)
    {
        auto tabletId = FromProto<TTabletId>(request->tablet_id());
        auto sourceMountRevision = FromProto<NHydra::TRevision>(request->source_mount_revision());
        auto targetMountRevision = FromProto<NHydra::TRevision>(request->target_mount_revision());

        auto* tablet = FindTablet(tabletId);
        if (!IsObjectAlive(tablet)) {
            return;
        }

        auto& mainServant = tablet->Servant();
        auto& auxiliaryServant = tablet->AuxiliaryServant();

        if (mainServant.GetMountRevision() != sourceMountRevision ||
            auxiliaryServant.GetMountRevision() != targetMountRevision)
        {
            YT_TLOG_DEBUG("Mount revision mismatch, will not switch servants")
                .With("TabletId", tablet->GetId())
                .WithFormat("ExpectedSourceMountRevision", "%x", sourceMountRevision)
                .WithFormat("ExpectedTargetMountRevision", "%x", targetMountRevision)
                .WithFormat("ActualSourceMountRevision", "%x", mainServant.GetMountRevision())
                .WithFormat("ActualTargetMountRevision", "%x", auxiliaryServant.GetMountRevision());
            return;
        }

        mainServant.Swap(&auxiliaryServant);

        if (tablet->GetType() == EObjectType::Tablet) {
            auto* typedTablet = tablet->As<TTablet>();
            auto* table = tablet->GetOwner()->As<TTableNode>();

            table->DiscountTabletStatistics(typedTablet->GetTabletStatistics());
            std::swap(typedTablet->NodeStatistics(), typedTablet->AuxiliaryNodeStatistics());
            table->AccountTabletStatistics(typedTablet->GetTabletStatistics());
        }

        Bootstrap_->GetAvenueDirectory()->UpdateEndpoint(
            tablet->GetNodeEndpointId(),
            mainServant.GetCell()->GetId());

        YT_TLOG_DEBUG("Servant switched")
            .With("TabletId", tabletId)
            .With("SourceCellId", GetObjectId(auxiliaryServant.GetCell()))
            .With("TargetCellId", GetObjectId(mainServant.GetCell()));
    }

    void DeallocateAuxiliaryServant(TTabletBase* tablet) override
    {
        auto& auxiliaryServant = tablet->AuxiliaryServant();

        YT_TLOG_DEBUG("Deallocating auxiliary servant")
            .With("TabletId", tablet->GetId())
            .With("CellId", auxiliaryServant.GetCell()->GetId());

        NTabletNode::NProto::TReqUnmountTablet req;
        ToProto(req.mutable_tablet_id(), tablet->GetId());
        req.set_force(true);
        const auto& hiveManager = Bootstrap_->GetHiveManager();
        auto mailbox = hiveManager->GetMailbox(auxiliaryServant.GetCell()->GetId());
        hiveManager->PostMessage(mailbox, req);

        DoTabletServantUnmounted(tablet, &auxiliaryServant, /*force*/ true);

        tablet->SetTabletwiseAvenueEndpointId({});
        tablet->Servant().SetMovementRole(NTabletNode::ESmoothMovementRole::None);

        TabletActionManager_->OnTabletActionStateChanged(tablet->GetAction());
    }

    void HydraDeallocateServant(NProto::TReqDeallocateServant* request)
    {
        auto tabletId = FromProto<TTabletId>(request->tablet_id());
        auto auxiliaryMountRevision = FromProto<NHydra::TRevision>(request->auxiliary_mount_revision());

        auto* tablet = FindTablet(tabletId);
        if (!tablet) {
            return;
        }

        auto& mainServant = tablet->Servant();
        auto& auxiliaryServant = tablet->AuxiliaryServant();

        if (auxiliaryServant.GetMountRevision() != auxiliaryMountRevision) {
            YT_TLOG_DEBUG("Mount revision mismatch, will not deallocate servant")
                .With("TabletId", tablet->GetId())
                .WithFormat("ExpectedAuxiliaryMountRevision", "%x", auxiliaryMountRevision)
                .WithFormat("ActualSourceMountRevision", "%x", mainServant.GetMountRevision())
                .WithFormat("ActualTargetMountRevision", "%x", auxiliaryServant.GetMountRevision());

            return;
        }

        DeallocateAuxiliaryServant(tablet);
    }

    void HydraReportSmoothMovementProgress(NProto::TReqReportSmoothMovementProgress* request)
    {
        auto tabletId = FromProto<TTabletId>(request->tablet_id());
        auto mountRevision = FromProto<NHydra::TRevision>(request->mount_revision());
        auto stage = FromProto<NTabletNode::ESmoothMovementStage>(request->stage());

        auto* tablet = FindTablet(tabletId);
        if (!tablet) {
            return;
        }

        auto* servant = tablet->FindServant(mountRevision);
        if (!servant) {
            return;
        }

        servant->SetMovementStage(stage);
    }

    void HydraReportSmoothMovementAborted(NProto::TReqReportSmoothMovementAborted* response)
    {
        // This mutation is always triggered by a Hive message from node which can be sent
        // in two contexts.
        // 1. Master has aborted smooth movement by itself, and node responds with
        // TReqReportSmoothMovementAborted. Tablet is already unbound from the action
        // but its auxiliary servant (if present) must be deallocated now.
        // 2. Smooth movement is aborted by node. In this case master must deallocate
        // auxiliary servant and fail tablet action immediately.

        auto tabletId = FromProto<TTabletId>(response->tablet_id());
        auto error = FromProto<TError>(response->error());

        auto* tablet = FindTablet(tabletId);
        if (!tablet) {
            return;
        }

        if (!tablet->AuxiliaryServant()) {
            return;
        }

        if (!error.IsOK()) {
            YT_TLOG_DEBUG("Smooth movement aborted by node")
                .With("TabletId", tablet->GetId())
                .With("MainCellId", GetObjectId(tablet->Servant().GetCell()))
                .With("AuxiliaryCellId", GetObjectId(tablet->AuxiliaryServant().GetCell()))
                .With(error);
        }

        // NB: At this moment master definitely knows which of the servants is active
        // since both TReqReportSmoothMovementAborted and TReqSwitchServant go via the same
        // avenue channel.

        YT_TLOG_DEBUG("Deallocating auxiliary servant on smooth movement abort")
            .With("TabletId", tablet->GetId())
            .With("MainCellId", GetObjectId(tablet->Servant().GetCell()))
            .With("AuxiliaryCellId", GetObjectId(tablet->AuxiliaryServant().GetCell()));

        DeallocateAuxiliaryServant(tablet);

        if (auto action = tablet->GetAction()) {
            TabletActionManager_->OnTabletActionDisturbed(action, error);
        }
    }

    void HydraMaterializeExtraMountConfigKeys(NProto::TReqMaterializeExtraMountConfigKeys* /*request*/)
    {
        YT_VERIFY(Bootstrap_->IsSecondaryMaster());
    }

    void HydraUpdateTableReplicaStatistics(NProto::TReqUpdateTableReplicaStatistics* request)
    {
        auto tabletId = FromProto<TTabletId>(request->tablet_id());
        YT_VERIFY(TypeFromId(tabletId) == EObjectType::Tablet);
        auto* tabletBase = FindTablet(tabletId);
        if (!IsObjectAlive(tabletBase)) {
            return;
        }

        auto* tablet = tabletBase->As<TTablet>();

        auto replicaId = FromProto<TTableReplicaId>(request->replica_id());
        auto* replica = FindTableReplica(replicaId);
        if (!IsObjectAlive(replica)) {
            return;
        }

        auto mountRevision = FromProto<NHydra::TRevision>(request->mount_revision());
        if (tablet->Servant().GetMountRevision() != mountRevision) {
            return;
        }

        auto* replicaInfo = tablet->GetReplicaInfo(replica);
        PopulateTableReplicaInfoFromStatistics(replicaInfo, request->statistics());

        YT_TLOG_DEBUG("Table replica statistics updated")
            .With("TabletId", tabletId)
            .With("ReplicaId", replicaId)
            .With("CommittedReplicationRowIndex", replicaInfo->GetCommittedReplicationRowIndex())
            .With("CurrentReplicationTimestamp", replicaInfo->GetCurrentReplicationTimestamp());
    }

    void HydraOnTableReplicaEnabled(NProto::TRspEnableTableReplica* response)
    {
        auto tabletId = FromProto<TTabletId>(response->tablet_id());
        YT_VERIFY(TypeFromId(tabletId) == EObjectType::Tablet);
        auto* tabletBase = FindTablet(tabletId);
        if (!IsObjectAlive(tabletBase)) {
            return;
        }

        auto* tablet = tabletBase->As<TTablet>();

        auto replicaId = FromProto<TTableReplicaId>(response->replica_id());
        auto* replica = FindTableReplica(replicaId);
        if (!IsObjectAlive(replica)) {
            return;
        }

        auto mountRevision = FromProto<NHydra::TRevision>(response->mount_revision());
        if (tablet->Servant().GetMountRevision() != mountRevision) {
            return;
        }

        auto* replicaInfo = tablet->GetReplicaInfo(replica);
        if (replicaInfo->GetState() != ETableReplicaState::Enabling) {
            YT_TLOG_WARNING("Enabled replica notification received for a replica in a wrong state, ignored")
                .With("TabletId", tabletId)
                .With("ReplicaId", replicaId)
                .With("State", replicaInfo->GetState());
            return;
        }

        StopReplicaTransition(tablet, replica, replicaInfo, ETableReplicaState::Enabled);
        CheckTransitioningReplicaTablets(replica);
    }

    void HydraOnTableReplicaDisabled(NProto::TRspDisableTableReplica* response)
    {
        auto tabletId = FromProto<TTabletId>(response->tablet_id());
        YT_VERIFY(TypeFromId(tabletId) == EObjectType::Tablet);
        auto* tablet = FindTablet(tabletId);
        if (!IsObjectAlive(tablet)) {
            return;
        }

        YT_VERIFY(tablet->GetType() == EObjectType::Tablet);

        auto replicaId = FromProto<TTableReplicaId>(response->replica_id());
        auto* replica = FindTableReplica(replicaId);
        if (!IsObjectAlive(replica)) {
            return;
        }

        auto mountRevision = FromProto<NHydra::TRevision>(response->mount_revision());
        if (tablet->Servant().GetMountRevision() != mountRevision) {
            return;
        }

        auto* replicaInfo = tablet->As<TTablet>()->GetReplicaInfo(replica);
        if (replicaInfo->GetState() != ETableReplicaState::Disabling) {
            YT_TLOG_WARNING("Disabled replica notification received for a replica in a wrong state, ignored")
                .With("TabletId", tabletId)
                .With("ReplicaId", replicaId)
                .With("State", replicaInfo->GetState());
            return;
        }

        StopReplicaTransition(tablet->As<TTablet>(), replica, replicaInfo, ETableReplicaState::Disabled);
        CheckTransitioningReplicaTablets(replica);
    }

    void StartReplicaTransition(TTablet* tablet, TTableReplica* replica, TTableReplicaInfo* replicaInfo, ETableReplicaState newState)
    {
        YT_TLOG_DEBUG("Table replica is now transitioning")
            .With("TableId", tablet->GetTable()->GetId())
            .With("TabletId", tablet->GetId())
            .With("ReplicaId", replica->GetId())
            .WithFormat("State", "%v -> %v", replicaInfo->GetState(), newState);
        replicaInfo->SetState(newState);
        YT_VERIFY(replica->TransitioningTablets().insert(tablet).second);
    }

    void StopReplicaTransition(TTablet* tablet, TTableReplica* replica, TTableReplicaInfo* replicaInfo, ETableReplicaState newState)
    {
        YT_TLOG_DEBUG("Table replica is no longer transitioning")
            .With("TableId", tablet->GetTable()->GetId())
            .With("TabletId", tablet->GetId())
            .With("ReplicaId", replica->GetId())
            .WithFormat("State", "%v -> %v", replicaInfo->GetState(), newState);
        replicaInfo->SetState(newState);
        YT_VERIFY(replica->TransitioningTablets().erase(tablet) == 1);
    }

    void CheckTransitioningReplicaTablets(TTableReplica* replica)
    {
        auto state = replica->GetState();
        if (state != ETableReplicaState::Enabling && state != ETableReplicaState::Disabling) {
            return;
        }

        if (!replica->TransitioningTablets().empty()) {
            return;
        }

        auto table = replica->GetTable();

        switch (state) {
            case ETableReplicaState::Enabling:
                YT_TLOG_DEBUG("Table replica enabled")
                    .With("TableId", table->GetId())
                    .With("ReplicaId", replica->GetId());
                replica->SetState(ETableReplicaState::Enabled);
                break;

            case ETableReplicaState::Disabling:
                YT_TLOG_DEBUG("Table replica disabled")
                    .With("TableId", table->GetId())
                    .With("ReplicaId", replica->GetId());
                replica->SetState(ETableReplicaState::Disabled);
                break;

            default:
                YT_ABORT();
        }

        FireUponTableReplicaUpdate(
            replica,
            /*initiatedByTracker*/ false);
    }

    void DiscardDynamicStores(TTablet* tablet)
    {
        auto stores = EnumerateStoresInChunkTree(tablet->GetChunkList());

        std::vector<TChunkTreeRawPtr> dynamicStores;
        for (auto store : stores) {
            if (IsDynamicTabletStoreType(store->GetType())) {
                dynamicStores.push_back(store);
                store->AsDynamicStore()->SetFlushedChunk(nullptr);
            }
        }

        if (dynamicStores.empty()) {
            return;
        }

        // NB: Dynamic stores can be detached unambiguously since they are direct children of a tablet.
        TabletChunkManager_->CopyChunkListsIfShared(tablet->GetTable(), tablet->GetIndex(), tablet->GetIndex(), /*force*/ false);

        TabletChunkManager_->DetachChunksFromTablet(
            tablet,
            dynamicStores,
            tablet->GetTable()->IsPhysicallySorted()
                ? EChunkDetachPolicy::SortedTablet
                : EChunkDetachPolicy::OrderedTabletSuffix);

        auto* table = tablet->GetTable();
        RecomputeTableSnapshotStatistics(table);

        const auto& tableManager = Bootstrap_->GetTableManager();
        tableManager->ScheduleStatisticsUpdate(
            table,
            TStatisticsUpdateRequest{
                .UpdateDataStatistics = true,
                .UpdateTabletResourceUsage = false,
                .UpdateModificationTime = true,
                .UpdateAccessTime = true,
                .UseNativeContentRevisionCas = false,
            });

        TTabletStatistics statisticsDelta;
        statisticsDelta.ChunkCount = -ssize(dynamicStores);
        table->AccountTabletStatisticsDelta(statisticsDelta);

        YT_VERIFY(tablet->Servant());
        tablet->Servant().GetCell()->GossipStatistics().Local() += statisticsDelta;
    }

    void AbandonDynamicStores(TTablet* tablet)
    {
        // Making a copy since store->Abandon() will remove elements from tablet->DynamicStores().
        auto stores = tablet->DynamicStores();

        for (auto store : stores) {
            store->Abandon();
        }
    }

    bool ValidateTabletServantUnmounted(
        const TTabletBase* tablet,
        const TTabletServant* servant,
        TTabletCellId senderId) const
    {
        auto state = servant->GetState();
        if (state != ETabletState::Unmounting) {
            if (!tablet->GetWasForcefullyUnmounted()) {
                YT_TLOG_ALERT("Unmounted notification received for a tablet in an unexpected state, ignored")
                    .With("State", state)
                    .With("TabletId", tablet->GetId())
                    .With("SenderId", senderId);
            }
            return false;
        }

        return true;
    }

    void DoTabletServantUnmounted(TTabletBase* tablet, TTabletServant* servant, bool force)
    {
        auto* table = tablet->GetOwner();
        auto cell = servant->GetCell();
        YT_VERIFY(cell);

        YT_TLOG_DEBUG("Tablet unmounted from servant")
            .With("TableId", table->GetId())
            .With("TabletId", tablet->GetId())
            .With("CellId", cell->GetId());

        auto tabletStatistics = tablet->GetTabletStatistics(servant->IsAuxiliary());
        cell->GossipStatistics().Local() -= tabletStatistics;

        CheckIfFullyUnmounted(cell);

        // Request master avenue endpoint deallocation.
        if (!servant->IsAuxiliary() && !force && tablet->IsMountedWithAvenue()) {
            auto masterEndpointId = GetSiblingAvenueEndpointId(tablet->GetNodeEndpointId());

            NTabletNode::NProto::TReqUnregisterMasterAvenueEndpoint req;
            ToProto(req.mutable_master_avenue_endpoint_id(), masterEndpointId);

            const auto& hiveManager = Bootstrap_->GetHiveManager();
            auto mailbox = hiveManager->GetMailboxOrThrow(cell->GetId());
            hiveManager->PostMessage(mailbox, req);
        }

        EraseOrCrash(cell->Tablets(), tablet);

        servant->Clear();

        const auto& objectManager = Bootstrap_->GetObjectManager();
        objectManager->UnrefObject(cell);

        if (servant->IsAuxiliary()) {
            // Auxiliary servant should never be unmounted before the main one.
            YT_VERIFY(tablet->Servant());

            if (tablet->GetType() == EObjectType::Tablet) {
                tablet->As<TTablet>()->AuxiliaryNodeStatistics().Clear();
            }
        } else {
            YT_VERIFY(!tablet->AuxiliaryServant());

            switch (tablet->GetType()) {
                case EObjectType::Tablet:
                    DoTabletUnmounted(tablet->As<TTablet>(), force);
                    break;

                case EObjectType::HunkTablet:
                    DoTabletUnmounted(tablet->As<THunkTablet>(), force);
                    break;

                default:
                    YT_ABORT();
            }
        }
    }

    void DoTabletUnmountedBase(TTabletBase* tablet, bool force)
    {
        auto* table = tablet->GetOwner();

        auto resourceUsageDelta = TTabletResources()
            .SetTabletStaticMemory(tablet->GetTabletStaticMemorySize());

        if (tablet->IsMountedWithAvenue()) {
            auto nodeEndpointId = tablet->GetNodeEndpointId();
            auto masterEndpointId = GetSiblingAvenueEndpointId(nodeEndpointId);

            tablet->SetNodeAvenueEndpointId({});

            Bootstrap_->GetAvenueDirectory()->UpdateEndpoint(nodeEndpointId, /*cellId*/ {});
            Bootstrap_->GetHiveManager()->UnregisterAvenueEndpoint(
                masterEndpointId,
                /*allowDestructionInMessageToSelf*/ true);
        } else {
            --NonAvenueTabletCount_;
        }

        tablet->SetInMemoryMode(EInMemoryMode::None);
        tablet->SetState(ETabletState::Unmounted);
        tablet->SetStoresUpdatePreparedTransaction(nullptr);
        tablet->SetWasForcefullyUnmounted(force);

        if (tablet->GetSettingsRevision() < table->GetSettingsUpdateRevision()) {
            int newCount = table->GetRemountNeededTabletCount() - 1;
            YT_ASSERT(newCount >= 0);
            table->SetRemountNeededTabletCount(newCount);
        }
        tablet->SetSettingsRevision(NullRevision);

        UpdateResourceUsage(table, -resourceUsageDelta);
        UpdateTabletState(table);
    }

    void DoTabletUnmounted(TTablet* tablet, bool force)
    {
        tablet->GetOwner()->DiscountTabletStatistics(tablet->GetTabletStatistics());

        // Remember unflushed timestamp for unmounted tablets so we could get a better estimate
        // when they are mounted back with a tablet action.
        auto unflushedTimestamp = tablet->NodeStatistics().unflushed_timestamp();
        tablet->NodeStatistics().Clear();
        tablet->NodeStatistics().set_unflushed_timestamp(unflushedTimestamp);

        tablet->AuxiliaryNodeStatistics().Clear();
        tablet->PerformanceCounters() = {};
        tablet->SetTabletErrorCount(0);
        tablet->SetReplicationErrorCount(0);

        DoTabletUnmountedBase(tablet, force);

        if (tablet->GetBackupState() != ETabletBackupState::None) {
            const auto& backupManager = Bootstrap_->GetBackupManager();
            backupManager->OnBackupInterruptedByUnmount(tablet);
        }

        auto* table = tablet->GetTable();
        auto* chunkList = tablet->GetChunkList();
        if (!chunkList) {
            YT_VERIFY(force);
        } else {
            if (chunkList->GetKind() == EChunkListKind::OrderedDynamicTablet) {
                const auto& chunkListStatistics = chunkList->Statistics();
                if (tablet->GetTrimmedRowCount() > chunkListStatistics.LogicalRowCount) {
                    auto tags = NLogging::TLoggingTagList()
                        .With("TableId", table->GetId())
                        .With("TabletId", tablet->GetId())
                        .With("TrimmedRowCount", tablet->GetTrimmedRowCount())
                        .With("LogicalRowCount", chunkListStatistics.LogicalRowCount);
                    if (force) {
                        YT_TLOG_WARNING("Trimmed row count exceeds total row count of the tablet and will be rolled back")
                            .With(tags);
                        tablet->SetTrimmedRowCount(chunkListStatistics.LogicalRowCount);
                    } else {
                        YT_TLOG_ALERT("Trimmed row count exceeds total row count of the tablet")
                            .With(tags);
                    }
                }
            }
        }

        for (auto it : GetIteratorsSortedByKey(tablet->Replicas())) {
            auto& [weakReplica, replicaInfo] = *it;
            if (!IsObjectAlive(weakReplica)) {
                YT_TLOG_ALERT("Found zombie replica during handling tablet unmounted notification")
                    .With("TabletId", tablet->GetId())
                    .With("ReplicaId", weakReplica->GetId());
                continue;
            }
            auto* replica = weakReplica.Get();
            if (replica->TransitioningTablets().erase(tablet) == 1) {
                YT_TLOG_ALERT("Table replica is still transitioning")
                    .With("TableId", tablet->GetTable()->GetId())
                    .With("TabletId", tablet->GetId())
                    .With("ReplicaId", replica->GetId())
                    .With("State", replicaInfo.GetState());
            } else {
                YT_TLOG_DEBUG("Table replica state updated")
                    .With("TableId", tablet->GetTable()->GetId())
                    .With("TabletId", tablet->GetId())
                    .With("ReplicaId", replica->GetId())
                    .WithFormat("State", "%v -> %v", replicaInfo.GetState(), ETableReplicaState::None);
            }
            replicaInfo.SetState(ETableReplicaState::None);
            CheckTransitioningReplicaTablets(replica);
        }

        for (auto transactionId : tablet->UnconfirmedDynamicTableLocks()) {
            table->ConfirmDynamicTableLock(transactionId);
        }
        tablet->UnconfirmedDynamicTableLocks().clear();

        tablet->GetOwner()->AccountTabletStatistics(tablet->GetTabletStatistics());
    }

    void DoTabletUnmounted(THunkTablet* tablet, bool force)
    {
        auto* owner = tablet->GetOwner();

        owner->DiscountTabletStatistics(tablet->GetTabletStatistics());
        DoTabletUnmountedBase(tablet, force);
        owner->AccountTabletStatistics(tablet->GetTabletStatistics());

        const auto& chunkManager = Bootstrap_->GetChunkManager();

        auto chunks = EnumerateChunksInChunkTree(tablet->GetChunkList());
        for (auto chunk : chunks) {
            chunk->SetSealable(true);
            chunkManager->ScheduleChunkSeal(chunk);
        }
    }

    template <class TRequest>
    void CreateAndAttachDynamicStores(TTablet* tablet, TRequest* request)
    {
        for (int index = 0; index < DynamicStoreIdPoolSize; ++index) {
            auto* dynamicStore = TabletChunkManager_->CreateDynamicStore(tablet);
            AttachDynamicStoreToTablet(tablet, dynamicStore);
            ToProto(request->add_dynamic_store_ids(), dynamicStore->GetId());
        }
    }

    void HydraPrepareUpdateTabletStores(
        TTransaction* transaction,
        NProto::TReqUpdateTabletStores* request,
        const TTransactionPrepareOptions& options)
    {
        YT_VERIFY(options.Persistent);

        auto tabletId = FromProto<TTabletId>(request->tablet_id());
        YT_VERIFY(TypeFromId(tabletId) == EObjectType::Tablet);
        auto* tablet = GetTabletOrThrow(tabletId)->As<TTablet>();

        PrepareUpdateTabletStoresBase(tablet);

        auto mountRevision = FromProto<NHydra::TRevision>(request->mount_revision());
        tablet->ValidateMountRevision(mountRevision);

        TabletChunkManager_->PrepareUpdateTabletStores(tablet, request);

        tablet->SetStoresUpdatePreparedTransaction(transaction);

        YT_TLOG_DEBUG("Tablet stores update prepared")
            .With("TransactionId", transaction->GetId())
            .With("TableId", tablet->GetOwner()->GetId())
            .With("TabletId", tabletId);
    }

    void HydraPrepareUpdateHunkTabletStores(
        TTransaction* transaction,
        NProto::TReqUpdateHunkTabletStores* request,
        const TTransactionPrepareOptions& options)
    {
        YT_VERIFY(options.Persistent);

        auto tabletId = FromProto<TTabletId>(request->tablet_id());
        YT_VERIFY(TypeFromId(tabletId) == EObjectType::HunkTablet);
        auto* tablet = GetTabletOrThrow(tabletId)->As<THunkTablet>();

        auto mountRevision = FromProto<NHydra::TRevision>(request->mount_revision());
        tablet->ValidateMountRevision(mountRevision);

        PrepareUpdateTabletStoresBase(tablet);

        tablet->SetStoresUpdatePreparedTransaction(transaction);

        YT_TLOG_DEBUG("Hunk tablet stores update prepared")
            .With("TransactionId", transaction->GetId())
            .With("HunkStorageId", tablet->GetOwner()->GetId())
            .With("TabletId", tabletId);
    }

    void PrepareUpdateTabletStoresBase(TTabletBase* tablet)
    {
        if (tablet->GetStoresUpdatePreparedTransaction()) {
            THROW_ERROR_EXCEPTION("Stores update for tablet %v is already prepared by transaction %v",
                tablet->GetId(),
                tablet->GetStoresUpdatePreparedTransaction()->GetId());
        }

        auto state = tablet->GetState();
        if (state != ETabletState::Mounted &&
            state != ETabletState::Unmounting &&
            state != ETabletState::Freezing)
        {
            THROW_ERROR_EXCEPTION("Cannot update stores while tablet %v is in %Qlv state",
                tablet->GetId(),
                state);
        }
    }

    void HydraCommitUpdateTabletStores(
        TTransaction* transaction,
        NProto::TReqUpdateTabletStores* request,
        const TTransactionCommitOptions& /*options*/)
    {
        auto tabletId = FromProto<TTabletId>(request->tablet_id());
        auto* tablet = FindTablet(tabletId);
        if (!IsObjectAlive(tablet)) {
            return;
        }

        if (!CommitUpdateTabletStoresBase(transaction, tablet, FromProto<NHydra::TRevision>(request->mount_revision()))) {
            return;
        }

        auto* owner = tablet->GetOwner();
        YT_VERIFY(IsObjectAlive(owner));

        auto updateReason = FromProto<ETabletStoresUpdateReason>(request->update_reason());

        CommitUpdateTabletStores(
            tablet->As<TTablet>(),
            transaction,
            request,
            updateReason);
    }

    void HydraCommitUpdateHunkTabletStores(
        TTransaction* transaction,
        NProto::TReqUpdateHunkTabletStores* request,
        const TTransactionCommitOptions& /*options*/)
    {
        auto tabletId = FromProto<TTabletId>(request->tablet_id());
        auto* tablet = FindTablet(tabletId);
        if (!IsObjectAlive(tablet)) {
            return;
        }

        if (!CommitUpdateTabletStoresBase(transaction, tablet, FromProto<NHydra::TRevision>(request->mount_revision()))) {
            return;
        }

        CommitUpdateHunkTabletStores(tablet->As<THunkTablet>(), transaction, request);
    }

    bool CommitUpdateTabletStoresBase(
        TTransaction* transaction,
        TTabletBase* tablet,
        NHydra::TRevision mountRevision)
    {
        if (tablet->GetStoresUpdatePreparedTransaction() != transaction) {
            YT_TLOG_DEBUG("Tablet stores update commit for an improperly prepared tablet; ignored")
                .With("TabletId", tablet->GetId())
                .With("ExpectedTransactionId", transaction->GetId())
                .With("ActualTransactionId", GetObjectId(tablet->GetStoresUpdatePreparedTransaction()));
            return false;
        }

        tablet->SetStoresUpdatePreparedTransaction(nullptr);

        auto* servant = tablet->FindServant(mountRevision);

        if (!servant) {
            YT_TLOG_DEBUG("Invalid mount revision on tablet stores update commit; ignored")
                .With("TabletId", tablet->GetId())
                .With("TransactionId", transaction->GetId())
                .WithFormat("ExpectedMountRevision", "%x", mountRevision)
                .WithFormat("ActualMountRevision", "%x", tablet->Servant().GetMountRevision());
            return false;
        }

        auto* owner = tablet->GetOwner();
        if (!IsObjectAlive(owner)) {
            return false;
        }

        const auto& cypressManager = Bootstrap_->GetCypressManager();
        cypressManager->SetModified(owner, EModificationType::Content);

        return true;
    }

    void CommitUpdateTabletStores(
        TTablet* tablet,
        TTransaction* transaction,
        NProto::TReqUpdateTabletStores* request,
        ETabletStoresUpdateReason updateReason)
    {
        auto* table = tablet->GetTable();

        // Update retained timestamp.
        auto retainedTimestamp = std::max(
            tablet->GetRetainedTimestamp(),
            static_cast<TTimestamp>(request->retained_timestamp()));
        tablet->SetRetainedTimestamp(retainedTimestamp);

        // Save old tablet resource usage.
        auto oldMemorySize = tablet->GetTabletStaticMemorySize();
        auto oldStatistics = tablet->GetTabletStatistics();
        auto oldAuxiliaryStatistics = tablet->AuxiliaryServant()
            ? std::make_optional(tablet->GetTabletStatistics(/*fromAuxiliaryCell*/ true))
            : std::nullopt;

        auto tabletChunkManagerLoggingTags = TabletChunkManager_->CommitUpdateTabletStores(
            tablet,
            transaction,
            request,
            updateReason);

        RecomputeTableSnapshotStatistics(table);

        // Get new tablet resource usage.
        auto newMemorySize = tablet->GetTabletStaticMemorySize();
        auto newStatistics = tablet->GetTabletStatistics();
        auto deltaStatistics = newStatistics - oldStatistics;

        // Update cell and table statistics.
        tablet->Servant().GetCell()->GossipStatistics().Local() += deltaStatistics;
        if (auto& auxiliaryServant = tablet->AuxiliaryServant()) {
            auto newAuxiliaryStatistics = tablet->GetTabletStatistics(/*fromAuxiliaryCell*/ true);
            auxiliaryServant.GetCell()->GossipStatistics().Local() += newAuxiliaryStatistics - *oldAuxiliaryStatistics;
        }
        table->DiscountTabletStatistics(oldStatistics);
        table->AccountTabletStatistics(newStatistics);

        // Update table resource usage.
        UpdateResourceUsage(
            table,
            TTabletResources().SetTabletStaticMemory(newMemorySize - oldMemorySize));

        YT_TLOG_DEBUG("Tablet stores update committed")
            .With("TransactionId", transaction->GetId())
            .With("TableId", table->GetId())
            .With("TabletId", tablet->GetId())
            .With(tabletChunkManagerLoggingTags)
            .With("RetainedTimestamp", retainedTimestamp)
            .With("UpdateReason", updateReason);
    }

    void CommitUpdateHunkTabletStores(
        THunkTablet* tablet,
        TTransaction* transaction,
        NProto::TReqUpdateHunkTabletStores* request)
    {
        auto oldStatistics = tablet->GetTabletStatistics();

        auto tabletChunkManagerLoggingTags = TabletChunkManager_->CommitUpdateHunkTabletStores(
            tablet,
            request);

        tablet->SetStoresUpdatePreparedTransaction(nullptr);

        auto newStatistics = tablet->GetTabletStatistics();
        auto deltaStatistics = newStatistics - oldStatistics;

        auto* cell = tablet->GetCell();
        cell->GossipStatistics().Local() += deltaStatistics;

        auto* owner = tablet->GetOwner();
        owner->DiscountTabletStatistics(oldStatistics);
        owner->AccountTabletStatistics(newStatistics);

        YT_TLOG_DEBUG("Hunk tablet stores update committed")
            .With("TransactionId", transaction->GetId())
            .With("HunkStorageId", tablet->GetOwner()->GetId())
            .With("TabletId", tablet->GetId())
            .With(tabletChunkManagerLoggingTags);
    }

    void HydraAbortUpdateTabletStores(
        TTransaction* transaction,
        NProto::TReqUpdateTabletStores* request,
        const TTransactionAbortOptions& /*options*/)
    {
        AbortUpdateTabletStores(
            transaction,
            FromProto<TTabletId>(request->tablet_id()));
    }

    void HydraAbortUpdateHunkTabletStores(
        TTransaction* transaction,
        NProto::TReqUpdateHunkTabletStores* request,
        const TTransactionAbortOptions& /*options*/)
    {
        AbortUpdateTabletStores(
            transaction,
            FromProto<TTabletId>(request->tablet_id()));
    }

    void AbortUpdateTabletStores(
        TTransaction* transaction,
        TTabletId tabletId)
    {
        auto* tablet = FindTablet(tabletId);
        if (!IsObjectAlive(tablet)) {
            return;
        }

        if (tablet->GetStoresUpdatePreparedTransaction() != transaction) {
            return;
        }

        tablet->SetStoresUpdatePreparedTransaction(nullptr);

        const auto* table = tablet->GetOwner();

        YT_TLOG_DEBUG("Tablet stores update aborted")
            .With("TransactionId", transaction->GetId())
            .With("TableId", table->GetId())
            .With("TabletId", tabletId);
    }

    void HydraUpdateTabletTrimmedRowCount(NProto::TReqUpdateTabletTrimmedRowCount* request)
    {
        auto tabletId = FromProto<TTabletId>(request->tablet_id());
        auto* tablet = FindTablet(tabletId);
        if (!IsObjectAlive(tablet)) {
            return;
        }

        YT_VERIFY(tablet->GetType() == EObjectType::Tablet);

        auto mountRevision = FromProto<NHydra::TRevision>(request->mount_revision());
        if (tablet->Servant().GetMountRevision() != mountRevision) {
            return;
        }

        if (tablet->GetState() == ETabletState::Unmounted) {
            return;
        }

        auto trimmedRowCount = request->trimmed_row_count();

        tablet->As<TTablet>()->SetTrimmedRowCount(trimmedRowCount);

        YT_TLOG_DEBUG("Tablet trimmed row count updated")
            .With("TabletId", tabletId)
            .With("TrimmedRowCount", trimmedRowCount);
    }

    void HydraAllocateDynamicStore(NProto::TReqAllocateDynamicStore* request)
    {
        auto tabletId = FromProto<TTabletId>(request->tablet_id());
        auto* tablet = FindTablet(tabletId);
        if (!IsObjectAlive(tablet)) {
            return;
        }

        YT_VERIFY(tablet->GetType() == EObjectType::Tablet);

        auto mountRevision = FromProto<NHydra::TRevision>(request->mount_revision());
        if (tablet->Servant().GetMountRevision() != mountRevision) {
            return;
        }

        auto* dynamicStore = TabletChunkManager_->CreateDynamicStore(tablet->As<TTablet>());
        AttachDynamicStoreToTablet(tablet->As<TTablet>(), dynamicStore);

        TRspAllocateDynamicStore rsp;
        ToProto(rsp.mutable_dynamic_store_id(), dynamicStore->GetId());
        ToProto(rsp.mutable_tablet_id(), tabletId);
        rsp.set_mount_revision(ToProto(tablet->Servant().GetMountRevision()));

        YT_TLOG_DEBUG("Dynamic store allocated")
            .With("StoreId", dynamicStore->GetId())
            .With("TabletId", tabletId)
            .With("TableId", tablet->As<TTablet>()->GetTable()->GetId());

        const auto& hiveManager = Bootstrap_->GetHiveManager();
        auto mailbox = hiveManager->GetMailbox(tablet->GetNodeEndpointId());
        hiveManager->PostMessage(mailbox, rsp);
    }

    void HydraSetTabletCellBundleResourceUsage(NProto::TReqSetTabletCellBundleResourceUsage* request)
    {
        auto cellTag = FromProto<TCellTag>(request->cell_tag());
        const auto& multicellManager = Bootstrap_->GetMulticellManager();
        YT_VERIFY(multicellManager->IsPrimaryMaster() || cellTag == multicellManager->GetPrimaryCellTag());

        if (!multicellManager->IsRegisteredMasterCell(cellTag)) {
            YT_TLOG_ERROR("Received tablet cell bundle resource usage gossip message from unknown cell")
                .With("CellTag", cellTag);
            return;
        }

        YT_TLOG_INFO("Received tablet cell bundle resource usage gossip message")
            .With("CellTag", cellTag);

        for (const auto& entry : request->entries()) {
            auto bundleId = FromProto<TTabletCellBundleId>(entry.bundle_id());
            auto* bundle = FindTabletCellBundle(bundleId);
            if (!IsObjectAlive(bundle)) {
                continue;
            }

            auto newResourceUsage = FromProto<TTabletResources>(entry.resource_usage());
            if (multicellManager->IsPrimaryMaster()) {
                *bundle->ResourceUsage().Remote(cellTag) = newResourceUsage;
            } else {
                bundle->ResourceUsage().Cluster() = newResourceUsage + bundle->ResourceUsage().Local();
            }
        }
    }

    void HydraUpdateTabletCellBundleResourceUsage(NProto::TReqUpdateTabletCellBundleResourceUsage* /*request*/)
    {
        const auto& multicellManager = Bootstrap_->GetMulticellManager();
        const auto& cellManager = Bootstrap_->GetTamedCellManager();

        YT_VERIFY(multicellManager->IsPrimaryMaster());

        for (auto* bundleBase : GetValuesSortedByKey(cellManager->CellBundles(ECellarType::Tablet))) {
            if (!IsObjectAlive(bundleBase)) {
                continue;
            }

            YT_VERIFY(bundleBase->GetType() == EObjectType::TabletCellBundle);
            auto* bundle = bundleBase->As<TTabletCellBundle>();
            bundle->RecomputeClusterResourceUsage();
        }
    }

    void OnTabletCellBundleResourceUsageGossip()
    {
        const auto& multicellManager = Bootstrap_->GetMulticellManager();
        if (!multicellManager->IsLocalMasterCellRegistered()) {
            return;
        }

        YT_TLOG_INFO("Sending tablet cell bundle resource usage gossip");

        const auto& cellManager = Bootstrap_->GetTamedCellManager();

        auto fillBundles = [&] (auto& request, TCellTag cellTag) {
            bool isPrimary = multicellManager->IsPrimaryMaster();

            for (auto* bundleBase : cellManager->CellBundles(ECellarType::Tablet)) {
                if (!IsObjectAlive(bundleBase)) {
                    continue;
                }

                YT_VERIFY(bundleBase->GetType() == EObjectType::TabletCellBundle);
                auto* bundle = bundleBase->As<TTabletCellBundle>();
                auto& resourceUsage = bundle->ResourceUsage();

                auto* entry = request.add_entries();
                ToProto(entry->mutable_bundle_id(), bundle->GetId());
                ToProto(
                    entry->mutable_resource_usage(),
                    isPrimary
                        ? resourceUsage.Cluster() - *resourceUsage.Remote(cellTag)
                        : resourceUsage.Local());
            }
        };

        if (multicellManager->IsPrimaryMaster()) {
            for (auto cellTag : multicellManager->GetRegisteredMasterCellTags()) {
                NProto::TReqSetTabletCellBundleResourceUsage request;
                request.set_cell_tag(ToProto(multicellManager->GetCellTag()));

                fillBundles(request, cellTag);

                multicellManager->PostToMaster(request, cellTag, false);
            }
        } else {
            NProto::TReqSetTabletCellBundleResourceUsage request;
            request.set_cell_tag(ToProto(multicellManager->GetCellTag()));

            fillBundles(request, /*cellTag*/ {});

            multicellManager->PostToPrimaryMaster(request, false);
        }

        if (multicellManager->IsMulticell() && multicellManager->IsPrimaryMaster()) {
            NProto::TReqUpdateTabletCellBundleResourceUsage request;
            const auto& hydraManager = Bootstrap_->GetHydraFacade()->GetHydraManager();
            YT_UNUSED_FUTURE(CreateMutation(hydraManager, request)
                ->CommitAndLog(Logger()));
        }
    }

    void ValidateResourceUsageIncrease(
        const TTabletOwnerBase* table,
        const TTabletResources& delta,
        TAccount* account = nullptr) const
    {
        // Old-fashioned account validation.
        const auto& securityManager = Bootstrap_->GetSecurityManager();
        securityManager->ValidateResourceUsageIncrease(
            account ? account : table->Account().Get(),
            ConvertToClusterResources(delta));

        // Brand-new bundle validation.
        if (GetDynamicConfig()->EnableTabletResourceValidation) {
            auto bundle = table->GetTabletCellBundle();
            if (!bundle) {
                YT_TLOG_ALERT("Failed to validate tablet resource usage increase since table lacks tablet cell bundle")
                    .With("TableId", table->GetId())
                    .With("Delta", delta);
                return;
            }
            bundle->ValidateResourceUsageIncrease(delta);
        }
    }

    void UpdateResourceUsage(
        TTabletOwnerBase* table,
        const TTabletResources& delta,
        bool scheduleTableDataStatisticsUpdate = true)
    {
        // Old-fashioned account accounting.
        const auto& securityManager = Bootstrap_->GetSecurityManager();
        securityManager->UpdateTabletResourceUsage(
            table,
            ConvertToClusterResources(delta));

        // Brand-new bundle accounting.
        auto bundle = table->GetTabletCellBundle();
        if (!bundle) {
            YT_TLOG_ALERT("Failed to update tablet resource usage since table lacks tablet cell bundle")
                .With("TableId", table->GetId())
                .With("Delta", delta);
            return;
        }
        bundle->UpdateResourceUsage(delta);

        const auto& tableManager = Bootstrap_->GetTableManager();
        tableManager->ScheduleStatisticsUpdate(
            table,
            TStatisticsUpdateRequest{
                .UpdateDataStatistics = scheduleTableDataStatisticsUpdate,
                .UpdateTabletResourceUsage = true,
                .UpdateModificationTime = true,
                .UpdateAccessTime = true,
                .UseNativeContentRevisionCas = false,
            });
    }

    void OnProfiling()
    {
        if (!IsLeader()) {
            return;
        }

        const auto& multicellManager = Bootstrap_->GetMulticellManager();
        if (!multicellManager->IsPrimaryMaster()) {
            return;
        }

        const auto& cellManager = Bootstrap_->GetTamedCellManager();

        for (auto* bundleBase : cellManager->CellBundles(ECellarType::Tablet)) {
            if (!IsObjectAlive(bundleBase)) {
                continue;
            }

            YT_VERIFY(bundleBase->GetType() == EObjectType::TabletCellBundle);
            auto* bundle = bundleBase->As<TTabletCellBundle>();
            auto counters = GetOrCreateBundleProfilingCounters(bundle);
            bundle->OnProfiling(&counters);
        }
    }

    void OnLeaderActive() override
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        TMasterAutomatonPart::OnLeaderActive();

        const auto& dynamicConfig = GetDynamicConfig();

        TabletCellDecommissioner_->Start();
        TabletBalancer_->Start();
        TabletActionManager_->Start();

        TabletCellStatisticsGossipExecutor_ = New<TPeriodicExecutor>(
            Bootstrap_->GetHydraFacade()->GetEpochAutomatonInvoker(NCellMaster::EAutomatonThreadQueue::TabletGossip),
            BIND(&TTabletManager::OnTabletCellStatisticsGossip, MakeWeak(this)),
            dynamicConfig->MulticellGossip->TabletCellStatisticsGossipPeriod);
        TabletCellStatisticsGossipExecutor_->Start();

        BundleResourceUsageGossipExecutor_ = New<TPeriodicExecutor>(
            Bootstrap_->GetHydraFacade()->GetEpochAutomatonInvoker(NCellMaster::EAutomatonThreadQueue::TabletGossip),
            BIND(&TTabletManager::OnTabletCellBundleResourceUsageGossip, MakeWeak(this)),
            dynamicConfig->MulticellGossip->BundleResourceUsageGossipPeriod);
        BundleResourceUsageGossipExecutor_->Start();

        ProfilingExecutor_ = New<TPeriodicExecutor>(
            Bootstrap_->GetHydraFacade()->GetEpochAutomatonInvoker(NCellMaster::EAutomatonThreadQueue::Periodic),
            BIND(&TTabletManager::OnProfiling, MakeWeak(this)),
            dynamicConfig->ProfilingPeriod);
        ProfilingExecutor_->Start();

        Bootstrap_->GetReplicatedTableTrackerStateProvider()->EnableStateMonitoring();
    }

    void OnStopLeading() override
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        TMasterAutomatonPart::OnStopLeading();

        TabletCellDecommissioner_->Stop();
        TabletBalancer_->Stop();
        TabletActionManager_->Stop();

        if (TabletCellStatisticsGossipExecutor_) {
            YT_UNUSED_FUTURE(TabletCellStatisticsGossipExecutor_->Stop());
            TabletCellStatisticsGossipExecutor_.Reset();
        }

        if (BundleResourceUsageGossipExecutor_) {
            YT_UNUSED_FUTURE(BundleResourceUsageGossipExecutor_->Stop());
            BundleResourceUsageGossipExecutor_.Reset();
        }

        if (ProfilingExecutor_) {
            YT_UNUSED_FUTURE(ProfilingExecutor_->Stop());
            ProfilingExecutor_.Reset();
        }

        BundleIdToProfilingCounters_.clear();

        Bootstrap_->GetReplicatedTableTrackerStateProvider()->DisableStateMonitoring();
    }


    TTabletCell* FindTabletCell(TTabletCellId id)
    {
        const auto& cellManager = Bootstrap_->GetTamedCellManager();
        auto* cell = cellManager->FindCell(id);
        if (!IsObjectAlive(cell) || cell->GetType() != EObjectType::TabletCell) {
            return nullptr;
        }
        return cell->As<TTabletCell>();
    }

    void DoUnmount(
        TTabletOwnerBase* table,
        bool force,
        int firstTabletIndex,
        int lastTabletIndex,
        bool onDestroy)
    {
        for (int index = firstTabletIndex; index <= lastTabletIndex; ++index) {
            auto tablet = table->Tablets()[index];
            UnmountTablet(tablet, force, onDestroy);
        }
    }

    void DoUnmountTabletBase(TTabletBase* tablet, bool force)
    {
        auto state = tablet->GetState();
        if (!force) {
            YT_VERIFY(
                state == ETabletState::Mounted ||
                state == ETabletState::Frozen ||
                state == ETabletState::Freezing ||
                state == ETabletState::Unmounting);
        }

        auto* table = tablet->GetOwner();

        auto cell = tablet->Servant().GetCell();
        YT_VERIFY(cell);

        YT_TLOG_DEBUG("Unmounting tablet")
            .With("TableId", table->GetId())
            .With("TabletId", tablet->GetId())
            .With("CellId", GetObjectId(tablet->Servant().GetCell()))
            .With("Force", force);

        tablet->SetState(ETabletState::Unmounting);
    }

    void DoUnmountTablet(
        TTablet* tablet,
        bool force,
        bool onDestroy,
        TUnmountTabletOptions options)
    {
        if (tablet->GetState() == ETabletState::Unmounted) {
            return;
        }

        DoUnmountTabletBase(tablet, force);

        if (force) {
            const auto& chunkManager = Bootstrap_->GetChunkManager();
            for (const auto& chunkId : tablet->ProlongedChunks()) {
                chunkManager->ExpireProlongedChunk(chunkId, TChunkProlongationCookie(tablet->GetId()));
            }
            tablet->ProlongedChunks().clear();
        }

        YT_VERIFY(tablet->Servant());

        auto& servant = tablet->Servant();
        auto& auxiliaryServant = tablet->AuxiliaryServant();

        if (auxiliaryServant) {
            if (force) {
                DeallocateAuxiliaryServant(tablet);
            } else {
                auxiliaryServant.SetState(ETabletState::Unmounting);
            }
        }

        auto cell = servant.GetCell();
        if (!cell) {
            return;
        }

        servant.SetState(ETabletState::Unmounting);

        TReqUnmountTablet request;
        ToProto(request.mutable_tablet_id(), tablet->GetId());
        request.set_force(force);
        request.set_retain_preloaded_chunks(options.RetainPreloadedChunks);
        request.set_use_extended_snapshot_eviction_timeout(options.UseExtendedSnapshotEvictionTimeout);

        const auto& hiveManager = Bootstrap_->GetHiveManager();
        auto mailbox = hiveManager->GetMailbox(force
            ? tablet->GetCell()->GetId()
            : tablet->GetNodeEndpointId());
        hiveManager->PostMessage(mailbox, request);

        for (auto it : GetIteratorsSortedByKey(tablet->Replicas())) {
            auto& [weakReplica, replicaInfo] = *it;
            if (!IsObjectAlive(weakReplica)) {
                YT_TLOG_ALERT("Found zombie replica during tablet unmount")
                    .With("TabletId", tablet->GetId())
                    .With("ReplicaId", weakReplica->GetId());
                continue;
            }
            auto* replica = weakReplica.Get();
            if (replica->TransitioningTablets().contains(tablet)) {
                StopReplicaTransition(tablet, replica, &replicaInfo, ETableReplicaState::None);
            }
            CheckTransitioningReplicaTablets(replica);
        }

        if (force) {
            AbandonDynamicStores(tablet);
            // NB: CopyChunkListIfShared may be called. It expects the table to be the owning node
            // of the root chunk list, which is not the case upon destruction.
            if (!onDestroy) {
                DiscardDynamicStores(tablet);
            }
            TabletChunkManager_->SetTabletEdenStoreIds(tablet, {});

            YT_VERIFY(tablet->Servant().GetState() != ETabletState::Unmounted);
            DoTabletServantUnmounted(tablet, &tablet->Servant(), /*force*/ true);
        }
    }

    void DoUnmountHunkTablet(THunkTablet* tablet, bool force)
    {
        if (tablet->GetState() == ETabletState::Unmounted) {
            return;
        }

        // NB: Cell can be destroyed in DoUnmountTabletBase.
        auto cellId = tablet->GetCell()->GetId();

        DoUnmountTabletBase(tablet, force);

        auto& servant = tablet->Servant();
        if (!servant) {
            return;
        }

        servant.SetState(ETabletState::Unmounting);

        const auto& hiveManager = Bootstrap_->GetHiveManager();
        {
            TReqUnmountHunkTablet request;
            ToProto(request.mutable_tablet_id(), tablet->GetId());
            request.set_force(force);
            auto mailbox = hiveManager->GetMailbox(cellId);
            hiveManager->PostMessage(mailbox, request);
        }

        if (force) {
            DoTabletServantUnmounted(tablet, &tablet->Servant(), force);
        }
    }

    void UnmountTablet(
        TTabletBase* tablet,
        bool force,
        bool onDestroy,
        TUnmountTabletOptions options = {}) override
    {
        switch (tablet->GetType()) {
            case EObjectType::Tablet:
                DoUnmountTablet(
                    tablet->As<TTablet>(),
                    force,
                    onDestroy,
                    options);
                break;
            case EObjectType::HunkTablet:
                DoUnmountHunkTablet(tablet->As<THunkTablet>(), force);
                break;
            default:
                YT_ABORT();
        }
    }

    void ValidateTabletStaticMemoryUpdate(
        const TTabletOwnerBase* table,
        int firstTabletIndex,
        int lastTabletIndex)
    {
        i64 memorySize = 0;

        for (int index = firstTabletIndex; index <= lastTabletIndex; ++index) {
            auto tablet = table->Tablets()[index];
            if (tablet->GetState() != ETabletState::Unmounted) {
                continue;
            }
            memorySize += tablet->GetTabletStaticMemorySize(table->GetInMemoryMode());
        }

        ValidateResourceUsageIncrease(
            table,
            TTabletResources().SetTabletStaticMemory(memorySize));
    }

    static EStoreType GetStoreType(
        const TTableNode* table,
        const TChunkTree* chunkOrView)
    {
        if (IsPhysicalChunkType(chunkOrView->GetType())) {
            const auto* chunk = chunkOrView->AsChunk();
            if (chunk->GetChunkType() == EChunkType::Hunk) {
                return EStoreType::HunkChunk;
            }
        }
        return table->IsPhysicallySorted() ? EStoreType::SortedChunk : EStoreType::OrderedChunk;
    }

    void FillStoreDescriptor(
        const TTableNode* table,
        const TChunkTree* chunkOrView,
        NTabletNode::NProto::TAddStoreDescriptor* descriptor,
        i64* startingRowIndex)
    {
        descriptor->set_store_type(ToProto(GetStoreType(table, chunkOrView)));
        ToProto(descriptor->mutable_store_id(), chunkOrView->GetId());

        const TChunk* chunk;
        if (chunkOrView->GetType() == EObjectType::ChunkView) {
            const auto* chunkView = chunkOrView->AsChunkView();
            chunk = chunkView->GetUnderlyingTree()->AsChunk();
            auto* viewDescriptor = descriptor->mutable_chunk_view_descriptor();
            ToProto(viewDescriptor->mutable_chunk_view_id(), chunkView->GetId());
            ToProto(viewDescriptor->mutable_underlying_chunk_id(), chunk->GetId());
            ToProto(viewDescriptor->mutable_read_range(), chunkView->ReadRange());

            const auto& transactionManager = Bootstrap_->GetTransactionManager();
            if (auto overrideTimestamp = transactionManager->GetTimestampHolderTimestamp(
                chunkView->GetTransactionId()))
            {
                viewDescriptor->set_override_timestamp(ToProto(overrideTimestamp));
            }

            if (auto maxClipTimestamp = chunkView->GetMaxClipTimestamp()) {
                viewDescriptor->set_max_clip_timestamp(ToProto(maxClipTimestamp));
            }
        } else {
            chunk = chunkOrView->AsChunk();
        }

        ToProto(descriptor->mutable_chunk_meta(), chunk->ChunkMeta());
        descriptor->set_starting_row_index(*startingRowIndex);
        *startingRowIndex += chunk->GetRowCount();
    }

    void FillHunkChunkDescriptor(
        const TChunk* chunk,
        NTabletNode::NProto::TAddHunkChunkDescriptor* descriptor)
    {
        ToProto(descriptor->mutable_chunk_id(), chunk->GetId());
        ToProto(descriptor->mutable_chunk_meta(), chunk->ChunkMeta());
    }

    void ValidateNodeCloneMode(TTabletOwnerBase* trunkNode, ENodeCloneMode mode)
    {
        if (IsTableType(trunkNode->GetType())) {
            DoValidateNodeCloneMode(trunkNode->As<TTableNode>(), mode);
        } else if (trunkNode->GetType() == EObjectType::HunkStorage) {
            DoValidateNodeCloneMode(trunkNode->As<THunkStorageNode>(), mode);
        } else {
            YT_ABORT();
        }
    }

    void DoValidateNodeCloneMode(TTableNode* trunkNode, ENodeCloneMode mode)
    {
        try {
            switch (mode) {
                case ENodeCloneMode::Copy:
                    trunkNode->ValidateAllTabletsFrozenOrUnmounted("Cannot copy dynamic table");
                    break;

                case ENodeCloneMode::Move:
                    if (trunkNode->IsReplicated()) {
                        THROW_ERROR_EXCEPTION("Cannot move a table of type %Qlv",
                            trunkNode->GetType());
                    }
                    trunkNode->ValidateAllTabletsUnmounted("Cannot move dynamic table");
                    break;

                case ENodeCloneMode::Backup:
                    trunkNode->ValidateNotBackup("Cannot backup a backup table");
                    if (trunkNode->IsPhysicallyLog() && !trunkNode->IsReplicated()) {
                        THROW_ERROR_EXCEPTION("Cannot backup a table of type %Qlv",
                            trunkNode->GetType());
                    }
                    break;

                case ENodeCloneMode::Restore:
                    if (trunkNode->GetBackupState() != ETableBackupState::BackupCompleted) {
                        THROW_ERROR_EXCEPTION("Cannot restore table since it is not a backup table");
                    }
                    if (trunkNode->IsPhysicallyLog() && !trunkNode->IsReplicated()) {
                        THROW_ERROR_EXCEPTION("Cannot restore a table of type %Qlv",
                            trunkNode->GetType());
                    }
                    break;

                default:
                    YT_ABORT();
            }
        } catch (const std::exception& ex) {
            const auto& cypressManager = Bootstrap_->GetCypressManager();
            THROW_ERROR_EXCEPTION("Error cloning table %v",
                cypressManager->GetNodePath(trunkNode->GetTrunkNode(), trunkNode->GetTransaction()))
                .With(ex);
        }
    }

    void DoValidateNodeCloneMode(THunkStorageNode* trunkNode, ENodeCloneMode mode)
    {
        try {
            switch (mode) {
                case ENodeCloneMode::Move:
                case ENodeCloneMode::Copy:
                case ENodeCloneMode::Backup:
                case ENodeCloneMode::Restore:
                    THROW_ERROR_EXCEPTION("Hunk storage does not support clone mode %Qlv", mode);

                default:
                    YT_ABORT();
            }
        } catch (const std::exception& ex) {
            const auto& cypressManager = Bootstrap_->GetCypressManager();
            THROW_ERROR_EXCEPTION("Error cloning hunk storage %v",
                cypressManager->GetNodePath(trunkNode->GetTrunkNode(), trunkNode->GetTransaction()))
                .With(ex);
        }
    }

    TTableSettings GetTableSettings(TTableNode* table) const override
    {
        return NTabletServer::GetTableSettings(
            table,
            Bootstrap_->GetObjectManager(),
            Bootstrap_->GetChunkManager(),
            GetDynamicConfig());
    }

    THunkStorageSettings ValidateAndGetHunkStorageSettings(THunkStorageNode* hunkStorage) const override
    {
        return NTabletServer::ValidateAndGetHunkStorageSettings(
            hunkStorage,
            Bootstrap_->GetObjectManager(),
            Bootstrap_->GetChunkManager(),
            GetDynamicConfig());
    }

    void ValidateBundleUsePermission(TTabletCellBundle* bundle) const override
    {
        const auto& securityManager = Bootstrap_->GetSecurityManager();
        securityManager->ValidatePermission(bundle, EPermission::Use);
    }

    static void PopulateTableReplicaDescriptor(TTableReplicaDescriptor* descriptor, const TTableReplica* replica, const TTableReplicaInfo& info)
    {
        ToProto(descriptor->mutable_replica_id(), replica->GetId());
        descriptor->set_cluster_name(replica->GetClusterName());
        descriptor->set_replica_path(replica->GetReplicaPath());
        descriptor->set_start_replication_timestamp(ToProto(replica->GetStartReplicationTimestamp()));
        descriptor->set_mode(ToProto(replica->GetMode()));
        descriptor->set_preserve_timestamps(replica->GetPreserveTimestamps());
        descriptor->set_atomicity(ToProto(replica->GetAtomicity()));
        info.Populate(descriptor->mutable_statistics());
    }

    static void PopulateTableReplicaInfoFromStatistics(
        TTableReplicaInfo* info,
        const NTabletClient::NProto::TTableReplicaStatistics& statistics)
    {
        // Updates may be reordered but we can rely on monotonicity here.
        info->SetCommittedReplicationRowIndex(std::max(
            info->GetCommittedReplicationRowIndex(),
            statistics.committed_replication_row_index()));
        info->SetCurrentReplicationTimestamp(std::max(
            info->GetCurrentReplicationTimestamp(),
            FromProto<NTransactionClient::TTimestamp>(statistics.current_replication_timestamp())));
    }
};

DEFINE_ENTITY_MAP_ACCESSORS(TTabletManager, Tablet, TTabletBase, TabletMap_);
DEFINE_ENTITY_MAP_ACCESSORS(TTabletManager, TableReplica, TTableReplica, TableReplicaMap_);

////////////////////////////////////////////////////////////////////////////////

ITabletManagerPtr CreateTabletManager(NCellMaster::TBootstrap* bootstrap)
{
    return New<TTabletManager>(bootstrap);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NTabletServer

