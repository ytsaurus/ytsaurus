#include "tamed_cell_manager.h"

#include "area.h"
#include "area_type_handler.h"
#include "bundle_node_tracker.h"
#include "cell_base.h"
#include "cell_bundle.h"
#include "cell_hydra_persistence_synchronizer.h"
#include "cell_tracker.h"
#include "cellar_node_tracker.h"
#include "private.h"
#include "tamed_cell_manager.h"

#include <yt/yt/server/master/cell_master/config.h>
#include <yt/yt/server/master/cell_master/config_manager.h>
#include <yt/yt/server/master/cell_master/bootstrap.h>
#include <yt/yt/server/master/cell_master/gossip_value_helpers.h>
#include <yt/yt/server/master/cell_master/hydra_facade.h>
#include <yt/yt/server/master/cell_master/serialize.h>

#include <yt/yt/server/master/chunk_server/chunk_list.h>
#include <yt/yt/server/master/chunk_server/chunk_view.h>
#include <yt/yt/server/master/chunk_server/chunk_manager.h>
#include <yt/yt/server/master/chunk_server/chunk_tree_traverser.h>
#include <yt/yt/server/master/chunk_server/domestic_medium.h>
#include <yt/yt/server/master/chunk_server/helpers.h>

#include <yt/yt/server/master/chaos_server/chaos_cell.h>
#include <yt/yt/server/master/chaos_server/chaos_cell_bundle.h>
#include <yt/yt/server/master/chaos_server/chaos_manager.h>
#include <yt/yt/server/master/chaos_server/chaos_replicated_table_node.h>

#include <yt/yt/server/master/cypress_server/cypress_manager.h>
#include <yt/yt/server/master/cypress_server/grafting_manager.h>
#include <yt/yt/server/master/cypress_server/portal_exit_node.h>
#include <yt/yt/server/master/cypress_server/portal_manager.h>
#include <yt/yt/server/master/cypress_server/scion_node.h>

#include <yt/yt/server/master/node_tracker_server/node.h>
#include <yt/yt/server/master/node_tracker_server/node_tracker.h>

#include <yt/yt/server/master/object_server/helpers.h>
#include <yt/yt/server/master/object_server/object_manager.h>

#include <yt/yt/server/master/security_server/security_manager.h>
#include <yt/yt/server/master/security_server/group.h>
#include <yt/yt/server/master/security_server/subject.h>

#include <yt/yt/server/master/table_server/table_node.h>

#include <yt/yt/server/master/tablet_server/tablet_cell_decommissioner.h>
#include <yt/yt/server/master/tablet_server/cypress_integration.h>
#include <yt/yt/server/master/tablet_server/tablet_manager.h>

#include <yt/yt/server/master/transaction_server/transaction_manager.h>

#include <yt/yt/server/lib/cellar_agent/helpers.h>

#include <yt/yt/server/lib/cell_server/proto/cell_manager.pb.h>

#include <yt/yt/server/lib/hive/hive_manager.h>
#include <yt/yt/server/lib/hive/helpers.h>

#include <yt/yt/server/lib/hydra/mutation_context.h>

#include <yt/yt/server/lib/misc/interned_attributes.h>

#include <yt/yt/server/lib/tablet_server/proto/tablet_manager.pb.h>

#include <yt/yt/ytlib/cell_balancer/proto/cell_tracker_service.pb.h>

#include <yt/yt/ytlib/cellar_client/public.h>

#include <yt/yt/ytlib/cypress_client/cypress_ypath_proxy.h>

#include <yt/yt/ytlib/election/config.h>

#include <yt/yt/ytlib/hive/cell_directory.h>

#include <yt/yt/ytlib/tablet_client/config.h>

#include <yt/yt/ytlib/transaction_client/helpers.h>

#include <yt/yt/client/object_client/helpers.h>

#include <yt/yt/core/concurrency/periodic_executor.h>
#include <yt/yt/core/concurrency/throughput_throttler.h>

#include <yt/yt/core/misc/collection_helpers.h>
#include <yt/yt/core/misc/random_access_queue.h>

#include <yt/yt/core/ypath/token.h>

#include <yt/yt/core/yson/protobuf_helpers.h>

#include <library/cpp/yt/containers/enum_indexed_array.h>

#include <algorithm>

namespace NYT::NCellServer {

using namespace NCellBalancerClient::NProto;
using namespace NCellMaster;
using namespace NCellarClient;
using namespace NCellarAgent;
using namespace NChunkClient::NProto;
using namespace NChunkClient;
using namespace NChunkServer;
using namespace NConcurrency;
using namespace NCypressClient;
using namespace NCypressServer;
using namespace NHiveClient;
using namespace NHiveServer;
using namespace NChaosServer;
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
using namespace NTableServer;
using namespace NCellarNodeTrackerClient::NProto;
using namespace NTabletServer::NProto;
using namespace NTransactionClient;
using namespace NTransactionServer;
using namespace NTransactionSupervisor;
using namespace NLeaseServer;
using namespace NYPath;
using namespace NYTree;
using namespace NYson;

using NNodeTrackerClient::TNodeDescriptor;
using NTransactionServer::TTransaction;

using NYT::FromProto;
using NYT::ToProto;

////////////////////////////////////////////////////////////////////////////////

constinit const auto Logger = CellServerLogger;

////////////////////////////////////////////////////////////////////////////////

class TTamedCellManager
    : public ITamedCellManager
    , public TMasterAutomatonPart
{
public:
    DEFINE_SIGNAL_OVERRIDE(void(TCellBundle* bundle), CellBundleDestroyed);
    DEFINE_SIGNAL_OVERRIDE(void(TArea* area), AreaCreated);
    DEFINE_SIGNAL_OVERRIDE(void(TArea* area), AreaDestroyed);
    DEFINE_SIGNAL_OVERRIDE(void(TArea* area), AreaNodeTagFilterChanged);
    DEFINE_SIGNAL_OVERRIDE(void(TCellBase* cell), CellCreated);
    DEFINE_SIGNAL_OVERRIDE(void(TCellBase* cell), CellReconfigured);
    DEFINE_SIGNAL_OVERRIDE(void(TCellBase* cell), CellDecommissionStarted);
    DEFINE_SIGNAL_OVERRIDE(void(), CellPeersAssigned);
    DEFINE_SIGNAL_OVERRIDE(void(), AfterSnapshotLoaded);

public:
    explicit TTamedCellManager(NCellMaster::TBootstrap* bootstrap)
        : TMasterAutomatonPart(bootstrap, NCellMaster::EAutomatonThreadQueue::TamedCellManager)
        , CellTracker_(CreateCellTracker(Bootstrap_))
        , BundleNodeTracker_(CreateBundleNodeTracker(Bootstrap_))
        , CellHydraPersistenceSynchronizer_(CreateCellHydraPersistenceSynchronizer(Bootstrap_))
        , CellBundleMap_(TEntityMapTypeTraits<TCellBundle>(Bootstrap_))
        , CellMap_(TEntityMapTypeTraits<TCellBase>(Bootstrap_))
    {
        YT_ASSERT_INVOKER_THREAD_AFFINITY(
            Bootstrap_->GetHydraFacade()->GetAutomatonInvoker(EAutomatonThreadQueue::Default), AutomatonThread);

        RegisterLoader(
            "CellManager.Keys",
            BIND_NO_PROPAGATE(&TTamedCellManager::LoadKeys, Unretained(this)));
        RegisterLoader(
            "CellManager.Values",
            BIND_NO_PROPAGATE(&TTamedCellManager::LoadValues, Unretained(this)));

        RegisterSaver(
            ESyncSerializationPriority::Keys,
            "CellManager.Keys",
            BIND_NO_PROPAGATE(&TTamedCellManager::SaveKeys, Unretained(this)));
        RegisterSaver(
            ESyncSerializationPriority::Values,
            "CellManager.Values",
            BIND_NO_PROPAGATE(&TTamedCellManager::SaveValues, Unretained(this)));

        RegisterMethod(BIND_NO_PROPAGATE(&TTamedCellManager::HydraAssignPeers, Unretained(this)));
        RegisterMethod(BIND_NO_PROPAGATE(&TTamedCellManager::HydraRevokePeers, Unretained(this)));
        RegisterMethod(BIND_NO_PROPAGATE(&TTamedCellManager::HydraReassignPeers, Unretained(this)));
        RegisterMethod(BIND_NO_PROPAGATE(&TTamedCellManager::HydraSetLeadingPeer, Unretained(this)));
        RegisterMethod(BIND_NO_PROPAGATE(&TTamedCellManager::HydraStartPrerequisiteTransaction, Unretained(this)));
        RegisterMethod(BIND_NO_PROPAGATE(&TTamedCellManager::HydraAbortPrerequisiteTransaction, Unretained(this)));
        RegisterMethod(BIND_NO_PROPAGATE(&TTamedCellManager::HydraDecommissionCellOnMaster, Unretained(this)));
        RegisterMethod(BIND_NO_PROPAGATE(&TTamedCellManager::HydraOnCellDecommissionedOnNode, Unretained(this)));
        RegisterMethod(BIND_NO_PROPAGATE(&TTamedCellManager::HydraOnCellDecommissionedOnMaster, Unretained(this)));
        RegisterMethod(BIND_NO_PROPAGATE(&TTamedCellManager::HydraOnCellSuspensionToggled, Unretained(this)));
        RegisterMethod(BIND_NO_PROPAGATE(&TTamedCellManager::HydraSetCellConfigVersion, Unretained(this)));
        RegisterMethod(BIND_NO_PROPAGATE(&TTamedCellManager::HydraSetMaxHydraFileIds, Unretained(this)));
        RegisterMethod(BIND_NO_PROPAGATE(&TTamedCellManager::HydraSetCellStatus, Unretained(this)));
        RegisterMethod(BIND_NO_PROPAGATE(&TTamedCellManager::HydraUpdateCellHealth, Unretained(this)));
        RegisterMethod(BIND_NO_PROPAGATE(&TTamedCellManager::HydraUpdatePeerCount, Unretained(this)));
        RegisterMethod(BIND_NO_PROPAGATE(&TTamedCellManager::HydraOnCellsHydraPersistenceSynchronized, Unretained(this)));
    }

    void Initialize() override
    {
        const auto& nodeTracker = Bootstrap_->GetNodeTracker();
        nodeTracker->SubscribeNodeUnregistered(BIND_NO_PROPAGATE(&TTamedCellManager::OnNodeUnregistered, MakeWeak(this)));
        nodeTracker->SubscribeNodeRestarted(BIND_NO_PROPAGATE(&TTamedCellManager::OnNodeRestarted, MakeWeak(this)));

        const auto& cellarNodeTracker = Bootstrap_->GetCellarNodeTracker();
        cellarNodeTracker->SubscribeHeartbeat(BIND_NO_PROPAGATE(&TTamedCellManager::OnCellarNodeHeartbeat, MakeWeak(this)));

        const auto& configManager = Bootstrap_->GetConfigManager();
        configManager->SubscribeConfigChanged(BIND_NO_PROPAGATE(&TTamedCellManager::OnDynamicConfigChanged, MakeWeak(this)));

        const auto& objectManager = Bootstrap_->GetObjectManager();
        objectManager->RegisterHandler(CreateAreaTypeHandler(Bootstrap_, &AreaMap_));

        const auto& transactionManager = Bootstrap_->GetTransactionManager();
        transactionManager->SubscribeTransactionCommitted(BIND_NO_PROPAGATE(&TTamedCellManager::OnTransactionFinished, MakeWeak(this)));
        transactionManager->SubscribeTransactionAborted(BIND_NO_PROPAGATE(&TTamedCellManager::OnTransactionFinished, MakeWeak(this)));

        const auto& multicellManager = Bootstrap_->GetMulticellManager();
        if (multicellManager->IsPrimaryMaster()) {
            multicellManager->SubscribeReplicateKeysToSecondaryMaster(
                BIND_NO_PROPAGATE(&TTamedCellManager::OnReplicateKeysToSecondaryMaster, MakeWeak(this)));
            multicellManager->SubscribeReplicateValuesToSecondaryMaster(
                BIND_NO_PROPAGATE(&TTamedCellManager::OnReplicateValuesToSecondaryMaster, MakeWeak(this)));
        }

        BundleNodeTracker_->Initialize();

        ProfilingExecutor_ = New<TPeriodicExecutor>(
            Bootstrap_->GetHydraFacade()->GetAutomatonInvoker(EAutomatonThreadQueue::Periodic),
            BIND(&TTamedCellManager::OnProfiling, MakeWeak(this)),
            NTabletServer::TDynamicTabletManagerConfig::DefaultTamedCellManagerProfilingPeriod);
        ProfilingExecutor_->Start();
    }

    TCellBundle* CreateCellBundle(
        const std::string& name,
        std::unique_ptr<TCellBundle> holder,
        TTabletCellOptionsPtr options) override
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        ValidateCellBundleName(name);

        if (FindCellBundleByName(name, holder->GetCellarType(), false /*activeLifeStageOnly*/)) {
            THROW_ERROR_EXCEPTION(
                NYTree::EErrorCode::AlreadyExists,
                "Cell bundle %Qv already exists",
                name);
        }

        ValidateTabletCellOptions(options);

        auto cellBundleId = holder->GetId();
        auto* cellBundle = CellBundleMap_.Insert(cellBundleId, std::move(holder));

        cellBundle->SetName(name);
        cellBundle->SetOptions(std::move(options));

        EmplaceOrCrash(NameToCellBundleMap_[cellBundle->GetCellarType()], cellBundle->GetName(), cellBundle);
        InsertOrCrash(CellBundlesPerTypeMap_[cellBundle->GetCellarType()], cellBundle);

        const auto& objectManager = Bootstrap_->GetObjectManager();
        objectManager->RefObject(cellBundle);

        CreateDefaultArea(cellBundle);

        return cellBundle;
    }

    void ZombifyCellBundle(TCellBundle* cellBundle) override
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        YT_VERIFY(cellBundle->Cells().empty());

        const auto& objectManager = Bootstrap_->GetObjectManager();
        auto areas = cellBundle->Areas();
        for (const auto& [_, area] : areas) {
            // NB: It is forbidden to remove bundle with active areas. This branch is possible only when bundle creation failed.
            YT_VERIFY(area == cellBundle->GetDefaultArea());
            objectManager->UnrefObject(area);
        }
        YT_VERIFY(cellBundle->Areas().empty());

        // Remove cell bundle from maps.
        EraseOrCrash(NameToCellBundleMap_[cellBundle->GetCellarType()], cellBundle->GetName());
        EraseOrCrash(CellBundlesPerTypeMap_[cellBundle->GetCellarType()], cellBundle);

        CellBundleDestroyed_.Fire(cellBundle);
    }

    void DestroyCellBundle(TCellBundle* cellBundle) override
    {
        Y_UNUSED(CellBundleMap_.Release(cellBundle->GetId()).release());
    }

    void ValidateTabletCellOptions(TTabletCellOptionsPtr options)
    {
        const auto& securityManager = Bootstrap_->GetSecurityManager();

        DeserializeAclOrThrow(options->SnapshotAcl, securityManager);
        DeserializeAclOrThrow(options->ChangelogAcl, securityManager);
    }

    void SetCellBundleOptions(TCellBundle* cellBundle, TTabletCellOptionsPtr newOptions) override
    {
        Bootstrap_->GetSecurityManager()->ValidatePermission(cellBundle, EPermission::Use);

        const auto& currentOptions = cellBundle->GetOptions();
        if (newOptions->PeerCount != currentOptions->PeerCount && !cellBundle->Cells().empty()) {
            THROW_ERROR_EXCEPTION("Cannot change peer count since cell bundle has %v cell(s)",
                cellBundle->Cells().size());
        }
        if (newOptions->IndependentPeers != currentOptions->IndependentPeers && !cellBundle->Cells().empty()) {
            THROW_ERROR_EXCEPTION("Cannot change peer independency since bundle has %v cell(s)",
                cellBundle->Cells().size());
        }
        if (newOptions->ClockClusterTag != currentOptions->ClockClusterTag && !cellBundle->Cells().empty()) {
            THROW_ERROR_EXCEPTION("Cannot change clock cluster tag since bundle has %v cell(s)",
                cellBundle->Cells().size());
        }
        if (cellBundle->GetType() == EObjectType::ChaosCellBundle) {
            if (newOptions->PeerCount != currentOptions->PeerCount) {
                THROW_ERROR_EXCEPTION("Cannot change peer count for chaos cell bundle");
            }
        }

        const auto& securityManager = Bootstrap_->GetSecurityManager();
        if (currentOptions->SnapshotAccount != newOptions->SnapshotAccount) {
            auto* account = securityManager->GetAccountByNameOrThrow(newOptions->SnapshotAccount, /*activeLifeStageOnly*/ true);
            securityManager->ValidatePermission(account, EPermission::Use);
        }
        if (currentOptions->ChangelogAccount != newOptions->ChangelogAccount) {
            auto* account = securityManager->GetAccountByNameOrThrow(newOptions->ChangelogAccount, /*activeLifeStageOnly*/ true);
            securityManager->ValidatePermission(account, EPermission::Use);
        }

        ValidateTabletCellOptions(newOptions);
        cellBundle->SetOptions(std::move(newOptions));
        ReconfigureCellBundle(cellBundle);

        const auto& multicellManager = Bootstrap_->GetMulticellManager();
        for (auto* cell : GetValuesSortedByKey(cellBundle->Cells())) {
            if (multicellManager->IsPrimaryMaster()) {
                RestartAllPrerequisiteTransactions(cell);
            }

            cell->SetPendingAclsUpdate(true);
            ReconfigureCell(cell);
        }
    }

    TArea* CreateDefaultArea(TCellBundle* cellBundle)
    {
        auto areaId = ReplaceTypeInId(cellBundle->GetId(), EObjectType::Area);
        auto* area = CreateArea(DefaultAreaName, cellBundle, areaId);
        if (area->GetNativeCellTag() != Bootstrap_->GetCellTag()) {
            area->SetForeign();
        }
        return area;
    }

    TArea* CreateArea(
        const std::string& name,
        TCellBundle* cellBundle,
        TObjectId hintId) override
    {
        ValidateAreaName(name);

        if (cellBundle->Areas().contains(name)) {
            THROW_ERROR_EXCEPTION(
                NYTree::EErrorCode::AlreadyExists,
                "Area %Qv already exists at cell bundle %Qv",
                name,
                cellBundle->GetName());
        }

        if (cellBundle->Areas().size() >= MaxAreaCount) {
            THROW_ERROR_EXCEPTION("Area count limit %v is reached",
                MaxAreaCount);
        }

        const auto& objectManager = Bootstrap_->GetObjectManager();
        auto areaId = objectManager->GenerateId(EObjectType::Area, hintId);

        YT_TLOG_DEBUG("Creating area")
            .With("CellBundle", cellBundle->GetName())
            .With("Area", name)
            .With("AreaId", areaId);

        auto areaHolder = TPoolAllocator::New<TArea>(areaId);
        auto* area = AreaMap_.Insert(areaId, std::move(areaHolder));

        area->SetName(name);
        area->SetCellBundle(cellBundle);

        EmplaceOrCrash(cellBundle->Areas(), name, area);
        if (name == DefaultAreaName) {
            cellBundle->SetDefaultArea(area);
        }

        // Make the fake reference.
        YT_VERIFY(area->RefObject() == 1);

        AreaCreated_.Fire(area);

        return area;
    }

    void ZombifyArea(TArea* area) override
    {
        YT_VERIFY(area->Cells().empty());

        AreaDestroyed_.Fire(area);

        auto cellBundle = area->GetCellBundle();
        if (cellBundle->GetDefaultArea() == area) {
            cellBundle->SetDefaultArea(nullptr);
        }
        area->SetCellBundle(nullptr);
        EraseOrCrash(cellBundle->Areas(), area->GetName());
    }

    TCellBase* CreateCell(
        TCellBundle* cellBundle,
        TArea* area,
        std::unique_ptr<TCellBase> holder) override
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        const auto& securityManager = Bootstrap_->GetSecurityManager();
        securityManager->ValidatePermission(cellBundle, EPermission::Use);

        auto cellId = holder->GetId();
        auto cellTag = CellTagFromId(cellId);

        if (IsGlobalCellId(cellId) && CellTagToCell_.contains(cellTag)) {
            THROW_ERROR_EXCEPTION(
                NYTree::EErrorCode::AlreadyExists,
                "Cell with tag %v already exists",
                cellTag);
        }

        if (FindCell(cellId)) {
            THROW_ERROR_EXCEPTION(
                NYTree::EErrorCode::AlreadyExists,
                "Cell with id %v already exists",
                cellId);
        }

        int peerCount = cellBundle->GetOptions()->PeerCount;
        if (peerCount <= 0) {
            THROW_ERROR_EXCEPTION("Peer count must be positive");
        }

        auto* cell = CellMap_.Insert(cellId, std::move(holder));

        cell->Peers().resize(peerCount);
        cell->CellBundle().Assign(cellBundle);
        InsertOrCrash(cellBundle->Cells(), cell);
        InsertOrCrash(CellsPerTypeMap_[cell->GetCellarType()], cell);

        cell->SetArea(area);
        InsertOrCrash(area->Cells(), cell);

        if (!cell->IsIndependent()) {
            cell->SetLeadingPeerId(0);
        }

        InitializeGossipValue(&cell->GossipStatus(), Bootstrap_);

        MaybeRegisterGlobalCell(cell);
        ReconfigureCell(cell);

        // Make the fake reference.
        YT_VERIFY(cell->RefObject() == 1);

        const auto& hiveManager = Bootstrap_->GetHiveManager();
        hiveManager->CreateCellMailbox(
            cellId,
            /*allowResurrection*/ cell->GetCellarType() == ECellarType::Chaos);

        CellCreated_.Fire(cell);
        return cell;
    }

    void ZombifyCell(TCellBase* cell) override
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        auto cellId = cell->GetId();

        const auto& hiveManager = Bootstrap_->GetHiveManager();
        Y_UNUSED(hiveManager->TryUnregisterCellMailbox(cellId));

        for (int peerId = 0; peerId < std::ssize(cell->Peers()); ++peerId) {
            const auto& peer = cell->Peers()[peerId];
            if (cell->IsAlienPeer(peerId)) {
                continue;
            }
            if (peer.Node) {
                peer.Node->DetachCell(cell);
            }
            if (!peer.Descriptor.IsNull()) {
                RemoveFromAddressToCellMap(peer.Descriptor, cell);
            }
        }

        // NB: Code below interacts with other master parts and may require root permissions
        // (for example, when aborting a transaction).
        // We want this code to always succeed.
        const auto& securityManager = Bootstrap_->GetSecurityManager();
        auto* rootUser = securityManager->GetRootUser();
        TAuthenticatedUserGuard userGuard(securityManager, rootUser);

        const auto& multicellManager = Bootstrap_->GetMulticellManager();
        if (multicellManager->IsPrimaryMaster()) {
            AbortAllCellTransactions(cell);
        } else {
            YT_VERIFY(multicellManager->IsSecondaryMaster());

            if (cell->IsIndependent()) {
                for (auto peerId = 0; peerId < std::ssize(cell->Peers()); ++peerId) {
                    if (!cell->IsAlienPeer(peerId)) {
                        if (auto* transaction = cell->GetPrerequisiteTransaction(peerId)) {
                            TransactionToCellMap_.erase(transaction);
                            cell->SetPrerequisiteTransaction(peerId, nullptr);
                        }
                    }
                }
            } else if (auto transaction = cell->GetPrerequisiteTransaction()) {
                TransactionToCellMap_.erase(transaction);
                cell->SetPrerequisiteTransaction(nullptr);
            }
        }

        const auto& cellBundle = cell->CellBundle();
        EraseOrCrash(cellBundle->Cells(), cell);
        EraseOrCrash(CellsPerTypeMap_[cell->GetCellarType()], cell);

        if (cell->GetType() == EObjectType::ChaosCell) {
            auto* chaosCell = cell->As<TChaosCell>();
            auto* chaosCellBundle = cellBundle->As<TChaosCellBundle>();
            chaosCellBundle->RemoveMetadataCell(chaosCell);
        }

        auto area = cell->GetArea();
        EraseOrCrash(area->Cells(), cell);
        cell->SetArea(nullptr);

        cell->Peers().clear();
    }

    void DestroyCell(TCellBase* cell) override
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        Y_UNUSED(CellMap_.Release(cell->GetId()).release());
        MaybeUnregisterGlobalCell(cell);
    }

    void UpdatePeerCount(TCellBase* cell, std::optional<int> peerCount) override
    {
        if (cell->IsIndependent()) {
            YT_TLOG_WARNING("Attempted to update peer count of independent cell")
                .With("CellId", cell->GetId());
            return;
        }

        cell->PeerCount() = peerCount;
        cell->LastPeerCountUpdateTime() = TInstant::Now();

        int oldPeerCount = std::ssize(cell->Peers());
        int newPeerCount = cell->CellBundle()->GetOptions()->PeerCount;
        if (cell->PeerCount()) {
            newPeerCount = *cell->PeerCount();
        }

        if (oldPeerCount == newPeerCount) {
            return;
        }

        YT_TLOG_DEBUG("Updating cell peer count")
            .With("CellId", cell->GetId())
            .With("OldPeerCount", oldPeerCount)
            .With("NewPeerCount", newPeerCount);

        bool leaderChanged = false;
        if (newPeerCount > oldPeerCount) {
            cell->Peers().resize(newPeerCount);
        } else {
            // Move leader to the first place to prevent its removing.
            int leaderId = cell->GetLeadingPeerId();
            if (leaderId != 0) {
                leaderChanged = true;
                auto& leaderPeer = cell->Peers()[leaderId];
                auto& firstPeer = cell->Peers()[0];
                if (!leaderPeer.Descriptor.IsNull()) {
                    RemoveFromAddressToCellMap(leaderPeer.Descriptor, cell);
                }
                if (!firstPeer.Descriptor.IsNull()) {
                    RemoveFromAddressToCellMap(firstPeer.Descriptor, cell);
                }
                std::swap(leaderPeer, firstPeer);
                if (!leaderPeer.Descriptor.IsNull()) {
                    YT_VERIFY(AddToAddressToCellMap(leaderPeer.Descriptor, cell, leaderId));
                }
                if (!firstPeer.Descriptor.IsNull()) {
                    YT_VERIFY(AddToAddressToCellMap(firstPeer.Descriptor, cell, 0));
                }
                cell->SetLeadingPeerId(0);
            }

            // Revoke extra peers.
            auto revocationReason = TError("Peer count reduced from %v to %v",
                oldPeerCount,
                newPeerCount);
            for (int peerId = newPeerCount; peerId < oldPeerCount; ++peerId) {
                DoRevokePeer(cell, peerId, revocationReason);
            }

            cell->Peers().resize(newPeerCount);
        }

        const auto& multicellManager = Bootstrap_->GetMulticellManager();
        if (leaderChanged && multicellManager->IsPrimaryMaster()) {
            RestartAllPrerequisiteTransactions(cell);
        }

        ReconfigureCell(cell);

        // Notify new quorum as soon as possible via heartbeat requests.
        if (multicellManager->IsPrimaryMaster() && IsLeader()) {
            for (const auto& peer : cell->Peers()) {
                if (peer.Node) {
                    Bootstrap_->GetNodeTracker()->RequestCellarHeartbeat(peer.Node->GetId());
                }
            }
        }
    }

    TCellSet FindAssignedCells(const std::string& address, ECellarType cellarType) const override
    {
        TCellSet assignedCells;
        if (auto it = AddressToCell_.find(address); it != AddressToCell_.end()) {
            for (const auto& [cell, peerId] : it->second) {
                if (cell->GetCellarType() == cellarType) {
                    assignedCells.emplace_back(cell, peerId);
                }
            }
        }
        return assignedCells;
    }

    const IBundleNodeTrackerPtr& GetBundleNodeTracker() override
    {
        return BundleNodeTracker_;
    }

    const THashSet<TCellBase*>& Cells(ECellarType cellarType) override
    {
        return CellsPerTypeMap_[cellarType];
    }

    TCellBase* GetCellOrThrow(TTamedCellId cellId) override
    {
        auto* cell = FindCell(cellId);
        if (!IsObjectAlive(cell)) {
            THROW_ERROR_EXCEPTION(
                NYTree::EErrorCode::ResolveError,
                "No cell with id %v is known",
                cellId);
        }
        return cell;
    }

    TCellBase* FindCellByCellTag(TCellTag cellTag) override
    {
        auto it = CellTagToCell_.find(cellTag);
        return it == CellTagToCell_.end() ? nullptr : it->second;
    }

    TCellBase* GetCellByCellTagOrThrow(TCellTag cellTag) override
    {
        auto* cell = FindCellByCellTag(cellTag);
        if (!IsObjectAlive(cell)) {
            THROW_ERROR_EXCEPTION(
                NYTree::EErrorCode::ResolveError,
                "No cell with tag %v is known",
                cellTag);
        }
        return cell;
    }

    void RemoveCell(TCellBase* cell, bool force) override
    {
        const auto& multicellManager = Bootstrap_->GetMulticellManager();
        YT_VERIFY(multicellManager->IsPrimaryMaster());

        YT_TLOG_DEBUG("Removing cell")
            .With("CellId", cell->GetId())
            .With("Force", force);

        switch (cell->GetCellLifeStage()) {
            case ECellLifeStage::Running: {
                // Decommission cell on primary master.
                DecommissionCell(cell);

                // Decommission cell on secondary masters.
                NTabletServer::NProto::TReqDecommissionTabletCellOnMaster req;
                ToProto(req.mutable_cell_id(), cell->GetId());
                multicellManager->PostToSecondaryMasters(req);

                // Decommission cell on node.
                if (force) {
                    OnCellDecommissionedOnNode(cell, /*forceRemove*/ true);
                }

                break;
            }

            case ECellLifeStage::DecommissioningOnMaster:
            case ECellLifeStage::DecommissioningOnNode:
                if (force) {
                    OnCellDecommissionedOnNode(cell, /*forceRemove*/ true);
                }

                break;

            default:
                YT_ABORT();
        }
    }

    void HydraOnCellDecommissionedOnMaster(TReqOnTabletCellDecommisionedOnMaster* request)
    {
        YT_VERIFY(Bootstrap_->IsPrimaryMaster());

        auto cellId = FromProto<TTamedCellId>(request->cell_id());
        auto* cell = FindCell(cellId);
        if (!IsObjectAlive(cell)) {
            return;
        }

        if (cell->GetCellLifeStage() != ECellLifeStage::DecommissioningOnMaster) {
            return;
        }

        if (cell->GetCellarType() == ECellarType::Chaos) {
            OnCellDecommissionedOnNode(cell, /*force*/ false);
            return;
        }

        // Decommission cell on node.

        YT_TLOG_DEBUG("Requesting cell decommission on node")
            .With("CellId", cell->GetId());

        cell->SetCellLifeStage(ECellLifeStage::DecommissioningOnNode);

        const auto& hiveManager = Bootstrap_->GetHiveManager();
        auto mailbox = hiveManager->GetMailbox(cell->GetId());
        hiveManager->PostMessage(mailbox, TReqDecommissionTabletCellOnNode());
    }

    void HydraDecommissionCellOnMaster(TReqDecommissionTabletCellOnMaster* request)
    {
        YT_VERIFY(Bootstrap_->IsSecondaryMaster());

        auto cellId = FromProto<TTamedCellId>(request->cell_id());
        auto* cell = FindCell(cellId);
        if (!IsObjectAlive(cell)) {
            return;
        }
        DecommissionCell(cell);
        OnCellDecommissionedOnNode(cell, /*force*/ false);
    }

    void HydraUpdatePeerCount(TReqUpdatePeerCount* request)
    {
        auto cellId = FromProto<TTamedCellId>(request->cell_id());
        auto* cell = FindCell(cellId);
        if (!IsObjectAlive(cell)) {
            YT_TLOG_WARNING("Attempted to update peer count of non-existing cell")
                .With("CellId", cellId);
            return;
        }

        if (request->has_peer_count()) {
            if (request->peer_count() >= 1) {
                UpdatePeerCount(cell, request->peer_count());
            } else {
                YT_TLOG_WARNING("Attempted to update cell with incorrect peer count")
                    .With("CellId", cellId)
                    .With("PeerCount", request->peer_count());
            }
        } else {
            UpdatePeerCount(cell, std::nullopt);
        }

        const auto& multicellManager = Bootstrap_->GetMulticellManager();
        if (multicellManager->IsPrimaryMaster()) {
            multicellManager->PostToSecondaryMasters(*request);
        }
    }

    void DecommissionCell(TCellBase* cell)
    {
        if (cell->IsDecommissionStarted()) {
            return;
        }

        cell->SetCellLifeStage(ECellLifeStage::DecommissioningOnMaster);

        CellDecommissionStarted_.Fire(cell);
    }

    void HydraOnCellDecommissionedOnNode(TRspDecommissionTabletCellOnNode* response)
    {
        YT_VERIFY(Bootstrap_->IsPrimaryMaster());

        auto cellId = FromProto<TTamedCellId>(response->cell_id());
        auto* cell = FindCell(cellId);
        if (!IsObjectAlive(cell)) {
            return;
        }
        OnCellDecommissionedOnNode(cell, /*forceRemove*/ false);
    }

    void OnCellDecommissionedOnNode(TCellBase* cell, bool forceRemove)
    {
        if (cell->IsDecommissionCompleted()) {
            return;
        }

        const auto& transactionManager = Bootstrap_->GetTransactionManager();

        auto leaseTransactionIds = cell->LeaseTransactionIds();
        if (!leaseTransactionIds.empty() && !forceRemove) {
            YT_TLOG_ALERT("Tablet cell has lease transactions after decommission on node")
                .With("CellId", cell->GetId())
                .With("LeaseTransactionCount", leaseTransactionIds.size())
                .With("SomeLeaseTransactionId", *leaseTransactionIds.begin());
        }

        for (auto transactionId : leaseTransactionIds) {
            auto* transaction = transactionManager->FindTransaction(transactionId);
            if (!transaction) {
                YT_TLOG_ALERT("Tablet cell has unknown lease transaction, ignored")
                    .With("CellId", cell->GetId())
                    .With("TransactionId", transactionId);
                continue;
            }

            transactionManager->UnregisterTransactionLease(transaction, cell->GetId(), &cell->LeaseTransactionIds());
        }

        cell->SetCellLifeStage(ECellLifeStage::Decommissioned);

        YT_TLOG_DEBUG("Cell decommissioned")
            .With("CellId", cell->GetId());
    }

    void HydraOnCellSuspensionToggled(TRspOnTabletCellSuspensionToggled* response)
    {
        auto cellId = FromProto<TTamedCellId>(response->cell_id());
        auto* cell = FindCell(cellId);
        if (!IsObjectAlive(cell)) {
            return;
        }

        auto suspended = response->suspended();
        if (suspended == cell->GetSuspended()) {
            return;
        }

        if (suspended) {
            YT_TLOG_DEBUG("Tablet cell is suspended")
                .With("CellId", cellId);
        } else {
            YT_TLOG_DEBUG("Tablet cell is resumed")
                .With("CellId", cellId);
        }

        cell->SetSuspended(suspended);
    }

    void HydraOnCellsHydraPersistenceSynchronized(TReqOnCellsHydraPersistenceSynchronized* request)
    {
        for (const auto& protoCellId : request->cypress_registered_ids()) {
            auto cellId = FromProto<TCellId>(protoCellId);
            auto* cell = FindCell(cellId);
            if (!IsObjectAlive(cell)) {
                continue;
            }
            cell->SetRegisteredInCypress(true);

            YT_TLOG_DEBUG("Successfully registered cell in Cypress")
                .With("CellId", cellId);
        }

        for (const auto& updateInfo : request->acls_update_info()) {
            auto cellId = FromProto<TCellId>(updateInfo.cell_id());
            auto* cell = FindCell(cellId);
            if (!IsObjectAlive(cell)) {
                continue;
            }
            const auto& cellBundle = cell->CellBundle();
            if (cellBundle->GetConfigVersion() == updateInfo.config_version()) {
                cell->SetPendingAclsUpdate(false);

                YT_TLOG_DEBUG("Cell ACLs update completed")
                    .With("CellId", cellId);
            }
        }
    }

    const THashSet<TCellBundle*>& CellBundles(ECellarType cellarType) override
    {
        return CellBundlesPerTypeMap_[cellarType];
    }

    TCellBundle* FindCellBundleByName(const std::string& name, ECellarType cellarType, bool activeLifeStageOnly) override
    {
        auto* cellBundle = DoFindCellBundleByName(name, cellarType, /*throwOnInvalidId*/ false);
        if (!cellBundle) {
            return cellBundle;
        }

        if (activeLifeStageOnly) {
            return IsObjectActive(cellBundle) ? cellBundle : nullptr;
        } else {
            return cellBundle;
        }
    }

    TCellBundle* GetCellBundleByNameOrThrow(const std::string& name, ECellarType cellarType, bool activeLifeStageOnly) override
    {
        auto* cellBundle = DoFindCellBundleByName(name, cellarType, /*throwOnInvalidId*/ true);
        if (!cellBundle) {
            THROW_ERROR_EXCEPTION(
                NYTree::EErrorCode::ResolveError,
                "No such %lv cell bundle %Qv",
                cellarType,
                name);
        }

        if (activeLifeStageOnly) {
            ValidateObjectActive(cellBundle);
        }

        return cellBundle;
    }

    TCellBundle* GetCellBundleByIdOrThrow(TCellBundleId cellBundleId, bool activeLifeStageOnly) override
    {
        auto* cellBundle = FindCellBundle(cellBundleId);
        if (!cellBundle) {
            THROW_ERROR_EXCEPTION(
                NYTree::EErrorCode::ResolveError,
                "No such cell bundle %v",
                cellBundleId);
        }

        if (activeLifeStageOnly) {
            ValidateObjectActive(cellBundle);
        }

        return cellBundle;
    }

    void RenameCellBundle(TCellBundle* cellBundle, const std::string& newName) override
    {
        if (newName == cellBundle->GetName()) {
            return;
        }

        ValidateCellBundleName(newName);

        if (FindCellBundleByName(newName, cellBundle->GetCellarType(), false)) {
            THROW_ERROR_EXCEPTION(
                NYTree::EErrorCode::AlreadyExists,
                "Cell bundle %Qv already exists",
                newName);
        }

        EraseOrCrash(NameToCellBundleMap_[cellBundle->GetCellarType()], cellBundle->GetName());
        EmplaceOrCrash(NameToCellBundleMap_[cellBundle->GetCellarType()], newName, cellBundle);
        cellBundle->SetName(newName);
    }

    void RenameArea(TArea* area, const std::string& newName) override
    {
        if (newName == area->GetName()) {
            return;
        }

        if (area->GetCellBundle()->GetDefaultArea() == area) {
            // NB: Restrict default area name change to avoid attribute replication problems.
            THROW_ERROR_EXCEPTION("Cannot change default area name");
        }

        ValidateAreaName(newName);

        auto cellBundle = area->GetCellBundle();

        if (cellBundle->Areas().contains(newName)) {
            THROW_ERROR_EXCEPTION(
                NYTree::EErrorCode::AlreadyExists,
                "Area %Qv already exists at cell bundle %Qv",
                newName,
                cellBundle->GetName());
        }

        EraseOrCrash(cellBundle->Areas(), area->GetName());
        EmplaceOrCrash(cellBundle->Areas(), newName, area);
        area->SetName(newName);
    }

    void SetAreaNodeTagFilter(TArea* area, const std::string& formula) override
    {
        if (area->NodeTagFilter().GetFormula() != formula) {
            area->NodeTagFilter() = MakeBooleanFormula(formula);
            AreaNodeTagFilterChanged_.Fire(area);
        }
    }

    TArea* GetAreaByNameOrThrow(TCellBundle* cellBundle, const std::string& name) override
    {
        if (auto it = cellBundle->Areas().find(name)) {
            return it->second;
        }

        THROW_ERROR_EXCEPTION("No area %Qv in cell bundle %v",
            name,
            cellBundle->GetId());
    }

    void UpdateCellArea(TCellBase* cell, TArea* area) override
    {
        auto oldArea = cell->GetArea();
        if (oldArea == area) {
            return;
        }

        if (cell->CellBundle() != area->GetCellBundle()) {
            THROW_ERROR_EXCEPTION("Could not update cell area because it is from another bundle")
                .With("cell_id", cell->GetId())
                .With("area_id", area->GetId());
        }

        EraseOrCrash(oldArea->Cells(), cell);
        cell->SetArea(area);
        InsertOrCrash(area->Cells(), cell);
    }

    DECLARE_ENTITY_MAP_ACCESSORS_OVERRIDE(CellBundle, TCellBundle);
    DECLARE_ENTITY_MAP_ACCESSORS_OVERRIDE(Cell, TCellBase);
    DECLARE_ENTITY_MAP_ACCESSORS_OVERRIDE(Area, TArea);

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

    const ICellTrackerPtr CellTracker_;
    const IBundleNodeTrackerPtr BundleNodeTracker_;
    const ICellHydraPersistenceSynchronizerPtr CellHydraPersistenceSynchronizer_;

    TEntityMap<TCellBundle, TEntityMapTypeTraits<TCellBundle>> CellBundleMap_;
    TEntityMap<TCellBase, TEntityMapTypeTraits<TCellBase>> CellMap_;
    TEntityMap<TArea> AreaMap_;

    TEnumIndexedArray<ECellarType, THashSet<TCellBundle*>> CellBundlesPerTypeMap_;
    TEnumIndexedArray<ECellarType, THashSet<TCellBase*>> CellsPerTypeMap_;
    TEnumIndexedArray<ECellarType, THashMap<std::string, TCellBundle*>> NameToCellBundleMap_;

    THashMap<TCellTag, TCellBase*> CellTagToCell_;
    THashMap<std::string, TCellSet> AddressToCell_;
    THashMap<TTransaction*, std::pair<TCellBase*, std::optional<int>>> TransactionToCellMap_;

    TPeriodicExecutorPtr CellStatusIncrementalGossipExecutor_;
    TPeriodicExecutorPtr CellStatusFullGossipExecutor_;
    TPeriodicExecutorPtr ProfilingExecutor_;

    DECLARE_THREAD_AFFINITY_SLOT(AutomatonThread);


    const NTabletServer::TDynamicTabletManagerConfigPtr& GetDynamicConfig()
    {
        return Bootstrap_->GetConfigManager()->GetConfig()->TabletManager;
    }

    void OnDynamicConfigChanged(TDynamicClusterConfigPtr /*oldConfig*/)
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        const auto& config = GetDynamicConfig();
        const auto& gossipConfig = config->MulticellGossip;

        if (CellStatusFullGossipExecutor_) {
            auto gossipPeriod = gossipConfig->TabletCellStatusFullGossipPeriod.value_or(gossipConfig->TabletCellStatisticsGossipPeriod);
            CellStatusFullGossipExecutor_->SetPeriod(gossipPeriod);
        }
        if (CellStatusIncrementalGossipExecutor_) {
            CellStatusIncrementalGossipExecutor_->SetPeriod(gossipConfig->TabletCellStatusIncrementalGossipPeriod);
        }

        ProfilingExecutor_->SetPeriod(config->TamedCellManagerProfilingPeriod);
    }

    void SaveKeys(NCellMaster::TSaveContext& context) const
    {
        CellBundleMap_.SaveKeys(context);
        CellMap_.SaveKeys(context);
        AreaMap_.SaveKeys(context);
    }

    void SaveValues(NCellMaster::TSaveContext& context) const
    {
        CellBundleMap_.SaveValues(context);
        CellMap_.SaveValues(context);
        AreaMap_.SaveValues(context);
    }

    void LoadKeys(NCellMaster::TLoadContext& context)
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        CellBundleMap_.LoadKeys(context);
        CellMap_.LoadKeys(context);
        AreaMap_.LoadKeys(context);
    }

    void LoadValues(NCellMaster::TLoadContext& context)
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        CellBundleMap_.LoadValues(context);
        CellMap_.LoadValues(context);
        AreaMap_.LoadValues(context);
    }

    void MaybeRegisterGlobalCell(TCellBase* cell)
    {
        auto cellId = cell->GetId();
        if (IsGlobalCellId(cellId)) {
            EmplaceOrCrash(CellTagToCell_, CellTagFromId(cellId), cell);
        }
    }

    void MaybeUnregisterGlobalCell(TCellBase* cell)
    {
        auto cellId = cell->GetId();
        if (IsGlobalCellId(cellId)) {
            // NB: Missing cell is fine.
            CellTagToCell_.erase(CellTagFromId(cellId));
        }
    }

    void ClearPerTypeIndexes()
    {
        for (auto cellarType : TEnumTraits<ECellarType>::GetDomainValues()) {
            CellBundlesPerTypeMap_[cellarType].clear();
            CellsPerTypeMap_[cellarType].clear();
            NameToCellBundleMap_[cellarType].clear();
        }
    }

    void OnAfterSnapshotLoaded() override
    {
        TMasterAutomatonPart::OnAfterSnapshotLoaded();

        ClearPerTypeIndexes();
        for (auto [_, bundle] : CellBundleMap_) {
            if (!IsObjectAlive(bundle)) {
                continue;
            }

            const auto& name = bundle->GetName();
            if (auto error = CheckObjectName(name); !error.IsOK()) {
                YT_TLOG_ALERT("Tablet cell bundle with invalid name encountered")
                    .With("Id", bundle->GetId())
                    .With("Name", name)
                    .With(error);
            }

            EmplaceOrCrash(NameToCellBundleMap_[bundle->GetCellarType()], name, bundle);
            InsertOrCrash(CellBundlesPerTypeMap_[bundle->GetCellarType()], bundle);
        }

        for (auto [_, area] : AreaMap_) {
            if (!IsObjectAlive(area)) {
                continue;
            }

            EmplaceOrCrash(area->GetCellBundle()->Areas(), area->GetName(), area);
            if (area->GetName() == DefaultAreaName) {
                YT_VERIFY(!area->GetCellBundle()->GetDefaultArea());
                area->GetCellBundle()->SetDefaultArea(area);
            }
        }

        AddressToCell_.clear();
        for (auto [cellId, cell] : CellMap_) {
            if (!IsObjectAlive(cell)) {
                continue;
            }

            MaybeRegisterGlobalCell(cell);

            InsertOrCrash(cell->CellBundle()->Cells(), cell);
            InsertOrCrash(cell->GetArea()->Cells(), cell);
            InsertOrCrash(CellsPerTypeMap_[cell->GetCellarType()], cell);

            for (int peerId = 0; peerId < std::ssize(cell->Peers()); ++peerId) {
                if (cell->IsAlienPeer(peerId)) {
                    continue;
                }
                const auto& peer = cell->Peers()[peerId];
                if (!peer.Descriptor.IsNull()) {
                    YT_VERIFY(AddToAddressToCellMap(peer.Descriptor, cell, peerId));
                }
            }

            if (cell->IsIndependent()) {
                for (int peerId = 0; peerId < std::ssize(cell->Peers()); ++peerId) {
                    auto transaction = cell->Peers()[peerId].PrerequisiteTransaction;
                    if (transaction) {
                        EmplaceOrCrash(TransactionToCellMap_, transaction, std::pair(cell, peerId));
                    }
                }
            } else {
                if (auto transaction = cell->GetPrerequisiteTransaction(); transaction) {
                    EmplaceOrCrash(TransactionToCellMap_, transaction, std::pair(cell, std::nullopt));
                }
            }

            InitializeGossipValue(&cell->GossipStatus(), Bootstrap_);
        }

        AfterSnapshotLoaded_.Fire();
    }

    void Clear() override
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        TMasterAutomatonPart::Clear();

        CellBundleMap_.Clear();
        CellMap_.Clear();
        AreaMap_.Clear();
        ClearPerTypeIndexes();
        CellTagToCell_.clear();
        AddressToCell_.clear();
        TransactionToCellMap_.clear();
        BundleNodeTracker_->Clear();
    }

    void CheckInvariants() override
    {
        TMasterAutomatonPart::CheckInvariants();

        // Check cell bundle ref counters.
        {
            auto refCounters = ComputeCellBundleRefCounters();
            for (auto [cellBundleId, cellBundle] : CellBundleMap_) {
                auto expectedRefCounter = refCounters[cellBundle];
                if (IsObjectAlive(cellBundle)) {
                    // Take fake reference into account.
                    ++expectedRefCounter;
                }
                auto currentRefCounter = cellBundle->GetObjectRefCounter();
                YT_TLOG_FATAL_UNLESS(expectedRefCounter == currentRefCounter, "Cell bundle ref counter is invalid")
                    .With("CellBundleId", cellBundleId)
                    .With("ExpectedRefCounter", expectedRefCounter)
                    .With("CurrentRefCounter", currentRefCounter);
            }
        }
    }

    void OnCellStatusGossip(bool incremental)
    {
        const auto& multicellManager = Bootstrap_->GetMulticellManager();
        if (!multicellManager->IsLocalMasterCellRegistered()) {
            return;
        }

        YT_TLOG_INFO("Sending cell status gossip message")
            .With("Incremental", incremental);

        NProto::TReqSetCellStatus request;
        request.set_cell_tag(ToProto(Bootstrap_->GetCellTag()));

        for (auto [cellId, cell] : CellMap_) {
            if (!IsObjectAlive(cell)) {
                continue;
            }

            TCellStatus cellStatus;
            if (multicellManager->IsPrimaryMaster()) {
                cellStatus = cell->GossipStatus().Cluster();
            } else {
                cellStatus = cell->GossipStatus().Local();
            }

            if (incremental && cell->LastGossipStatus() == cellStatus) {
                continue;
            }
            cell->LastGossipStatus() = cellStatus;

            auto* entry = request.add_entries();
            ToProto(entry->mutable_cell_id(), cell->GetId());
            ToProto(entry->mutable_status(), cellStatus);
        }

        const auto& hydraManager = Bootstrap_->GetHydraFacade()->GetHydraManager();
        YT_UNUSED_FUTURE(CreateMutation(hydraManager, TReqUpdateTabletCellHealthStatistics())
            ->CommitAndLog(Logger()));

        if (multicellManager->IsPrimaryMaster()) {
            multicellManager->PostToSecondaryMasters(request, false);
        } else {
            multicellManager->PostToPrimaryMaster(request, false);
        }
    }

    void HydraSetCellStatus(NProto::TReqSetCellStatus* request)
    {
        const auto& multicellManager = Bootstrap_->GetMulticellManager();

        auto cellTag = FromProto<TCellTag>(request->cell_tag());
        YT_VERIFY(multicellManager->IsPrimaryMaster() || cellTag == Bootstrap_->GetPrimaryCellTag());

        if (!multicellManager->IsRegisteredMasterCell(cellTag)) {
            YT_TLOG_ERROR("Received cell status gossip message from unknown cell")
                .With("CellTag", cellTag);
            return;
        }

        YT_TLOG_INFO("Received cell status gossip message")
            .With("CellTag", cellTag)
            .With("EntryCount", request->entries_size());

        THashSet<TCellBundle*> updatedBundles;
        for (const auto& entry : request->entries()) {
            auto cellId = FromProto<TTamedCellId>(entry.cell_id());
            auto* cell = FindCell(cellId);
            if (!IsObjectAlive(cell)) {
                continue;
            }

            auto newStatus = FromProto<TCellStatus>(entry.status());
            if (multicellManager->IsPrimaryMaster()) {
                *cell->GossipStatus().Remote(cellTag) = newStatus;
            } else {
                cell->GossipStatus().Cluster() = newStatus;
            }

            updatedBundles.insert(cell->CellBundle().Get());
        }

        UpdateBundlesHealth(updatedBundles);
    }

    void HydraUpdateCellHealth(TReqUpdateTabletCellHealthStatistics* /*request*/)
    {
        UpdateCellsHealth();

        THashSet<TCellBundle*> allBundles;
        for (const auto& [bundleId, bundle] : CellBundleMap_) {
            allBundles.insert(bundle);
        }
        UpdateBundlesHealth(allBundles);
    }

    void UpdateCellsHealth()
    {
        const auto& multicellManager = Bootstrap_->GetMulticellManager();
        const auto& tabletManager = Bootstrap_->GetTabletManager();
        auto peerRevocationReasonDeadline =
            NHydra::GetCurrentMutationContext()->GetTimestamp() -
            GetDynamicConfig()->PeerRevocationReasonExpirationTime;

        for (auto [cellId, cell] : CellMap_) {
            if (!IsObjectAlive(cell)) {
                continue;
            }

            auto& health = cell->GossipStatus().Local().Health;
            auto oldHealth = health;
            auto newHealth = cell->GetHealth();

            if (health != newHealth) {
                YT_TLOG_DEBUG("Cell health changed")
                    .With("CellId", cell->GetId())
                    .With("OldHealth", health)
                    .With("NewHealth", newHealth);
                health = newHealth;
            }

            if (multicellManager->IsPrimaryMaster()) {
                const auto& config = Bootstrap_->GetConfigManager()->GetConfig()->CellManager;

                if (multicellManager->IsMulticell()) {
                    oldHealth = cell->GossipStatus().Cluster().Health;
                    cell->RecomputeClusterStatus();
                    tabletManager->RecomputeTabletCellStatistics(cell);
                    newHealth = cell->GossipStatus().Cluster().Health;
                }

                cell->UpdateHealthHistory(
                    oldHealth,
                    newHealth,
                    config->CellHealthHistoryMaxSize,
                    config->CellHealthHistoryExpirationTime);
            }

            cell->ExpireDiagnosticErrors(peerRevocationReasonDeadline);
        }
    }

    void UpdateBundlesHealth(const THashSet<TCellBundle*>& bundles)
    {
        for (auto* bundle : bundles) {
            if (!IsObjectAlive(bundle)) {
                continue;
            }

            auto oldHealth = bundle->Health();
            bundle->Health() = ECellHealth::Good;
            for (auto cell : bundle->Cells()) {
                bundle->Health() = TCellBase::CombineHealths(cell->GossipStatus().Local().Health, bundle->Health());
            }

            YT_TLOG_DEBUG_IF(bundle->Health() != oldHealth, "Bundle health changed")
                .With("Bundle", bundle->GetName())
                .With("OldHealth", oldHealth)
                .With("NewHealth", bundle->Health());
        }
    }

    void UpdateNodeCellarSize(TNode* node, ECellarType cellarType, int newSize)
    {
        auto oldSize = node->GetCellarSize(cellarType);

        if (oldSize == newSize) {
            return;
        }

        YT_TLOG_DEBUG("Node cellar size changed")
            .With("Address", node->GetDefaultAddress())
            .With("CellarType", cellarType)
            .With("OldCellarSize", oldSize)
            .With("NewCellarSize", newSize);

        if (newSize < oldSize) {
            const auto& cellar = node->GetCellar(cellarType);

            for (int index = newSize; index < oldSize; ++index) {
                const auto& slot = cellar[index];
                auto cell = slot.Cell;
                if (cell) {
                    YT_TLOG_DEBUG("Slot destroyed, detaching cell peer")
                        .With("Address", node->GetDefaultAddress())
                        .With("CellarType", cellarType)
                        .With("CellId", cell->GetId())
                        .With("PeerId", slot.PeerId);

                    cell->DetachPeer(node);
                }
            }
        }

        node->UpdateCellarSize(cellarType, newSize);
    }

    void ProcessUnregisterNode(TNode* node)
    {
        for (auto cellarType : TEnumTraits<ECellarType>::GetDomainValues()) {
            UpdateNodeCellarSize(node, cellarType, /*newSize*/ 0);
        }
    }

    void OnNodeUnregistered(TNode* node)
    {
        YT_TLOG_INFO("Node unregistered")
            .With("Address", node->GetDefaultAddress());

        ProcessUnregisterNode(node);
    }

    void OnNodeRestarted(TNode* node)
    {
        YT_TLOG_INFO("Node restarted")
            .With("Address", node->GetDefaultAddress());

        ProcessUnregisterNode(node);
    }

    void OnCellarNodeHeartbeat(
        TNode* node,
        NCellarNodeTrackerClient::NProto::TReqHeartbeat* request,
        NCellarNodeTrackerClient::NProto::TRspHeartbeat* response)
    {
        THashSet<ECellarType> seenCellarTypes;

        for (auto cellarRequest : request->cellars()) {
            auto* cellarResponse = response->add_cellars();
            cellarResponse->set_type(cellarRequest.type());

            auto cellarType = FromProto<ECellarType>(cellarRequest.type());
            if (!seenCellarTypes.insert(cellarType).second) {
                YT_TLOG_ALERT("Duplicate cellar type in heartbeat, skipped")
                    .With("CellarType", cellarType);
                continue;
            }

            ProcessCellarHeartbeat(node, &cellarRequest, cellarResponse);
        }

        for (auto cellarType : TEnumTraits<ECellarType>::GetDomainValues()) {
            if (!seenCellarTypes.contains(cellarType)) {
                UpdateNodeCellarSize(node, cellarType, /*newSize*/ 0);
            }
        }
    }

    void ProcessCellarHeartbeat(
        TNode* node,
        NCellarNodeTrackerClient::NProto::TReqCellarHeartbeat* request,
        NCellarNodeTrackerClient::NProto::TRspCellarHeartbeat* response)
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        auto cellarType = FromProto<ECellarType>(request->type());
        auto Logger = CellServerLogger().WithTag("CellarType", cellarType);

        // Various request helpers.
        auto requestCreateSlot = [&] (const TCellBase* cell) {
            if (!response) {
                return;
            }

            const auto& multicellManager = Bootstrap_->GetMulticellManager();
            if (!multicellManager->IsPrimaryMaster()) {
                return;
            }

            auto cellId = cell->GetId();
            auto peerId = cell->GetPeerId(node->GetDefaultAddress());
            if (!cell->GetPrerequisiteTransaction(peerId)) {
                return;
            }

            auto* protoInfo = response->add_slots_to_create();

            ToProto(protoInfo->mutable_cell_id(), cell->GetId());
            protoInfo->set_peer_id(peerId);

            const auto& cellBundle = cell->CellBundle();
            protoInfo->set_options(ToProto(ConvertToYsonString(cellBundle->GetOptions())));

            protoInfo->set_cell_bundle(ToProto(cellBundle->GetName()));

            YT_TLOG_DEBUG("Occupant creation requested")
                .With("Address", node->GetDefaultAddress())
                .With("CellId", cellId)
                .With("PeerId", peerId);
        };

        auto requestConfigureSlot = [&] (const TCellBase* cell) {
            if (!response) {
                return;
            }

            const auto& multicellManager = Bootstrap_->GetMulticellManager();
            if (!multicellManager->IsPrimaryMaster()) {
                return;
            }

            auto cellId = cell->GetId();
            auto peerId = cell->GetPeerId(node->GetDefaultAddress());
            if (!cell->GetPrerequisiteTransaction(peerId)) {
                return;
            }

            auto* protoInfo = response->add_slots_to_configure();

            auto cellDescriptor = cell->GetDescriptor();
            const auto& prerequisiteTransactionId = cell->GetPrerequisiteTransaction(peerId)->GetId();

            protoInfo->set_peer_id(peerId);
            protoInfo->set_config_version(cell->GetConfigVersion());
            ToProto(protoInfo->mutable_cell_descriptor(), cellDescriptor);
            ToProto(protoInfo->mutable_prerequisite_transaction_id(), prerequisiteTransactionId);
            protoInfo->set_abandon_leader_lease_during_recovery(GetDynamicConfig()->AbandonLeaderLeaseDuringRecovery);
            protoInfo->set_options(ToProto(ConvertToYsonString(cell->CellBundle()->GetOptions())));

            YT_TLOG_DEBUG("Occupant configuration update requested")
                .With("Address", node->GetDefaultAddress())
                .With("CellId", cellId)
                .With("PeerId", peerId)
                .With("Version", cell->GetConfigVersion())
                .With("PrerequisiteTransactionId", prerequisiteTransactionId)
                .With("AbandonLeaderLeaseDuringRecovery", protoInfo->abandon_leader_lease_during_recovery());
        };

        auto requestUpdateSlot = [&] (const TCellBase* cell) {
            if (!response) {
                return;
            }

            const auto& multicellManager = Bootstrap_->GetMulticellManager();
            if (!multicellManager->IsPrimaryMaster()) {
                return;
            }

            auto* protoInfo = response->add_slots_to_update();

            auto cellId = cell->GetId();

            ToProto(protoInfo->mutable_cell_id(), cell->GetId());

            const auto& cellBundle = cell->CellBundle();
            protoInfo->set_dynamic_config_version(cellBundle->GetDynamicConfigVersion());
            protoInfo->set_dynamic_options(ToProto(ConvertToYsonString(cellBundle->GetDynamicOptions())));

            YT_TLOG_DEBUG("Occupant update requested")
                .With("Address", node->GetDefaultAddress())
                .With("CellId", cellId)
                .With("DynamicConfigVersion", cellBundle->GetDynamicConfigVersion());
        };

        auto requestRemoveSlot = [&] (TTamedCellId cellId) {
            if (!response) {
                return;
            }

            const auto& multicellManager = Bootstrap_->GetMulticellManager();
            if (!multicellManager->IsPrimaryMaster()) {
                return;
            }

            auto* protoInfo = response->add_slots_to_remove();
            ToProto(protoInfo->mutable_cell_id(), cellId);

            YT_TLOG_DEBUG("Occupant removal requested")
                .With("Address", node->GetDefaultAddress())
                .With("CellId", cellId);
        };

        const auto* mutationContext = GetCurrentMutationContext();
        auto mutationTimestamp = mutationContext->GetTimestamp();

        const auto& address = node->GetDefaultAddress();

        UpdateNodeCellarSize(node, cellarType, request->cell_slots_size());

        auto* cellar = node->FindCellar(cellarType);
        if (!cellar) {
            YT_TLOG_DEBUG("Received heartbeat for unexisting cellar, skipped")
                .With("Address", node->GetDefaultAddress())
                .With("CellarType", cellarType);
            return;
        }
        YT_VERIFY(std::ssize(*cellar) == request->cell_slots_size());

        // Our expectations.
        THashSet<TCellBase*> expectedCells;
        for (const auto& slot : *cellar) {
            auto cell = slot.Cell;
            if (!IsObjectAlive(cell)) {
                continue;
            }
            InsertOrCrash(expectedCells, cell);
        }

        // Figure out and analyze the reality.
        THashSet<const TCellBase*> actualCells;
        for (int slotIndex = 0; slotIndex < request->cell_slots_size(); ++slotIndex) {
            // Pre-erase slot.
            auto& slot = (*cellar)[slotIndex];
            slot = TCellSlot();

            const auto& slotInfo = request->cell_slots(slotIndex);

            auto state = FromProto<EPeerState>(slotInfo.peer_state());
            if (state == EPeerState::None) {
                continue;
            }

            auto cellInfo = FromProto<TCellInfo>(slotInfo.cell_info());
            auto cellId = cellInfo.CellId;
            auto* cell = FindCell(cellId);
            if (!IsObjectAlive(cell)) {
                YT_TLOG_DEBUG("Unknown cell is running")
                    .With("Address", address)
                    .With("CellId", cellId);
                requestRemoveSlot(cellId);
                continue;
            }

            if (GetCellarTypeFromCellId(cellId) != cellarType) {
                YT_TLOG_DEBUG("Cell with unexpected cellar type is running")
                    .With("Address", address)
                    .With("CellId", cellId)
                    .With("ActualCellarType", GetCellarTypeFromCellId(cellId))
                    .With("ExpectedCellarType", cellarType);
                requestRemoveSlot(cellId);
                continue;
            }

            auto peerId = cell->FindPeerId(address);
            if (peerId == InvalidPeerId) {
                YT_TLOG_DEBUG("Unexpected cell is running")
                    .With("Address", address)
                    .With("CellId", cellId);
                requestRemoveSlot(cellId);
                continue;
            }

            if (CountVotingPeers(cell) > 1 && slotInfo.peer_id() != InvalidPeerId && slotInfo.peer_id() != peerId) {
                YT_TLOG_DEBUG("Invalid peer id for cell")
                    .With("ReportedPeerId", slotInfo.peer_id())
                    .With("ExpectedPeerId", peerId)
                    .With("Address", address)
                    .With("CellId", cellId);
                requestRemoveSlot(cellId);
                continue;
            }

            if (state == EPeerState::Stopped) {
                YT_TLOG_DEBUG("Cell peer is stopped, removing")
                    .With("PeerId", slotInfo.peer_id())
                    .With("Address", address)
                    .With("CellId", cellId);
                requestRemoveSlot(cellId);
                continue;
            }

            auto expectedIt = expectedCells.find(cell);
            if (expectedIt == expectedCells.end()) {
                cell->AttachPeer(node, peerId);
                YT_TLOG_DEBUG("Cell peer online")
                    .With("Address", address)
                    .With("CellId", cellId)
                    .With("PeerId", peerId);
            }

            cell->UpdatePeerSeenTime(peerId, mutationTimestamp);
            cell->UpdatePeerState(peerId, state);
            InsertOrCrash(actualCells, cell);

            auto lastRestartError = FromProto<TError>(slotInfo.error());
            if (!lastRestartError.IsOK()) {
                cell->Peers()[peerId].LastHydraRestartReason = lastRestartError;
            }

            // Populate slot.
            slot.Cell = cell;
            slot.PeerState = state;
            slot.PeerId = slot.Cell->GetPeerId(node); // don't trust peerInfo, it may still be InvalidPeerId
            slot.PreloadPendingStoreCount = slotInfo.preload_pending_store_count();
            slot.PreloadCompletedStoreCount = slotInfo.preload_completed_store_count();
            slot.PreloadFailedStoreCount = slotInfo.preload_failed_store_count();

            YT_TLOG_DEBUG("Cell is running")
                .With("Address", address)
                .With("CellId", cell->GetId())
                .With("PeerId", slot.PeerId)
                .With("State", state)
                .With("ConfigVersion", cellInfo.ConfigVersion);

            if (cellInfo.ConfigVersion != cell->GetConfigVersion()) {
                YT_TLOG_DEBUG("Occupant should be reconfigured")
                    .With("CellId", cell->GetId())
                    .With("PeerId", slot.PeerId)
                    .With("ExpectedConfigVersion", cell->GetConfigVersion())
                    .With("ActualConfigVersion", cellInfo.ConfigVersion);
                requestConfigureSlot(cell);
            }

            if (slotInfo.has_dynamic_config_version() &&
                slotInfo.dynamic_config_version() != cell->CellBundle()->GetDynamicConfigVersion())
            {
                requestUpdateSlot(cell);
            }
        }

        // Check for expected slots that are missing.
        for (auto* cell : expectedCells) {
            if (actualCells.find(cell) == actualCells.end()) {
                YT_TLOG_DEBUG("Cell peer offline: slot is missing")
                    .With("CellId", cell->GetId())
                    .With("Address", address);
                cell->DetachPeer(node);
            }
        }

        // Request slot starts.
        {
            int availableSlots = node->GetAvailableSlotCount(cellarType);
            auto it = AddressToCell_.find(address);
            if (it != AddressToCell_.end() && availableSlots > 0) {
                for (const auto& [cell, peerId] : it->second) {
                    if (!IsObjectAlive(cell) || cell->GetCellarType() != cellarType) {
                        continue;
                    }

                    if (actualCells.find(cell) == actualCells.end()) {
                        requestCreateSlot(cell);
                        requestConfigureSlot(cell);
                        requestUpdateSlot(cell);
                    }
                }
            }
        }
    }

    bool AddToAddressToCellMap(const TNodeDescriptor& descriptor, TCellBase* cell, int peerId)
    {
        const auto& address = descriptor.GetDefaultAddress();
        auto cellsIt = AddressToCell_.find(address);
        if (cellsIt == AddressToCell_.end()) {
            cellsIt = AddressToCell_.emplace(address, TCellSet()).first;
        }
        auto& set = cellsIt->second;
        auto it = std::find_if(set.begin(), set.end(), [&] (const auto& pair) {
            return pair.first == cell;
        });
        if (it != set.end()) {
            return false;
        }
        set.emplace_back(cell, peerId);
        return true;
    }

    void RemoveFromAddressToCellMap(const TNodeDescriptor& descriptor, TCellBase* cell)
    {
        const auto& address = descriptor.GetDefaultAddress();
        auto cellsIt = AddressToCell_.find(address);
        YT_VERIFY(cellsIt != AddressToCell_.end());
        auto& set = cellsIt->second;
        auto it = std::find_if(set.begin(), set.end(), [&] (const auto& pair) {
            return pair.first == cell;
        });
        YT_VERIFY(it != set.end());
        set.erase(it);
        if (set.empty()) {
            AddressToCell_.erase(cellsIt);
        }
    }

    void HydraAssignPeers(TReqAssignPeers* request)
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        auto cellId = FromProto<TTamedCellId>(request->cell_id());
        auto* cell = FindCell(cellId);
        if (!IsObjectAlive(cell)) {
            YT_TLOG_WARNING("Attempted to assigning peer on non-existing cell")
                .With("CellId", cellId);
            return;
        }

        const auto& multicellManager = Bootstrap_->GetMulticellManager();
        const auto* mutationContext = GetCurrentMutationContext();
        auto mutationTimestamp = mutationContext->GetTimestamp();

        std::vector<int> assignedPeers;
        THashSet<int> assignedPeersSet;
        for (const auto& peerInfo : request->peer_infos()) {
            auto peerId = peerInfo.peer_id();
            auto descriptor = FromProto<TNodeDescriptor>(peerInfo.node_descriptor());

            if (!cell->IsValidPeer(peerId)) {
                YT_TLOG_WARNING("Attempted to assigning invalid peer")
                    .With("CellId", cellId)
                    .With("PeerId", peerId)
                    .With("PeerCount", std::ssize(cell->Peers()));
                continue;
            }
            if (descriptor.IsNull() ||
                !Bootstrap_->GetNodeTracker()->FindNodeByAddress(descriptor.GetDefaultAddress()))
            {
                YT_TLOG_WARNING("Attempted to assign peer on non-existing node")
                    .With("CellId", cellId)
                    .With("PeerId", peerId)
                    .With("Address", descriptor.GetDefaultAddress());
                continue;
            }
            if (assignedPeersSet.contains(peerId)) {
                YT_TLOG_WARNING("Peer is assigned multiple times")
                    .With("CellId", cellId)
                    .With("PeerId", peerId)
                    .With("PeerCount", std::ssize(cell->Peers()));
                continue;
            }

            auto& peer = cell->Peers()[peerId];
            if (!peer.Descriptor.IsNull()) {
                YT_TLOG_WARNING("Peer is already assigned to node")
                    .With("CellId", cellId)
                    .With("PeerId", peerId)
                    .With("CurrentAddress", peer.Descriptor.GetDefaultAddress())
                    .With("AssignedAddress", descriptor.GetDefaultAddress());
                continue;
            }

            if (!AddToAddressToCellMap(descriptor, cell, peerId)) {
                YT_TLOG_WARNING("Cell already has peer on node")
                    .With("CellId", cellId)
                    .With("PeerId", peerId)
                    .With("Address", descriptor.GetDefaultAddress());
                continue;
            }
            assignedPeersSet.insert(peerId);

            if (!cell->GetPrerequisiteTransaction(peerId)) {
                assignedPeers.push_back(peerId);
            }

            cell->AssignPeer(descriptor, peerId);
            cell->UpdatePeerSeenTime(peerId, mutationTimestamp);

            YT_TLOG_DEBUG("Cell peer assigned")
                .With("CellId", cellId)
                .With("PeerId", peerId)
                .With("Address", descriptor.GetDefaultAddress());
        }

        if (multicellManager->IsPrimaryMaster()) {
            RestartPrerequisiteTransactions(cell, assignedPeers);
            multicellManager->PostToSecondaryMasters(*request);
        }

        ReconfigureCell(cell);
    }

    void HydraRevokePeers(TReqRevokePeers* request)
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        auto cellId = FromProto<TTamedCellId>(request->cell_id());
        auto* cell = FindCell(cellId);
        if (!IsObjectAlive(cell)) {
            YT_TLOG_WARNING("Attempted to revoking peer of non-existing cell")
                .With("CellId", cellId);
            return;
        }

        THashSet<int> revokedPeersSet;
        std::vector<int> revokedPeers;
        for (auto peerId : request->peer_ids()) {
            if (!cell->IsValidPeer(peerId)) {
                YT_TLOG_WARNING("Attempted to revoking invalid peer")
                    .With("CellId", cellId)
                    .With("PeerId", peerId)
                    .With("PeerCount", std::ssize(cell->Peers()));
                continue;
            }
            if (revokedPeersSet.contains(peerId)) {
                YT_TLOG_WARNING("Peer is revoked multiple times")
                    .With("CellId", cellId)
                    .With("PeerId", peerId)
                    .With("PeerCount", std::ssize(cell->Peers()));
                continue;
            }
            revokedPeersSet.insert(peerId);
            revokedPeers.push_back(peerId);
        }

        auto revokeReason = FromProto<TError>(request->reason());
        for (auto peerId : revokedPeers) {
            DoRevokePeer(cell, peerId, revokeReason);
        }

        const auto& multicellManager = Bootstrap_->GetMulticellManager();
        if (multicellManager->IsPrimaryMaster()) {
            AbortCellTransactions(cell, revokedPeers);
            multicellManager->PostToSecondaryMasters(*request);
        }

        ReconfigureCell(cell);
    }

    void HydraReassignPeers(TReqReassignPeers* request)
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        for (auto& revocation : *request->mutable_revocations()) {
            HydraRevokePeers(&revocation);
        }

        for (auto& assignment : *request->mutable_assignments()) {
            HydraAssignPeers(&assignment);
        }

        for (auto& peerCountUpdate : *request->mutable_peer_count_updates()) {
            HydraUpdatePeerCount(&peerCountUpdate);
        }

        for (auto& leadingPearUpdates : *request->mutable_leading_peer_updates()) {
            HydraSetLeadingPeer(&leadingPearUpdates);
        }

        CellPeersAssigned_.Fire();

        // NB: Send individual revoke and assign requests to secondary masters to support old tablet tracker.
    }

    void HydraSetLeadingPeer(TReqSetLeadingPeer* request)
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        auto cellId = FromProto<TTamedCellId>(request->cell_id());
        auto* cell = FindCell(cellId);
        if (!IsObjectAlive(cell)) {
            YT_TLOG_WARNING("Attempted to set leading peer of non-existing cell")
                .With("CellId", cellId);
            return;
        }
        if (cell->IsIndependent()) {
            YT_TLOG_WARNING("Attempted to set leading peer of independent cell")
                .With("CellId", cell->GetId());
            return;
        }
        auto peerId = request->peer_id();
        if (!cell->IsValidPeer(peerId)) {
            YT_TLOG_WARNING("Attempted to set invalid peer to lead")
                .With("CellId", cellId)
                .With("PeerId", peerId)
                .With("PeerCount", std::ssize(cell->Peers()));
            return;
        }

        const auto& oldLeader = cell->Peers()[cell->GetLeadingPeerId()];
        const auto& newLeader = cell->Peers()[peerId];

        cell->SetLeadingPeerId(peerId);

        const auto& descriptor = cell->Peers()[peerId].Descriptor;
        YT_TLOG_DEBUG("Cell leading peer updated")
            .With("CellId", cellId)
            .With("Address", descriptor.GetDefaultAddress())
            .With("PeerId", peerId);

        const auto& multicellManager = Bootstrap_->GetMulticellManager();
        if (multicellManager->IsPrimaryMaster()) {
            RestartAllPrerequisiteTransactions(cell);

            multicellManager->PostToSecondaryMasters(*request);
        }

        ReconfigureCell(cell);

        // Notify new leader as soon as possible via heartbeat request.
        if (multicellManager->IsPrimaryMaster() && IsLeader()) {
            if (oldLeader.Node) {
                Bootstrap_->GetNodeTracker()->RequestCellarHeartbeat(oldLeader.Node->GetId());
            }
            if (newLeader.Node) {
                Bootstrap_->GetNodeTracker()->RequestCellarHeartbeat(newLeader.Node->GetId());
            }
        }
    }

    void OnLeaderActive() override
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        TMasterAutomatonPart::OnLeaderActive();

        const auto& multicellManager = Bootstrap_->GetMulticellManager();
        if (multicellManager->IsPrimaryMaster()) {
            CellTracker_->Start();
            CellHydraPersistenceSynchronizer_->Start();
        }

        CellStatusIncrementalGossipExecutor_ = New<TPeriodicExecutor>(
            Bootstrap_->GetHydraFacade()->GetEpochAutomatonInvoker(NCellMaster::EAutomatonThreadQueue::TabletGossip),
            BIND(&TTamedCellManager::OnCellStatusGossip, MakeWeak(this), /*incremental*/ true));
        CellStatusIncrementalGossipExecutor_->Start();
        CellStatusFullGossipExecutor_ = New<TPeriodicExecutor>(
            Bootstrap_->GetHydraFacade()->GetEpochAutomatonInvoker(NCellMaster::EAutomatonThreadQueue::TabletGossip),
            BIND(&TTamedCellManager::OnCellStatusGossip, MakeWeak(this), /*incremental*/ false));
        CellStatusFullGossipExecutor_->Start();
    }

    void OnStopLeading() override
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        TMasterAutomatonPart::OnStopLeading();

        CellTracker_->Stop();
        CellHydraPersistenceSynchronizer_->Stop();

        if (CellStatusIncrementalGossipExecutor_) {
            YT_UNUSED_FUTURE(CellStatusIncrementalGossipExecutor_->Stop());
            CellStatusIncrementalGossipExecutor_.Reset();
        }
        if (CellStatusFullGossipExecutor_) {
            YT_UNUSED_FUTURE(CellStatusFullGossipExecutor_->Stop());
            CellStatusFullGossipExecutor_.Reset();
        }
    }

    void ReconfigureCell(TCellBase* cell)
    {
        cell->SetConfigVersion(cell->GetConfigVersion() + 1);

        YT_TLOG_DEBUG("Cell reconfigured")
            .With("CellId", cell->GetId())
            .With("Version", cell->GetConfigVersion());

        CellReconfigured_.Fire(cell);
    }

    void ReconfigureCellBundle(TCellBundle* cellBundle)
    {
        cellBundle->SetConfigVersion(cellBundle->GetConfigVersion() + 1);

        YT_TLOG_DEBUG("Cell bundle reconfigured")
            .With("CellBundleId", cellBundle->GetId())
            .With("ConfigVersion", cellBundle->GetConfigVersion());
    }

    bool CheckHasHealthyCells(TCellBundle* bundle)
    {
        for (auto [cellId, cell] : CellMap_) {
            if (!IsCellActive(cell)) {
                continue;
            }
            if (cell->CellBundle() == bundle && cell->IsHealthy()) {
                return true;
            }
        }

        return false;
    }

    void ValidateHasHealthyCells(TCellBundle* bundle)
    {
        if (!CheckHasHealthyCells(bundle)) {
            THROW_ERROR_EXCEPTION("No healthy cells in bundle %Qv",
                bundle->GetName());
        }
    }

    bool IsCellActive(TCellBase* cell)
    {
        return IsObjectAlive(cell) && !cell->IsDecommissionStarted();
    }

    void RestartPrerequisiteTransactions(TCellBase* cell, const std::vector<int>& peerIds)
    {
        const auto& multicellManager = Bootstrap_->GetMulticellManager();
        YT_VERIFY(multicellManager->IsPrimaryMaster());

        AbortCellTransactions(cell, peerIds);

        bool independent = cell->IsIndependent();
        for (auto peerId : peerIds) {
            if (independent || peerId == cell->GetLeadingPeerId()) {
                StartPrerequisiteTransaction(cell, independent ? std::make_optional(peerId) : std::nullopt);
            }
        }
    }

    void AbortCellTransactions(TCellBase* cell, const std::vector<int>& peerIds)
    {
        bool independent = cell->IsIndependent();
        for (auto peerId : peerIds) {
            if (independent || peerId == cell->GetLeadingPeerId()) {
                AbortPrerequisiteTransaction(cell, independent ? std::make_optional(peerId) : std::nullopt);
            }
        }
    }

    void RestartAllPrerequisiteTransactions(TCellBase* cell)
    {
        const auto& multicellManager = Bootstrap_->GetMulticellManager();
        YT_VERIFY(multicellManager->IsPrimaryMaster());

        AbortAllCellTransactions(cell);

        bool independent = cell->IsIndependent();
        if (independent) {
            for (int peerId = 0; peerId < std::ssize(cell->Peers()); ++peerId) {
                if (!cell->IsAlienPeer(peerId)) {
                    StartPrerequisiteTransaction(cell, peerId);
                }
            }
        } else {
            StartPrerequisiteTransaction(cell, std::nullopt);
        }
    }

    void AbortAllCellTransactions(TCellBase* cell)
    {
        bool independent = cell->IsIndependent();
        if (independent) {
            for (int peerId = 0; peerId < std::ssize(cell->Peers()); ++peerId) {
                if (!cell->IsAlienPeer(peerId)) {
                    AbortPrerequisiteTransaction(cell, peerId);
                }
            }
        } else {
            AbortPrerequisiteTransaction(cell, std::nullopt);
        }
    }

    void StartPrerequisiteTransaction(TCellBase* cell, std::optional<int> peerId)
    {
        const auto& multicellManager = Bootstrap_->GetMulticellManager();
        YT_VERIFY(multicellManager->IsPrimaryMaster());

        const auto& secondaryCellTags = multicellManager->GetRegisteredMasterCellTags();

        auto title = peerId
            ? Format("Prerequisite for cell %v, peer %v", cell->GetId(), peerId)
            : Format("Prerequisite for cell %v", cell->GetId());

        const auto& transactionManager = Bootstrap_->GetTransactionManager();
        auto* transaction = transactionManager->StartNonMirroredCypressTransaction(
            secondaryCellTags,
            title);

        YT_VERIFY(!cell->GetPrerequisiteTransaction(peerId));
        EmplaceOrCrash(TransactionToCellMap_, transaction, std::pair(cell, peerId));
        cell->SetPrerequisiteTransaction(peerId, transaction);

        TReqStartPrerequisiteTransaction request;
        ToProto(request.mutable_cell_id(), cell->GetId());
        ToProto(request.mutable_transaction_id(), transaction->GetId());
        if (peerId) {
            request.set_peer_id(*peerId);
        }
        multicellManager->PostToSecondaryMasters(request);

        YT_TLOG_DEBUG("Cell prerequisite transaction started")
            .With("CellId", cell->GetId())
            .With("PeerId", peerId)
            .With("TransactionId", transaction->GetId());
    }

    void HydraStartPrerequisiteTransaction(TReqStartPrerequisiteTransaction* request)
    {
        YT_VERIFY(Bootstrap_->IsSecondaryMaster());

        auto cellId = FromProto<TTamedCellId>(request->cell_id());
        auto transactionId = FromProto<TTransactionId>(request->transaction_id());
        auto peerId = request->has_peer_id() ? std::make_optional(request->peer_id()) : std::nullopt;

        auto* cell = FindCell(cellId);
        if (!IsObjectAlive(cell)) {
            return;
        }

        const auto& transactionManager = Bootstrap_->GetTransactionManager();
        auto transaction = transactionManager->FindTransaction(transactionId);

        if (!IsObjectAlive(transaction)) {
            YT_TLOG_INFO("Prerequisite transaction is not found on secondary master")
                .With("CellId", cellId)
                .With("PeerId", peerId)
                .With("TransactionId", transactionId);
            return;
        }

        EmplaceOrCrash(TransactionToCellMap_, transaction, std::pair(cell, peerId));
        cell->SetPrerequisiteTransaction(peerId, transaction);

        YT_TLOG_DEBUG("Cell prerequisite transaction attached")
            .With("CellId", cell->GetId())
            .With("PeerId", peerId)
            .With("TransactionId", transaction->GetId());
    }

    void AbortPrerequisiteTransaction(TCellBase* cell, std::optional<int> peerId)
    {
        const auto& multicellManager = Bootstrap_->GetMulticellManager();
        YT_VERIFY(multicellManager->IsPrimaryMaster());

        auto* transaction = cell->GetPrerequisiteTransaction(peerId);

        YT_TLOG_DEBUG("Aborting cell prerequisite transaction")
            .With("CellId", cell->GetId())
            .With("PeerId", peerId)
            .With("TransactionId", GetObjectId(transaction));

        if (!transaction) {
            return;
        }

        // Suppress calling OnTransactionFinished.
        EraseOrCrash(TransactionToCellMap_, transaction);

        cell->SetPrerequisiteTransaction(peerId, nullptr);

        // Suppress calling OnTransactionFinished on secondary masters.
        TReqAbortPrerequisiteTransaction request;
        ToProto(request.mutable_cell_id(), cell->GetId());
        ToProto(request.mutable_transaction_id(), transaction->GetId());
        if (peerId) {
            request.set_peer_id(*peerId);
        }
        multicellManager->PostToMasters(
            request,
            transaction->ReplicatedToCellTags());

        // NB: Make a copy, transaction will die soon.
        auto transactionId = transaction->GetId();

        TTransactionAbortOptions options{
            .Force = true
        };
        const auto& transactionManager = Bootstrap_->GetTransactionManager();
        transactionManager->AbortMasterTransaction(transaction, options);

        YT_TLOG_DEBUG("Cell prerequisite transaction aborted")
            .With("CellId", cell->GetId())
            .With("PeerId", peerId)
            .With("TransactionId", transactionId);
    }

    void HydraAbortPrerequisiteTransaction(TReqAbortPrerequisiteTransaction* request)
    {
        YT_VERIFY(Bootstrap_->IsSecondaryMaster());

        auto cellId = FromProto<TTamedCellId>(request->cell_id());
        auto transactionId = FromProto<TTransactionId>(request->transaction_id());

        const auto& transactionManager = Bootstrap_->GetTransactionManager();
        auto* transaction = transactionManager->FindTransaction(transactionId);

        if (!IsObjectAlive(transaction)) {
            auto peerId = request->has_peer_id()
                ? std::make_optional(request->peer_id())
                : std::nullopt;
            YT_TLOG_ALERT("Cell prerequisite transaction not found at secondary master")
                .With("CellId", cellId)
                .With("PeerId", peerId)
                .With("TransactionId", transactionId);
            return;
        }

        auto it = TransactionToCellMap_.find(transaction);
        if (it == TransactionToCellMap_.end()) {
            return;
        }

        auto [cell, peerId] = it->second;
        TransactionToCellMap_.erase(it);
        cell->SetPrerequisiteTransaction(peerId, nullptr);

        YT_TLOG_DEBUG("Cell prerequisite transaction aborted")
            .With("CellId", cellId)
            .With("PeerId", peerId)
            .With("TransactionId", transactionId);
    }

    void OnTransactionFinished(TTransaction* transaction)
    {
        auto it = TransactionToCellMap_.find(transaction);
        if (it == TransactionToCellMap_.end()) {
            return;
        }

        auto [cell, peerId] = it->second;
        TransactionToCellMap_.erase(it);

        auto revocationReason = TError("Cell prerequisite transaction %v finished",
            transaction->GetId());

        cell->SetPrerequisiteTransaction(peerId, nullptr);

        YT_TLOG_DEBUG("Cell prerequisite transaction finished")
            .With("CellId", cell->GetId())
            .With("PeerId", peerId)
            .With("TransactionId", transaction->GetId());

        if (peerId) {
            DoRevokePeer(cell, *peerId, revocationReason);
        } else {
            for (int peerId = 0; peerId < std::ssize(cell->Peers()); ++peerId) {
                if (!cell->IsAlienPeer(peerId)) {
                    DoRevokePeer(cell, peerId, revocationReason);
                }
            }
        }
    }

    void DoRevokePeer(TCellBase* cell, int peerId, const TError& reason)
    {
        const auto& peer = cell->Peers()[peerId];
        const auto& descriptor = peer.Descriptor;
        if (descriptor.IsNull()) {
            YT_TLOG_WARNING("Peer is not assigned to node")
                .With("CellId", cell->GetId())
                .With("PeerId", peerId);
            return;
        }

        YT_TLOG_DEBUG("Cell peer revoked")
            .With("CellId", cell->GetId())
            .With("Address", descriptor.GetDefaultAddress())
            .With("PeerId", peerId)
            .With(reason);

        if (peer.Node) {
            peer.Node->DetachCell(cell);
        }

        RemoveFromAddressToCellMap(descriptor, cell);

        cell->RevokePeer(peerId, reason);
    }

    void OnReplicateKeysToSecondaryMaster(TCellTag cellTag)
    {
        const auto& chaosManager = Bootstrap_->GetChaosManager();
        chaosManager->ReplicateAlienClusterRegistryToSecondaryMaster(cellTag);

        const auto& objectManager = Bootstrap_->GetObjectManager();

        auto cellBundles = GetValuesSortedByKey(CellBundleMap_);
        for (auto* cellBundle : cellBundles) {
            objectManager->ReplicateObjectCreationToSecondaryMaster(cellBundle, cellTag);
        }

        auto areas = GetValuesSortedByKey(AreaMap_);
        for (auto* area : areas) {
            if (area->GetId() == ReplaceTypeInId(area->GetCellBundle()->GetId(), EObjectType::Area)) {
                continue;
            }
            objectManager->ReplicateObjectCreationToSecondaryMaster(area, cellTag);
        }

        auto cells = GetValuesSortedByKey(CellMap_);
        for (auto* cell : cells) {
            objectManager->ReplicateObjectCreationToSecondaryMaster(cell, cellTag);
        }

        // Replicating running cell info to new secondary master cells is hard,
        // let's just abort all prerequisites instead.
        std::vector<TTransactionRawPtr> prerequisiteTransactions;
        for (const auto& [transaction, _] : TransactionToCellMap_) {
            prerequisiteTransactions.push_back(transaction);
        }

        const auto& transactionManager = Bootstrap_->GetTransactionManager();
        for (auto transaction : prerequisiteTransactions) {
            transactionManager->AbortMasterTransaction(transaction, {});
        }

        YT_VERIFY(TransactionToCellMap_.empty());
    }

    void OnReplicateValuesToSecondaryMaster(TCellTag cellTag)
    {
        const auto& objectManager = Bootstrap_->GetObjectManager();

        auto cellBundles = GetValuesSortedByKey(CellBundleMap_);
        for (auto* cellBundle : cellBundles) {
            objectManager->ReplicateObjectAttributesToSecondaryMaster(cellBundle, cellTag);
        }

        auto areas = GetValuesSortedByKey(AreaMap_);
        for (auto* area : areas) {
            objectManager->ReplicateObjectAttributesToSecondaryMaster(area, cellTag);
        }

        auto cells = GetValuesSortedByKey(CellMap_);
        for (auto* cell : cells) {
            objectManager->ReplicateObjectAttributesToSecondaryMaster(cell, cellTag);
            ReplicateCellPropertiesToSecondaryMaster(cell, cellTag);
        }
    }

    void ReplicateCellPropertiesToSecondaryMaster(TCellBase* cell, TCellTag cellTag)
    {
        const auto& multicellManager = Bootstrap_->GetMulticellManager();

        YT_VERIFY(TransactionToCellMap_.empty());

        if (cell->IsDecommissionStarted()) {
            NTabletServer::NProto::TReqDecommissionTabletCellOnMaster req;
            ToProto(req.mutable_cell_id(), cell->GetId());
            multicellManager->PostToMaster(req, cellTag);
        }

        if (auto peerCount = cell->PeerCount()) {
            TReqUpdatePeerCount req;
            ToProto(req.mutable_cell_id(), cell->GetId());
            req.set_peer_count(*peerCount);
            multicellManager->PostToMaster(req, cellTag);
        }

        if (int peerId = cell->GetLeadingPeerId(); peerId != 0) {
            TReqSetLeadingPeer req;
            ToProto(req.mutable_cell_id(), cell->GetId());
            req.set_peer_id(peerId);
            multicellManager->PostToMaster(req, cellTag);
        }

        // NB: This should go last since other requests may modify
        // config version.
        {
            NTabletServer::NProto::TReqSetTabletCellConfigVersion req;
            ToProto(req.mutable_cell_id(), cell->GetId());
            req.set_config_version(cell->GetConfigVersion());
            multicellManager->PostToMaster(req, cellTag);
        }
    }

    void HydraSetCellConfigVersion(NTabletServer::NProto::TReqSetTabletCellConfigVersion* request)
    {
        auto cellId = FromProto<TTamedCellId>(request->cell_id());
        auto* cell = FindCell(cellId);
        if (!IsObjectAlive(cell))
            return;
        cell->SetConfigVersion(request->config_version());
    }

    void HydraSetMaxHydraFileIds(NProto::TReqSetMaxHydraFileIds* request)
    {
        for (const auto& entry : request->entries()) {
            auto cellId = FromProto<TTamedCellId>(entry.cell_id());
            auto* cell = FindCell(cellId);
            if (!IsObjectAlive(cell)) {
                continue;
            }

            cell->SetMaxSnapshotId(entry.max_snapshot_id());
            cell->SetMaxChangelogId(entry.max_changelog_id());
        }
    }

    void OnProfiling()
    {
        if (!IsLeader()) {
            for (const auto& [id, cellBundle] : CellBundleMap_) {
                for (auto health : TEnumTraits<NTabletClient::ETabletCellHealth>::GetDomainValues()) {
                    cellBundle->ProfilingCounters().TabletCellCount[health].Update(0.0);
                }
            }

            return;
        }

        const auto& multicellManager = Bootstrap_->GetMulticellManager();
        if (!multicellManager->IsPrimaryMaster()) {
            for (const auto& [id, cellBundle] : CellBundleMap_) {
                for (auto health : TEnumTraits<ECellHealth>::GetDomainValues()) {
                    cellBundle->ProfilingCounters().TabletCellCount[health].Update(0.0);
                }
            }

            return;
        }

        for (const auto& [id, cellBundle] : CellBundleMap_) {
            THashMap<ECellHealth, i64> cellCountByHealth;
            for (auto health : TEnumTraits<ECellHealth>::GetDomainValues()) {
                cellCountByHealth[health] = 0;
            }

            for (const auto& cell : cellBundle->Cells()) {
                ++cellCountByHealth[cell->GetMulticellHealth()];
            }

            for (const auto& [health, count] : cellCountByHealth) {
                cellBundle->ProfilingCounters().TabletCellCount[health].Update(count);
            }
        }
    }

    TCellBundle* DoFindCellBundleByName(const std::string& name, ECellarType cellarType, bool throwOnInvalidId)
    {
        return Visit(ParseObjectNameOrId(name),
            [&] (TStringBuf bundleName) -> TCellBundle* {
                return GetOrDefault(NameToCellBundleMap_[cellarType], bundleName, nullptr);
            },
            [&] (TObjectId bundleId) -> TCellBundle* {
                EObjectType expectedType;
                switch (cellarType) {
                    case ECellarType::Tablet:
                        expectedType = EObjectType::TabletCellBundle;
                        break;
                    case ECellarType::Chaos:
                        expectedType = EObjectType::ChaosCellBundle;
                        break;
                }
                if (TypeFromId(bundleId) != expectedType) {
                    if (throwOnInvalidId) {
                        THROW_ERROR_EXCEPTION("Invalid %lv cell bundle id", cellarType)
                            .With("bundle_id", bundleId);
                    }
                    return nullptr;
                }
                return FindCellBundle(bundleId);
            },
            [&] (TError error) -> TCellBundle* {
                if (throwOnInvalidId) {
                    THROW_ERROR error;
                }
                return nullptr;
            });
    }

    static void ValidateCellBundleName(const std::string& name)
    {
        if (name.empty()) {
            THROW_ERROR_EXCEPTION("Cell bundle name cannot be empty");
        }

        CheckObjectName(name)
            .ThrowOnError();
    }

    static void ValidateAreaName(const std::string& name)
    {
        if (name.empty()) {
            THROW_ERROR_EXCEPTION("Area name cannot be empty");
        }
    }

    static int CountVotingPeers(const TCellBase* cell)
    {
        int votingPeers = 0;
        for (const auto& peer : cell->GetDescriptor().Peers) {
            if (peer.GetVoting()) {
                ++votingPeers;
            }
        }

        return votingPeers;
    }

    THashMap<TCellBundle*, int> ComputeCellBundleRefCounters()
    {
        THashMap<TCellBundle*, int> refCounters;

        // Cell bundles are referenced by their cells.
        for (auto [cellId, cell] : Cells()) {
            if (auto* cellBundle = cell->CellBundle().Get()) {
                YT_VERIFY(IsObjectAlive(cellBundle));
                ++refCounters[cellBundle];
            }
        }

        const auto& cypressManager = Bootstrap_->GetCypressManager();
        for (auto [nodeId, node] : cypressManager->Nodes()) {
            // Also, tablet cell bundles are referenced by trunk tablet owners in them...
            if (IsTabletOwnerType(node->GetType()) && node->IsTrunk()) {
                auto* tabletOwner = node->As<NTabletServer::TTabletOwnerBase>();
                if (auto* cellBundle = tabletOwner->GetTabletCellBundle().Get()) {
                    ++refCounters[cellBundle];
                }
            }

            // ... and chaos cell bundles are referenced by trunk replicated chaos tables in them.
            if (node->GetType() == EObjectType::ChaosReplicatedTable && node->IsTrunk()) {
                auto* table = node->As<TChaosReplicatedTableNode>();
                if (auto* cellBundle = table->GetChaosCellBundle().Get()) {
                    ++refCounters[cellBundle];
                }
            }

            // Finally, cell bundles are referenced by corresponding inherited attributes.
            if (auto* compositeNode = dynamic_cast<TCompositeCypressNode*>(node)) {
                if (const auto* attributes = compositeNode->FindAttributes()) {
                    if (auto tabletCellBundle = attributes->TabletCellBundle.ToOptional()) {
                        ++refCounters[*tabletCellBundle];
                    }
                    if (auto chaosCellBundle = attributes->ChaosCellBundle.ToOptional()) {
                        ++refCounters[*chaosCellBundle];
                    }
                }
            }
        }

        const auto& portalManager = Bootstrap_->GetPortalManager();
        for (auto [exitId, exit] : portalManager->GetExitNodes()) {
            if (const auto& attributes = exit->EffectiveInheritableAttributes()) {
                if (auto tabletCellBundle = attributes->TabletCellBundle.ToOptional()) {
                    ++refCounters[*tabletCellBundle];
                }
                if (auto chaosCellBundle = attributes->ChaosCellBundle.ToOptional()) {
                    ++refCounters[*chaosCellBundle];
                }
            }
        }

        const auto& graftingManager = Bootstrap_->GetGraftingManager();
        for (auto [scionId, scion] : graftingManager->ScionNodes()) {
            if (const auto& attributes = scion->EffectiveInheritableAttributes()) {
                if (auto tabletCellBundle = attributes->TabletCellBundle.ToOptional()) {
                    ++refCounters[*tabletCellBundle];
                }
                if (auto chaosCellBundle = attributes->ChaosCellBundle.ToOptional()) {
                    ++refCounters[*chaosCellBundle];
                }
            }
        }

        return refCounters;
    }
};

DEFINE_ENTITY_MAP_ACCESSORS(TTamedCellManager, CellBundle, TCellBundle, CellBundleMap_);
DEFINE_ENTITY_MAP_ACCESSORS(TTamedCellManager, Cell, TCellBase, CellMap_);
DEFINE_ENTITY_MAP_ACCESSORS(TTamedCellManager, Area, TArea, AreaMap_);

////////////////////////////////////////////////////////////////////////////////

ITamedCellManagerPtr CreateTamedCellManager(NCellMaster::TBootstrap* bootstrap)
{
    return New<TTamedCellManager>(bootstrap);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NCellServer
