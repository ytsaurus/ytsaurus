#include "hunk_tablet_manager.h"

#include "automaton.h"
#include "bootstrap.h"
#include "hunk_store.h"
#include "hunk_tablet_scanner.h"
#include "tablet.h"
#include "tablet_slot.h"
#include "transaction.h"
#include "transaction_manager.h"
#include "serialize.h"

#include <yt/yt/server/lib/hive/avenue_directory.h>
#include <yt/yt/server/lib/hive/helpers.h>
#include <yt/yt/server/lib/hive/persistent_mailbox_state_cookie.h>

#include <yt/yt/server/lib/transaction_supervisor/transaction_manager.h>

#include <yt/yt/server/lib/tablet_node/proto/tablet_manager.pb.h>

#include <yt/yt/server/lib/tablet_server/proto/tablet_manager.pb.h>

#include <yt/yt/ytlib/chunk_client/session_id.h>

#include <yt/yt/ytlib/journal_client/config.h>
#include <yt/yt/ytlib/journal_client/journal_hunk_chunk_writer.h>

#include <yt/yt/ytlib/tablet_client/proto/tablet_service.pb.h>

#include <yt/yt/core/concurrency/periodic_executor.h>

#include <yt/yt/core/ytree/fluent.h>
#include <yt/yt/core/ytree/virtual.h>

namespace NYT::NTabletNode {

using namespace NChunkClient;
using namespace NConcurrency;
using namespace NHiveServer;
using namespace NHydra;
using namespace NJournalClient;
using namespace NObjectClient;
using namespace NTabletNode::NProto;
using namespace NTabletServer::NProto;
using namespace NTransactionSupervisor;
using namespace NYTree;
using namespace NYson;

////////////////////////////////////////////////////////////////////////////////

class THunkTabletManager
    : public IHunkTabletManager
    , public IHunkTabletHost
    , public TTabletAutomatonPart
{
public:
    THunkTabletManager(
        IBootstrap* bootstrap,
        ITabletSlotPtr slot)
        : TTabletAutomatonPart(
            slot->GetCellId(),
            slot->GetSimpleHydraManager(),
            slot->GetAutomaton(),
            slot->GetAutomatonInvoker(),
            slot->GetMutationForwarder())
        , Bootstrap_(bootstrap)
        , Slot_(std::move(slot))
        , TabletMap_(TEntityMapTraits(this))
        , OrchidService_(TOrchidService::Create(MakeWeak(this), Slot_->GetGuardedAutomatonInvoker()))
    {
        YT_ASSERT_INVOKER_THREAD_AFFINITY(Slot_->GetAutomatonInvoker(), AutomatonThread);

        RegisterLoader(
            "HunkTabletManager.Keys",
            BIND_NO_PROPAGATE(&THunkTabletManager::LoadKeys, Unretained(this)));
        RegisterLoader(
            "HunkTabletManager.Values",
            BIND_NO_PROPAGATE(&THunkTabletManager::LoadValues, Unretained(this)));

        RegisterSaver(
            ESyncSerializationPriority::Keys,
            "HunkTabletManager.Keys",
            BIND_NO_PROPAGATE(&THunkTabletManager::SaveKeys, Unretained(this)));
        RegisterSaver(
            ESyncSerializationPriority::Values,
            "HunkTabletManager.Values",
            BIND_NO_PROPAGATE(&THunkTabletManager::SaveValues, Unretained(this)));

        RegisterMethod(BIND_NO_PROPAGATE(&THunkTabletManager::HydraMountHunkTablet, Unretained(this)));
        RegisterMethod(BIND_NO_PROPAGATE(&THunkTabletManager::HydraUnmountHunkTablet, Unretained(this)));
    }

    void Initialize() override
    {
        const auto& transactionManager = Slot_->GetTransactionManager();
        transactionManager->RegisterTransactionActionHandlers<TReqUpdateHunkTabletStores>({{
            .Prepare = BIND_NO_PROPAGATE(&THunkTabletManager::HydraPrepareUpdateHunkTabletStores, Unretained(this)),
            .Commit = BIND_NO_PROPAGATE(&THunkTabletManager::HydraCommitUpdateHunkTabletStores, Unretained(this)),
            .Abort = BIND_NO_PROPAGATE(&THunkTabletManager::HydraAbortUpdateHunkTabletStores, Unretained(this)),
        }});

        transactionManager->RegisterTransactionActionHandlers<NTabletClient::NProto::TReqToggleHunkTabletStoreLock>({{
            .Prepare = BIND_NO_PROPAGATE(&THunkTabletManager::HydraPrepareToggleHunkTabletStoreLock, Unretained(this)),
            .Commit = BIND_NO_PROPAGATE(&THunkTabletManager::HydraCommitToggleHunkTabletStoreLock, Unretained(this)),
            .Abort = BIND_NO_PROPAGATE(&THunkTabletManager::HydraAbortToggleHunkTabletStoreLock, Unretained(this)),
        }});
    }

    DECLARE_ENTITY_MAP_ACCESSORS_OVERRIDE(Tablet, THunkTablet);

    THunkTablet* GetTabletOrThrow(TTabletId tabletId) override
    {
        if (auto* tablet = FindTablet(tabletId)) {
            return tablet;
        } else {
            THROW_ERROR_EXCEPTION(
                NTabletClient::EErrorCode::NoSuchTablet,
                "No such tablet %v",
                tabletId)
                .With("tablet_id", tabletId);
        }
    }

    IYPathServicePtr GetOrchidService() override
    {
        return OrchidService_;
    }

private:
    DECLARE_THREAD_AFFINITY_SLOT(AutomatonThread);

    IBootstrap* const Bootstrap_;
    const ITabletSlotPtr Slot_;

    IHunkTabletScannerPtr HunkTabletScanner_;
    TPeriodicExecutorPtr ScannerExecutor_;

    class TEntityMapTraits
    {
    public:
        explicit TEntityMapTraits(IHunkTabletHost* host)
            : Host_(host)
        { }

        std::unique_ptr<THunkTablet> Create(TTabletId id) const
        {
            return std::make_unique<THunkTablet>(Host_, id, /*hunkStoragePath*/ TYPath{});
        }

    private:
        IHunkTabletHost* const Host_;
    };

    TEntityMap<THunkTablet, TEntityMapTraits> TabletMap_;

    THashMap<std::pair<TTabletId, NHydra::TRevision>, std::unique_ptr<THunkTablet>> UnmountedTabletMap_;

    class TOrchidService
        : public TVirtualMapBase
    {
    public:
        static IYPathServicePtr Create(TWeakPtr<THunkTabletManager> impl, IInvokerPtr invoker)
        {
            return New<TOrchidService>(std::move(impl))
                ->Via(invoker);
        }

        std::vector<std::string> GetKeys(i64 limit) const override
        {
            std::vector<std::string> keys;
            if (auto owner = Owner_.Lock()) {
                for (const auto& tablet : owner->Tablets()) {
                    if (std::ssize(keys) >= limit) {
                        break;
                    }
                    keys.push_back(ToString(tablet.first));
                }
            }
            return keys;
        }

        i64 GetSize() const override
        {
            if (auto owner = Owner_.Lock()) {
                return owner->Tablets().size();
            }
            return 0;
        }

        IYPathServicePtr FindItemService(const std::string& key) const override
        {
            if (auto owner = Owner_.Lock()) {
                if (auto tablet = owner->FindTablet(TTabletId::FromString(key))) {
                    auto producer = BIND(&THunkTablet::BuildOrchidYson, tablet);
                    return ConvertToNode(producer);
                }
            }
            return nullptr;
        }

    private:
        const TWeakPtr<THunkTabletManager> Owner_;

        explicit TOrchidService(TWeakPtr<THunkTabletManager> impl)
            : Owner_(std::move(impl))
        { }

        DECLARE_NEW_FRIEND()
    };

    const IYPathServicePtr OrchidService_;

    void OnLeaderActive() override
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        TTabletAutomatonPart::OnLeaderActive();

        // NB: Postpone hunk chunk removal for better resilience.
        auto now = TInstant::Now();
        for (auto [tabletId, tablet] : TabletMap_) {
            for (const auto& store : tablet->PassiveStores()) {
                store->SetLastWriteTime(now);
            }
        }

        HunkTabletScanner_ = CreateHunkTabletScanner(Bootstrap_, Slot_);
        ScannerExecutor_ = New<TPeriodicExecutor>(
            EpochAutomatonInvoker_,
            BIND(&THunkTabletManager::ScanAllTablets, MakeWeak(this)),
            TDuration::MilliSeconds(100));
        ScannerExecutor_->Start();
    }

    void OnStopLeading() override
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        TTabletAutomatonPart::OnStopLeading();

        HunkTabletScanner_.Reset();

        if (ScannerExecutor_) {
            YT_UNUSED_FUTURE(ScannerExecutor_->Stop());
            ScannerExecutor_.Reset();
        }

        for (auto [tabletId, tablet] : TabletMap_) {
            tablet->OnStopLeading();
        }
    }

    void LoadKeys(TLoadContext& context)
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        TabletMap_.LoadKeys(context);
    }

    void LoadValues(TLoadContext& context)
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        TabletMap_.LoadValues(context);
    }

    void SaveKeys(TSaveContext& context) const
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        TabletMap_.SaveKeys(context);
    }

    void SaveValues(TSaveContext& context) const
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        TabletMap_.SaveValues(context);
    }

    void OnAfterSnapshotLoaded() noexcept override
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        TTabletAutomatonPart::OnAfterSnapshotLoaded();

        const auto& avenueDirectory = Slot_->GetAvenueDirectory();
        for (auto [tabletId, tablet] : TabletMap_) {
            tablet->OnAfterSnapshotLoaded();

            if (auto masterEndpointId = tablet->GetMasterAvenueEndpointId()) {
                auto masterCellId = Bootstrap_->GetCellId(CellTagFromId(tablet->GetId()));
                avenueDirectory->UpdateEndpoint(masterEndpointId, masterCellId);
            }
        }
    }

    void Clear() override
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        TTabletAutomatonPart::Clear();

        TabletMap_.Clear();

        UnmountedTabletMap_.clear();
    }

    void HydraMountHunkTablet(NProto::TReqMountHunkTablet* request)
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);
        YT_VERIFY(HasHydraContext());

        auto tabletId = FromProto<TTabletId>(request->tablet_id());
        auto mountRevision = FromProto<NHydra::TRevision>(request->mount_revision());
        auto masterAvenueEndpointId = FromProto<TAvenueEndpointId>(request->master_avenue_endpoint_id());
        auto hunkStoragePath = request->path();

        auto tabletHolder = std::make_unique<THunkTablet>(this, tabletId, hunkStoragePath);
        auto* tablet = TabletMap_.Insert(tabletId, std::move(tabletHolder));

        tablet->SetState(ETabletState::Mounted);
        tablet->SetMountRevision(mountRevision);

        auto settings = DeserializeHunkStorageSettings(*request, tabletId);
        tablet->Reconfigure(settings);
        tablet->ConfigureProfiler();

        for (const auto& protoStoreId : request->store_ids()) {
            auto storeId = FromProto<TStoreId>(protoStoreId);
            auto store = New<THunkStore>(storeId, tablet);
            store->SetState(EHunkStoreState::Passive);
            tablet->AddStore(std::move(store));
        }

        if (masterAvenueEndpointId) {
            tablet->SetMasterAvenueEndpointId(masterAvenueEndpointId);
            Slot_->RegisterMasterAvenue(tablet->GetId(), masterAvenueEndpointId, /*cookie*/ {});
        }

        ScheduleScanTablet(tablet->GetId());

        YT_TLOG_DEBUG("Hunk tablet mounted")
            .With("TabletId", tabletId)
            .WithFormat("MountRevision", "%x", mountRevision)
            .With("MasterAvenueEndpointId", masterAvenueEndpointId);

        {
            TRspMountHunkTablet response;
            ToProto(response.mutable_tablet_id(), tabletId);

            response.set_mount_revision(ToProto(tablet->GetMountRevision()));

            Slot_->PostMasterMessage(tabletId, response);
        }
    }

    void HydraUnmountHunkTablet(NProto::TReqUnmountHunkTablet* request)
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);
        YT_VERIFY(HasHydraContext());

        auto tabletId = FromProto<TTabletId>(request->tablet_id());
        auto force = request->force();

        auto* tablet = FindTablet(tabletId);
        if (!tablet) {
            return;
        }

        YT_TLOG_DEBUG("Unmounting hunk tablet")
            .With("TabletId", tabletId)
            .With("Force", force);

        tablet->OnUnmount();

        if (force) {
            DoUnmountTablet(tablet, /*force*/ true);
        } else {
            tablet->SetState(ETabletState::UnmountPending);
            MaybeUnmountTablet(tablet);
        }

        ScheduleScanTablet(tabletId);
    }

    void HydraPrepareUpdateHunkTabletStores(
        TTransaction* transaction,
        TReqUpdateHunkTabletStores* request,
        const TTransactionPrepareOptions& options)
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);
        YT_VERIFY(HasHydraContext());
        YT_VERIFY(options.Persistent);

        auto tabletId = FromProto<TTabletId>(request->tablet_id());
        auto* tablet = GetTabletOrThrow(tabletId);

        auto mountRevision = FromProto<NHydra::TRevision>(request->mount_revision());
        tablet->ValidateMountRevision(mountRevision);

        auto transactionId = transaction->GetId();

        for (const auto& storeToRemove : request->stores_to_remove()) {
            auto storeId = FromProto<TStoreId>(storeToRemove.store_id());
            auto store = tablet->GetStoreOrThrow(storeId);

            if (!store->GetMarkedSealable()) {
                THROW_ERROR_EXCEPTION(
                    "Cannot remove store %v of tablet %v that was not marked as sealable",
                    storeId,
                    tabletId);
            }

            // COMPAT(akozhikhov).
            if (GetCurrentMutationEffectiveReign() >= ETabletReign::DoNotRemoveHunkChunkLockedByTablets &&
                store->GetLockingTabletCount() > 0)
            {
                THROW_ERROR_EXCEPTION(
                    "Cannot remove store %v of tablet %v since it is locked by tablets",
                    storeId,
                    tabletId);
            }

            if (!store->CanLockExclusively(transactionId)) {
                THROW_ERROR_EXCEPTION(
                    "Cannot exclusively lock store %v since it has already been locked by concurrent transaction %v",
                    storeId,
                    store->GetLockingTransactionId());
            }
        }

        for (const auto& storeToMarkSealable : request->stores_to_mark_sealable()) {
            auto storeId = FromProto<TStoreId>(storeToMarkSealable.store_id());
            auto store = tablet->GetStoreOrThrow(storeId);

            if (!store->CanLockExclusively(transactionId)) {
                THROW_ERROR_EXCEPTION(
                    "Cannot exclusively lock store %v since it has already been locked by concurrent transaction %v",
                    storeId,
                    store->GetLockingTransactionId());
            }
        }

        tablet->LockTransactionOrThrow(transactionId);

        for (const auto& storeToRemove : request->stores_to_remove()) {
            auto storeId = FromProto<TStoreId>(storeToRemove.store_id());
            auto store = tablet->GetStore(storeId);
            YT_VERIFY(store->TryLock(transactionId, EObjectLockMode::Exclusive).IsOK());

            // NB: Cannot throw here since store state is transient.
            YT_VERIFY(store->GetState() == EHunkStoreState::Passive);
        }

        for (const auto& storeToMarkSealable : request->stores_to_mark_sealable()) {
            auto storeId = FromProto<TStoreId>(storeToMarkSealable.store_id());
            auto store = tablet->GetStore(storeId);
            YT_VERIFY(store->TryLock(transactionId, EObjectLockMode::Exclusive).IsOK());
        }

        YT_TLOG_DEBUG("Hunk tablet store update transaction prepared")
            .With("TransactionId", transactionId);
    }

    void HydraCommitUpdateHunkTabletStores(
        TTransaction* transaction,
        TReqUpdateHunkTabletStores* request,
        const TTransactionCommitOptions& /*options*/)
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);
        YT_VERIFY(HasHydraContext());

        auto tabletId = FromProto<TTabletId>(request->tablet_id());
        auto* tablet = FindTablet(tabletId);
        // NB: Tablet may be missing if it was forcefully removed.
        if (!tablet) {
            return;
        }

        // Mount revision mismatch is possible in case of force unmount.
        auto mountRevision = FromProto<NHydra::TRevision>(request->mount_revision());
        if (tablet->GetMountRevision() != mountRevision) {
            return;
        }

        auto transactionId = transaction->GetId();
        if (!tablet->TryUnlockTransaction(transactionId)) {
            YT_TLOG_ALERT("Failed to unlock hunk tablet")
                .With("TransactionId", transactionId)
                .With("HunkTabletLockTransactionId", tablet->GetLockTransactionId());
        }

        for (const auto& storeToAdd : request->stores_to_add()) {
            auto sessionId = FromProto<TSessionId>(storeToAdd.session_id());
            auto store = New<THunkStore>(sessionId.ChunkId, tablet);
            auto now = GetCurrentMutationContext()->GetTimestamp();
            store->SetCreationTime(now);

            if (IsLeader() && tablet->GetState() == ETabletState::Mounted) {
                store->SetState(EHunkStoreState::Allocated);

                auto writer = CreateJournalHunkChunkWriter(
                    Bootstrap_->GetClient(),
                    sessionId,
                    tablet->StoreWriterOptions(),
                    tablet->StoreWriterConfig(),
                    *tablet->Profiler()->GetJournalWriterCounters(),
                    Logger);
                store->SetWriter(std::move(writer));
                store->SetLastWriteTime(now);
            } else {
                store->SetState(EHunkStoreState::Passive);
            }

            tablet->AddStore(std::move(store));
        }

        for (const auto& storeToRemove : request->stores_to_remove()) {
            auto storeId = FromProto<TStoreId>(storeToRemove.store_id());
            auto store = tablet->GetStore(storeId);
            store->Unlock(transaction->GetId(), EObjectLockMode::Exclusive);
            tablet->RemoveStore(std::move(store));
        }

        for (const auto& storeToMarkSealable : request->stores_to_mark_sealable()) {
            auto storeId = FromProto<TStoreId>(storeToMarkSealable.store_id());
            auto store = tablet->GetStore(storeId);
            store->Unlock(transaction->GetId(), EObjectLockMode::Exclusive);
            store->SetMarkedSealable(true);

            YT_TLOG_DEBUG("Hunk tablet store marked as sealable")
                .With("TransactionId", transactionId)
                .With("StoreId", store->GetId());
        }

        ScheduleScanTablet(tablet->GetId());

        YT_TLOG_DEBUG("Hunk tablet store update transaction committed")
            .With("TransactionId", transactionId);

        // NB: May destroy tablet.
        MaybeUnmountTablet(tablet);
    }

    void HydraAbortUpdateHunkTabletStores(
        TTransaction* transaction,
        TReqUpdateHunkTabletStores* request,
        const TTransactionAbortOptions& /*options*/)
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);
        YT_VERIFY(HasHydraContext());

        auto tabletId = FromProto<TTabletId>(request->tablet_id());
        auto* tablet = FindTablet(tabletId);
        // NB: Tablet may be missing if it was forcefully removed.
        if (!tablet) {
            return;
        }

        // Mount revision mismatch is possible in case of force unmount.
        auto mountRevision = FromProto<NHydra::TRevision>(request->mount_revision());
        if (tablet->GetMountRevision() != mountRevision) {
            return;
        }

        auto transactionId = transaction->GetId();
        if (!tablet->TryUnlockTransaction(transactionId)) {
            YT_TLOG_ALERT("Failed to unlock hunk tablet during abort")
                .With("TransactionId", transactionId)
                .With("HunkTabletLockTransactionId", tablet->GetLockTransactionId());
        }

        for (const auto& storeToRemove : request->stores_to_remove()) {
            auto storeId = FromProto<TStoreId>(storeToRemove.store_id());
            if (auto store = tablet->FindStore(storeId)) {
                store->Unlock(transaction->GetId(), EObjectLockMode::Exclusive);
            }
        }

        for (const auto& storeToMarkSealable : request->stores_to_mark_sealable()) {
            auto storeId = FromProto<TStoreId>(storeToMarkSealable.store_id());
            if (auto store = tablet->FindStore(storeId)) {
                store->Unlock(transaction->GetId(), EObjectLockMode::Exclusive);
            }
        }

        ScheduleScanTablet(tabletId);

        YT_TLOG_DEBUG("Hunk tablet store update transaction aborted")
            .With("TransactionId", transactionId)
            .With("TabletId", tabletId);

        // NB: May destroy tablet.
        MaybeUnmountTablet(tablet);
    }

    void HydraPrepareToggleHunkTabletStoreLock(
        TTransaction* transaction,
        NTabletClient::NProto::TReqToggleHunkTabletStoreLock* request,
        const TTransactionPrepareOptions& options)
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);
        YT_VERIFY(HasHydraContext());
        YT_VERIFY(options.Persistent);

        auto tabletId = FromProto<TTabletId>(request->tablet_id());
        auto lockerTabletId = FromProto<TTabletId>(request->locker_tablet_id());

        auto* tablet = GetTabletOrThrow(tabletId);

        auto mountRevision = FromProto<NHydra::TRevision>(request->mount_revision());
        auto lock = request->lock();

        if (lock) {
            tablet->ValidateMounted(mountRevision);
        } else {
            tablet->ValidateMountRevision(mountRevision);
        }

        auto storeId = FromProto<TStoreId>(request->store_id());
        auto store = tablet->GetStoreOrThrow(storeId);
        if (!lock && !store->IsLockedByTablet(lockerTabletId)) {
            THROW_ERROR_EXCEPTION("Store %v of tablet %v is not locked by tablet %v",
                storeId,
                tabletId,
                lockerTabletId);
        }

        if (auto error = store->TryLock(transaction->GetId(), EObjectLockMode::Shared); !error.IsOK()) {
            THROW_ERROR_EXCEPTION(NTabletClient::EErrorCode::HunkTabletStoreToggleConflict,
                "Failed to toggle hunk tablet store")
                .With(error);
        }

        YT_TLOG_DEBUG("Hunk tablet store lock toggle prepared")
            .With("TransactionId", transaction->GetId())
            .With("TabletId", tabletId)
            .With("StoreId", storeId)
            .With("LockerTabletId", lockerTabletId)
            .With("Lock", lock);
    }

    void HydraCommitToggleHunkTabletStoreLock(
        TTransaction* transaction,
        NTabletClient::NProto::TReqToggleHunkTabletStoreLock* request,
        const TTransactionCommitOptions& /*options*/)
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);
        YT_VERIFY(HasHydraContext());

        auto tabletId = FromProto<TTabletId>(request->tablet_id());
        auto lockerTabletId = FromProto<TTabletId>(request->locker_tablet_id());

        auto* tablet = FindTablet(tabletId);
        // NB: Tablet may be missing if it was forcefully removed.
        if (!tablet) {
            return;
        }

        auto mountRevision = FromProto<NHydra::TRevision>(request->mount_revision());
        if (tablet->GetMountRevision() != mountRevision) {
            return;
        }

        auto storeId = FromProto<TStoreId>(request->store_id());
        auto store = tablet->FindStore(storeId);
        if (!store) {
            YT_TLOG_ALERT("Hunk store is missing during hunk tablet store lock toggle")
                .With("TransactionId", transaction->GetId())
                .With("TabletId", tabletId)
                .With("StoreId", storeId);
            return;
        }

        auto lock = request->lock();
        if (lock) {
            store->Lock(lockerTabletId);
        } else {
            // NB: This is possible, since lock toggle is done under shared lock
            // and thus concurrent unlocks are possible.
            // However this should not happen if hunk tablets are properly unlocked
            // in regular tablets.
            if (!store->IsLockedByTablet(lockerTabletId)) {
                YT_TLOG_ALERT("Hunk store lock is lost during lock toggle")
                    .With("TransactionId", transaction->GetId())
                    .With("TabletId", tabletId)
                    .With("StoreId", store->GetId());
            } else {
                store->Unlock(lockerTabletId);
            }
        }

        store->Unlock(transaction->GetId(), EObjectLockMode::Shared);

        tablet->RecomputeLockingTabletCount();

        YT_TLOG_DEBUG("Hunk tablet store lock toggle committed")
            .With("TransactionId", transaction->GetId())
            .With("TabletId", tabletId)
            .With("StoreId", storeId)
            .With("LockerTabletId", lockerTabletId)
            .With("Lock", lock);
    }

    void HydraAbortToggleHunkTabletStoreLock(
        TTransaction* transaction,
        NTabletClient::NProto::TReqToggleHunkTabletStoreLock* request,
        const TTransactionAbortOptions& /*options*/)
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);
        YT_VERIFY(HasHydraContext());

        auto tabletId = FromProto<TTabletId>(request->tablet_id());
        auto lockerTabletId = FromProto<TTabletId>(request->locker_tablet_id());

        auto* tablet = FindTablet(tabletId);
        // NB: Tablet may be missing if it was forcefully removed.
        if (!tablet) {
            return;
        }

        auto mountRevision = FromProto<NHydra::TRevision>(request->mount_revision());
        if (tablet->GetMountRevision() != mountRevision) {
            return;
        }

        auto storeId = FromProto<TStoreId>(request->store_id());
        auto store = tablet->FindStore(storeId);
        if (!store) {
            return;
        }

        store->Unlock(transaction->GetId(), EObjectLockMode::Shared);

        YT_TLOG_DEBUG("Hunk tablet store lock toggle aborted")
            .With("TransactionId", transaction->GetId())
            .With("TabletId", tabletId)
            .With("StoreId", storeId)
            .With("LockerTabletId", lockerTabletId)
            .With("Lock", request->lock());
    }

    void MaybeUnmountTablet(THunkTablet* tablet)
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);
        YT_VERIFY(HasHydraContext());

        if (IsInUnmountWorkflow(tablet->GetState()) && tablet->IsReadyToUnmount()) {
            DoUnmountTablet(tablet, /*force*/ false);
        }
    }

    void DoUnmountTablet(THunkTablet* tablet, bool force)
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);
        YT_VERIFY(HasHydraContext());

        if (tablet->GetState() == ETabletState::Unmounted ||
            tablet->GetState() == ETabletState::Orphaned)
        {
            return;
        }

        auto tabletId = tablet->GetId();
        auto mountRevision = tablet->GetMountRevision();
        auto tabletHolder = TabletMap_.Release(tabletId);

        if (tablet->IsFullyUnlocked(force)) {
            YT_TLOG_DEBUG("Tablet destroyed")
                .With("TabletId", tabletId);

            tablet->SetState(ETabletState::Unmounted);
        } else {
            YT_VERIFY(force || tablet->IsReadyToUnmount());

            YT_TLOG_ALERT_IF(!force && !IsLeader(), "A locked tablet is encountered on a follower within unmount routine")
                .With("TabletId", tabletId)
                .With("MountRevision", mountRevision)
                .With("LockedScan", tablet->IsLockedScan())
                .With("WriteLockCount", tablet->GetWriteLockCount());

            tablet->SetState(ETabletState::Orphaned);
            EmplaceOrCrash(
                UnmountedTabletMap_,
                std::pair(tabletId, mountRevision),
                std::move(tabletHolder));
        }

        YT_TLOG_DEBUG("Tablet unmounted")
            .With("TabletId", tabletId)
            .With("MountRevision", mountRevision)
            .With("Force", force);

        // NB: Response is not sent to master in case of force unmount.
        if (force) {
            return;
        }

        // NB: Do not unregister master avenue since it still has pending messages.
        // It will be unregistered later by TReqUnregisterMasterAvenueEndpoint message.

        TRspUnmountHunkTablet response;
        ToProto(response.mutable_tablet_id(), tabletId);
        response.set_mount_revision(ToProto(mountRevision));

        Slot_->PostMasterMessage(tabletId, response);
    }

    void ScanAllTablets()
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        for (auto [tabletId, tablet] : TabletMap_) {
            ScheduleScanTablet(tabletId);
        }

        if (!UnmountedTabletMap_.empty()) {
            EpochAutomatonInvoker_->Invoke(
                BIND(&THunkTabletManager::ScanUnmountedTablets, MakeStrong(this)));
        }
    }

    void ScheduleScanTablet(TTabletId tabletId) override
    {
        if (IsLeader()) {
            EpochAutomatonInvoker_->Invoke(
                BIND(&THunkTabletManager::ScanTablet, MakeStrong(this), tabletId));
        }
    }

    const std::string& GetTabletCellBundleName() const override
    {
        return Slot_->GetTabletCellBundleName();
    }

    void ScanTablet(TTabletId tabletId)
    {
        if (auto* tablet = FindTablet(tabletId)) {
            if (HunkTabletScanner_) {
                HunkTabletScanner_->Scan(tablet);
            }
        }
    }

    void ScanUnmountedTablets()
    {
        YT_VERIFY(IsLeader());

        for (auto it = UnmountedTabletMap_.begin(); it != UnmountedTabletMap_.end();) {
            const auto& tablet = it->second;
            auto tabletId = tablet->GetId();
            auto mountRevision = tablet->GetMountRevision();

            YT_VERIFY(tablet->GetState() == ETabletState::Orphaned);
            YT_VERIFY(tabletId == it->first.first);
            YT_VERIFY(mountRevision == it->first.second);

            if (tablet->IsFullyUnlocked(/*force*/ true)) {
                YT_TLOG_DEBUG("Unmounted tablet is fully unlocked; destroying")
                    .With("TabletId", tabletId)
                    .With("MountRevision", mountRevision);

                tablet->SetState(ETabletState::Unmounted);
                UnmountedTabletMap_.erase(it++);
            } else {
                YT_TLOG_DEBUG("Unmounted tablet is still locked; skipping")
                    .With("TabletId", tabletId)
                    .With("MountRevision", mountRevision)
                    .With("LockedScan", tablet->IsLockedScan())
                    .With("WriteLockCount", tablet->GetWriteLockCount());

                ++it;
            }
        }
    }

    template <class TRequest>
    NTabletNode::THunkStorageSettings DeserializeHunkStorageSettings(const TRequest& request, TTabletId tabletId)
    {
        const auto& hunkStorageSettings = request.hunk_storage_settings();
        return {
            .MountConfig = DeserializeHunkStorageMountConfig(
                TYsonString{hunkStorageSettings.mount_config()},
                tabletId),
            .StoreWriterConfig = DeserializeHunkStoreWriterConfig(
                TYsonString{hunkStorageSettings.hunk_store_config()},
                tabletId),
            .StoreWriterOptions = DeserializeHunkStoreWriterOptions(
                TYsonString{hunkStorageSettings.hunk_store_options()},
                tabletId),
        };
    }

    THunkStorageMountConfigPtr DeserializeHunkStorageMountConfig(const TYsonString& str, TTabletId tabletId)
    {
        try {
            return ConvertTo<THunkStorageMountConfigPtr>(str);
        } catch (const std::exception& ex) {
            YT_TLOG_ERROR("Error deserializing hunk storage mount config")
                .With("TabletId", tabletId)
                .With(ex);
            return New<THunkStorageMountConfig>();
        }
    }

    THunkStoreWriterConfigPtr DeserializeHunkStoreWriterConfig(const TYsonString& str, TTabletId tabletId)
    {
        try {
            return ConvertTo<THunkStoreWriterConfigPtr>(str);
        } catch (const std::exception& ex) {
            YT_TLOG_ERROR("Error deserializing hunk store writer config")
                .With("TabletId", tabletId)
                .With(ex);
            return New<THunkStoreWriterConfig>();
        }
    }

    THunkStoreWriterOptionsPtr DeserializeHunkStoreWriterOptions(const TYsonString& str, TTabletId tabletId)
    {
        try {
            return ConvertTo<THunkStoreWriterOptionsPtr>(str);
        } catch (const std::exception& ex) {
            YT_TLOG_ERROR("Error deserializing hunk store writer options")
                .With("TabletId", tabletId)
                .With(ex);
            return New<THunkStoreWriterOptions>();
        }
    }
};

DEFINE_ENTITY_MAP_ACCESSORS(THunkTabletManager, Tablet, THunkTablet, TabletMap_);

////////////////////////////////////////////////////////////////////////////////

IHunkTabletManagerPtr CreateHunkTabletManager(IBootstrap* bootstrap, ITabletSlotPtr slot)
{
    return New<THunkTabletManager>(bootstrap, std::move(slot));
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NTabletNode
