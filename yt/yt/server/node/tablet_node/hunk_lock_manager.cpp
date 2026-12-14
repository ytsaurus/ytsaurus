#include "hunk_lock_manager.h"

#include "config.h"
#include "private.h"
#include "serialize.h"
#include "tablet.h"

#include <yt/yt/server/lib/transaction_supervisor/transaction_manager.h>

#include <yt/yt/server/lib/hydra/mutation_context.h>

#include <yt/yt/ytlib/tablet_client/proto/tablet_service.pb.h>

#include <yt/yt/ytlib/transaction_client/action.h>

#include <yt/yt/ytlib/api/native/client.h>
#include <yt/yt/ytlib/api/native/transaction.h>

#include <yt/yt/core/concurrency/periodic_executor.h>

namespace NYT::NTabletNode {

using namespace NHydra;
using namespace NChunkClient;
using namespace NConcurrency;
using namespace NTransactionSupervisor;
using namespace NTransactionClient;
using namespace NApi;
using namespace NApi::NNative;
using namespace NTableClient;
using namespace NYson;
using namespace NYTree;

////////////////////////////////////////////////////////////////////////////////

struct THunkStoreLockingState
{
    // Persistent.
    int PersistentLockCount = 0;
    // We need these for unlock.
    TCellId HunkCellId;
    TTabletId HunkTabletId;
    TRevision HunkMountRevision;

    // Transient.
    int TransientLockCount = 0;
    TInstant LastChangeTime;
    bool IsBeingUnlocked = false;

    void Save(TSaveContext& context) const
    {
        using NYT::Save;

        Save(context, PersistentLockCount);
        Save(context, HunkCellId);
        Save(context, HunkTabletId);
        Save(context, HunkMountRevision);
    }

    void Load(TLoadContext& context)
    {
        using NYT::Load;

        Load(context, PersistentLockCount);
        Load(context, HunkCellId);
        Load(context, HunkTabletId);
        Load(context, HunkMountRevision);
    }
};


void FormatValue(TStringBuilderBase* builder, const THunkStoreLockingState& ref, TStringBuf /*spec*/)
{
    builder->AppendFormat("{PersistentLockCount: %v, TransientLockCount: %v}",
        ref.PersistentLockCount,
        ref.TransientLockCount);
}

////////////////////////////////////////////////////////////////////////////////

class THunkLockManager
    : public IHunkLockManager
{
public:
    THunkLockManager(
        TTablet* tablet,
        ITabletContext* context)
        : Tablet_(tablet)
        , Context_(context)
        , Logger(TabletNodeLogger().WithTag("LockerTabletId", tablet->GetId()))
    { }

    void StartEpoch() override
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        auto config = GetDynamicConfig();

        if (Context_->GetAutomatonState() == EPeerState::Leading) {
            UnlockExecutor_ = New<TPeriodicExecutor>(
                Tablet_->GetEpochAutomatonInvoker(),
                BIND(&THunkLockManager::UnlockStaleHunkStores, MakeWeak(this)),
                config->UnlockCheckPeriod);
            UnlockExecutor_->Start();
        }
    }

    void StopEpoch() override
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        if (UnlockExecutor_) {
            YT_UNUSED_FUTURE(UnlockExecutor_->Stop());
        }
        UnlockExecutor_.Reset();

        ClearTransientState();
    }

    void OnDynamicConfigChanged(
        const TTabletNodeDynamicConfigPtr& /*oldNodeConfig*/,
        const TTabletNodeDynamicConfigPtr& newNodeConfig) override
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        const auto& config = newNodeConfig->HunkLockManager;
        if (UnlockExecutor_) {
            UnlockExecutor_->SetPeriod(config->UnlockCheckPeriod);
        }
    }

    void ScheduleUnlockStaleHunkStores() override
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        if (UnlockExecutor_) {
            UnlockExecutor_->ScheduleOutOfBand();
        }
    }

    void RegisterHunkStore(
        THunkStoreId hunkStoreId,
        TCellId hunkCellId,
        TTabletId hunkTabletId,
        TRevision hunkMountRevision) override
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);
        YT_VERIFY(HasMutationContext());

        YT_TLOG_DEBUG("Hunk store added")
            .With("HunkStoreId", hunkStoreId)
            .With("HunkCellId", hunkCellId)
            .With("HunkTabletId", hunkTabletId);

        THunkStoreLockingState lockingState{
            .HunkCellId = hunkCellId,
            .HunkTabletId = hunkTabletId,
            .HunkMountRevision = hunkMountRevision,
            .LastChangeTime = TInstant::Now(),
        };
        if (!HunkStoreIdToLockingState_.emplace(hunkStoreId, lockingState).second) {
            YT_TLOG_ALERT("Trying to register hunk lock that is already registered")
                .With("HunkStoreId", hunkStoreId);
        }
        if (Context_->GetAutomatonState() == EPeerState::Leading &&
            !HunkStoreIdsBeingLockedToPromise_.contains(hunkStoreId))
        {
            YT_TLOG_ALERT("Hunk store locking promise is lost during commit")
                .With("HunkStoreId", hunkStoreId);
        }
        SetHunkStoreLockingFuture(hunkStoreId, {});
    }

    void UnregisterHunkStore(THunkStoreId hunkStoreId) override
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);
        YT_VERIFY(HasMutationContext());

        auto it = HunkStoreIdToLockingState_.find(hunkStoreId);
        YT_VERIFY(it != HunkStoreIdToLockingState_.end());
        YT_VERIFY(it->second.PersistentLockCount + it->second.TransientLockCount == 0);

        YT_TLOG_DEBUG("Hunk store removed")
            .With("HunkStoreId", hunkStoreId);

        HunkStoreIdToLockingState_.erase(it);
    }

    void IncrementPersistentLockCount(THunkStoreId hunkStoreId, int count) override
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);
        YT_VERIFY(HasMutationContext());

        auto& lockingState = GetOrCrash(HunkStoreIdToLockingState_, hunkStoreId);
        lockingState.PersistentLockCount += count;
        YT_VERIFY(lockingState.PersistentLockCount >= 0);

        YT_TLOG_DEBUG("Hunk store locked persistently")
            .With("HunkStoreId", hunkStoreId)
            .With("LockingState", lockingState)
            .With("Delta", count);

        Touch(lockingState);
    }

    void IncrementTransientLockCount(THunkStoreId hunkStoreId, int count) override
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        auto it = HunkStoreIdToLockingState_.find(hunkStoreId);
        if (it == HunkStoreIdToLockingState_.end()) {
            THROW_ERROR_EXCEPTION("Cannot lock hunk store %v as it is not registered",
                hunkStoreId);
        }

        auto& lockingState = it->second;
        if (lockingState.IsBeingUnlocked) {
            THROW_ERROR_EXCEPTION("Cannot reference hunk store %v as it is being unlocked",
                hunkStoreId);
        }

        lockingState.TransientLockCount += count;
        YT_VERIFY(lockingState.TransientLockCount >= 0);

        YT_TLOG_DEBUG("Hunk store locked transiently")
            .With("HunkStoreId", hunkStoreId)
            .With("LockingState", lockingState)
            .With("Delta", count);

        Touch(lockingState);
    }

    int GetTotalLockedHunkStoreCount() const override
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        return std::ssize(HunkStoreIdToLockingState_);
    }

    std::optional<int> GetPersistentLockCount(THunkStoreId hunkStoreId) override
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        if (auto it = HunkStoreIdToLockingState_.find(hunkStoreId); it != HunkStoreIdToLockingState_.end()) {
            return it->second.PersistentLockCount;
        }

        return std::nullopt;
    }

    std::optional<int> GetTotalLockCount(THunkStoreId hunkStoreId) override
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        if (auto it = HunkStoreIdToLockingState_.find(hunkStoreId); it != HunkStoreIdToLockingState_.end()) {
            return it->second.TransientLockCount + it->second.PersistentLockCount;
        }

        return std::nullopt;
    }

    TFuture<void> LockHunkStores(const THunkChunksInfo& hunkChunksInfo) override
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        std::vector<TFuture<void>> futures;
        std::vector<TChunkId> hunkStoreIdsToLock;

        for (auto [hunkStoreId, _] : hunkChunksInfo.HunkChunkRefs) {
            if (auto it = HunkStoreIdToLockingState_.find(hunkStoreId); it != HunkStoreIdToLockingState_.end()) {
                if (it->second.IsBeingUnlocked) {
                    THROW_ERROR_EXCEPTION("Hunk store %v is being unlocked",
                        hunkStoreId);
                }
                continue;
            }

            if (auto it = HunkStoreIdsBeingLockedToPromise_.find(hunkStoreId); it != HunkStoreIdsBeingLockedToPromise_.end()) {
                futures.push_back(it->second.ToFuture().ToUncancelable());
                continue;
            }

            hunkStoreIdsToLock.push_back(hunkStoreId);
        }

        for (auto hunkStoreId : hunkStoreIdsToLock) {
            YT_TLOG_DEBUG("Locking hunk store")
                .With("HunkStoreId", hunkStoreId)
                .With("HunkCellId", hunkChunksInfo.CellId)
                .With("HunkTabletId", hunkChunksInfo.HunkTabletId);

            auto promise = NewPromise<void>();
            EmplaceOrCrash(HunkStoreIdsBeingLockedToPromise_, hunkStoreId, promise);
            futures.push_back(promise.ToFuture().ToUncancelable());

            ToggleLock(
                hunkChunksInfo.CellId,
                hunkChunksInfo.HunkTabletId,
                hunkStoreId,
                hunkChunksInfo.MountRevision,
                /*lock*/ true);
        }

        return AllSucceeded(std::move(futures));
    }

    void OnBoggleLockPrepared(THunkStoreId hunkStoreId, bool lock) override
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        if (Context_->GetAutomatonState() == EPeerState::Leading) {
            if (lock) {
                if (HunkStoreIdsBeingLockedToPromise_.contains(hunkStoreId)) {
                    return;
                }
                YT_TLOG_ALERT("Hunk store is not marked as being locked")
                    .With("HunkStoreId", hunkStoreId);
            } else {
                auto& lockingState = GetOrCrash(HunkStoreIdToLockingState_, hunkStoreId);
                if (lockingState.IsBeingUnlocked) {
                    return;
                }
                YT_TLOG_ALERT("Hunk store is not marked as being unlocked")
                    .With("HunkStoreId", hunkStoreId);
            }
        }

        if (lock) {
            if (!HunkStoreIdsBeingLockedToPromise_.find(hunkStoreId)) {
                HunkStoreIdsBeingLockedToPromise_.emplace(hunkStoreId, NewPromise<void>());
            }
        } else {
            auto& lockingState = GetOrCrash(HunkStoreIdToLockingState_, hunkStoreId);
            lockingState.IsBeingUnlocked = true;
        }
    }

    void OnBoggleLockAborted(THunkStoreId hunkStoreId, bool lock) override
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        if (Context_->GetAutomatonState() == EPeerState::Leading) {
            if (lock) {
                if (!HunkStoreIdsBeingLockedToPromise_.contains(hunkStoreId)) {
                    YT_TLOG_ALERT("Hunk store locking promise is lost during abort")
                        .With("HunkStoreId", hunkStoreId);
                }
            } else {
                if (auto it = HunkStoreIdToLockingState_.find(hunkStoreId);
                    it != HunkStoreIdToLockingState_.end() &&
                    !it->second.IsBeingUnlocked)
                {
                    YT_TLOG_ALERT("Hunk store was not marked as being unlocked during abort")
                        .With("HunkStoreId", hunkStoreId);
                }
            }

            return;
        }

        OnBoggleLockFailed(hunkStoreId, lock, /*innerError*/ {});
    }

    void BuildOrchid(TFluentAny fluent) const override
    {
        fluent
            .BeginMap()
                .Item("hunk_store_ids_being_locked").DoListFor(
                    HunkStoreIdsBeingLockedToPromise_,
                    [&] (auto fluent, const auto& hunkStoreIdToPromise) {
                        fluent.Item().Value(hunkStoreIdToPromise.first);
                    })
                .Item("locked_hunk_stores").DoMapFor(
                    HunkStoreIdToLockingState_,
                    [&] (auto fluent, const auto& idToLockingState) {
                        const auto& lockingState = idToLockingState.second;
                        fluent.Item(ToString(idToLockingState.first)).BeginMap()
                            .Item("persistent_lock_count").Value(lockingState.PersistentLockCount)
                            .Item("transient_lock_count").Value(lockingState.TransientLockCount)
                            .Item("last_change_time").Value(lockingState.LastChangeTime)
                            .Item("is_being_unlocked").Value(lockingState.IsBeingUnlocked)
                            .Item("hunk_cell_id").Value(lockingState.HunkCellId)
                            .Item("hunk_tablet_id").Value(lockingState.HunkTabletId)
                            .Item("hunk_mount_revision").Value(lockingState.HunkMountRevision)
                        .EndMap();
                    })
            .EndMap();
    }

private:
    DECLARE_THREAD_AFFINITY_SLOT(AutomatonThread);
    DECLARE_THREAD_AFFINITY_SLOT(ControlThread);

    TTablet* const Tablet_;
    ITabletContext* const Context_;
    const NLogging::TLogger Logger;

    TPeriodicExecutorPtr UnlockExecutor_;

    THashMap<TChunkId, TPromise<void>> HunkStoreIdsBeingLockedToPromise_;
    THashMap<TChunkId, THunkStoreLockingState> HunkStoreIdToLockingState_;

    void Save(TSaveContext& context) const override
    {
        using NYT::Save;

        Save(context, HunkStoreIdToLockingState_);
    }

    void Load(TLoadContext& context) override
    {
        using NYT::Load;

        Load(context, HunkStoreIdToLockingState_);
    }

    void ClearTransientState()
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        for (const auto& [hunkStoreId, promise] : HunkStoreIdsBeingLockedToPromise_) {
            promise.TrySet(TError("Epoch stopped"));
        }
        HunkStoreIdsBeingLockedToPromise_.clear();

        for (auto& [hunkStoreId, lockingState] : HunkStoreIdToLockingState_) {
            lockingState.TransientLockCount = 0;
            lockingState.IsBeingUnlocked = false;
        }
    }

    void SetHunkStoreLockingFuture(THunkStoreId hunkStoreId, const TError& result)
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        if (auto it = HunkStoreIdsBeingLockedToPromise_.find(hunkStoreId); it != HunkStoreIdsBeingLockedToPromise_.end()) {
            it->second.TrySet(result);
            HunkStoreIdsBeingLockedToPromise_.erase(it);
        }
    }

    void OnBoggleLockFailed(THunkStoreId hunkStoreId, bool lock, TError innerError)
    {
        if (lock) {
            auto error = TError("Hunk store lock aborted")
                .With("hunk_store_id", hunkStoreId)
                .With(innerError);
            SetHunkStoreLockingFuture(hunkStoreId, std::move(error));
        } else {
            auto it = HunkStoreIdToLockingState_.find(hunkStoreId);
            if (it == HunkStoreIdToLockingState_.end()) {
                YT_TLOG_ALERT("Hunk store is lost during abort")
                    .With("HunkStoreId", hunkStoreId);
                return;
            }

            it->second.IsBeingUnlocked = false;
        }
    }

    void Touch(THunkStoreLockingState& state)
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        // Transient, now is OK.
        state.LastChangeTime = TInstant::Now();
    }

    void ToggleLock(
        TCellId hunkCellId,
        TTabletId hunkTabletId,
        THunkStoreId hunkStoreId,
        TRevision hunkMountRevision,
        bool lock)
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        auto term = Context_->GetAutomatonTerm();
        auto tabletCellId = Context_->GetCellId();
        auto tabletId = Tablet_->GetId();
        auto tabletMountRevision = Tablet_->GetMountRevision();
        auto epochInvoker = Tablet_->GetEpochAutomatonInvoker();

        auto transactionFuture = Context_->GetClient()->StartNativeTransaction(
            ETransactionType::Tablet,
            /*options*/ {});

        transactionFuture
            .Apply(BIND([=] (const NNative::ITransactionPtr& transaction) {
                NTabletClient::NProto::TReqToggleHunkTabletStoreLock hunkRequest;
                ToProto(hunkRequest.mutable_tablet_id(), hunkTabletId);
                ToProto(hunkRequest.mutable_store_id(), hunkStoreId);
                ToProto(hunkRequest.mutable_locker_tablet_id(), tabletId);
                hunkRequest.set_lock(lock);
                hunkRequest.set_mount_revision(ToProto(hunkMountRevision));
                transaction->AddAction(hunkCellId, MakeTransactionActionData(hunkRequest));

                NTabletClient::NProto::TReqBoggleHunkTabletStoreLock localRequest;
                ToProto(localRequest.mutable_hunk_tablet_id(), hunkTabletId);
                ToProto(localRequest.mutable_store_id(), hunkStoreId);
                ToProto(localRequest.mutable_tablet_id(), tabletId);
                ToProto(localRequest.mutable_hunk_cell_id(), hunkCellId);
                localRequest.set_lock(lock);
                localRequest.set_hunk_mount_revision(ToProto(hunkMountRevision));
                localRequest.set_mount_revision(ToProto(tabletMountRevision));
                localRequest.set_term(term);
                transaction->AddAction(tabletCellId, MakeTransactionActionData(localRequest));

                NApi::TTransactionCommitOptions commitOptions{
                    .CoordinatorCellId = tabletCellId,
                    .Force2PC = true,
                    .CoordinatorPrepareMode = ETransactionCoordinatorPrepareMode::Late,
                };
                return transaction->Commit(commitOptions);
            }))
            .Subscribe(BIND([
                weakThis = MakeWeak(this), hunkStoreId, lock
            ] (const TErrorOr<NApi::TTransactionCommitResult>& resultOrError) {
                if (auto this_ = weakThis.Lock(); this_ && !resultOrError.IsOK()) {
                    this_->OnBoggleLockFailed(hunkStoreId, lock, resultOrError);
                }
            })
                .Via(std::move(epochInvoker)));
    }

    void UnlockStaleHunkStores()
    {
        YT_TLOG_DEBUG("Starting unlock check");

        auto now = TInstant::Now();
        const auto& config = GetDynamicConfig();
        // Can be null in tests.
        if (!config) {
            return;
        }

        for (auto& [hunkStoreId, lockingState] : HunkStoreIdToLockingState_) {
            if (lockingState.TransientLockCount + lockingState.PersistentLockCount == 0 &&
                !lockingState.IsBeingUnlocked &&
                (now - lockingState.LastChangeTime >= config->HunkStoreExtraLifeTime ||
                Tablet_->GetState() != ETabletState::Mounted))
            {
                YT_TLOG_DEBUG("Unlocking hunk store")
                    .With("HunkStoreId", hunkStoreId)
                    .With("HunkCellId", lockingState.HunkCellId)
                    .With("HunkTabletId", lockingState.HunkTabletId);

                lockingState.IsBeingUnlocked = true;
                ToggleLock(
                    lockingState.HunkCellId,
                    lockingState.HunkTabletId,
                    hunkStoreId,
                    lockingState.HunkMountRevision,
                    /*lock*/ false);
            } else {
                YT_TLOG_DEBUG("Not unlocking hunk store")
                    .With("HunkStoreId", hunkStoreId)
                    .With("HunkCellId", lockingState.HunkCellId)
                    .With("HunkTabletId", lockingState.HunkTabletId);
            }
        }
    }

    TTabletHunkLockManagerDynamicConfigPtr GetDynamicConfig() const
    {
        // For some tests.
        if (!Context_) {
            return nullptr;
        }

        return Context_->GetDynamicConfig()->HunkLockManager;
    }
};

////////////////////////////////////////////////////////////////////////////////

IHunkLockManagerPtr CreateHunkLockManager(
    TTablet* tablet,
    ITabletContext* context)
{
    return New<THunkLockManager>(tablet, context);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NTabletNode
