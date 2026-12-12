#include "chaos_lease_manager.h"

#include "automaton.h"
#include "bootstrap.h"
#include "chaos_manager.h"
#include "chaos_lease.h"
#include "chaos_slot.h"

#include <yt/server/node/chaos_node/chaos_manager.pb.h>

#include <yt/yt/server/lib/chaos_node/config.h>

#include <yt/yt/server/lib/hive/helpers.h>
#include <yt/yt/server/lib/hive/hive_manager.h>

#include <yt/yt/server/lib/hydra/entity_map.h>

#include <yt/yt/ytlib/chaos_client/chaos_leases_watcher.h>

#include <yt/yt/client/chaos_client/helpers.h>

#include <yt/yt/client/transaction_client/public.h>
#include <yt/yt/client/transaction_client/timestamp_provider.h>

#include <yt/yt/core/concurrency/delayed_executor.h>
#include <yt/yt/core/concurrency/scheduler_api.h>

#include <yt/yt/core/rpc/dispatcher.h>

#include <yt/yt/core/ytree/composite_map.h>
#include <yt/yt/core/ytree/virtual.h>

namespace NYT::NChaosNode {

using namespace NYTree;
using namespace NHydra;
using namespace NObjectClient;
using namespace NChaosClient;
using namespace NTransactionClient;
using namespace NTransactionSupervisor;
using namespace NYson;
using namespace NConcurrency;

using NYT::FromProto;
using NYT::ToProto;

////////////////////////////////////////////////////////////////////////////////

namespace {

static constexpr auto ChaosLeaseWatcherTimestampRetryPeriod = TDuration::MilliSeconds(50);

TError CreateForbiddenStateTransitionError(
    EChaosLeaseManagerState currentState,
    EChaosLeaseManagerState nextState,
    EChaosLeaseManagerState expectedCurrentState)
{
    return TError("Chaos lease state transition is forbidden")
        .With("current_state", currentState)
        .With("next_state", nextState)
        .With("expected_current_state", expectedCurrentState);
}

TError CreateChaosLeaseNotKnownError(TChaosLeaseId chaosLeaseId)
{
    return TError(NYTree::EErrorCode::ResolveError, "No such chaos lease")
            .With("chaos_lease_id", chaosLeaseId);
}

TError CreateChaosCellIsNotEnabledError(EChaosLeaseManagerState state)
{
    return TError(
        NChaosClient::EErrorCode::ChaosCellIsNotEnabled,
        "Chaos cell is not enabled, retry later")
        .With("state", state);
}

[[noreturn]] void ThrowForbiddenStateTransition(
    EChaosLeaseManagerState currentState,
    EChaosLeaseManagerState nextState,
    EChaosLeaseManagerState expectedCurrentState)
{
    THROW_ERROR(CreateForbiddenStateTransitionError(currentState, nextState, expectedCurrentState));
}

[[noreturn]] void ThrowChaosLeaseNotKnown(TChaosLeaseId chaosLeaseId)
{
    THROW_ERROR(CreateChaosLeaseNotKnownError(chaosLeaseId));
}

[[noreturn]] void ThrowCellIsNotEnabled(EChaosLeaseManagerState state)
{
    THROW_ERROR(CreateChaosCellIsNotEnabledError(state));
}

TError CheckHydraResponse(const TErrorOr<TMutationResponse>& responseOrError)
{
    if (!responseOrError.IsOK()) {
        return TError(responseOrError);
    }

    NRpc::NProto::TResponseHeader responseHeader;
    YT_VERIFY(NRpc::TryParseResponseHeader(responseOrError.Value().Data, &responseHeader));

    if (responseHeader.has_error()) {
        return FromProto<TError>(responseHeader.error());
    }

    return TError();
}

} // namespace

////////////////////////////////////////////////////////////////////////////////

class TChaosLeaseManager
    : public IChaosLeaseManager
    , public TChaosAutomatonPart
{
public:
    TChaosLeaseManager(
        TChaosLeaseManagerConfigPtr config,
        IChaosSlotPtr slot,
        IBootstrap* bootstrap)
        : TChaosAutomatonPart(
            slot,
            bootstrap)
        , Config_(std::move(config))
        , OrchidService_(CreateOrchidService())
        , ChaosLeaseTracker_(CreateTransactionLeaseTracker(
            Bootstrap_->GetTransactionLeaseTrackerThreadPool(),
            Logger))
        , ChaosLeasesWatcher_(slot->GetChaosLeasesWatcher())
        , State_(IsEvenCellTag()
            ? EChaosLeaseManagerState::Enabled
            : EChaosLeaseManagerState::Disabled)
    {
        YT_ASSERT_INVOKER_THREAD_AFFINITY(Slot_->GetAutomatonInvoker(), AutomatonThread);

        RegisterLoader(
            "ChaosLeaseManager.Keys",
            BIND_NO_PROPAGATE(&TChaosLeaseManager::LoadKeys, Unretained(this)));
        RegisterLoader(
            "ChaosLeaseManager.Values",
            BIND_NO_PROPAGATE(&TChaosLeaseManager::LoadValues, Unretained(this)));

        RegisterSaver(
            ESyncSerializationPriority::Keys,
            "ChaosLeaseManager.Keys",
            BIND_NO_PROPAGATE(&TChaosLeaseManager::SaveKeys, Unretained(this)));
        RegisterSaver(
            ESyncSerializationPriority::Values,
            "ChaosLeaseManager.Values",
            BIND_NO_PROPAGATE(&TChaosLeaseManager::SaveValues, Unretained(this)));

        RegisterMethod(
            BIND_NO_PROPAGATE(&TChaosLeaseManager::HydraCreateChaosLease, Unretained(this)),
            /*aliases*/ {},
            /*exceptionsAreNormal*/ true);
        RegisterMethod(
            BIND_NO_PROPAGATE(&TChaosLeaseManager::HydraRemoveChaosLease, Unretained(this)),
            /*aliases*/ {},
            /*exceptionsAreNormal*/ true);
        RegisterMethod(BIND_NO_PROPAGATE(&TChaosLeaseManager::HydraChaosNodeSetState, Unretained(this)));
        RegisterMethod(BIND_NO_PROPAGATE(&TChaosLeaseManager::HydraChaosNodeMigrateChaosLeases, Unretained(this)));

    }

    void Initialize() override
    { }

    IYPathServicePtr GetOrchidService() const override
    {
        return OrchidService_;
    }

    ITransactionLeaseTrackerPtr GetChaosLeaseTracker() const override
    {
        return ChaosLeaseTracker_;
    }

    EChaosLeaseManagerState GetState() const override
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        return State_;
    }

    DECLARE_ENTITY_MAP_ACCESSORS_OVERRIDE(ChaosLease, TChaosLease);

    void CreateChaosLease(const TCtxCreateChaosLeasePtr& context) override
    {
        auto mutation = CreateMutation(
            HydraManager_,
            context,
            &TChaosLeaseManager::HydraCreateChaosLease,
            this);
        YT_UNUSED_FUTURE(mutation->CommitAndReply(context));
    }

    void RemoveChaosLease(const TCtxRemoveChaosLeasePtr& context) override
    {
        auto mutation = CreateMutation(
            HydraManager_,
            context,
            &TChaosLeaseManager::HydraRemoveChaosLease,
            this);

        auto chaosLeaseId = FromProto<TChaosLeaseId>(context->Request().chaos_lease_id());

        auto removeFuture = mutation->Commit()
            .Apply(BIND(CheckHydraResponse))
            .AsUnique()
            .Apply(BIND([this, this_ = MakeStrong(this), chaosLeaseId] (TError&& error) {
                if (!error.IsOK()) {
                    if (error.FindMatching(NYTree::EErrorCode::ResolveError)) {
                        return OKFuture;
                    }

                    return MakeFuture(std::move(error));
                }

                auto* chaosLease = FindChaosLease(chaosLeaseId);
                if (!chaosLease) {
                    return OKFuture;
                }

                return chaosLease->RemovePromise().ToFuture();
            })
            .AsyncVia(Slot_->GetEpochAutomatonInvoker()));

        context->ReplyFrom(removeFuture);
    }

    TFuture<void> PingChaosLease(TChaosLeaseId chaosLeaseId, bool pingAncestors) override
    {
        ValidateEnabledState();

        return ChaosLeaseTracker_->PingTransaction(chaosLeaseId, pingAncestors)
            .Apply(BIND([chaosLeaseId] (const TError& error) {
                if (error.FindMatching(NTransactionClient::EErrorCode::NoSuchTransaction)) {
                    ThrowChaosLeaseNotKnown(chaosLeaseId);
                }

                error.ThrowOnError();
            }));
    }

    TChaosLease* GetChaosLeaseOrThrowWithValidate(TChaosLeaseId chaosLeaseId) const
    {
        ValidateEnabledState();

        auto* chaosLease = FindChaosLease(chaosLeaseId);
        if (!chaosLease) {
            ThrowChaosLeaseNotKnown(chaosLeaseId);
        }

        return chaosLease;
    }

    TChaosLease* GetChaosLeaseOrThrow(TChaosLeaseId chaosLeaseId) const override
    {
        auto* chaosLease = FindChaosLease(chaosLeaseId);
        if (!chaosLease) {
            ThrowChaosLeaseNotKnown(chaosLeaseId);
        }

        return chaosLease;
    }

    void InsertChaosLease(std::unique_ptr<TChaosLease> chaosLeaseHolder) override
    {
        auto chaosLeaseId = chaosLeaseHolder->GetId();
        auto* chaosLease = ChaosLeaseMap_.Insert(chaosLeaseId, std::move(chaosLeaseHolder));
        if (IsLeader()) {
            ChaosLeaseTracker_->RegisterTransaction(
                chaosLeaseId,
                chaosLease->GetParentId(),
                chaosLease->GetTimeout(),
                std::nullopt,
                BIND(&TChaosLeaseManager::OnLeaseExpired, MakeWeak(this))
                    .Via(Slot_->GetEpochAutomatonInvoker()));
        }
    }

    void OnChaosLeaseUpdated(TChaosLeaseId chaosLeaseId, TTimestamp timestamp) override
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        auto* chaosLease = FindChaosLease(chaosLeaseId);
        if (!chaosLease) {
            YT_TLOG_DEBUG("Chaos lease is gone")
                .With("ChaosLeaseId", chaosLeaseId);
            return;
        }

        ChaosLeasesWatcher_->OnObjectUpdated(
            chaosLeaseId,
            chaosLease->ConvertToClientLease(),
            timestamp);
    }

    void HydraChaosNodeSetState(NChaosNode::NProto::TReqSetState* request)
    {
        auto nextState = FromProto<EChaosLeaseManagerState>(request->next_state());
        auto expectedCurrentState = FromProto<EChaosLeaseManagerState>(request->expected_current_state());
        try {
            MakeStateTransition(expectedCurrentState, nextState);
        } catch (const std::exception& ex) {
            YT_TLOG_FATAL("Unexpected state transition")
                .With(ex);
        }
    }

    void HydraChaosNodeMigrateChaosLeases(NChaosNode::NProto::TReqMigrateChaosLeases* request)
    {
        std::vector<TChaosLeaseId> createdLeaseIds;
        std::vector<TChaosLeaseId> nestedLeaseIds;
        createdLeaseIds.reserve(request->chaos_leases().size());

        const auto& chaosManager = Slot_->GetChaosManager();

        for (const auto& protoChaosLease : request->chaos_leases()) {
            auto chaosLeaseId = FromProto<TChaosLeaseId>(protoChaosLease.chaos_lease_id());
            auto* chaosLease = FindChaosLease(chaosLeaseId);
            bool created = false;
            if (!chaosLease) {
                createdLeaseIds.push_back(chaosLeaseId);
                auto chaosLeaseHolder = std::make_unique<TChaosLease>(chaosLeaseId);
                chaosLease = ChaosLeaseMap_.Insert(chaosLeaseId, std::move(chaosLeaseHolder));
                created = true;
                YT_TLOG_DEBUG("Chaos lease created for immigration")
                    .With("ChaosLeaseId", chaosLeaseId);
            }

            YT_VERIFY(chaosLease->Coordinators().empty());
            chaosLease->SetParentId(FromProto<TChaosLeaseId>(protoChaosLease.parent_chaos_lease_id()));
            chaosLease->SetRootId(FromProto<TChaosLeaseId>(protoChaosLease.root_chaos_lease_id()));
            chaosLease->SetTimeout(FromProto<TDuration>(protoChaosLease.timeout()));
            for (auto protoNestedChaosLeaseId : protoChaosLease.nested_chaos_lease_ids()) {
                auto nestedLeaseId = FromProto<TChaosLeaseId>(protoNestedChaosLeaseId);
                chaosLease->NestedLeaseIds().push_back(nestedLeaseId);
                nestedLeaseIds.push_back(nestedLeaseId);
            }

            chaosLease->SetState(EChaosLeaseState::Normal);

            if (IsLeader()) {
                ChaosLeaseTracker_->RegisterTransaction(
                    chaosLeaseId,
                    chaosLease->GetParentId(),
                    chaosLease->GetTimeout(),
                    std::nullopt,
                    BIND(&TChaosLeaseManager::OnLeaseExpired, MakeWeak(this))
                        .Via(Slot_->GetEpochAutomatonInvoker()));
            }

            // COMPAT(osidorkin)
            if (auto reign = static_cast<EChaosReign>(GetCurrentMutationContext()->Request().Reign);
                reign >= EChaosReign::RevokeChaosLeaseShortcutsOnMigration)
            {
                chaosManager->GrantShortcuts(chaosLease, chaosManager->CoordinatorCellIds(), NullTimestamp);
            }

            YT_TLOG_DEBUG("Chaos lease migrated")
                .With("ChaosLeaseId", chaosLeaseId);

            if (created) {
                ChaosLeasesWatcher_->RegisterObject(
                    chaosLeaseId,
                    chaosLease->ConvertToClientLease(),
                    NullTimestamp);
            }
        }

        std::sort(createdLeaseIds.begin(), createdLeaseIds.end());
        std::sort(nestedLeaseIds.begin(), nestedLeaseIds.end());
        YT_VERIFY(std::includes(createdLeaseIds.begin(), createdLeaseIds.end(), nestedLeaseIds.begin(), nestedLeaseIds.end()));
    }

private:
    class TChaosLeaseOrchidService
        : public TVirtualMapBase
    {
    public:
        static IYPathServicePtr Create(TWeakPtr<TChaosLeaseManager> impl, IInvokerPtr invoker)
        {
            return New<TChaosLeaseOrchidService>(std::move(impl))
                ->Via(invoker);
        }

        std::vector<std::string> GetKeys(i64 limit) const override
        {
            std::vector<std::string> keys;
            if (auto owner = Owner_.Lock()) {
                for (const auto& [chaosLeaseId, _] : owner->ChaosLeases()) {
                    if (std::ssize(keys) >= limit) {
                        break;
                    }
                    keys.push_back(ToString(chaosLeaseId));
                }
            }
            return keys;
        }

        i64 GetSize() const override
        {
            if (auto owner = Owner_.Lock()) {
                return owner->ChaosLeases().size();
            }
            return 0;
        }

        IYPathServicePtr FindItemService(const std::string& key) const override
        {
            if (auto owner = Owner_.Lock()) {
                if (auto* chaosLease = owner->FindChaosLease(TChaosLeaseId::FromString(key))) {
                    auto producer = BIND(&TChaosLeaseManager::BuildChaosLeaseOrchidYson, owner, chaosLease);
                    return ConvertToNode(producer);
                }
            }
            return nullptr;
        }

    private:
        const TWeakPtr<TChaosLeaseManager> Owner_;

        explicit TChaosLeaseOrchidService(TWeakPtr<TChaosLeaseManager> impl)
            : Owner_(std::move(impl))
        { }

        DECLARE_NEW_FRIEND()
    };

    const TChaosLeaseManagerConfigPtr Config_;
    const IYPathServicePtr OrchidService_;

    const ITransactionLeaseTrackerPtr ChaosLeaseTracker_;
    const IChaosLeasesWatcherPtr ChaosLeasesWatcher_;

    TFuture<void> ChaosLeaseWatcherTimestampInitializationFuture_;

    TEntityMap<TChaosLease> ChaosLeaseMap_;
    EChaosLeaseManagerState State_;

    DECLARE_THREAD_AFFINITY_SLOT(AutomatonThread);

    void SaveKeys(TSaveContext& context) const
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        ChaosLeaseMap_.SaveKeys(context);
    }

    void SaveValues(TSaveContext& context) const
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        using NYT::Save;

        ChaosLeaseMap_.SaveValues(context);
        Save(context, State_);
    }

    void LoadKeys(TLoadContext& context)
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        if (context.GetVersion() >= EChaosReign::IntroduceChaosLeaseManager) {
            ChaosLeaseMap_.LoadKeys(context);
        }
    }

    void LoadValues(TLoadContext& context)
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        using NYT::Load;

        if (context.GetVersion() >= EChaosReign::IntroduceChaosLeaseManager) {
            ChaosLeaseMap_.LoadValues(context);
            Load(context, State_);
        }
    }

    void Clear() override
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        TChaosAutomatonPart::Clear();

        ChaosLeaseTracker_->Stop();
        ChaosLeaseMap_.Clear();
    }

    void OnLeaderActive() override
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        TChaosAutomatonPart::OnLeaderActive();

        ChaosLeaseTracker_->Start();

        // Recreate chaos leases.
        for (const auto& [chaosLeaseId, chaosLease] : ChaosLeaseMap_) {
            ChaosLeaseTracker_->RegisterTransaction(
                chaosLeaseId,
                chaosLease->GetParentId(),
                chaosLease->GetTimeout(),
                std::nullopt,
                BIND(&TChaosLeaseManager::OnLeaseExpired, MakeWeak(this))
                    .Via(Slot_->GetEpochAutomatonInvoker()));
        }

        ChaosLeasesWatcher_->Start(ConvertNodeLeasesToClientLeasesForWatcher());

        ChaosLeaseWatcherTimestampInitializationFuture_ = BIND(
            &TChaosLeaseManager::InitializeChaosLeaseWatcherTimestamps,
            MakeStrong(this))
            .AsyncVia(NRpc::TDispatcher::Get()->GetHeavyInvoker())
            .Run();
    }

    void OnStopLeading() override
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        TChaosAutomatonPart::OnStopLeading();

        if (ChaosLeaseWatcherTimestampInitializationFuture_) {
            ChaosLeaseWatcherTimestampInitializationFuture_.Cancel(
                TError("Chaos lease manager stopped leading"));
            ChaosLeaseWatcherTimestampInitializationFuture_.Reset();
        }

        ChaosLeasesWatcher_->Stop();
        ChaosLeaseTracker_->Stop();

        for (const auto& [chaosLeaseId, chaosLease] : ChaosLeaseMap_) {
            if (chaosLease->RemovePromise()) {
                auto error = TError(NRpc::EErrorCode::Unavailable, "Hydra peer has stopped");
                chaosLease->RemovePromise().TrySet(error);
                chaosLease->RemovePromise() = NewPromise<void>();
            }
        }
    }

    void DoRemoveChaosLease(TChaosLeaseId chaosLeaseId)
    {
        ChaosLeaseTracker_->UnregisterTransaction(chaosLeaseId);

        auto chaosLeaseHolder = ChaosLeaseMap_.Release(chaosLeaseId);
        chaosLeaseHolder->RemovePromise().Set();
        ChaosLeasesWatcher_->OnObjectRemoved(chaosLeaseId);
    }

    void TryRemoveLeaseBottomUp(TChaosLease* chaosLease)
    {
        for (auto nestedId : chaosLease->NestedLeaseIds()) {
            if (FindChaosLease(nestedId)) {
                YT_TLOG_DEBUG("Waiting for child lease to be removed before removing parent")
                    .With("ParentId", chaosLease->GetId())
                    .With("ChildId", nestedId);
                return;
            }
        }

        auto chaosLeaseId = chaosLease->GetId();
        auto parentId = chaosLease->GetParentId();

        YT_TLOG_DEBUG("Chaos lease removed after revoking all shortcuts")
            .With("ChaosLeaseId", chaosLeaseId)
            .With("ParentId", parentId);

        if (parentId) {
            auto* parent = GetChaosLeaseOrThrow(parentId);
            auto& nestedIds = parent->NestedLeaseIds();
            auto it = std::ranges::find(nestedIds, chaosLeaseId);
            YT_VERIFY(it != nestedIds.end());
            std::swap(*it, nestedIds.back());
            nestedIds.pop_back();
        }

        DoRemoveChaosLease(chaosLeaseId);

        if (parentId) {
            auto* parent = GetChaosLeaseOrThrow(parentId);
            if (parent->GetState() == EChaosLeaseState::RevokingShortcutsForRemoval &&
                parent->Coordinators().empty())
            {
                TryRemoveLeaseBottomUp(parent);
            }
        } else {
            CheckAllLeasesMigrated();
        }
    }

    void HandleChaosLeaseStateTransition(TChaosLease* chaosLease) override
    {
        auto reign = static_cast<EChaosReign>(GetCurrentMutationContext()->Request().Reign);

        if (chaosLease->GetState() == EChaosLeaseState::RevokingShortcutsForRemoval &&
            chaosLease->Coordinators().empty())
        {
            // COMPAT(gryzlov-ad)
            if (reign >= EChaosReign::ChaosLeaseRemoveLeaseOnlyAfterChildren) {
                TryRemoveLeaseBottomUp(chaosLease);
            } else {
                YT_TLOG_DEBUG("Chaos lease removed after revoking all shortcuts")
                    .With("ChaosObjectId", chaosLease->GetId());
                DoRemoveChaosLease(chaosLease->GetId());

                if (reign >= EChaosReign::RevokeChaosLeaseShortcutsOnMigration) {
                    CheckAllLeasesMigrated();
                }
            }
            return;
        }

        // COMPAT(osidorkin)
        if (reign >= EChaosReign::RevokeChaosLeaseShortcutsOnMigration) {
            if (chaosLease->GetState() == EChaosLeaseState::RevokingShortcutsForMigration &&
                chaosLease->Coordinators().empty())
            {
                TChaosLease* rootLease;
                // COMPAT(gryzlov-ad)
                if (reign < EChaosReign::ChaosLeaseEnabledValidationDuringGet) {
                    rootLease = chaosLease->IsRoot()
                        ? chaosLease
                        : GetChaosLeaseOrThrowWithValidate(chaosLease->GetRootId());
                } else {
                    rootLease = chaosLease->IsRoot()
                        ? chaosLease
                        : GetChaosLeaseOrThrow(chaosLease->GetRootId());
                }

                // TODO(osidorkin): Can do this more optimally if some extra data is stored inside lease object.
                std::vector<TChaosLease*> traversedLeases;
                TraverseLeaseSubtree(rootLease, &traversedLeases);
                for (const auto* nestedLease : traversedLeases) {
                    if (!nestedLease->Coordinators().empty()) {
                        return;
                    }
                }

                MigrateChaosLeases(traversedLeases);
                return;
            }
        }
    }

    void TraverseLeaseSubtree(TChaosLease* chaosLease, std::vector<TChaosLease*>* traversedLeases) const
    {
        traversedLeases->push_back(chaosLease);
        for (int index = std::ssize(*traversedLeases) - 1; index < std::ssize(*traversedLeases); ++index) {
            auto* chaosLease = (*traversedLeases)[index];

            for (auto nestedChaosLeaseId : chaosLease->NestedLeaseIds()) {
                auto* nestedChaosLease = GetChaosLease(nestedChaosLeaseId);

                traversedLeases->push_back(nestedChaosLease);
            }
        }
    }

    void MigrateAllChaosLeasesOld()
    {
        THashSet<TChaosLeaseId> seenRoots;
        std::vector<TChaosLease*> currentBatch;

        for (auto* chaosLease : GetValuesSortedByKey(ChaosLeaseMap_)) {
            if (chaosLease->IsRoot()) {
                InsertOrCrash(seenRoots, chaosLease->GetId());
                TraverseLeaseSubtree(chaosLease, &currentBatch);

                if (std::ssize(currentBatch) >= Config_->MaxMigrationBatchSize) {
                    MigrateChaosLeases(std::exchange(currentBatch, {}));
                }
            }
        }

        if (!currentBatch.empty()) {
            MigrateChaosLeases(std::move(currentBatch));
        }
    }

    void MigrateAllChaosLeases()
    {
        // COMPAT(osidorkin)
        if (auto reign = static_cast<EChaosReign>(GetCurrentMutationContext()->Request().Reign);
            reign < EChaosReign::RevokeChaosLeaseShortcutsOnMigration)
        {
            MigrateAllChaosLeasesOld();
            return;
        }

        const auto& chaosManager = Slot_->GetChaosManager();

        auto chaosLeases = GetValuesSortedByKey(ChaosLeaseMap_);
        EraseIf(chaosLeases, [] (const TChaosLease* lease) {
            return !lease->IsNormalState();
        });

        chaosManager->RevokeShortcuts(TRange<TChaosObjectBase*>(
            reinterpret_cast<TChaosObjectBase**>(chaosLeases.data()),
            chaosLeases.size()));
        for (auto* chaosLease : chaosLeases) {
            chaosLease->SetState(EChaosLeaseState::RevokingShortcutsForMigration);
        }

        // NB: Chaos leases with active shortcuts will receive a hive message from the coordinators about
        // revocation, but for leases without coordinators and children HandleChaosLeaseStateTransition will never be triggered.
        for (auto* chaosLease : chaosLeases) {
            if (chaosLease->IsRoot() && chaosLease->Coordinators().empty()) {
                HandleChaosLeaseStateTransition(chaosLease);
            }
        }
    }

    void MigrateChaosLeases(const std::vector<TChaosLease*>& chaosLeases)
    {
        YT_VERIFY(HasMutationContext());

        NChaosNode::NProto::TReqMigrateChaosLeases req;

        for (const auto* chaosLease : chaosLeases) {
            YT_TLOG_DEBUG("Migrating chaos lease to the sibling cell")
                .With("ChaosLeaseId", chaosLease->GetId());

            auto protoChaosLease = req.add_chaos_leases();
            ToProto(protoChaosLease->mutable_chaos_lease_id(), chaosLease->GetId());
            if (auto reign = static_cast<EChaosReign>(GetCurrentMutationContext()->Request().Reign);
                reign >= EChaosReign::FixParentIdDuringChaosLeaseMigration)
            {
                ToProto(protoChaosLease->mutable_parent_chaos_lease_id(), chaosLease->GetParentId());
            }
            protoChaosLease->set_timeout(ToProto(chaosLease->GetTimeout()));
            ToProto(protoChaosLease->mutable_root_chaos_lease_id(), chaosLease->GetRootId());

            for (auto nestedLeaseId : chaosLease->NestedLeaseIds()) {
                ToProto(protoChaosLease->add_nested_chaos_lease_ids(), nestedLeaseId);
            }
        }

        auto destinationCellId = GetKnownSiblingCellIdOrThrow();
        const auto& hiveManager = Slot_->GetHiveManager();
        auto mailbox = hiveManager->GetOrCreateCellMailbox(destinationCellId);
        hiveManager->PostMessage(mailbox, req);

        // COMPAT(osidorkin)
        if (auto reign = static_cast<EChaosReign>(GetCurrentMutationContext()->Request().Reign);
            reign >= EChaosReign::RevokeChaosLeaseShortcutsOnMigration)
        {
            std::vector<std::pair<TChaosObjectId, TCellId>> migratedLeases;
            migratedLeases.reserve(chaosLeases.size());
            for (auto* chaosLease : chaosLeases) {
                migratedLeases.emplace_back(chaosLease->GetId(), destinationCellId);
                ChaosLeaseMap_.Remove(chaosLease->GetId());
            }

            ChaosLeasesWatcher_->OnObjectsMigrated(migratedLeases);

            CheckAllLeasesMigrated();
        }
    }

    void CheckAllLeasesMigrated()
    {
        // COMPAT(osidorkin)
        auto reign = static_cast<EChaosReign>(GetCurrentMutationContext()->Request().Reign);
        YT_VERIFY(reign >= EChaosReign::RevokeChaosLeaseShortcutsOnMigration);

        if (State_ == EChaosLeaseManagerState::Disabling && ChaosLeaseMap_.empty()) {
            MakeStateTransition(EChaosLeaseManagerState::Disabling, EChaosLeaseManagerState::Disabled);
        }
    }

    void MakeStateTransition(EChaosLeaseManagerState expectedCurrentState, EChaosLeaseManagerState nextState) override
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        if (State_ != expectedCurrentState) {
            ThrowForbiddenStateTransition(State_, nextState, expectedCurrentState);
        }

        auto siblingCellId = GetKnownSiblingCellIdOrThrow();

        YT_TLOG_INFO("Changing chaos lease manager state")
            .With("CurrentState", State_)
            .With("NextState", nextState);

        switch (State_) {
            case EChaosLeaseManagerState::Enabling:
                YT_VERIFY(nextState == EChaosLeaseManagerState::Enabled);

                ChaosLeaseTracker_->Start();
                break;

            case EChaosLeaseManagerState::Disabling: {
                YT_VERIFY(nextState == EChaosLeaseManagerState::Disabled);

                NChaosNode::NProto::TReqSetState req;
                req.set_next_state(ToProto(EChaosLeaseManagerState::Enabled));
                req.set_expected_current_state(ToProto(EChaosLeaseManagerState::Enabling));
                const auto& hiveManager = Slot_->GetHiveManager();
                auto mailbox = hiveManager->GetOrCreateCellMailbox(siblingCellId);
                hiveManager->PostMessage(mailbox, req);

                Clear();
                break;
            }

            case EChaosLeaseManagerState::Enabled: {
                YT_VERIFY(nextState == EChaosLeaseManagerState::Disabling);

                ChaosLeaseTracker_->Stop();

                NChaosNode::NProto::TReqSetState req;
                req.set_next_state(ToProto(EChaosLeaseManagerState::Enabling));
                req.set_expected_current_state(ToProto(EChaosLeaseManagerState::Disabled));
                const auto& hiveManager = Slot_->GetHiveManager();
                auto mailbox = hiveManager->GetOrCreateCellMailbox(siblingCellId);
                hiveManager->PostMessage(mailbox, req);

                bool hasChaosLeases = false;
                // COMPAT(osidorkin)
                auto reign = static_cast<EChaosReign>(GetCurrentMutationContext()->Request().Reign);
                if (reign >= EChaosReign::RevokeChaosLeaseShortcutsOnMigration &&
                    reign < EChaosReign::WaitForChaosLeaseRemovalBeforeDisabling)
                {
                    for (const auto& [_, chaosLease] : ChaosLeaseMap_) {
                        if (chaosLease->IsNormalState()) {
                            hasChaosLeases = true;
                            break;
                        }
                    }
                }

                MigrateAllChaosLeases();
                State_ = nextState;

                // COMPAT(shamteev)
                if (reign >= EChaosReign::WaitForChaosLeaseRemovalBeforeDisabling) {
                    hasChaosLeases = !ChaosLeaseMap_.empty();
                }

                if (!hasChaosLeases) {
                    MakeStateTransition(EChaosLeaseManagerState::Disabling, EChaosLeaseManagerState::Disabled);
                }

                return;
            }

            case EChaosLeaseManagerState::Disabled:
                YT_VERIFY(nextState == EChaosLeaseManagerState::Enabling);
                break;
        }

        State_ = nextState;
    }

    void HydraCreateChaosLease(
        const TCtxCreateChaosLeasePtr& context,
        NChaosClient::NProto::TReqCreateChaosLease* request,
        NChaosClient::NProto::TRspCreateChaosLease* response)
    {
        ValidateEnabledState();

        auto chaosLeaseId = GenerateNewChaosLeaseId();
        auto timeout = FromProto<TDuration>(request->timeout());
        auto parentId = FromProto<TChaosLeaseId>(request->parent_id());

        auto chaosLeaseHolder = std::make_unique<TChaosLease>(chaosLeaseId);
        chaosLeaseHolder->SetState(EChaosLeaseState::Normal);
        if (parentId) {
            auto parent = GetChaosLeaseOrThrow(parentId);

            if (parent->GetState() == EChaosLeaseState::RevokingShortcutsForRemoval) {
                THROW_ERROR_EXCEPTION("Failed to create chaos lease since its parent is being removed")
                    .With("parent_chaos_lease_id", parentId);
            }

            chaosLeaseHolder->SetParentId(parentId);
            chaosLeaseHolder->SetRootId(parent->GetRootId() ? parent->GetRootId() : parentId);
            parent->NestedLeaseIds().push_back(chaosLeaseId);
        }

        chaosLeaseHolder->SetTimeout(timeout);
        auto* chaosLease = ChaosLeaseMap_.Insert(chaosLeaseId, std::move(chaosLeaseHolder));

        if (IsLeader()) {
            ChaosLeaseTracker_->RegisterTransaction(
                chaosLeaseId,
                parentId,
                timeout,
                std::nullopt,
                BIND(&TChaosLeaseManager::OnLeaseExpired, MakeWeak(this))
                    .Via(Slot_->GetEpochAutomatonInvoker()));
        }

        YT_TLOG_DEBUG("Created chaos lease")
            .With("LeaseId", chaosLeaseId);

        const auto& chaosManager = Slot_->GetChaosManager();
        chaosManager->GrantShortcuts(chaosLease, chaosManager->CoordinatorCellIds(), NullTimestamp);

        ToProto(response->mutable_chaos_lease_id(), chaosLeaseId);

        if (context) {
            context->AnnotateResponse()
                .With("ChaosLeaseId", chaosLeaseId);
        }

        ChaosLeasesWatcher_->RegisterObject(
            chaosLeaseId,
            chaosLease->ConvertToClientLease(),
            NullTimestamp);
    }

    void OnLeaseExpired(TChaosLeaseId chaosLeaseId)
    {
        NChaosClient::NProto::TReqRemoveChaosLease request;
        ToProto(request.mutable_chaos_lease_id(), chaosLeaseId);
        auto mutation = CreateMutation(HydraManager_, request);

        YT_UNUSED_FUTURE(mutation->Commit());
    }

    void HydraRemoveChaosLease(
        const TCtxRemoveChaosLeasePtr& /*context*/,
        NChaosClient::NProto::TReqRemoveChaosLease* request,
        NChaosClient::NProto::TRspRemoveChaosLease* /*response*/)
    {
        ValidateEnabledState();

        auto rootChaosLeaseId = FromProto<TChaosLeaseId>(request->chaos_lease_id());
        auto* rootChaosLease = GetChaosLeaseOrThrow(rootChaosLeaseId);

        if (rootChaosLease->GetState() == EChaosLeaseState::RevokingShortcutsForRemoval) {
            return;
        }

        std::vector<TChaosLease*> chaosLeases;
        TraverseLeaseSubtree(rootChaosLease, &chaosLeases);
        for (auto* chaosLease : chaosLeases) {
            chaosLease->SetState(EChaosLeaseState::RevokingShortcutsForRemoval);
        }

        const auto& chaosManager = Slot_->GetChaosManager();
        chaosManager->RevokeShortcuts(TRange<TChaosObjectBase*>(
            reinterpret_cast<TChaosObjectBase**>(chaosLeases.data()),
            chaosLeases.size()));

        // NB: Chaos leases with active shortcuts will receive a hive message from the coordinators about
        // revocation, but for leases without coordinators HandleChaosLeaseStateTransition will never be triggered.
        for (auto* chaosLease : chaosLeases) {
            if (chaosLease->Coordinators().empty()) {
                HandleChaosLeaseStateTransition(chaosLease);
            }
        }
    }

    std::vector<IChaosLeasesWatcher::TSnapshot> ConvertNodeLeasesToClientLeasesForWatcher() const
    {
        std::vector<IChaosLeasesWatcher::TSnapshot> convertedLeases;
        convertedLeases.reserve(ChaosLeaseMap_.GetSize());
        for (const auto& [leaseId, lease] : ChaosLeaseMap_) {
            convertedLeases.push_back(IChaosLeasesWatcher::TSnapshot{
                .ObjectId = leaseId,
                .Object = lease->ConvertToClientLease(),
                .CacheTimestamp = NullTimestamp,
            });
        }

        return convertedLeases;
    }

    void InitializeChaosLeaseWatcherTimestamps()
    {
        while (true) {
            auto timestampOrError = WaitFor(
                Slot_->GetTimestampProvider()->GenerateTimestamps());
            if (timestampOrError.IsOK()) {
                auto timestamp = timestampOrError.Value();
                YT_TLOG_DEBUG("Initialized chaos lease watcher timestamps")
                    .With("Timestamp", timestamp);
                ChaosLeasesWatcher_->AdvanceObjectCacheTimestamps(timestamp);
                return;
            }

            YT_TLOG_DEBUG("Failed to generate timestamp for chaos lease watcher; retrying")
                .With(timestampOrError);
            TDelayedExecutor::WaitForDuration(ChaosLeaseWatcherTimestampRetryPeriod);
        }
    }

    TChaosLeaseId GenerateNewChaosLeaseId()
    {
        return MakeChaosLeaseId(Slot_->GenerateId(EObjectType::ChaosLease));
    }

    ICompositeMapServicePtr CreateOrchidService()
    {
        return CreateCompositeMapService()
            ->AddChild("internal", IYPathService::FromMethod(
                &TChaosLeaseManager::BuildInternalOrchid,
                MakeWeak(this))
                ->Via(Slot_->GetAutomatonInvoker()))
            ->AddChild("chaos_leases", TChaosLeaseOrchidService::Create(
                MakeWeak(this),
                Slot_->GetGuardedAutomatonInvoker()));
    }

    void BuildInternalOrchid(IYsonConsumer* consumer) const
    {
        BuildYsonFluently(consumer)
            .BeginMap()
                .Item("state").Value(CamelCaseToUnderscoreCase(ToString(State_)))
            .EndMap();
    }

    TCellId GetKnownSiblingCellIdOrThrow()
    {
        const auto& chaosManager = Slot_->GetChaosManager();
        auto siblingChaosCellTag = GetSiblingChaosCellTag(CellTagFromId(Slot_->GetCellId()));
        for (const auto& cellId : chaosManager->CoordinatorCellIds()) {
            if (CellTagFromId(cellId) == siblingChaosCellTag) {
                return cellId;
            }
        }

        THROW_ERROR_EXCEPTION("Sibling cell %v is not found",
            siblingChaosCellTag);
    }

    void ValidateEnabledState() const override
    {
        if (State_ != EChaosLeaseManagerState::Enabled) {
            ThrowCellIsNotEnabled(State_);
        }
    }

    bool IsEvenCellTag() const
    {
        return CellTagFromId(Slot_->GetCellId()).Underlying() % 2 == 0;
    }

    void BuildChaosLeaseOrchidYson(TChaosLease* chaosLease, IYsonConsumer* consumer)
    {
        auto lastPingTime = NConcurrency::WaitFor(ChaosLeaseTracker_->GetLastPingTime(chaosLease->GetId()))
            .ValueOrThrow();

        BuildYsonFluently(consumer)
            .BeginMap()
                .Item("chaos_lease_id").Value(chaosLease->GetId())
                .Item("state").Value(chaosLease->GetState())
                .Item("coordinators").DoMapFor(chaosLease->Coordinators(), [] (TFluentMap fluent, const auto& pair) {
                    fluent
                        .Item(ToString(pair.first)).Value(pair.second.State);
                })
                .Item("timeout").Value(chaosLease->GetTimeout())
                .Item("parent_id").Value(chaosLease->GetParentId())
                .Item("root_id").Value(chaosLease->GetRootId())
                .Item("last_ping_time").Value(lastPingTime)
                .Item("nested_lease_ids").Value(chaosLease->NestedLeaseIds())
            .EndMap();
    }
};

DEFINE_ENTITY_MAP_ACCESSORS(TChaosLeaseManager, ChaosLease, TChaosLease, ChaosLeaseMap_);

////////////////////////////////////////////////////////////////////////////////

IChaosLeaseManagerPtr CreateChaosLeaseManager(
    TChaosLeaseManagerConfigPtr config,
    IChaosSlotPtr slot,
    IBootstrap* bootstrap)
{
    return New<TChaosLeaseManager>(
        std::move(config),
        slot,
        bootstrap);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NChaosNode
