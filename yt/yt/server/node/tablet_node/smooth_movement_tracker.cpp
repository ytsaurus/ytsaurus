#include "smooth_movement_tracker.h"

#include "automaton.h"
#include "config.h"
#include "serialize.h"
#include "sorted_dynamic_store.h"
#include "store_manager.h"
#include "tablet.h"

#include <yt/yt/server/lib/tablet_node/config.h>

#include <yt/yt/server/lib/tablet_node/proto/tablet_manager.pb.h>

#include <yt/yt/server/lib/tablet_server/proto/tablet_manager.pb.h>

#include <yt/yt/server/lib/hive/helpers.h>
#include <yt/yt/server/lib/hive/hive_manager.h>
#include <yt/yt/server/lib/hive/persistent_mailbox_state_cookie.h>

namespace NYT::NTabletNode {

using namespace NConcurrency;
using namespace NHiveServer;
using namespace NHydra;
using namespace NObjectClient;
using namespace NProto;
using namespace NTableClient;

////////////////////////////////////////////////////////////////////////////////

/*!
    Smooth movement tracker guides tablets through various smooth movement stages.
  The journey of each tablet is mostly linear with small variations. Stage can
  be changed by one of the following signals:
    - internal decision of the tablet (e.g. all transactions have finished);
    - Hive message from the sibling servant.

    Internal decisions are made by the |CheckTablet| method which is called whenever
  something has been done to the tablet. It may be called both in or out of the mutation
  context. If stage should be changed then the appropriate mutation is scheduled
  and the corresponding flag |StageChangeScheduled| is set. Hive stage change requests
  are applied immediately. Note that all stages are persistent, while |StageChangeScheduled|
  flag is transient.

    Tablet can participate in one of two roles, source or target. Roles never change
  during a certain movement process (of course, when one movement has finished
  its target may later participate in another movement as source).

    Initially, target is mounted with TargetAllocated stage and source transits to
  TargetAllocated stage upon |TReqStartSmoothMovement| message from master. Further
  transition descriptions follow.

    Legend of the first column:
  R - reads, W - writes, C - compactions (tablet stores update)
  S - allowed at source, T - allowed at target, - - allowed at neither


  RWC  SOURCE                                       TARGET

  SSS
  SS-  (*) TargetAllocated                          (*) TargetAllocated
  SS-   *  * tablet stores update is forbidden       *  * no reads, no writes
  SS-   *                                            *
  SS-   *  - wait until no tablet store update       *
  SS-   *    is prepared                             *
  SS-   *                                            *
  S--  (*) WaitingForLocksBeforeActivation           *
  S--   *  * write to tablet is forbidden            *
  S--   *                                            *
  S--   *  - wait until all persistent and           *
  S--   *  - transient transactions finish           *
  S--   *                                            *
  SSS  (*) TargetActivated                           *
  SSS   *  * tablet stores update is allowed         *
  SSS   *                                            *
  SSS   *        TReqReplicateTabletContent          *
  SSS   * ----------------------------------------> (*) TargetActivated
  SSS   *                                            *  * tablet stores update is forbidden
  SSS   *                                            *  * reads and writes are forbidden
  SSS   *                                            *  * tablet stores update is forbidden
  SSS   *                                            *
  SSS   *                                            *  - wait until common dynamic stores are flushed
  SSS   *                                            *
  SSS   *       TReqChangeSmoothMovementStage       (*) ServantSwitchRequested
  SS-  (*) ServantSwitchRequested <----------------- *
  SS-   *  * tablet stores update is forbidden       *
  SS-   *                                            *
  SS-   *  - wait until no tablet store update       *
  SS-   *    is prepared                             *
  SS-   *                                            *
  S--  (*) WaitingForLocksBeforeSwitch               *
  S--   *  * write to tablet is forbidden            *
  S--   *                                            *
  S--   *  - wait until all persistent and           *
  S--   *  - transient transactions finish           *
  S--   *                                            *
  ---  (*) ServantSwitched                           *
  ---   *  * read is forbidden, source is effectively*
  ---   *    outdated from this moment and will be   *
  ---   *    forcefully unmounted soon. All requests *
  ---   *    fail with a certain code so that client *
  ---   *    will resend them to target              *
  ---   *                                            *
  ---   *  - send TReqSwitchServant to master        *
  ---   *  - send TReqSwitchServant to sibling,      *
  ---   *    containing master avenue endpoint cookie*
  ---   *                                            *
  ---   *        TReqSwitchServant                   *
  TTT   * ----------------------------------------> (*) ServantSwitched
  TTT   *                                            *  * start accepting reads, writes and compactions
  TTT   *                                            *  * target is the main servant from this moment
  TTT   *                                            *
  TTT   *                                            *  - send deallocation request to master.
  TTT   *                                            *

 */
class TSmoothMovementTracker
    : public TTabletAutomatonPart
    , public ISmoothMovementTracker
{
public:
    TSmoothMovementTracker(
        ISmoothMovementTrackerHostPtr host,
        NHydra::ISimpleHydraManagerPtr hydraManager,
        NHydra::TCompositeAutomatonPtr automaton,
        IInvokerPtr automatonInvoker)
        : TTabletAutomatonPart(
            host->GetCellId(),
            std::move(hydraManager),
            std::move(automaton),
            std::move(automatonInvoker),
            /*mutationForwarder*/ nullptr)
        , Host_(std::move(host))
    {
        RegisterMethod(BIND_NO_PROPAGATE(&TSmoothMovementTracker::HydraStartSmoothMovement, Unretained(this)));
        RegisterMethod(BIND_NO_PROPAGATE(&TSmoothMovementTracker::HydraAbortSmoothMovement, Unretained(this)));
        RegisterMethod(BIND_NO_PROPAGATE(&TSmoothMovementTracker::HydraChangeSmoothMovementStage, Unretained(this)));
        RegisterMethod(BIND_NO_PROPAGATE(&TSmoothMovementTracker::HydraSwitchServant, Unretained(this)));
    }

    void CheckTablet(TTablet* tablet) override
    {
        if (!IsLeader()) {
            return;
        }

        auto& movementData = tablet->SmoothMovementData();
        if (movementData.GetRole() == ESmoothMovementRole::None) {
            return;
        }

        YT_TLOG_DEBUG("Smooth movement tracker observes tablet")
            .With(tablet->GetLoggingTags())
            .With("Role", movementData.GetRole())
            .With("Stage", movementData.GetStage());

        if (movementData.GetStageChangeScheduled()) {
            return;
        }

        if (movementData.GetStage() == tablet->GetSettings().MountConfig->Testing.PauseAtSmoothMovementStage) {
            return;
        }

        if (ApplyTestingDelayBeforeStageChange(tablet)) {
            return;
        }

        std::optional<ESmoothMovementStage> newStage;
        TError fatalError;

        auto checkNoUnfinishedTransactions = [&] {
            const auto& tabletWriteManager = tablet->GetTabletWriteManager();
            if (!tabletWriteManager->HasUnfinishedPersistentTransactions() &&
                !tabletWriteManager->HasUnfinishedTransientTransactions())
            {
                return TError();
            }

            auto transactionIds = tabletWriteManager->GetAffectingTransactionIds();
            YT_TLOG_ALERT("Tablet has unfinished transactions on smooth movement stage change request")
                .With(tablet->GetLoggingTags())
                .With("Stage", movementData.GetStage())
                .With("TransactionIds", transactionIds);

            return TError("Invariant check failed: tablet has unfinished transactions on stage change");
        };

        if (movementData.GetRole() == ESmoothMovementRole::Source) {
            switch (movementData.GetStage()) {
                case ESmoothMovementStage::TargetAllocated: {
                    if (tablet->GetStoresUpdatePreparedTransactionId()) {
                        return;
                    }

                    newStage = ESmoothMovementStage::WaitingForLocksBeforeActivation;
                    break;
                }

                case ESmoothMovementStage::WaitingForLocksBeforeActivation: {
                    if (tablet->GetTotalTabletLockCount() > 0) {
                        return;
                    }

                    if (auto error = checkNoUnfinishedTransactions(); !error.IsOK()) {
                        fatalError = std::move(error);
                        break;
                    }

                    newStage = ESmoothMovementStage::TargetActivated;
                    break;
                }

                case ESmoothMovementStage::ServantSwitchRequested: {
                    if (tablet->GetStoresUpdatePreparedTransactionId()) {
                        return;
                    }

                    newStage = ESmoothMovementStage::WaitingForLocksBeforeSwitch;
                    break;
                }

                case ESmoothMovementStage::WaitingForLocksBeforeSwitch: {
                    if (tablet->GetTotalTabletLockCount() > 0) {
                        return;
                    }

                    if (auto error = checkNoUnfinishedTransactions(); !error.IsOK()) {
                        fatalError = std::move(error);
                        break;
                    }

                    newStage = ESmoothMovementStage::ServantSwitched;
                    break;
                }

                default:
                    break;
            }
        } else if (movementData.GetRole() == ESmoothMovementRole::Target) {
            switch (movementData.GetStage()) {
                case ESmoothMovementStage::TargetActivated:
                    if (!movementData.CommonDynamicStoreIds().empty()) {
                        return;
                    }

                    if (TInstant::Now() - movementData.GetLastStageChangeTime() <
                        GetDynamicConfig()->PreloadWaitTimeout)
                    {
                        // NB: It may be rather slow to traverse all chunks upon each CheckTablet
                        // call since this method is called on all transaction commits.
                        // Maybe should optimize and store accumulated preload statistics in tablet.
                        auto preloadStatistics = tablet->ComputePreloadStatistics();
                        if (preloadStatistics.PendingStoreCount > 0 ||
                            preloadStatistics.FailedStoreCount > 0)
                        {
                            YT_TLOG_DEBUG("Target servant is not fully preloaded, will not initiate switch")
                                .With(tablet->GetLoggingTags())
                                .With("PendingStoreCount", preloadStatistics.PendingStoreCount)
                                .With("FailedStoreCount", preloadStatistics.FailedStoreCount);

                            return;
                        }
                    }

                    newStage = ESmoothMovementStage::ServantSwitchRequested;

                    break;

                case ESmoothMovementStage::ServantSwitched:
                    newStage = ESmoothMovementStage::SourceDeactivationRequested;
                    break;

                default:
                    break;
            }
        }

        if (newStage) {
            YT_TLOG_DEBUG("Scheduling smooth movement stage change")
                .With(tablet->GetLoggingTags())
                .With("Role", movementData.GetRole())
                .With("OldStage", movementData.GetStage())
                .With("NewStage", *newStage);

            movementData.SetStageChangeScheduled(true);

            TReqChangeSmoothMovementStage req;
            ToProto(req.mutable_tablet_id(), tablet->GetId());
            req.set_mount_revision(ToProto(tablet->GetMountRevision()));
            req.set_expected_stage(ToProto(movementData.GetStage()));
            req.set_new_stage(ToProto(*newStage));

            auto mutation = CreateMutation(HydraManager_, req);
            YT_UNUSED_FUTURE(mutation->CommitAndLog(Logger)
                .Apply(BIND([this, this_ = MakeStrong(this)] (const TErrorOr<TMutationResponse>& error) {
                    if (!error.IsOK()) {
                        YT_TLOG_WARNING("Failed to commit smooth movement stage change mutation")
                            .With(error);
                    }
                })));
        } else if (!fatalError.IsOK()) {
            YT_TLOG_DEBUG("Invariant check failed on stage change, aborting smooth movement")
                .With(tablet->GetLoggingTags())
                .With("Role", movementData.GetRole())
                .With("Stage", movementData.GetStage());

            movementData.SetStageChangeScheduled(true);

            TReqAbortSmoothMovement req;
            ToProto(req.mutable_tablet_id(), tablet->GetId());
            req.set_mount_revision(ToProto(tablet->GetMountRevision()));
            ToProto(req.mutable_error(), fatalError);

            auto mutation = CreateMutation(HydraManager_, req);
            YT_UNUSED_FUTURE(mutation->CommitAndLog(Logger)
                .Apply(BIND([this, this_ = MakeStrong(this)] (const TErrorOr<TMutationResponse>& error) {
                    if (!error.IsOK()) {
                        YT_TLOG_WARNING("Failed to commit smooth movement abort mutation")
                            .With(error);
                    }
                })));
        }
    }

    void OnGotReplicatedContent(TTablet* tablet) override
    {
        ChangeSmoothMovementStage(
            tablet,
            ESmoothMovementStage::TargetAllocated,
            ESmoothMovementStage::TargetActivated);
    }

    void ValidateAgainstUnimplementedFeatures() const override
    {
        std::vector<std::string> reasons;

        constexpr int ExpectedMutationHandlerCount = 75;
        if (Automaton_->GetRegisteredMethodCount() != ExpectedMutationHandlerCount) {
            reasons.push_back(Format(
                "new mutation handler registered (ExpectedCount: %v, ActualCount: %v)",
                ExpectedMutationHandlerCount,
                Automaton_->GetRegisteredMethodCount()));
        }

        auto validateProto = [&] (
            const ::google::protobuf::Descriptor* descriptor,
            int fieldCount,
            int reservedFieldCount)
        {
            if (descriptor->field_count() != fieldCount) {
                reasons.push_back(Format(
                    "field count mismatch in protobuf (Name: %v, "
                    "ExpectedCount: %v, ActualCount: %v)",
                    descriptor->name(),
                    fieldCount,
                    descriptor->field_count()));
            }

            int actualReservedFieldCount = 0;
            for (int index = 0; index < descriptor->reserved_range_count(); ++index) {
                const auto* range = descriptor->reserved_range(index);
                actualReservedFieldCount += range->end - range->start;
            }

            if (actualReservedFieldCount != reservedFieldCount) {
                reasons.push_back(Format(
                    "reserved field count mismatch in protobuf (Name: %v, "
                    "ExpectedCount: %v, ActualCount: %v)",
                    descriptor->name(),
                    reservedFieldCount,
                    actualReservedFieldCount));
            }
        };

        validateProto(NProto::TReqMountTablet::GetDescriptor(),            31, 5);
        validateProto(NProto::TReplicatableTabletContent::GetDescriptor(), 13, 0);
        validateProto(NProto::TEssentialTabletContent::GetDescriptor(),     8, 0);
        validateProto(NProto::TChunkViewDescriptor::GetDescriptor(),        5, 0);
        validateProto(NProto::TAddStoreDescriptor::GetDescriptor(),         6, 0);
        validateProto(NProto::TAddHunkChunkDescriptor::GetDescriptor(),     2, 0);
        validateProto(NProto::TTableReplicaDescriptor::GetDescriptor(),     8, 0);
        validateProto(NProto::TTableSettings::GetDescriptor(),             11, 0);
        validateProto(NProto::TReqWriteRows::GetDescriptor(),              20, 1);
        validateProto(NProto::TReqWriteDelayedRows::GetDescriptor(),       11, 0);
        validateProto(NProto::TReqAlterTableReplica::GetDescriptor(),       6, 0);

        /*
           Essential parts of smooth tablet movement:
             - Tablet content replication. Most of persistent data is sent to a
               target servant at once. If you send a new portion of data to a
               tablet in TReqMountTablet and want it to be replicated then
               likely it should go into TReplicatableTabletContent.

               Two relevant parts of code:
               - TTabletManager::PrepareReplicateTabletContentRequest
                 Populated at source servant. May throw on unsupported features.
               - HydraReplicateTabletContent
                 Executed at target servant. Must not throw.

            - Mutation forwarding. Most mutations (particularly those affecting
              a single tablet) are forwarded to a target servant via an avenue
              channel. Roughly speaking, if your mutation does something simple
              with a single tablet, it should be forwarded. To to do, use
              RegisterForwardedMethod instead of RegisterMethod and ensure that
              the mutation protobuf has a |tablet_id| field.

              Some mutations (e.g. TReqWriteRows) are forwarded in a different
              manner.

              If your mutation affects multiple tablets, probably it should be
              forwarded in a complicated way. See use cases of
              MaybeForwardMutationToSiblingServant for details.

            It is also recommended to write an integration test. Typically it
            looks like this:

                create_table_and_fill_with_new_data()

                # Create tablet action, initiate smooth movement and
                # replicate content. Relevant mutations are now forwarded.
                with SmoothMovementHelper("//tmp/t").forwarding_context():
                    issue_new_mutations_that_should_be_forwarded()

                # Smooth movement finishes with the context.
                check_that_everything_is_ok_with_moved_tablet()

            When you've done, feel free to modify the constants that lead to
            this message.
         */

        YT_TLOG_FATAL_UNLESS(
            reasons.empty(),
            "Please ensure that the added persistent feature works well with smooth "
            "tablet movement; refer to the place of code where this message is located "
            "to see all necessary requirements")
            .With("Reasons", reasons);
    }

    void OnReignChanged(TReign previousReign) override
    {
        auto* mutationContext = GetCurrentMutationContext();
        YT_TLOG_DEBUG("Smooth movement tracker detects reign change, aborting all movements")
            .With("PreviousReign", previousReign)
            .With("MutationReign", mutationContext->Request().Reign)
            .With("CurrentReign", GetCurrentReign());

        TError error("Smooth movement rejected on tablet reign change: %v -> %v",
            previousReign,
            mutationContext->Request().Reign);
        for (const auto& [id, tablet] : Host_->Tablets()) {
            RejectMovement(tablet, error);
        }
    }

    void OnLeaderActive() noexcept override
    {
        for (const auto& [tabletId, tablet] : Host_->Tablets()) {
            const auto& movementData = tablet->SmoothMovementData();
            auto stage = movementData.GetStage();

            if (movementData.GetRole() == ESmoothMovementRole::Source &&
                (stage == ESmoothMovementStage::WaitingForLocksBeforeActivation ||
                    stage == ESmoothMovementStage::WaitingForLocksBeforeSwitch))
            {
                AbortAllTransactions(tablet);
            }
        }
    }

private:
    const ISmoothMovementTrackerHostPtr Host_;

    void HydraStartSmoothMovement(TReqStartSmoothMovement* request)
    {
        auto tabletId = FromProto<TTabletId>(request->tablet_id());
        auto* tablet = Host_->FindTablet(tabletId);
        if (!tablet) {
            return;
        }

        auto sourceMountRevision = FromProto<NHydra::TRevision>(request->source_mount_revision());
        auto targetMountRevision = FromProto<NHydra::TRevision>(request->target_mount_revision());

        if (sourceMountRevision != tablet->GetMountRevision()) {
            return;
        }

        auto targetCellId = FromProto<TTabletCellId>(request->target_cell_id());

        auto& movementData = tablet->SmoothMovementData();
        movementData.SetRole(ESmoothMovementRole::Source);
        movementData.SetSiblingCellId(targetCellId);
        movementData.SetStage(ESmoothMovementStage::TargetAllocated);
        movementData.SetLastStageChangeTime(TInstant::Now());
        movementData.SetSiblingMountRevision(targetMountRevision);
        movementData.SetReign(GetCurrentMutationEffectiveReign());

        auto& runtimeData = tablet->RuntimeData()->SmoothMovementData;
        runtimeData.Role = ESmoothMovementRole::Source;
        YT_VERIFY(runtimeData.IsActiveServant.load());
        runtimeData.SiblingServantCellId.Store(targetCellId);
        runtimeData.SiblingServantMountRevision.store(targetMountRevision);

        auto selfEndpointId = FromProto<TAvenueEndpointId>(request->source_avenue_endpoint_id());
        auto siblingEndpointId = GetSiblingAvenueEndpointId(selfEndpointId);
        movementData.SetSiblingAvenueEndpointId(siblingEndpointId);
        Host_->RegisterSiblingTabletAvenue(siblingEndpointId, targetCellId);

        if (request->has_dynamic_store_id()) {
            auto reason = EDynamicStoreIdReservationReason::SmoothMovement;
            tablet->PushDynamicStoreIdToPool(
                FromProto<TStoreId>(request->dynamic_store_id()),
                reason);

            if (auto reservedCount = tablet->ReservedDynamicStoreIdCount()[reason]; reservedCount > 1) {
                YT_TLOG_ALERT("Too many reserved dynamic stores on smooth movement start")
                    .With(tablet->GetLoggingTags())
                    .With("Count", reservedCount);
                while (reservedCount-- > 1) {
                    tablet->ReleaseReservedDynamicStoreId(EDynamicStoreIdReservationReason::SmoothMovement);
                }
            }
        }

        YT_TLOG_DEBUG("Smooth tablet movement started")
            .With(tablet->GetLoggingTags())
            .With("TargetCellId", targetCellId);

        CheckTablet(tablet);
    }

    void HydraAbortSmoothMovement(TReqAbortSmoothMovement* request)
    {
        auto tabletId = FromProto<TTabletId>(request->tablet_id());
        auto* tablet = Host_->FindTablet(tabletId);
        if (!tablet) {
            return;
        }

        auto mountRevision = FromProto<TRevision>(request->mount_revision());
        // COMPAT(ifsmirnov): remove check against null revision.
        if (mountRevision && mountRevision != tablet->GetMountRevision()) {
            YT_TLOG_DEBUG("Mount revision mismatch on smooth movement abort request, ignored")
                .With(tablet->GetLoggingTags())
                .With("ExpectedMountRevision", mountRevision)
                .With("ActualMountRevision", tablet->GetMountRevision());
            return;
        }

        YT_VERIFY(tablet->IsActiveServant());

        const auto& movementData = tablet->SmoothMovementData();

        if (movementData.GetRole() == ESmoothMovementRole::None) {
            // This is fine because abort request may come when the movement had already finished.
            YT_TLOG_DEBUG("Attempted to abort smooth movement when it is not in progress")
                .With(tablet->GetLoggingTags());
            return;
        }

        auto error = FromProto<TError>(request->error());
        DoAbortSmoothMovement(tablet, error);

        if (IsHiveMutation()) {
            auto initiator = GetHiveMutationSenderId() == movementData.GetSiblingAvenueEndpointId()
                ? "sibling servant"
                : "master";

            YT_TLOG_DEBUG("Smooth tablet movement aborted by direct request")
                .With(tablet->GetLoggingTags())
                .With("Initiator", initiator);
        } else {
            YT_TLOG_DEBUG("Smooth tablet movement aborted")
                .With(tablet->GetLoggingTags())
                .With(error);
        }
    }

    void HydraChangeSmoothMovementStage(NProto::TReqChangeSmoothMovementStage* request)
    {
        YT_VERIFY(HasHydraContext());

        auto tabletId = FromProto<TTabletId>(request->tablet_id());
        auto mountRevision = FromProto<TRevision>(request->mount_revision());
        auto expectedStage = FromProto<ESmoothMovementStage>(request->expected_stage());
        auto newStage = FromProto<ESmoothMovementStage>(request->new_stage());

        auto* tablet = Host_->FindTablet(tabletId);
        if (!tablet) {
            return;
        }

        if (IsHiveMutation()) {
            auto senderId = GetHiveMutationSenderId();
            YT_VERIFY(IsAvenueEndpointType(TypeFromId(senderId)));

            auto expectedSenderId = tablet->SmoothMovementData().GetSiblingAvenueEndpointId();

            if (senderId != expectedSenderId) {
                YT_TLOG_ALERT("Got smooth movement stage change request from invalid sender, ignored")
                    .With(tablet->GetLoggingTags())
                    .With("ExpectedSenderId", expectedSenderId)
                    .With("ActualSenderId", senderId);
                return;
            }
        }

        if (mountRevision != tablet->GetMountRevision()) {
            YT_TLOG_ALERT("Invalid mount revision on smooth movement stage change request, ignored")
                .With(tablet->GetLoggingTags())
                .WithFormat("ExpectedMountRevision", "%x", mountRevision)
                .WithFormat("ActualMountRevision", "%x", tablet->GetMountRevision())
                .With("ExpectedStage", expectedStage)
                .With("NewStage", newStage);
            return;
        }

        ChangeSmoothMovementStage(tablet, expectedStage, newStage);
    }

    void HydraSwitchServant(NProto::TReqSwitchServant* request)
    {
        YT_VERIFY(HasHydraContext());

        auto tabletId = FromProto<TTabletId>(request->tablet_id());
        auto mountRevision = FromProto<TRevision>(request->mount_revision());

        auto* tablet = Host_->FindTablet(tabletId);
        if (!tablet) {
            return;
        }

        // NB: This is probably an overkill check since this mutation is only send as an avenue
        // message to the target servant and the only one communicating with it is the source servant.
        if (mountRevision != tablet->GetMountRevision()) {
            YT_TLOG_ALERT("Invalid mount revision on servant switch request, ignored")
                .With(tablet->GetLoggingTags())
                .With("ExpectedMountRevision", tablet->GetMountRevision())
                .With("ActualMountRevision", mountRevision);
            return;
        }

        YT_VERIFY(tablet->SmoothMovementData().GetRole() == ESmoothMovementRole::Target);

        auto masterEndpointId = FromProto<TAvenueEndpointId>(request->master_avenue_endpoint_id());
        auto mailboxCookie = FromProto<TPersistentMailboxStateCookie>(request->master_mailbox_cookie());

        auto inFlightTime = TInstant::Now() - FromProto<TInstant>(request->sending_time());

        if (!IsRecovery()) {
            tablet->GetTableProfiler()->GetSmoothMovementCounters()->SwitchTime.Record(inFlightTime);
        }

        YT_TLOG_DEBUG("Got servant switch request")
            .With(tablet->GetLoggingTags())
            .With("MasterAvenueEndpointId", masterEndpointId)
            .With("FirstOutcomingMessageId", mailboxCookie.FirstOutcomingMessageId)
            .With("InFlightTime", inFlightTime);

        {
            // NB: This is a possible situation. It may be nice to have explicit logs
            // in the unfortunate case of debugging any compat issues.
            auto mutationReign = GetCurrentMutationEffectiveReign();
            auto currentReign = static_cast<ETabletReign>(GetCurrentReign());
            auto reignAtStart = tablet->SmoothMovementData().GetReign();
            if (mutationReign != currentReign || reignAtStart != currentReign) {
                YT_TLOG_DEBUG("Servant switch request came from the servant with different reign")
                    .With(tablet->GetLoggingTags())
                    .With("TargetReignAtStart", reignAtStart)
                    .With("CurrentReign", currentReign)
                    .With("MutationReign", mutationReign);
            }
        }

        // NB: There are no backing stores on the target servant. To ensure that no conflicts are lost, sync the transient timestamp.
        tablet->ResetTransientConflictHorizonTimestamp();

        tablet->SetMasterAvenueEndpointId(masterEndpointId);
        Host_->RegisterMasterAvenue(tabletId, masterEndpointId, std::move(mailboxCookie));
        YT_VERIFY(!tablet->RuntimeData()->SmoothMovementData.IsActiveServant.load());
        tablet->RuntimeData()->SmoothMovementData.IsActiveServant.store(true);

        ChangeSmoothMovementStage(
            tablet,
            ESmoothMovementStage::ServantSwitchRequested,
            ESmoothMovementStage::ServantSwitched);

        if (auto& promise = tablet->SmoothMovementData().TargetActivationPromise()) {
            YT_TLOG_DEBUG("Setting target servant activation promise")
                .With(tablet->GetLoggingTags());
            promise.TrySet();
        }

        tablet->UpdateUnflushedTimestamp();
    }

    void ChangeSmoothMovementStage(
        TTablet* tablet,
        ESmoothMovementStage expectedStage,
        ESmoothMovementStage newStage)
    {
        YT_VERIFY(HasHydraContext());

        auto& movementData = tablet->SmoothMovementData();

        auto tags = NLogging::TLoggingTagList()
            .Add(tablet->GetLoggingTags())
            .With("Role", movementData.GetRole())
            .WithFormat("Change", "%v -> %v", expectedStage, newStage)
            .With("CurrentStage", movementData.GetStage());

        if (movementData.GetStage() != expectedStage) {
            YT_TLOG_DEBUG("Expected stage mismatch on smooth movement stage change request, ignored")
                .With(tags);
            return;
        }

        if (movementData.GetRole() == ESmoothMovementRole::None) {
            YT_TLOG_DEBUG("Smooth movement stage change request received by a tablet not participating in smooth movement, ignored")
                .With(tags);
            return;
        }

        auto timeInStage = TInstant::Now() - movementData.GetLastStageChangeTime();

        if (!IsRecovery() && movementData.GetRole() == ESmoothMovementRole::Source) {
            tablet->GetTableProfiler()->GetSmoothMovementCounters()->StageTime[expectedStage]
                .Record(timeInStage);
        }

        YT_TLOG_DEBUG("Changing smooth movement stage")
            .With(tags)
            .With("TimeInStage", timeInStage);

        movementData.SetStage(newStage);
        movementData.SetStageChangeScheduled(false);
        movementData.SetLastStageChangeTime(TInstant::Now());

        auto role = movementData.GetRole();

        if (role == ESmoothMovementRole::Source) {
            ChangeStageAtSource(tablet, expectedStage, newStage);
        } else if (role == ESmoothMovementRole::Target) {
            ChangeStageAtTarget(tablet, expectedStage, newStage);
        } else {
            YT_ABORT();
        }

        Host_->UpdateTabletSnapshot(tablet);

        NTabletServer::NProto::TReqReportSmoothMovementProgress req;
        ToProto(req.mutable_tablet_id(), tablet->GetId());
        req.set_mount_revision(ToProto(tablet->GetMountRevision()));
        req.set_stage(ToProto(newStage));
        Host_->PostMasterMessage(tablet, req, /*forceCellMailbox*/ true);

        CheckTablet(tablet);
    }

    bool ShouldRotateStoreOnTargetActivation(TTablet* tablet) const
    {
        // TODO(ifsmirnov): YT-17388 - frozen tablets.
        if (!tablet->GetActiveStore()) {
            return false;
        }

        if (tablet->IsPhysicallySorted()) {
            // We cannot reliably check that sorted dynamic store
            // is empty with regard to persistent state.
            return true;
        } else {
            return !tablet->GetActiveStore()->IsEmpty();
        }
    }

    void AbortAllTransactionsChecked(
        TTabletId tabletId,
        TAvenueEndpointId siblingEndpointId,
        ESmoothMovementStage stage)
    {
        auto* tablet = Host_->FindTablet(tabletId);
        if (!tablet) {
            return;
        }

        const auto& movementData = tablet->SmoothMovementData();
        if (movementData.GetStage() != stage || movementData.GetSiblingAvenueEndpointId() != siblingEndpointId) {
            return;
        }

        AbortAllTransactions(tablet);
    }

    void AbortAllTransactions(TTablet* tablet)
    {
        YT_VERIFY(tablet->SmoothMovementData().GetRole() == ESmoothMovementRole::Source);

        YT_TLOG_DEBUG("Tablet approaches smooth movement barrier, aborting all affecting transactions")
            .With(tablet->GetLoggingTags())
            .With("Stage", tablet->SmoothMovementData().GetStage());

        Host_->AbortAllTransactions(tablet);
    }

    void ChangeStageAtSource(
        TTablet* tablet,
        ESmoothMovementStage expectedStage,
        ESmoothMovementStage newStage)
    {
        YT_VERIFY(HasHydraContext());

        auto& movementData = tablet->SmoothMovementData();

        if (newStage == ESmoothMovementStage::WaitingForLocksBeforeActivation ||
            newStage == ESmoothMovementStage::WaitingForLocksBeforeSwitch)
        {
            if (IsLeader()) {
                auto delay = GetDynamicConfig()->BarrierTransactionAbortDelay;

                if (delay > TDuration::Zero()) {
                    YT_TLOG_DEBUG("Tablet approaches smooth movement barrier, transaction abort scheduled")
                        .With(tablet->GetLoggingTags())
                        .With("Stage", newStage)
                        .With("Delay", delay);
                    TDelayedExecutor::Submit(
                        BIND(
                            &TSmoothMovementTracker::AbortAllTransactionsChecked,
                            MakeWeak(this),
                            tablet->GetId(),
                            movementData.GetSiblingAvenueEndpointId(),
                            newStage),
                        delay,
                        tablet->GetEpochAutomatonInvoker());
                } else {
                    AbortAllTransactions(tablet);
                }
            }

            movementData.InitializeLockBarrierFuture();
        }

        auto validateNoUnfinishedTransactions = [&] {
            const auto& tabletWriteManager = tablet->GetTabletWriteManager();
            if (tabletWriteManager->HasUnfinishedPersistentTransactions() ||
                tabletWriteManager->HasUnfinishedTransientTransactions())
            {
                YT_TLOG_FATAL("Tablet has unfinished transactions on smooth movement stage change")
                    .With(tablet->GetLoggingTags())
                    .With("HasTransientTransactions", tabletWriteManager->HasUnfinishedTransientTransactions())
                    .With("HasPersistentTransactions", tabletWriteManager->HasUnfinishedPersistentTransactions())
                    .With("TransactionIds", tabletWriteManager->GetAffectingTransactionIds());
            }
        };

        switch (newStage) {
            case ESmoothMovementStage::WaitingForLocksBeforeActivation:
                YT_VERIFY(expectedStage == ESmoothMovementStage::TargetAllocated);
                break;

            case ESmoothMovementStage::TargetActivated: {
                YT_VERIFY(expectedStage == ESmoothMovementStage::WaitingForLocksBeforeActivation);
                YT_VERIFY(tablet->GetTotalTabletLockCount() == 0);

                validateNoUnfinishedTransactions();

                int availableDynamicStoreCount = tablet->GetUnreservedDynamicStoreIdCount();
                availableDynamicStoreCount += MaybeReleaseReservedDynamicStore(tablet);

                if (ShouldRotateStoreOnTargetActivation(tablet)) {
                    if (const auto& store = tablet->GetActiveStore();
                        store->IsSorted() && store->AsSortedDynamic()->GetLockCount() > 0)
                    {
                        YT_TLOG_ALERT("Active store has locks when smooth movement rotation is requested")
                            .With(tablet->GetLoggingTags())
                            .With("StoreId", store->GetId())
                            .With("LockCount", store->AsSortedDynamic()->GetLockCount());

                        // TODO(ifsmirnov): replace with YT_LOG_FATAL since logs may be transient and we cannot safely
                        // reject movement.

                        // COMPAT(ifsmirnov)
                        if (static_cast<ETabletReign>(GetCurrentMutationContext()->Request().Reign) >=
                            ETabletReign::SmoothMovementOrdered)
                        {
                            RejectMovement(
                                tablet,
                                TError(
                                    "Active store has locks when smooth movement rotation "
                                    "is requested")
                                    .With("store_id", store->GetId()));
                            break;
                        }
                    }

                    if (tablet->GetSettings().MountConfig->EnableDynamicStoreRead &&
                        availableDynamicStoreCount == 0)
                    {
                        YT_TLOG_DEBUG("Cannot rotate store on smooth movement request, no dynamic store was provided and pool is empty")
                            .With(tablet->GetLoggingTags());
                        RejectMovement(
                            tablet,
                            TError("Cannot rotate store, dynamic store id pool is empty"));
                        break;
                    }

                    tablet->GetStoreManager()->Rotate(
                        /*createNewStore*/ true,
                        NLsm::EStoreRotationReason::None,
                        /*allowEmptyStore*/ true);
                }

                SendReplicateTabletContentRequest(tablet);

                break;
            }

            case ESmoothMovementStage::ServantSwitchRequested:
                YT_VERIFY(expectedStage == ESmoothMovementStage::TargetActivated);
                break;

            case ESmoothMovementStage::WaitingForLocksBeforeSwitch:
                YT_VERIFY(expectedStage == ESmoothMovementStage::ServantSwitchRequested);
                break;

            case ESmoothMovementStage::ServantSwitched: {
                YT_VERIFY(expectedStage == ESmoothMovementStage::WaitingForLocksBeforeSwitch);

                validateNoUnfinishedTransactions();

                YT_TLOG_DEBUG("Posting servant switch message")
                    .With(tablet->GetLoggingTags())
                    .With("CellId", Host_->GetCellId());

                // Send message to master.
                {
                    NTabletServer::NProto::TReqSwitchServant req;
                    ToProto(req.mutable_tablet_id(), tablet->GetId());
                    req.set_source_mount_revision(ToProto(tablet->GetMountRevision()));
                    req.set_target_mount_revision(ToProto(movementData.GetSiblingMountRevision()));
                    Host_->PostMasterMessage(tablet, req);
                }

                // Send message to sibling servant.
                {
                    TReqSwitchServant req;
                    ToProto(req.mutable_tablet_id(), tablet->GetId());
                    req.set_mount_revision(ToProto(movementData.GetSiblingMountRevision()));

                    auto masterEndpointId = tablet->GetMasterAvenueEndpointId();
                    tablet->SetMasterAvenueEndpointId({});
                    tablet->RuntimeData()->SmoothMovementData.IsActiveServant.store(false);

                    ToProto(req.mutable_master_avenue_endpoint_id(), masterEndpointId);
                    auto mailboxCookie = Host_->UnregisterMasterAvenue(masterEndpointId);
                    ToProto(req.mutable_master_mailbox_cookie(), mailboxCookie);

                    req.set_sending_time(ToProto(GetCurrentMutationContext()->GetTimestamp()));

                    Host_->PostAvenueMessage(
                        movementData.GetSiblingAvenueEndpointId(),
                        req);
                }

                tablet->SetSnapshotEvictionTimeout(GetDynamicConfig()->SourceTabletSnapshotEvictionTimeout);

                break;
            }

            default:
                YT_ABORT();
        }

        if (expectedStage == ESmoothMovementStage::WaitingForLocksBeforeActivation ||
            expectedStage == ESmoothMovementStage::WaitingForLocksBeforeSwitch)
        {
            if (auto& promise = movementData.LockBarrierPromise()) {
                YT_TLOG_DEBUG("Setting source servant lock barrier promise")
                    .With(tablet->GetLoggingTags())
                    .WithFormat("StageChange", "%v -> %v", expectedStage, newStage);
                promise.TrySet();
            }
        }
    }

    void ChangeStageAtTarget(
        TTablet* tablet,
        ESmoothMovementStage expectedStage,
        ESmoothMovementStage newStage)
    {
        YT_VERIFY(HasHydraContext());

        auto& movementData = tablet->SmoothMovementData();

        switch (newStage) {
            case ESmoothMovementStage::TargetActivated:
                YT_VERIFY(expectedStage == ESmoothMovementStage::TargetAllocated);
                break;

            case ESmoothMovementStage::ServantSwitchRequested: {
                YT_VERIFY(expectedStage == ESmoothMovementStage::TargetActivated);

                TReqChangeSmoothMovementStage req;
                ToProto(req.mutable_tablet_id(), tablet->GetId());
                req.set_mount_revision(ToProto(movementData.GetSiblingMountRevision()));
                req.set_expected_stage(ToProto(ESmoothMovementStage::TargetActivated));
                req.set_new_stage(ToProto(ESmoothMovementStage::ServantSwitchRequested));

                Host_->PostAvenueMessage(
                    movementData.GetSiblingAvenueEndpointId(),
                    req);
                break;
            }

            case ESmoothMovementStage::ServantSwitched:
                YT_VERIFY(expectedStage == ESmoothMovementStage::ServantSwitchRequested);
                break;

            case ESmoothMovementStage::SourceDeactivationRequested: {
                YT_VERIFY(expectedStage == ESmoothMovementStage::ServantSwitched);

                NTabletServer::NProto::TReqDeallocateServant req;
                ToProto(req.mutable_tablet_id(), tablet->GetId());
                req.set_auxiliary_mount_revision(ToProto(movementData.GetSiblingMountRevision()));
                Host_->PostMasterMessage(tablet, req);

                Host_->UnregisterSiblingTabletAvenue(
                    movementData.GetSiblingAvenueEndpointId());

                movementData = {};
                tablet->RuntimeData()->SmoothMovementData.Reset();

                break;
            }

            default:
                YT_ABORT();
        }
    }

    void RejectMovement(TTablet* tablet, const TError& error) override
    {
        YT_VERIFY(HasHydraContext());

        const auto& movementData = tablet->SmoothMovementData();

        if (movementData.GetRole() == ESmoothMovementRole::None) {
            return;
        }

        if (movementData.GetRole() == ESmoothMovementRole::Source) {
            if (!tablet->IsActiveServant()) {
                // At this point tablet has already been successfully moved.
                return;
            }

            YT_TLOG_DEBUG("Smooth movement rejected")
                .With(tablet->GetLoggingTags())
                .With("Role", movementData.GetRole())
                .With("Stage", movementData.GetStage())
                .With(error);

            DoAbortSmoothMovement(tablet, error);
        } else {
            switch (movementData.GetStage()) {
                case ESmoothMovementStage::TargetAllocated:
                case ESmoothMovementStage::TargetActivated: {
                    YT_TLOG_DEBUG("Smooth movement rejected, sending abort message to source")
                        .With(tablet->GetLoggingTags())
                        .With("Role", movementData.GetRole())
                        .With("Stage", movementData.GetStage())
                        .With(error);

                    TReqAbortSmoothMovement request;
                    ToProto(request.mutable_tablet_id(), tablet->GetId());
                    ToProto(request.mutable_error(), error);
                    Host_->PostAvenueMessage(movementData.GetSiblingAvenueEndpointId(), request);
                    break;
                }

                default:
                    YT_TLOG_DEBUG("Cannot reject smooth movement: too late")
                        .With(tablet->GetLoggingTags())
                        .With("Role", movementData.GetRole())
                        .With("Stage", movementData.GetStage());
                    break;
            }
        }
    }

    void SendReplicateTabletContentRequest(TTablet* tablet)
    {
        try {
            auto request = Host_->PrepareReplicateTabletContentRequest(tablet);

            const auto& movementData = tablet->SmoothMovementData();

            YT_TLOG_DEBUG("Sending replicate tablet content request")
                .With(tablet->GetLoggingTags())
                .With("StoreCount", request.replicatable_content().stores().size())
                .With("UnflushedDynamicStoreIds", movementData.CommonDynamicStoreIds());

            Host_->PostAvenueMessage(movementData.GetSiblingAvenueEndpointId(), request);
        } catch (const std::exception& e) {
            RejectMovement(tablet, e);
        }
    }

    void DoAbortSmoothMovement(TTablet* tablet, const TError& error)
    {
        auto& movementData = tablet->SmoothMovementData();

        MaybeReleaseReservedDynamicStore(tablet);

        Host_->UnregisterSiblingTabletAvenue(
            movementData.GetSiblingAvenueEndpointId(),
            /*allowDestructionInMessageToSelf*/ true);

        movementData = {};
        tablet->RuntimeData()->SmoothMovementData.Reset();

        NTabletServer::NProto::TReqReportSmoothMovementAborted rsp;
        ToProto(rsp.mutable_tablet_id(), tablet->GetId());
        ToProto(rsp.mutable_error(), error);
        Host_->PostMasterMessage(tablet, rsp);
    }

    int MaybeReleaseReservedDynamicStore(TTablet* tablet)
    {
        auto reason = EDynamicStoreIdReservationReason::SmoothMovement;

        int reservedCount = tablet->ReservedDynamicStoreIdCount()[reason];
        if (reservedCount > 1) {
            YT_TLOG_ALERT("Too many reserved dynamic stores for smooth movement on releasement attempt")
                .With(tablet->GetLoggingTags())
                .With("Count", reservedCount);

        }

        if (reservedCount >= 1) {
            tablet->ReleaseReservedDynamicStoreId(reason);
            return 1;
        } else {
            return 0;
        }
    }

    bool ApplyTestingDelayBeforeStageChange(TTablet* tablet)
    {
        const auto& movementData = tablet->SmoothMovementData();

        auto testingConfig = GetDynamicConfig()->Testing;
        const auto& map = movementData.GetRole() == ESmoothMovementRole::Source
            ? testingConfig->DelayAfterStageAtSource
            : testingConfig->DelayAfterStageAtTarget;

        auto it = map.find(movementData.GetStage());
        if (it == map.end()) {
            return false;
        }

        auto delay = it->second;
        auto allowedTime = movementData.GetLastStageChangeTime() + delay;
        auto now = TInstant::Now();

        if (now >= allowedTime) {
            return false;
        }

        YT_TLOG_DEBUG("Smooth movement stage change delayed for testing purposes")
            .With(tablet->GetLoggingTags())
            .With("Role", movementData.GetRole())
            .With("Stage", movementData.GetStage())
            .With("RemainingTime", allowedTime - now);

        TDelayedExecutor::Submit(
            BIND([this, this_ = MakeStrong(this), tabletId = tablet->GetId()] {
                if (auto* tablet = Host_->FindTablet(tabletId)) {
                    CheckTablet(tablet);
                }
            }),
            allowedTime - now,
            AutomatonInvoker_);

        return true;
    }

    TSmoothMovementTrackerDynamicConfigPtr GetDynamicConfig() const
    {
        return Host_->GetDynamicConfig()->SmoothMovementTracker;
    }
};

////////////////////////////////////////////////////////////////////////////////

ISmoothMovementTrackerPtr CreateSmoothMovementTracker(
    ISmoothMovementTrackerHostPtr host,
    NHydra::ISimpleHydraManagerPtr hydraManager,
    NHydra::TCompositeAutomatonPtr automaton,
    IInvokerPtr automatonInvoker)
{
    return New<TSmoothMovementTracker>(
        std::move(host),
        std::move(hydraManager),
        std::move(automaton),
        std::move(automatonInvoker));
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NTabletNode
