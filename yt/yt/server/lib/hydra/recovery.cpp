#include "recovery.h"

#include "changelog_discovery.h"
#include "changelog_download.h"
#include "changelog_store_helpers.h"
#include "config.h"
#include "decorated_automaton.h"
#include "hydra_service_proxy.h"
#include "snapshot_discovery.h"
#include "snapshot_download.h"
#include "state_hash_checker.h"
#include "helpers.h"
#include "changelog.h"
#include "snapshot.h"

#include <yt/yt/ytlib/election/cell_manager.h>
#include <yt/yt/ytlib/election/config.h>

#include <yt/yt/ytlib/hydra/proto/hydra_manager.pb.h>
#include <yt/yt/ytlib/hydra/hydra_service_proxy.h>

#include <yt/yt/core/concurrency/scheduler.h>

#include <yt/yt/core/profiling/timing.h>

#include <yt/yt/core/rpc/response_keeper.h>

namespace NYT::NHydra {

using namespace NRpc;
using namespace NElection;
using namespace NConcurrency;
using namespace NHydra::NProto;
using namespace NTracing;

////////////////////////////////////////////////////////////////////////////////

TRecovery::TRecovery(
    TDistributedHydraManagerConfigPtr config,
    const TDistributedHydraManagerOptions& options,
    const TDistributedHydraManagerDynamicOptions& dynamicOptions,
    TDecoratedAutomatonPtr decoratedAutomaton,
    IChangelogStorePtr changelogStore,
    ISnapshotStorePtr snapshotStore,
    TStateHashCheckerPtr stateHashChecker,
    IResponseKeeperPtr responseKeeper,
    TEpochContext* epochContext,
    TReachableState targetState,
    i64 loggedSequenceNumber,
    bool isLeader,
    NLogging::TLogger logger)
    : Config_(std::move(config))
    , Options_(options)
    , DynamicOptions_(dynamicOptions)
    , DecoratedAutomaton_(std::move(decoratedAutomaton))
    , ChangelogStore_(std::move(changelogStore))
    , SnapshotStore_(std::move(snapshotStore))
    , StateHashChecker_(std::move(stateHashChecker))
    , ResponseKeeper_(std::move(responseKeeper))
    , EpochContext_(epochContext)
    , TargetState_(targetState)
    , TargetLoggedSequenceNumber_(loggedSequenceNumber)
    , IsLeader_(isLeader)
    , Logger(std::move(logger))
{
    YT_VERIFY(Config_);
    YT_VERIFY(DecoratedAutomaton_);
    YT_VERIFY(ChangelogStore_);
    YT_VERIFY(SnapshotStore_);
    YT_VERIFY(EpochContext_);
    YT_VERIFY(TargetLoggedSequenceNumber_ >= TargetState_.SequenceNumber);
    YT_ASSERT_INVOKER_THREAD_AFFINITY(EpochContext_->EpochSystemAutomatonInvoker, AutomatonThread);
}

void TRecovery::DoRun()
{
    YT_ASSERT_THREAD_AFFINITY(ControlThread);
    TTraceContextGuard traceContextGuard(TTraceContext::NewRoot("Recovery"));

    auto epochContext = EpochContext_;

    auto currentState = DecoratedAutomaton_->GetReachableState();
    if (currentState > TargetState_) {
        // NB: YT-14934, rollback is possible at followers but not at leaders.
        if (IsLeader_) {
            YT_TLOG_FATAL("Current automaton state is greater than target state during leader recovery")
                .With("CurrentState", currentState)
                .With("TargetState", TargetState_);
        } else {
            DecoratedAutomaton_->ResetState();
            THROW_ERROR_EXCEPTION("Error recovering to state %v: current automaton state %v is greater",
                TargetState_,
                currentState);
        }
    }

    YT_TLOG_INFO("Running recovery")
        .With("CurrentState", currentState)
        .With("TargetState", TargetState_);

    auto failedChangelogOnlyRecovery = false;

    if (TargetState_.SequenceNumber - currentState.SequenceNumber < Config_->MaxSequenceNumberGapForChangelogOnlyRecovery) {
        try {
            YT_TLOG_INFO("Sequence number gap is small enough to recover only from changelogs");
            RecoverFromCurrentStateUsingChangelog(currentState.SegmentId);
        } catch (std::exception& ex) {
            YT_TLOG_INFO("Failed to recover only from changelog, will use snapshot recovery")
                .With(ex);
            currentState = DecoratedAutomaton_->GetReachableState();
            failedChangelogOnlyRecovery = true;
        }
        if (!failedChangelogOnlyRecovery) {
            YT_TLOG_INFO("Recovered from changelog only")
                .With("CurrentState", DecoratedAutomaton_->GetReachableState());
            FinishRecovery();
            return;
        }
    }

    int snapshotId = InvalidSegmentId;
    if (TargetState_.SegmentId > currentState.SegmentId) {
        auto snapshotParamsOrError = WaitFor(DiscoverLatestSnapshot(Config_, epochContext->CellManager));
        THROW_ERROR_EXCEPTION_IF_FAILED(snapshotParamsOrError, "Error computing the latest snapshot id");
        auto localLatestSnapshotId = WaitFor(SnapshotStore_->GetLatestSnapshotId())
            .ValueOrThrow();
        snapshotId = std::max(snapshotParamsOrError.Value().SnapshotId, localLatestSnapshotId);
    }

    int initialChangelogId;
    if (snapshotId > currentState.SegmentId) {
        // Load the snapshot.
        YT_TLOG_INFO("Checking if snapshot is needed for recovery")
            .With("CurrentState", currentState)
            .With("SnapshotId", snapshotId);

        YT_VERIFY(snapshotId != InvalidSegmentId);

        auto createAndOpenReaderOrThrow = [&] {
            auto reader = SnapshotStore_->CreateReader(snapshotId);
            WaitFor(reader->Open())
                .ThrowOnError();
            return reader;
        };

        ISnapshotReaderPtr snapshotReader;
        try {
            snapshotReader = createAndOpenReaderOrThrow();
        } catch (const TErrorException& ex) {
            if (ex.Error().FindMatching(NHydra::EErrorCode::NoSuchSnapshot)) {
                YT_TLOG_INFO("Snapshot is missing, attempting to download")
                    .With("SnapshotId", snapshotId)
                    .With(ex);
                WaitFor(DownloadSnapshot(
                    Config_,
                    Options_,
                    epochContext->CellManager,
                    SnapshotStore_,
                    snapshotId,
                    Logger))
                    .ThrowOnError();
                snapshotReader = createAndOpenReaderOrThrow();
            } else {
                YT_TLOG_INFO("Failed to open snapshot")
                    .With("SnapshotId", snapshotId)
                    .With(ex);
                throw;
            }
        } catch (const std::exception& ex) {
            YT_TLOG_INFO("Failed to open snapshot")
                .With("SnapshotId", snapshotId)
                .With(ex);
            throw;
        }

        auto snapshotMeta = snapshotReader->GetParams().Meta;
        auto snapshotRandomSeed = snapshotMeta.random_seed();
        auto snapshotSequenceNumber = snapshotMeta.sequence_number();
        auto snapshotStateHash = snapshotMeta.state_hash();
        auto snapshotTimestamp = FromProto<TInstant>(snapshotMeta.timestamp());
        // COMPAT(aleksandra-zh)
        auto snapshotSegmentId = snapshotMeta.last_segment_id();
        if (!snapshotSegmentId) {
            snapshotSegmentId = snapshotId;
        }
        auto snapshotRecordId = snapshotMeta.last_record_id();
        auto snapshotLastMutationTerm = snapshotMeta.last_mutation_term();
        auto snapshotLastMutationReign = snapshotMeta.last_mutation_reign();
        auto snapshotReadOnly = snapshotMeta.read_only();
        // COMPAT(h0pless): HydraLogicalClock. Remove the default value.
        auto logicalTime = YT_OPTIONAL_FROM_PROTO(snapshotMeta, logical_time, TLogicalTime)
            .value_or(TLogicalTime(0));
        // COMPAT(h0pless): HydraLogicalRecordId. Remove the default value.
        auto lastLogicalRecordId = YT_OPTIONAL_FROM_PROTO(snapshotMeta, last_logical_record_id, int)
            .value_or(snapshotRecordId);

        YT_VERIFY(snapshotSegmentId >= currentState.SegmentId);
        YT_VERIFY(snapshotSequenceNumber >= currentState.SequenceNumber);

        YT_TLOG_INFO("Snapshot opened")
            .With("SnapshotSegmentId", snapshotSegmentId)
            .With("SnapshotSequenceNumber", snapshotSequenceNumber)
            .With("ReadOnly", snapshotReadOnly);

        if (snapshotSegmentId == currentState.SegmentId && snapshotSequenceNumber == currentState.SequenceNumber) {
            YT_TLOG_INFO("No need to use snapshot for recovery");
        } else {
            YT_TLOG_INFO("Using snapshot for recovery")
                .With("SnapshotSegmentId", snapshotSegmentId)
                .With("SnapshotSequenceNumber", snapshotSequenceNumber);

            TReachableState snapshotReachableState(snapshotSegmentId, snapshotSequenceNumber);
            if (snapshotReachableState > TargetState_) {
                YT_TLOG_ALERT_AND_THROW("Attempting to recover from snapshot with a state greater than target state")
                    .With("SnapshotReachableState", snapshotReachableState)
                    .With("TargetState", TargetState_);
            }

            if (ResponseKeeper_) {
                ResponseKeeper_->Stop();
            }

            auto automatonVersion = TAutomatonVersion(snapshotSegmentId, snapshotRecordId, lastLogicalRecordId);
            auto future = BIND(&TDecoratedAutomaton::LoadSnapshot, DecoratedAutomaton_)
                .AsyncVia(epochContext->EpochSystemAutomatonInvoker)
                .Run(snapshotId,
                    snapshotLastMutationTerm,
                    snapshotLastMutationReign,
                    automatonVersion,
                    snapshotSequenceNumber,
                    snapshotReadOnly,
                    snapshotRandomSeed,
                    snapshotStateHash,
                    snapshotTimestamp,
                    logicalTime,
                    TCausalTime(snapshotMeta.has_causal_time() ? snapshotMeta.causal_time() : snapshotSequenceNumber),
                    snapshotReader,
                    /*prepareState*/ true);
            WaitFor(future)
                .ThrowOnError();
        }

        initialChangelogId = snapshotId;
    } else {
        if (failedChangelogOnlyRecovery) {
            THROW_ERROR_EXCEPTION("Failed to recover from state %v using either changelog or snapshot", currentState);
        }

        // Recover using changelogs only.
        YT_TLOG_INFO("Not using snapshots for recovery")
            .With("CurrentState", currentState)
            .With("SnapshotId", snapshotId);
        initialChangelogId = currentState.SegmentId;
    }

    RecoverFromCurrentStateUsingChangelog(initialChangelogId);
    FinishRecovery();
}

void TRecovery::RecoverFromCurrentStateUsingChangelog(int changelogId)
{
    auto isPersistenceEnabled = IsPersistenceEnabled(EpochContext_->CellManager, Options_);

    // Shortcut for observer startup.
    // XXX(babenko)
    if (TargetState_ == TReachableState() && !isPersistenceEnabled) {
        return;
    }

    YT_TLOG_INFO("Replaying changelogs")
        .With("TargetState", TargetState_)
        .WithFormat("ChangelogIds", "%v-%v", changelogId, TargetState_.SegmentId);

    while (changelogId <= TargetState_.SegmentId) {
        YT_TLOG_INFO("Opening changelog")
            .With("ChangelogId", changelogId);

        auto changelog = WaitFor(ChangelogStore_->TryOpenChangelog(changelogId))
            .ValueOrThrow();

        if (changelog) {
            YT_TLOG_INFO("Changelog opened")
                .With("ChangelogId", changelogId);
        } else {
            if (!isPersistenceEnabled) {
                THROW_ERROR_EXCEPTION("Changelog %v is missing", changelogId);
            }

            // Leader can miss a changelog if we are recovering to snapshot version.

            YT_TLOG_INFO("Changelog is missing and will be created")
                .With("ChangelogId", changelogId);

            changelog = WaitFor(ChangelogStore_->CreateChangelog(changelogId, /*meta*/ {}))
                .ValueOrThrow();
        }

        if (!IsLeader_ && isPersistenceEnabled) {
            SyncChangelog(changelog);
        }

        ReplayChangelog(changelog, TargetState_.SequenceNumber);

        ++changelogId;
        WaitFor(changelog->Close())
            .ThrowOnError();
    }
}

void TRecovery::FinishRecovery()
{
    auto isPersistenceEnabled = IsPersistenceEnabled(EpochContext_->CellManager, Options_);

    if (!IsLeader_ && isPersistenceEnabled) {
        int latestChangelogId = ChangelogStore_->GetLatestChangelogIdOrThrow();
        for (int changelogIdToTruncate = latestChangelogId; changelogIdToTruncate > TargetState_.SegmentId; --changelogIdToTruncate) {
            auto errorOrChangelogToTruncate = WaitFor(ChangelogStore_->TryOpenChangelog(changelogIdToTruncate));
            if (!errorOrChangelogToTruncate.IsOK()) {
                YT_TLOG_INFO("Error opening changelog")
                    .With("ChangelogId", changelogIdToTruncate);
                continue;
            }
            auto changelogToTruncate = errorOrChangelogToTruncate
                .ValueOrThrow();
            if (!changelogToTruncate) {
                YT_TLOG_INFO("No such changelog")
                    .With("ChangelogId", changelogIdToTruncate);
                continue;
            }

            if (changelogToTruncate->GetRecordCount() > 0) {
                int retainedRecordCount = 0;
                // Changelog rotation does not wait for the leader to apply mutations,
                // so acknowledged records may belong to later changelogs.
                if (TargetLoggedSequenceNumber_ > TargetState_.SequenceNumber) {
                    auto header = WaitFor(ReadFirstMutationFromChangelog(changelogToTruncate))
                        .ValueOrThrow()
                        .first;
                    YT_VERIFY(header.term() <= EpochContext_->Term);
                    if (header.term() == EpochContext_->Term) {
                        retainedRecordCount = std::clamp<i64>(
                            TargetLoggedSequenceNumber_ - header.sequence_number() + 1,
                            0,
                            changelogToTruncate->GetRecordCount());
                    }
                }

                YT_TLOG_INFO("Truncating changelog")
                    .With("ChangelogId", changelogIdToTruncate)
                    .With("RecordCount", changelogToTruncate->GetRecordCount())
                    .With("NewRecordCount", retainedRecordCount);
                auto result = WaitFor(changelogToTruncate->Truncate(retainedRecordCount));
                THROW_ERROR_EXCEPTION_IF_FAILED(result, "Error truncating changelog");
            } else {
                YT_TLOG_INFO("Changelog is empty, will not truncate")
                    .With("ChangelogId", changelogIdToTruncate);
            }
            WaitFor(changelogToTruncate->Close())
                .ThrowOnError();
        }
    }

    auto automatonState = DecoratedAutomaton_->GetReachableState();
    if (automatonState != TargetState_) {
        THROW_ERROR_EXCEPTION("Unable to recover to target state %v: automaton reached state %v",
            TargetState_,
            automatonState);
    }
}

void TRecovery::SyncChangelog(const IChangelogPtr& changelog)
{
    YT_ASSERT_THREAD_AFFINITY(ControlThread);

    auto channel = EpochContext_->CellManager->GetPeerChannel(EpochContext_->LeaderId);
    YT_VERIFY(channel);

    TInternalHydraServiceProxy proxy(channel);
    proxy.SetDefaultTimeout(Config_->ControlRpcTimeout);

    auto req = proxy.LookupChangelog();
    req->set_changelog_id(changelog->GetId());

    auto rspOrError = WaitFor(req->Invoke());
    THROW_ERROR_EXCEPTION_IF_FAILED(rspOrError, "Error getting changelog %v info from leader",
        changelog->GetId());
    const auto& rsp = rspOrError.Value();

    i64 remoteRecordCount = rsp->record_count();
    auto firstRemoteSequenceNumber = rsp->has_first_sequence_number()
        ? std::make_optional(rsp->first_sequence_number())
        : std::nullopt;
    i64 localRecordCount = changelog->GetRecordCount();
    i64 adjustedRemoteRecordCount = remoteRecordCount;

    if (firstRemoteSequenceNumber) {
        i64 recordCountLimit = TargetLoggedSequenceNumber_ - *firstRemoteSequenceNumber + 1;
        adjustedRemoteRecordCount = std::min<i64>(remoteRecordCount, recordCountLimit);
    }

    YT_TLOG_INFO("Synchronizing changelog")
        .With("ChangelogId", changelog->GetId())
        .With("LocalRecordCount", localRecordCount)
        .With("RemoteRecordCount", remoteRecordCount)
        .With("FirstRemoteSequenceNumber", firstRemoteSequenceNumber)
        .With("AdjustedRemoteRecordCount", adjustedRemoteRecordCount);

    if (localRecordCount > adjustedRemoteRecordCount) {
        if (firstRemoteSequenceNumber) {
            auto lastRemoteSequenceNumber = *firstRemoteSequenceNumber + adjustedRemoteRecordCount - 1;
            auto automatonSequenceNumber = DecoratedAutomaton_->GetSequenceNumber();
            if (lastRemoteSequenceNumber < automatonSequenceNumber) {
                auto reliablyAppliedSequenceNumber = DecoratedAutomaton_->GetReliablyAppliedSequenceNumber();
                YT_TLOG_FATAL_IF(
                    reliablyAppliedSequenceNumber > lastRemoteSequenceNumber,
                    "Trying to truncate a mutation that was reliably applied")
                    .With("ReliablyAppliedSequenceNumber", reliablyAppliedSequenceNumber)
                    .With("LastRemoteSequenceNumber", lastRemoteSequenceNumber);
                YT_TLOG_INFO("Truncating a mutation that was already applied")
                    .With("LastRemoteSequenceNumber", lastRemoteSequenceNumber)
                    .With("AutomatonSequenceNumber", automatonSequenceNumber)
                    .With("ReliablyAppliedSequenceNumber", reliablyAppliedSequenceNumber);
                DecoratedAutomaton_->ResetState();
                THROW_ERROR_EXCEPTION("Truncating a mutation that was already applied");
            }
        }

        auto result = WaitFor(changelog->Truncate(adjustedRemoteRecordCount));
        THROW_ERROR_EXCEPTION_IF_FAILED(result, "Error truncating changelog");
    } else if (localRecordCount < adjustedRemoteRecordCount) {
        auto asyncResult = DownloadChangelog(
            Config_,
            EpochContext_->CellManager,
            changelog,
            adjustedRemoteRecordCount,
            Logger);
        auto result = WaitFor(asyncResult);
        THROW_ERROR_EXCEPTION_IF_FAILED(result, "Error downloading changelog records");
    }
}

void TRecovery::ReplayChangelog(const IChangelogPtr& changelog, i64 targetSequenceNumber)
{
    YT_ASSERT_THREAD_AFFINITY(ControlThread);

    auto changelogRecordCount = changelog->GetRecordCount();
    YT_TLOG_INFO("Replaying changelog")
        .With("ChangelogId", changelog->GetId())
        .With("RecordCount", changelogRecordCount)
        .With("TargetSequenceNumber", targetSequenceNumber);

    int currentRecordId = 0;
    auto automatonVersion = DecoratedAutomaton_->GetAutomatonVersion();
    if (automatonVersion.GetSegmentId() == changelog->GetId()) {
        currentRecordId = automatonVersion.GetPhysicalVersion().Advance().RecordId;
    }

    while (currentRecordId < changelogRecordCount && DecoratedAutomaton_->GetSequenceNumber() < targetSequenceNumber) {
        auto automatonSequenceNumber = DecoratedAutomaton_->GetSequenceNumber();
        auto recordsNeeded = targetSequenceNumber - automatonSequenceNumber;
        YT_VERIFY(recordsNeeded > 0);

        YT_TLOG_INFO("Started reading changelog records")
            .With("ChangelogId", changelog->GetId())
            .WithFormat("RecordIds", "%v-%v", currentRecordId, currentRecordId + recordsNeeded - 1);

        auto asyncRecordsData = changelog->Read(
            currentRecordId,
            recordsNeeded,
            Config_->MaxChangelogBytesPerRequest);
        auto recordsData = WaitFor(asyncRecordsData)
            .ValueOrThrow();
        auto recordsRead = std::ssize(recordsData);

        YT_TLOG_INFO("Finished reading changelog records")
            .With("ChangelogId", changelog->GetId())
            .WithFormat("RecordIds", "%v-%v", currentRecordId, currentRecordId + recordsRead - 1);

        YT_TLOG_INFO("Applying changelog records")
            .With("ChangelogId", changelog->GetId())
            .WithFormat("RecordIds", "%v-%v", currentRecordId, currentRecordId + recordsRead - 1);

        auto future = BIND([=, this, this_ = MakeStrong(this), recordsData = std::move(recordsData)] {
                DecoratedAutomaton_->ApplyMutationsDuringRecovery(recordsData);
            })
            .AsyncVia(EpochContext_->EpochSystemAutomatonInvoker)
            .Run();

        WaitFor(future)
            .ThrowOnError();

        if (!IsLeader_ &&
            Config_->EnableStateHashChecker &&
            Config_->EnableStateHashCheckerDuringRecovery)
        {
            ReportMutationStateHashesToLeader(
                automatonSequenceNumber + 1,
                DecoratedAutomaton_->GetSequenceNumber());
        }

        currentRecordId += recordsRead;
    }

    auto automatonSequenceNumber = DecoratedAutomaton_->GetSequenceNumber();
    YT_TLOG_INFO("Changelog replayed")
        .With("AutomatonSequenceNumber", automatonSequenceNumber)
        .With("TargetSequenceNumber", targetSequenceNumber);
}

void TRecovery::ReportMutationStateHashesToLeader(i64 firstSequenceNumber, i64 lastSequenceNumber)
{
    YT_ASSERT_THREAD_AFFINITY(ControlThread);

    auto rate = Config_->StateHashCheckerMutationVerificationSamplingRate;
    auto sequenceNumbers = SampleMutationsSequenceNumbers(firstSequenceNumber, lastSequenceNumber, rate);

    YT_UNUSED_FUTURE(NHydra::ReportMutationStateHashesToLeader(
        EpochContext_->CellManager,
        EpochContext_->LeaderId,
        StateHashChecker_->GetStateHashes(std::move(sequenceNumbers)),
        Config_->ControlRpcTimeout,
        Logger));
}

TFuture<void> TRecovery::Run()
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    return BIND(&TRecovery::DoRun, MakeStrong(this))
        .AsyncVia(EpochContext_->EpochControlInvoker)
        .Run();
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NHydra
