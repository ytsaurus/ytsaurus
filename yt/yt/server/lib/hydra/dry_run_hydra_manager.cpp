#include "dry_run_hydra_manager.h"

#include "changelog.h"
#include "changelog_store_helpers.h"
#include "config.h"
#include "config_wrapper.h"
#include "decorated_automaton.h"
#include "private.h"
#include "snapshot.h"
#include "state_hash_checker.h"

#include <yt/yt/server/lib/election/election_manager.h>

#include <yt/yt/ytlib/election/cell_manager.h>

#include <yt/yt/ytlib/hydra/proto/hydra_manager.pb.h>

#include <yt/yt/core/logging/log_manager.h>

namespace NYT::NHydra {

using namespace NConcurrency;
using namespace NElection;
using namespace NLogging;
using namespace NProfiling;
using namespace NRpc;

////////////////////////////////////////////////////////////////////////////////

class TDryRunHydraManager
    : public IDryRunHydraManager
{
public:
    class TElectionCallbacks
        : public IElectionCallbacks
    {
    public:
        void OnStartLeading(NElection::TEpochContextPtr /*epochContext*/) override
        {
            YT_UNIMPLEMENTED();
        }

        void OnStopLeading(const TError& /*error*/) override
        {
            YT_UNIMPLEMENTED();
        }

        void OnStartFollowing(NElection::TEpochContextPtr /*epochContext*/) override
        {
            YT_UNIMPLEMENTED();
        }

        void OnStopFollowing(const TError& /*error*/) override
        {
            YT_UNIMPLEMENTED();
        }

        void OnStopVoting(const TError& /*error*/) override
        {
            YT_UNIMPLEMENTED();
        }

        TPeerPriority GetPriority() override
        {
            YT_UNIMPLEMENTED();
        }

        std::string FormatPriority(TPeerPriority /*priority*/) override
        {
            YT_UNIMPLEMENTED();
        }
    };

    TDryRunHydraManager(
        TDistributedHydraManagerConfigPtr config,
        IInvokerPtr controlInvoker,
        IInvokerPtr automatonInvoker,
        IAutomatonPtr automaton,
        ISnapshotStorePtr snapshotStore,
        const TDistributedHydraManagerOptions& options,
        TCellManagerPtr cellManager)
        : Config_(New<TConfigWrapper>(config))
        , ControlInvoker_(std::move(controlInvoker))
        , AutomatonInvoker_(std::move(automatonInvoker))
        , SnapshotStore_(std::move(snapshotStore))
        , Options_(options)
        , StateHashChecker_(New<TStateHashChecker>(Config_->Get()->MaxStateHashCheckerEntryCount, cellManager->GetTotalPeerCount(), HydraLogger()))
        , Profiler_(TProfiler())
        , Logger(TLogger("DryRun"))
        , CellManager_(std::move(cellManager))
        , DecoratedAutomaton_(New<TDecoratedAutomaton>(
            Config_,
            Options_,
            automaton,
            AutomatonInvoker_,
            ControlInvoker_,
            SnapshotStore_,
            StateHashChecker_,
            HydraLogger(),
            Profiler_))
    {
        YT_ASSERT_INVOKER_THREAD_AFFINITY(ControlInvoker_, ControlThread);
        YT_ASSERT_INVOKER_THREAD_AFFINITY(AutomatonInvoker_, AutomatonThread);
    }

    void DryRunLoadSnapshot(
        const ISnapshotReaderPtr& reader,
        int snapshotId,
        bool prepareState) override
    {
        YT_ASSERT_THREAD_AFFINITY(ControlThread);

        auto startLeadingFuture = BIND(&TDryRunHydraManager::DryRunStartLeading, MakeStrong(this))
            .AsyncVia(DecoratedAutomaton_->GetSystemInvoker())
            .Run();
        WaitFor(startLeadingFuture)
            .ThrowOnError();

        if (!reader) {
            // Recover using changelogs only.
            YT_TLOG_INFO("Not using snapshots for dry run recovery");
            return;
        }

        YT_TLOG_INFO("Dry run instance started recovery using snapshot")
            .With("SnapshotId", snapshotId);

        WaitFor(reader->Open())
            .ThrowOnError();

        auto params = reader->GetParams();
        const auto& meta = params.Meta;

        // COMPAT(h0pless): HydraLogicalRecordId.
        auto lastLogicalRecordId = YT_OPTIONAL_FROM_PROTO(meta, last_logical_record_id).value_or(meta.last_record_id());
        TAutomatonVersion version(meta.last_segment_id(), meta.last_record_id(), lastLogicalRecordId);

        auto loadSnapshotFuture = BIND(&TDecoratedAutomaton::LoadSnapshot, DecoratedAutomaton_)
            .AsyncVia(DecoratedAutomaton_->GetSystemInvoker())
            .Run(
                snapshotId,
                meta.last_mutation_term(),
                meta.last_mutation_reign(),
                version,
                meta.sequence_number(),
                meta.read_only(),
                meta.random_seed(),
                meta.state_hash(),
                FromProto<TInstant>(meta.timestamp()),
                TLogicalTime(meta.logical_time()),
                TCausalTime(meta.has_causal_time() ? meta.causal_time() : meta.sequence_number()),
                std::move(reader),
                prepareState);
        WaitFor(loadSnapshotFuture)
            .ThrowOnError();

        YT_TLOG_INFO("Successfully finished loading snapshot in dry run mode");
    }

    void DryRunCheckInvariants() override
    {
        YT_ASSERT_THREAD_AFFINITY(ControlThread);

        YT_TLOG_INFO("Checking invariants");

        auto checkInvariantsFuture = BIND(&TDecoratedAutomaton::CheckInvariants, DecoratedAutomaton_)
            .AsyncVia(DecoratedAutomaton_->GetSystemInvoker())
            .Run();
        WaitFor(checkInvariantsFuture)
            .ThrowOnError();

        YT_TLOG_INFO("Successfully finished checking invariants in dry run mode");
    }

    void DryRunReplayChangelog(
        IChangelogPtr changelog,
        std::optional<TReachableState> targetState) override
    {
        YT_ASSERT_THREAD_AFFINITY(ControlThread);

        YT_TLOG_INFO("Replaying changelog")
            .With("ChangelogId", changelog->GetId())
            .With("RecordCount", changelog->GetRecordCount());

        auto startLeadingFuture = BIND(&TDryRunHydraManager::DryRunStartLeading, MakeStrong(this))
            .AsyncVia(DecoratedAutomaton_->GetSystemInvoker())
            .Run();
        WaitFor(startLeadingFuture)
            .ThrowOnError();

        auto endRecordId = changelog->GetRecordCount();
        if (endRecordId == 0 && !targetState) {
            return;
        }

        auto header = WaitFor(ReadFirstMutationFromChangelog(changelog))
            .ValueOrThrow()
            .first;
        auto firstSequenceNumber = header.sequence_number();
        auto currentRecordId = GetSequenceNumber() - firstSequenceNumber + 1;
        if (currentRecordId < 0) {
            THROW_ERROR_EXCEPTION("Missing changelog mutations between sequence numbers %v and %v",
                GetSequenceNumber(),
                firstSequenceNumber);
        }

        if (targetState) {
            auto targetRecordId = targetState->SequenceNumber - firstSequenceNumber;
            if (header.segment_id() != targetState->SegmentId || targetRecordId < 0 || targetRecordId >= endRecordId) {
                THROW_ERROR_EXCEPTION("Target state %v is outside the final changelog", *targetState)
                    .With("segment_id", header.segment_id())
                    .With("first_sequence_number", firstSequenceNumber)
                    .With("record_count", endRecordId);
            }
            endRecordId = targetRecordId + 1;
        }

        while (currentRecordId < endRecordId) {
            YT_TLOG_INFO("Started reading changelog records")
                .With("FirstRecordId", currentRecordId);

            auto asyncRecordsData = changelog->Read(
                currentRecordId,
                endRecordId - currentRecordId,
                Config_->Get()->MaxChangelogBytesPerRequest);
            auto recordsData = WaitFor(asyncRecordsData)
                .ValueOrThrow();
            auto recordsRead = std::ssize(recordsData);

            YT_TLOG_INFO("Finished reading changelog records")
                .WithFormat("RecordIds", "%v-%v", currentRecordId, currentRecordId + recordsRead - 1);

            YT_TLOG_INFO("Applying changelog records")
                .WithFormat("RecordIds", "%v-%v", currentRecordId, currentRecordId + recordsRead - 1);

            auto applyMutationFuture = BIND([=, this, this_ = MakeStrong(this), recordsData = std::move(recordsData)] {
                    DecoratedAutomaton_->ApplyMutationsDuringRecovery(recordsData);
                })
                .AsyncVia(DecoratedAutomaton_->GetSystemInvoker())
                .Run();
            WaitFor(applyMutationFuture)
                .ThrowOnError();

            currentRecordId += recordsRead;
        }

        YT_TLOG_INFO("Changelog replayed")
            .With("ChangelogId", changelog->GetId());
    }

    void DryRunCompleteRecovery() override
    {
        YT_ASSERT_THREAD_AFFINITY(ControlThread);

        // This technically has to be done in EpochSystemAutomatonInvoker, but this should do.
        auto leaderRecoveryCompleteFuture = BIND(&TDryRunHydraManager::DryRunLeaderRecoveryComplete, MakeWeak(this))
            .AsyncVia(DecoratedAutomaton_->GetSystemInvoker())
            .Run();
        WaitFor(leaderRecoveryCompleteFuture)
            .ThrowOnError();
    }

    void DryRunBuildSnapshot() override
    {
        YT_ASSERT_THREAD_AFFINITY(ControlThread);

        auto startLeadingFuture = BIND(&TDryRunHydraManager::DryRunStartLeading, MakeStrong(this))
            .AsyncVia(DecoratedAutomaton_->GetSystemInvoker())
            .Run();
        WaitFor(startLeadingFuture)
            .ThrowOnError();

        YT_TLOG_INFO("Started building snapshot in dry run mode");
        auto sequenceNumber = DecoratedAutomaton_->GetSequenceNumber();
        auto nextSnapshotId = DecoratedAutomaton_->GetAutomatonVersion().GetSegmentId() + 1;
        auto buildSnapshotFuture = BIND(&TDecoratedAutomaton::BuildSnapshot, DecoratedAutomaton_)
            .AsyncVia(DecoratedAutomaton_->GetSystemInvoker())
            .Run(nextSnapshotId, sequenceNumber, /*readOnly*/ false);
        WaitFor(buildSnapshotFuture)
            .ThrowOnError();
    }

    void DryRunShutdown() override
    {
        YT_TLOG_INFO("Dry run hydra instance is shutting down");
        TLogManager::Get()->Shutdown();
    }


    // Stuff from ISimpleHydraManager
    TFuture<TMutationResponse> CommitMutation(TMutationRequest&& /*request*/) override
    {
        YT_UNIMPLEMENTED();
    }

    TReign GetCurrentReign() override
    {
        YT_UNIMPLEMENTED();
    }

    EPeerState GetAutomatonState() const override
    {
        YT_ASSERT_THREAD_AFFINITY_ANY();

        return DecoratedAutomaton_->GetState();
    }

    bool IsActiveLeader() const override
    {
        YT_ASSERT_THREAD_AFFINITY_ANY();

        return DecoratedAutomaton_->GetState() == EPeerState::Leading && LeaderRecovered_;
    }

    bool IsActiveFollower() const override
    {
        YT_ASSERT_THREAD_AFFINITY_ANY();

        return DecoratedAutomaton_->GetState() == EPeerState::Following && FollowerRecovered_;
    }

    TCancelableContextPtr GetAutomatonCancelableContext() const override
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        return AutomatonEpochContext_ ? AutomatonEpochContext_->CancelableContext : nullptr;
    }

    TEpochId GetAutomatonEpochId() const override
    {
        YT_UNIMPLEMENTED();
    }

    int GetAutomatonTerm() const override
    {
        YT_UNIMPLEMENTED();
    }

    bool IsEnteringReadOnlyMode() const override
    {
        YT_UNIMPLEMENTED();
    }

    void Reconfigure(TDynamicDistributedHydraManagerConfigPtr /*config*/) override
    { }

    ELogLevel GetMutationHandlerFailureLogLevel(TStringBuf mutationType) const override
    {
        auto config = Config_->Get();

        return GetOrDefault(
            config->MutationHandlerFailureLogLevelOverrides,
            mutationType,
            config->MutationHandlerFailureLogLevel);
    }

    ELogLevel GetUnknownAutomatonPartsLogLevel() const override
    {
        YT_ASSERT_THREAD_AFFINITY_ANY();

        return Config_->Get()->UnknownAutomatonPartsLogLevel;
    }

    DEFINE_SIGNAL_OVERRIDE(void(), StartLeading);
    DEFINE_SIGNAL_OVERRIDE(void(), AutomatonLeaderRecoveryComplete);
    DEFINE_SIGNAL_OVERRIDE(void(), ControlLeaderRecoveryComplete);
    DEFINE_SIGNAL_OVERRIDE(void(), LeaderActive);
    DEFINE_SIGNAL_OVERRIDE(void(), StopLeading);
    DEFINE_SIGNAL_OVERRIDE(void(), StartFollowing);
    DEFINE_SIGNAL_OVERRIDE(void(), AutomatonFollowerRecoveryComplete);
    DEFINE_SIGNAL_OVERRIDE(void(), ControlFollowerRecoveryComplete);
    DEFINE_SIGNAL_OVERRIDE(void(), StopFollowing);

    // Stuff from IHydraManager
    void Initialize() override
    {
        YT_ASSERT_THREAD_AFFINITY(ControlThread);

        if (Initialized_) {
            return;
        }

        DecoratedAutomaton_->Initialize();
        Initialized_ = true;
    }

    TFuture<void> Finalize() override
    {
        YT_UNIMPLEMENTED();
    }

    NElection::IElectionCallbacksPtr GetElectionCallbacks() override
    {
        return New<TElectionCallbacks>();
    }

    EPeerState GetControlState() const override
    {
        YT_UNIMPLEMENTED();
    }

    TReign GetLastMutationReign() const override
    {
        YT_UNIMPLEMENTED();
    }

    TAutomatonVersion GetAutomatonVersion() const override
    {
        YT_ASSERT_THREAD_AFFINITY_ANY();

        return DecoratedAutomaton_->GetAutomatonVersion();
    }

    IInvokerPtr CreateGuardedAutomatonInvoker(IInvokerPtr underlyingInvoker) override
    {
        YT_ASSERT_THREAD_AFFINITY_ANY();

        return DecoratedAutomaton_->CreateGuardedUserInvoker(underlyingInvoker);
    }

    TCancelableContextPtr GetControlCancelableContext() const override
    {
        YT_UNIMPLEMENTED();
    }

    TFuture<void> SyncWithLeader() override
    {
        YT_UNIMPLEMENTED();
    }

    TFuture<int> BuildSnapshot(
        bool /*setReadOnly*/,
        bool /*waitForSnapshotCompletion*/,
        bool /*enableAutomatonReadOnlyBarrier*/) override
    {
        YT_UNIMPLEMENTED();
    }

    NYson::TYsonProducer GetMonitoringProducer() override
    {
        YT_UNIMPLEMENTED();
    }

    NElection::TPeerIdSet GetAlivePeerIds() override
    {
        YT_UNIMPLEMENTED();
    }

    bool GetReadOnly() const override
    {
        YT_UNIMPLEMENTED();
    }

    TCausalState GetCausalStateOrThrow(std::optional<TCausalTime> causalTime) const override
    {
        return DecoratedAutomaton_->GetCausalStateOrThrow(causalTime);
    }

    TLogicalTime GetLogicalTime() const override
    {
        YT_UNIMPLEMENTED();
    }

    bool IsDiscombobulated() const override
    {
        YT_UNIMPLEMENTED();
    }

    i64 GetSequenceNumber() const override
    {
        YT_ASSERT_THREAD_AFFINITY_ANY();

        return DecoratedAutomaton_->GetSequenceNumber();
    }

    TError GetLastRestartError() const override
    {
        YT_UNIMPLEMENTED();
    }

    DEFINE_SIGNAL_OVERRIDE(TFuture<void>(), LeaderLeaseCheck);

    DEFINE_SIGNAL_OVERRIDE(void(), PrerequisiteTransactionAborted);

    // Stuff from IDistributedHydraManager
    TDistributedHydraManagerDynamicOptions GetDynamicOptions() const override
    {
        YT_UNIMPLEMENTED();
    }

    void SetDynamicOptions(const TDistributedHydraManagerDynamicOptions& /*options*/) override
    {
        YT_UNIMPLEMENTED();
    }

private:
    DECLARE_THREAD_AFFINITY_SLOT(ControlThread);
    DECLARE_THREAD_AFFINITY_SLOT(AutomatonThread);

    const TConfigWrapperPtr Config_;
    const IInvokerPtr ControlInvoker_;
    const IInvokerPtr AutomatonInvoker_;
    const ISnapshotStorePtr SnapshotStore_;
    const TDistributedHydraManagerOptions Options_;
    const TStateHashCheckerPtr StateHashChecker_;

    const TProfiler Profiler_;

    const TLogger Logger;

    TCellManagerPtr CellManager_;

    TDecoratedAutomatonPtr DecoratedAutomaton_;

    TEpochContextPtr AutomatonEpochContext_;

    std::atomic<bool> LeaderRecovered_ = false;
    std::atomic<bool> FollowerRecovered_ = false;

    bool StartedLeading_ = false;
    bool LeaderRecoveryComplete_ = false;
    bool Initialized_ = false;

    // NB: This is needed to be called before any meaningful action.
    // However, it can't be called during construction, because necessary callbacks won't be populated yet.
    void DryRunStartLeading()
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        // This only needs to be called once.
        if (StartedLeading_) {
            return;
        }

        YT_TLOG_INFO("Mocking leading start");

        YT_VERIFY(!AutomatonEpochContext_);

        AutomatonEpochContext_ = New<TEpochContext>();
        AutomatonEpochContext_->CancelableContext = New<TCancelableContext>();
        AutomatonEpochContext_->CellManager = CellManager_;

        DecoratedAutomaton_->OnStartLeading(AutomatonEpochContext_);

        StartLeading_.Fire();

        StartedLeading_ = true;
    }

    void DryRunLeaderRecoveryComplete()
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        // This only needs to be called once.
        if (LeaderRecoveryComplete_) {
            return;
        }

        YT_TLOG_INFO("Mocking leader recovery completion");

        DecoratedAutomaton_->OnLeaderRecoveryComplete();

        // Not firing AutomatonLeaderRecoveryComplete signal; it looks like an overkill here.
        LeaderRecoveryComplete_ = true;
    }
};

DEFINE_REFCOUNTED_TYPE(TDryRunHydraManager)

////////////////////////////////////////////////////////////////////////////////

IHydraManagerPtr CreateDryRunHydraManager(
    TDistributedHydraManagerConfigPtr config,
    IInvokerPtr controlInvoker,
    IInvokerPtr automatonInvoker,
    IAutomatonPtr automaton,
    ISnapshotStorePtr snapshotStore,
    const TDistributedHydraManagerOptions& options,
    TCellManagerPtr cellManager)
{
    return New<TDryRunHydraManager>(
        config,
        controlInvoker,
        automatonInvoker,
        automaton,
        snapshotStore,
        options,
        cellManager);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NHydra
