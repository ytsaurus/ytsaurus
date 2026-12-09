#include "mutation_committer.h"

#include "private.h"
#include "decorated_automaton.h"
#include "changelog_acquisition.h"
#include "changelog_store_helpers.h"
#include "lease_tracker.h"
#include "helpers.h"
#include "changelog.h"
#include "config.h"
#include "config_wrapper.h"
#include "mutation_context.h"
#include "serialize.h"
#include "snapshot.h"

#include <yt/yt/ytlib/election/cell_manager.h>
#include <yt/yt/ytlib/election/config.h>

#include <yt/yt/ytlib/hydra/hydra_service_proxy.h>

#include <yt/yt/core/concurrency/periodic_executor.h>

#include <yt/yt/core/profiling/timing.h>

#include <yt/yt/core/tracing/trace_context.h>

#include <yt/yt/core/rpc/response_keeper.h>

#include <yt/yt/core/utilex/random.h>

#include <utility>

namespace NYT::NHydra {

using namespace NElection;
using namespace NYTree;
using namespace NConcurrency;
using namespace NProfiling;
using namespace NTracing;
using namespace NRpc;
using namespace NLogging;

////////////////////////////////////////////////////////////////////////////////

constexpr auto FollowerCatchupLoggingPeriod = TDuration::Seconds(3);

////////////////////////////////////////////////////////////////////////////////

namespace {

i64 GetMutationDataSize(const TPendingMutationPtr& mutation)
{
    return sizeof(TPendingMutation) + mutation->RecordData.Size() + mutation->Request.Data.Size();
}

TError MakeStoppedError()
{
    return TError(NRpc::EErrorCode::Unavailable, "Hydra peer has stopped");
}

} // namespace

////////////////////////////////////////////////////////////////////////////////

i64 ComputeQuorumSequenceNumber(
    std::vector<std::pair<i64, int>> loggedSequenceNumbersAndWeights,
    int quorumWeight)
{
    std::sort(
        loggedSequenceNumbersAndWeights.begin(),
        loggedSequenceNumbersAndWeights.end(),
        [] (const auto& lhs, const auto& rhs) {
            return lhs.first > rhs.first;
        });

    int accumulatedWeight = 0;
    for (const auto& [sequenceNumber, weight] : loggedSequenceNumbersAndWeights) {
        accumulatedWeight += weight;
        if (accumulatedWeight >= quorumWeight) {
            return sequenceNumber;
        }
    }

    return -1;
}

////////////////////////////////////////////////////////////////////////////////

TCommitterBase::TCommitterBase(
    TConfigWrapperPtr config,
    const TDistributedHydraManagerOptions& options,
    TDecoratedAutomatonPtr decoratedAutomaton,
    TEpochContext* epochContext,
    TLogger logger,
    TProfiler profiler,
    IChangelogPtr changelog)
    : Config_(std::move(config))
    , Options_(options)
    , DecoratedAutomaton_(std::move(decoratedAutomaton))
    , EpochContext_(epochContext)
    , Logger(std::move(logger))
    , Profiler_(std::move(profiler))
    , CellManager_(EpochContext_->CellManager)
    , Changelog_(std::move(changelog))
{
    YT_VERIFY(Config_);
    YT_VERIFY(DecoratedAutomaton_);
    YT_VERIFY(EpochContext_);

    YT_ASSERT_INVOKER_THREAD_AFFINITY(EpochContext_->EpochControlInvoker, ControlThread);
}

TFuture<void> TCommitterBase::ScheduleApplyMutations(std::vector<TPendingMutationPtr> mutations)
{
    YT_ASSERT_THREAD_AFFINITY(ControlThread);

    LastOffloadedMutationsFuture_ = BIND(&TDecoratedAutomaton::ApplyMutations, DecoratedAutomaton_)
        .AsyncViaGuarded(
            EpochContext_->EpochUserAutomatonInvoker,
            TError("Error applying mutations"))
        .Run(std::move(mutations));
    return LastOffloadedMutationsFuture_;
}

TFuture<void> TCommitterBase::GetLastOffloadedMutationsFuture()
{
    YT_ASSERT_THREAD_AFFINITY(ControlThread);

    return LastOffloadedMutationsFuture_;
}

TFuture<void> TCommitterBase::GetLastLoggedMutationFuture()
{
    YT_ASSERT_THREAD_AFFINITY(ControlThread);

    return LastLoggedMutationFuture_;
}

TErrorOr<IChangelogPtr> TCommitterBase::ExtractNextChangelog(TVersion version)
{
    YT_ASSERT_THREAD_AFFINITY(ControlThread);

    auto changelogId = version.SegmentId;

    while (!NextChangelogs_.empty() && NextChangelogs_.begin()->first < changelogId) {
        NextChangelogs_.erase(NextChangelogs_.begin());
    }

    auto it = NextChangelogs_.find(changelogId);
    if (it != NextChangelogs_.end()) {
        YT_TLOG_INFO("Changelog found in next changelogs")
            .With("Version", version);
        auto changelogFuture = it->second;
        NextChangelogs_.erase(it);

        auto changelogOrError = WaitFor(changelogFuture);
        if (!changelogOrError.IsOK()) {
            LoggingFailed_.Fire(TError("Error opening changelog")
                .With("changelog_id", changelogId)
                .With(changelogOrError));
        }
        return changelogOrError;
    }

    YT_TLOG_INFO("Cannot find changelog in next changelogs, creating")
        .With("Version", version)
        .With("Term", EpochContext_->Term);

    auto openResult = WaitFor(EpochContext_->ChangelogStore->TryOpenChangelog(changelogId));
    if (!openResult.IsOK()) {
        LoggingFailed_.Fire(TError("Error opening changelog")
            .With("changelog_id", changelogId)
            .With(openResult));
        return openResult;
    }

    if (auto changelog = openResult.Value()) {
        // Follower recovery may leave acknowledged records in later changelogs.
        if (Changelog_) {
            YT_TLOG_INFO("Existing changelog opened")
                .With("OldChangelogId", Changelog_->GetId())
                .With("ChangelogId", changelogId)
                .With("RecordCount", changelog->GetRecordCount());
        }
        return changelog;
    }

    YT_TLOG_INFO("Cannot open changelog, creating")
        .With("ChangelogId", changelogId)
        .With("Term", EpochContext_->Term);

    auto createResultOrError = WaitFor(EpochContext_->ChangelogStore->CreateChangelog(changelogId, /*meta*/ {}, {.CreateWriterEagerly = true}));
    if (!createResultOrError.IsOK()) {
        LoggingFailed_.Fire(TError("Error creating changelog")
            .With("changelog_id", changelogId)
            .With(createResultOrError));
        return createResultOrError;
    }

    return createResultOrError.Value();
}

TError TCommitterBase::PrepareNextChangelog(TVersion version)
{
    YT_ASSERT_THREAD_AFFINITY(ControlThread);

    YT_TLOG_INFO("Preparing changelog")
        .With("Version", version);

    auto changelogId = version.SegmentId;
    if (Changelog_) {
        YT_VERIFY(Changelog_->GetId() < changelogId);

        // We should somehow make sure that we start a new changelog with (N, 0).
        // However we might be writing to an existing changelog (when committer joins a working quorum).
        YT_VERIFY(version.RecordId == 0);
    }

    auto nextChangelogOrError = ExtractNextChangelog(version);
    if (!nextChangelogOrError.IsOK()) {
        return nextChangelogOrError;
    }
    if (Changelog_) {
        CloseChangelog(Changelog_);
    }
    Changelog_ = nextChangelogOrError.Value();
    return {};
}

void TCommitterBase::RegisterNextChangelog(int id, TFuture<IChangelogPtr> changelog)
{
    YT_ASSERT_THREAD_AFFINITY(ControlThread);

    auto [it, emplaced] = NextChangelogs_.emplace(id, changelog);

    if (!emplaced) {
        YT_TLOG_INFO("Replacing existing registered changelog")
            .With("ChangelogId", id)
            .With("IsReady", it->second.IsSet());

        if (auto changelogResult = it->second.TryGet();
            !changelogResult.has_value() || changelogResult->IsOK())
        {
            YT_TLOG_ALERT_AND_THROW("Replacing valid registered changelog")
                .With("ChangelogId", id);
        }

        it->second = std::move(changelog);
    }

    YT_TLOG_INFO("Changelog registered")
        .With("ChangelogId", id);
}

void TCommitterBase::CloseChangelog(const IChangelogPtr& changelog)
{
    YT_ASSERT_THREAD_AFFINITY(ControlThread);

    if (!Config_->Get()->CloseChangelogs || !changelog) {
        return;
    }

    // NB: Changelog is captured into a closure to prevent
    // its destruction before closing.
    changelog->Close()
        .Subscribe(BIND([this, this_ = MakeStrong(this), changelog = changelog] (const TError& error) {
            if (error.IsOK()) {
                YT_TLOG_DEBUG("Changelog closed successfully")
                    .With("ChangelogId", changelog->GetId());
            } else {
                YT_TLOG_WARNING("Failed to close changelog")
                    .With("ChangelogId", changelog->GetId())
                    .With(error);
            }
        }));
}

////////////////////////////////////////////////////////////////////////////////

TLeaderCommitter::TLeaderCommitter(
    TConfigWrapperPtr config,
    const TDistributedHydraManagerOptions& options,
    TDecoratedAutomatonPtr decoratedAutomaton,
    TLeaderLeasePtr leaderLease,
    IChangelogPtr changelog,
    TReachableState reachableState,
    TEpochContext* epochContext,
    TLogger logger,
    TProfiler profiler)
    : TCommitterBase(
        config,
        options,
        std::move(decoratedAutomaton),
        epochContext,
        std::move(logger),
        std::move(profiler),
        std::move(changelog))
    , LeaderLease_(std::move(leaderLease))
    , FlushMutationsExecutor_(New<TPeriodicExecutor>(
        EpochContext_->EpochControlInvoker,
        BIND(&TLeaderCommitter::FlushMutations, MakeWeak(this)),
        Config_->Get()->MutationFlushPeriod))
    , CheckpointCheckExecutor_(New<TPeriodicExecutor>(
        EpochContext_->EpochControlInvoker,
        BIND(&TLeaderCommitter::MaybeCheckpoint, MakeWeak(this)),
        Config_->Get()->CheckpointCheckPeriod))
    , ConfigChangedCallback_(BIND_NO_PROPAGATE(&TLeaderCommitter::OnConfigChanged, MakeWeak(this)))
    , InitialState_(reachableState)
    , CommittedState_(std::move(reachableState))
    , BatchSizeSummary_(Profiler_.Summary("/mutation_batch_size"))
    , MutationQueueSizeSummary_(Profiler_.Summary("/mutation_queue_size"))
    , MutationQueueDataSizeSummary_(Profiler_.Summary("/mutation_queue_data_size"))
{
    PeerStates_.assign(CellManager_->GetTotalPeerCount(), {-1, -1});

    RegisterNextChangelog(Changelog_->GetId(), MakeFuture(Changelog_));

    auto selfId = CellManager_->GetSelfPeerId();
    auto& selfState = PeerStates_[selfId];
    selfState.NextExpectedSequenceNumber = CommittedState_.SequenceNumber + 1;
    selfState.LastLoggedSequenceNumber = CommittedState_.SequenceNumber;

    LastOffloadedSequenceNumber_ = CommittedState_.SequenceNumber;
    NextLoggedSequenceNumber_ = CommittedState_.SequenceNumber + 1;

    Config_->SubscribeChanged(ConfigChangedCallback_);
    // Catch up with config changes that raced with construction.
    OnConfigChanged(Config_->Get());

    FlushMutationsExecutor_->Start();
}

TLeaderCommitter::~TLeaderCommitter()
{
    Config_->UnsubscribeChanged(ConfigChangedCallback_);
}

void TLeaderCommitter::OnConfigChanged(const TDistributedHydraManagerConfigPtr& config)
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    FlushMutationsExecutor_->SetPeriod(config->MutationFlushPeriod);
    CheckpointCheckExecutor_->SetPeriod(config->CheckpointCheckPeriod);
}

TFuture<void> TLeaderCommitter::GetLastMutationFuture()
{
    YT_ASSERT_THREAD_AFFINITY(ControlThread);

    if (MutationQueue_.empty()) {
        return OKFuture;
    }

    return MutationQueue_.back()->LocalCommitPromise
        .ToFuture()
        .AsVoid();
}

void TLeaderCommitter::SerializeMutations(TMutationDraftQueue* mutationDraftQueue)
{
    YT_ASSERT_THREAD_AFFINITY(ControlThread);

    if (RotatingChangelog_) {
        YT_TLOG_DEBUG("Skip serializing mutations as changelog is being rotated");
        return;
    }

    YT_TLOG_TRACE("Started serializing mutations");

    if (!LeaderLease_->IsValid() || EpochContext_->LeaderLeaseExpired) {
        // Ensure monotonicity: once Hydra rejected a mutation, no more mutations are accepted.
        EpochContext_->LeaderLeaseExpired = true;
        LoggingFailed_.Fire(TError(
            NRpc::EErrorCode::Unavailable,
            "Leader lease is no longer valid"));
        return;
    }

    if (EpochContext_->LeaderSwitchStarted) {
        // This check is also monotonic (see above).
        YT_TLOG_INFO("Cannot serialize mutation while leader switch is in progress");
        return;
    }

    auto config = Config_->Get();

    NTracing::TNullTraceContextGuard traceContextGuard;

    auto readOnly = EpochContext_->ReadOnly.load();

    std::vector<TMutationDraft> mutationDrafts;
    while (std::ssize(mutationDrafts) < config->MaxCommitBatchRecordCount) {
        TMutationDraft mutationDraft;
        if (!mutationDraftQueue->TryDequeue(&mutationDraft)) {
            break;
        }

        if (mutationDraft.Request.Type == EnterReadOnlyMutationType) {
            EpochContext_->ReadOnly = readOnly = true;
        }

        if (readOnly && !IsSystemMutationType(mutationDraft.Request.Type)) {
            auto error = TError(
                NHydra::EErrorCode::ReadOnly,
                "Read-only mode is active");
            mutationDraft.Promise.Set(error);
            if (Options_.ResponseKeeper && mutationDraft.Request.MutationId) {
                if (auto setResponseKeeperPromise = Options_.ResponseKeeper->EndRequest(
                    mutationDraft.Request.MutationId,
                    error,
                    /*remember*/ false))
                {
                    setResponseKeeperPromise();
                }
            }
            continue;
        }

        auto epochId = mutationDraft.Request.EpochId;
        if (epochId && epochId != EpochContext_->EpochId) {
            mutationDraft.Promise.Set(TError(
                NRpc::EErrorCode::Unavailable,
                "Mutation has invalid epoch: expected %v, actual %v",
                EpochContext_->EpochId,
                epochId));
            continue;
        }

        mutationDrafts.push_back(std::move(mutationDraft));
    }

    if (!mutationDrafts.empty()) {
        LogMutations(std::move(mutationDrafts));
    }

    MaybeFlushMutations();
    DrainQueue();
}

void TLeaderCommitter::BuildMonitoring(TFluentMap fluent)
{
    fluent
        .Item("next_logged_version").Value(ToString(NextLoggedVersion_))
        .Item("next_logged_sequence_number").Value(NextLoggedSequenceNumber_)
        .Item("last_offloaded_sequence_number").Value(LastOffloadedSequenceNumber_)
        .Item("last_random_seed").Value(LastRandomSeed_)
        .Item("committed_sequence_number").Value(CommittedState_.SequenceNumber)
        .Item("committed_segment_id").Value(CommittedState_.SegmentId)
        .Item("peer_states").DoListFor(
            PeerStates_,
            [&] (TFluentList fluent, const auto& peer) {
                fluent.Item().BeginMap()
                    .Item("next_expected_sequence_number").Value(peer.NextExpectedSequenceNumber)
                    .Item("last_logged_sequence_number").Value(peer.LastLoggedSequenceNumber)
                    .Item("in_flight_request_count").Value(peer.InFlightRequestCount)
                    .Item("in_flight_mutation_count").Value(peer.InFlightMutationCount)
                    .Item("in_flight_mutation_data_size").Value(peer.InFlightMutationDataSize)
                    .Item("accept_mutations_mode").Value(peer.Mode)
                .EndMap();
            });
}

bool TLeaderCommitter::IsActive() const
{
    YT_ASSERT_THREAD_AFFINITY(ControlThread);

    return Active_;
}

void TLeaderCommitter::Start()
{
    YT_ASSERT_THREAD_AFFINITY(ControlThread);

    LastRandomSeed_ = DecoratedAutomaton_->GetRandomSeed();
    NextLoggedVersion_ = TPhysicalVersion(Changelog_->GetId(), 0);

    auto sequenceNumber = DecoratedAutomaton_->GetSequenceNumber();
    YT_VERIFY(CommittedState_.SequenceNumber == sequenceNumber);

    YT_TLOG_INFO("Leader committer started")
        .WithFormat("LastRandomSeed", "%x", LastRandomSeed_)
        .With("LoggedVersion", NextLoggedVersion_);

    UpdateSnapshotBuildDeadline();

    CheckpointCheckExecutor_->Start();

    Active_ = true;
}

void TLeaderCommitter::Stop()
{
    YT_ASSERT_THREAD_AFFINITY(ControlThread);

    Active_ = false;

    YT_UNUSED_FUTURE(FlushMutationsExecutor_->Stop());

    // YT-16687: We do not want to apply mutation after its promise is set.
    Y_UNUSED(WaitFor(LastOffloadedMutationsFuture_));

    auto error = MakeStoppedError();
    for (const auto& mutation : MutationQueue_) {
        mutation->LocalCommitPromise.TrySet(error);
    }

    for (const auto& [id, changelogFuture] : NextChangelogs_) {
        auto changelogOrError = WaitForFast(changelogFuture);
        if (!changelogOrError.IsOK()) {
            YT_TLOG_DEBUG("Error opening changelog")
                .With(changelogOrError);
            continue;
        }
        CloseChangelog(changelogOrError.Value());
    }
    CloseChangelog(Changelog_);

    MutationQueue_.clear();
    MutationQueueSizeSummary_.Record(0);
    MutationQueueDataSize_ = 0;
    MutationQueueDataSizeSummary_.Record(0);

    if (LastSnapshotInfo_) {
        LastSnapshotInfo_->Promise.TrySet(error);
        LastSnapshotInfo_ = std::nullopt;
    }

    PeerStates_.clear();
}

void TLeaderCommitter::FlushMutations()
{
    YT_ASSERT_THREAD_AFFINITY(ControlThread);

    YT_TLOG_TRACE("Started flushing mutations");

    for (auto followerId = 0; followerId < CellManager_->GetTotalPeerCount(); ++followerId) {
        if (followerId == CellManager_->GetSelfPeerId()) {
            continue;
        }

        auto channel = CellManager_->GetPeerChannel(followerId);
        if (!channel) {
            continue;
        }

        auto& followerState = PeerStates_[followerId];
        if (followerState.Mode == EAcceptMutationsMode::Slow && followerState.InFlightRequestCount > 0) {
            YT_TLOG_DEBUG("Skipping sending mutations to follower since there are in-flight requests")
                .With("FollowerId", followerId)
                .With("InFlightRequestCount", followerState.InFlightRequestCount);
            continue;
        }

        auto config = Config_->Get();
        if (followerState.Mode == EAcceptMutationsMode::Fast &&
            (followerState.InFlightRequestCount > config->MaxInFlightAcceptMutationsRequestCount ||
            followerState.InFlightMutationCount > config->MaxInFlightMutationCount ||
            followerState.InFlightMutationDataSize > config->MaxInFlightMutationDataSize))
        {
            YT_TLOG_DEBUG("Skipping sending mutations to follower since in-flight limits are violated")
                .With("FollowerId", followerId)
                .With("InFlightRequestCount", followerState.InFlightRequestCount)
                .With("InFlightMutationCount", followerState.InFlightMutationCount)
                .With("InFlightMutationDataSize", followerState.InFlightMutationDataSize);
            continue;
        }

        if (!MutationQueue_.empty() && followerState.NextExpectedSequenceNumber < MutationQueue_.front()->SequenceNumber) {
            if (followerState.NextExpectedSequenceNumber == -1) {
                // This is ok, it actually means that follower hasn't received initial ping (and hasn't recovered) yet,
                // Lets just wait for him to recover.

                // Something useful might or might not happen here.
            } else {
                TError error("Follower %v needs a mutation %v that was already lost",
                    followerId,
                    followerState.NextExpectedSequenceNumber);

                YT_TLOG_ERROR("Requesting follower restart")
                    .With("FollowerId", followerId)
                    .With(error);

                THydraServiceProxy proxy(channel);
                auto req = proxy.ForceRestart();
                ToProto(req->mutable_reason(), error);
                req->SetTimeout(Config_->Get()->ControlRpcTimeout);

                YT_UNUSED_FUTURE(req->Invoke());

                followerState.NextExpectedSequenceNumber = -1;
                followerState.Mode = EAcceptMutationsMode::Slow;

                continue;
            }
        }

        TInternalHydraServiceProxy proxy(channel);
        proxy.SetDefaultTimeout(config->CommitFlushRpcTimeout);

        auto mutationCount = [&] () -> i64 {
            if (MutationQueue_.empty() || followerState.NextExpectedSequenceNumber == -1) {
                return 0;
            }
            return std::min<i64>(
                config->MaxCommitBatchRecordCount,
                MutationQueue_.back()->SequenceNumber - followerState.NextExpectedSequenceNumber + 1);
        }();

        auto request = proxy.AcceptMutations();
        ToProto(request->mutable_epoch_id(), EpochContext_->EpochId);
        request->set_start_sequence_number(followerState.NextExpectedSequenceNumber);

        // We do not want followers to apply mutations before leader, as im might brake multicell:
        // during multicell sync, a cell can get an outdated seqno from leader.
        // This (probably) can be fixed by adding local syncs to committed version
        // before replying to multicell sync, but it sounds like a long and
        // dangerous journey.
        TReachableState automatonState(
            DecoratedAutomaton_->GetAutomatonVersion().GetSegmentId(),
            DecoratedAutomaton_->GetSequenceNumber());
        // We might not yet recovered to this state, but we want followers to recover to it.
        const auto& stateToSend = std::max(automatonState, InitialState_);
        request->set_committed_sequence_number(stateToSend.SequenceNumber);
        request->set_committed_segment_id(stateToSend.SegmentId);
        request->set_acknowledged_sequence_number(followerState.LastLoggedSequenceNumber);

        request->set_term(EpochContext_->Term);

        if (LastSnapshotInfo_ && LastSnapshotInfo_->SequenceNumber != -1) {
            auto* snapshotRequest = request->mutable_snapshot_request();
            snapshotRequest->set_snapshot_id(LastSnapshotInfo_->SnapshotId);
            snapshotRequest->set_sequence_number(LastSnapshotInfo_->SequenceNumber);
            snapshotRequest->set_read_only(LastSnapshotInfo_->ReadOnly);
        }

        YT_TLOG_DEBUG("Sending mutations to follower")
            .With("PeerId", followerId)
            .With("NextExpectedSequenceNumber", followerState.NextExpectedSequenceNumber)
            .With("MutationCount", mutationCount)
            .With("CommittedState", CommittedState_);

        BatchSizeSummary_.Record(mutationCount);

        i64 mutationDataSize = 0;
        if (mutationCount > 0) {
            auto startIndex = followerState.NextExpectedSequenceNumber - MutationQueue_.front()->SequenceNumber;
            for (int i = startIndex; i < startIndex + mutationCount; ++i) {
                YT_VERIFY(i < std::ssize(MutationQueue_));
                const auto& mutation = MutationQueue_[i];
                mutationDataSize += GetMutationDataSize(mutation);
                request->Attachments().push_back(mutation->RecordData);
            }
        }

        if (followerState.Mode == EAcceptMutationsMode::Fast) {
            followerState.NextExpectedSequenceNumber += mutationCount;
        }

        ++followerState.InFlightRequestCount;
        followerState.InFlightMutationCount += mutationCount;
        followerState.InFlightMutationDataSize += mutationDataSize;

        request->Invoke().Subscribe(
            BIND(&TLeaderCommitter::OnMutationsAcceptedByFollower,
                MakeStrong(this),
                followerId,
                mutationCount,
                mutationDataSize)
                .Via(EpochContext_->EpochControlInvoker));
    }
}

void TLeaderCommitter::OnSnapshotResponse(int peerId)
{
    YT_ASSERT_THREAD_AFFINITY(ControlThread);

    if (std::exchange(LastSnapshotInfo_->HasResponse[peerId], true)) {
        return;
    }

    ++LastSnapshotInfo_->ResponseCount;
    if (LastSnapshotInfo_->ResponseCount == std::ssize(LastSnapshotInfo_->HasResponse)) {
        OnSnapshotsComplete();
    }
}

void TLeaderCommitter::OnMutationsAcceptedByFollower(
    int followerId,
    int mutationCount,
    i64 mutationDataSize,
    const TInternalHydraServiceProxy::TErrorOrRspAcceptMutationsPtr& rspOrError)
{
    YT_ASSERT_THREAD_AFFINITY(ControlThread);

    auto& peerState = PeerStates_[followerId];

    --peerState.InFlightRequestCount;
    YT_VERIFY(peerState.InFlightRequestCount >= 0);
    peerState.InFlightMutationCount -= mutationCount;
    YT_VERIFY(peerState.InFlightMutationCount >= 0);
    peerState.InFlightMutationDataSize -= mutationDataSize;
    YT_VERIFY(peerState.InFlightMutationDataSize >= 0);

    if (!rspOrError.IsOK()) {
        YT_TLOG_EVENT(
            Logger,
            IsChannelFailureError(rspOrError) ? ELogLevel::Debug : ELogLevel::Warning,
            "Error logging mutations at follower")
            .With("FollowerId", followerId)
            .With(rspOrError);

        // TODO(aleksandra-zh): This might be an old reply.
        if (LastSnapshotInfo_ && LastSnapshotInfo_->SequenceNumber != -1) {
            OnSnapshotResponse(followerId);
        }

        if (peerState.Mode == EAcceptMutationsMode::Fast) {
            YT_TLOG_DEBUG("Accept mutations mode is set to slow")
                .With("FollowerId", followerId);
        }
        peerState.Mode = EAcceptMutationsMode::Slow;

        return;
    }

    const auto& rsp = rspOrError.Value();

    if (rsp->has_snapshot_response() &&
        LastSnapshotInfo_ &&
        LastSnapshotInfo_->SnapshotId == rsp->snapshot_response().snapshot_id() &&
        !LastSnapshotInfo_->HasResponse[followerId])
    {
        const auto& snapshotResponse = rsp->snapshot_response();
        auto snapshotId = snapshotResponse.snapshot_id();
        if (snapshotResponse.has_error()) {
            auto snapshotError = FromProto<TError>(snapshotResponse.error());
            YT_TLOG_WARNING("Error building snapshot at follower")
                .With("SnapshotId", snapshotId)
                .With("FollowerId", followerId)
                .With(snapshotError);
        } else {
            auto checksum = snapshotResponse.checksum();
            LastSnapshotInfo_->Checksums[followerId] = checksum;
            YT_TLOG_INFO("Snapshot built at follower")
                .With("SnapshotId", snapshotId)
                .With("FollowerId", followerId)
                .WithFormat("Checksum", "%x", checksum);
        }

        OnSnapshotResponse(followerId);
    }

    auto loggedSequenceNumber = rsp->logged_sequence_number();
    // Take max here in case we receive out of order reply.
    peerState.LastLoggedSequenceNumber = std::max(loggedSequenceNumber, peerState.LastLoggedSequenceNumber);

    auto mutationsAccepted = rsp->mutations_accepted();
    auto nextExpectedSequenceNumber = rsp->expected_sequence_number();

    // This does not depend on mode, do that anyway.
    if (!mutationsAccepted) {
        if (peerState.Mode == EAcceptMutationsMode::Fast) {
            YT_TLOG_DEBUG("Accept mutations mode is set to slow")
                .With("FollowerId", followerId);
        }
        peerState.Mode = EAcceptMutationsMode::Slow;
        peerState.NextExpectedSequenceNumber = nextExpectedSequenceNumber;
        YT_TLOG_DEBUG("Mutations were not accepted by follower")
            .With("FollowerId", followerId)
            .With("NextExpectedSequenceNumber", nextExpectedSequenceNumber)
            .With("LoggedSequenceNumber", loggedSequenceNumber);
    } else {
        YT_TLOG_DEBUG("Mutations are flushed by follower")
            .With("FollowerId", followerId)
            .With("Mode", peerState.Mode)
            .With("NextExpectedSequenceNumber", nextExpectedSequenceNumber)
            .With("LoggedSequenceNumber", loggedSequenceNumber);
        if (peerState.Mode == EAcceptMutationsMode::Slow) {
            YT_TLOG_DEBUG("Accept mutations mode is set to fast")
                .With("FollowerId", followerId);
            // Rollback here seems possible and ok (if follower restarts).
            peerState.NextExpectedSequenceNumber = nextExpectedSequenceNumber;
        }
        peerState.Mode = EAcceptMutationsMode::Fast;
    }

    MaybePromoteCommittedSequenceNumber();
}

void TLeaderCommitter::MaybePromoteCommittedSequenceNumber()
{
    YT_ASSERT_THREAD_AFFINITY(ControlThread);

    std::vector<std::pair<i64, int>> loggedNumbersAndWeights;
    for (int i = 0; i < CellManager_->GetTotalPeerCount(); ++i) {
        if (CellManager_->GetPeerConfig(i)->Voting) {
            loggedNumbersAndWeights.emplace_back(
                PeerStates_[i].LastLoggedSequenceNumber,
                CellManager_->GetPeerWeight(i));
        }
    }
    YT_VERIFY(std::ssize(loggedNumbersAndWeights) == CellManager_->GetVotingPeerCount());

    auto committedSequenceNumber = ComputeQuorumSequenceNumber(
        std::move(loggedNumbersAndWeights),
        CellManager_->GetQuorumWeight());

    YT_TLOG_DEBUG("Trying to promote committed sequence number")
        .With("NewCommittedSequenceNumber", committedSequenceNumber)
        .With("OldCommittedSequenceNumber", CommittedState_.SequenceNumber);
    if (committedSequenceNumber == -1 || CommittedState_.SequenceNumber >= committedSequenceNumber) {
        return;
    }

    YT_VERIFY(!MutationQueue_.empty());
    auto start = MutationQueue_.front()->SequenceNumber;
    YT_VERIFY(committedSequenceNumber >= start);
    auto index = committedSequenceNumber - start;
    YT_VERIFY(index < std::ssize(MutationQueue_));
    auto segmentId = MutationQueue_[index]->Version.SegmentId;

    YT_VERIFY(committedSequenceNumber >= CommittedState_.SequenceNumber);

    TReachableState committedState(segmentId, committedSequenceNumber);
    YT_TLOG_DEBUG("Committed sequence number promoted")
        .With("Previous", CommittedState_)
        .With("Current", committedState);
    CommittedState_ = committedState;

    OnCommittedSequenceNumberUpdated();
}

void TLeaderCommitter::MaybeFlushMutations()
{
    YT_ASSERT_THREAD_AFFINITY(ControlThread);

    if (MutationQueue_.empty()) {
        return;
    }

    // TODO(aleksandra-zh): Some peers may have larger batches. Consider looking at each separately.
    auto batchSize = MutationQueue_.back()->SequenceNumber - CommittedState_.SequenceNumber;
    if (batchSize >= Config_->Get()->MaxCommitBatchRecordCount) {
        FlushMutations();
    }
}

void TLeaderCommitter::DrainQueue()
{
    YT_ASSERT_THREAD_AFFINITY(ControlThread);

    auto popMutationQueue = [&] {
        const auto& mutation = MutationQueue_.front();
        MutationQueueDataSize_ -= GetMutationDataSize(mutation);
        MutationQueue_.pop_front();

        MutationQueueSizeSummary_.Record(MutationQueue_.size());
        MutationQueueDataSizeSummary_.Record(MutationQueueDataSize_);
    };

    auto config = Config_->Get();
    while (std::ssize(MutationQueue_) > config->MaxQueuedMutationCount) {
        const auto& mutation = MutationQueue_.front();
        if (mutation->SequenceNumber > CommittedState_.SequenceNumber) {
            LoggingFailed_.Fire(TError("Mutation queue mutation count limit exceeded, but the first mutation in queue is still uncommitted")
                .With("mutation_count", MutationQueue_.size())
                .With("mutation_sequence_number", mutation->SequenceNumber));
            return;
        }
        popMutationQueue();
    }

    while (MutationQueueDataSize_ > config->MaxQueuedMutationDataSize) {
        const auto& mutation = MutationQueue_.front();
        if (mutation->SequenceNumber > CommittedState_.SequenceNumber) {
            LoggingFailed_.Fire(TError("Mutation queue data size limit exceeded, but the first mutation in queue is still uncommitted")
                .With("queue_data_size", MutationQueueDataSize_)
                .With("mutation_sequence_number", mutation->SequenceNumber));
            return;
        }
        popMutationQueue();
    }

    auto it = std::min_element(PeerStates_.begin(), PeerStates_.end(), [] (const TPeerState& lhs, const TPeerState& rhs) {
        return lhs.LastLoggedSequenceNumber < rhs.LastLoggedSequenceNumber;
    });
    auto minLoggedSequenceNumber = it->LastLoggedSequenceNumber;

    while (!MutationQueue_.empty() && MutationQueue_.front()->SequenceNumber < minLoggedSequenceNumber) {
        popMutationQueue();
    }
}

void TLeaderCommitter::MaybeCheckpoint()
{
    YT_ASSERT_THREAD_AFFINITY(ControlThread);

    if (AcquiringChangelog_ || LastSnapshotInfo_) {
        return;
    }

    auto config = Config_->Get();
    auto currentTime = TInstant::Now();
    if (NextLoggedVersion_.RecordId >= config->MaxChangelogRecordCount) {
        YT_TLOG_INFO("Requesting checkpoint due to record count limit")
            .With("RecordCountSinceLastCheckpoint", NextLoggedVersion_.RecordId)
            .With("MaxChangelogRecordCount", config->MaxChangelogRecordCount);
    } else if (Changelog_->GetDataSize() >= config->MaxChangelogDataSize)  {
        YT_TLOG_INFO("Requesting checkpoint due to data size limit")
            .With("DataSizeSinceLastCheckpoint", Changelog_->GetDataSize())
            .With("MaxChangelogDataSize", config->MaxChangelogDataSize);
    } else if (!EpochContext_->ReadOnly && currentTime > SnapshotBuildDeadline_) {
        YT_TLOG_INFO("Requesting periodic snapshot")
            .With("SnapshotBuildPeriod", config->SnapshotBuildPeriod)
            .With("SnapshotBuildSplay", config->SnapshotBuildSplay);
    } else {
        return;
    }

    if (currentTime - PreviousChangelogAcquireTime_ < config->MinSnapshotRotationPeriod)
    {
        YT_TLOG_ALERT("Snapshot rotation period is too low")
            .With("PreviousChangelogAcquireTime", PreviousChangelogAcquireTime_)
            .With("CurrentTime", currentTime)
            .With("MinSnapshotRotationPeriod", config->MinSnapshotRotationPeriod);
    }

    Checkpoint();
}

void TLeaderCommitter::UpdateSnapshotBuildDeadline()
{
    YT_ASSERT_THREAD_AFFINITY(ControlThread);

    auto config = Config_->Get();
    SnapshotBuildDeadline_ =
        TInstant::Now() +
        config->SnapshotBuildPeriod +
        RandomDuration(config->SnapshotBuildSplay);
}

void TLeaderCommitter::Checkpoint()
{
    YT_ASSERT_THREAD_AFFINITY(ControlThread);

    YT_VERIFY(!AcquiringChangelog_);

    AcquiringChangelog_ = true;

    RunChangelogAcquisition(Config_->Get(), EpochContext_, NextLoggedVersion_.SegmentId + 1, std::nullopt, Logger).Subscribe(
        BIND(&TLeaderCommitter::OnChangelogAcquired, MakeStrong(this))
            .Via(EpochContext_->EpochControlInvoker));
}

void TLeaderCommitter::OnSnapshotsComplete()
{
    YT_ASSERT_THREAD_AFFINITY(ControlThread);

    YT_VERIFY(LastSnapshotInfo_);

    int successCount = 0;
    bool checksumMismatch = false;
    std::optional<TChecksum> canonicalChecksum;
    for (auto id = 0; id < std::ssize(LastSnapshotInfo_->Checksums); ++id) {
        if (auto checksum = LastSnapshotInfo_->Checksums[id]) {
            ++successCount;
            if (canonicalChecksum) {
                checksumMismatch |= (*canonicalChecksum != *checksum);
            } else {
                canonicalChecksum = checksum;
            }
        }
    }

    YT_TLOG_INFO("Distributed snapshot creation finished")
        .With("SnapshotId", LastSnapshotInfo_->SnapshotId)
        .With("SuccessCount", successCount);

    // TODO(aleksandra-zh): remove when we stop building snapshots on all peers.
    if (Config_->Get()->AlertOnSnapshotFailure && successCount == 0) {
        YT_TLOG_ALERT("Not enough successful snapshots built")
            .With("SnapshotId", LastSnapshotInfo_->SnapshotId)
            .With("SuccessCount", successCount);
    }

    if (checksumMismatch) {
        for (auto id = 0; id < std::ssize(LastSnapshotInfo_->Checksums); ++id) {
            if (auto checksum = LastSnapshotInfo_->Checksums[id]) {
                YT_TLOG_ALERT("Snapshot checksum mismatch")
                    .With("SnapshotId", LastSnapshotInfo_->SnapshotId)
                    .With("PeerId", id)
                    .WithFormat("Checksum", "%x", *checksum);
            }
        }
    }

    if (successCount == 0) {
        LastSnapshotInfo_->Promise.TrySet(TError("Error building snapshot")
            .With("snapshot_id", LastSnapshotInfo_->SnapshotId));
    } else {
        LastSnapshotInfo_->Promise.TrySet(LastSnapshotInfo_->SnapshotId);
    }

    LastSnapshotInfo_ = std::nullopt;
}

bool TLeaderCommitter::CanBuildSnapshot() const
{
    YT_ASSERT_THREAD_AFFINITY(ControlThread);

    // We can be acquiring changelog, it is ok.
    return !LastSnapshotInfo_;
}

TFuture<int> TLeaderCommitter::BuildSnapshot(bool waitForCompletion, bool readOnly)
{
    YT_ASSERT_THREAD_AFFINITY(ControlThread);

    YT_VERIFY(!LastSnapshotInfo_);
    LastSnapshotInfo_ = TSnapshotInfo{
        .SnapshotId = NextLoggedVersion_.SegmentId + 1,
        .ReadOnly = readOnly
    };

    auto result = waitForCompletion
        ? LastSnapshotInfo_->Promise.ToFuture()
        : MakeFuture(LastSnapshotInfo_->SnapshotId);

    if (!AcquiringChangelog_) {
        Checkpoint();
    }

    return result;
}

std::optional<TFuture<int>> TLeaderCommitter::GetLastSnapshotFuture(bool waitForCompletion, bool readOnly)
{
    YT_ASSERT_THREAD_AFFINITY(ControlThread);

    if (!LastSnapshotInfo_) {
        return std::nullopt;
    }

    if (LastSnapshotInfo_->ReadOnly != readOnly) {
        return std::nullopt;
    }

    return waitForCompletion
        ? LastSnapshotInfo_->Promise.ToFuture()
        : MakeFuture(LastSnapshotInfo_->SnapshotId);
}

void TLeaderCommitter::OnLocalSnapshotBuilt(int snapshotId, const TErrorOr<TRemoteSnapshotParams>& rspOrError)
{
    YT_ASSERT_THREAD_AFFINITY(ControlThread);

    if (!LastSnapshotInfo_ || LastSnapshotInfo_->SnapshotId > snapshotId) {
        YT_TLOG_INFO("Stale snapshot built locally, ignoring")
            .With("SnapshotId", snapshotId);
        return;
    }

    auto selfId = CellManager_->GetSelfPeerId();

    YT_VERIFY(LastSnapshotInfo_->SnapshotId == snapshotId);
    YT_VERIFY(!LastSnapshotInfo_->HasResponse[selfId]);

    if (rspOrError.IsOK()) {
        const auto& snapshotParams = rspOrError.Value();
        YT_VERIFY(!LastSnapshotInfo_->Checksums[selfId]);
        YT_VERIFY(snapshotParams.SnapshotId == snapshotId);
        LastSnapshotInfo_->Checksums[selfId] = snapshotParams.Checksum;
        YT_TLOG_INFO("Snapshot built locally")
            .With("SnapshotId", snapshotId)
            .WithFormat("Checksum", "%x", snapshotParams.Checksum);
    } else {
        YT_TLOG_WARNING("Error building snapshot locally")
            .With("SnapshotId", snapshotId)
            .With(rspOrError);
    }

    OnSnapshotResponse(selfId);
}

void TLeaderCommitter::OnChangelogAcquired(const TErrorOr<IChangelogPtr>& changelogsOrError)
{
    YT_ASSERT_THREAD_AFFINITY(ControlThread);

    if (!changelogsOrError.IsOK()) {
        if (LastSnapshotInfo_) {
            LastSnapshotInfo_->Promise.TrySet(changelogsOrError);
            LastSnapshotInfo_ = std::nullopt;
        }
        YT_TLOG_ERROR("Error acquiring changelog")
            .With(changelogsOrError);
        LoggingFailed_.Fire(TError("Error acquiring changelog")
            .With(changelogsOrError));
        AcquiringChangelog_ = false;
        return;
    }
    auto changelog = changelogsOrError.Value();
    RegisterNextChangelog(changelog->GetId(), MakeFuture(changelog));

    auto changelogId = NextLoggedVersion_.SegmentId + 1;
    YT_VERIFY(Changelog_);
    YT_VERIFY(changelogId == Changelog_->GetId() + 1);

    auto oldChangelog = Changelog_;

    auto newNextLoggedVersion = NextLoggedVersion_.Rotate();
    auto preparationResult = PrepareNextChangelog(newNextLoggedVersion);
    if (!preparationResult.IsOK()) {
        LoggingFailed_.Fire(TError("Error opening changelog")
            .With("changelog_id", changelogId)
            .With(preparationResult));
        AcquiringChangelog_ = false;
        return;
    }

    if (!LastSnapshotInfo_) {
        LastSnapshotInfo_ = TSnapshotInfo{
            .SnapshotId = changelogId,
            .ReadOnly = EpochContext_->ReadOnly
        };
    } else {
        YT_VERIFY(LastSnapshotInfo_->SequenceNumber == -1);
        YT_VERIFY(LastSnapshotInfo_->SnapshotId == changelogId);
    }

    auto snapshotSequenceNumber = NextLoggedSequenceNumber_ - 1;
    YT_TLOG_INFO("Started building snapshot")
        .With("SnapshotId", changelogId)
        .With("SequenceNumber", snapshotSequenceNumber);

    PreviousChangelogAcquireTime_ = TInstant::Now();
    UpdateSnapshotBuildDeadline();

    LastSnapshotInfo_->SequenceNumber = snapshotSequenceNumber;
    LastSnapshotInfo_->Checksums.resize(CellManager_->GetTotalPeerCount());
    LastSnapshotInfo_->HasResponse.resize(CellManager_->GetTotalPeerCount());

    NextLoggedVersion_ = newNextLoggedVersion;

    YT_VERIFY(Changelog_->GetRecordCount() == 0);

    AcquiringChangelog_ = false;

    RotatingChangelog_ = true;
    auto result = WaitFor(LastLoggedMutationFuture_);
    RotatingChangelog_ = false;

    if (!result.IsOK()) {
        LoggingFailed_.Fire(TError("Error logging mutations")
            .With("changelog_id", oldChangelog->GetId())
            .With(result));
        THROW_ERROR(result);
    }

    BIND(&TDecoratedAutomaton::BuildSnapshot, DecoratedAutomaton_)
        .AsyncVia(EpochContext_->EpochUserAutomatonInvoker)
        .Run(Changelog_->GetId(), snapshotSequenceNumber, EpochContext_->ReadOnly)
        .Subscribe(
            BIND(&TLeaderCommitter::OnLocalSnapshotBuilt, MakeStrong(this), Changelog_->GetId())
                .Via(EpochContext_->EpochControlInvoker));
}

void TLeaderCommitter::LogMutations(std::vector<TMutationDraft> mutationDrafts)
{
    YT_ASSERT_THREAD_AFFINITY(ControlThread);

    std::vector<TSharedRef> recordsData;
    recordsData.reserve(mutationDrafts.size());

    auto timestamp = GetInstant();

    auto firstSequenceNumber = NextLoggedSequenceNumber_;
    for (int index = 0; index < std::ssize(mutationDrafts); ++index) {
        auto& mutationDraft = mutationDrafts[index];

        auto randomSeed = mutationDraft.RandomSeed;

        MutationHeader_.Clear(); // don't forget to cleanup the pooled instance
        MutationHeader_.set_reign(mutationDraft.Request.Reign);
        MutationHeader_.set_causal_dependency(mutationDraft.Request.CausalDependency.Underlying());
        MutationHeader_.set_mutation_type(mutationDraft.Request.Type);
        MutationHeader_.set_timestamp(timestamp.GetValue());
        MutationHeader_.set_random_seed(randomSeed);
        MutationHeader_.set_segment_id(NextLoggedVersion_.SegmentId);
        MutationHeader_.set_record_id(NextLoggedVersion_.RecordId);
        MutationHeader_.set_prev_random_seed(LastRandomSeed_);
        MutationHeader_.set_sequence_number(NextLoggedSequenceNumber_);
        MutationHeader_.set_term(EpochContext_->Term);
        if (mutationDraft.Request.MutationId) {
            ToProto(MutationHeader_.mutable_mutation_id(), mutationDraft.Request.MutationId);
        }

        auto recordData = SerializeMutationRecord(MutationHeader_, mutationDraft.Request.Data);
        recordsData.push_back(recordData);

        YT_VERIFY(mutationDraft.Promise);
        auto mutation = New<TPendingMutation>(
            NextLoggedVersion_,
            std::move(mutationDraft.Request),
            timestamp,
            randomSeed,
            LastRandomSeed_,
            NextLoggedSequenceNumber_,
            EpochContext_->Term,
            std::move(recordData),
            std::move(mutationDraft.Promise));

        LastRandomSeed_ = randomSeed;
        NextLoggedVersion_ = NextLoggedVersion_.Advance();
        ++NextLoggedSequenceNumber_;

        YT_TLOG_DEBUG("Logging mutation at leader")
            .With("SequenceNumber", mutation->SequenceNumber)
            .With("Version", mutation->Version)
            .WithFormat("RandomSeed", "%x", mutation->RandomSeed)
            .With("MutationType", mutation->Request.Type)
            .With("MutationId", mutation->Request.MutationId);

        if (!MutationQueue_.empty()) {
            YT_VERIFY(MutationQueue_.back()->SequenceNumber + 1 == mutation->SequenceNumber);
        }

        MutationQueueDataSize_ += GetMutationDataSize(mutation);
        MutationQueue_.push_back(std::move(mutation));
    }
    auto lastSequenceNumber = NextLoggedSequenceNumber_ - 1;

    MutationQueueSizeSummary_.Record(MutationQueue_.size());
    MutationQueueDataSizeSummary_.Record(MutationQueueDataSize_);

    auto future = Changelog_->Append(std::move(recordsData));
    LastLoggedMutationFuture_ = future.Apply(
        BIND(&TLeaderCommitter::OnMutationsLogged, MakeStrong(this), firstSequenceNumber, lastSequenceNumber)
            .AsyncVia(EpochContext_->EpochControlInvoker));

    MaybeCheckpoint();

    if (Config_->Get()->MinimizeCommitLatency) {
        FlushMutations();
    }
}

void TLeaderCommitter::OnMutationsLogged(
    i64 firstSequenceNumber,
    i64 lastSequenceNumber,
    const TError& error)
{
    YT_ASSERT_THREAD_AFFINITY(ControlThread);

    if (!error.IsOK()) {
        LoggingFailed_.Fire(TError("Error logging mutations")
            .With(error));
        return;
    }

    YT_TLOG_DEBUG("Mutations logged at leader")
        .WithFormat("SequenceNumbers", "%v-%v", firstSequenceNumber, lastSequenceNumber);

    auto& selfState = PeerStates_[CellManager_->GetSelfPeerId()];
    selfState.LastLoggedSequenceNumber = std::max(selfState.LastLoggedSequenceNumber, lastSequenceNumber);

    MaybePromoteCommittedSequenceNumber();
}

void TLeaderCommitter::OnCommittedSequenceNumberUpdated()
{
    YT_ASSERT_THREAD_AFFINITY(ControlThread);

    auto automatonSequenceNumber = DecoratedAutomaton_->GetSequenceNumber();
    YT_VERIFY(LastOffloadedSequenceNumber_ >= automatonSequenceNumber);
    YT_VERIFY(CommittedState_.SequenceNumber >= LastOffloadedSequenceNumber_);

    if (CommittedState_.SequenceNumber == LastOffloadedSequenceNumber_) {
        return;
    }

    auto queueStartSequenceNumber = MutationQueue_.front()->SequenceNumber;
    std::vector<TPendingMutationPtr> mutations;
    for (auto sequenceNumber = LastOffloadedSequenceNumber_ + 1; sequenceNumber <= CommittedState_.SequenceNumber; ++sequenceNumber) {
        auto queueIndex = sequenceNumber - queueStartSequenceNumber;
        if (queueIndex < 0 || queueIndex >= std::ssize(MutationQueue_)) {
            YT_TLOG_ALERT("Mutation is lost")
                .With("SequenceNumber", sequenceNumber)
                .With("QueueIndex", queueIndex)
                .With("MutationQueueSize", std::ssize(MutationQueue_));
            LoggingFailed_.Fire(TError("Mutation is lost")
                .With("sequence_number", sequenceNumber));
            return;
        }
        YT_VERIFY(MutationQueue_[queueIndex]->LocalCommitPromise);
        YT_VERIFY(MutationQueue_[queueIndex]->SequenceNumber == sequenceNumber);
        mutations.push_back(MutationQueue_[queueIndex]);
    }

    YT_VERIFY(LastOffloadedSequenceNumber_ + std::ssize(mutations) == CommittedState_.SequenceNumber);
    LastOffloadedSequenceNumber_ = CommittedState_.SequenceNumber;
    YT_UNUSED_FUTURE(ScheduleApplyMutations(std::move(mutations)));
}

TVersion TLeaderCommitter::GetNextLoggedVersion() const
{
    YT_ASSERT_THREAD_AFFINITY(ControlThread);

    return NextLoggedVersion_;
}

i64 TLeaderCommitter::GetLoggedSequenceNumber() const
{
    YT_ASSERT_THREAD_AFFINITY(ControlThread);

    return PeerStates_[CellManager_->GetSelfPeerId()].LastLoggedSequenceNumber;
}

i64 TLeaderCommitter::GetLastOffloadedSequenceNumber() const
{
    YT_ASSERT_THREAD_AFFINITY(ControlThread);

    return LastOffloadedSequenceNumber_;
}

////////////////////////////////////////////////////////////////////////////////

TFollowerCommitter::TFollowerCommitter(
    TConfigWrapperPtr config,
    const TDistributedHydraManagerOptions& options,
    TDecoratedAutomatonPtr decoratedAutomaton,
    TEpochContext* epochContext,
    TLogger logger,
    TProfiler profiler)
    : TCommitterBase(
        config,
        options,
        std::move(decoratedAutomaton),
        epochContext,
        std::move(logger),
        std::move(profiler),
        nullptr)
{ }

i64 TFollowerCommitter::GetLoggedSequenceNumber() const
{
    return LastLoggedSequenceNumber_;
}

void TFollowerCommitter::SetSequenceNumber(i64 appliedSequenceNumber, i64 loggedSequenceNumber)
{
    YT_ASSERT_THREAD_AFFINITY(ControlThread);

    YT_VERIFY(loggedSequenceNumber >= appliedSequenceNumber);

    YT_VERIFY(LoggedMutations_.empty());
    LastLoggedSequenceNumber_ = loggedSequenceNumber;

    YT_VERIFY(AcceptedMutations_.empty());
    LastAcceptedSequenceNumber_ = appliedSequenceNumber;

    YT_VERIFY(CommittedSequenceNumber_ == -1);
    CommittedSequenceNumber_ = appliedSequenceNumber;
}

void TFollowerCommitter::BuildMonitoring(TFluentMap fluent)
{
    YT_ASSERT_THREAD_AFFINITY(ControlThread);

    fluent
        .Item("last_logged_sequence_number").Value(LastLoggedSequenceNumber_)
        .Item("last_accepted_sequence_number").Value(LastAcceptedSequenceNumber_)
        .Item("committed_sequence_number").Value(CommittedSequenceNumber_)
        .Item("follower_recovery_complete").Value(RecoveryComplete_);
}

void TFollowerCommitter::CatchUp()
{
    RecoveryComplete_ = true;

    while (true) {
        Y_UNUSED(WaitFor(CaughtUpPromise_.ToFuture().ToUncancelable().WithTimeout(FollowerCatchupLoggingPeriod)));
        if (CaughtUpPromise_.IsSet()) {
            break;
        }
        // NB: Keep this diagnostics in sync with #CheckIfCaughtUp.
        YT_TLOG_INFO("Follower is still catching up")
            .With("AcceptedMutationCount", ssize(AcceptedMutations_))
            .With("LoggedMutationCount", ssize(LoggedMutations_))
            .With("CommittedSequenceNumberLag", CommittedSequenceNumber_ - DecoratedAutomaton_->GetSequenceNumber());
    }

    // Promise must be set by now.
    CaughtUpPromise_
        .GetOrCrash()
        .ThrowOnError();
}

void TFollowerCommitter::CheckIfCaughtUp()
{
    if (CaughtUpPromise_.IsSet()) {
        return;
    }

    if (!RecoveryComplete_) {
        return;
    }

    auto config = Config_->Get();
    if (ssize(AcceptedMutations_) > config->MaxCatchUpAcceptedMutationCount) {
        return;
    }

    if (ssize(LoggedMutations_) > config->MaxCatchUpLoggedMutationCount) {
        return;
    }

    if (CommittedSequenceNumber_ - DecoratedAutomaton_->GetSequenceNumber() > config->MaxCatchUpSequenceNumberGap) {
        return;
    }

    CaughtUpPromise_.TrySet();
}

bool TFollowerCommitter::AcceptMutations(
    i64 startSequenceNumber,
    const std::vector<TSharedRef>& recordsData)
{
    YT_ASSERT_THREAD_AFFINITY(ControlThread);

    auto expectedSequenceNumber = GetExpectedSequenceNumber();
    YT_TLOG_DEBUG("Trying to accept mutations")
        .With("ExpectedSequenceNumber", expectedSequenceNumber)
        .With("StartSequenceNumber", startSequenceNumber)
        .With("MutationCount", recordsData.size());

    if (startSequenceNumber == -1 || expectedSequenceNumber < startSequenceNumber) {
        return false;
    }

    auto startIndex = expectedSequenceNumber - startSequenceNumber;
    int acceptedCount = 0;
    for (auto index = startIndex; index < std::ssize(recordsData); ++index, ++acceptedCount) {
        DoAcceptMutation(recordsData[index]);
    }

    YT_TLOG_DEBUG_IF(acceptedCount > 0, "Mutations accepted")
        .WithFormat("SequenceNumbers", "%v-%v", expectedSequenceNumber, expectedSequenceNumber + acceptedCount - 1);

    CheckIfCaughtUp();

    return true;
}

void TFollowerCommitter::DoAcceptMutation(const TSharedRef& recordData)
{
    YT_ASSERT_THREAD_AFFINITY(ControlThread);

    TSharedRef mutationData;
    DeserializeMutationRecord(recordData, &MutationHeader_, &mutationData);

    TMutationRequest request;
    request.Reign = MutationHeader_.reign();
    request.CausalDependency = TCausalTime(MutationHeader_.causal_dependency());
    request.Type = std::move(*MutationHeader_.mutable_mutation_type());
    request.Data = std::move(mutationData);
    request.MutationId = FromProto<TMutationId>(MutationHeader_.mutation_id());

    AcceptedMutations_.push(
        New<TPendingMutation>(
            TPhysicalVersion(MutationHeader_.segment_id(), MutationHeader_.record_id()),
            std::move(request),
            FromProto<TInstant>(MutationHeader_.timestamp()),
            MutationHeader_.random_seed(),
            MutationHeader_.prev_random_seed(),
            MutationHeader_.sequence_number(),
            MutationHeader_.term(),
            recordData));

    ++LastAcceptedSequenceNumber_;
    YT_VERIFY(LastAcceptedSequenceNumber_ == MutationHeader_.sequence_number());
}

i64 TFollowerCommitter::GetExpectedSequenceNumber() const
{
    YT_ASSERT_THREAD_AFFINITY(ControlThread);

    return LastAcceptedSequenceNumber_ + 1;
}

i64 TFollowerCommitter::GetCommittedSequenceNumber() const
{
    return CommittedSequenceNumber_;
};

void TFollowerCommitter::LogMutations()
{
    YT_ASSERT_THREAD_AFFINITY(ControlThread);

    // Logging more than one batch at a time makes it difficult to promote LoggedSequenceNumber_ correctly.
    // (And creates other weird problems.)
    // We should at least have a barrier around PrepareNextChangelog.
    if (LoggingMutations_) {
        return;
    }
    LoggingMutations_ = true;

    i64 firstSequenceNumber = -1;
    i64 lastSequenceNumber = -1;

    std::vector<TSharedRef> recordsData;
    recordsData.reserve(AcceptedMutations_.size());

    auto isPersistenceEnabled = IsPersistenceEnabled(EpochContext_->CellManager, Options_);
    while (!AcceptedMutations_.empty()) {
        auto version = AcceptedMutations_.front()->Version;

        if ((!Changelog_ || version.SegmentId != Changelog_->GetId()) && isPersistenceEnabled) {
            if (!recordsData.empty()) {
                break;
            }

            auto preparationResult = PrepareNextChangelog(version);
            if (!preparationResult.IsOK()) {
                LoggingFailed_.Fire(TError("Error opening changelog")
                    .With("version", ToString(version))
                    .With(preparationResult));
            }
            preparationResult.ThrowOnError();
        }

        auto mutation = std::move(AcceptedMutations_.front());
        AcceptedMutations_.pop();

        if (firstSequenceNumber < 0) {
            firstSequenceNumber = mutation->SequenceNumber;
        } else {
            YT_VERIFY(mutation->SequenceNumber == lastSequenceNumber + 1);
        }
        lastSequenceNumber = mutation->SequenceNumber;

        // Rebuild LoggedMutations_ from retransmitted records without appending
        // the retained prefix again.
        if (!Changelog_ || version.RecordId >= Changelog_->GetRecordCount()) {
            YT_VERIFY(!Changelog_ || version.RecordId == Changelog_->GetRecordCount() + std::ssize(recordsData));
            recordsData.push_back(mutation->RecordData);
        } else {
            YT_VERIFY(mutation->SequenceNumber <= LastLoggedSequenceNumber_);
        }
        LoggedMutations_.push(std::move(mutation));
    }

    if (firstSequenceNumber < 0) {
        LoggingMutations_ = false;
        return;
    }

    if (!Changelog_ || recordsData.empty()) {
        YT_VERIFY(Changelog_ || !isPersistenceEnabled);
        OnMutationsLogged(firstSequenceNumber, lastSequenceNumber, TError());
        return;
    }

    YT_TLOG_DEBUG("Logging mutations at follower")
        .WithFormat("SequenceNumbers", "%v-%v", firstSequenceNumber, lastSequenceNumber);

    CheckIfCaughtUp();

    auto future = Changelog_->Append(std::move(recordsData));
    LastLoggedMutationFuture_ = future.Apply(
        BIND(&TFollowerCommitter::OnMutationsLogged, MakeStrong(this), firstSequenceNumber, lastSequenceNumber)
            .AsyncVia(EpochContext_->EpochControlInvoker));
}

void TFollowerCommitter::OnMutationsLogged(
    i64 firstSequenceNumber,
    i64 lastSequenceNumber,
    const TError& error)
{
    YT_ASSERT_THREAD_AFFINITY(ControlThread);

    if (!error.IsOK()) {
        LoggingFailed_.Fire(TError("Error logging mutations at follower")
            .With(error));
        return;
    }

    LastLoggedSequenceNumber_ = std::max(LastLoggedSequenceNumber_, lastSequenceNumber);

    YT_TLOG_DEBUG("Mutations logged at follower")
        .WithFormat("SequenceNumbers", "%v-%v", firstSequenceNumber, lastSequenceNumber)
        .With("LoggedSequenceNumber", LastLoggedSequenceNumber_);

    LoggingMutations_ = false;
}

TFuture<TFollowerCommitter::TCommitMutationsResult> TFollowerCommitter::CommitMutations(i64 committedSequenceNumber)
{
    YT_ASSERT_THREAD_AFFINITY(ControlThread);

    if (committedSequenceNumber > CommittedSequenceNumber_) {
        YT_TLOG_DEBUG("Committed sequence number promoted")
            .With("OldCommittedSequenceNumber", CommittedSequenceNumber_)
            .With("NewCommittedSequenceNumber", committedSequenceNumber);
        CommittedSequenceNumber_ = committedSequenceNumber;
    }

    std::vector<TPendingMutationPtr> mutations;
    while (!LoggedMutations_.empty()) {
        auto&& mutation = LoggedMutations_.front();
        if (mutation->SequenceNumber > CommittedSequenceNumber_) {
            break;
        }

        YT_VERIFY(!mutation->LocalCommitPromise);
        mutations.push_back(std::move(mutation));

        LoggedMutations_.pop();
    }

    if (mutations.empty()) {
        return {};
    }

    TCommitMutationsResult result{
        .FirstSequenceNumber = mutations.front()->SequenceNumber,
        .LastSequenceNumber = mutations.back()->SequenceNumber
    };

    YT_TLOG_DEBUG("Committing mutations at follower")
        .WithFormat("SequenceNumbers", "%v-%v", result.FirstSequenceNumber, result.LastSequenceNumber);

    CheckIfCaughtUp();

    return ScheduleApplyMutations(std::move(mutations))
        .Apply(BIND([=] { return result; }));
}

TFuture<void> TFollowerCommitter::TruncateChangelog(i64 lastSequenceNumber)
{
    YT_ASSERT_THREAD_AFFINITY(ControlThread);

    if (LoggingMutations_) {
        THROW_ERROR_EXCEPTION("Cannot truncate changelog while logging mutations");
    }

    if (CommittedSequenceNumber_ > lastSequenceNumber) {
        THROW_ERROR_EXCEPTION("Cannot truncate committed mutations records")
            .With("committed_sequence_number", CommittedSequenceNumber_)
            .With("last_sequence_number", lastSequenceNumber);
    }

    if (!Changelog_) {
        return OKFuture;
    }

    if (lastSequenceNumber >= LastLoggedSequenceNumber_) {
        return OKFuture;
    }

    auto header = WaitFor(ReadFirstMutationFromChangelog(Changelog_))
        .ValueOrThrow()
        .first;
    auto firstSequenceNumber = header.sequence_number();
    auto recordCount = Changelog_->GetRecordCount();

    if (firstSequenceNumber + recordCount != LastLoggedSequenceNumber_ + 1) {
        YT_TLOG_ALERT_AND_THROW("Follower committer state is inconsistent with changelog")
            .With("ChangelogId", Changelog_->GetId())
            .With("FirstSequenceNumber", firstSequenceNumber)
            .With("RecordCount", recordCount)
            .With("LastLoggedSequenceNumber", LastLoggedSequenceNumber_);
    }

    if (lastSequenceNumber + 1 < firstSequenceNumber) {
        THROW_ERROR_EXCEPTION("Last sequence number is out of current changelog range")
            .With("changelog_id", Changelog_->GetId())
            .With("last_sequence_number", lastSequenceNumber)
            .With("first_sequence_number", firstSequenceNumber);
    }

    auto adjustedRecordCount = lastSequenceNumber + 1 - firstSequenceNumber;
    return Changelog_->Truncate(adjustedRecordCount);
}

void TFollowerCommitter::Stop()
{
    YT_ASSERT_THREAD_AFFINITY(ControlThread);

    for (const auto& [id, changelogFuture] : NextChangelogs_) {
        auto changelogOrError = WaitForFast(changelogFuture);
        if (!changelogOrError.IsOK()) {
            YT_TLOG_DEBUG("Error opening changelog")
                .With(changelogOrError);
            continue;
        }
        CloseChangelog(changelogOrError.Value());
    }
    CloseChangelog(Changelog_);

    auto error = MakeStoppedError();
    CaughtUpPromise_.TrySet(error);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NHydra
