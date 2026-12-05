#include "distributed_hydra_manager.h"

#include "changelog.h"
#include "changelog_acquisition.h"
#include "changelog_discovery.h"
#include "changelog_store_helpers.h"
#include "config.h"
#include "config_wrapper.h"
#include "decorated_automaton.h"
#include "epoch.h"
#include "helpers.h"
#include "hydra_manager.h"
#include "hydra_service.h"
#include "hydra_service_proxy.h"
#include "lease_tracker.h"
#include "mutation.h"
#include "mutation_committer.h"
#include "mutation_context.h"
#include "private.h"
#include "recovery.h"
#include "serialize.h"
#include "snapshot.h"
#include "snapshot_discovery.h"
#include "state_hash_checker.h"

#include <yt/yt/server/lib/election/election_manager.h>
#include <yt/yt/server/lib/election/config.h>
#include <yt/yt/server/lib/election/public.h>

#include <yt/yt/ytlib/election/election_service_proxy.h>
#include <yt/yt/ytlib/election/cell_manager.h>
#include <yt/yt/ytlib/election/config.h>

#include <yt/yt/client/transaction_client/public.h>

#include <yt/yt/core/concurrency/context_switch.h>
#include <yt/yt/core/concurrency/scheduler.h>
#include <yt/yt/core/concurrency/thread_affinity.h>

#include <yt/yt/core/logging/log.h>

#include <yt/yt/core/rpc/response_keeper.h>
#include <yt/yt/core/rpc/server.h>
#include <yt/yt/core/rpc/service_detail.h>

#include <yt/yt/core/ytree/fluent.h>

#include <yt/yt/core/actions/cancelable_context.h>
#include <yt/yt/core/actions/invoker_detail.h>

#include <library/cpp/iterator/zip.h>

#include <library/cpp/yt/system/atomic_object.h>

#include <util/generic/cast.h>

#include <atomic>

namespace NYT::NHydra {

using namespace NElection;
using namespace NLogging;
using namespace NRpc;
using namespace NYTree;
using namespace NYson;
using namespace NConcurrency;
using namespace NHydra::NProto;

////////////////////////////////////////////////////////////////////////////////

DECLARE_REFCOUNTED_CLASS(TDistributedHydraManager)

DEFINE_ENUM(EGraceDelayStatus,
    (None)
    (GraceDelayDisabled)
    (GraceDelayExecuted)
    (PreviousLeaseAbandoned)
);

class TDistributedHydraManager
    : public IDistributedHydraManager
{
public:
    class TElectionCallbacks
        : public IElectionCallbacks
    {
    public:
        explicit TElectionCallbacks(TDistributedHydraManagerPtr owner)
            : Owner_(owner)
            , CancelableControlInvoker_(owner->CancelableControlInvoker_)
        { }

        void OnStartLeading(NElection::TEpochContextPtr epochContext) override
        {
            CancelableControlInvoker_->Invoke(BIND(
                &TDistributedHydraManager::OnElectionStartLeading,
                Owner_,
                epochContext));
        }

        void OnStopLeading(const TError& error) override
        {
            CancelableControlInvoker_->Invoke(BIND(
                &TDistributedHydraManager::OnElectionStopLeading,
                Owner_,
                error));
        }

        void OnStartFollowing(NElection::TEpochContextPtr epochContext) override
        {
            CancelableControlInvoker_->Invoke(BIND(
                &TDistributedHydraManager::OnElectionStartFollowing,
                Owner_,
                epochContext));
        }

        void OnStopFollowing(const TError& error) override
        {
            CancelableControlInvoker_->Invoke(BIND(
                &TDistributedHydraManager::OnElectionStopFollowing,
                Owner_,
                error));
        }

        void OnStopVoting(const TError& error) override
        {
            CancelableControlInvoker_->Invoke(BIND(
                &TDistributedHydraManager::OnElectionStopVoting,
                Owner_,
                error));
        }

        TPeerPriority GetPriority() override
        {
            auto owner = Owner_.Lock();
            if (!owner) {
                THROW_ERROR_EXCEPTION("Election priority is not available");
            }
            return owner->GetElectionPriority();
        }

        std::string FormatPriority(TPeerPriority priority) override
        {
            return Format("{Term: %v, SequenceNumber: %v, Boost: %v}",
                priority.first,
                priority.second / 2,
                priority.second % 2 == 1);
        }

    private:
        const TWeakPtr<TDistributedHydraManager> Owner_;
        const IInvokerPtr CancelableControlInvoker_;
    };

    TDistributedHydraManager(
        TDistributedHydraManagerConfigPtr config,
        IInvokerPtr controlInvoker,
        IInvokerPtr automatonInvoker,
        IAutomatonPtr automaton,
        IServerPtr rpcServer,
        IElectionManagerPtr electionManager,
        TCellId cellId,
        int totalPeerCount,
        IChangelogStoreFactoryPtr changelogStoreFactory,
        ISnapshotStorePtr snapshotStore,
        IAuthenticatorPtr authenticator,
        const TDistributedHydraManagerOptions& options,
        const TDistributedHydraManagerDynamicOptions& dynamicOptions)
        : StaticConfig_(config)
        , Config_(New<TConfigWrapper>(config))
        , RpcServer_(std::move(rpcServer))
        , ElectionManager_(std::move(electionManager))
        , ControlInvoker_(std::move(controlInvoker))
        , CancelableControlInvoker_(CancelableContext_->CreateInvoker(ControlInvoker_))
        , AutomatonInvoker_(std::move(automatonInvoker))
        , ChangelogStoreFactory_(std::move(changelogStoreFactory))
        , SnapshotStore_(std::move(snapshotStore))
        , Options_(options)
        , StateHashChecker_(New<TStateHashChecker>(Config_->Get()->MaxStateHashCheckerEntryCount, totalPeerCount, HydraLogger()))
        , DynamicOptions_(dynamicOptions)
        , ElectionCallbacks_(New<TElectionCallbacks>(this))
        , Profiler_(HydraProfiler().WithTag("cell_id", ToString(cellId)).WithSparse())
        , Logger(HydraLogger().WithTag("CellId", cellId))
        , LeaderSyncTimer_(Profiler_.Timer("/leader_sync_time"))
        , SerializeMutationsExecutor_(New<NConcurrency::TPeriodicExecutor>(
            ControlInvoker_,
            BIND(&TDistributedHydraManager::SerializeMutations, MakeWeak(this)),
            Config_->Get()->MutationSerializationPeriod))
        , DecoratedAutomaton_(New<TDecoratedAutomaton>(
            Config_,
            Options_,
            automaton,
            AutomatonInvoker_,
            ControlInvoker_,
            SnapshotStore_,
            StateHashChecker_,
            Logger,
            Profiler_))
        , HydraService_(New<THydraService>(
            this,
            ControlInvoker_,
            cellId,
            authenticator))
        , InternalHydraService_(New<TInternalHydraService>(
            this,
            ControlInvoker_,
            cellId,
            authenticator))
    {
        YT_ASSERT_INVOKER_THREAD_AFFINITY(ControlInvoker_, ControlThread);
        YT_ASSERT_INVOKER_THREAD_AFFINITY(AutomatonInvoker_, AutomatonThread);

        Config_->SubscribeChanged(BIND_NO_PROPAGATE(&TDistributedHydraManager::OnConfigChanged, MakeWeak(this)));

        Profiler_.AddFuncGauge("/leading", MakeStrong(this), [this] {
            return IsLeader();
        });
        Profiler_.AddFuncGauge("/active", MakeStrong(this), [this] {
            return IsActive();
        });
    }

    void Initialize() override
    {
        YT_ASSERT_THREAD_AFFINITY(ControlThread);

        if (ControlState_ != EPeerState::None) {
            return;
        }

        DecoratedAutomaton_->Initialize();

        RpcServer_->RegisterService(HydraService_);
        RpcServer_->RegisterService(InternalHydraService_);

        YT_TLOG_INFO("Hydra instance initialized");

        ControlState_ = EPeerState::Elections;

        SerializeMutationsExecutor_->Start();

        Participate();
    }

    TFuture<void> Finalize() override
    {
        YT_ASSERT_THREAD_AFFINITY(ControlThread);

        if (ControlState_ == EPeerState::Stopped) {
            return OKFuture;
        }

        YT_TLOG_INFO("Hydra instance is finalizing");

        auto error = TError("Hydra instance is finalizing");
        return ElectionManager_->Abandon(error)
            .Apply(BIND([=, this, this_ = MakeStrong(this)] {
                CancelableContext_->Cancel(error);

                if (ControlState_ != EPeerState::None) {
                    RpcServer_->UnregisterService(HydraService_);
                    RpcServer_->UnregisterService(InternalHydraService_);
                }

                StopEpoch();

                ControlState_ = EPeerState::Stopped;

                LeaderRecovered_ = false;
                FollowerRecovered_ = false;
            }).AsyncVia(ControlInvoker_))
            .Apply(BIND(&TDistributedHydraManager::DoFinalize, MakeStrong(this))
                .AsyncVia(AutomatonInvoker_));
    }

    IElectionCallbacksPtr GetElectionCallbacks() override
    {
        YT_ASSERT_THREAD_AFFINITY_ANY();

        return ElectionCallbacks_;
    }

    EPeerState GetControlState() const override
    {
        YT_ASSERT_THREAD_AFFINITY_ANY();

        return ControlState_;
    }

    TReign GetLastMutationReign() const override
    {
        YT_ASSERT_THREAD_AFFINITY_ANY();

        return DecoratedAutomaton_->GetLastMutationReign();
    }

    EPeerState GetAutomatonState() const override
    {
        YT_ASSERT_THREAD_AFFINITY_ANY();

        return DecoratedAutomaton_->GetState();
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

    // Checks if peer is a leader of a quorum and is ready to carry out system actions,
    // such as building a snapshot, but still is denying mutations.
    bool IsSystemLeader() const
    {
        YT_ASSERT_THREAD_AFFINITY_ANY();

        return DecoratedAutomaton_->GetState() == EPeerState::Leading && LeaderLease_->IsValid();
    }

    bool IsActiveLeader() const override
    {
        YT_ASSERT_THREAD_AFFINITY_ANY();

        return IsSystemLeader() && LeaderRecovered_;
    }

    bool IsActiveFollower() const override
    {
        YT_ASSERT_THREAD_AFFINITY_ANY();

        return DecoratedAutomaton_->GetState() == EPeerState::Following && FollowerRecovered_;
    }

    TCancelableContextPtr GetControlCancelableContext() const override
    {
        YT_ASSERT_THREAD_AFFINITY(ControlThread);

        return ControlEpochContext_ ? ControlEpochContext_->CancelableContext : nullptr;
    }

    TCancelableContextPtr GetAutomatonCancelableContext() const override
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        return AutomatonEpochContext_ ? AutomatonEpochContext_->CancelableContext : nullptr;
    }

    TEpochId GetAutomatonEpochId() const override
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        return AutomatonEpochContext_ ? AutomatonEpochContext_->EpochId : TEpochId();
    }

    int GetAutomatonTerm() const override
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        return AutomatonEpochContext_ ? AutomatonEpochContext_->Term.load() : InvalidTerm;
    }

    void Reconfigure(TDynamicDistributedHydraManagerConfigPtr dynamicConfig) override
    {
        YT_ASSERT_THREAD_AFFINITY_ANY();

        Config_->Set(StaticConfig_->ApplyDynamic(dynamicConfig));
    }

    ELogLevel GetMutationHandlerFailureLogLevel(TStringBuf mutationType) const override
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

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

    bool IsEnteringReadOnlyMode() const override
    {
        YT_ASSERT_THREAD_AFFINITY_ANY();

        auto epochContext = AtomicEpochContext_.Acquire();
        if (!epochContext) {
            return false;
        }

        return epochContext->EnteringReadOnlyMode;
    }

    bool CanBuildSnapshot() const
    {
        YT_ASSERT_THREAD_AFFINITY(ControlThread);

        const auto& epochContext = ControlEpochContext_;
        const auto& leaderCommitter = epochContext->LeaderCommitter;
        return leaderCommitter->CanBuildSnapshot() && !epochContext->EnteringReadOnlyMode;
    }

    TFuture<int> BuildSnapshot(
        bool setReadOnly,
        bool waitForSnapshotCompletion,
        bool enableAutomatonReadOnlyBarrier) override
    {
        YT_ASSERT_THREAD_AFFINITY(ControlThread);

        auto epochContext = ControlEpochContext_;
        if (!IsSystemLeader() || !epochContext || !epochContext->LeaderCommitter) {
            return MakeFuture<int>(TError(
                NRpc::EErrorCode::Unavailable,
                "Not an active leader"));
        }
        const auto& leaderCommitter = epochContext->LeaderCommitter;

        if (GetReadOnly()) {
            if (setReadOnly) {
                auto result = leaderCommitter->GetLastSnapshotFuture(waitForSnapshotCompletion, setReadOnly);
                if (result) {
                    return *result;
                }
            }

            auto loggedVersion = leaderCommitter->GetNextLoggedVersion();
            auto lastSnapshotId = DecoratedAutomaton_->GetLastSuccessfulSnapshotId();
            if (loggedVersion.RecordId == 0 && loggedVersion.SegmentId == lastSnapshotId) {
                return MakeFuture<int>(TError(
                    NHydra::EErrorCode::ReadOnlySnapshotBuilt,
                    "The requested read-only snapshot was already built and its result was already lost")
                    .With("snapshot_id", lastSnapshotId));
            }
            return MakeFuture<int>(TError(
                NHydra::EErrorCode::ReadOnlySnapshotBuildFailed,
                "Cannot build a snapshot in read-only mode"));
        }

        if (!CanBuildSnapshot()) {
            return MakeFuture<int>(TError(
                NRpc::EErrorCode::Unavailable,
                "Snapshot is already being built"));
        }

        if (setReadOnly) {
            epochContext->EnteringReadOnlyMode = true;
            if (enableAutomatonReadOnlyBarrier) {
                // After we start entering read-only mode, no more mutations that make transactions
                // prepared (hopefully) can be scheduled. We commit a heartbeat mutation here to ensure
                // all already scheduled mutations are flushed and applied, so then
                // we can wait for barrier.
                auto result = WaitFor(CommitMutation(MakeSystemMutationRequest(HeartbeatMutationType)));
                if (!result.IsOK()) {
                    epochContext->EnteringReadOnlyMode = false;
                    result.ThrowOnError();
                }
                auto readyToEnterReadOnlyMode = WaitForFast(DecoratedAutomaton_->GetReadyToEnterReadOnlyMode());
                if (!readyToEnterReadOnlyMode.IsOK()) {
                    epochContext->EnteringReadOnlyMode = false;
                    YT_TLOG_ALERT("Failed to become ready to enter read-only mode")
                        .With(readyToEnterReadOnlyMode);
                    ScheduleRestart(epochContext, readyToEnterReadOnlyMode);
                    return MakeFuture<int>(TError(
                        NHydra::EErrorCode::ReadOnlySnapshotBuildFailed,
                        "Failed to become ready to enter read-only mode")
                        .With(readyToEnterReadOnlyMode));
                }
            }

            auto result = WaitFor(CommitMutation(MakeSystemMutationRequest(EnterReadOnlyMutationType)));
            epochContext->EnteringReadOnlyMode = false;
            result.ThrowOnError();
        }

        return leaderCommitter->BuildSnapshot(waitForSnapshotCompletion, setReadOnly);
    }

    TYsonProducer GetMonitoringProducer() override
    {
        YT_ASSERT_THREAD_AFFINITY_ANY();

        return BIND([=, this, this_ = MakeStrong(this)] (IYsonConsumer* consumer) {
            YT_ASSERT_THREAD_AFFINITY_ANY();
            auto epochContext = AtomicEpochContext_.Acquire();

            BuildYsonFluently(consumer)
                .BeginMap()
                    .DoIf(static_cast<bool>(epochContext), [&] (TFluentMap fluent) {
                        auto selfId = epochContext->CellManager->GetSelfPeerId();
                        fluent
                            .Item("term").Value(epochContext->Term)
                            .Item("epoch_id").Value(epochContext->EpochId)
                            .Item("leader_id").Value(epochContext->LeaderId)
                            .Item("self_id").Value(selfId)
                            .Item("voting").Value(epochContext->CellManager->GetPeerConfig(selfId)->Voting)
                            .Item("entering_read_only_mode").Value(epochContext->EnteringReadOnlyMode)
                            .Item("catching_up").Value(epochContext->CatchingUp)
                            .Item("leader_switch_started").Value(epochContext->LeaderSwitchStarted)
                            .Item("leader_lease_expired").Value(epochContext->LeaderLeaseExpired)
                            .Item("acquiring_changelog").Value(epochContext->AcquiringChangelog)
                            .Item("frozen").Value(epochContext->Frozen)
                            .DoIf(epochContext->Frozen && Options_.Testing, [&] (TFluentMap fluent) {
                                fluent
                                    .Item("logged_sequence_number").Value(epochContext->FollowerCommitter->GetLoggedSequenceNumber())
                                    .Item("committed_sequence_number").Value(epochContext->FollowerCommitter->GetCommittedSequenceNumber());
                            });
                            // TODO(aleksandra-zh): add stuff.
                    })
                    .Item("state").Value(DecoratedAutomaton_->GetState())

                    .Item("automaton_version").Value(ToString(DecoratedAutomaton_->GetAutomatonVersion()))
                    .Item("automaton_random_seed").Value(DecoratedAutomaton_->GetRandomSeed())
                    .Item("automaton_sequence_number").Value(DecoratedAutomaton_->GetSequenceNumber())
                    .Item("automaton_state_hash").Value(DecoratedAutomaton_->GetStateHash())

                    .Item("active").Value(IsActive())
                    .Item("active_leader").Value(IsActiveLeader())
                    .Item("active_follower").Value(IsActiveFollower())
                    .Item("read_only").Value(GetReadOnly())
                    .Item("warming_up").Value(Options_.ResponseKeeper ? Options_.ResponseKeeper->IsWarmingUp() : false)
                    .Item("grace_delay_status").Value(GraceDelayStatus_.load())

                    .Item("building_snapshot").Value(DecoratedAutomaton_->IsBuildingSnapshotNow())
                    .Item("last_snapshot_id").Value(DecoratedAutomaton_->GetLastSuccessfulSnapshotId())
                    .Item("last_snapshot_read_only").Value(DecoratedAutomaton_->GetLastSuccessfulSnapshotReadOnly())
                    .Item("last_snapshot_id_used_for_recovery").Value(DecoratedAutomaton_->GetLastSnapshotIdUsedForRecovery())
                    .Item("discombobulated").Value(IsDiscombobulated())
                .EndMap();
        });
    }

    TPeerIdSet GetAlivePeerIds() override
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        return AutomatonEpochContext_ ? AutomatonEpochContext_->AlivePeerIds.Load() : TPeerIdSet();
    }

    TFuture<void> SyncWithLeader() override
    {
        YT_ASSERT_THREAD_AFFINITY_ANY();

        auto epochContext = DecoratedAutomaton_->GetEpochContext();
        if (!epochContext || !IsActive()) {
            return MakeFuture(TError(
                NRpc::EErrorCode::Unavailable,
                "Not an active peer"));
        }

        if (epochContext->LeaderId == epochContext->CellManager->GetSelfPeerId() ||
            epochContext->Discombobulated)
        {
            // NB: Leader lease is already checked in IsActive.
            return OKFuture;
        }

        return epochContext->LeaderSyncBatcher->Run();
    }

    TFuture<TMutationResponse> Forward(TMutationRequest&& request)
    {
        // TODO(aleksandra-zh): Change affinity to any.
        YT_ASSERT_THREAD_AFFINITY(ControlThread);

        if (!ControlEpochContext_) {
            return MakeFuture<TMutationResponse>(TError(
                NRpc::EErrorCode::Unavailable,
                "Peer is not active"));
        }

        auto epochContext = ControlEpochContext_;

        const auto& cellManager = epochContext->CellManager;
        auto channel = cellManager->GetPeerChannel(epochContext->LeaderId);
        YT_VERIFY(channel);

        TInternalHydraServiceProxy proxy(channel);
        proxy.SetDefaultTimeout(Config_->Get()->CommitForwardingRpcTimeout);

        auto req = proxy.CommitMutation();
        req->set_type(request.Type);
        req->set_reign(request.Reign);
        req->set_causal_dependency(request.CausalDependency.Underlying());
        if (request.MutationId) {
            ToProto(req->mutable_mutation_id(), request.MutationId);
            req->set_retry(request.Retry);
        }
        req->Attachments().push_back(request.Data);

        return req->Invoke().Apply(BIND([] (const TInternalHydraServiceProxy::TErrorOrRspCommitMutationPtr& rspOrError) {
            THROW_ERROR_EXCEPTION_IF_FAILED(rspOrError, "Error forwarding mutation to leader");
            const auto& rsp = rspOrError.Value();
            // Don't use response keeper for that in case mutation does not have mutation id.
            // (Could probably also generate it here, but let's not).
            auto groundUpdateQueueSequenceNumber = rsp->has_ground_update_queue_sequence_number()
                ? std::make_optional(rsp->ground_update_queue_sequence_number())
                : std::nullopt;
            return TMutationResponse{
                EMutationResponseOrigin::LeaderForwarding,
                TSharedRefArray(rsp->Attachments(), TSharedRefArray::TMoveParts{}),
                groundUpdateQueueSequenceNumber
            };
        }));
    }

    TMutationRequest MakeSystemMutationRequest(const std::string& mutationType)
    {
        return {
            .Reign = GetCurrentReign(),
            .Type = mutationType
        };
    }

    TFuture<TMutationResponse> CommitMutation(TMutationRequest&& request) override
    {
        YT_ASSERT_THREAD_AFFINITY_ANY();

        auto state = GetAutomatonState();
        switch (state) {
            case EPeerState::Leading: {
                if (!LeaderRecovered_) {
                    return MakeFuture<TMutationResponse>(TError(
                        NRpc::EErrorCode::Unavailable,
                        "Leader has not recovered yet"));
                }

                return EnqueueMutation(std::move(request));
            }

            case EPeerState::Following:
                if (!request.AllowLeaderForwarding) {
                    return MakeFuture<TMutationResponse>(TError(
                        NRpc::EErrorCode::Unavailable,
                        "Leader mutation forwarding is not allowed"));
                }

                return BIND(&TDistributedHydraManager::Forward, MakeStrong(this))
                    .AsyncVia(ControlInvoker_)
                    .Run(std::move(request));

            default:
                return MakeFuture<TMutationResponse>(TError(
                    NRpc::EErrorCode::Unavailable,
                    "Peer is in %Qlv state",
                    state));
        }
    }

    TReign GetCurrentReign() override
    {
        return DecoratedAutomaton_->GetCurrentReign();
    }

    bool GetReadOnly() const override
    {
        YT_ASSERT_THREAD_AFFINITY_ANY();

        if (auto epochContext = AtomicEpochContext_.Acquire()) {
            return epochContext->ReadOnly;
        }
        return false;
    }

    TCausalState GetCausalStateOrThrow(std::optional<TCausalTime> causalTime) const override
    {
        return DecoratedAutomaton_->GetCausalStateOrThrow(causalTime);
    }

    TLogicalTime GetLogicalTime() const override
    {
        YT_ASSERT_THREAD_AFFINITY_ANY();

        return DecoratedAutomaton_->GetLogicalTime();
    }

    bool IsDiscombobulated() const override
    {
        YT_ASSERT_THREAD_AFFINITY_ANY();

        if (auto epochContext = AtomicEpochContext_.Acquire()) {
            return epochContext->Discombobulated;
        }
        return false;
    }

    i64 GetSequenceNumber() const override
    {
        YT_ASSERT_THREAD_AFFINITY_ANY();

        return DecoratedAutomaton_->GetSequenceNumber();
    }

    TError GetLastRestartError() const override
    {
        YT_ASSERT_THREAD_AFFINITY(ControlThread);

        return LastRestartError_;
    }

    TDistributedHydraManagerDynamicOptions GetDynamicOptions() const override
    {
        YT_ASSERT_THREAD_AFFINITY_ANY();

        return DynamicOptions_.Load();
    }

    void SetDynamicOptions(const TDistributedHydraManagerDynamicOptions& options) override
    {
        YT_ASSERT_THREAD_AFFINITY_ANY();

        DynamicOptions_.Store(options);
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

    DEFINE_SIGNAL_OVERRIDE(TFuture<void>(), LeaderLeaseCheck);

    DEFINE_SIGNAL_OVERRIDE(void(), PrerequisiteTransactionAborted);

private:
    const TCancelableContextPtr CancelableContext_ = New<TCancelableContext>();

    const TDistributedHydraManagerConfigPtr StaticConfig_;
    const TConfigWrapperPtr Config_;
    const IServerPtr RpcServer_;
    const IElectionManagerPtr ElectionManager_;
    const IInvokerPtr ControlInvoker_;
    const IInvokerPtr CancelableControlInvoker_;
    const IInvokerPtr AutomatonInvoker_;
    const IChangelogStoreFactoryPtr ChangelogStoreFactory_;
    const ISnapshotStorePtr SnapshotStore_;
    const TDistributedHydraManagerOptions Options_;
    const TStateHashCheckerPtr StateHashChecker_;

    TAtomicObject<TDistributedHydraManagerDynamicOptions> DynamicOptions_;

    const IElectionCallbacksPtr ElectionCallbacks_;

    const NProfiling::TProfiler Profiler_;

    const TLogger Logger;

    THashMap<std::string, NProfiling::TCounter> RestartCounter_;
    NProfiling::TEventTimer LeaderSyncTimer_;

    const TLeaderLeasePtr LeaderLease_ = New<TLeaderLease>();
    const NConcurrency::TPeriodicExecutorPtr SerializeMutationsExecutor_;

    TMutationDraftQueue MutationDraftQueue_;

    int SnapshotId_ = InvalidSegmentId;
    TFuture<TRemoteSnapshotParams> SnapshotFuture_;

    std::atomic<bool> LeaderRecovered_ = false;
    std::atomic<bool> FollowerRecovered_ = false;
    std::atomic<EGraceDelayStatus> GraceDelayStatus_ = EGraceDelayStatus::None;
    std::atomic<EPeerState> ControlState_ = EPeerState::None;

    TSystemLockGuard SystemLockGuard_;

    IChangelogStorePtr ChangelogStore_;
    std::optional<TElectionPriority> ElectionPriority_;
    bool EnablePriorityBoost_ = false;
    TPromise<void> ParticipationPromise_ = NewPromise<void>();

    TDecoratedAutomatonPtr DecoratedAutomaton_;

    TEpochContextPtr ControlEpochContext_;
    TEpochContextPtr AutomatonEpochContext_;
    TAtomicIntrusivePtr<TEpochContext> AtomicEpochContext_;

    TAtomicObject<TPeerIdSet> AlivePeerIds_;

    TError LastRestartError_;

    class TOwnedHydraServiceBase
        : public THydraServiceBase
    {
    protected:
        TOwnedHydraServiceBase(
            TDistributedHydraManagerPtr owner,
            IInvokerPtr invoker,
            const TServiceDescriptor& descriptor,
            TCellId cellId,
            IAuthenticatorPtr authenticator)
            : THydraServiceBase(
                owner,
                invoker,
                descriptor,
                HydraLogger().WithTag("CellId", cellId),
                CreateHydraManagerUpstreamSynchronizer(owner),
                TServiceOptions{
                    .RealmId = cellId,
                    .Authenticator = std::move(authenticator),
                })
            , Owner_(owner)
        { }

        TDistributedHydraManagerPtr GetOwnerOrThrow()
        {
            auto owner = Owner_.Lock();
            if (!owner) {
                THROW_ERROR_EXCEPTION(NRpc::EErrorCode::Unavailable, "Service is shutting down");
            }
            return owner;
        }

    private:
        const TWeakPtr<TDistributedHydraManager> Owner_;
    };

    class THydraService
        : public TOwnedHydraServiceBase
    {
    public:
        THydraService(
            TDistributedHydraManagerPtr distributedHydraManager,
            IInvokerPtr controlInvoker,
            TCellId cellId,
            IAuthenticatorPtr authenticator)
        : TOwnedHydraServiceBase(
            distributedHydraManager,
            controlInvoker,
            THydraServiceProxy::GetDescriptor(),
            cellId,
            std::move(authenticator))
        {
            RegisterMethod(RPC_SERVICE_METHOD_DESC(ForceBuildSnapshot));
            RegisterMethod(RPC_SERVICE_METHOD_DESC(ForceSyncWithLeader));
            RegisterMethod(RPC_SERVICE_METHOD_DESC(Poke));
            RegisterMethod(RPC_SERVICE_METHOD_DESC(PrepareLeaderSwitch));
            RegisterMethod(RPC_SERVICE_METHOD_DESC(ForceRestart));
            RegisterMethod(RPC_SERVICE_METHOD_DESC(GetPeerState));
            RegisterMethod(RPC_SERVICE_METHOD_DESC(ResetStateHash));
            RegisterMethod(RPC_SERVICE_METHOD_DESC(ExitReadOnly));
            RegisterMethod(RPC_SERVICE_METHOD_DESC(DiscombobulateNonvotingPeers));
            RegisterMethod(RPC_SERVICE_METHOD_DESC(Freeze));
            RegisterMethod(RPC_SERVICE_METHOD_DESC(TruncateChangelog));
        }

    private:
        DECLARE_RPC_SERVICE_METHOD(NHydra::NProto, ForceBuildSnapshot)
        {
            bool setReadOnly = request->set_read_only();
            bool waitForSnapshotCompletion = request->wait_for_snapshot_completion();
            bool enableAutomatonReadOnlyBarrier = request->enable_automaton_read_only_barrier();
            context->AnnotateRequest()
                .With("SetReadOnly", setReadOnly)
                .With("WaitForSnapshotCompletion", waitForSnapshotCompletion)
                .With("EnableAutomatonReadOnlyBarrier", enableAutomatonReadOnlyBarrier);

            auto owner = GetOwnerOrThrow();
            int snapshotId = WaitFor(owner->BuildSnapshot(setReadOnly, waitForSnapshotCompletion, enableAutomatonReadOnlyBarrier))
                .ValueOrThrow();

            context->AnnotateResponse()
                .With("SnapshotId", snapshotId);

            response->set_snapshot_id(snapshotId);

            context->Reply();
        }

        DECLARE_RPC_SERVICE_METHOD(NHydra::NProto, ForceSyncWithLeader)
        {
            context->AnnotateRequest();

            auto owner = GetOwnerOrThrow();
            context->ReplyFrom(owner->SyncWithLeader());
        }

        DECLARE_RPC_SERVICE_METHOD(NHydra::NProto, PrepareLeaderSwitch)
        {
            context->AnnotateRequest();

            auto owner = GetOwnerOrThrow();
            owner->PrepareLeaderSwitch();

            context->Reply();
        }

        DECLARE_RPC_SERVICE_METHOD(NHydra::NProto, Poke)
        {
            context->AnnotateRequest();

            auto owner = GetOwnerOrThrow();
            owner->CommitMutation(TMutationRequest{.Reign = owner->GetCurrentReign()})
                .Subscribe(BIND([=] (const TErrorOr<TMutationResponse>& result) {
                    context->Reply(result);
                }));
        }

        DECLARE_RPC_SERVICE_METHOD(NHydra::NProto, ForceRestart)
        {
            auto reason = FromProto<TError>(request->reason());
            auto armPriorityBoost = request->arm_priority_boost();
            context->AnnotateRequest()
                .With("Reason", reason)
                .With("ArmPriorityBoost", armPriorityBoost);

            auto owner = GetOwnerOrThrow();
            owner->ForceRestart(reason, armPriorityBoost);

            context->Reply();
        }

        DECLARE_RPC_SERVICE_METHOD(NHydra::NProto, GetPeerState)
        {
            context->AnnotateRequest();

            auto owner = GetOwnerOrThrow();
            auto state = owner->GetControlState();

            context->AnnotateResponse()
                .With("PeerState", state);

            response->set_peer_state(ToUnderlying(state));
            context->Reply();
        }

        DECLARE_RPC_SERVICE_METHOD(NHydra::NProto, ResetStateHash)
        {
            context->AnnotateRequest()
                .WithFormat("NewStateHash", "%x", request->new_state_hash());
            context->AnnotateResponse();

            auto owner = GetOwnerOrThrow();

            auto mutation = CreateMutation(owner, *request);
            YT_UNUSED_FUTURE(mutation->CommitAndReply(context));
        }

        DECLARE_RPC_SERVICE_METHOD(NHydra::NProto, ExitReadOnly)
        {
            context->AnnotateRequest();

            auto owner = GetOwnerOrThrow();
            if (!owner->IsActiveLeader()) {
                THROW_ERROR_EXCEPTION(
                    NRpc::EErrorCode::Unavailable,
                    "Not an active leader");
            }

            owner->CommitMutation(owner->MakeSystemMutationRequest(ExitReadOnlyMutationType))
                .Subscribe(BIND_NO_PROPAGATE([=] (const TErrorOr<TMutationResponse>& result) {
                    if (!result.IsOK()) {
                        context->Reply(result);
                        return;
                    }

                    if (owner->GetReadOnly()) {
                        owner->ScheduleQuorumRestart(owner->ControlEpochContext_, TError("Exited read-only mode"));
                    }
                    context->Reply();
                }).Via(owner->ControlInvoker_));
        }

        DECLARE_RPC_SERVICE_METHOD(NHydra::NProto, DiscombobulateNonvotingPeers)
        {
            context->AnnotateRequest();

            auto owner = GetOwnerOrThrow();
            owner->DiscombobulateNonvotingPeers();

            context->Reply();
        }

        DECLARE_RPC_SERVICE_METHOD(NHydra::NProto, Freeze)
        {
            auto term = request->term();
            context->AnnotateRequest()
                .With("Term", term);

            auto owner = GetOwnerOrThrow();
            owner->Freeze(term);

            context->Reply();
        }

        DECLARE_RPC_SERVICE_METHOD(NHydra::NProto, TruncateChangelog)
        {
            auto lastSequenceNumber = request->last_sequence_number();
            context->AnnotateRequest()
                .With("LastSequenceNumber", lastSequenceNumber);

            auto owner = GetOwnerOrThrow();
            owner->TruncateChangelog(lastSequenceNumber);

            context->Reply();
        }
    };
    const TIntrusivePtr<THydraService> HydraService_;

    class TInternalHydraService
        : public TOwnedHydraServiceBase
    {
    public:
        TInternalHydraService(
            TDistributedHydraManagerPtr distributedHydraManager,
            IInvokerPtr controlInvoker,
            TCellId cellId,
            NRpc::IAuthenticatorPtr authenticator)
        : TOwnedHydraServiceBase(
            distributedHydraManager,
            controlInvoker,
            TInternalHydraServiceProxy::GetDescriptor(),
            cellId,
            std::move(authenticator))
        {
            RegisterMethod(RPC_SERVICE_METHOD_DESC(LookupSnapshot));
            RegisterMethod(RPC_SERVICE_METHOD_DESC(ReadSnapshot)
                .SetStreamingEnabled(true)
                .SetCancelable(true));
            RegisterMethod(RPC_SERVICE_METHOD_DESC(LookupChangelog));
            RegisterMethod(RPC_SERVICE_METHOD_DESC(GetLatestChangelogId));
            RegisterMethod(RPC_SERVICE_METHOD_DESC(ReadChangeLog)
                .SetCancelable(true));
            RegisterMethod(RPC_SERVICE_METHOD_DESC(AcceptMutations));
            RegisterMethod(RPC_SERVICE_METHOD_DESC(PingFollower));
            RegisterMethod(RPC_SERVICE_METHOD_DESC(AcquireChangelog));
            RegisterMethod(RPC_SERVICE_METHOD_DESC(SyncWithLeader));
            RegisterMethod(RPC_SERVICE_METHOD_DESC(CommitMutation));
            RegisterMethod(RPC_SERVICE_METHOD_DESC(AbandonLeaderLease));
            RegisterMethod(RPC_SERVICE_METHOD_DESC(ReportMutationsStateHashes));
            RegisterMethod(RPC_SERVICE_METHOD_DESC(Discombobulate));
        }

    private:
        DECLARE_RPC_SERVICE_METHOD(NProto, LookupSnapshot)
        {
            auto maxSnapshotId = request->max_snapshot_id();
            auto exactId = request->exact_id();
            context->AnnotateRequest()
                .With("MaxSnapshotId", maxSnapshotId)
                .With("ExactId", exactId);

            auto owner = GetOwnerOrThrow();

            auto snapshotId = maxSnapshotId;
            if (!exactId) {
                snapshotId = WaitFor(owner->SnapshotStore_->GetLatestSnapshotId(maxSnapshotId))
                    .ValueOrThrow();
            }

            response->set_snapshot_id(snapshotId);

            if (snapshotId != InvalidSegmentId) {
                auto reader = owner->SnapshotStore_->CreateReader(snapshotId);
                WaitFor(reader->Open())
                    .ThrowOnError();

                auto params = reader->GetParams();
                response->set_compressed_length(params.CompressedLength);
                response->set_uncompressed_length(params.UncompressedLength);
                response->set_checksum(params.Checksum);
                *response->mutable_meta() = params.Meta;
            }

            context->AnnotateResponse()
                .With("SnapshotId", snapshotId);
            context->Reply();
        }

        DECLARE_RPC_SERVICE_METHOD(NProto, ReadSnapshot)
        {
            auto snapshotId = request->snapshot_id();
            context->AnnotateRequest()
                .With("SnapshotId", snapshotId)
                .With("ResponseCodec", context->GetResponseCodec());

            auto owner = GetOwnerOrThrow();
            auto reader = owner->SnapshotStore_->CreateReader(snapshotId);

            WaitFor(reader->Open())
                .ThrowOnError();

            HandleInputStreamingRequest(context, reader);
        }

        DECLARE_RPC_SERVICE_METHOD(NProto, LookupChangelog)
        {
            int changelogId = request->changelog_id();
            context->AnnotateRequest()
                .With("ChangelogId", changelogId);

            auto owner = GetOwnerOrThrow();
            auto [recordCount, firstSequenceNumber] = owner->LookupChangelog(changelogId);

            response->set_record_count(recordCount);
            if (firstSequenceNumber) {
                response->set_first_sequence_number(*firstSequenceNumber);
            }

            context->AnnotateResponse()
                .With("RecordCount", recordCount)
                .With("FirstSequenceNumber", firstSequenceNumber);
            context->Reply();
        }

        DECLARE_RPC_SERVICE_METHOD(NProto, GetLatestChangelogId)
        {
            context->AnnotateRequest();

            auto owner = GetOwnerOrThrow();
            auto [changelogId, term] = owner->GetLatestChangelogId();

            response->set_changelog_id(changelogId);
            response->set_term(term);

            context->AnnotateResponse()
                .With("ChangelogId", changelogId);
            context->Reply();
        }

        DECLARE_RPC_SERVICE_METHOD(NProto, ReadChangeLog)
        {
            int changelogId = request->changelog_id();
            int startRecordId = request->start_record_id();
            int recordCount = request->record_count();
            context->AnnotateRequest()
                .With("ChangelogId", changelogId)
                .With("StartRecordId", startRecordId)
                .With("RecordCount", recordCount);

            auto owner = GetOwnerOrThrow();
            auto recordsData = owner->ReadChangeLog(changelogId, startRecordId, recordCount);

            // Pack refs to minimize allocations.
            response->Attachments().push_back(PackRefs(recordsData));

            context->AnnotateResponse()
                .With("RecordCount", recordsData.size());
            context->Reply();
        }

        DECLARE_RPC_SERVICE_METHOD(NProto, AcceptMutations)
        {
            auto owner = GetOwnerOrThrow();
            owner->AcceptMutations(request, response, context);
        }

        DECLARE_RPC_SERVICE_METHOD(NProto, PingFollower)
        {
            auto epochId = FromProto<TEpochId>(request->epoch_id());
            auto term = request->has_term() ? std::make_optional(request->term()) : std::nullopt;
            auto alivePeerIds = FromProto<TPeerIdSet>(request->alive_peer_ids());
            context->AnnotateRequest()
                .With("EpochId", epochId)
                .With("Term", term)
                .With("AlivePeerIds", alivePeerIds);

            auto owner = GetOwnerOrThrow();
            auto state = owner->PingFollower(epochId, term, alivePeerIds);

            response->set_state(ToProto(state));

            // Reply with OK in any case.
            context->Reply();
        }

        DECLARE_RPC_SERVICE_METHOD(NProto, AcquireChangelog)
        {
            auto term = request->term();
            auto extractPriority = [&] () -> std::optional<TPeerPriority> {
                if (!request->has_priority()) {
                    return std::nullopt;
                }
                TPeerPriority priority;
                FromProto(&priority, request->priority());
                return priority;
            };
            auto priority = extractPriority();
            auto changelogId = request->changelog_id();

            context->AnnotateRequest()
                .With("Term", term)
                .With("Priority", priority)
                .With("ChangelogId", changelogId);

            auto owner = GetOwnerOrThrow();
            owner->AcquireChangelog(term, priority, changelogId);

            context->Reply();
        }

        DECLARE_RPC_SERVICE_METHOD(NProto, SyncWithLeader)
        {
            auto epochId = FromProto<TEpochId>(request->epoch_id());
            auto term = request->term();
            context->AnnotateRequest()
                .With("EpochId", epochId)
                .With("Term", term);

            auto owner = GetOwnerOrThrow();
            auto sequenceNumber = owner->SyncWithLeader(epochId, term);

            context->AnnotateResponse()
                .With("SyncSequenceNumber", sequenceNumber);

            response->set_sync_sequence_number(sequenceNumber);
            context->Reply();
        }

        DECLARE_RPC_SERVICE_METHOD(NProto, CommitMutation)
        {
            TMutationRequest mutationRequest;
            mutationRequest.Reign = request->reign();
            mutationRequest.CausalDependency = TCausalTime(request->causal_dependency());
            mutationRequest.Type = request->type();
            if (request->has_mutation_id()) {
                mutationRequest.MutationId = FromProto<TMutationId>(request->mutation_id());
                mutationRequest.Retry = request->retry();
            }
            mutationRequest.Data = request->Attachments()[0];

            auto owner = GetOwnerOrThrow();

            // COMPAT(savrus) Fix heartbeats from old participants.
            if (mutationRequest.Type != HeartbeatMutationType && !mutationRequest.Reign) {
                mutationRequest.Reign = owner->GetCurrentReign();
            }

            context->AnnotateRequest()
                .With("MutationType", mutationRequest.Type)
                .With("MutationId", mutationRequest.MutationId)
                .With("Retry", mutationRequest.Retry);

            owner->CommitMutation(std::move(mutationRequest))
                .Subscribe(BIND([=] (const TErrorOr<TMutationResponse>& result) {
                    if (!result.IsOK()) {
                        context->Reply(result);
                        return;
                    }

                    const auto& mutationResponse = result.Value();
                    if (mutationResponse.GroundUpdateQueueSequenceNumber) {
                        response->set_ground_update_queue_sequence_number(*mutationResponse.GroundUpdateQueueSequenceNumber);
                    }
                    response->Attachments() = mutationResponse.Data.ToVector();
                    context->Reply();
                }));
        }

        DECLARE_RPC_SERVICE_METHOD(NProto, AbandonLeaderLease)
        {
            auto peerId = request->peer_id();
            context->AnnotateRequest()
                .With("PeerId", peerId);

            auto owner = GetOwnerOrThrow();
            auto abandoned = owner->AbandonLeaderLease(peerId);

            response->set_abandoned(abandoned);
            context->AnnotateResponse()
                .With("Abandoned", abandoned);
            context->Reply();
        }

        DECLARE_RPC_SERVICE_METHOD(NProto, ReportMutationsStateHashes)
        {
            auto peerId = request->peer_id();
            context->AnnotateRequest()
                .With("PeerId", peerId);

            auto owner = GetOwnerOrThrow();

            // TODO(aleksandra-zh): remove it from here.
            if (owner->Config_->Get()->EnableStateHashChecker) {
                for (const auto& mutationInfo : request->mutations_info()) {
                    auto sequenceNumber = mutationInfo.sequence_number();
                    auto stateHash = mutationInfo.state_hash();
                    owner->StateHashChecker_->Report(sequenceNumber, stateHash, peerId);
                }
            }

            context->Reply();
        }

        DECLARE_RPC_SERVICE_METHOD(NProto, Discombobulate)
        {
            auto sequenceNumber = request->sequence_number();
            context->AnnotateRequest()
                .With("SequenceNumber", sequenceNumber);

            auto owner = GetOwnerOrThrow();
            owner->Discombobulate(sequenceNumber);

            context->Reply();
        }
    };
    const TIntrusivePtr<TInternalHydraService> InternalHydraService_;

    DECLARE_THREAD_AFFINITY_SLOT(ControlThread);
    DECLARE_THREAD_AFFINITY_SLOT(AutomatonThread);

    std::pair<int, std::optional<i64>> LookupChangelog(int changelogId)
    {
        YT_ASSERT_THREAD_AFFINITY(ControlThread);

        auto changelog = OpenChangelogOrThrow(changelogId);
        auto recordCount = changelog->GetRecordCount();
        if (recordCount == 0) {
            return {recordCount, std::nullopt};
        }

        auto header = WaitFor(ReadFirstMutationFromChangelog(changelog))
            .ValueOrThrow()
            .first;

        return {recordCount, header.sequence_number()};
    }

    std::pair<int, int> GetLatestChangelogId()
    {
        YT_ASSERT_THREAD_AFFINITY(ControlThread);

        if (!ChangelogStore_) {
            THROW_ERROR_EXCEPTION("Changelog store is not yet initialized");
        }

        auto changelogId = ChangelogStore_->GetLatestChangelogIdOrThrow();
        if (changelogId == InvalidSegmentId) {
            return {InvalidSegmentId, InvalidTerm};
        }

        auto term = ChangelogStore_->GetTermOrThrow();
        return {changelogId, term};
    }

    std::vector<TSharedRef> ReadChangeLog(int changelogId, i64 startRecordId, i64 recordCount)
    {
        YT_ASSERT_THREAD_AFFINITY(ControlThread);

        YT_VERIFY(startRecordId >= 0);
        YT_VERIFY(recordCount >= 0);

        auto changelog = OpenChangelogOrThrow(changelogId);

        auto asyncRecordsData = changelog->Read(
            startRecordId,
            recordCount,
            Config_->Get()->MaxChangelogBytesPerRequest);
        return WaitFor(asyncRecordsData)
            .ValueOrThrow();
    }

    void AcceptMutations(
        TTypedServiceRequest<NProto::TReqAcceptMutations>* request,
        TTypedServiceResponse<NProto::TRspAcceptMutations>* response,
        const TIntrusivePtr<TTypedServiceContext<NProto::TReqAcceptMutations, NProto::TRspAcceptMutations>>& context)
    {
        YT_ASSERT_THREAD_AFFINITY(ControlThread);

        auto epochId = FromProto<TEpochId>(request->epoch_id());
        auto startSequenceNumber = request->start_sequence_number();
        auto committedSequenceNumber = request->committed_sequence_number();
        auto committedSegmentId = request->committed_segment_id();
        auto acknowledgedSequenceNumber = request->has_acknowledged_sequence_number()
            ? request->acknowledged_sequence_number()
            : -1;
        auto term = request->term();

        auto mutationCount = request->Attachments().size();
        context->AnnotateRequest()
            .With("StartSequenceNumber", startSequenceNumber)
            .With("CommittedSequenceNumber", committedSequenceNumber)
            .With("CommittedSegmentId", committedSegmentId)
            .With("AcknowledgedSequenceNumber", acknowledgedSequenceNumber)
            .With("EpochId", epochId)
            .With("MutationCount", mutationCount);

        auto epochContext = GetControlEpochContext(epochId);

        // Run the rest of the handler under the epoch's cancelable context so that
        // it is aborted if the epoch changes.
        TCurrentCancelableContextGuard cancelableContextGuard(epochContext->CancelableContext);

        auto isPersistenceEnabled = IsPersistenceEnabled(epochContext->CellManager, Options_);
        auto controlState = GetControlState();
        if (controlState != EPeerState::Following && controlState != EPeerState::FollowerRecovery) {
            THROW_ERROR_EXCEPTION(
                NRpc::EErrorCode::Unavailable,
                "Cannot accept mutations in %Qlv state",
                controlState);
        }

        if (term < epochContext->Term) {
            THROW_ERROR_EXCEPTION(
                NRpc::EErrorCode::Unavailable,
                "Cannot accept mutations from term %v in term %v",
                term,
                epochContext->Term);
        }

        if (epochContext->AcquiringChangelog) {
            THROW_ERROR_EXCEPTION(
                NRpc::EErrorCode::Unavailable,
                "Cannot accept mutations while acquiring changelog");
        }

        if (!CheckForInitialPing({committedSegmentId, committedSequenceNumber}, acknowledgedSequenceNumber, term)) {
            THROW_ERROR_EXCEPTION(
                NRpc::EErrorCode::Unavailable,
                "Cannot accept mutations before initial ping with OK version is received");
        }

        if (epochContext->Frozen && !Options_.Testing) {
            THROW_ERROR_EXCEPTION(
                NRpc::EErrorCode::Unavailable,
                "Cannot accept mutations while being frozen");
        }

        // We can not verify term before CheckForInitialPing because term may change on initial ping.
        // However, we should verify our term is not greater than leader's before CheckForInitialPing to
        // prevent term changing to a lower value.
        if (term > epochContext->Term) {
            YT_TLOG_INFO("Received accept mutations with a greater term")
                .With("CurrentTerm", epochContext->Term)
                .With("NewTerm", term);
            auto error = TError("Received accept mutations with a greater term")
                .With("self_term", epochContext->Term)
                .With("leader_term", term);
            ScheduleRestart(epochContext, error);
            // TODO(aleksandra-zh): Maybe replace restart with:
            // epochContext->Term = term;
            THROW_ERROR(error);
        }

        // This should be done before processing mutations, otherwise we might apply a mutation
        // with a greater sequence number.
        if (request->has_snapshot_request()) {
            const auto& snapshotRequest = request->snapshot_request();
            auto snapshotId = snapshotRequest.snapshot_id();

            if (snapshotId < SnapshotId_) {
                THROW_ERROR_EXCEPTION(
                    NRpc::EErrorCode::Unavailable,
                    "Received a snapshot request with a snapshot id %v while last snapshot id %v is greater",
                    snapshotId,
                    SnapshotId_);
            }

            if (controlState == EPeerState::Following) {
                if (snapshotId == SnapshotId_) {
                    YT_TLOG_DEBUG("Received a redundant snapshot request, ignoring")
                        .With("SnapshotId", SnapshotId_);
                } else {
                    auto readOnly = snapshotRequest.read_only();
                    auto snapshotSequenceNumber = snapshotRequest.sequence_number();
                    SetReadOnly(readOnly);

                    SnapshotId_ = snapshotId;
                    YT_TLOG_INFO("Received a new snapshot request")
                        .With("SnapshotId", SnapshotId_)
                        .With("SequenceNumber", snapshotSequenceNumber)
                        .With("ReadOnly", readOnly);
                    if (isPersistenceEnabled) {
                        SnapshotFuture_ = BIND(&TDecoratedAutomaton::BuildSnapshot, DecoratedAutomaton_)
                            .AsyncVia(epochContext->EpochUserAutomatonInvoker)
                            .Run(SnapshotId_, snapshotSequenceNumber, readOnly);
                    } else {
                        SnapshotFuture_ = MakeFuture<TRemoteSnapshotParams>(TError("Followers cannot build snapshot"));
                    }
                }
            } else {
                YT_VERIFY(controlState == EPeerState::FollowerRecovery);
                YT_VERIFY(SnapshotId_ <= snapshotId);

                if (SnapshotId_ < snapshotId) {
                    SnapshotId_ = snapshotId;
                    SnapshotFuture_ = MakeFuture<TRemoteSnapshotParams>(TError("Cannot build snapshot during recovery"));
                }
            }

            if (SnapshotFuture_ && SnapshotFuture_.IsSet()) {
                auto* snapshotResponse = response->mutable_snapshot_response();
                const auto& snapshotParamsOrError = SnapshotFuture_.GetOrCrash();
                snapshotResponse->set_snapshot_id(SnapshotId_);
                if (snapshotParamsOrError.IsOK()) {
                    const auto& snapshotParams = snapshotParamsOrError.Value();
                    YT_VERIFY(SnapshotId_ == snapshotParams.SnapshotId);
                    snapshotResponse->set_checksum(snapshotParams.Checksum);
                } else {
                    ToProto(snapshotResponse->mutable_error(), snapshotParamsOrError);
                }
            }
        }

        auto mutationsAccepted = epochContext->FollowerCommitter->AcceptMutations(
            startSequenceNumber,
            request->Attachments());

        if (controlState == EPeerState::Following || epochContext->CatchingUp) {
            epochContext->FollowerCommitter->LogMutations();
            CommitMutationsAtFollower(committedSequenceNumber);
        }

        if (epochContext->Frozen && Options_.Testing) {
            THROW_ERROR_EXCEPTION(
                NRpc::EErrorCode::Unavailable,
                "Cannot accept mutations while being frozen; breakpoint for testing purposes");
        }

        // LoggedSequenceNumber in committer should already be initialized.
        auto loggedSequenceNumber = epochContext->FollowerCommitter->GetLoggedSequenceNumber();
        auto expectedSequenceNumber = epochContext->FollowerCommitter->GetExpectedSequenceNumber();

        response->set_logged_sequence_number(loggedSequenceNumber);
        response->set_expected_sequence_number(expectedSequenceNumber);
        response->set_mutations_accepted(mutationsAccepted);

        context->AnnotateResponse()
            .With("LoggedSequenceNumber", loggedSequenceNumber)
            .With("ExpectedSequenceNumber", expectedSequenceNumber)
            .With("MutationsAccepted", mutationsAccepted);
        context->Reply();
    }

    TFuture<TMutationResponse> ForceCommitMutation(TMutationRequest&& request)
    {
        auto state = GetAutomatonState();
        if (state != EPeerState::Leading) {
            return MakeFuture<TMutationResponse>(TError(
                NRpc::EErrorCode::Unavailable,
                "Cannot commit mutation in %Qlv state",
                state));
        }

        return EnqueueMutation(std::move(request));
    }

    TFuture<TMutationResponse> EnqueueMutation(TMutationRequest&& request)
    {
        YT_ASSERT_THREAD_AFFINITY_ANY();

        auto keptResponse = DecoratedAutomaton_->TryBeginKeptRequest(request);
        if (keptResponse) {
            return keptResponse;
        }

        auto promise = NewPromise<TMutationResponse>();
        auto future = promise.ToFuture();
        if (!request.EpochId) {
            request.EpochId = GetCurrentEpochId();
        }

        auto randomSeed = RandomNumber<ui64>();
        YT_TLOG_DEBUG("Enqueue mutation")
            .WithFormat("RandomSeed", "%x", randomSeed)
            .With("MutationType", request.Type)
            .With("MutationId", request.MutationId)
            .With("MutationSize", request.Data.Size())
            .With("EpochId", request.EpochId);

        MutationDraftQueue_.Enqueue({
            .Request = request,
            .Promise = std::move(promise),
            .RandomSeed = randomSeed,
        });

        if (Config_->Get()->MinimizeCommitLatency) {
            SerializeMutationsExecutor_->ScheduleOutOfBand();
        }

        return future;
    }

    void SerializeMutations()
    {
        YT_ASSERT_THREAD_AFFINITY(ControlThread);

        const auto& epochContext = ControlEpochContext_;
        if (epochContext && epochContext->LeaderCommitter && epochContext->LeaderCommitter->IsActive()) {
            epochContext->LeaderCommitter->SerializeMutations(&MutationDraftQueue_);
        } else {
            DrainMutationDraftQueue();
        }
    }

    void DrainMutationDraftQueue()
    {
        YT_ASSERT_THREAD_AFFINITY(ControlThread);

        auto error = TError(NRpc::EErrorCode::Unavailable, "Hydra peer is not an active leader");
        TMutationDraft draft;
        while (MutationDraftQueue_.TryDequeue(&draft)) {
            draft.Promise.TrySet(error);
        }
    }

    // TODO(aleksandra-zh): epochId seems redundant.
    EPeerState PingFollower(TEpochId epochId, std::optional<int> term, TPeerIdSet alivePeerIds)
    {
        YT_ASSERT_THREAD_AFFINITY(ControlThread);

        auto controlState = GetControlState();
        if (controlState != EPeerState::Following && controlState != EPeerState::FollowerRecovery) {
            THROW_ERROR_EXCEPTION(
                NRpc::EErrorCode::Unavailable,
                "Cannot handle follower ping in %Qlv state",
                controlState);
        }

        if (term && controlState != EPeerState::Following) {
            THROW_ERROR_EXCEPTION(
                NRpc::EErrorCode::Unavailable,
                "Cannot handle follower ping with term in %Qlv state",
                controlState);
        }

        auto epochContext = GetControlEpochContext(epochId);
        if (term && epochContext->Term != term) {
            THROW_ERROR_EXCEPTION(
                NRpc::EErrorCode::Unavailable,
                "Term mismatch: expected %v, got %v",
                epochContext->Term,
                term);
        }

        epochContext->AlivePeerIds.Store(alivePeerIds);

        return controlState;
    }

    void AcquireChangelog(int term, std::optional<TPeerPriority> priority, int changelogId)
    {
        YT_ASSERT_THREAD_AFFINITY(ControlThread);

        auto elections = priority.has_value();

        auto epochContext = ControlEpochContext_;
        auto changelogStore = ChangelogStore_;

        auto controlState = GetControlState();

        if (controlState != EPeerState::FollowerRecovery && controlState != EPeerState::Following) {
            THROW_ERROR_EXCEPTION(
                NRpc::EErrorCode::Unavailable,
                "Cannot acquire changelog %v in %Qlv state",
                changelogId,
                controlState);
        }

        if (controlState == EPeerState::Following && elections) {
            THROW_ERROR_EXCEPTION(
                NRpc::EErrorCode::Unavailable,
                "Cannot acquire changelog %v because peer is already following",
                changelogId);
        }

        if (epochContext->Recovery && elections) {
            THROW_ERROR_EXCEPTION(
                NRpc::EErrorCode::Unavailable,
                "Cannot acquire changelog %v after recovery started",
                changelogId);
        }

        if (epochContext->Term > term || (elections && epochContext->Term == term)) {
            THROW_ERROR_EXCEPTION(
                NRpc::EErrorCode::Unavailable,
                "Cannot acquire changelog %v with term %v in term %v",
                changelogId,
                term,
                epochContext->Term);
        }

        auto selfPriority = GetElectionPriority();
        if (elections && selfPriority > priority) {
            THROW_ERROR_EXCEPTION(
                NRpc::EErrorCode::Unavailable,
                "Cannot acquire changelog %v because self priority %v is greater than leader priority %v",
                changelogId,
                selfPriority,
                priority);
        }

        auto currentChangelogId = changelogStore->GetLatestChangelogIdOrThrow();
        if (currentChangelogId >= changelogId) {
            THROW_ERROR_EXCEPTION(
                NRpc::EErrorCode::Unavailable,
                "Cannot acquire changelog %v because changelog %v exists",
                changelogId,
                currentChangelogId);
        }

        auto currentSnapshotId = WaitFor(SnapshotStore_->GetLatestSnapshotId())
            .ValueOrThrow();
        if (currentSnapshotId >= changelogId) {
            THROW_ERROR_EXCEPTION(
                NRpc::EErrorCode::Unavailable,
                "Cannot acquire changelog %v because snapshot %v exists",
                changelogId,
                currentSnapshotId);
        }

        if (epochContext->AcquiringChangelog) {
            THROW_ERROR_EXCEPTION(
                NRpc::EErrorCode::Unavailable,
                "Changelog is already being acquired");
        }

        if (elections) {
            epochContext->Term = term;
            epochContext->AcquiringChangelog = true;
        }

        auto acquiringChangelogGuard = Finally([&] {
            epochContext->AcquiringChangelog = false;
        });

        if (elections) {
            WaitFor(epochContext->FollowerCommitter->GetLastLoggedMutationFuture())
                .ThrowOnError();
        }

        auto startChangelogId = std::max(currentChangelogId + 1, changelogId - Config_->Get()->MaxChangelogsToCreateDuringAcquisition);
        for (int id = startChangelogId; id <= changelogId; ++id) {
            auto changelogFuture = changelogStore->CreateChangelog(id, /*meta*/ {}, {.CreateWriterEagerly = true});
            epochContext->FollowerCommitter->RegisterNextChangelog(id, changelogFuture);
            WaitFor(changelogFuture).ThrowOnError();
        }

        YT_TLOG_INFO("Changelog acquired")
            .With("ChangelogId", changelogId)
            .With("Priority", priority)
            .With("Term", term);
    }

    // I'm sure there are more places where I can use it.
    void ValidateTerm(const TEpochContextPtr& epochContext, int term)
    {
        if (term > epochContext->Term) {
            auto error = TError("Leader's term %v is less than follower's term %v",
                epochContext->Term,
                term);
            ScheduleRestart(epochContext, error);
        }

        if (term < epochContext->Term) {
            THROW_ERROR_EXCEPTION(
                NRpc::EErrorCode::Unavailable,
                "Current term %v is greater than follower's term %v",
                epochContext->Term,
                term);
        }
    }

    i64 SyncWithLeader(TEpochId epochId, int term)
    {
        YT_ASSERT_THREAD_AFFINITY(ControlThread);

        if (!IsActiveLeader()) {
            THROW_ERROR_EXCEPTION(
                NRpc::EErrorCode::Unavailable,
                "Not an active leader");
        }

        // Validate epoch id.
        auto epochContext = GetControlEpochContext(epochId);
        ValidateTerm(epochContext, term);

        YT_VERIFY(epochContext->LeaderCommitter);
        auto lastOffloadedSequenceNumber = epochContext->LeaderCommitter->GetLastOffloadedSequenceNumber();
        // We still do not want followers to apply mutations before leader.
        WaitFor(epochContext->LeaderCommitter->GetLastOffloadedMutationsFuture())
            .ThrowOnError();

        return lastOffloadedSequenceNumber;
    }

    void PrepareLeaderSwitch()
    {
        YT_ASSERT_THREAD_AFFINITY(ControlThread);

        auto state = GetAutomatonState();
        if (state != EPeerState::Leading) {
            THROW_ERROR_EXCEPTION("Peer is not leading");
        }

        auto epochContext = ControlEpochContext_;
        if (epochContext->LeaderSwitchStarted) {
            THROW_ERROR_EXCEPTION("Leader is already being switched");
        }

        auto leaderSwitchTimeout = Config_->Get()->LeaderSwitchTimeout;
        YT_TLOG_INFO("Preparing leader switch")
            .With("Timeout", leaderSwitchTimeout);

        TDelayedExecutor::Submit(
            BIND([=, this, this_ = MakeStrong(this)] {
                ScheduleRestart(
                    epochContext,
                    TError("Leader switch did not complete within timeout"));
            }),
            leaderSwitchTimeout);

        epochContext->LeaderSwitchStarted = true;
        WaitFor(epochContext->LeaderCommitter->GetLastMutationFuture())
            .ThrowOnError();
    }

    bool AbandonLeaderLease(int peerId)
    {
        YT_ASSERT_THREAD_AFFINITY(ControlThread);

        bool abandoned = LeaderLease_->TryAbandon();
        if (abandoned) {
            YT_TLOG_INFO("Leader lease abandoned")
                .With("RequestingPeerId", peerId);
        }
        return abandoned;
    }

    void ForceRestart(const TError& reason, bool armPriorityBoost)
    {
        YT_ASSERT_THREAD_AFFINITY(ControlThread);

        auto epochContext = ControlEpochContext_;
        if (!epochContext) {
            THROW_ERROR_EXCEPTION(
                "Peer is in %Qlv state",
                GetControlState());
        }

        if (armPriorityBoost) {
            SetPriorityBoost(true);
        }

        ScheduleRestart(epochContext, reason);

        if (armPriorityBoost) {
            YT_TLOG_DEBUG("Waiting for participation");
            WaitFor(ParticipationPromise_.ToFuture())
                .ThrowOnError();
        }
    }

    void SetPriorityBoost(bool value)
    {
        YT_ASSERT_THREAD_AFFINITY(ControlThread);

        if (EnablePriorityBoost_ == value) {
            return;
        }

        if (value) {
            YT_TLOG_INFO("Priority boost armed");
        } else {
            YT_TLOG_INFO("Priority boost disarmed");
        }

        EnablePriorityBoost_ = value;
    }

    TPeerPriority GetElectionPriority()
    {
        YT_ASSERT_THREAD_AFFINITY(ControlThread);

        // TODO(aleksandra-zh): order?
        if (!ElectionPriority_) {
            THROW_ERROR_EXCEPTION("Election priority is not available");
        }

        if (ControlEpochContext_ && ControlEpochContext_->Frozen) {
            THROW_ERROR_EXCEPTION(
                NRpc::EErrorCode::Unavailable,
                "Cannot participate in elections while being frozen");
        }

        auto controlState = GetControlState();
        auto getElectionPriority = [&] () -> std::pair<int, i64> {
            switch (controlState) {
                case EPeerState::Leading:
                    YT_VERIFY(ControlEpochContext_);
                    return {ControlEpochContext_->Term, ControlEpochContext_->LeaderCommitter->GetLoggedSequenceNumber()};

                case EPeerState::Following:
                    YT_VERIFY(ControlEpochContext_);
                    return {ControlEpochContext_->Term, ControlEpochContext_->FollowerCommitter->GetLoggedSequenceNumber()};

                default:
                    return {ElectionPriority_->LastMutationTerm, ElectionPriority_->ReachableState.SequenceNumber};
            }
        };
        auto priority = getElectionPriority();
        return {priority.first, priority.second * 2 + (EnablePriorityBoost_ ? 1 : 0)};
    }

    void Participate()
    {
        YT_ASSERT_THREAD_AFFINITY_ANY();

        CancelableControlInvoker_->Invoke(
            BIND_NO_PROPAGATE(&TDistributedHydraManager::DoParticipate, MakeStrong(this)));
    }

    void ProfileRestart(const std::string& reason)
    {
        auto it = RestartCounter_.find(reason);
        if (it == RestartCounter_.end()) {
            it = RestartCounter_.emplace(reason, Profiler_.WithTag("reason", reason).Counter("/restart_count")).first;
        }
        it->second.Increment();
    }

    void ProfileRestart(const TError& error)
    {
        ProfileRestart(error.GetMessage());

        LastRestartError_ = error;
    }

    void ScheduleRestart(const TEpochContextPtr& epochContext, const TError& error)
    {
        YT_ASSERT_THREAD_AFFINITY_ANY();

        if (epochContext->Restarting.test_and_set()) {
            return;
        }

        YT_TLOG_DEBUG("Requesting Hydra instance restart")
            .With(error);

        CancelableControlInvoker_->Invoke(BIND(
            &TDistributedHydraManager::DoRestart,
            MakeWeak(this),
            epochContext,
            error));
    }

    void ScheduleRestart(const TWeakPtr<TEpochContext>& weakEpochContext, const TError& error)
    {
        YT_ASSERT_THREAD_AFFINITY_ANY();

        if (auto epochContext = weakEpochContext.Lock()) {
            ScheduleRestart(epochContext, error);
        }
    }

    //! Restarts Hydra in a fast way.
    void ScheduleQuorumRestart(const TEpochContextPtr& epochContext, const TError& error)
    {
        YT_ASSERT_THREAD_AFFINITY_ANY();

        // NB: Leader lease remains active after restart and is transferred to
        // a newly selected leader without delay.

        ScheduleRestart(epochContext, error);

        const auto& cellManager = epochContext->CellManager;
        for (int peerId = 0; peerId < cellManager->GetTotalPeerCount(); ++peerId) {
            if (peerId == cellManager->GetSelfPeerId()) {
                continue;
            }

            auto peerChannel = cellManager->GetPeerChannel(peerId);
            if (!peerChannel) {
                continue;
            }

            YT_TLOG_DEBUG("Requesting Hydra instance restart for peer")
                .With("PeerId", peerId)
                .With(error);

            THydraServiceProxy proxy(std::move(peerChannel));
            auto req = proxy.ForceRestart();
            req->SetTimeout(Config_->Get()->ControlRpcTimeout);
            ToProto(req->mutable_reason(), error);

            // Fire-and-forget.
            YT_UNUSED_FUTURE(req->Invoke());
        }
    }

    void DoRestart(const TEpochContextPtr& epochContext, const TError& error)
    {
        YT_ASSERT_THREAD_AFFINITY(ControlThread);

        if (ControlEpochContext_ != epochContext) {
            return;
        }

        YT_TLOG_WARNING("Restarting Hydra instance")
            .With(error);
        WaitFor(ElectionManager_->Abandon(error))
            .ThrowOnError();
    }

    TElectionPriority GetSnapshotElectionPriority()
    {
        YT_ASSERT_THREAD_AFFINITY(ControlThread);

        auto asyncMaxSnapshotId = SnapshotStore_->GetLatestSnapshotId();
        int maxSnapshotId = WaitFor(asyncMaxSnapshotId)
            .ValueOrThrow();

        if (maxSnapshotId == InvalidSegmentId) {
            YT_TLOG_INFO("No snapshots found");
            // Let's pretend we have snapshot 0.
            return {0, 0, 0};
        }

        auto reader = SnapshotStore_->CreateReader(maxSnapshotId);
        WaitFor(reader->Open())
            .ThrowOnError();

        auto meta = reader->GetParams().Meta;
        if (!meta.has_last_mutation_term()) {
            // COMPAT(aleksandra-zh): Looks safe.
            YT_TLOG_INFO("No term in snapshot meta")
                .With("SnapshotId", maxSnapshotId)
                .With("SequenceNumber", meta.sequence_number());
            return {0, maxSnapshotId, meta.sequence_number()};
        }

        TElectionPriority electionPriority(meta.last_mutation_term(), meta.last_segment_id(), meta.sequence_number());
        YT_TLOG_INFO("The latest snapshot election priority is available")
            .With("SnapshotId", maxSnapshotId)
            .With("ElectionPriority", electionPriority);
        return electionPriority;
    }

    TElectionPriority GetChangelogElectionPriority()
    {
        YT_ASSERT_THREAD_AFFINITY(ControlThread);

        ChangelogStore_ = WaitFor(ChangelogStoreFactory_->Lock())
            .ValueOrThrow();

        if (ChangelogStore_->IsReadOnly()) {
            auto cellManager = ElectionManager_->GetCellManager();
            auto selfPeerId = cellManager->GetSelfPeerId();
            auto voting = cellManager->GetPeerConfig(selfPeerId)->Voting;

            if (voting) {
                THROW_ERROR_EXCEPTION("Changelog store is in read-only for a voting peer");
            }
        }

        auto optionalElectionPriority = ChangelogStore_->GetElectionPriority();
        if (optionalElectionPriority) {
            YT_TLOG_INFO("Changelog election priority is available")
                .With("ElectionPriority", *optionalElectionPriority);
            return *optionalElectionPriority;
        } else {
            // TODO(aleksandra-zh): our priority is logged state.
            auto state = DecoratedAutomaton_->GetReachableState();
            TElectionPriority priority(DecoratedAutomaton_->GetLastMutationTerm(), state);
            YT_TLOG_INFO("Election priority is not available, using automaton state instead")
                .With("AutomatonElectionPriority", priority);
            return priority;
        }
    }

    void DoParticipate()
    {
        YT_ASSERT_THREAD_AFFINITY(ControlThread);

        YT_TLOG_INFO("Initializing persistent stores");

        auto backoffTime = Config_->Get()->MinPersistentStoreInitializationBackoffTime;

        while (true) {
            try {
                auto snapshotElectionPriority = GetSnapshotElectionPriority();
                auto changelogElectionPriority = GetChangelogElectionPriority();
                if (snapshotElectionPriority.LastMutationTerm != 0 &&
                    changelogElectionPriority.LastMutationTerm == 0 &&
                    changelogElectionPriority.ReachableState > snapshotElectionPriority.ReachableState)
                {
                    YT_TLOG_ALERT("Nonzero term snapshot is followed by a zero term changelog")
                        .With("SnapshotPriority", snapshotElectionPriority)
                        .With("ChangelogPriority", changelogElectionPriority);
                    YT_ABORT();
                }
                ElectionPriority_ = std::max(snapshotElectionPriority, changelogElectionPriority);
                break;
            } catch (const std::exception& ex) {
                YT_TLOG_WARNING("Error initializing persistent stores, backing off and retrying")
                    .With(ex);

                if (TError(ex).FindMatching(NTransactionClient::EErrorCode::NoSuchTransaction)) {
                    PrerequisiteTransactionAborted_.Fire();
                }

                TDelayedExecutor::WaitForDuration(backoffTime);
                backoffTime = std::min(
                    backoffTime * Config_->Get()->PersistentStoreInitializationBackoffTimeMultiplier,
                    Config_->Get()->MaxPersistentStoreInitializationBackoffTime);
            }
        }

        ParticipationPromise_.Set();
        ParticipationPromise_ = NewPromise<void>();

        ElectionManager_->Participate();
    }

    void DoFinalize()
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        // NB: Epoch invokers are already canceled so we don't expect any more callbacks to
        // go through the automaton invoker.

        switch (GetAutomatonState()) {
            case EPeerState::Leading:
            case EPeerState::LeaderRecovery: {
                TForbidContextSwitchGuard contextSwitchGuard;
                DecoratedAutomaton_->OnStopLeading();
                StopLeading_.Fire();
                break;
            }

            case EPeerState::Following:
            case EPeerState::FollowerRecovery: {
                TForbidContextSwitchGuard contextSwitchGuard;
                DecoratedAutomaton_->OnStopFollowing();
                StopFollowing_.Fire();
                break;
            }

            default:
                break;
        }

        if (AutomatonEpochContext_) {
            AutomatonEpochContext_.Reset();
        }

        YT_TLOG_INFO("Hydra instance finalized");
    }

    void OnConfigChanged(const TDistributedHydraManagerConfigPtr& config)
    {
        YT_ASSERT_THREAD_AFFINITY_ANY();

        StateHashChecker_->ReconfigureLimit(config->MaxStateHashCheckerEntryCount);
        SerializeMutationsExecutor_->SetPeriod(config->MutationSerializationPeriod);

        if (auto epochContext = AtomicEpochContext_.Acquire()) {
            epochContext->HeartbeatMutationCommitExecutor->SetPeriod(config->HeartbeatMutationPeriod);
        }
    }

    IChangelogPtr OpenChangelogOrThrow(int id)
    {
        YT_ASSERT_THREAD_AFFINITY(ControlThread);

        if (!ChangelogStore_) {
            THROW_ERROR_EXCEPTION("Changelog store is not currently available");
        }
        return WaitFor(ChangelogStore_->OpenChangelog(id))
            .ValueOrThrow();
    }

    void OnLoggingFailed(const TError& error)
    {
        YT_ASSERT_THREAD_AFFINITY(ControlThread);

        auto wrappedError = TError("Error logging mutations")
            .With(error);
        ScheduleRestart(ControlEpochContext_, wrappedError);
    }

    void OnLeaderLeaseLost(const TWeakPtr<TEpochContext>& weakEpochContext, const TError& error)
    {
        YT_ASSERT_THREAD_AFFINITY_ANY();

        auto wrappedError = TError("Leader lease is lost")
            .With(error);
        ScheduleRestart(weakEpochContext, wrappedError);
    }


    void OnUpdateAlivePeers()
    {
        YT_ASSERT_THREAD_AFFINITY(ControlThread);

        if (ControlState_ == EPeerState::Leading || ControlState_ == EPeerState::LeaderRecovery) {
            ControlEpochContext_->AlivePeerIds.Store(ElectionManager_->GetAlivePeerIds());
        }
    }

    IChangelogPtr AcquireChangelog()
    {
        YT_ASSERT_THREAD_AFFINITY(ControlThread);

        // TODO(aleksandra-zh): verify state.

        int selfChangelogId = ChangelogStore_->GetLatestChangelogIdOrThrow();

        YT_VERIFY(ElectionPriority_);

        auto asyncResult = ComputeQuorumLatestChangelogId(
            Config_->Get(),
            ControlEpochContext_->CellManager,
            selfChangelogId,
            ChangelogStore_->GetTermOrThrow());
        auto [changelogId, changelogTerm] = WaitFor(asyncResult)
            .ValueOrThrow();

        auto [snapshotId, snapshotTerm] = ComputeQuorumLatestSnapshotId();

        auto newChangelogId = std::max(snapshotId, changelogId) + 1;
        auto newTerm = std::max(snapshotTerm, changelogTerm) + 1;

        WaitFor(ChangelogStore_->SetTerm(newTerm))
            .ThrowOnError();
        ControlEpochContext_->Term = newTerm;

        // TODO(aleksandra-zh): What kind of barrier should I have here (if any)?
        auto priority = GetElectionPriority();
        YT_TLOG_INFO("Acquiring changelog")
            .With("ChangelogId", newChangelogId)
            .With("Priority", priority)
            .With("Term", newTerm);
        auto newChangelog = WaitFor(RunChangelogAcquisition(Config_->Get(), ControlEpochContext_, newChangelogId, priority, Logger))
            .ValueOrThrow();
        YT_TLOG_INFO("Changelog acquired")
            .With("ChangelogId", newChangelogId);

        return newChangelog;
    }

    void OnElectionStartLeading(const NElection::TEpochContextPtr& electionEpochContext)
    {
        YT_ASSERT_THREAD_AFFINITY(ControlThread);

        YT_TLOG_INFO("Starting leader recovery")
            .With("SelfAddress", electionEpochContext->CellManager->GetSelfConfig())
            .With("SelfId", electionEpochContext->CellManager->GetSelfPeerId());

        YT_VERIFY(ControlState_ == EPeerState::Elections);
        ControlState_ = EPeerState::LeaderRecovery;

        auto epochContext = StartEpoch(electionEpochContext);
        auto automatonError = WaitFor(BIND(&TDistributedHydraManager::OnElectionStartLeadingAutomaton, MakeWeak(this))
            .AsyncVia(DecoratedAutomaton_->GetSystemInvoker())
            .Run(epochContext));
        if (!automatonError.IsOK()) {
            return;
        }

        epochContext->EpochControlInvoker->Invoke(
            BIND(&TDistributedHydraManager::RecoverLeader, MakeStrong(this)));
    }

    void OnElectionStartLeadingAutomaton(TEpochContextPtr epochContext)
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        YT_VERIFY(!AutomatonEpochContext_);
        AutomatonEpochContext_ = epochContext;

        {
            TForbidContextSwitchGuard contextSwitchGuard;
            DecoratedAutomaton_->OnStartLeading(epochContext);
            StartLeading_.Fire();
        }
    }

    void RecoverLeader()
    {
        YT_ASSERT_THREAD_AFFINITY(ControlThread);

        auto epochContext = ControlEpochContext_;

        try {
            epochContext->LeaseTracker = New<TLeaseTracker>(
                Config_->Get(),
                epochContext.Get(),
                LeaderLease_,
                LeaderLeaseCheck_.ToVector(),
                Logger);
            epochContext->LeaseTracker->SubscribeLeaseLost(
                BIND(&TDistributedHydraManager::OnLeaderLeaseLost, MakeWeak(this), MakeWeak(epochContext)));

            YT_TLOG_INFO("Waiting for followers to enter recovery state");
            WaitFor(epochContext->LeaseTracker->GetNextQuorumFuture())
                .ThrowOnError();
            YT_TLOG_INFO("Followers are in recovery");

            // TODO(aleksandra-zh): fix this when there are no changelogs.
            auto newChangelog = AcquireChangelog();

            epochContext->LeaderCommitter = New<TLeaderCommitter>(
                Config_,
                Options_,
                DecoratedAutomaton_,
                LeaderLease_,
                newChangelog,
                epochContext->ReachableState,
                epochContext.Get(),
                Logger,
                Profiler_);

            epochContext->LeaderCommitter->SubscribeLoggingFailed(
                BIND(&TDistributedHydraManager::OnLoggingFailed, MakeWeak(this)));

            epochContext->Recovery = New<TRecovery>(
                Config_->Get(),
                Options_,
                GetDynamicOptions(),
                DecoratedAutomaton_,
                ChangelogStore_,
                SnapshotStore_,
                StateHashChecker_,
                Options_.ResponseKeeper,
                epochContext.Get(),
                epochContext->ReachableState,
                epochContext->ReachableState.SequenceNumber,
                true,
                Logger);
            WaitFor(epochContext->Recovery->Run())
                .ThrowOnError();

            MaybeSetReadOnlyOnRecovery();

            if (Config_->Get()->DisableLeaderLeaseGraceDelay) {
                YT_TLOG_WARNING("Leader lease grace delay disabled; cluster can only be used for testing purposes");
                GraceDelayStatus_ = EGraceDelayStatus::GraceDelayDisabled;
            } else if (TryAbandonExistingLease(epochContext)) {
                YT_TLOG_INFO("Previous leader lease was abandoned; ignoring leader lease grace delay");
                GraceDelayStatus_ = EGraceDelayStatus::PreviousLeaseAbandoned;
            } else {
                YT_TLOG_INFO("Waiting for previous leader lease to expire")
                    .With("Delay", Config_->Get()->LeaderLeaseGraceDelay);
                TDelayedExecutor::WaitForDuration(Config_->Get()->LeaderLeaseGraceDelay);
                GraceDelayStatus_ = EGraceDelayStatus::GraceDelayExecuted;
            }

            YT_TLOG_INFO("Waiting for followers to recover");
            epochContext->LeaseTracker->EnableSendingTerm();
            WaitFor(epochContext->LeaseTracker->GetNextQuorumFuture())
                .ThrowOnError();
            YT_TLOG_INFO("Followers recovered");
            YT_TLOG_INFO("Acquiring leader lease");
            epochContext->LeaseTracker->EnableTracking();
            WaitFor(epochContext->LeaseTracker->GetNextQuorumFuture())
                .ThrowOnError();
            YT_TLOG_INFO("Leader lease acquired");

            const auto& leaderCommitter = epochContext->LeaderCommitter;
            leaderCommitter->Start();

            WaitFor(BIND(&TDistributedHydraManager::OnLeaderRecoveryCompleteAutomaton, MakeWeak(this))
                .AsyncVia(epochContext->EpochSystemAutomatonInvoker)
                .Run())
                .ThrowOnError();

            YT_TLOG_INFO("Committing initial heartbeat mutation");
            WaitFor(ForceCommitMutation(MakeSystemMutationRequest(HeartbeatMutationType)))
                .ThrowOnError();
            YT_TLOG_INFO("Initial heartbeat mutation committed");

            ExecuteFinalRecoveryAction();

            auto lastMutationReign = GetLastMutationReign();

            if (Config_->Get()->ReportReignChange.value_or(Options_.ReportReignChange) &&
                !GetReadOnly() &&
                lastMutationReign != GetCurrentReign() &&
                lastMutationReign != InvalidReign)
            {
                YT_TLOG_INFO("Committing reign change mutation")
                    .With("PreviousReign", lastMutationReign)
                    .With("CurrentReign", GetCurrentReign());

                TReqReportReignChange protoReq;
                protoReq.set_previous_reign(lastMutationReign);

                TMutationRequest req;
                req.Reign = GetCurrentReign();
                req.Data = SerializeProtoToRefWithEnvelope(protoReq);
                req.Type = protoReq.GetTypeName();
                WaitFor(ForceCommitMutation(std::move(req)))
                    .ThrowOnError();

                YT_TLOG_INFO("Reign change mutation committed")
                    .With("CurrentReign", GetCurrentReign());
            }

            YT_VERIFY(ControlState_ == EPeerState::LeaderRecovery);
            ControlState_ = EPeerState::Leading;

            {
                TForbidContextSwitchGuard contextSwitchGuard;
                ControlLeaderRecoveryComplete_.Fire();
            }

            if (Options_.ResponseKeeper) {
                Options_.ResponseKeeper->Start();
            }

            WaitFor(BIND(&TDistributedHydraManager::OnLeaderActiveAutomaton, MakeWeak(this))
                .AsyncVia(epochContext->EpochSystemAutomatonInvoker)
                .Run())
                .ThrowOnError();

            epochContext->HeartbeatMutationCommitExecutor->Start();

            auto mutationCount = DecoratedAutomaton_->GetMutationCountSinceLastSnapshot();
            auto mutationSize = DecoratedAutomaton_->GetMutationSizeSinceLastSnapshot();
            auto lastSnapshotId = DecoratedAutomaton_->GetLastSuccessfulSnapshotId();
            auto tailChangelogCount = epochContext->ReachableState.SegmentId - lastSnapshotId;
            if (tailChangelogCount >= Config_->Get()->MaxChangelogsForRecovery ||
                mutationCount >= Config_->Get()->MaxChangelogMutationCountForRecovery ||
                mutationSize >= Config_->Get()->MaxTotalChangelogSizeForRecovery)
            {
                YT_TLOG_INFO("Tail changelogs limits violated, force building snapshot")
                    .With("TailChangelogCount", tailChangelogCount)
                    .With("MutationCount", mutationCount)
                    .With("TotalChangelogSize", mutationSize);
                // If committer cannot build snapshot, then snapshot is already being built and it is ok.
                if (CanBuildSnapshot()) {
                    YT_UNUSED_FUTURE(leaderCommitter->BuildSnapshot(
                        /*waitForSnapshotCompletion*/ false,
                        /*setReadOnly*/ false));
                }
            } else {
                YT_TLOG_INFO("Tail changelogs limits are OK")
                    .With("TailChangelogCount", tailChangelogCount)
                    .With("MutationCount", mutationCount)
                    .With("TotalChangelogSize", mutationSize);
            }
        } catch (const TErrorException& ex) {
            if (ex.Error().FindMatching(NHydra::EErrorCode::RestartAfterRecovery)) {
                YT_TLOG_INFO("Leader restart after recovery requested");
            } else {
                YT_TLOG_WARNING("Leader recovery failed, backing off")
                    .With(ex);
                TDelayedExecutor::WaitForDuration(Config_->Get()->RestartBackoffTime);
            }

            ScheduleRestart(epochContext, ex);
        }
    }

    void OnLeaderRecoveryCompleteAutomaton()
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        YT_TLOG_INFO("Leader recovery completed");

        {
            TForbidContextSwitchGuard contextSwitchGuard;
            DecoratedAutomaton_->OnLeaderRecoveryComplete();
            AutomatonLeaderRecoveryComplete_.Fire();
        }
    }

    void OnLeaderActiveAutomaton()
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        YT_TLOG_INFO("Leader active");

        LeaderRecovered_ = true;

        SystemLockGuard_.Release();

        {
            TForbidContextSwitchGuard contextSwitchGuard;
            LeaderActive_.Fire();
        }
    }

    bool TryAbandonExistingLease(const TEpochContextPtr& epochContext)
    {
        YT_ASSERT_THREAD_AFFINITY(ControlThread);

        if (!GetDynamicOptions().AbandonLeaderLeaseDuringRecovery) {
            return false;
        }

        YT_TLOG_INFO("Trying to abandon existing leader lease");

        std::vector<TFuture<TInternalHydraServiceProxy::TRspAbandonLeaderLeasePtr>> futures;
        const auto& cellManager = epochContext->CellManager;
        for (int peerId = 0; peerId < cellManager->GetTotalPeerCount(); ++peerId) {
            auto peerChannel = cellManager->GetPeerChannel(peerId);
            if (!peerChannel) {
                continue;
            }

            YT_TLOG_INFO("Requesting peer to abandon existing leader lease")
                .With("PeerId", peerId);

            TInternalHydraServiceProxy proxy(std::move(peerChannel));
            auto req = proxy.AbandonLeaderLease();
            req->SetTimeout(Config_->Get()->AbandonLeaderLeaseRequestTimeout);
            req->set_peer_id(cellManager->GetSelfPeerId());
            futures.push_back(req->Invoke());
        }

        auto rspsOrError = WaitFor(AllSet(futures));
        if (!rspsOrError.IsOK()) {
            YT_TLOG_INFO("Failed to abandon existing leader lease")
                .With(rspsOrError);
            return false;
        }

        const auto& rsps = rspsOrError.Value();
        for (int peerId = 0; peerId < std::ssize(rsps); ++peerId) {
            const auto& rspOrError = rsps[peerId];
            if (!rspOrError.IsOK()) {
                YT_TLOG_INFO("Failed to abandon peer leader lease")
                    .With("PeerId", peerId)
                    .With(rspOrError);
                continue;
            }

            const auto& rsp = rspOrError.Value();
            if (rsp->abandoned()) {
                YT_TLOG_INFO("Previous leader lease abandoned by peer")
                    .With("PeerId", peerId);
                return true;
            }

            YT_TLOG_INFO("Peer did not have leader lease")
                .With("PeerId", peerId);
        }

        return false;
    }

    void OnElectionAlivePeerSetChanged(const TPeerIdSet& peerIds)
    {
        YT_ASSERT_THREAD_AFFINITY(ControlThread);

        ControlEpochContext_->AlivePeerIds.Store(peerIds);
    }

    void OnElectionStopLeading(const TError& error)
    {
        YT_ASSERT_THREAD_AFFINITY(ControlThread);

        YT_TLOG_INFO("Stopped leading")
            .With(error);

        ProfileRestart(error);

        auto epochContext = ControlEpochContext_;

        if (auto leaseTracker = epochContext->LeaseTracker) {
            leaseTracker->Finalize();
        }

        // Save for later to respect the thread affinity.
        auto leaderCommitter = epochContext->LeaderCommitter;

        StopEpoch();

        YT_VERIFY(ControlState_ == EPeerState::Leading || ControlState_ == EPeerState::LeaderRecovery);
        ControlState_ = EPeerState::Elections;

        if (leaderCommitter) {
            leaderCommitter->Stop();
        }

        auto automatonError = WaitFor(BIND(&TDistributedHydraManager::OnElectionStopLeadingAutomaton, MakeWeak(this))
            .AsyncVia(DecoratedAutomaton_->GetSystemInvoker())
            .Run());
        if (!automatonError.IsOK()) {
            return;
        }

        Participate();
    }

    void OnElectionStopLeadingAutomaton()
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        if (AutomatonEpochContext_) {
            AutomatonEpochContext_.Reset();
        }

        {
            TForbidContextSwitchGuard contextSwitchGuard;
            DecoratedAutomaton_->OnStopLeading();
            StopLeading_.Fire();
        }
    }

    void OnElectionStartFollowing(const NElection::TEpochContextPtr& electionEpochContext)
    {
        YT_ASSERT_THREAD_AFFINITY(ControlThread);

        YT_TLOG_INFO("Starting follower recovery")
            .With("SelfAddress", electionEpochContext->CellManager->GetSelfConfig())
            .With("SelfId", electionEpochContext->CellManager->GetSelfPeerId());

        SetPriorityBoost(false);

        YT_VERIFY(ControlState_ == EPeerState::Elections);
        ControlState_ = EPeerState::FollowerRecovery;

        auto epochContext = StartEpoch(electionEpochContext);
        epochContext->FollowerCommitter = New<TFollowerCommitter>(
            Config_,
            Options_,
            DecoratedAutomaton_,
            epochContext.Get(),
            Logger,
            Profiler_);
        epochContext->FollowerCommitter->SubscribeLoggingFailed(
            BIND(&TDistributedHydraManager::OnLoggingFailed, MakeWeak(this)));

        auto automatonError = WaitFor(BIND(&TDistributedHydraManager::OnElectionsStartFollowingAutomaton, MakeWeak(this))
            .AsyncVia(DecoratedAutomaton_->GetSystemInvoker())
            .Run(epochContext));
        if (!automatonError.IsOK()) {
            return;
        }
    }

    void OnElectionsStartFollowingAutomaton(TEpochContextPtr epochContext)
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        YT_VERIFY(!AutomatonEpochContext_);
        AutomatonEpochContext_ = epochContext;

        {
            TForbidContextSwitchGuard contextSwitchGuard;
            DecoratedAutomaton_->OnStartFollowing(epochContext);
            StartFollowing_.Fire();
        }
    }

    void RecoverFollower()
    {
        YT_ASSERT_THREAD_AFFINITY(ControlThread);

        auto epochContext = ControlEpochContext_;

        try {
            WaitFor(epochContext->Recovery->Run())
                .ThrowOnError();

            YT_TLOG_INFO("Follower is catching up");

            epochContext->CatchingUp = true;

            auto followerCommitter = epochContext->FollowerCommitter;
            YT_VERIFY(followerCommitter);

            followerCommitter->CatchUp();

            // NB: Do not discard CatchingUp.

            YT_TLOG_INFO("Follower caught up");

            MaybeSetReadOnlyOnRecovery();

            YT_VERIFY(ControlState_ == EPeerState::FollowerRecovery);
            ControlState_ = EPeerState::Following;

            {
                TForbidContextSwitchGuard contextSwitchGuard;
                ControlFollowerRecoveryComplete_.Fire();
            }

            YT_TLOG_INFO("Follower recovery completed");

            SystemLockGuard_.Release();

            WaitFor(BIND(&TDistributedHydraManager::OnFollowerRecoveryCompleteAutomaton, MakeWeak(this))
                .AsyncVia(epochContext->EpochSystemAutomatonInvoker)
                .Run())
                .ThrowOnError();

            if (Options_.ResponseKeeper) {
                Options_.ResponseKeeper->Start();
            }

            FollowerRecovered_ = true;
        } catch (const std::exception& ex) {
            YT_TLOG_WARNING("Follower recovery failed, backing off")
                .With(ex);
            TDelayedExecutor::WaitForDuration(Config_->Get()->RestartBackoffTime);
            ScheduleRestart(epochContext, ex);
        }
    }

    void OnFollowerRecoveryCompleteAutomaton()
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        {
            TForbidContextSwitchGuard contextSwitchGuard;
            DecoratedAutomaton_->OnFollowerRecoveryComplete();
            AutomatonFollowerRecoveryComplete_.Fire();
        }
    }

    void OnElectionStopFollowing(const TError& error)
    {
        YT_ASSERT_THREAD_AFFINITY(ControlThread);

        YT_TLOG_INFO("Stopped following")
            .With(error);

        ProfileRestart(error);

        auto epochContext = ControlEpochContext_;

        // Save for later to respect the thread affinity.
        auto followerCommitter = epochContext->FollowerCommitter;
        followerCommitter->Stop();

        StopEpoch();

        YT_VERIFY(ControlState_ == EPeerState::Following || ControlState_ == EPeerState::FollowerRecovery);
        ControlState_ = EPeerState::Elections;

        auto automatonError = WaitFor(BIND(&TDistributedHydraManager::OnElectionStopFollowingAutomaton, MakeWeak(this))
            .AsyncVia(DecoratedAutomaton_->GetSystemInvoker())
            .Run());
        if (!automatonError.IsOK()) {
            return;
        }

        Participate();
    }

    void OnElectionStopFollowingAutomaton()
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        if (AutomatonEpochContext_) {
            AutomatonEpochContext_.Reset();
        }

        {
            TForbidContextSwitchGuard contextSwitchGuard;
            DecoratedAutomaton_->OnStopFollowing();
            StopFollowing_.Fire();
        }
    }

    void OnElectionStopVoting(const TError& error)
    {
        YT_ASSERT_THREAD_AFFINITY(ControlThread);

        YT_TLOG_INFO("Stopped voting")
            .With(error);

        StopEpoch();

        YT_VERIFY(ControlState_ == EPeerState::Elections);

        Participate();
    }

    void Discombobulate(i64 leaderSequenceNumber)
    {
        YT_ASSERT_THREAD_AFFINITY(ControlThread);

        auto cellManager = ElectionManager_->GetCellManager();
        if (cellManager->GetSelfConfig()->Voting) {
            THROW_ERROR_EXCEPTION(
                NRpc::EErrorCode::Unavailable,
                "Cannot discombobulate voting peer");
        }

        auto controlState = GetControlState();
        if (controlState != EPeerState::Following) {
            THROW_ERROR_EXCEPTION(
                NRpc::EErrorCode::Unavailable,
                "Cannot discombobulate peer in %Qlv state",
                controlState);
        }

        WaitFor(SyncWithLeader())
            .ThrowOnError();

        auto sequenceNumber = DecoratedAutomaton_->GetSequenceNumber();
        if (sequenceNumber < leaderSequenceNumber) {
            THROW_ERROR_EXCEPTION(
                NRpc::EErrorCode::Unavailable,
                "Could not synchronize to sequence number: expected %v, actual %v",
                leaderSequenceNumber,
                sequenceNumber);
        }

        ElectionManager_->Discombobulate();
        ControlEpochContext_->Discombobulated = true;

        YT_TLOG_INFO("Peer is discombobulated");
    }

    bool CheckForInitialPing(TReachableState committedState, i64 acknowledgedSequenceNumber, int term)
    {
        YT_ASSERT_THREAD_AFFINITY(ControlThread);

        if (ControlState_ != EPeerState::FollowerRecovery) {
            YT_VERIFY(ControlState_ == EPeerState::Following);
            return true;
        }

        auto epochContext = ControlEpochContext_;
        // Check if initial ping is already received.
        if (epochContext->Recovery) {
            return true;
        }

        YT_VERIFY(ControlState_ == EPeerState::FollowerRecovery);

        YT_TLOG_INFO("Received initial ping from leader")
            .With("CommittedState", committedState)
            .With("AcknowledgedSequenceNumber", acknowledgedSequenceNumber)
            .With("Term", term);

        auto loggedSequenceNumber = std::max(committedState.SequenceNumber, acknowledgedSequenceNumber);
        epochContext->Recovery = New<TRecovery>(
            Config_->Get(),
            Options_,
            GetDynamicOptions(),
            DecoratedAutomaton_,
            ChangelogStore_,
            SnapshotStore_,
            StateHashChecker_,
            Options_.ResponseKeeper,
            epochContext.Get(),
            committedState,
            loggedSequenceNumber,
            false,
            Logger);
        epochContext->FollowerCommitter->SetSequenceNumber(committedState.SequenceNumber, loggedSequenceNumber);

        auto isPersistenceEnabled = IsPersistenceEnabled(epochContext->CellManager, Options_);
        // If we join an active quorum, we wont get an AcquireChangelog request from leader,
        // so we wont be able to promote our term there, so we have to do it here.
        // Looks safe.
        if (isPersistenceEnabled) {
            WaitFor(ChangelogStore_->SetTerm(term))
                .ThrowOnError();
        }
        epochContext->Term = term;

        // Make sure we dont try to build the same snapshot twice.
        // (It does not always help, LoadSnapshot in decorated automaton explains why).
        SnapshotId_ = committedState.SegmentId;
        SnapshotFuture_ = MakeFuture<TRemoteSnapshotParams>(TError("Not building snapshot as it could have been downloaded during recovery"));

        epochContext->EpochControlInvoker->Invoke(
            BIND(&TDistributedHydraManager::RecoverFollower, MakeStrong(this)));

        return true;
    }

    IInvokerPtr CreateEpochInvoker(const TEpochContextPtr& epochContext, const IInvokerPtr& underlying)
    {
        auto invoker = epochContext->CancelableContext->CreateInvoker(underlying);
        return CreateEpochIdInjectingInvoker(std::move(invoker), epochContext->EpochId);
    }

    TEpochContextPtr StartEpoch(const NElection::TEpochContextPtr& electionEpochContext)
    {
        YT_ASSERT_THREAD_AFFINITY(ControlThread);

        auto selfPeerId = electionEpochContext->CellManager->GetSelfPeerId();
        auto voting = electionEpochContext->CellManager->GetPeerConfig(selfPeerId)->Voting;
        auto isPersistenceEnabled = IsPersistenceEnabled(electionEpochContext->CellManager, Options_);

        auto epochContext = New<TEpochContext>();
        epochContext->CellManager = electionEpochContext->CellManager;
        epochContext->ChangelogStore = ChangelogStore_;
        epochContext->ReachableState = ElectionPriority_->ReachableState;
        epochContext->Term = isPersistenceEnabled ? ChangelogStore_->GetTermOrThrow() : InvalidTerm;
        epochContext->LeaderId = electionEpochContext->LeaderId;
        epochContext->EpochId = electionEpochContext->EpochId;
        epochContext->CancelableContext = electionEpochContext->CancelableContext;
        epochContext->EpochControlInvoker = CreateEpochInvoker(epochContext, CancelableControlInvoker_);
        epochContext->EpochSystemAutomatonInvoker = CreateEpochInvoker(epochContext, DecoratedAutomaton_->GetSystemInvoker());
        epochContext->EpochUserAutomatonInvoker = CreateEpochInvoker(epochContext, AutomatonInvoker_);
        epochContext->HeartbeatMutationCommitExecutor = New<TPeriodicExecutor>(
            epochContext->EpochControlInvoker,
            BIND(&TDistributedHydraManager::OnHeartbeatMutationCommit, MakeWeak(this)),
            Config_->Get()->HeartbeatMutationPeriod);
        if (epochContext->LeaderId == selfPeerId) {
            YT_VERIFY(voting);
            epochContext->AlivePeersUpdateExecutor = New<TPeriodicExecutor>(
                epochContext->EpochControlInvoker,
                BIND(&TDistributedHydraManager::OnUpdateAlivePeers, MakeWeak(this)),
                TDuration::Seconds(5));
            epochContext->AlivePeersUpdateExecutor->Start();
        }
        epochContext->LeaderSyncBatcher = New<TAsyncBatcher<void>>(
            BIND_NO_PROPAGATE(&TDistributedHydraManager::DoSyncWithLeader, MakeWeak(this), MakeWeak(epochContext)),
            Config_->Get()->LeaderSyncDelay);
        epochContext->Discombobulated = electionEpochContext->Discombobulated;

        YT_VERIFY(!ControlEpochContext_);
        ControlEpochContext_ = epochContext;
        AtomicEpochContext_.Store(epochContext);

        // Catch up with config changes that raced with epoch publication.
        OnConfigChanged(Config_->Get());

        SystemLockGuard_ = TSystemLockGuard::Acquire(DecoratedAutomaton_);

        SetPriorityBoost(false);

        return ControlEpochContext_;
    }

    void StopEpoch()
    {
        YT_ASSERT_THREAD_AFFINITY(ControlThread);

        ResetControlEpochContext();

        LeaderRecovered_ = false;
        FollowerRecovered_ = false;
        GraceDelayStatus_ = EGraceDelayStatus::None;

        SystemLockGuard_.Release();

        if (ChangelogStore_) {
            ChangelogStore_->Abort();
            ChangelogStore_.Reset();
        }

        ElectionPriority_.reset();
    }

    TEpochContextPtr GetControlEpochContext(TEpochId epochId)
    {
        YT_ASSERT_THREAD_AFFINITY(ControlThread);

        if (!ControlEpochContext_) {
            THROW_ERROR_EXCEPTION(
                NHydra::EErrorCode::InvalidEpoch,
                "No control epoch context");
        }

        auto currentEpochId = ControlEpochContext_->EpochId;
        if (epochId != currentEpochId) {
            THROW_ERROR_EXCEPTION(
                NHydra::EErrorCode::InvalidEpoch,
                "Invalid epoch: expected %v, received %v",
                currentEpochId,
                epochId);
        }
        return ControlEpochContext_;
    }

    void ResetControlEpochContext()
    {
        YT_ASSERT_THREAD_AFFINITY(ControlThread);

        if (!ControlEpochContext_) {
            return;
        }

        auto error = TError(NRpc::EErrorCode::Unavailable, "Hydra peer has stopped");
        ControlEpochContext_->CancelableContext->Cancel(error);

        ControlEpochContext_->LeaderSyncBatcher->Cancel(error);
        if (ControlEpochContext_->LeaderSyncPromise) {
            TrySetLeaderSyncPromise(ControlEpochContext_, error);
        }

        ControlEpochContext_.Reset();
        AtomicEpochContext_.Reset();
    }

    static TFuture<void> DoSyncWithLeader(
        const TWeakPtr<TDistributedHydraManager>& weakThis,
        const TWeakPtr<TEpochContext>& weakEpochContext)
    {
        YT_ASSERT_THREAD_AFFINITY_ANY();

        auto this_ = weakThis.Lock();
        auto epochContext = weakEpochContext.Lock();
        if (!this_ || !epochContext) {
            return MakeFuture(TError(NRpc::EErrorCode::Unavailable, "Hydra peer has stopped"));
        }

        return BIND(&TDistributedHydraManager::DoSyncWithLeaderCore, this_)
            .AsyncViaGuarded(
                epochContext->EpochControlInvoker,
                TError(NRpc::EErrorCode::Unavailable, "Hydra peer has stopped"))
            .Run();
    }

    TFuture<void> DoSyncWithLeaderCore()
    {
        YT_ASSERT_THREAD_AFFINITY(ControlThread);

        if (GetAutomatonState() == EPeerState::Leading) {
            return OKFuture;
        }

        YT_TLOG_DEBUG("Synchronizing with leader");

        auto epochContext = ControlEpochContext_;

        YT_VERIFY(!epochContext->LeaderSyncPromise);
        epochContext->LeaderSyncPromise = NewPromise<void>();
        epochContext->LeaderSyncTimer.Restart();

        auto channel = epochContext->CellManager->GetPeerChannel(epochContext->LeaderId);
        YT_VERIFY(channel);

        TInternalHydraServiceProxy proxy(std::move(channel));
        proxy.SetDefaultTimeout(Config_->Get()->ControlRpcTimeout);

        auto req = proxy.SyncWithLeader();
        ToProto(req->mutable_epoch_id(), epochContext->EpochId);
        req->set_term(epochContext->Term);

        req->Invoke().Subscribe(
            BIND(&TDistributedHydraManager::OnSyncWithLeaderResponse, MakeStrong(this))
                .Via(epochContext->EpochControlInvoker));

        return epochContext->LeaderSyncPromise;
    }

    void OnSyncWithLeaderResponse(const TInternalHydraServiceProxy::TErrorOrRspSyncWithLeaderPtr& rspOrError)
    {
        YT_ASSERT_THREAD_AFFINITY(ControlThread);

        auto epochContext = ControlEpochContext_;

        if (!rspOrError.IsOK()) {
            TrySetLeaderSyncPromise(epochContext, rspOrError);
            return;
        }

        const auto& rsp = rspOrError.Value();
        auto sequenceNumber = rsp->sync_sequence_number();


        YT_TLOG_DEBUG("Received synchronization response from leader")
            .With("SyncSequenceNumber", sequenceNumber);

        YT_VERIFY(!epochContext->LeaderSyncSequenceNumber);
        epochContext->LeaderSyncSequenceNumber = sequenceNumber;
        CommitMutationsAtFollower(sequenceNumber);
        CheckForPendingLeaderSync();
    }

    void CheckForPendingLeaderSync()
    {
        YT_ASSERT_THREAD_AFFINITY(ControlThread);

        auto epochContext = ControlEpochContext_;

        if (!epochContext->LeaderSyncPromise || !epochContext->LeaderSyncSequenceNumber) {
            return;
        }

        auto neededCommittedSequenceNumber = *epochContext->LeaderSyncSequenceNumber;
        auto automatonSequenceNumber = DecoratedAutomaton_->GetSequenceNumber();
        if (neededCommittedSequenceNumber > automatonSequenceNumber) {
            return;
        }

        YT_TLOG_DEBUG("Leader synchronization complete")
            .With("NeededCommittedSequenceNumber", neededCommittedSequenceNumber)
            .With("AutomatonSequenceNumber", automatonSequenceNumber);

        TrySetLeaderSyncPromise(epochContext);
        epochContext->LeaderSyncSequenceNumber.reset();
    }

    void TrySetLeaderSyncPromise(const TEpochContextPtr& epochContext, TError error = {})
    {
        YT_ASSERT_THREAD_AFFINITY(ControlThread);

        TError wrappedError;
        if (error.IsOK()) {
            LeaderSyncTimer_.Record(epochContext->LeaderSyncTimer.GetElapsedTime());
        } else {
            wrappedError = TError(NRpc::EErrorCode::Unavailable, "Error synchronizing with leader")
                .With(std::move(error));
        }

        // NB: Many subscribers are typically waiting for the leader sync to complete.
        // Make sure the promise is set in a suitably large thread pool.
        NRpc::TDispatcher::Get()->GetHeavyInvoker()->Invoke(
            BIND([promise = std::move(epochContext->LeaderSyncPromise), wrappedError = std::move(wrappedError)] {
                promise.TrySet(std::move(wrappedError));
            }));
    }

    void CommitMutationsAtFollower(i64 committedSequenceNumber)
    {
        YT_ASSERT_THREAD_AFFINITY(ControlThread);

        if (auto future = ControlEpochContext_->FollowerCommitter->CommitMutations(committedSequenceNumber)) {
            future.Subscribe(BIND(&TDistributedHydraManager::OnMutationsCommittedAtFollower, MakeStrong(this))
                .Via(ControlEpochContext_->EpochControlInvoker));
        }
    }

    void OnMutationsCommittedAtFollower(const TErrorOr<TFollowerCommitter::TCommitMutationsResult>& resultOrError)
    {
        YT_ASSERT_THREAD_AFFINITY(ControlThread);

        if (!resultOrError.IsOK()) {
            return;
        }
        const auto& result = resultOrError.Value();

        CheckForPendingLeaderSync();

        if (Config_->Get()->EnableStateHashChecker) {
            ReportMutationStateHashesToLeader(result);
        }
    }

    void ReportMutationStateHashesToLeader(const TFollowerCommitter::TCommitMutationsResult& result)
    {
        YT_ASSERT_THREAD_AFFINITY(ControlThread);

        auto rate = Config_->Get()->StateHashCheckerMutationVerificationSamplingRate;
        auto sequenceNumbers = SampleMutationsSequenceNumbers(result.FirstSequenceNumber, result.LastSequenceNumber, rate);

        auto epochContext = ControlEpochContext_;

        YT_UNUSED_FUTURE(NHydra::ReportMutationStateHashesToLeader(
            epochContext->CellManager,
            epochContext->LeaderId,
            StateHashChecker_->GetStateHashes(std::move(sequenceNumbers)),
            Config_->Get()->ControlRpcTimeout,
            Logger));
    }

    void OnHeartbeatMutationCommit()
    {
        YT_ASSERT_THREAD_AFFINITY(ControlThread);

        if (GetReadOnly()) {
            return;
        }

        YT_TLOG_DEBUG("Committing heartbeat mutation");

        CommitMutation(MakeSystemMutationRequest(HeartbeatMutationType))
            .WithTimeout(Config_->Get()->HeartbeatMutationTimeout)
            .Subscribe(BIND([=, this, this_ = MakeStrong(this), weakEpochContext = MakeWeak(ControlEpochContext_)] (const TErrorOr<TMutationResponse>& result) {
                if (result.IsOK()) {
                    YT_TLOG_DEBUG("Heartbeat mutation commit succeeded");
                    return;
                }

                if (GetReadOnly()) {
                    return;
                }

                auto epochContext = weakEpochContext.Lock();
                if (!epochContext) {
                    return;
                }

                if (epochContext->LeaderSwitchStarted) {
                    return;
                }

                ScheduleRestart(
                    epochContext,
                    TError("Heartbeat mutation commit failed").With(result));
            }));
    }

    void ExecuteFinalRecoveryAction()
    {
        YT_ASSERT_THREAD_AFFINITY(ControlThread);

        YT_VERIFY(ControlState_ == EPeerState::LeaderRecovery);

        auto action = DecoratedAutomaton_->GetFinalRecoveryAction();
        YT_TLOG_INFO("Executing final recovery action")
            .With("Action", action);

        switch (action) {
            case EFinalRecoveryAction::BuildSnapshotAndRestart: {
                auto snapshotId = WaitFor(BuildSnapshot(/*setReadOnly*/ false, /*waitForSnapshotCompletion*/ true, /*enableAutomatonReadOnlyBarrier*/ false))
                    .ValueOrThrow();
                YT_TLOG_INFO("Built snapshot as the final recovery action")
                    .With("SnapshotId", snapshotId);
                THROW_ERROR_EXCEPTION(
                    NHydra::EErrorCode::RestartAfterRecovery,
                    "Restart after recovery");
                break;
            }
            default:
                // Do nothing.
                break;
        }
    }

    void SetReadOnly(bool value)
    {
        YT_ASSERT_THREAD_AFFINITY(ControlThread);

        if (ControlEpochContext_->ReadOnly == value) {
            return;
        }

        YT_VERIFY(value ||
            ControlState_ == EPeerState::LeaderRecovery ||
            ControlState_ == EPeerState::FollowerRecovery);

        ControlEpochContext_->ReadOnly = value;

        YT_TLOG_INFO("Read-only mode toggled")
            .With("Enabled", value);
    }

    void MaybeSetReadOnlyOnRecovery()
    {
        YT_ASSERT_THREAD_AFFINITY(ControlThread);

        YT_VERIFY(ControlState_ == EPeerState::LeaderRecovery || ControlState_ == EPeerState::FollowerRecovery);

        SetReadOnly(DecoratedAutomaton_->GetReadOnly());
    }

    void DiscombobulateNonvotingPeers()
    {
        YT_ASSERT_THREAD_AFFINITY(ControlThread);

        YT_TLOG_INFO("Discombobulating nonvoting peers");

        auto epochContext = ControlEpochContext_;
        if (!IsActiveLeader() || !epochContext || !epochContext->LeaderCommitter) {
            THROW_ERROR_EXCEPTION(TError(
                NRpc::EErrorCode::Unavailable,
                "Not an active leader"));
        }

        if (!GetReadOnly()) {
            THROW_ERROR_EXCEPTION(TError(
                NRpc::EErrorCode::Unavailable,
                "Must be in read-only mode to discombobulate"));
        }

        std::vector<int> peerIds;
        std::vector<TFuture<TInternalHydraServiceProxy::TRspDiscombobulatePtr>> futures;
        const auto& cellManager = epochContext->CellManager;
        for (int peerId = 0; peerId < cellManager->GetTotalPeerCount(); ++peerId) {
            if (cellManager->GetPeerConfig(peerId)->Voting) {
                continue;
            }

            auto peerChannel = cellManager->GetPeerChannel(peerId);
            if (!peerChannel) {
                continue;
            }

            YT_TLOG_INFO("Discombobulating observer")
                .With("PeerId", peerId);

            TInternalHydraServiceProxy proxy(std::move(peerChannel));
            auto req = proxy.Discombobulate();
            req->SetTimeout(Config_->Get()->ControlRpcTimeout);
            req->set_sequence_number(DecoratedAutomaton_->GetSequenceNumber());
            peerIds.push_back(peerId);
            futures.push_back(req->Invoke());
        }

        auto rsps = WaitFor(AllSet(std::move(futures)))
            .ValueOrThrow();

        bool anySucceeded = false;
        for (const auto& [peerId, rsp] : Zip(peerIds, rsps)) {
            if (rsp.IsOK()) {
                anySucceeded = true;
            } else {
                YT_TLOG_WARNING("Failed to discombobulate observer")
                    .With("PeerId", peerId)
                    .With(rsp);
            }
        }

        if (!peerIds.empty() && !anySucceeded) {
            rsps[0].ThrowOnError();
        }
    }

    void Freeze(int term)
    {
        YT_ASSERT_THREAD_AFFINITY(ControlThread);

        auto controlState = GetControlState();
        if (controlState != EPeerState::Following) {
            THROW_ERROR_EXCEPTION(
                NRpc::EErrorCode::Unavailable,
                "Cannot freeze peer in %Qlv state",
                controlState);
        }

        auto epochContext = ControlEpochContext_;
        if (epochContext->Term != term) {
            THROW_ERROR_EXCEPTION(
                NRpc::EErrorCode::Unavailable,
                "Term mismatch: expected %v, got %v",
                epochContext->Term,
                term);
        }

        ElectionManager_->Discombobulate();
        epochContext->Discombobulated = true; // Keep proxies registered.
        epochContext->Frozen = true;

        auto loggedSequenceNumber = epochContext->FollowerCommitter->GetLoggedSequenceNumber();
        auto expectedSequenceNumber = epochContext->FollowerCommitter->GetExpectedSequenceNumber();

        YT_TLOG_ALERT("Peer is frozen")
            .With("LoggedSequenceNumber", loggedSequenceNumber)
            .With("ExpectedSequenceNumber", expectedSequenceNumber)
            .With("EpochId", epochContext->EpochId)
            .With("Term", epochContext->Term);
    }

    void TruncateChangelog(i64 lastSequenceNumber)
    {
        YT_ASSERT_THREAD_AFFINITY(ControlThread);

        auto controlState = GetControlState();
        if (controlState != EPeerState::Following) {
            THROW_ERROR_EXCEPTION(
                NRpc::EErrorCode::Unavailable,
                "Cannot manipulate peer's changelog in %Qlv state",
                controlState);
        }

        auto epochContext = ControlEpochContext_;
        if (!epochContext->Frozen) {
            THROW_ERROR_EXCEPTION(
                NRpc::EErrorCode::Unavailable,
                "Peer is not frozen");
        }

        WaitFor(epochContext->FollowerCommitter->TruncateChangelog(lastSequenceNumber))
            .ThrowOnError();

        YT_TLOG_INFO("Changelog truncated")
            .With("LastSequenceNumber", lastSequenceNumber)
            .With("EpochId", epochContext->EpochId)
            .With("Term", epochContext->Term);

        auto error = TError("Changelog truncated");
        ScheduleRestart(ControlEpochContext_, error);
    }

    std::pair<int, int> ComputeQuorumLatestSnapshotId()
    {
        auto getTerm = [] (const TSnapshotMeta& meta) {
            return meta.has_last_mutation_term() ? meta.last_mutation_term() : 0;
        };
        auto snapshotId = WaitFor(SnapshotStore_->GetLatestSnapshotId())
            .ValueOrThrow();
        auto term = 0;
        if (snapshotId != InvalidSegmentId) {
            auto reader = SnapshotStore_->CreateReader(snapshotId);
            term = getTerm(reader->GetParams().Meta);
        }
        auto snapshotParams = WaitFor(
            DiscoverLatestSnapshot(Config_->Get(), ControlEpochContext_->CellManager))
            .ValueOrThrow();
        snapshotId = std::max(snapshotId, snapshotParams.SnapshotId);
        term = std::max(term, getTerm(snapshotParams.Meta));
        return {snapshotId, term};
    }
};

DEFINE_REFCOUNTED_TYPE(TDistributedHydraManager)

////////////////////////////////////////////////////////////////////////////////

IDistributedHydraManagerPtr CreateDistributedHydraManager(
    TDistributedHydraManagerConfigPtr config,
    IInvokerPtr controlInvoker,
    IInvokerPtr automatonInvoker,
    IAutomatonPtr automaton,
    IServerPtr rpcServer,
    IElectionManagerPtr electionManager,
    TCellId cellId,
    int totalPeerCount,
    IChangelogStoreFactoryPtr changelogStoreFactory,
    ISnapshotStorePtr snapshotStore,
    IAuthenticatorPtr authenticator,
    const TDistributedHydraManagerOptions& options,
    const TDistributedHydraManagerDynamicOptions& dynamicOptions)
{
    YT_VERIFY(config);
    YT_VERIFY(controlInvoker);
    YT_VERIFY(automatonInvoker);
    YT_VERIFY(automaton);
    YT_VERIFY(rpcServer);
    YT_VERIFY(electionManager);
    YT_VERIFY(changelogStoreFactory);
    YT_VERIFY(snapshotStore);

    return New<TDistributedHydraManager>(
        config,
        controlInvoker,
        automatonInvoker,
        automaton,
        rpcServer,
        electionManager,
        cellId,
        totalPeerCount,
        changelogStoreFactory,
        snapshotStore,
        std::move(authenticator),
        options,
        dynamicOptions);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NHydra
