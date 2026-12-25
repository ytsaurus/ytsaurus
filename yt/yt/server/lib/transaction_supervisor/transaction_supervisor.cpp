#include "transaction_supervisor.h"

#include "abort.h"
#include "commit.h"
#include "config.h"
#include "private.h"
#include "serialize.h"
#include "strong_ordering_manager.h"
#include "transaction_manager.h"
#include "transaction_participant_provider.h"

#include <yt/yt/server/lib/transaction_supervisor/proto/transaction_supervisor.pb.h>

#include <yt/yt/server/lib/hydra/composite_automaton.h>
#include <yt/yt/server/lib/hydra/entity_map.h>
#include <yt/yt/server/lib/hydra/helpers.h>
#include <yt/yt/server/lib/hydra/hydra_manager.h>
#include <yt/yt/server/lib/hydra/hydra_service.h>
#include <yt/yt/server/lib/hydra/mutation.h>
#include <yt/yt/server/lib/hydra/snapshot_load_context.h>

#include <yt/yt/server/lib/security_server/resource_limits_manager.h>

#include <yt/yt/ytlib/object_client/proto/object_ypath.pb.h>

#include <yt/yt/ytlib/hive/cell_directory.h>

#include <yt/yt/ytlib/transaction_supervisor/transaction_participant_service_proxy.h>
#include <yt/yt/ytlib/transaction_supervisor/transaction_supervisor_service_proxy.h>

#include <yt/yt/ytlib/transaction_client/action.h>
#include <yt/yt/ytlib/transaction_client/helpers.h>

#include <yt/yt/client/hive/transaction_participant.h>

#include <yt/yt/client/object_client/helpers.h>

#include <yt/yt/client/transaction_client/helpers.h>
#include <yt/yt/client/transaction_client/timestamp_provider.h>

#include <yt/yt/client/api/connection.h>

#include <yt/yt/core/concurrency/periodic_executor.h>
#include <yt/yt/core/concurrency/scheduler.h>

#include <yt/yt_proto/yt/core/rpc/proto/rpc.pb.h>

#include <yt/yt/core/rpc/message.h>
#include <yt/yt/core/rpc/response_keeper.h>
#include <yt/yt/core/rpc/server.h>
#include <yt/yt/core/rpc/service_detail.h>
#include <yt/yt/core/rpc/authentication_identity.h>

#include <yt/yt/core/ytree/composite_map.h>
#include <yt/yt/core/ytree/fluent.h>
#include <yt/yt/core/ytree/helpers.h>
#include <yt/yt/core/ytree/virtual.h>

#include <library/cpp/iterator/zip.h>

#include <utility>

namespace NYT::NTransactionSupervisor {

using namespace NApi;
using namespace NConcurrency;
using namespace NHiveClient;
using namespace NHydra;
using namespace NObjectClient;
using namespace NRpc::NProto;
using namespace NRpc;
using namespace NSecurityServer;
using namespace NThreading;
using namespace NTransactionClient;
using namespace NYTree;
using namespace NYson;
using namespace NProfiling;

using NYT::FromProto;
using NYT::ToProto;

////////////////////////////////////////////////////////////////////////////////

static const auto ParticipantCleanupPeriod = TDuration::Minutes(5);
static const auto ParticipantTtl = TDuration::Minutes(5);

////////////////////////////////////////////////////////////////////////////////

DECLARE_REFCOUNTED_CLASS(TTransactionSupervisor)

using TDiscardTransactionsContextPtr = TIntrusivePtr<NRpc::TTypedServiceContext<
    NProto::NTransactionSupervisor::TReqDiscardTransactions,
    NProto::NTransactionSupervisor::TRspDiscardTransactions>>;

class TTransactionSupervisor
    : public TCompositeAutomatonPart
    , public ITransactionSupervisor
{
public:
    TTransactionSupervisor(
        TTransactionSupervisorConfigPtr config,
        IInvokerPtr automatonInvoker,
        IHydraManagerPtr hydraManager,
        TCompositeAutomatonPtr automaton,
        IResponseKeeperPtr responseKeeper,
        ITransactionManagerPtr transactionManager,
        TCellId selfCellId,
        TClusterTag selfClockClusterTag,
        ITimestampProviderPtr timestampProvider,
        std::vector<ITransactionParticipantProviderPtr> participantProviders,
        IAuthenticatorPtr authenticator)
        : TCompositeAutomatonPart(
            hydraManager,
            automaton,
            automatonInvoker)
        , Config_(std::move(config))
        , HydraManager_(std::move(hydraManager))
        , ResponseKeeper_(std::move(responseKeeper))
        , TransactionManager_(std::move(transactionManager))
        , SelfCellId_(selfCellId)
        , SelfClockClusterTag_(selfClockClusterTag)
        , TimestampProvider_(std::move(timestampProvider))
        , ParticipantProviders_(std::move(participantProviders))
        , Authenticator_(std::move(authenticator))
        , Logger(TransactionSupervisorLogger().WithTag("CellId", SelfCellId_))
        , StrongOrderingManager_(Logger)
        , TransactionSupervisorService_(New<TTransactionSupervisorService>(this))
        , TransactionParticipantService_(New<TTransactionParticipantService>(this))
        , OrchidService_(CreateOrchidService())
    {
        YT_VERIFY(Config_);
        YT_VERIFY(ResponseKeeper_);
        YT_VERIFY(TransactionManager_);
        YT_VERIFY(TimestampProvider_);

        TCompositeAutomatonPart::RegisterMethod(
            BIND_NO_PROPAGATE(&TTransactionSupervisor::HydraCoordinatorCommitSimpleTransaction, Unretained(this)));
        TCompositeAutomatonPart::RegisterMethod(
            BIND_NO_PROPAGATE(&TTransactionSupervisor::HydraCoordinatorCommitDistributedTransactionPhaseOne, Unretained(this)));
        TCompositeAutomatonPart::RegisterMethod(
            BIND_NO_PROPAGATE(&TTransactionSupervisor::HydraCoordinatorCommitDistributedTransactionPhaseTwo, Unretained(this)));
        TCompositeAutomatonPart::RegisterMethod(
            BIND_NO_PROPAGATE(&TTransactionSupervisor::HydraCoordinatorAbortDistributedTransactionPhaseTwo, Unretained(this)));
        TCompositeAutomatonPart::RegisterMethod(
            BIND_NO_PROPAGATE(&TTransactionSupervisor::HydraCoordinatorAbortTransaction, Unretained(this)));
        TCompositeAutomatonPart::RegisterMethod(
            BIND_NO_PROPAGATE(&TTransactionSupervisor::HydraCoordinatorFinishDistributedTransaction, Unretained(this)));
        TCompositeAutomatonPart::RegisterMethod(
            BIND_NO_PROPAGATE(&TTransactionSupervisor::HydraCoordinatorDiscardTransactions, Unretained(this)));
        RegisterParticipantMethod<
            NProto::NTransactionParticipant::TReqPrepareTransaction,
            NProto::NTransactionParticipant::TRspPrepareTransaction>(
            BIND_NO_PROPAGATE(&TTransactionSupervisor::HydraParticipantPrepareTransaction, Unretained(this)));
        RegisterParticipantMethod<
            NProto::NTransactionParticipant::TReqRecordCommitTimestamp,
            NProto::NTransactionParticipant::TRspRecordCommitTimestamp>(
            BIND_NO_PROPAGATE(&TTransactionSupervisor::HydraParticipantRecordCommitTimestamp, Unretained(this)),
            /*aliases*/ {"NYT.NTransactionSupervisor.NProto.TReqParticipantMakeTransactionReadyToCommit"});
        RegisterParticipantMethod<
            NProto::NTransactionParticipant::TReqCommitTransaction,
            NProto::NTransactionParticipant::TRspCommitTransaction>(
            BIND_NO_PROPAGATE(&TTransactionSupervisor::HydraParticipantCommitTransaction, Unretained(this)));
        RegisterParticipantMethod<
            NProto::NTransactionParticipant::TReqAbortTransaction,
            NProto::NTransactionParticipant::TRspAbortTransaction>(
            BIND_NO_PROPAGATE(&TTransactionSupervisor::HydraParticipantAbortTransaction, Unretained(this)));

        RegisterLoader(
            "TransactionSupervisor.Keys",
            BIND_NO_PROPAGATE(&TTransactionSupervisor::LoadKeys, Unretained(this)));
        RegisterLoader(
            "TransactionSupervisor.Values",
            BIND_NO_PROPAGATE(&TTransactionSupervisor::LoadValues, Unretained(this)));

        RegisterSaver(
            ESyncSerializationPriority::Keys,
            "TransactionSupervisor.Keys",
            BIND_NO_PROPAGATE(&TTransactionSupervisor::SaveKeys, Unretained(this)));
        RegisterSaver(
            ESyncSerializationPriority::Values,
            "TransactionSupervisor.Values",
            BIND_NO_PROPAGATE(&TTransactionSupervisor::SaveValues, Unretained(this)));
    }

    std::vector<IServicePtr> GetRpcServices() override
    {
        return std::vector<IServicePtr>{
            TransactionSupervisorService_,
            TransactionParticipantService_
        };
    }

    TFuture<void> CommitTransaction(TTransactionId transactionId) override
    {
        return MessageToError(
            CoordinatorCommitTransaction(
                transactionId,
                /*participantCellIds*/ {},
                /*expectedPrepareSignatures*/ {},
                /*targetCommitApprovalCounts*/ {},
                /*prepareOnlyParticipantCellIds*/ {},
                /*cellIdsToSyncWithBeforePrepare*/ {},
                /*force2PC*/ false,
                /*generatePrepareTimestamp*/ true,
                /*inheritCommitTimestamp*/ false,
                /*coordinatorPrepareMode*/ ETransactionCoordinatorPrepareMode::Early,
                /*coordinatorCommitMode*/ ETransactionCoordinatorCommitMode::Eager,
                /*strongOrderingTags*/ {},
                /*maxAllowedCommitTimestamp*/ NullTimestamp,
                /*mutationId*/ NullMutationId,
                /*identity*/ GetCurrentAuthenticationIdentity()));
    }

    TFuture<void> AbortTransaction(
        TTransactionId transactionId,
        bool force) override
    {
        return MessageToError(
            CoordinatorAbortTransaction(
                transactionId,
                NullMutationId,
                force));
    }

    TFuture<void> ArmCoordinatorCommitBarrier() override
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        if (CommitBarrierDrain_) {
            THROW_ERROR_EXCEPTION("Commit barrier is already armed");
        }

        CommitBarrierDrain_ = NewPromise<void>();
        YT_TLOG_INFO("Coordinator commit barrier armed")
            .With("InFlightCommitCount", CommitBarrierInFlightIds_.size());

        if (CommitBarrierInFlightIds_.empty()) {
            CommitBarrierDrain_.Set();
        }
        return CommitBarrierDrain_.ToFuture();
    }

    void ReleaseCoordinatorCommitBarrier() override
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        if (!CommitBarrierDrain_) {
            YT_TLOG_INFO("Commit barrier is already released");
            return;
        }

        CommitBarrierDrain_.TrySet(TError("Commit barrier has been released"));
        CommitBarrierDrain_.Reset();

        for (auto transactionId : std::exchange(CommitBarrierDeferredIds_, {})) {
            CommitDistributedTransaction(TransientCommitMap_.Get(transactionId));
        }
    }

    void SetDecommission(bool decommission) override
    {
        YT_VERIFY(HasHydraContext());

        if (decommission == Decommissioned_) {
            return;
        }

        if (decommission) {
            YT_TLOG_INFO("Decommissioning transaction supervisor");
        } else {
            YT_TLOG_INFO("Transaction supervisor is no longer decommissioned");
        }

        Decommissioned_ = decommission;
    }

    bool IsDecommissioned() const override
    {
        return Decommissioned_ && PersistentCommitMap_.empty();
    }

    NYTree::IYPathServicePtr GetOrchidService() override
    {
        return OrchidService_;
    }

    void OnProfiling(TSensorBuffer* buffer) override
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        buffer->AddGauge("/transaction_supervisor/commit_barrier/in_flight_commit_count", CommitBarrierInFlightIds_.size());
        buffer->AddGauge("/transaction_supervisor/commit_barrier/deferred_commit_count", CommitBarrierDeferredIds_.size());

        StrongOrderingManager_.OnProfiling(buffer);
    }

    void SetArtificialParticipantCommitDelay(TDuration delay) override
    {
        auto oldDelay = ArtificialParticipantCommitDelay_.exchange(delay, std::memory_order::relaxed);
        YT_TLOG_DEBUG_IF(delay != oldDelay, "Artificial participant commit delay changed")
            .With("OldDelay", oldDelay)
            .With("NewDelay", delay);
    }

    TFuture<void> GetReadyToEnterReadOnlyMode() override
    {
        return StrongOrderingManager_.WaitUntilPreparedCommitsFinish();
    }

private:
    const TTransactionSupervisorConfigPtr Config_;
    const IHydraManagerPtr HydraManager_;
    const IResponseKeeperPtr ResponseKeeper_;
    const ITransactionManagerPtr TransactionManager_;
    const TCellId SelfCellId_;
    const TClusterTag SelfClockClusterTag_;
    const ITimestampProviderPtr TimestampProvider_;
    const std::vector<ITransactionParticipantProviderPtr> ParticipantProviders_;
    const IAuthenticatorPtr Authenticator_;

    const NLogging::TLogger Logger;

    // For testing purposes.
    std::atomic<TDuration> ArtificialParticipantCommitDelay_ = TDuration::Zero();

    DECLARE_THREAD_AFFINITY_SLOT(AutomatonThread);

    TStrongOrderingManager StrongOrderingManager_;

    TEntityMap<TCommit> TransientCommitMap_;
    TEntityMap<TCommit> PersistentCommitMap_;

    // Track admitted IDs until phase one fails or the persistent commit is removed.
    THashSet<TTransactionId> CommitBarrierInFlightIds_;

    TPromise<void> CommitBarrierDrain_;
    THashSet<TTransactionId> CommitBarrierDeferredIds_;

    THashMap<TTransactionId, TAbort> TransientAbortMap_;

    bool Decommissioned_ = false;

    class TWrappedParticipant
        : public TRefCounted
    {
    public:
        TWrappedParticipant(
            TCellId cellId,
            TTransactionSupervisorConfigPtr config,
            ITimestampProviderPtr coordinatorTimestampProvider,
            TClusterTag coordinatorClockClusterTag,
            const std::vector<ITransactionParticipantProviderPtr>& providers,
            const NLogging::TLogger& logger)
            : CellId_(cellId)
            , Config_(std::move(config))
            , CoordinatorTimestampProvider_(std::move(coordinatorTimestampProvider))
            , CoordinatorClockClusterTag_(coordinatorClockClusterTag)
            , Providers_(providers)
            , ProbationExecutor_(New<TPeriodicExecutor>(
                NRpc::TDispatcher::Get()->GetLightInvoker(),
                BIND(&TWrappedParticipant::OnProbation, MakeWeak(this)),
                Config_->ParticipantProbationPeriod))
            , Logger(logger.WithTag("ParticipantCellId", CellId_))
        {
            ProbationExecutor_->Start();
        }

        ~TWrappedParticipant()
        {
            // ProbationExecutor_ has weak reference to this instance,
            // so stop it to prevent callback being fired after this instance destruction.
            YT_UNUSED_FUTURE(ProbationExecutor_->Stop());
        }

        TCellId GetCellId() const
        {
            return CellId_;
        }

        ETransactionParticipantState GetState()
        {
            auto guard = Guard(SpinLock_);
            auto underlying = GetUnderlying();
            if (!underlying) {
                return ETransactionParticipantState::NotRegistered;
            }
            return underlying->GetState();
        }

        void Touch()
        {
            LastTouched_ = NProfiling::GetInstant();
        }

        bool IsExpired()
        {
            if (GetState() == ETransactionParticipantState::Unregistered) {
                return true;
            }

            if (LastTouched_ + ParticipantTtl < NProfiling::GetInstant()) {
                auto guard = Guard(SpinLock_);
                return PendingSenders_.empty();
            }
            return false;
        }

        bool IsUp()
        {
            auto guard = Guard(SpinLock_);
            return Up_;
        }

        ITimestampProviderPtr GetTimestampProviderOrThrow()
        {
            auto guard = Guard(SpinLock_);

            auto underlying = GetUnderlying();
            if (!underlying) {
                THROW_ERROR MakeUnavailableError();
            }

            return underlying->GetTimestampProvider();
        }

        TFuture<TCausalTime> PrepareTransaction(TCommit* commit)
        {
            // TODO(atalmenev): use binary search instead of linear scan for large participant sets.
            auto expectedPrepareSignature = FinalTransactionSignature;
            for (auto [participantCellId, expectedSignature] :
                Zip(commit->ParticipantCellIds(), commit->ExpectedPrepareSignatures().Participants))
            {
                if (CellId_ == participantCellId) {
                    expectedPrepareSignature = expectedSignature;
                    break;
                }
            }

            return EnqueueRequest(
                false,
                true,
                commit,
                [
                    this,
                    this_ = MakeStrong(this),
                    transactionId = commit->GetTransactionId(),
                    generatePrepareTimestamp = commit->GetGeneratePrepareTimestamp(),
                    inheritCommitTimestamp = commit->GetInheritCommitTimestamp(),
                    cellIdsToSyncWith = commit->CellIdsToSyncWithBeforePrepare(),
                    identity = commit->AuthenticationIdentity(),
                    strongOrderingTags = commit->GetStrongOrderingTagsForCell(CellId_),
                    expectedPrepareSignature,
                    targetCommitApprovalCount = GetOrDefault(commit->TargetCommitApprovalCounts(), CellId_, 0),
                    causalTime = commit->GetCausalTime()
                ]
                (const ITransactionParticipantPtr& participant) {
                    auto prepareTimestamp = GeneratePrepareTimestamp(
                        participant,
                        generatePrepareTimestamp,
                        inheritCommitTimestamp);

                    return participant->PrepareTransaction(
                        transactionId,
                        prepareTimestamp,
                        GetTimestampClusterTag(participant, inheritCommitTimestamp),
                        std::move(strongOrderingTags),
                        cellIdsToSyncWith,
                        identity,
                        expectedPrepareSignature,
                        targetCommitApprovalCount,
                        causalTime);
                });
        }

        TFuture<TCausalTime> RecordCommitTimestamp(TCommit* commit)
        {
            return EnqueueRequest(
                true,
                false,
                commit,
                [
                    this,
                    this_ = MakeStrong(this),
                    transactionId = commit->GetTransactionId(),
                    inheritCommitTimestamp = commit->GetInheritCommitTimestamp(),
                    commitTimestamps = commit->CommitTimestamps(),
                    identity = commit->AuthenticationIdentity(),
                    causalTime = commit->GetCausalTime()
                ]
                (const ITransactionParticipantPtr& participant) {
                    auto cellTag = CellTagFromId(participant->GetCellId());
                    auto commitTimestamp = commitTimestamps.GetTimestamp(cellTag);
                    return participant->RecordCommitTimestamp(
                        transactionId,
                        commitTimestamp,
                        GetTimestampClusterTag(participant, inheritCommitTimestamp),
                        identity,
                        causalTime);
                });
        }

        TFuture<TCausalTime> CommitTransaction(TCommit* commit)
        {
            return EnqueueRequest(
                true,
                false,
                commit,
                [
                    this,
                    this_ = MakeStrong(this),
                    transactionId = commit->GetTransactionId(),
                    inheritCommitTimestamp = commit->GetInheritCommitTimestamp(),
                    commitTimestamps = commit->CommitTimestamps(),
                    identity = commit->AuthenticationIdentity(),
                    stronglyOrdered = commit->IsStronglyOrderedForCell(CellId_),
                    causalTime = commit->GetCausalTime()
                ]
                (const ITransactionParticipantPtr& participant) {
                    auto cellTag = CellTagFromId(participant->GetCellId());
                    auto commitTimestamp = commitTimestamps.GetTimestamp(cellTag);

                    return participant->CommitTransaction(
                        transactionId,
                        commitTimestamp,
                        GetTimestampClusterTag(participant, inheritCommitTimestamp),
                        stronglyOrdered,
                        identity,
                        causalTime);
                });
        }

        TFuture<TCausalTime> AbortTransaction(TCommit* commit)
        {
            return EnqueueRequest(
                true,
                false,
                commit,
                [
                    transactionId = commit->GetTransactionId(),
                    identity = commit->AuthenticationIdentity(),
                    stronglyOrdered = commit->IsStronglyOrderedForCell(CellId_),
                    causalTime = commit->GetCausalTime()
                ]
                (const ITransactionParticipantPtr& participant) {
                    return participant->AbortTransaction(
                        transactionId,
                        stronglyOrdered,
                        identity,
                        causalTime);
                });
        }

        void SetUp()
        {
            auto guard = Guard(SpinLock_);

            if (Up_) {
                return;
            }

            decltype(PendingSenders_) senders;
            PendingSenders_.swap(senders);
            Up_ = true;

            guard.Release();

            YT_TLOG_DEBUG("Participant cell is up");

            for (const auto& sender : senders) {
                sender();
            }
        }

        void SetDown(const TError& error)
        {
            auto guard = Guard(SpinLock_);

            if (!Up_) {
                return;
            }

            Up_ = false;

            YT_TLOG_DEBUG("Participant cell is down")
                .With(error);
        }

        void BuildOrchidYson(IYsonConsumer* consumer)
        {
            BuildYsonFluently(consumer)
                .BeginMap()
                    .Item("state").Value(GetState())
                    .Item("up").Value(IsUp())
                .EndMap();
        }

    private:
        const TCellId CellId_;
        const TTransactionSupervisorConfigPtr Config_;
        const ITimestampProviderPtr CoordinatorTimestampProvider_;
        const TClusterTag CoordinatorClockClusterTag_;
        const std::vector<ITransactionParticipantProviderPtr> Providers_;
        const TPeriodicExecutorPtr ProbationExecutor_;
        const NLogging::TLogger Logger;

        YT_DECLARE_SPIN_LOCK(TSpinLock, SpinLock_);
        ITransactionParticipantPtr Underlying_;
        std::vector<TClosure> PendingSenders_;
        bool Up_ = true;

        TInstant LastTouched_;


        ITransactionParticipantPtr GetUnderlying()
        {
            if (!Underlying_) {
                Underlying_ = TryCreateUnderlying();
            }
            return Underlying_;
        }

        ITransactionParticipantPtr TryCreateUnderlying()
        {
            TTransactionParticipantOptions options{
                .RpcTimeout = Config_->RpcTimeout
            };

            for (const auto& provider : Providers_) {
                if (auto participant = provider->TryCreate(CellId_, options)) {
                    return participant;
                }
            }

            YT_TLOG_DEBUG("Could not find any matching transaction participant provider");

            return nullptr;
        }

        template <class F>
        TFuture<TCausalTime> EnqueueRequest(
            bool succeedOnUnregistered,
            bool mustSendImmediately,
            TCommit* commit,
            F func)
        {
            auto identity = commit->AuthenticationIdentity();

            return BIND(&TWrappedParticipant::DoEnqueueRequest<F>,
                MakeStrong(this),
                succeedOnUnregistered,
                mustSendImmediately,
                std::move(identity),
                std::move(func))
                .AsyncVia(NRpc::TDispatcher::Get()->GetHeavyInvoker())
                .Run();
        }

        template <class F>
        TFuture<TCausalTime> DoEnqueueRequest(
            bool succeedOnUnregistered,
            bool mustSendImmediately,
            NRpc::TAuthenticationIdentity identity,
            F func)
        {
            auto promise = NewPromise<TCausalTime>();

            auto guard = Guard(SpinLock_);

            auto underlying = GetUnderlying();

            if (!underlying) {
                return MakeFuture<TCausalTime>(MakeUnavailableError());
            }

            // Fast path.
            if (Up_ && underlying->GetState() == ETransactionParticipantState::Valid) {
                guard.Release();
                NRpc::TCurrentAuthenticationIdentityGuard identityGuard(&identity);
                return func(underlying);
            }

            // Slow path.
            auto sender = [=, this, this_ = MakeStrong(this), underlying = std::move(underlying), identity = std::move(identity)] {
                NRpc::TCurrentAuthenticationIdentityGuard identityGuard(&identity);
                switch (underlying->GetState()) {
                    case ETransactionParticipantState::Valid:
                        promise.SetFrom(func(underlying));
                        break;

                    case ETransactionParticipantState::Unregistered:
                        if (succeedOnUnregistered) {
                            YT_TLOG_DEBUG("Participant unregistered; assuming success");
                            promise.Set(TCausalTime(0));
                        } else {
                            promise.Set(MakeUnregisteredError());
                        }
                        break;

                    case ETransactionParticipantState::Invalidated:
                        promise.Set(MakeInvalidatedError());
                        break;

                    default:
                        YT_ABORT();
                }
            };

            if (Up_) {
                guard.Release();
                sender();
            } else {
                if (mustSendImmediately) {
                    guard.Release();
                    return MakeFuture<TCausalTime>(MakeDownError());
                }
                PendingSenders_.push_back(BIND(std::move(sender)));
            }

            return promise;
        }


        void OnProbation()
        {
            auto guard = Guard(SpinLock_);

            if (Up_) {
                return;
            }

            if (PendingSenders_.empty()) {
                guard.Release();
                CheckAvailability();
            } else {
                auto sender = std::move(PendingSenders_.back());
                PendingSenders_.pop_back();

                guard.Release();

                sender();
            }
        }

        void CheckAvailability()
        {
            auto guard = Guard(SpinLock_);

            auto underlying = GetUnderlying();
            if (!underlying) {
                return;
            }

            guard.Release();

            auto state = underlying->GetState();
            if (state != ETransactionParticipantState::Valid) {
                return;
            }

            YT_TLOG_DEBUG("Checking participant availability");
            underlying->CheckAvailability().Subscribe(
                BIND(&TWrappedParticipant::OnAvailabilityCheckResult, MakeWeak(this)));
        }

        void OnAvailabilityCheckResult(const TError& error)
        {
            if (!error.IsOK()) {
                YT_TLOG_DEBUG("Participant availability check failed")
                    .With(error);
                return;
            }

            SetUp();
        }


        TError MakeUnavailableError() const
        {
            return TError(
                NRpc::EErrorCode::Unavailable,
                "Participant cell %v is currently unavailable",
                CellId_);
        }

        TError MakeDownError() const
        {
            return TError(
                NRpc::EErrorCode::Unavailable,
                "Participant cell %v is currently down",
                CellId_);
        }

        TError MakeUnregisteredError() const
        {
            return TError(
                NHiveClient::EErrorCode::ParticipantUnregistered,
                "Participant cell %v is unregistered",
                CellId_);
        }

        TError MakeInvalidatedError() const
        {
            return TError(
                NRpc::EErrorCode::Unavailable,
                "Participant cell %v was invalidated",
                CellId_);
        }


        TTimestamp GeneratePrepareTimestamp(
            const ITransactionParticipantPtr& participant,
            bool generatePrepareTimestamp,
            bool inheritCommitTimestamp)
        {
            if (!generatePrepareTimestamp) {
                return NullTimestamp;
            }
            const auto& timestampProvider = inheritCommitTimestamp
                ? CoordinatorTimestampProvider_
                : participant->GetTimestampProvider();
            return timestampProvider->GetLatestTimestamp();
        }

        TClusterTag GetTimestampClusterTag(
            const ITransactionParticipantPtr& participant,
            bool inheritCommitTimestamp) const
        {
            if (inheritCommitTimestamp) {
                return CoordinatorClockClusterTag_;
            } else {
                return participant->GetClockClusterTag();
            }
        }
    };

    using TWrappedParticipantPtr = TIntrusivePtr<TWrappedParticipant>;

    THashMap<TCellId, TWrappedParticipantPtr> ParticipantMap_;
    TPeriodicExecutorPtr ParticipantCleanupExecutor_;

    class TOwnedServiceBase
        : public THydraServiceBase
    {
    protected:
        explicit TOwnedServiceBase(
            TTransactionSupervisorPtr owner,
            const TServiceDescriptor& descriptor)
            : THydraServiceBase(
                owner->HydraManager_,
                owner->HydraManager_->CreateGuardedAutomatonInvoker(owner->AutomatonInvoker_),
                descriptor,
                TransactionSupervisorLogger(),
                CreateHydraManagerUpstreamSynchronizer(owner->HydraManager_),
                TServiceOptions{
                    .RealmId = owner->SelfCellId_,
                    .Authenticator = owner->Authenticator_,
                })
            , Owner_(owner)
        { }

        TTransactionSupervisorPtr GetOwnerOrThrow()
        {
            auto owner = Owner_.Lock();
            if (!owner) {
                THROW_ERROR_EXCEPTION(NRpc::EErrorCode::Unavailable, "Service is shutting down");
            }
            return owner;
        }

    private:
        const TWeakPtr<TTransactionSupervisor> Owner_;
    };

    class TTransactionSupervisorService
        : public TOwnedServiceBase
    {
    public:
        explicit TTransactionSupervisorService(TTransactionSupervisorPtr owner)
            : TOwnedServiceBase(
                owner,
                TTransactionSupervisorServiceProxy::GetDescriptor())
        {
            TServiceBase::RegisterMethod(RPC_SERVICE_METHOD_DESC(CommitTransaction)
                .SetHeavy(true));
            TServiceBase::RegisterMethod(RPC_SERVICE_METHOD_DESC(AbortTransaction)
                .SetHeavy(true));
            TServiceBase::RegisterMethod(RPC_SERVICE_METHOD_DESC(PingTransaction)
                .SetInvoker(GetSyncInvoker()));
            TServiceBase::RegisterMethod(RPC_SERVICE_METHOD_DESC(PingTransactions)
                .SetInvoker(GetSyncInvoker()));
            TServiceBase::RegisterMethod(RPC_SERVICE_METHOD_DESC(GetDownedParticipants)
                .SetHeavy(true));
            TServiceBase::RegisterMethod(RPC_SERVICE_METHOD_DESC(DiscardTransactions)
                .SetHeavy(true));
        }

    private:
        DECLARE_RPC_SERVICE_METHOD(NProto::NTransactionSupervisor, CommitTransaction)
        {
            ValidatePeer(EPeerKind::Leader);

            auto transactionId = FromProto<TTransactionId>(request->transaction_id());
            auto participantCellIds = FromProto<std::vector<TCellId>>(request->participant_cell_ids());
            auto prepareOnlyParticipantCellIds = FromProto<std::vector<TCellId>>(request->prepare_only_participant_cell_ids());
            auto cellIdsToSyncWithBeforePrepare = FromProto<std::vector<TCellId>>(request->cell_ids_to_sync_with_before_prepare());
            auto force2PC = request->force_2pc();
            auto generatePrepareTimestamp = request->generate_prepare_timestamp();
            auto inheritCommitTimestamp = request->inherit_commit_timestamp();
            auto coordinatorCommitMode = FromProto<ETransactionCoordinatorCommitMode>(request->coordinator_commit_mode());
            auto coordinatorPrepareMode = FromProto<ETransactionCoordinatorPrepareMode>(request->coordinator_prepare_mode());
            auto clockClusterTag = request->has_clock_cluster_tag()
                ? FromProto<TCellTag>(request->clock_cluster_tag())
                : InvalidCellTag;
            auto maxAllowedCommitTimestamp = FromProto<NTransactionClient::TTimestamp>(request->max_allowed_commit_timestamp());

            // COMPAT(h0pless): Remove this flag after 26.1.
            auto stronglyOrdered = request->strongly_ordered();

            TCellIdToStrongOrderingTagList strongOrderingTags;
            for (const auto& entry : request->strong_ordering_tags_map()) {
                auto cellId = FromProto<TCellId>(entry.cell_id());
                if (!strongOrderingTags.emplace(cellId, FromProto<std::vector<std::string>>(entry.strong_ordering_tags())).second) {
                    THROW_ERROR_EXCEPTION("Duplicate cell %v in strong ordering tags map",
                        cellId);
                }
            }

            auto expectedPrepareSignatures = BuildExpectedPrepareSignaturesFromRequest(*request, participantCellIds.size());
            YT_TLOG_ALERT_AND_THROW_UNLESS(
                expectedPrepareSignatures.Participants.size() == participantCellIds.size(),
                "Participant expected prepare signature count mismatch")
                .With("ParticipantCount", participantCellIds.size())
                .With("SignatureCount", expectedPrepareSignatures.Participants.size());

            TTransactionCommitApprovalCounts targetCommitApprovalCounts;
            targetCommitApprovalCounts.reserve(request->commit_approval_infos_size());
            for (const auto& info : request->commit_approval_infos()) {
                targetCommitApprovalCounts.emplace(
                    FromProto<TCellId>(info.cell_id()),
                    info.target_commit_approval_count());
            }

            if (!GetPrerequisiteTransactionIds(context->GetRequestHeader()).empty()) {
                THROW_ERROR_EXCEPTION("Prerequisite transactions are not supported for transaction commit");
            }

            if (coordinatorPrepareMode == ETransactionCoordinatorPrepareMode::Late &&
                coordinatorCommitMode == ETransactionCoordinatorCommitMode::Lazy)
            {
                THROW_ERROR_EXCEPTION("Coordinator prepare and commit modes are incompatible")
                    .With("coordinator_prepare_mode", coordinatorPrepareMode)
                    .With("coordinator_commit_mode", coordinatorCommitMode);
            }

            auto owner = GetOwnerOrThrow();

            if (clockClusterTag != InvalidCellTag &&
                owner->SelfClockClusterTag_ != InvalidCellTag &&
                clockClusterTag != owner->SelfClockClusterTag_)
            {
                THROW_ERROR_EXCEPTION("Transaction origin clock source differs from coordinator clock source")
                    .With("transaction_id", transactionId)
                    .With("client_clock_cluster_tag", clockClusterTag)
                    .With("coordinator_clock_cluster_tag", owner->SelfClockClusterTag_);
            }

            context->AnnotateRequest()
                .With("TransactionId", transactionId)
                .With("ParticipantCellIds", participantCellIds)
                .With("PrepareOnlyParticipantCellIds", prepareOnlyParticipantCellIds)
                .With("CellIdsToSyncWithBeforePrepare", cellIdsToSyncWithBeforePrepare)
                .With("Force2PC", force2PC)
                .With("GeneratePrepareTimestamp", generatePrepareTimestamp)
                .With("InheritCommitTimestamp", inheritCommitTimestamp)
                .With("ClockClusterTag", clockClusterTag)
                .With("CoordinatorPrepareMode", coordinatorPrepareMode)
                .With("CoordinatorCommitMode", coordinatorCommitMode)
                .With("StronglyOrdered", stronglyOrdered)
                .With("MaxAllowedCommitTimestamp", maxAllowedCommitTimestamp)
                .With("StrongOrderingTags", MakeShrunkFormattableView(strongOrderingTags, TDefaultFormatter(), /*limit*/ 100))
                .With("CoordinatorExpectedPrepareSignature", expectedPrepareSignatures.Coordinator)
                .With("ParticipantExpectedPrepareSignatures", expectedPrepareSignatures.Participants)
                .With("TargetCommitApprovalCounts", targetCommitApprovalCounts);

            // COMPAT(h0pless): Remove this after CTxS will be used by clients to manipulate Cypress transactions.
            if (owner->TransactionManager_->CommitTransaction(context)) {
                return;
            }

            // NB: Custom abort handler takes care of response keeper itself.
            if (owner->ResponseKeeper_->TryReplyFrom(context, /*subscribeToResponse*/ false)) {
                return;
            }

            // NB: CellIdsToSyncWithBeforePrepare is only respected by participants, not the coordinator.
            auto readyEvent = owner->TransactionManager_->GetReadyToPrepareTransactionCommit(
                /*prerequisiteTransactionIds*/ {},
                /*cellIdsToSyncWith*/ {});

            // COMPAT(h0pless): remove after 26.1. Here I am using the fact that all components that
            // order strongly ordered transactions are updated at the same time or before the master is.
            if (stronglyOrdered) {
                YT_TLOG_ALERT_IF(strongOrderingTags.empty(), "Transaction strong ordering mismatch detected")
                    .With("TransactionId", transactionId)
                    .With("StronglyOrdered", stronglyOrdered)
                    .With("StrongOrderingTags", strongOrderingTags);
            }

            TFuture<TSharedRefArray> asyncResponseMessage;
            if (readyEvent.IsSet() && readyEvent.GetOrCrash().IsOK()) {
                // Most likely path.
                asyncResponseMessage = owner->CoordinatorCommitTransaction(
                    transactionId,
                    participantCellIds,
                    std::move(expectedPrepareSignatures),
                    std::move(targetCommitApprovalCounts),
                    prepareOnlyParticipantCellIds,
                    cellIdsToSyncWithBeforePrepare,
                    force2PC,
                    generatePrepareTimestamp,
                    inheritCommitTimestamp,
                    coordinatorPrepareMode,
                    coordinatorCommitMode,
                    std::move(strongOrderingTags),
                    maxAllowedCommitTimestamp,
                    context->GetMutationId(),
                    GetCurrentAuthenticationIdentity());
            } else {
                auto mutationId = context->GetMutationId();
                auto identity = GetCurrentAuthenticationIdentity();
                asyncResponseMessage = readyEvent.Apply(BIND(
                    [
                        =,
                        owner = std::move(owner),
                        strongOrderingTags = std::move(strongOrderingTags),
                        expectedPrepareSignatures = std::move(expectedPrepareSignatures),
                        targetCommitApprovalCounts = std::move(targetCommitApprovalCounts)
                    ] () mutable {
                        return owner->CoordinatorCommitTransaction(
                            transactionId,
                            participantCellIds,
                            std::move(expectedPrepareSignatures),
                            std::move(targetCommitApprovalCounts),
                            prepareOnlyParticipantCellIds,
                            cellIdsToSyncWithBeforePrepare,
                            force2PC,
                            generatePrepareTimestamp,
                            inheritCommitTimestamp,
                            coordinatorPrepareMode,
                            coordinatorCommitMode,
                            std::move(strongOrderingTags),
                            maxAllowedCommitTimestamp,
                            mutationId,
                            identity);
                    }).AsyncVia(GetCurrentInvoker()));
            }

            context->ReplyFrom(asyncResponseMessage);
        }

        DECLARE_RPC_SERVICE_METHOD(NProto::NTransactionSupervisor, AbortTransaction)
        {
            ValidatePeer(EPeerKind::Leader);

            auto transactionId = FromProto<TTransactionId>(request->transaction_id());
            bool force = request->force();

            context->AnnotateRequest()
                .With("TransactionId", transactionId)
                .With("Force", force);

            auto owner = GetOwnerOrThrow();

            // COMPAT(h0pless): Remove this after CTxS will be used by clients to manipulate Cypress transactions.
            if (owner->TransactionManager_->AbortTransaction(context)) {
                return;
            }

            // NB: Custom abort handler takes care of response keeper itself.
            if (owner->ResponseKeeper_->TryReplyFrom(context, /*subscribeToResponse*/ false)) {
                return;
            }

            auto asyncResponseMessage = owner->CoordinatorAbortTransaction(
                transactionId,
                context->GetMutationId(),
                force);
            context->ReplyFrom(asyncResponseMessage);
        }

        DECLARE_RPC_SERVICE_METHOD(NProto::NTransactionSupervisor, PingTransaction)
        {
            auto transactionId = FromProto<TTransactionId>(request->transaction_id());
            bool pingAncestors = request->ping_ancestors();

            context->AnnotateRequest()
                .With("TransactionId", transactionId)
                .With("PingAncestors", pingAncestors);

            auto owner = GetOwnerOrThrow();
            context->ReplyFrom(owner->TransactionManager_->PingTransaction(transactionId, pingAncestors, /*pingerAddress*/ std::nullopt));
        }

        DECLARE_RPC_SERVICE_METHOD(NProto::NTransactionSupervisor, PingTransactions)
        {
            context->AnnotateRequest()
                .With("TransactionCount", request->subrequests_size());

            auto owner = GetOwnerOrThrow();

            std::vector<TFuture<void>> resultFutures;
            resultFutures.reserve(request->subrequests_size());
            for (const auto& subrequest : request->subrequests()) {
                auto transactionId = FromProto<TTransactionId>(subrequest.transaction_id());
                bool pingAncestors = subrequest.ping_ancestors();
                resultFutures.push_back(owner->TransactionManager_->PingTransaction(transactionId, pingAncestors, /*pingerAddress*/ std::nullopt));
            }

            auto handlePingResults = [=, this, this_ = MakeStrong(this)] (const std::vector<TErrorOr<void>>& results) {
                response->mutable_subresponses()->Reserve(results.size());
                for (int i = 0; i < std::ssize(results); ++i) {
                    const auto& result = results[i];
                    auto* subresponse = response->add_subresponses();
                    if (!result.IsOK()) {
                        auto transactionId = FromProto<TTransactionId>(request->subrequests(i).transaction_id());
                        YT_TLOG_DEBUG("Failed to ping transaction")
                            .With("TransactionId", transactionId)
                            .With(result);
                        ToProto(subresponse->mutable_error(), TError(result));
                    }
                }
            };

            context->ReplyFrom(AllSet(std::move(resultFutures)).Apply(BIND(handlePingResults)));
        }

        DECLARE_RPC_SERVICE_METHOD(NProto::NTransactionSupervisor, GetDownedParticipants)
        {
            auto cellIds = FromProto<std::vector<TCellId>>(request->cell_ids());

            context->AnnotateRequest()
                .With("CellCount", cellIds.size());

            auto owner = GetOwnerOrThrow();
            auto downedCellIds = owner->GetDownedParticipants(cellIds);

            auto* responseCellIds = context->Response().mutable_cell_ids();
            ToProto(responseCellIds, downedCellIds);

            context->AnnotateResponse()
                .With("DownedCellCount", downedCellIds.size());

            context->Reply();
        }

        //! Dangerous method. Do not use unless you 100% know what you are doing.
        //! This method is created to discard stuck transactions, that are never ever going to finish.
        //! Prerequisite to using this method is finding such stuck transactions.
        DECLARE_RPC_SERVICE_METHOD(NProto::NTransactionSupervisor, DiscardTransactions)
        {
            ValidatePeer(EPeerKind::Leader);

            context->AnnotateRequest()
                .With("TransactionCount", request->transaction_ids_size())
                .With("DiscardLazyTransactions", request->discard_lazy_transactions());

            auto owner = GetOwnerOrThrow();
            auto mutation = CreateMutation(
                owner->HydraManager_,
                context,
                &TTransactionSupervisor::HydraCoordinatorDiscardTransactions,
                owner.Get());
            mutation->SetCurrentTraceContext();
            YT_UNUSED_FUTURE(mutation->CommitAndReply(context));
        }
    };

    const TIntrusivePtr<TTransactionSupervisorService> TransactionSupervisorService_;

    class TTransactionParticipantService
        : public TOwnedServiceBase
    {
    public:
        explicit TTransactionParticipantService(TTransactionSupervisorPtr owner)
            : TOwnedServiceBase(
                owner,
                TTransactionParticipantServiceProxy::GetDescriptor())
        {
            TServiceBase::RegisterMethod(RPC_SERVICE_METHOD_DESC(PrepareTransaction)
                .SetHeavy(true));
            TServiceBase::RegisterMethod(RPC_SERVICE_METHOD_DESC(RecordCommitTimestamp)
                .SetHeavy(true));
            TServiceBase::RegisterMethod(RPC_SERVICE_METHOD_DESC(CommitTransaction)
                .SetHeavy(true));
            TServiceBase::RegisterMethod(RPC_SERVICE_METHOD_DESC(AbortTransaction)
                .SetHeavy(true));

            // COMPAT(h0pless): Deprecated. Can be removed after 26.2.
            TServiceBase::RegisterMethod(RPC_SERVICE_METHOD_DESC(MakeTransactionReadyToCommit)
                .SetHeavy(true));
        }

    private:
        DECLARE_RPC_SERVICE_METHOD(NProto::NTransactionParticipant, PrepareTransaction)
        {
            ValidatePeer(EPeerKind::Leader);

            auto transactionId = FromProto<TTransactionId>(request->transaction_id());
            auto prepareTimestamp = FromProto<NTransactionClient::TTimestamp>(request->prepare_timestamp());
            auto prepareTimestampClusterTag = request->prepare_timestamp_cluster_tag();
            auto cellIdsToSyncWith = FromProto<std::vector<TCellId>>(request->cell_ids_to_sync_with());
            auto strongOrderingTags = FromProto<std::vector<std::string>>(request->strong_ordering_tags());
            auto expectedPrepareSignature = request->has_expected_prepare_signature()
                ? FromProto<TTransactionSignature>(request->expected_prepare_signature())
                : FinalTransactionSignature;
            auto targetCommitApprovalCount = request->target_commit_approval_count();

            context->AnnotateRequest()
                .With("TransactionId", transactionId)
                .WithFormat("PrepareTimestamp", "%v@%v", prepareTimestamp, prepareTimestampClusterTag)
                .With("CellIdsToSyncWith", cellIdsToSyncWith)
                .With("StrongOrderingTags", MakeShrunkFormattableView(strongOrderingTags, TDefaultFormatter(), /*limit*/ 100))
                .With("ExpectedPrepareSignature", expectedPrepareSignature)
                .With("target_commit_approval_count", targetCommitApprovalCount);

            auto owner = GetOwnerOrThrow();
            if (owner->HydraManager_->IsEnteringReadOnlyMode() && !strongOrderingTags.empty()) {
                THROW_ERROR_EXCEPTION(
                    NRpc::EErrorCode::Unavailable,
                    "Cannot prepare a strongly ordered transaction %v while entering read-only mode",
                    transactionId);
            }

            NTransactionSupervisor::NProto::TReqParticipantPrepareTransaction hydraRequest;
            ToProto(hydraRequest.mutable_transaction_id(), transactionId);
            hydraRequest.set_prepare_timestamp(ToProto(prepareTimestamp));
            hydraRequest.set_prepare_timestamp_cluster_tag(prepareTimestampClusterTag);
            ToProto(hydraRequest.mutable_strong_ordering_tags(), strongOrderingTags);
            hydraRequest.set_expected_prepare_signature(expectedPrepareSignature);
            hydraRequest.set_target_commit_approval_count(targetCommitApprovalCount);
            NRpc::WriteAuthenticationIdentityToProto(&hydraRequest, NRpc::GetCurrentAuthenticationIdentity());

            auto readyEvent = owner->TransactionManager_->GetReadyToPrepareTransactionCommit(
                {} /*prerequisiteTransactionIds*/,
                cellIdsToSyncWith);

            auto mutation = CreateMutation(owner->HydraManager_, hydraRequest);
            mutation->SetCurrentTraceContext();
            mutation->SetCausalDependency(TCausalTime(request->causal_time()));

            auto callback = [mutation = std::move(mutation), context] {
                YT_UNUSED_FUTURE(mutation->CommitAndReply(context));
            };

            if (readyEvent.IsSet() && readyEvent.GetOrCrash().IsOK()) {
                callback();
            } else {
                readyEvent.Subscribe(BIND([callback = BIND(std::move(callback)), context, invoker = owner->EpochAutomatonInvoker_] (const TError& error) {
                    if (error.IsOK()) {
                        invoker->Invoke(std::move(callback));
                    } else {
                        context->Reply(error);
                    }
                }));
            }
        }

        DECLARE_RPC_SERVICE_METHOD(NProto::NTransactionParticipant, RecordCommitTimestamp)
        {
            RecordCommitTimestampImpl(request, context);
        }

        DECLARE_RPC_SERVICE_METHOD(NProto::NTransactionParticipant, MakeTransactionReadyToCommit)
        {
            RecordCommitTimestampImpl(request, context);
        }

        void RecordCommitTimestampImpl(
            auto* request,
            const auto& context)
        {
            ValidatePeer(EPeerKind::Leader);

            auto transactionId = FromProto<TTransactionId>(request->transaction_id());
            auto commitTimestamp = FromProto<NTransactionClient::TTimestamp>(request->commit_timestamp());
            auto commitTimestampClusterTag = request->commit_timestamp_cluster_tag();

            context->AnnotateRequest()
                .With("TransactionId", transactionId)
                .WithFormat("CommitTimestamp", "%v@%v", commitTimestamp, commitTimestampClusterTag);

            NTransactionSupervisor::NProto::TReqParticipantRecordCommitTimestamp hydraRequest;
            ToProto(hydraRequest.mutable_transaction_id(), transactionId);
            hydraRequest.set_commit_timestamp(ToProto(commitTimestamp));
            hydraRequest.set_commit_timestamp_cluster_tag(commitTimestampClusterTag);
            NRpc::WriteAuthenticationIdentityToProto(&hydraRequest, NRpc::GetCurrentAuthenticationIdentity());

            auto owner = GetOwnerOrThrow();
            auto mutation = CreateMutation(owner->HydraManager_, hydraRequest);
            mutation->SetCurrentTraceContext();
            mutation->SetCausalDependency(TCausalTime(request->causal_time()));
            YT_UNUSED_FUTURE(mutation->CommitAndReply(context));
        }

        DECLARE_RPC_SERVICE_METHOD(NProto::NTransactionParticipant, CommitTransaction)
        {
            ValidatePeer(EPeerKind::Leader);

            auto transactionId = FromProto<TTransactionId>(request->transaction_id());
            auto commitTimestamp = FromProto<NTransactionClient::TTimestamp>(request->commit_timestamp());
            auto commitTimestampClusterTag = request->commit_timestamp_cluster_tag();

            // Safe to remove after 26.3.
            auto stronglyOrdered = request->strongly_ordered();

            context->AnnotateRequest()
                .With("TransactionId", transactionId)
                .WithFormat("CommitTimestamp", "%v@%v", commitTimestamp, commitTimestampClusterTag)
                .With("StronglyOrdered", stronglyOrdered);

            NTransactionSupervisor::NProto::TReqParticipantCommitTransaction hydraRequest;
            ToProto(hydraRequest.mutable_transaction_id(), transactionId);
            hydraRequest.set_commit_timestamp(ToProto(commitTimestamp));
            hydraRequest.set_commit_timestamp_cluster_tag(commitTimestampClusterTag);
            hydraRequest.set_strongly_ordered(stronglyOrdered);
            NRpc::WriteAuthenticationIdentityToProto(&hydraRequest, NRpc::GetCurrentAuthenticationIdentity());

            auto owner = GetOwnerOrThrow();

            auto commitDelay = owner->ArtificialParticipantCommitDelay_.load(std::memory_order::relaxed);
            if (commitDelay != TDuration::Zero()) {
                YT_TLOG_DEBUG("Waiting for artificial delay before transaction commit on participant")
                    .With("TransactionId", transactionId)
                    .With("Delay", commitDelay);
                TDelayedExecutor::WaitForDuration(commitDelay);
            }

            auto mutation = CreateMutation(owner->HydraManager_, hydraRequest);
            mutation->SetCurrentTraceContext();
            mutation->SetCausalDependency(TCausalTime(request->causal_time()));
            YT_UNUSED_FUTURE(mutation->CommitAndReply(context));
        }

        DECLARE_RPC_SERVICE_METHOD(NProto::NTransactionParticipant, AbortTransaction)
        {
            ValidatePeer(EPeerKind::Leader);

            auto transactionId = FromProto<TTransactionId>(request->transaction_id());

            // Safe to remove after 26.3.
            auto stronglyOrdered = request->strongly_ordered();

            context->AnnotateRequest()
                .With("TransactionId", transactionId)
                .With("StronglyOrdered", stronglyOrdered);

            NTransactionSupervisor::NProto::TReqParticipantAbortTransaction hydraRequest;
            ToProto(hydraRequest.mutable_transaction_id(), transactionId);
            hydraRequest.set_strongly_ordered(stronglyOrdered);
            NRpc::WriteAuthenticationIdentityToProto(&hydraRequest, NRpc::GetCurrentAuthenticationIdentity());

            auto owner = GetOwnerOrThrow();
            auto mutation = CreateMutation(owner->HydraManager_, hydraRequest);
            mutation->SetCurrentTraceContext();
            mutation->SetCausalDependency(TCausalTime(request->causal_time()));
            YT_UNUSED_FUTURE(mutation->CommitAndReply(context));
        }
    };

    const TIntrusivePtr<TTransactionParticipantService> TransactionParticipantService_;

    class TCommitOrchidService
        : public TVirtualMapBase
    {
    public:
        using TCommitMapField = TEntityMap<TCommit> TTransactionSupervisor::*;

        TCommitOrchidService(
            TWeakPtr<TTransactionSupervisor> owner,
            TCommitMapField commitMapField)
            : Owner_(std::move(owner))
            , CommitMapField_(commitMapField)
        { }

        std::vector<std::string> GetKeys(i64 limit) const override
        {
            std::vector<std::string> keys;

            if (auto owner = Owner_.Lock()) {
                const auto& commitMap = (owner.Get())->*CommitMapField_;
                keys.reserve(std::min(limit, std::ssize(commitMap)));
                for (const auto& [id, commit] : commitMap) {
                    if (std::ssize(keys) >= limit) {
                        break;
                    }
                    keys.push_back(ToString(id));
                }
            }

            return keys;
        }

        i64 GetSize() const override
        {
            if (auto owner = Owner_.Lock()) {
                const auto& commitMap = (owner.Get())->*CommitMapField_;
                return commitMap.size();
            }
            return 0;
        }

        IYPathServicePtr FindItemService(const std::string& key) const override
        {
            auto owner = Owner_.Lock();
            if (!owner) {
                return nullptr;
            }

            const auto& commitMap = (owner.Get())->*CommitMapField_;
            const auto* commit = commitMap.Find(TTransactionId::FromString(key));
            if (!commit) {
                return nullptr;
            }

            return ConvertToNode(BIND(&TCommit::BuildOrchidYson, commit));
        }

    private:
        const TWeakPtr<TTransactionSupervisor> Owner_;
        const TCommitMapField CommitMapField_;
    };

    class TParticipantOrchidService
        : public TVirtualMapBase
    {
    public:
        explicit TParticipantOrchidService(TWeakPtr<TTransactionSupervisor> owner)
            : Owner_(std::move(owner))
        { }

        std::vector<std::string> GetKeys(i64 limit) const override
        {
            std::vector<std::string> keys;

            if (auto owner = Owner_.Lock()) {
                keys.reserve(std::min(limit, std::ssize(owner->ParticipantMap_)));
                for (const auto& [id, participant] : owner->ParticipantMap_) {
                    if (std::ssize(keys) >= limit) {
                        break;
                    }
                    keys.push_back(ToString(id));
                }
            }

            return keys;
        }

        i64 GetSize() const override
        {
            if (auto owner = Owner_.Lock()) {
                return owner->ParticipantMap_.size();
            }
            return 0;
        }

        IYPathServicePtr FindItemService(const std::string& key) const override
        {
            auto owner = Owner_.Lock();
            if (!owner) {
                return nullptr;
            }

            const auto& map = owner->ParticipantMap_;

            auto it = map.find(TCellId::FromString(key));
            if (it != map.end()) {
                return ConvertToNode(BIND(&TWrappedParticipant::BuildOrchidYson, it->second));
            }

            return nullptr;
        }

    private:
        const TWeakPtr<TTransactionSupervisor> Owner_;
    };

    const IYPathServicePtr OrchidService_;

    IYPathServicePtr CreateOrchidService()
    {
        auto invoker = HydraManager_->CreateGuardedAutomatonInvoker(AutomatonInvoker_);
        return CreateCompositeMapService()
            ->AddChild("transient_commits", New<TCommitOrchidService>(
                MakeWeak(this),
                &TTransactionSupervisor::TransientCommitMap_))
            ->AddChild("persistent_commits", New<TCommitOrchidService>(
                MakeWeak(this),
                &TTransactionSupervisor::PersistentCommitMap_))
            ->AddChild("participants", New<TParticipantOrchidService>(
                MakeWeak(this)))
            ->Via(invoker);
    }

    void CommitStronglyOrderedTransactions(const std::vector<TCommitInfo>& transactionsToCommit)
    {
        for (const auto& commitInfo : transactionsToCommit) {
            if (commitInfo.IsCoordinator) {
                DoCommitStronglyOrderedTransactionAtCoordinator(commitInfo.TransactionId);
            } else {
                // TODO(aleksandra-zh): if this throws, the error might be weird. We are currently inside a mutation that
                // is committing transaction A, but inside we might decide that it is time to commit transaction B.
                // If committing transaction B throws, it might result in a weird error.
                InvokeAndWrapHydraException(
                    &TTransactionSupervisor::DoCommitTransactionAtParticipantOrThrow,
                    this,
                    commitInfo.TransactionId,
                    commitInfo.CommitTimestamp,
                    commitInfo.CommitTimestampClusterTag,
                    /*stronglyOrdered*/ true);
            }
        }
    }

    // Coordinator implementation.

    TFuture<TSharedRefArray> CoordinatorCommitTransaction(
        TTransactionId transactionId,
        std::vector<TCellId> participantCellIds,
        TExpectedTransactionSignatureInfo expectedPrepareSignatures,
        TTransactionCommitApprovalCounts targetCommitApprovalCounts,
        std::vector<TCellId> prepareOnlyParticipantCellIds,
        std::vector<TCellId> cellIdsToSyncWithBeforePrepare,
        bool force2PC,
        bool generatePrepareTimestamp,
        bool inheritCommitTimestamp,
        ETransactionCoordinatorPrepareMode coordinatorPrepareMode,
        ETransactionCoordinatorCommitMode coordinatorCommitMode,
        TCellIdToStrongOrderingTagList strongOrderingTags,
        TTimestamp maxAllowedCommitTimestamp,
        TMutationId mutationId,
        const TAuthenticationIdentity& identity)
    {
        YT_VERIFY(!HasMutationContext());

        auto* commit = FindCommit(transactionId);
        if (commit) {
            // NB: Even Response Keeper cannot protect us from this.
            return commit->GetAsyncResponseMessage();
        }
        // TODO(danilalexeev): Remove this guard after YT-30900.
        if (CommitBarrierInFlightIds_.contains(transactionId)) {
            // If we get here, an abort has removed the transient commit while phase one
            // is still pending. Recreating it would allow the pending mutation to pick
            // up the new commit by transaction ID, bypassing admission control.
            auto error = TError(
                NTransactionClient::EErrorCode::InvalidTransactionState,
                "Transaction %v was aborted",
                transactionId);
            return MakeFuture(CreateErrorResponseMessage(error));
        }

        bool distributed = force2PC || !participantCellIds.empty();
        commit = CreateTransientCommit(
            transactionId,
            mutationId,
            std::move(expectedPrepareSignatures),
            std::move(targetCommitApprovalCounts),
            std::move(participantCellIds),
            std::move(prepareOnlyParticipantCellIds),
            std::move(cellIdsToSyncWithBeforePrepare),
            distributed,
            generatePrepareTimestamp,
            inheritCommitTimestamp,
            coordinatorPrepareMode,
            coordinatorCommitMode,
            std::move(strongOrderingTags),
            maxAllowedCommitTimestamp,
            identity);

        // Commit instance may die below.
        auto asyncResponseMessage = commit->GetAsyncResponseMessage();

        if (commit->GetDistributed()) {
            CommitDistributedTransaction(commit);
        } else {
            CommitSimpleTransaction(commit);
        }

        return asyncResponseMessage;
    }

    void CommitSimpleTransaction(TCommit* commit)
    {
        YT_VERIFY(!commit->GetPersistent());

        // Make a copy, commit may die.
        auto identity = commit->AuthenticationIdentity();
        NRpc::TCurrentAuthenticationIdentityGuard identityGuard(&identity);

        auto transactionId = commit->GetTransactionId();

        try {
            // Any exception thrown here is replied to the client.
            auto prepareTimestamp = TimestampProvider_->GetLatestTimestamp();

            TTransactionPrepareOptions options{
                .Persistent = false,
                .LatePrepare = true, // Technically true.
                .PrepareTimestamp = prepareTimestamp,
                .PrepareTimestampClusterTag = SelfClockClusterTag_,
                .ExpectedPrepareSignature = commit->ExpectedPrepareSignatures().Coordinator,
                .TargetCommitApprovalCount = GetOrDefault(commit->TargetCommitApprovalCounts(), SelfCellId_, 0),
            };
            TransactionManager_->PrepareTransactionCommit(
                transactionId,
                options);
        } catch (const std::exception& ex) {
            YT_TLOG_DEBUG("Error preparing simple transaction commit")
                .With("TransactionId", transactionId)
                .With("AuthenticationIdentity", NRpc::GetCurrentAuthenticationIdentity())
                .With(ex);
            SetCommitFailed(commit, ex);
            RemoveTransientCommit(commit);
            // Best effort, fire-and-forget.
            YT_UNUSED_FUTURE(AbortTransaction(transactionId, true));
            return;
        }

        GenerateCommitTimestamps(commit);
    }

    void CommitDistributedTransaction(TCommit* commit)
    {
        YT_VERIFY(!commit->GetPersistent());

        auto transactionId = commit->GetTransactionId();
        bool participatesInBarrier = TransactionManager_->ParticipatesInCoordinatorCommitBarrier(
            transactionId,
            commit->StrongOrderingTags());
        if (participatesInBarrier && CommitBarrierDrain_) {
            EmplaceOrCrash(CommitBarrierDeferredIds_, transactionId);
            return;
        }

        try {
            SubmitPhaseOneMutation(commit, participatesInBarrier);
        } catch (const std::exception& ex) {
            if (!participatesInBarrier) {
                throw;
            }

            // Report the error through the commit future so reopening can resume the remaining commits.
            SetCommitFailed(commit, ex);
            RemoveTransientCommit(commit);
            UntrackBarrierCommit(transactionId);
        }
    }

    void SubmitPhaseOneMutation(TCommit* commit, bool participatesInBarrier)
    {
        // NB: of course, it would be great to wait every 2PC. But there are 3
        // reasons to not do it:
        // 1) only active Sequoia transactions leads to stuck requests in
        //    read-only mode;
        // 2) read-only mode for tablet cell Hydra is unlikely to be used;
        // 3) transaction supervisor knows only about a part of 2PC: it knows
        //    nothing about foreign transactions. Therefore, to properly wait
        //    all 2PC in tablet cells would require some changes in tablet node
        //    transaction manager and it is not what we want to touch.
        if (HydraManager_->IsEnteringReadOnlyMode() && !commit->StrongOrderingTags().empty()) {
            THROW_ERROR_EXCEPTION(
                NRpc::EErrorCode::Unavailable,
                "Cannot start a strongly ordered transaction commit while entering read-only mode");
        }

        auto prepareTimestamp = commit->GetGeneratePrepareTimestamp()
            ? TimestampProvider_->GetLatestTimestamp()
            : NullTimestamp;

        const auto& expectedPrepareSignatures = commit->ExpectedPrepareSignatures();
        NTransactionSupervisor::NProto::TReqCoordinatorCommitDistributedTransactionPhaseOne request;
        ToProto(request.mutable_transaction_id(), commit->GetTransactionId());
        ToProto(request.mutable_mutation_id(), commit->GetMutationId());
        ToProto(request.mutable_participant_cell_ids(), commit->ParticipantCellIds());
        ToProto(request.mutable_prepare_only_participant_cell_ids(), commit->PrepareOnlyParticipantCellIds());
        ToProto(request.mutable_cell_ids_to_sync_with_before_prepare(), commit->CellIdsToSyncWithBeforePrepare());
        ToProto(request.mutable_expected_prepare_signatures(), expectedPrepareSignatures.Participants);
        request.set_coordinator_expected_prepare_signature(expectedPrepareSignatures.Coordinator);
        request.set_generate_prepare_timestamp(commit->GetGeneratePrepareTimestamp());
        request.set_inherit_commit_timestamp(commit->GetInheritCommitTimestamp());
        request.set_coordinator_commit_mode(ToProto(commit->GetCoordinatorCommitMode()));
        request.set_coordinator_prepare_mode(ToProto(commit->GetCoordinatorPrepareMode()));

        request.mutable_strong_ordering_tags_map()->Reserve(commit->StrongOrderingTags().size());
        for (const auto& [cellId, tags] : commit->StrongOrderingTags()) {
            auto* entry = request.add_strong_ordering_tags_map();
            ToProto(entry->mutable_cell_id(), cellId);
            ToProto(entry->mutable_strong_ordering_tags(), tags);
        }

        request.mutable_commit_approval_infos()->Reserve(commit->TargetCommitApprovalCounts().size());
        for (const auto& [cellId, targetCommitApprovalCount] : commit->TargetCommitApprovalCounts()) {
            auto* entry = request.add_commit_approval_infos();
            ToProto(entry->mutable_cell_id(), cellId);
            entry->set_target_commit_approval_count(targetCommitApprovalCount);
        }

        request.set_prepare_timestamp(ToProto(prepareTimestamp));
        request.set_prepare_timestamp_cluster_tag(ToProto(SelfClockClusterTag_));
        request.set_max_allowed_commit_timestamp(ToProto(commit->GetMaxAllowedCommitTimestamp()));
        WriteAuthenticationIdentityToProto(&request, commit->AuthenticationIdentity());

        auto mutation = CreateMutation(HydraManager_, request);
        mutation->SetCurrentTraceContext();

        auto transactionId = commit->GetTransactionId();
        if (participatesInBarrier) {
            EmplaceOrCrash(CommitBarrierInFlightIds_, transactionId);
        }

        mutation
            ->CommitAndLog(Logger)
            .Subscribe(BIND([
                this,
                this_ = MakeStrong(this),
                transactionId,
                participatesInBarrier,
                originalResponse = commit->GetAsyncResponseMessage()
            ] (const TErrorOr<TMutationResponse>& errorOrResponse) {
                if (errorOrResponse.GetCode() != NHydra::EErrorCode::ReadOnly) {
                    return;
                }

                if (participatesInBarrier) {
                    UntrackBarrierCommit(transactionId);
                }

                // An abort may have removed the original commit. A retry with the same
                // transaction ID has its own response future and must not be failed here.
                auto* commit = FindTransientCommit(transactionId);
                if (!commit || commit->GetAsyncResponseMessage() != originalResponse) {
                    return;
                }

                if (commit->GetPersistent()) {
                    YT_TLOG_ALERT("Found persistent commit in transient commit map")
                        .With("TransactionId", transactionId)
                        .With("TransientState", commit->GetTransientState())
                        .With("PersistentState", commit->GetPersistentState());
                    return;
                }

                if (FindPersistentCommit(transactionId)) {
                    YT_TLOG_ALERT("Found transient commit in persistent commit map")
                        .With("TransactionId", transactionId)
                        .With("TransientState", commit->GetTransientState())
                        .With("PersistentState", commit->GetPersistentState());
                    return;
                }

                // Best effort to reduce duration of transient locks for
                // transaction which will be unlikely to be committed.
                SetCommitFailed(commit, errorOrResponse);
                RemoveTransientCommit(commit);
            }).Via(EpochAutomatonInvoker_));
    }

    TFuture<TSharedRefArray> CoordinatorAbortTransaction(
        TTransactionId transactionId,
        TMutationId mutationId,
        bool force)
    {
        auto* abort = FindAbort(transactionId);
        if (abort) {
            // NB: Even Response Keeper cannot protect us from this.
            return abort->GetAsyncResponseMessage();
        }

        abort = CreateAbort(transactionId, mutationId);

        // Abort instance may die below.
        auto asyncResponseMessage = abort->GetAsyncResponseMessage();

        try {
            // Any exception thrown here is caught below.
            TTransactionAbortOptions options{
                .Force = force
            };
            TransactionManager_->PrepareTransactionAbort(transactionId, options);
        } catch (const std::exception& ex) {
            YT_TLOG_DEBUG("Error preparing transaction abort")
                .With("TransactionId", transactionId)
                .With("Force", force)
                .With("AuthenticationIdentity", NRpc::GetCurrentAuthenticationIdentity())
                .With(ex);
            SetAbortFailed(abort, ex);
            RemoveAbort(abort);
            return asyncResponseMessage;
        }

        NTransactionSupervisor::NProto::TReqCoordinatorAbortTransaction request;
        ToProto(request.mutable_transaction_id(), transactionId);
        ToProto(request.mutable_mutation_id(), mutationId);
        request.set_force(force);

        auto mutation = CreateMutation(HydraManager_, request);
        if (auto* commit = FindCommit(transactionId)) {
            mutation->SetCausalDependency(commit->GetCausalDependency());
        }
        mutation->SetCurrentTraceContext();
        YT_UNUSED_FUTURE(mutation->CommitAndLog(Logger));

        return asyncResponseMessage;
    }

    std::vector<TCellId> GetDownedParticipants(const std::vector<TCellId>& cellIds)
    {
        std::vector<TCellId> result;

        auto considerParticipant = [&] (const TWrappedParticipantPtr& participant) {
            if (participant->GetCellId() != SelfCellId_ && !participant->IsUp()) {
                result.push_back(participant->GetCellId());
            }
        };

        if (cellIds.empty()) {
            for (const auto& [cellId, participant] : ParticipantMap_) {
                considerParticipant(participant);
            }
        } else {
            for (auto cellId : cellIds) {
                auto it = ParticipantMap_.find(cellId);
                if (it != ParticipantMap_.end()) {
                    considerParticipant(it->second);
                }
            }
        }

        return result;
    }


    static TFuture<void> MessageToError(TFuture<TSharedRefArray> asyncMessage)
    {
        return asyncMessage.Apply(BIND([] (const TSharedRefArray& message) -> TFuture<void> {
            TResponseHeader header;
            YT_VERIFY(TryParseResponseHeader(message, &header));
            return header.has_error()
                ? MakeFuture<void>(FromProto<TError>(header.error()))
                : OKFuture;
        }));
    }

    template <class TRpcRequest, class TRpcResponse, class TRequest>
    void RegisterParticipantMethod(
        TCallback<void(TRequest*)> handler,
        const std::vector<std::string>& aliases = {})
    {
        using TContext = NRpc::TTypedServiceContext<TRpcRequest, TRpcResponse>;
        TCompositeAutomatonPart::RegisterMethod(
            BIND_NO_PROPAGATE([handler = std::move(handler)] (
                const TIntrusivePtr<TContext>& /*context*/,
                TRequest* request,
                TRpcResponse* response)
            {
                handler(request);
                response->set_causal_time(
                    GetCurrentMutationContext()->GetCausalTime().Underlying());
            }),
            aliases);
    }

    // Hydra handlers.

    void HydraCoordinatorCommitSimpleTransaction(NTransactionSupervisor::NProto::TReqCoordinatorCommitSimpleTransaction* request)
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        auto mutationId = FromProto<TMutationId>(request->mutation_id());
        auto transactionId = FromProto<TTransactionId>(request->transaction_id());
        auto commitTimestamps = FromProto<TTimestampMap>(request->commit_timestamps());
        auto expectedPrepareSignature = request->has_expected_prepare_signature()
            ? FromProto<TTransactionSignature>(request->expected_prepare_signature())
            : FinalTransactionSignature;

        auto identity = NRpc::ParseAuthenticationIdentityFromProto(*request);
        NRpc::TCurrentAuthenticationIdentityGuard identityGuard(&identity);

        auto* commit = FindCommit(transactionId);

        if (commit && commit->GetPersistentState() != ECommitState::Start) {
            YT_TLOG_DEBUG("Requested to commit simple transaction in wrong state; ignored")
                .With("TransactionId", transactionId)
                .With("State", commit->GetPersistentState());
            return;
        }

        if (commit) {
            commit->CommitTimestamps() = commitTimestamps;
        }

        try {
            // Any exception thrown here is caught below.
            auto commitTimestamp = commitTimestamps.GetTimestamp(CellTagFromId(SelfCellId_));
            TTransactionCommitOptions options{
                .CommitTimestamp = commitTimestamp,
                .CommitTimestampClusterTag = SelfClockClusterTag_,
                .ExpectedPrepareSignature = expectedPrepareSignature,
            };
            TransactionManager_->CommitTransaction(transactionId, options);
        } catch (const std::exception& ex) {
            if (commit) {
                SetCommitFailed(commit, ex);
                RemoveTransientCommit(commit);
            }
            YT_TLOG_DEBUG("Error committing simple transaction")
                .With("TransactionId", transactionId)
                .With(ex);

            // COMPAT(gritukan)
            auto* mutationContext = GetCurrentMutationContext();
            if (mutationContext->Request().Reign >= 13 && IsLeader()) {
                // Best effort, fire-and-forget.
                YT_UNUSED_FUTURE(AbortTransaction(transactionId, /*force*/ true));
            }
            return;
        }

        if (!commit) {
            // Commit could be missing (e.g. at followers or during recovery).
            // Let's recreate it since it's needed below in SetCommitSucceeded.
            commit = CreateTransientCommit(
                transactionId,
                mutationId,
                /*expectedPrepareSignatures*/ TExpectedTransactionSignatureInfo{ .Coordinator = expectedPrepareSignature },
                /*targetCommitApprovalCounts*/ {},
                /*participantCellIds*/ {},
                /*prepareOnlyParticipantCellIds*/ {},
                /*cellIdsToSyncWithBeforePrepare*/ {},
                /*distributed*/ false,
                /*generatePrepareTimestamp*/ true,
                /*inheritCommitTimestamp*/ false,
                ETransactionCoordinatorPrepareMode::Early,
                ETransactionCoordinatorCommitMode::Eager,
                /*strongOrderingTags*/ {},
                /*maxAllowedCommitTimestamp*/ NullTimestamp,
                identity);
            commit->CommitTimestamps() = commitTimestamps;
        }

        SetCommitSucceeded(commit);
        RemoveTransientCommit(commit);

        // Transaction may have been (unsuccessfully) aborted. Cached abort errors should not outlive the commit.
        TryRemoveAbort(transactionId);
    }

    void HydraCoordinatorCommitDistributedTransactionPhaseOne(NTransactionSupervisor::NProto::TReqCoordinatorCommitDistributedTransactionPhaseOne* request)
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        auto transactionId = FromProto<TTransactionId>(request->transaction_id());
        auto mutationId = FromProto<TMutationId>(request->mutation_id());
        auto participantCellIds = FromProto<std::vector<TCellId>>(request->participant_cell_ids());
        auto prepareOnlyParticipantCellIds = FromProto<std::vector<TCellId>>(request->prepare_only_participant_cell_ids());
        auto cellIdsToSyncWithBeforePrepare = FromProto<std::vector<TCellId>>(request->cell_ids_to_sync_with_before_prepare());
        auto generatePrepareTimestamp = request->generate_prepare_timestamp();
        auto inheritCommitTimestamp = request->inherit_commit_timestamp();
        auto coordinatorCommitMode = FromProto<ETransactionCoordinatorCommitMode>(request->coordinator_commit_mode());
        auto coordinatorPrepareMode = FromProto<ETransactionCoordinatorPrepareMode>(request->coordinator_prepare_mode());
        auto prepareTimestamp = FromProto<NTransactionClient::TTimestamp>(request->prepare_timestamp());
        auto prepareTimestampClusterTag = FromProto<TClusterTag>(request->prepare_timestamp_cluster_tag());
        auto maxAllowedCommitTimestamp = FromProto<NTransactionClient::TTimestamp>(request->max_allowed_commit_timestamp());

        TCellIdToStrongOrderingTagList strongOrderingTags;
        for (const auto& entry : request->strong_ordering_tags_map()) {
            auto cellId = FromProto<TCellId>(entry.cell_id());
            EmplaceOrCrash(strongOrderingTags, cellId, FromProto<std::vector<std::string>>(entry.strong_ordering_tags()));
        }

        auto expectedPrepareSignatures = BuildExpectedPrepareSignaturesFromRequest(*request, participantCellIds.size());
        YT_TLOG_ALERT_UNLESS(
            expectedPrepareSignatures.Participants.size() == participantCellIds.size(),
            "Participant expected prepare signature count mismatch")
            .With("TransactionId", transactionId)
            .With("ParticipantCount", participantCellIds.size())
            .With("SignatureCount", expectedPrepareSignatures.Participants.size());

        TTransactionCommitApprovalCounts targetCommitApprovalCounts;
        targetCommitApprovalCounts.reserve(request->commit_approval_infos_size());
        for (const auto& entry : request->commit_approval_infos()) {
            targetCommitApprovalCounts.emplace(FromProto<TCellId>(entry.cell_id()), entry.target_commit_approval_count());
        }

        auto identity = NRpc::ParseAuthenticationIdentityFromProto(*request);
        NRpc::TCurrentAuthenticationIdentityGuard identityGuard(&identity);

        TCommit* commit;
        try {
            if (!strongOrderingTags.empty()) {
                // It's possible to make strong ordering manager work with transactions with lazy coordinator commit mode.
                // But for now it seems like a waste of time.
                YT_TLOG_ALERT_AND_THROW_IF(
                    coordinatorCommitMode == ETransactionCoordinatorCommitMode::Lazy,
                    "Strong ordering is not supported for transactions with coordinator in lazy commit mode")
                    .With("TransactionId", transactionId)
                    .With("CoordinatorPrepareMode", coordinatorPrepareMode)
                    .With("CoordinatorCommitMode", coordinatorCommitMode);

                YT_TLOG_ALERT_AND_THROW_UNLESS(
                    StrongOrderingManager_.IsUniqueClockSource(prepareTimestampClusterTag),
                    "Clocks for strongly ordered transactions are not unique")
                    .With("TransactionId", transactionId)
                    .With("PrepareTimestampClusterTag", prepareTimestampClusterTag)
                    .With("ExpectedClusterTag", StrongOrderingManager_.GetClockSourceClusterTag());
            }

            // Ensure commit existence (possibly moving it from transient to persistent).
            commit = GetOrCreatePersistentCommitOrThrow(
                transactionId,
                mutationId,
                participantCellIds,
                expectedPrepareSignatures,
                targetCommitApprovalCounts,
                prepareOnlyParticipantCellIds,
                cellIdsToSyncWithBeforePrepare,
                true,
                generatePrepareTimestamp,
                inheritCommitTimestamp,
                coordinatorPrepareMode,
                coordinatorCommitMode,
                strongOrderingTags,
                maxAllowedCommitTimestamp,
                identity);
        } catch (const std::exception& ex) {
            if (auto* existingCommit = FindCommit(transactionId)) {
                YT_VERIFY(!existingCommit->GetPersistent());
                SetCommitFailed(existingCommit, ex);
                RemoveTransientCommit(existingCommit);
            }
            UntrackBarrierCommit(transactionId);

            THROW_ERROR WrapHydraError(ex);
        }

        if (commit->GetPersistentState() != ECommitState::Start) {
            YT_TLOG_DEBUG("Requested to commit distributed transaction in wrong state; ignored")
                .With("TransactionId", transactionId)
                .With("State", commit->GetPersistentState());
            return;
        }

        commit->PrepareTimestamp() = prepareTimestamp;
        commit->PrepareTimestampClusterTag() = prepareTimestampClusterTag;

        YT_TLOG_DEBUG("Distributed commit phase one started")
            .With("TransactionId", transactionId)
            .With("AuthenticationIdentity", NRpc::GetCurrentAuthenticationIdentity())
            .With("ParticipantCellIds", participantCellIds)
            .With("ParticipantExpectedPrepareSignatures", expectedPrepareSignatures.Participants)
            .With("CoordinatorExpectedPrepareSignature", expectedPrepareSignatures.Coordinator)
            .WithFormat("PrepareTimestamp", "%v@%v", prepareTimestamp, prepareTimestampClusterTag)
            .With("StrongOrderingTags", MakeShrunkFormattableView(strongOrderingTags, TDefaultFormatter(), /*limit*/ 100));

        if (coordinatorPrepareMode == ETransactionCoordinatorPrepareMode::Early &&
            !RunCoordinatorPrepare(commit))
        {
            return;
        }

        commit->AddStrongOrderingTagsForCell(
            TransactionManager_->GenerateStrongOrderingTags(transactionId),
            SelfCellId_);
        if (commit->IsStronglyOrderedForCell(SelfCellId_)) {
            // Technically, transaction should be registered before attempting to run prepare,
            // and unregistered iff prepare fails. But since it all hapens in one mutation
            // it's fine to just register after prepare successfully finishes.
            StrongOrderingManager_.OnCommitPrepare(
                transactionId,
                prepareTimestamp,
                /*isCoordinator*/ true,
                commit->GetStrongOrderingTagsForCell(SelfCellId_));
        }

        ChangeCommitPersistentState(commit, ECommitState::Prepare);
        ChangeCommitTransientState(commit, ECommitState::Prepare);
    }

    void HydraCoordinatorCommitDistributedTransactionPhaseTwo(NTransactionSupervisor::NProto::TReqCoordinatorCommitDistributedTransactionPhaseTwo* request)
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        auto transactionId = FromProto<TTransactionId>(request->transaction_id());
        auto commitTimestamps = FromProto<TTimestampMap>(request->commit_timestamps());

        auto* commit = FindPersistentCommit(transactionId);
        if (!commit) {
            YT_TLOG_ERROR("Requested to execute phase two commit for a non-existing transaction; ignored")
                .With("TransactionId", transactionId);
            return;
        }

        YT_TLOG_DEBUG("Distributed commit phase two started")
            .With("TransactionId", transactionId)
            .With("ParticipantCellIds", commit->ParticipantCellIds())
            .With("PrepareOnlyParticipantCellIds", commit->PrepareOnlyParticipantCellIds())
            .With("CommitTimestamps", commitTimestamps);

        YT_VERIFY(commit->GetDistributed());
        YT_VERIFY(commit->GetPersistent());

        if (commit->GetPersistentState() != ECommitState::Prepare) {
            YT_TLOG_ERROR("Requested to execute phase two commit for transaction in wrong state; ignored")
                .With("TransactionId", transactionId)
                .With("State", commit->GetPersistentState());
            return;
        }

        // Strong ordering may send participant requests before changing the persistent state.
        commit->SetCausalTime(GetCurrentCommitCausalTime());
        auto stronglyOrderedForCoordinator = commit->IsStronglyOrderedForCell(SelfCellId_);

        // For strongly ordered transactions prepare will be performed when we are
        // ready to commit it to ensure prepare and commit are in the same mutation.
        if (!stronglyOrderedForCoordinator &&
            commit->GetCoordinatorPrepareMode() == ETransactionCoordinatorPrepareMode::Late &&
            !RunCoordinatorPrepare(commit))
        {
            return;
        }

        commit->CommitTimestamps() = commitTimestamps;

        if (stronglyOrderedForCoordinator) {
            auto prepareTimestamp = commit->PrepareTimestamp();
            auto commitTimestamp = commitTimestamps.GetTimestamp(CellTagFromId(SelfCellId_));
            auto transactionsToCommit = StrongOrderingManager_.OnCommitCommit(
                transactionId,
                commitTimestamp,
                SelfClockClusterTag_,
                /*isCoordinator*/ true,
                ECommitState::CommitTimestampKnown,
                prepareTimestamp);
            CommitStronglyOrderedTransactions(transactionsToCommit);

            // Commit transient state might've changed if transaction failed to prepare
            // in late prepare mode, or if it was allowed to be committed straight away.
            // In either of those cases, CommitTimestampKnown stage is redundant.
            if (commit->GetTransientState() == ECommitState::GeneratingCommitTimestamps) {
                ChangeCommitTransientState(commit, ECommitState::CommitTimestampKnown);
            } else {
                // COMPAT(h0pless): StopSendingUnnecessaryRequests. Can be removed once stable.
                YT_TLOG_DEBUG("Transient state of a transaction is past the expected one; skipping CommitTimestampKnown transition")
                    .With("ExpectedState", ECommitState::GeneratingCommitTimestamps)
                    .With("TransactionId", transactionId)
                    .With("TransientState", commit->GetTransientState())
                    .With("PersistentState", commit->GetPersistentState());
            }

            // Technically transient state and persistent state can diverge here, but this
            // is ok. The only situation when it's possible is if commit in late prepare mode
            // has failed.
            if (commit->GetPersistentState() == ECommitState::Prepare) {
                ChangeCommitPersistentState(commit, ECommitState::CommitTimestampKnown);
            } else {
                // COMPAT(h0pless): StopSendingUnnecessaryRequests. Can be removed once stable.
                YT_TLOG_DEBUG("Persistent state of a transaction is past the expected one; skipping CommitTimestampKnown transition")
                    .With("ExpectedState", ECommitState::Prepare)
                    .With("TransactionId", transactionId)
                    .With("TransientState", commit->GetTransientState())
                    .With("PersistentState", commit->GetPersistentState());
            }
        } else {
            // Even if coordinator is not committing this transaction in strongly
            // ordered mode, some other cell might be. But Commit call without
            // CommitTimestampKnown call is still ok, so let's not send more
            // requests than necessary.
            ChangeCommitPersistentState(commit, ECommitState::Commit);
            ChangeCommitTransientState(commit, ECommitState::Commit);

            if (commit->GetCoordinatorCommitMode() == ETransactionCoordinatorCommitMode::Eager ||
                commit->GetCoordinatorPrepareMode() == ETransactionCoordinatorPrepareMode::Late)
            {
                RunCoordinatorCommit(commit);
            }
        }
    }

    void HydraCoordinatorAbortDistributedTransactionPhaseTwo(NTransactionSupervisor::NProto::TReqCoordinatorAbortDistributedTransactionPhaseTwo* request)
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        auto transactionId = FromProto<TTransactionId>(request->transaction_id());
        auto error = FromProto<TError>(request->error());

        auto* commit = FindPersistentCommit(transactionId);
        if (!commit) {
            YT_TLOG_ERROR("Requested to execute phase two abort for a non-existing transaction; ignored")
                .With("TransactionId", transactionId);
            return;
        }

        YT_VERIFY(commit->GetDistributed());
        YT_VERIFY(commit->GetPersistent());

        if (commit->GetPersistentState() != ECommitState::Prepare && commit->GetPersistentState() != ECommitState::CommitTimestampKnown) {
            YT_TLOG_ERROR("Requested to execute phase two abort for transaction in wrong state; ignored")
                .With("TransactionId", transactionId)
                .With("State", commit->GetPersistentState());
            return;
        }

        // Make a copy, commit may die.
        auto identity = commit->AuthenticationIdentity();
        NRpc::TCurrentAuthenticationIdentityGuard identityGuard(&identity);

        try {
            // Any exception thrown here is caught below.
            TTransactionAbortOptions options{
                .Force = true
            };
            TransactionManager_->AbortTransaction(transactionId, options);
        } catch (const std::exception& ex) {
            YT_TLOG_ERROR("Error aborting transaction at coordinator; ignored")
                .With("TransactionId", transactionId)
                .With("State", ECommitState::Abort)
                .With("AuthenticationIdentity", NRpc::GetCurrentAuthenticationIdentity())
                .With(ex);
        }

        if (commit->IsStronglyOrderedForCell(SelfCellId_)) {
            auto transactionsToCommit = StrongOrderingManager_.OnCommitAbort(transactionId, /*isCoordinator*/ true);
            CommitStronglyOrderedTransactions(transactionsToCommit);
        }

        SetCommitFailed(commit, error);
        ChangeCommitPersistentState(commit, ECommitState::Abort);
        ChangeCommitTransientState(commit, ECommitState::Abort);

        YT_TLOG_DEBUG("Coordinator aborted")
            .With("TransactionId", transactionId)
            .With("State", ECommitState::Abort)
            .With("AuthenticationIdentity", NRpc::GetCurrentAuthenticationIdentity());
    }

    void HydraCoordinatorAbortTransaction(NTransactionSupervisor::NProto::TReqCoordinatorAbortTransaction* request)
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        auto mutationId = FromProto<TMutationId>(request->mutation_id());
        auto transactionId = FromProto<TTransactionId>(request->transaction_id());
        auto force = request->force();

        auto* abort = FindAbort(transactionId);
        if (!abort) {
            abort = CreateAbort(transactionId, mutationId);
        }

        try {
            // All exceptions thrown here are caught below.
            TTransactionAbortOptions options{
                .Force = force,
            };
            TransactionManager_->AbortTransaction(transactionId, options);
        } catch (const std::exception& ex) {
            SetAbortFailed(abort, ex);
            RemoveAbort(abort);
            YT_TLOG_DEBUG("Error aborting transaction; ignored")
                .With("TransactionId", transactionId)
                .With(ex);
            return;
        }

        auto* commit = FindCommit(transactionId);
        if (commit) {
            auto error = TError("Transaction %v was aborted", transactionId);
            SetCommitFailed(commit, error);

            // Save the flag as the commit may die below.
            bool stronglyOrdered = commit->IsStronglyOrderedForCell(SelfCellId_);

            if (commit->GetPersistent()) {
                commit->SetCausalTime(GetCurrentCommitCausalTime());
                ChangeCommitTransientState(commit, ECommitState::Abort);
                ChangeCommitPersistentState(commit, ECommitState::Abort);
            } else {
                RemoveTransientCommit(commit);
            }

            if (stronglyOrdered) {
                auto transactionsToCommit = StrongOrderingManager_.OnCommitAbort(transactionId, /*isCoordinator*/ true);
                CommitStronglyOrderedTransactions(transactionsToCommit);
            }
        }

        SetAbortSucceeded(abort);
        RemoveAbort(abort);
    }

    void HydraCoordinatorFinishDistributedTransaction(NTransactionSupervisor::NProto::TReqCoordinatorFinishDistributedTransaction* request)
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        auto transactionId = FromProto<TTransactionId>(request->transaction_id());
        auto* commit = FindPersistentCommit(transactionId);
        if (!commit) {
            YT_TLOG_DEBUG("Requested to finish a non-existing transaction commit; ignored")
                .With("TransactionId", transactionId);
            return;
        }

        // TODO(babenko): think about a better way of distinguishing between successful and failed commits
        if (commit->GetCoordinatorCommitMode() == ETransactionCoordinatorCommitMode::Lazy &&
            !commit->CommitTimestamps().Timestamps.empty())
        {
            RunCoordinatorCommit(commit);
        }

        RemovePersistentCommit(commit);

        // Transaction may have been (unsuccessfully) aborted. Cached abort errors should not outlive the commit.
        TryRemoveAbort(transactionId);

        YT_TLOG_DEBUG("Distributed transaction commit finished")
            .With("TransactionId", transactionId);
    }

    void HydraCoordinatorDiscardTransactions(
        const TDiscardTransactionsContextPtr& /*context*/,
        NProto::NTransactionSupervisor::TReqDiscardTransactions* request,
        NProto::NTransactionSupervisor::TRspDiscardTransactions* response)
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        auto transactionIds = FromProto<std::vector<TTransactionId>>(request->transaction_ids());
        int discardedCount = 0;
        int missingCount = 0;

        for (auto transactionId : transactionIds) {
            auto* commit = FindPersistentCommit(transactionId);
            if (!commit) {
                YT_TLOG_DEBUG("Requested to discard a non-existing transaction commit; ignored")
                    .With("TransactionId", transactionId);
                ++missingCount;
                continue;
            }

            auto state = commit->GetPersistentState();
            if (state != ECommitState::Commit && state != ECommitState::Abort) {
                YT_TLOG_WARNING("Will not discard transaction; persistent state is not terminal")
                    .With("TransactionId", transactionId)
                    .With("State", state);
                ToProto(response->add_skipped_transaction_ids(), transactionId);
                continue;
            }

            if (commit->GetCoordinatorCommitMode() == ETransactionCoordinatorCommitMode::Lazy) {
                if (!request->discard_lazy_transactions()) {
                    YT_TLOG_WARNING("Will not discard lazy transaction; explicit opt-in required")
                        .With("TransactionId", transactionId);
                    ToProto(response->add_skipped_transaction_ids(), transactionId);
                    continue;
                }

                if (state == ECommitState::Commit) {
                    auto identity = commit->AuthenticationIdentity();
                    NRpc::TCurrentAuthenticationIdentityGuard identityGuard(&identity);

                    try {
                        TTransactionAbortOptions options{
                            .Force = true,
                        };
                        TransactionManager_->AbortTransaction(transactionId, options);
                    } catch (const std::exception& ex) {
                        if (!TError(ex).FindMatching(NTransactionClient::EErrorCode::NoSuchTransaction)) {
                            YT_TLOG_WARNING("Lazy coordinator transaction could not be discarded")
                                .With("TransactionId", transactionId)
                                .With(ex);
                            ToProto(response->add_skipped_transaction_ids(), transactionId);
                            continue;
                        }
                    }

                    SetCommitFailed(commit, TError(
                        "Lazy transaction %v was discarded by an administrator",
                        transactionId));
                }
            }

            RemovePersistentCommit(commit);
            YT_TLOG_INFO("Coordinator transaction discarded manually")
                .With("TransactionId", transactionId)
                .With("State", state);
            ++discardedCount;
        }

        YT_TLOG_INFO("Coordinator transactions manually discarded")
            .With("RequestedCount", transactionIds.size())
            .With("DiscardedCount", discardedCount)
            .With("SkippedCount", response->skipped_transaction_ids_size())
            .With("MissingCount", missingCount);
    }

    // Possible persistent transaction states:
    // Active -- ok
    // PersistentCommitPrepared (ECommitState::Prepare on supervisor) -- throw (probably should just do nothing?)
    // PersistentCommitPrepared (ECommitState::CommitTimestampKnown on supervisor) -- throw (probably should just do nothing?)
    // Committed -- throw (probably should just do nothing?)
    // Aborted -- throw (probably should just do nothing?)

    // Commit state:
    // None -> Prepare
    void HydraParticipantPrepareTransaction(NTransactionSupervisor::NProto::TReqParticipantPrepareTransaction* request)
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        auto transactionId = FromProto<TTransactionId>(request->transaction_id());
        auto prepareTimestamp = FromProto<NTransactionClient::TTimestamp>(request->prepare_timestamp());
        auto prepareTimestampClusterTag = FromProto<TClusterTag>(request->prepare_timestamp_cluster_tag());
        auto strongOrderingTags = FromProto<std::vector<std::string>>(request->strong_ordering_tags());
        auto expectedPrepareSignature = request->has_expected_prepare_signature()
            ? request->expected_prepare_signature()
            : FinalTransactionSignature;
        auto targetCommitApprovalCount = request->target_commit_approval_count();

        auto identity = NRpc::ParseAuthenticationIdentityFromProto(*request);
        NRpc::TCurrentAuthenticationIdentityGuard identityGuard(&identity);

        if (!strongOrderingTags.empty()) {
            YT_TLOG_ALERT_AND_THROW_UNLESS(
                StrongOrderingManager_.IsUniqueClockSource(prepareTimestampClusterTag),
                "Clocks for strongly ordered transactions are not unique")
                .With("TransactionId", transactionId)
                .With("PrepareTimestampClusterTag", prepareTimestampClusterTag)
                .With("ExpectedClusterTag", StrongOrderingManager_.GetClockSourceClusterTag());
        }

        try {
            // Any exception thrown here is caught below.
            TTransactionPrepareOptions options{
                .Persistent = true,
                .PrepareTimestamp = prepareTimestamp,
                .PrepareTimestampClusterTag = prepareTimestampClusterTag,
                .ExpectedPrepareSignature = expectedPrepareSignature,
                .TargetCommitApprovalCount = targetCommitApprovalCount,
            };
            // PrepareTransactionCommit validates that transaction is Active and throws if it is not.
            TransactionManager_->PrepareTransactionCommit(
                transactionId,
                options);
        } catch (const std::exception& ex) {
            YT_TLOG_DEBUG("Participant failure")
                .With("TransactionId", transactionId)
                .With("State", ECommitState::Prepare)
                .With("AuthenticationIdentity", NRpc::GetCurrentAuthenticationIdentity())
                .With(ex);

            THROW_ERROR WrapHydraError(ex);
        }

        std::ranges::move(
            TransactionManager_->GenerateStrongOrderingTags(transactionId),
            std::back_inserter(strongOrderingTags));

        if (!strongOrderingTags.empty()) {
            SortUnique(strongOrderingTags);

            StrongOrderingManager_.OnCommitPrepare(
                transactionId,
                prepareTimestamp,
                /*isCoordinator*/ false,
                std::move(strongOrderingTags));
        }

        YT_TLOG_DEBUG("Participant success")
            .With("TransactionId", transactionId)
            .With("State", ECommitState::Prepare)
            .With("AuthenticationIdentity", NRpc::GetCurrentAuthenticationIdentity());
    }

    // Possible persistent transaction states:
    // Active -- throw (wait for prepare)
    // PersistentCommitPrepared (ECommitState::Prepare on supervisor) -- ok
    // PersistentCommitPrepared (ECommitState::CommitTimestampKnown on supervisor) -- do nothing
    // Committed -- do nothing
    // Aborted -- do nothing

    // Commit state:
    // Prepare -> CommitTimestampKnown
    void HydraParticipantRecordCommitTimestamp(NTransactionSupervisor::NProto::TReqParticipantRecordCommitTimestamp* request)
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        auto transactionId = FromProto<TTransactionId>(request->transaction_id());
        auto commitTimestamp = FromProto<NTransactionClient::TTimestamp>(request->commit_timestamp());
        auto commitTimestampClusterTag = FromProto<TClusterTag>(request->commit_timestamp_cluster_tag());

        auto identity = NRpc::ParseAuthenticationIdentityFromProto(*request);
        NRpc::TCurrentAuthenticationIdentityGuard identityGuard(&identity);

        auto state = InvokeAndWrapHydraException(
            &ITransactionManager::GetTransactionStateOrThrow,
            TransactionManager_,
            transactionId);
        if (state == ETransactionState::Committed || state == ETransactionState::Aborted) {
            YT_TLOG_DEBUG("Strongly ordered transaction at participant was already finished")
                .With("State", state)
                .With("TransactionId", transactionId);
            return;
        }

        YT_TLOG_ALERT_AND_THROW_UNLESS(
            StrongOrderingManager_.IsUniqueClockSource(commitTimestampClusterTag),
            "Clocks for strongly ordered transactions are not unique")
            .With("TransactionId", transactionId)
            .With("CommitTimestampClusterTag", commitTimestampClusterTag)
            .With("ExpectedClusterTag", StrongOrderingManager_.GetClockSourceClusterTag());

        YT_TLOG_DEBUG("Commit timestamp of a strongly ordered transaction has been recorded at participant")
            .With("TransactionId", transactionId);

        auto transactionsToCommit = StrongOrderingManager_.OnCommitCommitTimestampKnown(
            transactionId,
            commitTimestamp,
            commitTimestampClusterTag);
        CommitStronglyOrderedTransactions(transactionsToCommit);
    }

    // Possible persistent transaction states:
    // Active -- throw (should wait for prepare)
    // PersistentCommitPrepared (ECommitState::Prepare on supervisor) -- ok
    // PersistentCommitPrepared (ECommitState::CommitTimestampKnown on supervisor) -- ok, but different
    // Committed -- do nothing
    // Aborted -- throw (probably should just do nothing?)

    // Commit state:
    // Prepare -> Commit or CommitTimestampKnown -> Commit
    void HydraParticipantCommitTransaction(NTransactionSupervisor::NProto::TReqParticipantCommitTransaction* request)
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        auto transactionId = FromProto<TTransactionId>(request->transaction_id());
        auto commitTimestamp = FromProto<NTransactionClient::TTimestamp>(request->commit_timestamp());
        auto commitTimestampClusterTag = FromProto<TClusterTag>(request->commit_timestamp_cluster_tag());

        auto identity = NRpc::ParseAuthenticationIdentityFromProto(*request);
        NRpc::TCurrentAuthenticationIdentityGuard identityGuard(&identity);

        if (StrongOrderingManager_.IsTransactionPresent(transactionId)) {
            auto state = InvokeAndWrapHydraException(
                &ITransactionManager::GetTransactionStateOrThrow,
                TransactionManager_,
                transactionId);
            if (state == ETransactionState::Committed) {
                YT_TLOG_DEBUG("Transaction is already committed")
                    .With("TransactionId", transactionId);
                return;
            }

            // Not sure if it is possible.
            if (state == ETransactionState::Aborted) {
                YT_TLOG_ALERT("Trying to commit an aborted strongly ordered transaction")
                    .With("TransactionId", transactionId);
                THROW_ERROR WrapHydraError(TError("Transaction %v is aborted",
                    transactionId));
            }

            YT_TLOG_ALERT_AND_THROW_UNLESS(
                StrongOrderingManager_.IsUniqueClockSource(commitTimestampClusterTag),
                "Clocks for strongly ordered transactions are not unique")
                .With("TransactionId", transactionId)
                .With("CommitTimestampClusterTag", commitTimestampClusterTag)
                .With("ExpectedClusterTag", StrongOrderingManager_.GetClockSourceClusterTag());

            YT_TLOG_DEBUG("Committing strongly ordered transaction at participant")
                .With("TransactionId", transactionId);

            auto transactionsToCommit = StrongOrderingManager_.OnCommitCommit(
                transactionId,
                commitTimestamp,
                commitTimestampClusterTag,
                /*isCoordinator*/ false,
                ECommitState::Commit);
            CommitStronglyOrderedTransactions(transactionsToCommit);
        } else {
            InvokeAndWrapHydraException(
                &TTransactionSupervisor::DoCommitTransactionAtParticipantOrThrow,
                this,
                transactionId,
                commitTimestamp,
                commitTimestampClusterTag,
                /*stronglyOrdered*/ false);
        }
    }

    void DoCommitTransactionAtParticipantOrThrow(
        TTransactionId transactionId,
        TTimestamp commitTimestamp,
        TClusterTag commitTimestampClusterTag,
        bool stronglyOrdered)
    {
        if (stronglyOrdered) {
            YT_TLOG_DEBUG("Actually committing strongly ordered transaction at participant")
                .With("TransactionId", transactionId);
        }

        try {
            StrongOrderingManager_.PromoteLastCommitTimestamp(transactionId, commitTimestamp);

            // Any exception thrown here is caught below.
            TTransactionCommitOptions options{
                .CommitTimestamp = commitTimestamp,
                .CommitTimestampClusterTag = commitTimestampClusterTag
            };
            TransactionManager_->CommitTransaction(transactionId, options);
        } catch (const std::exception& ex) {
            YT_TLOG_EVENT(Logger(), stronglyOrdered ? NLogging::ELogLevel::Fatal : NLogging::ELogLevel::Debug, "Participant failure")
                .With("TransactionId", transactionId)
                .With("State", ECommitState::Commit)
                .With("AuthenticationIdentity", NRpc::GetCurrentAuthenticationIdentity())
                .With(ex);

            throw;
        }

        YT_TLOG_DEBUG("Participant success")
            .With("TransactionId", transactionId)
            .With("State", ECommitState::Commit)
            .With("AuthenticationIdentity", NRpc::GetCurrentAuthenticationIdentity());
    }

    // Possible persistent transaction states:
    // Active -- ok (transactionManager->Abort() should still be called)
    // PersistentCommitPrepared (ECommitState::Prepare on supervisor) -- ok
    // PersistentCommitPrepared (ECommitState::CommitTimestampKnown on supervisor) -- ok
    // Committed -- throw (probably should just do nothing?)
    // Aborted -- do nothing

    // Commit state:
    // Start -> Abort or Prepare -> Abort or CommitTimestampKnown -> Abort
    void HydraParticipantAbortTransaction(NTransactionSupervisor::NProto::TReqParticipantAbortTransaction* request)
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        auto transactionId = FromProto<TTransactionId>(request->transaction_id());
        auto identity = NRpc::ParseAuthenticationIdentityFromProto(*request);
        NRpc::TCurrentAuthenticationIdentityGuard identityGuard(&identity);

        auto stronglyOrdered = StrongOrderingManager_.IsTransactionPresent(transactionId);
        if (stronglyOrdered) {
            auto state = InvokeAndWrapHydraException(
                &ITransactionManager::GetTransactionStateOrThrow,
                TransactionManager_,
                transactionId);
            if (state == ETransactionState::Aborted) {
                YT_TLOG_DEBUG("Transaction was already aborted")
                    .With("TransactionId", transactionId);
                return;
            }

            // Pretty sure it is not possible.
            if (state == ETransactionState::Committed) {
                YT_TLOG_ALERT("Trying to abort a committed strongly ordered transaction")
                    .With("TransactionId", transactionId);
                THROW_ERROR WrapHydraError(TError("Transaction %v is committed",
                    transactionId));
            }
        }

        try {
            // Any exception thrown here is caught below.
            TTransactionAbortOptions options{
                .Force = true
            };
            TransactionManager_->AbortTransaction(transactionId, options);
        } catch (const std::exception& ex) {
            YT_TLOG_EVENT(Logger(), stronglyOrdered ? NLogging::ELogLevel::Fatal : NLogging::ELogLevel::Debug, "Participant failure")
                .With("TransactionId", transactionId)
                .With("State", ECommitState::Abort)
                .With("AuthenticationIdentity", NRpc::GetCurrentAuthenticationIdentity())
                .With(ex);

            THROW_ERROR WrapHydraError(ex);
        }

        YT_TLOG_DEBUG("Participant success")
            .With("TransactionId", transactionId)
            .With("State", ECommitState::Abort)
            .With("AuthenticationIdentity", NRpc::GetCurrentAuthenticationIdentity());

        if (stronglyOrdered) {
            auto transactionsToCommit = StrongOrderingManager_.OnCommitAbort(transactionId, /*isCoordinator*/ false);
            CommitStronglyOrderedTransactions(transactionsToCommit);
        }
    }

    TCommit* FindTransientCommit(TTransactionId transactionId)
    {
        return TransientCommitMap_.Find(transactionId);
    }

    TCommit* FindPersistentCommit(TTransactionId transactionId)
    {
        return PersistentCommitMap_.Find(transactionId);
    }

    TCommit* FindCommit(TTransactionId transactionId)
    {
        if (auto* commit = FindTransientCommit(transactionId)) {
            return commit;
        }
        if (auto* commit = FindPersistentCommit(transactionId)) {
            return commit;
        }
        return nullptr;
    }

    TCommit* CreateTransientCommit(
        TTransactionId transactionId,
        TMutationId mutationId,
        TExpectedTransactionSignatureInfo expectedPrepareSignatures,
        TTransactionCommitApprovalCounts targetCommitApprovalCounts,
        std::vector<TCellId> participantCellIds,
        std::vector<TCellId> prepareOnlyParticipantCellIds,
        std::vector<TCellId> cellIdsToSyncWithBeforePrepare,
        bool distributed,
        bool generatePrepareTimestamp,
        bool inheritCommitTimestamp,
        ETransactionCoordinatorPrepareMode coordinatorPrepareMode,
        ETransactionCoordinatorCommitMode coordinatorCommitMode,
        TCellIdToStrongOrderingTagList strongOrderingTags,
        TTimestamp maxAllowedCommitTimestamp,
        NRpc::TAuthenticationIdentity identity)
    {
        auto commitHolder = std::make_unique<TCommit>(
            transactionId,
            mutationId,
            std::move(participantCellIds),
            std::move(expectedPrepareSignatures),
            std::move(targetCommitApprovalCounts),
            std::move(prepareOnlyParticipantCellIds),
            std::move(cellIdsToSyncWithBeforePrepare),
            distributed,
            generatePrepareTimestamp,
            inheritCommitTimestamp,
            coordinatorPrepareMode,
            coordinatorCommitMode,
            std::move(strongOrderingTags),
            maxAllowedCommitTimestamp,
            std::move(identity));
        return TransientCommitMap_.Insert(transactionId, std::move(commitHolder));
    }

    TCommit* GetOrCreatePersistentCommitOrThrow(
        TTransactionId transactionId,
        TMutationId mutationId,
        std::vector<TCellId> participantCellIds,
        TExpectedTransactionSignatureInfo expectedPrepareSignatures,
        TTransactionCommitApprovalCounts targetCommitApprovalCounts,
        std::vector<TCellId> prepareOnlyParticipantCellIds,
        std::vector<TCellId> cellIdsToSyncWithBeforePrepare,
        bool distributed,
        bool generatePrepareTimestamp,
        bool inheritCommitTimestamp,
        ETransactionCoordinatorPrepareMode coordinatorPrepareMode,
        ETransactionCoordinatorCommitMode coordinatorCommitMode,
        TCellIdToStrongOrderingTagList strongOrderingTags,
        TTimestamp maxAllowedCommitTimestamp,
        NRpc::TAuthenticationIdentity identity)
    {
        if (Decommissioned_) {
            THROW_ERROR_EXCEPTION("Tablet cell %v is decommissioned", SelfCellId_);
        }

        auto* commit = FindCommit(transactionId);
        std::unique_ptr<TCommit> commitHolder;
        if (commit) {
            YT_VERIFY(!commit->GetPersistent());
            commitHolder = TransientCommitMap_.Release(transactionId);
        } else {
            commitHolder = std::make_unique<TCommit>(
                transactionId,
                mutationId,
                std::move(participantCellIds),
                std::move(expectedPrepareSignatures),
                std::move(targetCommitApprovalCounts),
                std::move(prepareOnlyParticipantCellIds),
                std::move(cellIdsToSyncWithBeforePrepare),
                distributed,
                generatePrepareTimestamp,
                inheritCommitTimestamp,
                coordinatorPrepareMode,
                coordinatorCommitMode,
                std::move(strongOrderingTags),
                maxAllowedCommitTimestamp,
                std::move(identity));
        }
        commitHolder->SetPersistent(true);
        return PersistentCommitMap_.Insert(transactionId, std::move(commitHolder));
    }


    void UntrackBarrierCommit(TTransactionId transactionId)
    {
        if (CommitBarrierInFlightIds_.erase(transactionId) &&
            CommitBarrierDrain_ &&
            CommitBarrierInFlightIds_.empty())
        {
            CommitBarrierDrain_.TrySet();
        }
    }

    void RemoveTransientCommit(TCommit* commit)
    {
        YT_VERIFY(!commit->GetPersistent());
        auto transactionId = commit->GetTransactionId();
        CommitBarrierDeferredIds_.erase(transactionId);
        // TODO(danilalexeev): Call UntrackBarrierCommit here after YT-30900.
        TransientCommitMap_.Remove(transactionId);
    }

    void RemovePersistentCommit(TCommit* commit)
    {
        YT_VERIFY(commit->GetPersistent());
        auto transactionId = commit->GetTransactionId();
        PersistentCommitMap_.Remove(transactionId);
        // Removing the persistent record ends this 2PC attempt.
        UntrackBarrierCommit(transactionId);
    }


    void SetCommitFailed(TCommit* commit, const TError& error)
    {
        YT_TLOG_DEBUG("Transaction commit failed")
            .With("TransactionId", commit->GetTransactionId())
            .With(error);

        auto responseMessage = CreateErrorResponseMessage(error);
        SetCommitResponse(commit, std::move(responseMessage), /*remember*/ false);
    }

    void SetCommitSucceeded(TCommit* commit)
    {
        YT_TLOG_DEBUG("Transaction commit succeeded")
            .With("TransactionId", commit->GetTransactionId())
            .With("CommitTimestamps", commit->CommitTimestamps());

        NProto::NTransactionSupervisor::TRspCommitTransaction response;
        ToProto(response.mutable_commit_timestamps(), commit->CommitTimestamps());

        auto responseMessage = CreateResponseMessage(response);
        SetCommitResponse(commit, std::move(responseMessage));
    }

    void SetCommitResponse(TCommit* commit, TSharedRefArray responseMessage, bool remember = true)
    {
        if (auto mutationId = commit->GetMutationId()) {
            bool canRemember = commit->GetPersistent() || !ResponseKeeper_->IsPersistent();
            if (auto setResponseKeeperPromise = ResponseKeeper_->EndRequest(mutationId, responseMessage, remember && canRemember)) {
                setResponseKeeperPromise();
            }
        }

        commit->SetResponseMessage(std::move(responseMessage));
    }


    bool RunCoordinatorPrepare(TCommit* commit)
    {
        YT_VERIFY(HasMutationContext());

        auto transactionId = commit->GetTransactionId();
        auto prepareMode = commit->GetCoordinatorPrepareMode();
        auto stronglyOrdered = commit->IsStronglyOrderedForCell(SelfCellId_);
        auto latePrepare = prepareMode == ETransactionCoordinatorPrepareMode::Late;

        YT_TLOG_DEBUG("Preparing at coordinator")
            .With("TransactionId", transactionId)
            .WithFormat("PrepareTimestamp", "%v@%v", commit->PrepareTimestamp(), commit->PrepareTimestampClusterTag())
            .With("PrepareMode", prepareMode)
            .With("StronglyOrdered", stronglyOrdered);

        try {
            // Any exception thrown here is caught below.

            TTransactionPrepareOptions options{
                .Persistent = true,
                .LatePrepare = latePrepare,
                .PrepareTimestamp = commit->PrepareTimestamp(),
                .PrepareTimestampClusterTag = commit->PrepareTimestampClusterTag(),
                .ExpectedPrepareSignature = commit->ExpectedPrepareSignatures().Coordinator,
                .TargetCommitApprovalCount = GetOrDefault(commit->TargetCommitApprovalCounts(), SelfCellId_, 0),
            };
            TransactionManager_->PrepareTransactionCommit(
                transactionId,
                options);
        } catch (const std::exception& ex) {
            YT_TLOG_DEBUG("Coordinator failure; will abort")
                .With("TransactionId", transactionId)
                .With("State", ECommitState::Prepare)
                .With("AuthenticationIdentity", NRpc::GetCurrentAuthenticationIdentity())
                .With(ex);

            // If prepare mode is late, we have to abort transaction at all participants.
            // For early prepare mode it is sufficient to abort at coordinator only.
            if (latePrepare) {
                // COMPAT(gritukan)
                // Currently, transactions with late prepare are coordinated by master only
                // and rolling update of abort semantics change is not possible.
                auto reign = GetCurrentMutationContext()->Request().Reign;
                // ETabletReign::LockingState = 100700.
                YT_VERIFY(reign <= 4000 || (reign >= 100700 && reign < 103000));

                auto error = TError(
                    NTransactionClient::EErrorCode::ParticipantFailedToPrepare,
                    "Coordinator has failed to prepare")
                    .With(ex);
                ChangeCommitTransientState(commit, ECommitState::Aborting, error);
                return false;
            }

            SetCommitFailed(commit, ex);
            RemovePersistentCommit(commit);
            try {
                TTransactionAbortOptions options{
                    .Force = true
                };
                TransactionManager_->AbortTransaction(transactionId, options);
            } catch (const std::exception& ex) {
                YT_TLOG_DEBUG("Error aborting transaction at coordinator; ignored")
                    .With("TransactionId", transactionId)
                    .With("AuthenticationIdentity", NRpc::GetCurrentAuthenticationIdentity())
                    .With(ex);
            }
            return false;
        }

        YT_TLOG_DEBUG("Coordinator prepared")
            .With("TransactionId", transactionId);

        return true;
    }

    void RunCoordinatorCommit(TCommit* commit)
    {
        YT_VERIFY(HasMutationContext());

        // Make a copy, commit may die.
        auto identity = commit->AuthenticationIdentity();
        NRpc::TCurrentAuthenticationIdentityGuard identityGuard(&identity);

        auto transactionId = commit->GetTransactionId();
        SetCommitSucceeded(commit);

        try {
            auto commitTimestamp = commit->CommitTimestamps().GetTimestamp(CellTagFromId(SelfCellId_));
            StrongOrderingManager_.PromoteLastCommitTimestamp(transactionId, commitTimestamp);

            // Any exception thrown here is caught below.
            TTransactionCommitOptions options{
                .CommitTimestamp = commitTimestamp,
                .CommitTimestampClusterTag = SelfClockClusterTag_
            };
            TransactionManager_->CommitTransaction(transactionId, options);

            YT_TLOG_DEBUG("Coordinator success")
                .With("TransactionId", transactionId)
                .With("State", commit->GetPersistentState())
                .With("AuthenticationIdentity", NRpc::GetCurrentAuthenticationIdentity());
        } catch (const std::exception& ex) {
            auto stronglyOrdered = commit->IsStronglyOrderedForCell(SelfCellId_);
            YT_TLOG_EVENT(Logger(), stronglyOrdered ? NLogging::ELogLevel::Fatal : NLogging::ELogLevel::Alert, "Coordinator failure")
                .With("TransactionId", transactionId)
                .With("State", commit->GetPersistentState())
                .With("AuthenticationIdentity", NRpc::GetCurrentAuthenticationIdentity())
                .With(ex);
        }
    }

    void DoCommitStronglyOrderedTransactionAtCoordinator(TTransactionId transactionId)
    {
        auto* commit = FindPersistentCommit(transactionId);
        if (!commit) {
            YT_TLOG_ALERT("Trying to commit strongly ordered transaction with a nonexistent commit")
                .With("TransactionId", transactionId);
            return;
        }

        if (commit->GetCoordinatorPrepareMode() == ETransactionCoordinatorPrepareMode::Late &&
            !RunCoordinatorPrepare(commit))
        {
            return;
        }

        ChangeCommitPersistentState(commit, ECommitState::Commit);
        ChangeCommitTransientState(commit, ECommitState::Commit);

        if (commit->GetCoordinatorCommitMode() == ETransactionCoordinatorCommitMode::Eager ||
            commit->GetCoordinatorPrepareMode() == ETransactionCoordinatorPrepareMode::Late)
        {
            RunCoordinatorCommit(commit);
        }
    }

    TAbort* FindAbort(TTransactionId transactionId)
    {
        auto it = TransientAbortMap_.find(transactionId);
        return it == TransientAbortMap_.end() ? nullptr : &it->second;
    }

    TAbort* CreateAbort(TTransactionId transactionId, TMutationId mutationId)
    {
        auto pair = TransientAbortMap_.emplace(transactionId, TAbort(transactionId, mutationId));
        YT_VERIFY(pair.second);
        return &pair.first->second;
    }

    void SetAbortFailed(TAbort* abort, const TError& error)
    {
        YT_TLOG_DEBUG("Transaction abort failed")
            .With("TransactionId", abort->GetTransactionId())
            .With(error);

        auto responseMessage = CreateErrorResponseMessage(error);
        SetAbortResponse(abort, std::move(responseMessage), /*remember*/ false);
    }

    void SetAbortSucceeded(TAbort* abort)
    {
        YT_TLOG_DEBUG("Transaction abort succeeded")
            .With("TransactionId", abort->GetTransactionId());

        NProto::NTransactionSupervisor::TRspAbortTransaction response;

        auto responseMessage = CreateResponseMessage(response);
        SetAbortResponse(abort, std::move(responseMessage));
    }

    void SetAbortResponse(TAbort* abort, TSharedRefArray responseMessage, bool remember = true)
    {
        auto mutationId = abort->GetMutationId();
        if (mutationId) {
            if (auto setResponseKeeperPromise = ResponseKeeper_->EndRequest(mutationId, responseMessage, remember)) {
                setResponseKeeperPromise();
            }
        }

        abort->SetResponseMessage(std::move(responseMessage));
    }

    void RemoveAbort(TAbort* abort)
    {
        YT_VERIFY(TransientAbortMap_.erase(abort->GetTransactionId()) == 1);
    }

    void TryRemoveAbort(TTransactionId transactionId)
    {
        TransientAbortMap_.erase(transactionId);
    }

    TFuture<std::vector<std::pair<TCellTag, TTimestamp>>> DoGenerateCommitTimestamps(
        TTransactionId transactionId,
        bool inheritCommitTimestamp,
        std::vector<TCellId> participantCellIds)
    {
        YT_ASSERT_THREAD_AFFINITY_ANY();

        TFuture<TTimestamp> asyncCoordinatorTimestamp;
        std::vector<TFuture<std::pair<TCellTag, TTimestamp>>> asyncTimestamps;
        THashSet<TCellTag> timestampProviderCellTags;

        auto generateFor = [&] (TCellId cellId) {
            try {
                auto cellTag = CellTagFromId(cellId);
                if (!timestampProviderCellTags.insert(cellTag).second) {
                    return;
                }

                TFuture<TTimestamp> asyncTimestamp;
                if (inheritCommitTimestamp && cellId != SelfCellId_) {
                    YT_TLOG_DEBUG("Inheriting commit timestamp")
                        .With("TransactionId", transactionId)
                        .With("ParticipantCellId", cellId);
                    YT_VERIFY(asyncCoordinatorTimestamp);
                    asyncTimestamp = asyncCoordinatorTimestamp;
                } else {
                    YT_TLOG_DEBUG("Generating commit timestamp")
                        .With("TransactionId", transactionId)
                        .With("ParticipantCellId", cellId);
                    asyncTimestamp = TimestampProvider_->GenerateTimestamps(1);
                }
                asyncTimestamps.push_back(asyncTimestamp.Apply(BIND([=] (TTimestamp timestamp) {
                    return std::pair(cellTag, timestamp);
                })));
                if (cellId == SelfCellId_ && !asyncCoordinatorTimestamp) {
                    asyncCoordinatorTimestamp = asyncTimestamp;
                }
            } catch (const std::exception& ex) {
                asyncTimestamps.push_back(MakeFuture<std::pair<TCellTag, TTimestamp>>(ex));
            }
        };

        generateFor(SelfCellId_);
        for (auto cellId : participantCellIds) {
            generateFor(cellId);
        }

        return AllSucceeded(asyncTimestamps);
    }

    void GenerateCommitTimestamps(TCommit* commit)
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        auto transactionId = commit->GetTransactionId();

        GetParticipant(SelfCellId_);
        for (auto cellId : commit->ParticipantCellIds()) {
            GetParticipant(cellId);
        }

        BIND(
            &TTransactionSupervisor::DoGenerateCommitTimestamps,
            MakeStrong(this),
            commit->GetTransactionId(),
            commit->GetInheritCommitTimestamp(),
            commit->ParticipantCellIds())
            .AsyncVia(NRpc::TDispatcher::Get()->GetHeavyInvoker())
            .Run()
            .Subscribe(BIND(&TTransactionSupervisor::OnCommitTimestampsGenerated, MakeStrong(this), transactionId)
                .Via(EpochAutomatonInvoker_));
    }

    void OnCommitTimestampsGenerated(
        TTransactionId transactionId,
        const TErrorOr<std::vector<std::pair<TCellTag, TTimestamp>>>& timestampsOrError)
    {
        auto* commit = FindCommit(transactionId);
        if (!commit) {
            YT_TLOG_DEBUG("Commit timestamp generated for a non-existing transaction commit; ignored")
                .With("TransactionId", transactionId);
            return;
        }

        if (!timestampsOrError.IsOK()) {
            // If this is a distributed transaction then it's already prepared at coordinator and
            // at all participants. We _must_ forcefully abort it.
            YT_TLOG_DEBUG("Error generating commit timestamps")
                .With("TransactionId", transactionId)
                .With(timestampsOrError);
            YT_UNUSED_FUTURE(AbortTransaction(transactionId, true));
            return;
        }

        const auto& result = timestampsOrError.Value();

        TTimestampMap commitTimestamps;
        commitTimestamps.Timestamps.insert(commitTimestamps.Timestamps.end(), result.begin(), result.end());

        YT_TLOG_DEBUG("Commit timestamps generated")
            .With("TransactionId", transactionId)
            .With("CommitTimestamps", commitTimestamps);

        if (auto maxAllowedCommitTimestamp = commit->GetMaxAllowedCommitTimestamp()) {
            for (auto [cellTag, commitTimestamp] : result) {
                if (commitTimestamp > maxAllowedCommitTimestamp) {
                    YT_TLOG_DEBUG("Generated commit timestamp exceeds max allowed commit timestamp")
                        .With("TransactionId", transactionId)
                        .With("CellTag", cellTag)
                        .With("CommitTimestamp", commitTimestamp)
                        .With("MaxAllowedCommitTimestamp", maxAllowedCommitTimestamp);
                    YT_UNUSED_FUTURE(AbortTransaction(transactionId, true));
                    return;
                }
            }
        }

        if (commit->GetDistributed()) {
            NTransactionSupervisor::NProto::TReqCoordinatorCommitDistributedTransactionPhaseTwo request;
            ToProto(request.mutable_transaction_id(), transactionId);
            ToProto(request.mutable_commit_timestamps(), commitTimestamps);

            auto mutation = CreateMutation(HydraManager_, request);
            mutation->SetCausalDependency(commit->GetCausalDependency());
            mutation->SetCurrentTraceContext();
            YT_UNUSED_FUTURE(mutation->CommitAndLog(Logger));
        } else {
            NTransactionSupervisor::NProto::TReqCoordinatorCommitSimpleTransaction request;
            ToProto(request.mutable_transaction_id(), transactionId);
            ToProto(request.mutable_mutation_id(), commit->GetMutationId());
            ToProto(request.mutable_commit_timestamps(), commitTimestamps);
            WriteAuthenticationIdentityToProto(&request, commit->AuthenticationIdentity());
            request.set_expected_prepare_signature(commit->ExpectedPrepareSignatures().Coordinator);

            auto mutation = CreateMutation(HydraManager_, request);
            mutation->SetCurrentTraceContext();
            YT_UNUSED_FUTURE(mutation->CommitAndLog(Logger));
        }
    }


    TWrappedParticipantPtr GetParticipant(TCellId cellId)
    {
        TWrappedParticipantPtr participant;
        if (auto it = ParticipantMap_.find(cellId)) {
            participant = it->second;
            if (participant->GetState() == ETransactionParticipantState::Invalidated) {
                YT_TLOG_DEBUG("Invalidated participant unregistered")
                    .With("ParticipantCellId", cellId);
                ParticipantMap_.erase(it);
                participant.Reset();
            }
        }

        if (!participant) {
            participant = New<TWrappedParticipant>(
                cellId,
                Config_,
                TimestampProvider_,
                SelfClockClusterTag_,
                ParticipantProviders_,
                Logger);
            YT_VERIFY(ParticipantMap_.emplace(cellId, participant).second);
            YT_TLOG_DEBUG("Participant registered")
                .With("ParticipantCellId", cellId);
        }

        participant->Touch();

        return participant;
    }

    void OnParticipantCleanup()
    {
        for (auto it = ParticipantMap_.begin(); it != ParticipantMap_.end(); ) {
            auto jt = it++;
            const auto& participant = jt->second;
            if (participant->IsExpired()) {
                YT_TLOG_DEBUG("Participant expired")
                    .With("ParticipantCellId", participant->GetCellId())
                    .With("State", participant->GetState());
                ParticipantMap_.erase(jt);
            }
        }
    }

    void ChangeCommitTransientState(TCommit* commit, ECommitState state, const TError& error = TError())
    {
        if (!IsLeader()) {
            return;
        }

        YT_TLOG_DEBUG("Commit transient state changed")
            .With("TransactionId", commit->GetTransactionId())
            .WithFormat("State", "%v -> %v", commit->GetTransientState(), state);
        commit->SetTransientState(state);
        commit->RespondedCellIds().clear();

        switch (state) {
            case ECommitState::GeneratingCommitTimestamps:
                GenerateCommitTimestamps(commit);
                break;

            case ECommitState::Prepare:
            case ECommitState::CommitTimestampKnown:
            case ECommitState::Commit:
            case ECommitState::Abort:
                SendParticipantRequests(commit);
                break;

            case ECommitState::Aborting: {
                NTransactionSupervisor::NProto::TReqCoordinatorAbortDistributedTransactionPhaseTwo request;
                ToProto(request.mutable_transaction_id(), commit->GetTransactionId());
                ToProto(request.mutable_error(), error);

                auto mutation = CreateMutation(HydraManager_, request);
                mutation->SetCausalDependency(commit->GetCausalDependency());
                mutation->SetCurrentTraceContext();
                YT_UNUSED_FUTURE(mutation->CommitAndLog(Logger));
                break;
            }

            case ECommitState::Finishing: {
                NTransactionSupervisor::NProto::TReqCoordinatorFinishDistributedTransaction request;
                ToProto(request.mutable_transaction_id(), commit->GetTransactionId());

                auto mutation = CreateMutation(HydraManager_, request);
                mutation->SetCausalDependency(commit->GetCausalDependency());
                mutation->SetCurrentTraceContext();
                YT_UNUSED_FUTURE(mutation->CommitAndLog(Logger));
                break;
            }

            default:
                YT_ABORT();
        }
    }

    static TCausalTime GetCurrentCommitCausalTime()
    {
        auto* mutationContext = GetCurrentMutationContext();

        // COMPAT(danilalexeev): Match the zero timestamps loaded from legacy snapshots.
        constexpr TReign TabletReignFixCommitCausalTimeRecovery = 101610;
        constexpr TReign ChaosReignFixCommitCausalTimeRecovery = 300510;
        auto reign = mutationContext->Request().Reign;
        if ((IsTabletReign(reign) && reign < TabletReignFixCommitCausalTimeRecovery) ||
            (IsChaosReign(reign) && reign < ChaosReignFixCommitCausalTimeRecovery))
        {
            return TCausalTime(0);
        }
        return mutationContext->GetCausalTime();
    }

    void ChangeCommitPersistentState(TCommit* commit, ECommitState state)
    {
        commit->SetCausalTime(GetCurrentCommitCausalTime());
        YT_TLOG_DEBUG("Commit persistent state changed")
            .With("TransactionId", commit->GetTransactionId())
            .WithFormat("State", "%v -> %v", commit->GetPersistentState(), state);
        commit->SetPersistentState(state);
    }

    void SendParticipantRequests(TCommit* commit)
    {
        YT_VERIFY(commit->RespondedCellIds().empty());
        for (auto cellId : commit->ParticipantCellIds()) {
            SendParticipantRequest(commit, cellId);
        }
        CheckAllParticipantsResponded(commit);
    }

    void SendParticipantRequest(TCommit* commit, TCellId cellId)
    {
        auto state = commit->GetTransientState();
        if (state != ECommitState::Prepare && commit->IsPrepareOnlyParticipant(cellId)) {
            commit->RespondedCellIds().insert(cellId);
            YT_TLOG_DEBUG("Omitting participant request")
                .With("TransactionId", commit->GetTransactionId())
                .With("ParticipantCellId", cellId)
                .With("State", state);
            return;
        }

        auto participant = GetParticipant(cellId);

        TFuture<TCausalTime> response;
        switch (state) {
            case ECommitState::Prepare:
                response = participant->PrepareTransaction(commit);
                break;

            case ECommitState::CommitTimestampKnown:
                response = participant->RecordCommitTimestamp(commit);
                break;

            case ECommitState::Commit:
                response = participant->CommitTransaction(commit);
                break;

            case ECommitState::Abort:
                response = participant->AbortTransaction(commit);
                break;

            default:
                YT_ABORT();
        }
        response.Subscribe(
            BIND(&TTransactionSupervisor::OnParticipantResponse, MakeWeak(this), commit->GetTransactionId(), state, participant)
                .Via(EpochAutomatonInvoker_));
    }

    bool IsParticipantResponseSuccessful(
        TCommit* commit,
        const TWrappedParticipantPtr& participant,
        const TError& error)
    {
        if (error.IsOK()) {
            return true;
        }

        if (error.FindMatching(NTransactionClient::EErrorCode::NoSuchTransaction) &&
            commit->GetTransientState() != ECommitState::Prepare)
        {
            YT_TLOG_DEBUG("Transaction is missing at participant; still consider this a success")
                .With("TransactionId", commit->GetTransactionId())
                .With("ParticipantCellId", participant->GetCellId())
                .With("State", commit->GetTransientState());
            return true;
        }

        return false;
    }

    bool IsParticipantUp(const TError& error)
    {
        return !IsRetriableError(error);
    }

    void OnParticipantResponse(
        TTransactionId transactionId,
        ECommitState state,
        const TWrappedParticipantPtr& participant,
        const TErrorOr<TCausalTime>& response)
    {
        const TError& error = response;
        if (IsParticipantUp(error)) {
            participant->SetUp();
        } else {
            participant->SetDown(error);
        }

        const auto& participantCellId = participant->GetCellId();

        auto* commit = FindPersistentCommit(transactionId);
        if (!commit) {
            YT_TLOG_DEBUG("Received participant response for a non-existing commit; ignored")
                .With("TransactionId", transactionId)
                .With("ParticipantCellId", participantCellId);
            return;
        }

        if (state != commit->GetTransientState()) {
            YT_TLOG_DEBUG("Received participant response for a commit in wrong state; ignored")
                .With("TransactionId", transactionId)
                .With("ParticipantCellId", participantCellId)
                .With("ExpectedState", state)
                .With("ActualState", commit->GetTransientState());
            return;
        }

        if (response.IsOK()) {
            commit->SetCausalDependency(std::max(commit->GetCausalDependency(), response.Value()));
        }

        if (IsParticipantResponseSuccessful(commit, participant, error)) {
            YT_TLOG_DEBUG("Coordinator observes participant success")
                .With("TransactionId", commit->GetTransactionId())
                .With("ParticipantCellId", participantCellId)
                .With("State", state);

            // NB: Duplicates are fine.
            commit->RespondedCellIds().insert(participantCellId);
            CheckAllParticipantsResponded(commit);
        } else {
            switch (state) {
                case ECommitState::Prepare: {
                    YT_TLOG_DEBUG("Coordinator observes participant failure; will abort")
                        .With("TransactionId", commit->GetTransactionId())
                        .With("ParticipantCellId", participantCellId)
                        .With("State", state)
                        .With(error);
                    auto wrappedError = TError(
                        NTransactionClient::EErrorCode::ParticipantFailedToPrepare,
                        "Participant %v has failed to prepare",
                        participantCellId)
                        .With("participant_cell_id", participantCellId)
                        .With(error);
                    ChangeCommitTransientState(commit, ECommitState::Aborting, wrappedError);
                    break;
                }

                case ECommitState::Commit:
                case ECommitState::Abort:
                case ECommitState::CommitTimestampKnown:
                    YT_TLOG_DEBUG("Coordinator observes participant failure; will retry")
                        .With("TransactionId", commit->GetTransactionId())
                        .With("ParticipantCellId", participantCellId)
                        .With("State", state)
                        .With(error);
                    SendParticipantRequest(commit, participantCellId);
                    break;

                default:
                    YT_TLOG_DEBUG("Coordinator observes participant failure; ignored")
                        .With("TransactionId", commit->GetTransactionId())
                        .With("ParticipantCellId", participantCellId)
                        .With("State", state)
                        .With(error);
                    break;
            }
            return;
        }
    }

    void CheckAllParticipantsResponded(TCommit* commit)
    {
        if (commit->RespondedCellIds().size() == commit->ParticipantCellIds().size()) {
            auto state = commit->GetTransientState();
            if (state != ECommitState::CommitTimestampKnown) {
                ChangeCommitTransientState(commit, GetNewCommitState(state));
            }
        }
    }


    static ECommitState GetNewCommitState(ECommitState state)
    {
        switch (state) {
            case ECommitState::Prepare:
                return ECommitState::GeneratingCommitTimestamps;

            case ECommitState::GeneratingCommitTimestamps:
                return ECommitState::Commit;

            case ECommitState::Commit:
            case ECommitState::Abort:
                return ECommitState::Finishing;

            default:
                YT_ABORT();
        }
    }


    bool ValidateSnapshotVersion(int version) override
    {
        return ValidateSnapshotReign(version);
    }

    int GetCurrentSnapshotVersion() override
    {
        auto reign = GetCurrentReign();
        // This migration only changes tablet and chaos cells. Keep master snapshots readable by older masters.
        if (TypeFromId(SelfCellId_) == EObjectType::MasterCell &&
            reign == static_cast<int>(ETransactionSupervisorReign::FixCommitCausalTimeRecovery))
        {
            return static_cast<int>(ETransactionSupervisorReign::CausalTimestamps);
        }
        return reign;
    }


    void OnLeaderActive() override
    {
        TCompositeAutomatonPart::OnLeaderActive();

        ParticipantCleanupExecutor_ = New<TPeriodicExecutor>(
            EpochAutomatonInvoker_,
            BIND(&TTransactionSupervisor::OnParticipantCleanup, MakeWeak(this)),
            ParticipantCleanupPeriod);
        ParticipantCleanupExecutor_->Start();

        YT_VERIFY(TransientCommitMap_.GetSize() == 0);
        for (auto [transactionId, commit] : PersistentCommitMap_) {
            if (TransactionManager_->ParticipatesInCoordinatorCommitBarrier(transactionId, commit->StrongOrderingTags())) {
                EmplaceOrCrash(CommitBarrierInFlightIds_, transactionId);
            }
            commit->SetCausalDependency(TCausalTime(0));
            ChangeCommitTransientState(commit, commit->GetPersistentState());
        }
    }

    void OnStopLeading() override
    {
        TCompositeAutomatonPart::OnStopLeading();

        if (ParticipantCleanupExecutor_) {
            YT_UNUSED_FUTURE(ParticipantCleanupExecutor_->Stop());
        }
        ParticipantCleanupExecutor_.Reset();

        auto error = TError(NRpc::EErrorCode::Unavailable, "Hydra peer has stopped");

        CommitBarrierInFlightIds_.clear();
        CommitBarrierDeferredIds_.clear();
        if (CommitBarrierDrain_) {
            CommitBarrierDrain_.TrySet(error);
            CommitBarrierDrain_.Reset();
        }

        for (auto [transactionId, commit] : TransientCommitMap_) {
            SetCommitFailed(commit, error);
        }
        TransientCommitMap_.Clear();

        for (auto& [transactionId, abort] : TransientAbortMap_) {
            SetAbortFailed(&abort, error);
        }
        TransientAbortMap_.clear();

        ParticipantMap_.clear();
    }

    void OnAfterSnapshotLoaded() override
    {
        StrongOrderingManager_.ValidateProfilingMetricsConsistency();
    }

    void Clear() override
    {
        TCompositeAutomatonPart::Clear();

        PersistentCommitMap_.Clear();
        TransientCommitMap_.Clear();
        TransientAbortMap_.clear();
        CommitBarrierInFlightIds_.clear();
        CommitBarrierDeferredIds_.clear();
        CommitBarrierDrain_.Reset();
        StrongOrderingManager_.Clear();
    }


    void SaveKeys(TSaveContext& context) const
    {
        PersistentCommitMap_.SaveKeys(context);
    }

    void SaveValues(TSaveContext& context) const
    {
        PersistentCommitMap_.SaveValues(context);
        Save(context, Decommissioned_);
        Save(context, StrongOrderingManager_);

    }

    void LoadKeys(TLoadContext& context)
    {
        PersistentCommitMap_.LoadKeys(context);
    }

    void LoadValues(TLoadContext& context)
    {
        PersistentCommitMap_.LoadValues(context);

        // COMPAT(danilalexeev): Reign 23 persisted causal times before cell mutations had a matching reign.
        auto reign = static_cast<ETransactionSupervisorReign>(context.GetVersion());
        if (reign == ETransactionSupervisorReign::CausalTimestamps && TypeFromId(SelfCellId_) != EObjectType::MasterCell) {
            for (auto [transactionId, commit] : PersistentCommitMap_) {
                commit->SetCausalTime(TCausalTime(0));
            }
        }

        Load(context, Decommissioned_);

        // COMPAT(h0pless): Remove after 26.2.
        if (reign < ETransactionSupervisorReign::StrongOrderingTags) {
            i64 nextStronglyOrderedTransactionSequenceNumber;
            std::map<TTimestamp, int> preparedTransactionsTimestamps;
            std::set<i64> uncommittedTransactionSequenceNumbers;
            THashMap<TTransactionId, i64> transactionIdToSequenceNumber;

            struct TTransactionInfo
            {
                TTransactionId TransactionId;
                TClusterTag CommitTimestampClusterTag;
                bool IsCoordinator;

                void Persist(const TStreamPersistenceContext& context)
                {
                    using NYT::Persist;

                    Persist(context, TransactionId);
                    Persist(context, CommitTimestampClusterTag);
                    Persist(context, IsCoordinator);
                }
            };
            std::map<TTimestamp, TTransactionInfo> readyToCommitTransactions;

            THashMap<TTransactionId, i64> participantStronglyOrderedTransactionsToPrepareTimestamp;
            std::map<TTimestamp, TTransactionInfo> externalReadyToCommitTransactions;
            THashMap<TTransactionId, i64> externalReadyToCommitTransactionToCommitTimestamp;
            THashMap<TTransactionId, ECommitState> stronglyOrderedTransactionToState;
            TTimestamp lastCoordinatorCommitTimestamp;

            Load(context, nextStronglyOrderedTransactionSequenceNumber);
            Load(context, uncommittedTransactionSequenceNumbers);
            Load(context, transactionIdToSequenceNumber);
            Load(context, participantStronglyOrderedTransactionsToPrepareTimestamp);
            Load(context, preparedTransactionsTimestamps);
            Load(context, readyToCommitTransactions);

            Load(context, externalReadyToCommitTransactions);
            Load(context, externalReadyToCommitTransactionToCommitTimestamp);
            Load(context, stronglyOrderedTransactionToState);
            Load(context, lastCoordinatorCommitTimestamp);

            // Trunk validation would break without this check.
            if (GetCurrentSnapshotLoadContext()->ReadOnly) {
                // Read only mode should guarantee that there should be no transactions.
                YT_VERIFY(uncommittedTransactionSequenceNumbers.empty());
                YT_VERIFY(transactionIdToSequenceNumber.empty());
                YT_VERIFY(participantStronglyOrderedTransactionsToPrepareTimestamp.empty());
                YT_VERIFY(preparedTransactionsTimestamps.empty());
                YT_VERIFY(readyToCommitTransactions.empty());
                YT_VERIFY(externalReadyToCommitTransactions.empty());
                YT_VERIFY(externalReadyToCommitTransactionToCommitTimestamp.empty());
                YT_VERIFY(stronglyOrderedTransactionToState.empty());
            }
        } else {
            Load(context, StrongOrderingManager_);
        }
    }
};

DEFINE_REFCOUNTED_TYPE(TTransactionSupervisor)

////////////////////////////////////////////////////////////////////////////////

ITransactionSupervisorPtr CreateTransactionSupervisor(
    TTransactionSupervisorConfigPtr config,
    IInvokerPtr automatonInvoker,
    IHydraManagerPtr hydraManager,
    TCompositeAutomatonPtr automaton,
    IResponseKeeperPtr responseKeeper,
    ITransactionManagerPtr transactionManager,
    TCellId selfCellId,
    TClusterTag selfClockClusterTag,
    ITimestampProviderPtr timestampProvider,
    std::vector<ITransactionParticipantProviderPtr> participantProviders,
    IAuthenticatorPtr authenticator)
{
    return New<TTransactionSupervisor>(
        std::move(config),
        std::move(automatonInvoker),
        std::move(hydraManager),
        std::move(automaton),
        std::move(responseKeeper),
        std::move(transactionManager),
        selfCellId,
        selfClockClusterTag,
        std::move(timestampProvider),
        std::move(participantProviders),
        std::move(authenticator));
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NTransactionSupervisor
