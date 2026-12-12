#include "transaction_finisher.h"

#include "private.h"

#include "config.h"
#include "transaction.h"
#include "transaction_finisher_host.h"
#include "transaction_manager.h"

#include <yt/yt/server/master/cell_master/automaton.h>
#include <yt/yt/server/master/cell_master/config.h>
#include <yt/yt/server/master/cell_master/config_manager.h>
#include <yt/yt/server/master/cell_master/hydra_facade.h>
#include <yt/yt/server/master/cell_master/serialize.h>

#include <yt/yt/server/master/transaction_server/proto/transaction_manager.pb.h>

#include <yt/yt/server/lib/hydra/hydra_manager.h>

#include <yt/yt/server/lib/transaction_server/helpers.h>

#include <yt/yt/core/concurrency/periodic_executor.h>

#include <yt/yt/core/phoenix/type_def.h>
#include <yt/yt/core/phoenix/yson_def.h>

#include <yt/yt/core/rpc/service.h>

#include <yt/yt/core/ytree/virtual.h>

namespace NYT::NTransactionServer {

using namespace NCellMaster;
using namespace NConcurrency;
using namespace NHydra;
using namespace NObjectServer;
using namespace NYTree;

using TEphemeralTransactionPtr = TEphemeralObjectPtr<TTransaction>;
using TWeakTransactionPtr = TWeakObjectPtr<TTransaction>;

namespace {

////////////////////////////////////////////////////////////////////////////////

constinit const auto Logger = TransactionServerLogger;

////////////////////////////////////////////////////////////////////////////////

struct TTransactionIdHash
{
    template <class C>
    size_t operator()(const TObjectPtr<TTransaction, C>& ptr) const
    {
        return THash<TTransactionId>{}(ptr ? ptr->GetId() : NullTransactionId);
    }

    size_t operator()(TTransactionId id) const
    {
        return THash<TTransactionId>{}(id);
    }

    size_t operator()(TTransaction* transaction) const
    {
        return operator()(transaction ? transaction->GetId() : NullTransactionId);
    }
};

struct TTransactionIdIsEqual
{
    template <class C>
    bool operator()(const TObjectPtr<TTransaction, C>& lhs, const TObjectPtr<TTransaction, C>& rhs) const
    {
        return lhs == rhs;
    }

    template <class C>
    bool operator()(const TObjectPtr<TTransaction, C>& lhs, TTransactionId rhs) const
    {
        return (lhs ? lhs->GetId() : NullTransactionId) == rhs;
    }

    template <class C>
    bool operator()(TTransactionId lhs, const TObjectPtr<TTransaction, C>& rhs) const
    {
        return operator()(rhs, lhs);
    }

    template <class C>
    bool operator()(const TObjectPtr<TTransaction, C>& lhs, TTransaction* rhs) const
    {
        return lhs.Get() == rhs;
    }

    template <class C>
    bool operator()(TTransaction* lhs, const TObjectPtr<TTransaction, C>& rhs) const
    {
        return operator()(rhs, lhs);
    }
};

////////////////////////////////////////////////////////////////////////////////

} // namespace

////////////////////////////////////////////////////////////////////////////////

void TTransactionFinishRequestBase::RegisterMetadata(auto&& registrar)
{
    PHOENIX_REGISTER_FIELD(1, AuthenticationIdentity);
    PHOENIX_REGISTER_FIELD(2, MutationId);
}

PHOENIX_DEFINE_TYPE(TTransactionFinishRequestBase);
PHOENIX_DEFINE_YSON_DUMPABLE_TYPE_MIXIN(TTransactionFinishRequestBase);

////////////////////////////////////////////////////////////////////////////////

void TTransactionCommitRequest::RegisterMetadata(auto&& registrar)
{
    registrar.template BaseType<TTransactionFinishRequestBase>();

    PHOENIX_REGISTER_FIELD(1, PrerequisiteTransactionIds);
}

PHOENIX_DEFINE_TYPE(TTransactionCommitRequest);
PHOENIX_DEFINE_YSON_DUMPABLE_TYPE_MIXIN(TTransactionCommitRequest);

////////////////////////////////////////////////////////////////////////////////

void TTransactionAbortRequest::RegisterMetadata(auto&& registrar)
{
    registrar.template BaseType<TTransactionFinishRequestBase>();

    PHOENIX_REGISTER_FIELD(1, Force);
}

PHOENIX_DEFINE_TYPE(TTransactionAbortRequest);
PHOENIX_DEFINE_YSON_DUMPABLE_TYPE_MIXIN(TTransactionAbortRequest);

////////////////////////////////////////////////////////////////////////////////

void TTransactionExpirationRequest::RegisterMetadata(auto&& /*registrar*/)
{ }

PHOENIX_DEFINE_TYPE(TTransactionExpirationRequest);
PHOENIX_DEFINE_YSON_DUMPABLE_TYPE_MIXIN(TTransactionExpirationRequest);

////////////////////////////////////////////////////////////////////////////////

namespace {

////////////////////////////////////////////////////////////////////////////////

NLogging::TLoggingTagList MakeFinishRequestTags(const TTransactionFinishRequest& request)
{
    return Visit(request,
        [] (const TTransactionCommitRequest& request) {
            return NLogging::TLoggingTagList()
                .With("RequestKind", "Commit")
                .With("PrerequisiteTransactionIds", request.PrerequisiteTransactionIds)
                .With("MutationId", request.MutationId)
                .With("AuthenticationIdentity", request.AuthenticationIdentity);
        },
        [] (const TTransactionAbortRequest& request) {
            return NLogging::TLoggingTagList()
                .With("RequestKind", "Abort")
                .With("Force", request.Force)
                .With("MutationId", request.MutationId)
                .With("AuthenticationIdentity", request.AuthenticationIdentity);
        },
        [] (const TTransactionExpirationRequest& /*request*/) {
            return NLogging::TLoggingTagList()
                .With("RequestKind", "Expiration");
        });
}

[[nodiscard]] bool CheckTransaction(
    TTransaction* transaction,
    TStringBuf actionDescription,
    const NLogging::TLoggingTagList& tags)
{
    if (!IsObjectAlive(transaction)) {
        YT_TLOG_ALERT("Attempted to act on a non-alive transaction")
            .With("Action", actionDescription)
            .With("TransactionId", GetObjectId(transaction))
            .With(tags);
        return false;
    }
    if (transaction->IsCypressTransaction() && transaction->IsForeign()) {
        YT_TLOG_ALERT("Attempted to act on a foreign Cypress transaction")
            .With("Action", actionDescription)
            .With("TransactionId", GetObjectId(transaction))
            .With(tags);
        return false;
    }

    return true;
}

[[nodiscard]] bool CheckTransaction(
    TTransaction* transaction,
    TStringBuf actionDescription)
{
    return CheckTransaction(transaction, actionDescription, {});
}

////////////////////////////////////////////////////////////////////////////////

class TRetryQueue
{
public:
    explicit TRetryQueue(TStringBuf action)
        : Action_(action)
    { }

    struct TEnqueueResult
    {
        TInstant Deadline;
        std::optional<int> InvocationIndex;
    };

    //! If retry count is exceeded returns invocation index for #transaction.
    std::optional<TEnqueueResult> Enqueue(TTransaction* transaction)
    {
        YT_ASSERT(transaction);

        auto it = Transactions_.find(transaction);
        if (it == Transactions_.end()) {
            YT_TLOG_ALERT("Attempted to enqueue non-registered transaction")
                .With("Action", Action_)
                .With("TransactionId", GetObjectId(transaction));
            return std::nullopt;
        }

        auto& transactionInfo = it->second;
        if (transactionInfo.QueueIterator) {
            YT_TLOG_ALERT("Attempted to enqueue already enqueued transaction")
                .With("Action", Action_)
                .With("TransactionId", GetObjectId(transaction));
            return std::nullopt;
        }

        auto& backoffStrategy = transactionInfo.BackoffStrategy;
        auto next = backoffStrategy.Next();
        auto deadline = TInstant::Now() + backoffStrategy.GetBackoff();
        transactionInfo.QueueIterator = Queue_.emplace(
            deadline,
            TEphemeralTransactionPtr(transaction));
        return TEnqueueResult{
            deadline,
            next ? std::nullopt : std::optional(backoffStrategy.GetInvocationIndex()),
        };
    }

    TTransaction* Dequeue()
    {
        if (Queue_.empty()) {
            YT_TLOG_ALERT("Attempted to dequeue transaction from empty queue")
                .With("Action", Action_);
            return nullptr;
        }

        auto* transaction = Queue_.begin()->second.Get();
        auto finally = Finally([&] {
            Queue_.erase(Queue_.begin());
        });

        YT_ASSERT(transaction);
        auto it = Transactions_.find(transaction);
        if (it == Transactions_.end()) {
            YT_TLOG_ALERT("Transaction queue is broken: dequeued transaction is not registered")
                .With("Action", Action_)
                .With("TransactionId", GetObjectId(transaction));
            return nullptr;
        }
        auto& queueIterator = it->second.QueueIterator;
        if (!queueIterator) {
            YT_TLOG_ALERT("Transaction queue is broken: dequeued transaction has not registered queue iterator")
                .With("Action", Action_)
                .With("TransactionId", GetObjectId(transaction));
            return nullptr;
        }
        if (*queueIterator != Queue_.begin()) {
            YT_TLOG_ALERT("Transaction queue is broken: dequeued transaction has invalid queue iterator")
                .With("Action", Action_)
                .With("TransactionId", GetObjectId(transaction));
            return nullptr;
        }

        queueIterator.reset();
        return transaction;
    }

    std::optional<TInstant> CanDequeue() const
    {
        if (!Queue_.empty() && Queue_.begin()->first < TInstant::Now()) {
            return Queue_.begin()->first;
        }
        return std::nullopt;
    }

    void Add(TTransaction* transaction, const TExponentialBackoffOptions& retryOptions)
    {
        YT_ASSERT(transaction);

        if (!Transactions_.emplace(
            TEphemeralTransactionPtr(transaction),
            TTransactionInfo{.BackoffStrategy = TBackoffStrategy(retryOptions)}).second)
        {
            YT_TLOG_ALERT("Transaction registered twice")
                .With("Action", Action_)
                .With("TransactionId", GetObjectId(transaction));
        }
    }

    void Remove(TTransaction* transaction)
    {
        YT_ASSERT(transaction);

        auto it = Transactions_.find(transaction);
        if (it == Transactions_.end()) {
            return;
        }

        if (auto queueIt = it->second.QueueIterator) {
            Queue_.erase(*queueIt);
        }
        Transactions_.erase(it);
    }

    bool Contains(TTransaction* transaction) const
    {
        YT_ASSERT(transaction);

        return Transactions_.contains(transaction);
    }

    int Size() const
    {
        return std::ssize(Transactions_);
    }

    void Clear()
    {
        Transactions_.clear();
        Queue_.clear();
    }

    // Used in Orchid implementation.

    void ListKeys(std::vector<std::string>* result, i64 limit) const
    {
        for (const auto& [transaction, info] : Transactions_) {
            if (std::ssize(*result) >= limit) {
                break;
            }

            if (!IsObjectAlive(transaction)) {
                continue;
            }

            result->push_back(ToString(transaction->GetId()));
        }
    }

    bool Contains(TTransactionId transactionId) const
    {
        return Transactions_.contains(transactionId);
    }

private:
    const TStringBuf Action_;

    using TQueue = std::multimap<TInstant, TEphemeralTransactionPtr>;
    using TQueueIterator = typename TQueue::iterator;

    struct TTransactionInfo
    {
        TBackoffStrategy BackoffStrategy;
        std::optional<TQueueIterator> QueueIterator;
    };
    THashMap<TEphemeralTransactionPtr, TTransactionInfo, TTransactionIdHash, TTransactionIdIsEqual> Transactions_;
    TQueue Queue_;
};

////////////////////////////////////////////////////////////////////////////////

} // namespace

////////////////////////////////////////////////////////////////////////////////

class TTransactionFinisher
    : public ITransactionFinisher
    , public TMasterAutomatonPart
{
public:
    explicit TTransactionFinisher(TBootstrap* bootstrap)
        : TMasterAutomatonPart(bootstrap, EAutomatonThreadQueue::TransactionFinisher)
        , OrchidService_(New<TTransactionFinisherOrchidService>(MakeWeak(this))
            ->Via(Bootstrap_->GetHydraFacade()->GetGuardedAutomatonInvoker(EAutomatonThreadQueue::TransactionFinisher)))
        , LeasesRevocationQueue_("lease revocation")
        , FinishQueue_("finish")
    {
        RegisterSaver(
            ESyncSerializationPriority::Values,
            "TransactionFinisher",
            BIND_NO_PROPAGATE(&TTransactionFinisher::Save, Unretained(this)));
        RegisterLoader(
            "TransactionFinisher",
            BIND_NO_PROPAGATE(&TTransactionFinisher::Load, Unretained(this)));
    }

    void Initialize() override
    {
        const auto& transactionManager = Bootstrap_->GetTransactionManager();
        transactionManager->SubscribeTransactionCommitted(BIND_NO_PROPAGATE(
            &TTransactionFinisher::OnTransactionFinished,
            MakeWeak(this),
            /*abort*/ false));
        transactionManager->SubscribeTransactionAborted(BIND_NO_PROPAGATE(
            &TTransactionFinisher::OnTransactionFinished,
            MakeWeak(this),
            /*abort*/ true));

        const auto& configManager = Bootstrap_->GetConfigManager();
        configManager->SubscribeConfigChanged(BIND_NO_PROPAGATE(
            &TTransactionFinisher::OnDynamicConfigChanged,
            MakeWeak(this)));
    }

    void BeginRequest(
        const NRpc::IServiceContextPtr& context,
        TTransaction* transaction) override
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);
        YT_VERIFY(IsLeader());

        auto requestTags = NLogging::TLoggingTagList()
            .With("RequestId", context->GetRequestId())
            .With("Method", context->GetMethod());
        if (!CheckTransaction(transaction, "BeginFinishRequest", requestTags) ||
            transaction->GetPersistentState() != ETransactionState::Active ||
            FinishQueue_.Contains(transaction))
        {
            return;
        }

        auto& activeRequests = ActiveRequests_[transaction];
        activeRequests.insert(context->GetRequestId());
        auto requestCount = std::ssize(activeRequests);

        context->SubscribeCanceled(BIND([
            this, this_ = MakeStrong(this), transaction = TEphemeralTransactionPtr(transaction), requestId = context->GetRequestId()
        ] (const TError& error) mutable {
            OnActiveRequestFinished(requestId, std::move(transaction), error);
        }).Via(EpochAutomatonInvoker_));
        context->SubscribeReplied(BIND([
            this, this_ = MakeStrong(this), transaction = TEphemeralTransactionPtr(transaction), requestId = context->GetRequestId()
        ] () mutable {
            OnActiveRequestFinished(requestId, std::move(transaction), {});
        }).Via(EpochAutomatonInvoker_));

        YT_TLOG_DEBUG("Active transaction finish request registered")
            .With("RequestId", context->GetRequestId())
            .With("TransactionId", transaction->GetId())
            .With("Method", context->GetMethod())
            .With("ActiveRequestCount", requestCount);
    }

    void PersistRequest(
        TTransaction* transaction,
        const TTransactionFinishRequest& request,
        bool update) override
    {
        YT_VERIFY(HasMutationContext());

        if (!CheckTransaction(transaction, "PersistFinishRequest", MakeFinishRequestTags(request))) {
            return;
        }

        auto leasesState = transaction->GetTransactionLeasesState();
        if (leasesState == ETransactionLeasesState::Active) {
            YT_TLOG_ALERT("Attempted to persist finish request for foreign Cypress transaction before lease revocation")
                .With("TransactionId", transaction->GetId())
                .With("LeasesState", leasesState)
                .With(MakeFinishRequestTags(request));
            return;
        }

        auto [it, inserted] = Requests_.emplace(TWeakTransactionPtr(transaction), request);
        if (!inserted) {
            if (!update) {
                YT_TLOG_DEBUG("Transaction finish request was already persisted")
                    .With("TransactionId", transaction->GetId())
                    .With("LeasesState", leasesState)
                    .With(MakeFinishRequestTags(it->second));
                return;
            }

            it->second = request;
        }

        YT_TLOG_DEBUG("Transaction finish request stored")
            .With("Inserted", inserted)
            .With("TransactionId", transaction->GetId())
            .With("LeasesState", leasesState)
            .With(MakeFinishRequestTags(request));

        if (inserted && IsLeader()) {
            auto activeRequestCount = GetActiveRequestCount(transaction);
            if (activeRequestCount == 0) {
                ScheduleFinish(transaction);
            } else {
                YT_TLOG_DEBUG("Transaction still has active request count")
                    .With("TransactionId", transaction->GetId())
                    .With("ActiveRequestCount", activeRequestCount);
            }
        }
    }

    void ScheduleExpiredTransactionLeaseRevocation(TTransaction* transaction) override
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);
        YT_VERIFY(IsLeader());

        if (!CheckTransaction(transaction, "ScheduleExpiredTransactionLeasesRevocation")) {
            return;
        }

        if (transaction->GetPersistentState() != ETransactionState::Active) {
            return;
        }

        LeasesRevocationQueue_.Add(transaction, GetDynamicConfig()->Retries);
        RevokeLeasesForExpiredTransaction(transaction);

        YT_TLOG_DEBUG("Lease revocation for expired transaction scheduled")
            .With("TransactionId", transaction->GetId());
    }

    TFuture<void> EndRequestAndGetFailedCommitCompletionFuture(
        NRpc::TRequestId requestId,
        TTransactionId transactionId) override
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);
        YT_VERIFY(IsLeader());

        const auto& transactionManager = Bootstrap_->GetTransactionManager();
        auto* transaction = transactionManager->FindTransaction(transactionId);
        if (!IsObjectAlive(transaction) ||
            transaction->GetPersistentState() != ETransactionState::Active)
        {
            return MakeFuture(CreateNoSuchTransactionError(transactionId));
        }

        if (!Requests_.contains(transaction)) {
            return OKFuture;
        }

        // NB: active request has to be unregistered to allow transaction to be
        // aborted by transaction finisher.
        if (auto it = ActiveRequests_.find(transaction); it != ActiveRequests_.end()) {
            // NB: request may be not registered if lease revocation was already
            // started by someone else.
            if (it->second.erase(requestId) == 1) {
                YT_TLOG_DEBUG("Active transaction finish request unregistered due to commit failure")
                    .With("RequestId", requestId)
                    .With("TransactionId", transactionId)
                    .With("ActiveRequestCount", it->second.size());
            }
        }

        auto it = FailedCommitCompletionPromises_.find(transaction);
        if (it == FailedCommitCompletionPromises_.end()) {
            it = EmplaceOrCrash(FailedCommitCompletionPromises_, TEphemeralTransactionPtr(transaction), NewPromise<void>());
        }

        auto activeRequestCount = GetActiveRequestCount(transaction);
        YT_TLOG_DEBUG("Active transaction finish request unregistered because of commit failure")
            .With("RequestId", requestId)
            .With("TransactionId", transactionId)
            .With("ActiveRequestCount", activeRequestCount);

        if (activeRequestCount == 0) {
            // Transaction finish may be already scheduled in this case:
            // 1. Commit request was failed with retriable Sequoia error,
            //    tx finish was scheduled;
            // 2. Commit was retried by client, but error happened in commit
            //    mutation. After that
            //    EndRequestAndGetFailedCommitCompletionFuture() was called but
            //    tx finish from step (1) is still in queue.
            if (!FinishQueue_.Contains(transaction)) {
                ScheduleFinish(transaction);
            }
        }

        return it->second.ToFuture().ToUncancelable();
    }

    void OnProfiling(NProfiling::TSensorBuffer* buffer) override
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        if (IsLeader()) {
            buffer->AddGauge("/transaction_finisher/finish_queue_size", FinishQueue_.Size());
            buffer->AddGauge("/transaction_finisher/lease_revocation_queue_size", LeasesRevocationQueue_.Size());
            buffer->AddGauge("/transaction_finisher/persisted_request_count", Requests_.size());
        }
    }

    IYPathServicePtr GetOrchidService() override
    {
        return OrchidService_;
    }

private:
    DECLARE_THREAD_AFFINITY_SLOT(AutomatonThread);

    const IYPathServicePtr OrchidService_;

    TPeriodicExecutorPtr Executor_;

    TRetryQueue LeasesRevocationQueue_;

    TRetryQueue FinishQueue_;

    THashMap<TEphemeralTransactionPtr, THashSet<NRpc::TRequestId>> ActiveRequests_;

    THashMap<TEphemeralTransactionPtr, TPromise<void>> FailedCommitCompletionPromises_;

    // Persistent.
    THashMap<TWeakTransactionPtr, TTransactionFinishRequest, TTransactionIdHash, TTransactionIdIsEqual> Requests_;

    class TTransactionFinisherOrchidService
        : public TVirtualMapBase
    {
    public:
        explicit TTransactionFinisherOrchidService(TWeakPtr<TTransactionFinisher> owner)
            : Owner_(std::move(owner))
        { }

        std::vector<std::string> GetKeys(i64 limit) const override
        {
            auto owner = Owner_.Lock();
            if (!owner) {
                return {};
            }

            std::vector<std::string> keys;
            keys.reserve(std::min<i64>(limit, owner->Requests_.size()));
            for (const auto& [transaction, request] : owner->Requests_) {
                if (std::ssize(keys) >= limit) {
                    break;
                }
                if (IsObjectAlive(transaction)) {
                    keys.push_back(ToString(transaction->GetId()));
                }
            }

            owner->LeasesRevocationQueue_.ListKeys(&keys, limit);

            SortUnique(keys);

            return keys;
        }

        i64 GetSize() const override
        {
            auto owner = Owner_.Lock();
            return owner ? owner->Requests_.size()  + owner->LeasesRevocationQueue_.Size() : 0;
        }

        IYPathServicePtr FindItemService(const std::string& key) const override
        {
            auto transactionId = TTransactionId::FromString(key);

            auto owner = Owner_.Lock();
            if (!owner) {
                return nullptr;
            }

            bool transactionFound = false;
            bool requestPersisted = false;

            if (owner->Requests_.contains(transactionId)) {
                transactionFound = true;
                requestPersisted = true;
            } else if (owner->LeasesRevocationQueue_.Contains(transactionId)) {
                transactionFound = true;
            }

            if (!transactionFound) {
                return nullptr;
            }

            return ConvertToNode(BIND([requestPersisted] (NYson::IYsonConsumer* consumer) {
                BuildYsonFluently(consumer)
                    .BeginMap()
                        .Item("phase")
                            .Value(requestPersisted ? "finish" : "lease_revocation")
                    .EndMap();
            }));
        }

    private:
        const TWeakPtr<TTransactionFinisher> Owner_;
    };

    void ScheduleFinish(TTransaction* transaction)
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);
        YT_VERIFY(IsLeader());

        if (!CheckTransaction(transaction, "ScheduleFinish")) {
            return;
        }

        auto leasesState = transaction->GetTransactionLeasesState();
        if (leasesState == ETransactionLeasesState::Active) {
            YT_TLOG_ALERT("Attempted to schedule transaction finish with active leases")
                .With("TransactionId", transaction->GetId());
            return;
        }

        if (!Requests_.contains(transaction)) {
            YT_TLOG_ALERT("Attempted to schedule unregistered transaction finish")
                .With("TransactionId", transaction->GetId());
            return;
        }

        if (auto activeRequestCount = GetActiveRequestCount(transaction)) {
            YT_TLOG_ALERT("Attempted to schedule transaction finish until its active requests are finished")
                .With("TransactionId", transaction->GetId())
                .With("ActiveRequestCount", activeRequestCount);
            return;
        }

        FinishQueue_.Add(transaction, GetDynamicConfig()->Retries);

        if (transaction->GetTransactionLeasesState() == ETransactionLeasesState::Revoked) {
            EnqueueFinish(transaction);
        } else {
            YT_TLOG_DEBUG("Delaying transaction finish until lease revocation")
                .With("TransactionId", transaction->GetId());

            transaction->LeasesRevokedPromise().ToFuture().ToUncancelable().Subscribe(BIND([
                this, this_ = MakeStrong(this), transaction = TEphemeralTransactionPtr(transaction)
            ] (const TError& error) {
                if (!error.IsOK()) {
                    return;
                }

                if (IsObjectAlive(transaction) && transaction->GetPersistentState() == ETransactionState::Active) {
                    EnqueueFinish(transaction.Get());
                }
            }).Via(EpochAutomatonInvoker_));
        }
    }

    NLogging::ELogLevel GetLogLevelForTooManyRetries(const TError& error)
    {
        YT_ASSERT(!error.IsOK());

        if (GetDynamicConfig()->AlertOnTooManyRetries &&
            !NRpc::IsRetriableError(error) &&
            !error.FindMatching(NSequoiaClient::EErrorCode::SequoiaRetriableError))
        {
            return NLogging::ELogLevel::Alert;
        }

        return NLogging::ELogLevel::Warning;
    }

    void EnqueueRevocation(TTransaction* transaction, const TError& error)
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);
        YT_VERIFY(IsLeader());

        if (!CheckTransaction(transaction, "EnqueueLeasesRevocation")) {
            return;
        }

        if (transaction->GetPersistentState() != ETransactionState::Active) {
            YT_TLOG_ALERT("Attempted to enqueue leases revocation for non-active Cypress transaction")
                .With("TransactionId", transaction->GetId())
                .With("PersistentState", transaction->GetPersistentState());
            return;
        }

        if (transaction->GetTransactionLeasesState() != ETransactionLeasesState::Active) {
            YT_TLOG_ALERT("Attempted to enqueue leases revocation after leases revocation is already started")
                .With("TrasactionId", transaction->GetId())
                .With("LeasesState", transaction->GetTransactionLeasesState());
            return;
        }

        auto enqueueResult = LeasesRevocationQueue_.Enqueue(transaction);
        if (!enqueueResult) {
            return;
        }
        auto [deadline, invocationIndex] = *enqueueResult;

        if (invocationIndex) {
            YT_TLOG_EVENT(Logger, GetLogLevelForTooManyRetries(error), "Too many attempts to revoke transaction leases")
                .With("TransactionId", transaction->GetId())
                .With("RetryCount", *invocationIndex)
                .With("LastError", error);
        }

        YT_TLOG_DEBUG("Transaction leases revocation enqueued")
            .With("TransactionId", transaction->GetId())
            .With("Deadline", deadline);
    }

    void EnqueueFinish(TTransaction* transaction, const TError& error = {})
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);
        YT_VERIFY(IsLeader());

        if (!CheckTransaction(transaction, "EnqueueFinish")) {
            return;
        }

        if (transaction->GetPersistentState() != ETransactionState::Active) {
            YT_TLOG_DEBUG("Attempted to enqueue transaction finish for non-active transaction")
                .With("TransactionId", transaction->GetId())
                .With("PersistentState", transaction->GetPersistentState());
            return;
        }

        if (transaction->GetTransactionLeasesState() != ETransactionLeasesState::Revoked) {
            YT_TLOG_ALERT("Attempted to enqueue transaction finish until its leases are revoked")
                .With("TransactionId", transaction->GetId())
                .With("LeasesState", transaction->GetPersistentState());
            return;
        }

        auto enqueueResult = FinishQueue_.Enqueue(transaction);
        if (!enqueueResult) {
            return;
        }
        auto [deadline, invocationIndex] = *enqueueResult;

        if (invocationIndex) {
            YT_TLOG_EVENT(Logger, GetLogLevelForTooManyRetries(error), "Too many attempts to finish transaction")
                .With("TransactionId", transaction->GetId())
                .With("RetryCount", *invocationIndex)
                .With("LastError", error);
        }

        YT_TLOG_DEBUG("Transaction finish enqueued")
            .With("TransactionId", transaction->GetId())
            .With("Deadline", deadline);
    }

    void OnActiveRequestFinished(NRpc::TRequestId requestId, TEphemeralTransactionPtr transaction, const TError& error)
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);
        YT_VERIFY(IsLeader());
        YT_ASSERT(transaction);

        if (!IsObjectAlive(transaction) || transaction->GetPersistentState() != ETransactionState::Active) {
            YT_TLOG_DEBUG("Active transaction finish request unregistered; transaction is neither alive nor active")
                .With("RequestId", requestId)
                .With("TransactionId", GetObjectId(transaction))
                .With(error);
            YT_ASSERT(!ActiveRequests_.contains(transaction));
            YT_ASSERT(!FinishQueue_.Contains(transaction.Get()));
            YT_ASSERT(!Requests_.contains(transaction.Get()));
            return;
        }

        auto it = ActiveRequests_.find(transaction);
        if (it == ActiveRequests_.end()) {
            YT_TLOG_ALERT("No active request count found for active transaction")
                .With("TransactionId", transaction->GetId());
            return;
        }

        auto& activeRequests = it->second;

        if (activeRequests.erase(requestId) != 1) {
            // Request is already unregistered (e.g. because of commit failure).
            return;
        }

        YT_TLOG_DEBUG("Active transaction finish request unregistered")
            .With("RequestId", requestId)
            .With("TransactionId", transaction->GetId())
            .With("ActiveRequestCount", activeRequests.size());

        if (!activeRequests.empty()) {
            return;
        }

        if (Requests_.contains(transaction.Get())) {
            ScheduleFinish(transaction.Get());
        }
    }

    void OnTransactionFinished(bool abort, TTransaction* transaction)
    {
        YT_VERIFY(HasMutationContext());

        Requests_.erase(transaction);

        if (IsLeader()) {
            ActiveRequests_.erase(transaction);
            FinishQueue_.Remove(transaction);
            LeasesRevocationQueue_.Remove(transaction);

            auto it = FailedCommitCompletionPromises_.find(transaction);
            if (it != FailedCommitCompletionPromises_.end()) {
                it->second.TrySet(abort ? TError{} : CreateNoSuchTransactionError(transaction->GetId()));
                FailedCommitCompletionPromises_.erase(it);
            }
        }
    }

    void OnLeasesRevocationFinished(TEphemeralTransactionPtr transaction, const TError& error)
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);
        YT_VERIFY(IsLeader());

        if (error.IsOK() &&
            IsObjectAlive(transaction) &&
            transaction->GetTransactionLeasesState() == ETransactionLeasesState::Revoked &&
            LeasesRevocationQueue_.Contains(transaction.Get()))
        {
            LeasesRevocationQueue_.Remove(transaction.Get());
            return;
        }

        if (!IsObjectAlive(transaction) ||
            transaction->GetPersistentState() != ETransactionState::Active ||
            transaction->GetTransactionLeasesState() != ETransactionLeasesState::Active)
        {
            return;
        }

        if (!LeasesRevocationQueue_.Contains(transaction.Get())) {
            return;
        }

        if (error.IsOK()) {
            return;
        }

        YT_TLOG_DEBUG("Retrying transaction leases revocation")
            .With("TransactionId", transaction->GetId())
            .With(error);
        EnqueueRevocation(transaction.Get(), error);
    }

    void RevokeLeasesForExpiredTransaction(TTransaction* transaction)
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);
        YT_VERIFY(IsLeader());

        NTracing::TTraceContextGuard traceGuard(NTracing::GetOrCreateTraceContext("TransactionLeasesRevocation"));

        auto* transactionFinisherHost = GetTransactionFinisherHost();
        transactionFinisherHost->RevokeLeasesForExpiredTransaction(transaction)
            .Subscribe(BIND([
                this, this_ = MakeStrong(this), transaction = TEphemeralTransactionPtr(transaction)
            ] (const TError& error) mutable {
                OnLeasesRevocationFinished(std::move(transaction), error);
            }).Via(EpochAutomatonInvoker_));
    }

    void OnScanRevocation(TTransaction* transaction)
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);
        YT_VERIFY(IsLeader());

        if (!IsObjectAlive(transaction) ||
            transaction->GetPersistentState() != ETransactionState::Active ||
            transaction->GetTransactionLeasesState() != ETransactionLeasesState::Active)
        {
            YT_TLOG_DEBUG("Transaction leases revocation is not needed anymore")
                .With("TransactionId", transaction->GetId())
                .With("TransactionState", transaction->GetPersistentState())
                .With("LeasesState", transaction->GetTransactionLeasesState());
            LeasesRevocationQueue_.Remove(transaction);
        }

        RevokeLeasesForExpiredTransaction(transaction);
    }

    void OnScanFinish(TTransaction* transaction)
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);
        YT_VERIFY(IsLeader());

        NTracing::TTraceContextGuard traceGuard(NTracing::GetOrCreateTraceContext("TransactionFinish"));

        if (!CheckTransaction(transaction, "DequeueFinish")) {
            return;
        }

        auto it = Requests_.find(transaction);
        if (it == Requests_.end()) {
            YT_TLOG_ALERT("Transaction finish queue contains non-persisted transaction finish request")
                .With("TransactionId", transaction->GetId());
            return;
        }
        const auto& finishRequest = it->second;

        YT_TLOG_DEBUG("Trying to finish transaction without leases")
            .With("TransactionId", transaction->GetId());

        auto* transactionFinisherHost = GetTransactionFinisherHost();
        Visit(finishRequest,
            [&] (const TTransactionCommitRequest& request) {
                return transactionFinisherHost->MaybeCommitTransactionWithoutLeaseRevocation(
                    transaction,
                    request.MutationId,
                    request.AuthenticationIdentity,
                    request.PrerequisiteTransactionIds);
            },
            [&] (const TTransactionAbortRequest& request) {
                return transactionFinisherHost->MaybeAbortTransactionWithoutLeaseRevocation(
                    transaction,
                    request.MutationId,
                    request.AuthenticationIdentity,
                    request.Force);
            },
            [&] (const TTransactionExpirationRequest& /*request*/) {
                return transactionFinisherHost->MaybeAbortExpiredTransactionWithoutLeaseRevocation(transaction);
            })
            .Subscribe(BIND([
                this, this_ = MakeStrong(this), transaction = TEphemeralTransactionPtr(transaction)
            ] (const TError& error) mutable {
                OnTransactionFinishFinished(std::move(transaction), error);
            }).Via(EpochAutomatonInvoker_));
    }

    void OnScan()
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);
        YT_VERIFY(IsLeader());

        const auto& hydraManager = Bootstrap_->GetHydraFacade()->GetHydraManager();
        if (hydraManager->GetReadOnly()) {
            return;
        }

        int scannedTransactionsCount = 0;
        const auto maxTransactionsPerScan = GetDynamicConfig()->MaxTransactionsPerScan;

        while (scannedTransactionsCount < maxTransactionsPerScan && (FinishQueue_.CanDequeue() || LeasesRevocationQueue_.CanDequeue())) {
            ++scannedTransactionsCount;

            auto finishDeadline = FinishQueue_.CanDequeue();
            auto revocationDeadline = LeasesRevocationQueue_.CanDequeue();

            if (revocationDeadline.value_or(TInstant::Max()) < finishDeadline.value_or(TInstant::Max())) {
                OnScanRevocation(LeasesRevocationQueue_.Dequeue());
            } else {
                OnScanFinish(FinishQueue_.Dequeue());
            }
        }

        YT_TLOG_DEBUG("Transaction finisher finished its iteration")
            .With("ScannedTransactionCount", scannedTransactionsCount);
    }

    void OnTransactionFinishFinished(
        TEphemeralTransactionPtr transaction,
        const TError& error)
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);
        YT_VERIFY(IsLeader());

        if (error.IsOK()) {
            return;
        }

        if (!IsObjectAlive(transaction) ||
            transaction->GetPersistentState() != ETransactionState::Active)
        {
            return;
        }

        if (!FinishQueue_.Contains(transaction.Get())) {
            return;
        }

        YT_TLOG_DEBUG("Retrying transaction finish")
            .With("TransactionId", transaction->GetId())
            .With(error);
        EnqueueFinish(transaction.Get(), error);
    }

    void OnDynamicConfigChanged(TDynamicClusterConfigPtr oldConfig)
    {
        auto oldPeriod = oldConfig->TransactionManager->TransactionFinisher->ScanPeriod;
        auto newPeriod = GetDynamicConfig()->ScanPeriod;
        if (IsLeader() && oldPeriod != newPeriod) {
            Executor_->SetPeriod(GetDynamicConfig()->ScanPeriod);
            if (oldPeriod > newPeriod) {
                Executor_->ScheduleOutOfBand();
            }
        }
    }

    int GetActiveRequestCount(TTransaction* transaction)
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        auto it = ActiveRequests_.find(transaction);
        if (it == ActiveRequests_.end()) {
            return 0;
        }
        return std::ssize(it->second);
    }

    ITransactionFinisherHost* GetTransactionFinisherHost()
    {
        return Bootstrap_->GetTransactionManager().Get();
    }

    const TTransactionFinisherConfigPtr& GetDynamicConfig()
    {
        return Bootstrap_->GetDynamicConfig()->TransactionManager->TransactionFinisher;
    }

    void Save(NCellMaster::TSaveContext& context)
    {
        NYT::Save(context, Requests_);
    }

    void Load(NCellMaster::TLoadContext& context)
    {
        NYT::Load(context, Requests_);
    }

    // TMasterAutomatonPart implementation.

    void OnLeaderActive() override
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);
        YT_VERIFY(IsLeader());

        for (const auto& [transaction, request] : Requests_) {
            if (!IsObjectAlive(transaction)) {
                YT_TLOG_ALERT("Found persisted finish request for non-alive transaction")
                    .With("TransactionId", transaction->GetId())
                    .With(MakeFinishRequestTags(request));
                continue;
            }

            YT_TLOG_DEBUG("Found persisted finish request for alive transation")
                .With("TransactionId", transaction->GetId())
                .With(MakeFinishRequestTags(request));

            switch (transaction->GetTransactionLeasesState()) {
                case ETransactionLeasesState::Active:
                    YT_TLOG_ALERT("Unexpected transaction leases state after persisting transaction finish request")
                        .With("TransactionId", transaction->GetId())
                        .With("LeasesState", transaction->GetTransactionLeasesState())
                        .With(MakeFinishRequestTags(request));
                    break;
                case ETransactionLeasesState::Revoking:
                case ETransactionLeasesState::Revoked:
                    ScheduleFinish(transaction.Get());
                    break;
            }
        }

        Executor_ = New<TPeriodicExecutor>(
            EpochAutomatonInvoker_,
            BIND_NO_PROPAGATE(&TTransactionFinisher::OnScan, MakeWeak(this)),
            GetDynamicConfig()->ScanPeriod);
        Executor_->Start();
    }

    void OnStopLeading() override
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        ActiveRequests_.clear();
        LeasesRevocationQueue_.Clear();
        FinishQueue_.Clear();

        if (Executor_) {
            YT_UNUSED_FUTURE(Executor_->Stop());
            Executor_.Reset();
        }

        auto error = TError(NRpc::EErrorCode::Unavailable, "Hydra peer has stopped");
        for (auto& [transaction, finishedPromise] : FailedCommitCompletionPromises_) {
            finishedPromise.TrySet(error);
        }
        FailedCommitCompletionPromises_.clear();
    }

    void Clear() override
    {
        ActiveRequests_.clear();
        LeasesRevocationQueue_.Clear();
        FinishQueue_.Clear();
        Requests_.clear();
        FailedCommitCompletionPromises_.clear();
    }

    void CheckInvariants() override
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        for (const auto& [transaction, request] : Requests_) {
            YT_TLOG_FATAL_UNLESS(IsObjectAlive(transaction), "Transaction finisher contains request for non-alive transaction")
                .With("TransactionId", transaction->GetId())
                .With(MakeFinishRequestTags(request));

            YT_TLOG_FATAL_IF(
                transaction->GetTransactionLeasesState() == ETransactionLeasesState::Active,
                "Finish request is persisted but transaction leases state is still active")
                .With("TransactionId", transaction->GetId());
        }
    }
};

////////////////////////////////////////////////////////////////////////////////

ITransactionFinisherPtr CreateTransactionFinisher(NCellMaster::TBootstrap* bootstrap)
{
    return New<TTransactionFinisher>(bootstrap);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NTransactionServer
