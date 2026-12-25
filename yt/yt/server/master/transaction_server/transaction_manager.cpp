#include "transaction_manager.h"

#include "private.h"

#include "boomerang_tracker.h"
#include "config.h"
#include "helpers.h"
#include "sequoia_integration.h"
#include "transaction_finisher.h"
#include "transaction_presence_cache.h"
#include "transaction_replication_session.h"
#include "transaction_type_handler.h"
#include "transaction.h"

#include <yt/yt/server/master/cell_master/alert_manager.h>
#include <yt/yt/server/master/cell_master/automaton.h>
#include <yt/yt/server/master/cell_master/bootstrap.h>
#include <yt/yt/server/master/cell_master/hydra_facade.h>
#include <yt/yt/server/master/cell_master/multicell_manager.h>
#include <yt/yt/server/master/cell_master/config.h>
#include <yt/yt/server/master/cell_master/config_manager.h>
#include <yt/yt/server/master/cell_master/serialize.h>

#include <yt/yt/server/master/cell_server/tamed_cell_manager.h>

#include <yt/yt/server/master/cypress_server/cypress_manager.h>
#include <yt/yt/server/master/cypress_server/node.h>
#include <yt/yt/server/master/cypress_server/sequoia_actions_executor.h>

#include <yt/yt/server/master/object_server/attribute_set.h>
#include <yt/yt/server/master/object_server/object.h>
#include <yt/yt/server/master/object_server/type_handler_detail.h>

#include <yt/yt/server/master/security_server/access_log.h>
#include <yt/yt/server/master/security_server/account.h>
#include <yt/yt/server/master/security_server/security_manager.h>
#include <yt/yt/server/master/security_server/user.h>

#include <yt/yt/server/master/sequoia_server/config.h>
#include <yt/yt/server/master/sequoia_server/context.h>
#include <yt/yt/server/master/sequoia_server/revision.h>
#include <yt/yt/server/master/sequoia_server/sequoia_manager.h>

#include <yt/yt/server/master/transaction_server/proto/transaction_manager.pb.h>

#include <yt/yt/server/lib/hive/hive_manager.h>

#include <yt/yt/server/lib/hydra/persistent_response_keeper.h>
#include <yt/yt/server/lib/hydra/composite_automaton.h>
#include <yt/yt/server/lib/hydra/mutation.h>

#include <yt/yt/server/lib/lease_server/helpers.h>
#include <yt/yt/server/lib/lease_server/lease_manager.h>

#include <yt/yt/server/lib/lease_server/proto/lease_manager.pb.h>

#include <yt/yt/server/lib/sequoia/protobuf_helpers.h>
#include <yt/yt/server/lib/sequoia/transaction_finish_request.h>

#include <yt/yt/server/lib/tablet_server/proto/tablet_manager.pb.h>

#include <yt/yt/server/lib/transaction_server/helpers.h>
#include <yt/yt/server/lib/transaction_server/private.h>

#include <yt/yt/server/lib/transaction_supervisor/config.h>
#include <yt/yt/server/lib/transaction_supervisor/transaction_supervisor.h>
#include <yt/yt/server/lib/transaction_supervisor/transaction_lease_tracker.h>
#include <yt/yt/server/lib/transaction_supervisor/transaction_manager_detail.h>

#include <yt/yt/server/lib/transaction_supervisor/proto/transaction_supervisor.pb.h>

#include <yt/yt/ytlib/api/native/proto/transaction_actions.pb.h>

#include <yt/yt/ytlib/cypress_transaction_client/proto/cypress_transaction_service.pb.h>

#include <yt/yt/ytlib/sequoia_client/client.h>
#include <yt/yt/ytlib/sequoia_client/helpers.h>
#include <yt/yt/ytlib/sequoia_client/transaction.h>

#include <yt/yt/ytlib/sequoia_client/records/doomed_transactions.record.h>
#include <yt/yt/ytlib/sequoia_client/records/transactions.record.h>

#include <yt/yt/ytlib/tablet_client/bulk_insert_locking.h>

// TODO(kvk1920): it's a dirty way to detect dyntable-related system
// transactions.
#include <yt/yt/ytlib/tablet_client/proto/master_tablet_service.pb.h>

#include <yt/yt/ytlib/transaction_client/helpers.h>

#include <yt/yt/ytlib/transaction_client/proto/transaction_service.pb.h>

#include <yt/yt/client/hive/timestamp_map.h>

#include <yt/yt/client/object_client/helpers.h>

#include <yt/yt/client/table_client/row_buffer.h>
#include <yt/yt/client/table_client/wire_protocol.h>

#include <yt/yt/client/transaction_client/timestamp_provider.h>

#include <yt/yt/core/concurrency/async_barrier.h>
#include <yt/yt/core/concurrency/periodic_executor.h>
#include <yt/yt/core/concurrency/thread_affinity.h>

#include <yt/yt/core/logging/log_manager.h>

#include <yt/yt/core/misc/backoff_strategy.h>
#include <yt/yt/core/misc/id_generator.h>
#include <yt/yt/core/misc/protobuf_helpers.h>

#include <yt/yt/core/rpc/response_keeper.h>
#include <yt/yt/core/rpc/authentication_identity.h>

#include <yt/yt/core/ytree/attributes.h>
#include <yt/yt/core/ytree/ephemeral_node_factory.h>
#include <yt/yt/core/ytree/fluent.h>

#include <yt/yt/library/profiling/producer.h>

#include <library/cpp/yt/compact_containers/compact_queue.h>

#include <library/cpp/yt/misc/range_formatters.h>

namespace NYT::NTransactionServer {

using namespace NCellMaster;
using namespace NCellServer;
using namespace NConcurrency;
using namespace NCypressServer;
using namespace NElection;
using namespace NHiveClient;
using namespace NHiveServer;
using namespace NHydra;
using namespace NLeaseServer;
using namespace NLogging;
using namespace NObjectClient;
using namespace NObjectClient::NProto;
using namespace NObjectServer;
using namespace NProfiling;
using namespace NSecurityServer;
using namespace NSequoiaClient;
using namespace NSequoiaServer;
using namespace NTableClient;
using namespace NTabletClient;
using namespace NTransactionClient;
using namespace NTransactionClient::NProto;
using namespace NTransactionSupervisor;
using namespace NYTree;
using namespace NYson;

using NTransactionSupervisor::NProto::NTransactionSupervisor::TRspCommitTransaction;
using NTransactionSupervisor::NProto::NTransactionSupervisor::TRspAbortTransaction;

////////////////////////////////////////////////////////////////////////////////

namespace {

////////////////////////////////////////////////////////////////////////////////

std::optional<TInstant> GetDeadline(const auto& ctx)
{
    return ctx->GetTimeout().transform([&] (TDuration timeout) -> TInstant {
        return ctx->GetStartTime().value_or(TInstant::Now()) + timeout;
    });
}

////////////////////////////////////////////////////////////////////////////////

class TTransactionContextGuard
{
public:
    // TODO(kvk1920): make separate constructors for Prepare, Commit and Abort.
    TTransactionContextGuard(
        TBootstrap* bootstrap,
        TTransaction* transaction,
        std::optional<TTimestamp> timestamp,
        std::optional<bool> latePrepare = std::nullopt)
        : UserGuard_(
            bootstrap->GetSecurityManager(),
            transaction->IsSequoiaTransaction()
                ? transaction->GetAuthenticationIdentity()
                : NRpc::GetCurrentAuthenticationIdentity())
    {
        if (transaction->IsSequoiaTransaction()) {
            TraceGuard_.emplace(transaction->GetTraceContext());
            SequoiaGuard_.emplace(bootstrap, transaction->GetId(), transaction->SequoiaWriteSet());
            MessageTagGuard_.emplace(
                NLogging::TLoggingTagList()
                    .With("SequoiaTransactionId", transaction->GetId())
                    .With("Phase", [&] {
                        auto state = transaction->GetPersistentState();
                        if (state == ETransactionState::Aborted) {
                            return "Abort";
                        } else if (state == ETransactionState::Committed) {
                            return "Commit";
                        } else {
                            return "Prepare";
                        }
                    }()));
        }

        bool needSequoiaRevision = false;
        if (transaction->IsSequoiaTransaction()) {
            needSequoiaRevision = true;
        } else {
            static const THashSet<std::string> ActionTypes = {
                NTabletClient::NProto::TReqMount::GetDescriptor()->full_name(),
                NTabletClient::NProto::TReqUnmount::GetDescriptor()->full_name(),
                NTabletClient::NProto::TReqFreeze::GetDescriptor()->full_name(),
                NTabletClient::NProto::TReqUnfreeze::GetDescriptor()->full_name(),
                NTabletClient::NProto::TReqRemount::GetDescriptor()->full_name(),
                NTabletClient::NProto::TReqReshard::GetDescriptor()->full_name(),
                NTabletServer::NProto::TReqUpdateTabletStores::GetDescriptor()->full_name(),
                NTabletServer::NProto::TReqUpdateHunkTabletStores::GetDescriptor()->full_name(),
                NApi::NNative::NProto::TReqMergeToTrunkAndUnlockNode::GetDescriptor()->full_name(),
            };

            needSequoiaRevision = std::ranges::any_of(transaction->Actions(), [] (const auto& action) {
                return ActionTypes.contains(action.Type);
            });
        }

        const auto& config = bootstrap->GetDynamicConfig()->SequoiaManager;
        bool enableSequoiaRevision = config->ShouldUseSequoiaRevisions();

        if (needSequoiaRevision) {
            // NB: transaction state becomes "aborted"/"committed" _before_ the
            // execution of corresponding actions. But transition to "prepared"
            // state happens _after_ action execution. That's why only
            // "Committed" and "Aborted" states are explicitly checked here.
            if (transaction->GetPersistentState() == ETransactionState::Committed) {
                YT_ASSERT(timestamp);
                if (enableSequoiaRevision) {
                    SequoiaRevisionGuard_.emplace(TSequoiaRevisionCommit{TRevision(timestamp->Underlying())});
                } else {
                    SequoiaRevisionGuard_.emplace(TSequoiaRevisionDisabled{});
                }
            } else if (transaction->GetPersistentState() != ETransactionState::Aborted) {
                YT_VERIFY(latePrepare.has_value());
                YT_ASSERT(timestamp);
                if (enableSequoiaRevision) {
                    const auto& sequoiaActionExecutor = bootstrap->GetSequoiaActionsExecutor();
                    SequoiaRevisionGuard_.emplace(TSequoiaRevisionPrepare{
                        [sequoiaActionExecutor, transaction, latePrepare] (
                            TVersionedNodeId node,
                            EModificationType modificationType
                        ) {
                            sequoiaActionExecutor->PrepareSequoiaNodeModification(
                                transaction,
                                node,
                                modificationType,
                                *latePrepare);
                        },
                        TRevision(timestamp->Underlying()),
                    });
                } else {
                    SequoiaRevisionGuard_.emplace(TSequoiaRevisionDisabled{});
                }
            }
        }
    }

private:
    TAuthenticatedUserGuard UserGuard_;
    std::optional<NTracing::TTraceContextGuard> TraceGuard_;
    std::optional<TSequoiaContextGuard> SequoiaGuard_;
    std::optional<NLogging::TFiberMessageTagGuard> MessageTagGuard_;
    std::optional<TSequoiaRevisionGuard> SequoiaRevisionGuard_;
};

////////////////////////////////////////////////////////////////////////////////

//! When a mirrored Cypress transaction is used as a prerequisite for another
//! transaction commit (e.g. for committing Sequoia transactions), the
//! prerequisite check is implemented by issuing a lease from prerequisite
//! transaction's coordinator cell to the cell coordinating the commit.
//! To prevent the prerequisite transaction from finishing concurrently with 2pc,
//! we take a persistent reference to the lease in prepare (and then release it
//! in commit/abort).
class TLeasePersistentReferenceTracker
{
public:
    TLeasePersistentReferenceTracker(TBootstrap* bootstrap, TLogger logger)
        : Bootstrap_(bootstrap)
        , Logger(std::move(logger))
    { }

    void Save(NCellMaster::TSaveContext& context)
    {
        using NYT::Save;

        THashMap<TRawObjectPtr<TTransaction>, TCompactFlatSet<TLeaseId, 2>> transactionToReferencedLeaseIds;
        for (const auto& [transaction, leases] : TransactionToReferencedLeases_) {
            auto& leaseIds = transactionToReferencedLeaseIds[transaction];
            for (auto* lease : leases) {
                leaseIds.insert(lease->GetId());
            }
        }
        Save(context, transactionToReferencedLeaseIds);
        // LeaseToReferencingTransactions_ is not persisted and is recomputed instead.
    }

    void Load(NCellMaster::TLoadContext& context)
    {
        using NYT::Load;

        const auto& leaseManager = Bootstrap_->GetLeaseManager();
        auto transactionToReferencedLeaseIds = Load<THashMap<TRawObjectPtr<TTransaction>, TCompactFlatSet<TLeaseId, 2>>>(context);
        for (const auto& [transaction, leaseIds] : transactionToReferencedLeaseIds) {
            auto& leases = TransactionToReferencedLeases_[transaction];
            for (auto leaseId : leaseIds) {
                if (auto* lease = leaseManager->FindLease(leaseId)) {
                    leases.insert(lease);
                    LeaseToReferencingTransactions_[lease].insert(transaction);
                } else {
                    YT_TLOG_ALERT("Lease not found while loading transaction-to-referenced-lease map")
                        .With("LeaseId", leaseId)
                        .With("TransactionId", transaction->GetId());
                }
            }
        }
    }

    void Clear()
    {
        TransactionToReferencedLeases_.clear();
        LeaseToReferencingTransactions_.clear();
    }

    void RefLease(TTransaction* transaction, ILease* lease)
    {
        lease->RefPersistently(/*force*/ false); // May throw on inactive lease.
        InsertOrCrash(TransactionToReferencedLeases_[transaction], lease);
        InsertOrCrash(LeaseToReferencingTransactions_[lease], transaction);
    }

    void HandleTransactionFinish(TTransaction* transaction)
    {
        auto transactionIt = TransactionToReferencedLeases_.find(transaction);

        if (transactionIt == TransactionToReferencedLeases_.end()) {
            return;
        }

        const auto& leases = transactionIt->second;
        for (auto* lease : leases) {
            lease->UnrefPersistently();
            if (auto leaseIt = LeaseToReferencingTransactions_.find(lease);
                leaseIt != LeaseToReferencingTransactions_.end())
            {
                auto& transactions = leaseIt->second;
                if (transactions.erase(transaction)) {
                    if (transactions.empty()) {
                        LeaseToReferencingTransactions_.erase(leaseIt);
                    }
                } else {
                    YT_TLOG_ALERT("Lease is referenced by transaction according to transaction-to-lease map but not according to lease-to-transaction map")
                        .With("LeaseId", lease->GetId())
                        .With("TransactionId", transaction->GetId());
                }
            } else {
                YT_TLOG_ALERT("Lease is referenced by transaction according to transaction-to-lease map but is not referenced by any transaction according to lease-to-transaction map")
                    .With("LeaseId", lease->GetId())
                    .With("TransactionId", transaction->GetId());
            }
        }

        TransactionToReferencedLeases_.erase(transactionIt);
    }

    void HandleLeaseRemoval(ILease* lease)
    {
        auto it = LeaseToReferencingTransactions_.find(lease);
        if (it == LeaseToReferencingTransactions_.end()) {
            return;
        }

        const auto& transactions = it->second;
        YT_TLOG_ALERT_IF(transactions.empty(), "Lease is referenced by an empty list of transactions")
            .With("LeaseId", lease->GetId());

        YT_TLOG_ALERT_IF(
            lease->GetPersistentRefCounter() < std::ssize(transactions),
            "Lease has persistent reference count smaller than the number of transactions it's referenced by")
            .With("LeaseId", lease->GetId())
            .With("PersistentRefCounter", lease->GetPersistentRefCounter())
            .With("ReferencingTransactionCount", std::ssize(transactions))
            .With("ReferencingTransactions", MakeShrunkFormattableView(
                    transactions,
                    [] (TStringBuilderBase* builder, TTransaction* transaction) {
                        builder->AppendFormat("%v", GetObjectId(transaction));
                    },
                    100));

        for (auto* transaction : transactions) {
            auto it = TransactionToReferencedLeases_.find(transaction);
            if (it == TransactionToReferencedLeases_.end()) {
                YT_TLOG_ALERT("Transaction is referencing a lease according to a lease-to-transactions map but is not referencing any lease according to the transaction-to-lease map")
                    .With("LeaseId", lease->GetId())
                    .With("TransactionId", transaction->GetId());
            } else {
                auto& leases = it->second;
                if (leases.erase(lease)) {
                    if (leases.empty()) {
                        TransactionToReferencedLeases_.erase(it);
                    }
                } else {
                    YT_TLOG_ALERT("Transaction is referencing a lease according to a lease-to-transactions map but is not referencing that lease according to the transaction-to-lease map")
                        .With("LeaseId", lease->GetId())
                        .With("TransactionId", transaction->GetId());
                }
            }
        }

        // NB: no need to persistently unreference the lease at it's already being
        // destroyed anyway (probably via revocation with force == true).
        LeaseToReferencingTransactions_.erase(it);
    }

    void OnProfiling(NProfiling::TSensorBuffer* buffer)
    {
        buffer->AddGauge("/transaction_to_referenced_leases_size", std::ssize(TransactionToReferencedLeases_));
        buffer->AddGauge("/lease_to_referencing_transactions_size", std::ssize(LeaseToReferencingTransactions_));
    }

private:
    const TBootstrap* Bootstrap_;
    const TLogger Logger;
    THashMap<TTransaction*, TCompactFlatSet<ILease*, 2>> TransactionToReferencedLeases_;
    THashMap<ILease*, TCompactFlatSet<TTransaction*, 4>> LeaseToReferencingTransactions_;
};

////////////////////////////////////////////////////////////////////////////////

} // namespace

////////////////////////////////////////////////////////////////////////////////

struct TAllBarrierTags
{ };

////////////////////////////////////////////////////////////////////////////////

class TTransactionManager
    : public TMasterAutomatonPart
    , public ITransactionManager
    , public TTransactionManagerBase<
        TTransaction,
        NCellMaster::TSaveContext,
        NCellMaster::TLoadContext
    >
{
public:
    //! Raised when a new transaction is started.
    DEFINE_SIGNAL_OVERRIDE(void(TTransaction*), TransactionStarted);

    //! Raised when a transaction is committed.
    DEFINE_SIGNAL_OVERRIDE(void(TTransaction*), TransactionCommitted);

    //! Raised when a transaction is aborted.
    DEFINE_SIGNAL_OVERRIDE(void(TTransaction*), TransactionAborted);

    DEFINE_BYREF_RO_PROPERTY(TTransactionPresenceCachePtr, TransactionPresenceCache);

    DECLARE_ENTITY_MAP_ACCESSORS_OVERRIDE(Transaction, TTransaction);

public:
    explicit TTransactionManager(TBootstrap* bootstrap)
        : TMasterAutomatonPart(bootstrap, NCellMaster::EAutomatonThreadQueue::TransactionManager)
        , TransactionPresenceCache_(New<TTransactionPresenceCache>(Bootstrap_))
        , BoomerangTracker_(New<TBoomerangTracker>(Bootstrap_))
        , BufferedProducer_(New<TBufferedProducer>())
        , LeaseTracker_(CreateTransactionLeaseTracker(
            Bootstrap_->GetTransactionLeaseTrackerThreadPool(),
            TransactionServerLogger()))
        , LeasePersistentReferenceTracker_(Bootstrap_, TransactionServerLogger())
    {
        YT_ASSERT_INVOKER_THREAD_AFFINITY(Bootstrap_->GetHydraFacade()->GetAutomatonInvoker(NCellMaster::EAutomatonThreadQueue::Default), AutomatonThread);

        TransactionServerProfiler().AddProducer("", BufferedProducer_);

        Logger = TransactionServerLogger();

        TCompositeAutomatonPart::RegisterMethod(
            BIND_NO_PROPAGATE(&TTransactionManager::HydraStartTransaction, Unretained(this)),
            /*aliases*/ {},
            /*exceptionsAreNormal*/ true);
        TCompositeAutomatonPart::RegisterMethod(
            BIND_NO_PROPAGATE(&TTransactionManager::HydraStartCypressTransaction, Unretained(this)),
            /*aliases*/ {},
            /*exceptionsAreNormal*/ true);
        TCompositeAutomatonPart::RegisterMethod(
            BIND_NO_PROPAGATE(&TTransactionManager::HydraStartForeignTransaction, Unretained(this)),
            /*aliases*/ {},
            /*exceptionsAreNormal*/ true);
        TCompositeAutomatonPart::RegisterMethod(
            BIND_NO_PROPAGATE(&TTransactionManager::HydraRegisterTransactionActions, Unretained(this)),
            /*aliases*/ {},
            /*exceptionsAreNormal*/ true);
        TCompositeAutomatonPart::RegisterMethod(
            BIND_NO_PROPAGATE(&TTransactionManager::HydraPrepareTransactionCommit, Unretained(this)),
            /*aliases*/ {},
            /*exceptionsAreNormal*/ true);
        TCompositeAutomatonPart::RegisterMethod(
            BIND_NO_PROPAGATE(&TTransactionManager::HydraCommitTransaction, Unretained(this)),
            /*aliases*/ {},
            /*exceptionsAreNormal*/ true);
        TCompositeAutomatonPart::RegisterMethod(
            BIND_NO_PROPAGATE(&TTransactionManager::HydraAbortTransaction, Unretained(this)),
            /*aliases*/ {},
            /*exceptionsAreNormal*/ true);
        TCompositeAutomatonPart::RegisterMethod(
            BIND_NO_PROPAGATE(&TTransactionManager::HydraCommitCypressTransaction, Unretained(this)),
            /*aliases*/ {},
            /*exceptionsAreNormal*/ true);
        TCompositeAutomatonPart::RegisterMethod(
            BIND_NO_PROPAGATE(&TTransactionManager::HydraAbortCypressTransaction, Unretained(this)),
            /*aliases*/ {},
            /*exceptionsAreNormal*/ true);
        TCompositeAutomatonPart::RegisterMethod(
            BIND_NO_PROPAGATE(&TTransactionManager::HydraReplicateTransactions, Unretained(this)),
            /*aliases*/ {},
            /*exceptionsAreNormal*/ true);
        TCompositeAutomatonPart::RegisterMethod(
            BIND_NO_PROPAGATE(&TTransactionManager::HydraNoteNoSuchTransaction, Unretained(this)),
            /*aliases*/ {},
            /*exceptionsAreNormal*/ true);
        TCompositeAutomatonPart::RegisterMethod(
            BIND_NO_PROPAGATE(&TTransactionManager::HydraReturnBoomerang, Unretained(this)),
            /*aliases*/ {},
            /*exceptionsAreNormal*/ true);
        TCompositeAutomatonPart::RegisterMethod(
            BIND_NO_PROPAGATE(&TTransactionManager::HydraRemoveStuckBoomerangWaves, Unretained(this)),
            /*aliases*/ {},
            /*exceptionsAreNormal*/ true);
        TCompositeAutomatonPart::RegisterMethod(
            BIND_NO_PROPAGATE(&TTransactionManager::HydraIssueLeases, Unretained(this)),
            /*aliases*/ {},
            /*exceptionsAreNormal*/ true);
        TCompositeAutomatonPart::RegisterMethod(
            BIND_NO_PROPAGATE(&TTransactionManager::HydraRevokeLeases, Unretained(this)),
            /*aliases*/ {},
            /*exceptionsAreNormal*/ true);
        TCompositeAutomatonPart::RegisterMethod(
            BIND_NO_PROPAGATE(&TTransactionManager::HydraRegisterLockableDynamicTables, Unretained(this)),
            /*aliases*/ {},
            /*exceptionsAreNormal*/ true);

        RegisterLoader(
            "TransactionManager.Keys",
            BIND_NO_PROPAGATE(&TTransactionManager::LoadKeys, Unretained(this)));
        RegisterLoader(
            "TransactionManager.Values",
            BIND_NO_PROPAGATE(&TTransactionManager::LoadValues, Unretained(this)));

        RegisterSaver(
            ESyncSerializationPriority::Keys,
            "TransactionManager.Keys",
            BIND_NO_PROPAGATE(&TTransactionManager::SaveKeys, Unretained(this)));
        RegisterSaver(
            ESyncSerializationPriority::Values,
            "TransactionManager.Values",
            BIND_NO_PROPAGATE(&TTransactionManager::SaveValues, Unretained(this)));
    }

    void Initialize() override
    {
        const auto& configManager = Bootstrap_->GetConfigManager();
        configManager->SubscribeConfigChanged(BIND_NO_PROPAGATE(&TTransactionManager::OnDynamicConfigChanged, MakeWeak(this)));

        const auto& objectManager = Bootstrap_->GetObjectManager();
        objectManager->RegisterHandler(New<TTransactionTypeHandler>(Bootstrap_, EObjectType::Transaction));
        objectManager->RegisterHandler(New<TTransactionTypeHandler>(Bootstrap_, EObjectType::NestedTransaction));
        objectManager->RegisterHandler(New<TTransactionTypeHandler>(Bootstrap_, EObjectType::ExternalizedTransaction));
        objectManager->RegisterHandler(New<TTransactionTypeHandler>(Bootstrap_, EObjectType::ExternalizedNestedTransaction));
        objectManager->RegisterHandler(New<TTransactionTypeHandler>(Bootstrap_, EObjectType::UploadTransaction));
        objectManager->RegisterHandler(New<TTransactionTypeHandler>(Bootstrap_, EObjectType::UploadNestedTransaction));
        objectManager->RegisterHandler(New<TTransactionTypeHandler>(Bootstrap_, EObjectType::SystemTransaction));
        objectManager->RegisterHandler(New<TTransactionTypeHandler>(Bootstrap_, EObjectType::SystemNestedTransaction));
        objectManager->RegisterHandler(New<TTransactionTypeHandler>(Bootstrap_, EObjectType::AtomicTabletTransaction));

        const auto& leaseManager = Bootstrap_->GetLeaseManager();
        leaseManager->SubscribeLeaseRevoked(BIND_NO_PROPAGATE(&TTransactionManager::OnLeaseRevoked, MakeWeak(this)));
        leaseManager->SubscribeLeaseRemoved(BIND_NO_PROPAGATE(&TTransactionManager::OnLeaseRemoved, MakeWeak(this)));

        ProfilingExecutor_ = New<TPeriodicExecutor>(
            Bootstrap_->GetHydraFacade()->GetAutomatonInvoker(EAutomatonThreadQueue::Periodic),
            BIND(&TTransactionManager::OnProfiling, MakeWeak(this)),
            TDynamicTransactionManagerConfig::DefaultProfilingPeriod);
        ProfilingExecutor_->Start();

        const auto& alertManager = Bootstrap_->GetAlertManager();
        alertManager->RegisterAlertSource(BIND_NO_PROPAGATE(&TTransactionManager::GetAlerts, MakeStrong(this)));

        AlertFlushingExecutor_ = New<TPeriodicExecutor>(
            Bootstrap_->GetHydraFacade()->GetAutomatonInvoker(EAutomatonThreadQueue::Periodic),
            BIND(&TTransactionManager::FlushAlerts, MakeWeak(this)),
            TDynamicTransactionManagerConfig::DefaultAlertFlushPeriod);
        AlertFlushingExecutor_->Start();

        // Start Cypress Tx
        // Coordinator: TReqStartCypressTransaction, late prepare
        // Participant: TReqStartForeignTransaction, commit only
        RegisterTransactionActionHandlers<NProto::TReqStartCypressTransaction>({
            .Prepare = BIND_NO_PROPAGATE(
                &TTransactionManager::HydraPrepareAndCommitStartCypressTransactionInSequoia,
                Unretained(this)),
        });
        RegisterTransactionActionHandlers<NProto::TReqStartForeignTransaction>({
            .Commit = BIND_NO_PROPAGATE(
                &TTransactionManager::HydraCommitStartForeignTransactionInSequoia,
                Unretained(this)),
        });

        // Commit Cypress Tx
        // Coordinator: TReqCommitCypressTransaction, late prepare
        // Participant: TReqCommitTransaction, commit only
        RegisterTransactionActionHandlers<NProto::TReqCommitCypressTransaction>({
            .GenerateStrongOrderingTags = BIND_NO_PROPAGATE(
                &TTransactionManager::GenerateStrongOrderingTagsCommitCypressTransactionInSequoia,
                Unretained(this)),
            .Prepare = BIND_NO_PROPAGATE(
                &TTransactionManager::HydraPrepareCommitCypressTransactionInSequoia,
                Unretained(this)),
            .Commit = BIND_NO_PROPAGATE(
                &TTransactionManager::HydraCommitCommitCypressTransactionInSequoia,
                Unretained(this)),
        });
        // TODO(kvk1920): consider renaming TReqCommitTransaction ->
        // TReqCommitForeignTransaction.
        RegisterTransactionActionHandlers<NProto::TReqCommitTransaction>({
            .GenerateStrongOrderingTags = BIND_NO_PROPAGATE(
                &TTransactionManager::GenerateStrongOrderingTagsCommitTransactionInSequoia,
                Unretained(this)),
            .Commit = BIND_NO_PROPAGATE(
                &TTransactionManager::HydraCommitCommitForeignTransactionInSequoia,
                Unretained(this)),
        });

        // Abort Cypress Tx
        // Coordinator: TReqAbortCypressTransaction, late prepare
        // Participant: TReqAbortTransaction, commit only
        RegisterTransactionActionHandlers<NProto::TReqAbortCypressTransaction>({
            .Prepare = BIND_NO_PROPAGATE(
                &TTransactionManager::HydraPrepareAndCommitAbortCypressTransactionInSequoia,
                Unretained(this)),
        });
        RegisterTransactionActionHandlers<NProto::TReqAbortTransaction>({
            .Commit = BIND_NO_PROPAGATE(
                &TTransactionManager::HydraCommitAbortForeignTransactionInSequoia,
                Unretained(this)),
        });

        // Replicate Cypress Tx
        // Coordinator: TReqMarkCypressTransactionsReplicatedToCell, prepare
        // Participant: TReqMaterializeCypressTransactionReplicas, prepare
        // NB: Since there is no permission checking nor any validation on tx
        // replication we could do everything in tx action's commit.
        RegisterTransactionActionHandlers<NProto::TReqMarkCypressTransactionsReplicatedToCells>({
            .Commit = BIND_NO_PROPAGATE(
                &TTransactionManager::HydraCommitMarkCypressTransactionsReplicatedToCell,
                Unretained(this)),
        });
        RegisterTransactionActionHandlers<NProto::TReqMaterializeCypressTransactionReplicas>({
            .Commit = BIND_NO_PROPAGATE(
                &TTransactionManager::HydraCommitMaterializeCypressTransactionReplicas,
                Unretained(this)),
        });
        RegisterTransactionActionHandlers<NProto::TReqReturnBoomerang>({
            .Commit = BIND_NO_PROPAGATE(
                &TTransactionManager::HydraCommitReturnBoomerang,
                Unretained(this)),
        });

        // Revoke leases of a Cypress Tx
        // Coordinator: TReqRevokeCypressTransactionLeases, late prepare
        RegisterTransactionActionHandlers<NProto::TReqRevokeCypressTransactionLeases>({
            .Prepare = BIND_NO_PROPAGATE(
                &TTransactionManager::HydraPrepareAndCommitRevokeLeases,
                Unretained(this)),
        });
    }

    const TTransactionPresenceCachePtr& GetTransactionPresenceCache() override
    {
        return TransactionPresenceCache_;
    }

    TTransaction* StartSystemTransaction(
        const TCellTagSet& replicatedToCellTags,
        std::optional<TDuration> timeout,
        const std::string& title,
        const IAttributeDictionary& attributes,
        TTransactionId hintId = NullTransactionId) override
    {
        return StartTransaction(
            ETransactionType::System,
            /*parent*/ nullptr,
            /*prerequisiteTransactions*/ {},
            replicatedToCellTags,
            timeout,
            /*deadline*/ std::nullopt,
            title,
            attributes,
            hintId);
    }

    TTransaction* StartSequoiaTransaction(
        TTransactionId transactionId,
        std::optional<TDuration> timeout,
        const std::string& title,
        const IAttributeDictionary& attributes,
        const std::vector<std::string>& barrierTags = {}) override
    {
        auto* transaction = StartTransaction(
            ETransactionType::Sequoia,
            /*parent*/ nullptr,
            /*prerequisiteTransactions*/ {},
            /*replicatedToCellTags*/ {},
            timeout,
            /*deadline*/ std::nullopt,
            title,
            attributes,
            transactionId);

        for (const auto& tag : barrierTags) {
            transaction->RegisterBarrierCookie(tag, InvalidAsyncBarrierCookie);
        }

        return transaction;
    }

    TTransaction* StartNonMirroredCypressTransaction(
        const TCellTagSet& replicatedToCellTags,
        const std::string& title) override
    {
        return StartTransaction(
            ETransactionType::Cypress,
            /*parent*/ nullptr,
            /*prerequisiteTransactions*/ {},
            replicatedToCellTags,
            /*timeout*/ std::nullopt,
            /*deadline*/ std::nullopt,
            title,
            EmptyAttributes());
    }


    TTransaction* StartTransaction(
        ETransactionType transactionType,
        TTransaction* parent,
        std::vector<TTransactionRawPtr> prerequisiteTransactions,
        const TCellTagSet& replicatedToCellTags,
        std::optional<TDuration> timeout,
        std::optional<TInstant> deadline,
        const std::optional<std::string>& title,
        const IAttributeDictionary& attributes,
        TTransactionId hintId = NullTransactionId)
    {
        YT_VERIFY(transactionType != ETransactionType::Upload);

        ValidateNativeTransactionStart(parent, prerequisiteTransactions);

        return DoStartTransaction(
            transactionType,
            parent,
            std::move(prerequisiteTransactions),
            replicatedToCellTags,
            timeout,
            deadline,
            title,
            attributes,
            hintId);
    }

    TTransaction* StartUploadTransaction(
        TTransaction* parent,
        std::vector<TTransactionRawPtr> prerequisiteTransactions,
        const TCellTagSet& replicatedToCellTags,
        std::optional<TDuration> timeout,
        const std::optional<std::string>& title,
        TTransactionId hintId) override
    {
        ValidateUploadTransactionStart(parent);

        return DoStartTransaction(
            ETransactionType::Upload,
            parent,
            std::move(prerequisiteTransactions),
            replicatedToCellTags,
            timeout,
            /*deadline*/ std::nullopt,
            title,
            EmptyAttributes(),
            hintId);
    }

    void ValidateGenericTransactionStart(TTransaction* parent)
    {
        if (!parent) {
            return;
        }

        if (parent->IsUpload()) {
            THROW_ERROR_EXCEPTION(
                NTransactionClient::EErrorCode::UploadTransactionCannotHaveNested,
                "Failed to start a transaction nested in an upload transaction")
                .With("upload_transaction_id", parent->GetId());
        }
    }

    void ValidateNativeTransactionStart(
        TTransaction* parent,
        const std::vector<TTransactionRawPtr>& prerequisiteTransactions)
    {
        ValidateGenericTransactionStart(parent);

        const auto& multicellManager = Bootstrap_->GetMulticellManager();
        const auto thisCellTag = multicellManager->GetCellTag();

        if (parent && CellTagFromId(parent->GetId()) != thisCellTag) {
            THROW_ERROR_EXCEPTION(
                NTransactionClient::EErrorCode::ForeignParentTransaction,
                "Parent transaction is foreign")
                .With("parent_transaction_id", parent->GetId())
                .With("parent_transaction_cell_tag", CellTagFromId(parent->GetId()))
                .With("expected_cell_tag", thisCellTag);
        }

        for (auto prerequisiteTransaction : prerequisiteTransactions) {
            if (CellTagFromId(prerequisiteTransaction->GetId()) != thisCellTag) {
                THROW_ERROR_EXCEPTION(
                    NTransactionClient::EErrorCode::ForeignPrerequisiteTransaction,
                    "Prerequisite transaction is foreign")
                    .With("prerequisite_transaction_id", prerequisiteTransaction->GetId())
                    .With("prerequisite_transaction_cell_tag", CellTagFromId(prerequisiteTransaction->GetId()))
                    .With("expected_cell_tag", thisCellTag);
            }
        }
    }

    void ValidateUploadTransactionStart(TTransaction* parent)
    {
        ValidateGenericTransactionStart(parent);
    }

    TTransaction* DoStartTransaction(
        ETransactionType transactionType,
        TTransaction* parent,
        std::vector<TTransactionRawPtr> prerequisiteTransactions,
        TCellTagSet replicatedToCellTags,
        std::optional<TDuration> timeout,
        std::optional<TInstant> deadline,
        const std::optional<std::string>& title,
        const IAttributeDictionary& attributes,
        TTransactionId hintId)
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        NProfiling::TWallTimer timer;

        const auto& dynamicConfig = GetDynamicConfig();

        if (hintId) {
            YT_VERIFY(CheckTransactionTypeCoherency(transactionType, hintId));
        }

        auto transactionObjectType = TransactionTypeToObjectType(
            transactionType,
            bool(parent),
            hintId);

        // COMPAT(h0pless): Replace this with ThrowErrorException when CTxS will be used by all clients.
        // NB: Upload transaction can be nested to both system and Cypress transaction.
        if (parent && !IsUploadTransactionType(transactionObjectType)) {
            auto parentType = TypeFromId(parent->GetId());

            if (IsSystemTransactionType(transactionObjectType) && !IsSystemTransactionType(parentType)) {
                YT_TLOG_ALERT("An attempt to create a system transaction nested inside of non-system parent was made")
                    .With("ParentId", parent->GetId())
                    .With("ParentType", parentType)
                    .With("RequestedChildType", transactionObjectType)
                    .With("HintId", hintId);
                transactionObjectType = EObjectType::NestedTransaction;
            }

            if (!IsSystemTransactionType(transactionObjectType) && IsSystemTransactionType(parentType)) {
                YT_TLOG_ALERT("An attempt to create a non-system transaction nested inside of system parent was made")
                    .With("ParentId", parent->GetId())
                    .With("ParentType", parentType)
                    .With("RequestedChildType", transactionObjectType)
                    .With("HintId", hintId);
                transactionObjectType = EObjectType::SystemNestedTransaction;
            }
        }

        if (parent) {
            if (parent->GetPersistentState() != ETransactionState::Active) {
                parent->ThrowInvalidState();
            }

            if (parent->GetDepth() >= dynamicConfig->MaxTransactionDepth) {
                THROW_ERROR_EXCEPTION(
                    NTransactionClient::EErrorCode::TransactionDepthLimitReached,
                    "Transaction depth limit reached")
                    .With("limit", dynamicConfig->MaxTransactionDepth);
            }
        }

        const auto& objectManager = Bootstrap_->GetObjectManager();
        auto transactionId = objectManager->GenerateId(transactionObjectType, hintId);

        MaybeLogMirroredTransactionReplicationDestination(transactionId, replicatedToCellTags);

        auto transactionHolder = TPoolAllocator::New<TTransaction>(transactionId);
        // COMPAT(shakurov): this is a hotfix. Replace TryInsert with Insert and remove TryInsert altogether.
        auto [transaction, inserted] = TransactionMap_.TryInsert(transactionId, std::move(transactionHolder));
        if (!inserted) {
            YT_TLOG_ALERT("Skipped duplicate transaction start")
                .With("TransactionId", transactionId);
            return transaction;
        }

        // Every active transaction has an artificial reference to itself.
        YT_VERIFY(transaction->RefObject() == 1);

        const auto& multicellManager = Bootstrap_->GetMulticellManager();
        auto native = (CellTagFromId(transactionId) == multicellManager->GetCellTag());

        if (parent) {
            transaction->SetParent(parent);
            transaction->SetDepth(parent->GetDepth() + 1);
            YT_VERIFY(parent->NestedTransactions().insert(transaction).second);
            objectManager->RefObject(transaction);
        }

        if (native) {
            InsertOrCrash(NativeTransactions_, transaction);
            if (!parent) {
                InsertOrCrash(NativeTopmostTransactions_, transaction);
            }
        } else {
            InsertOrCrash(ForeignTransactions_, transaction);
        }

        transaction->SetPersistentState(ETransactionState::Active);
        transaction->PrerequisiteTransactions() = std::move(prerequisiteTransactions);
        for (auto prerequisiteTransaction : transaction->PrerequisiteTransactions()) {
            // NB: Duplicates are fine; prerequisite transactions may be duplicated.
            prerequisiteTransaction->DependentTransactions().insert(transaction);
        }

        if (!native) {
            transaction->SetForeign();
        }

        auto replicated = !native && transaction->IsCypressTransaction();
        if (!replicated && timeout) {
            transaction->SetTimeout(std::min(*timeout, dynamicConfig->MaxTransactionTimeout));
        }

        if (!replicated) {
            transaction->SetDeadline(deadline);
        }

        if (IsLeader()) {
            CreateLease(transaction);
        }

        transaction->SetTitle(title);

        // NB: This is not quite correct for replicated transactions but we don't care.
        const auto* mutationContext = GetCurrentMutationContext();
        transaction->SetStartTime(mutationContext->GetTimestamp());

        const auto& securityManager = Bootstrap_->GetSecurityManager();
        auto* user = securityManager->GetAuthenticatedUser();
        transaction->Acd().SetOwner(user);
        transaction->SetInitiatorId(user->GetId());

        try {
            objectManager->FillAttributes(transaction, attributes);
        } catch (const std::exception& ex) {
            FinishTransaction(transaction);

            throw;
        }

        if (!replicatedToCellTags.empty()) {
            // Never include native cell tag into ReplicatedToCellTags.
            replicatedToCellTags.erase(CellTagFromId(transactionId));

            if (transactionType == ETransactionType::Upload) {
                transaction->ReplicatedToCellTags() = replicatedToCellTags;
            } else if (IsMirroringToSequoiaEnabled() && IsCypressTransactionMirroredToSequoia(transactionId)) {
                MarkTransactionReplicated(transaction, replicatedToCellTags);
            } else {
                ReplicateTransaction(transaction, replicatedToCellTags);
            }
        }

        auto activeTransactionCount = MaybeIncrementUserActiveTransactionCount(transaction);

        TransactionStarted_.Fire(transaction);

        auto time = timer.GetElapsedTime();

        YT_LOG_ACCESS("StartTransaction", transaction);

        YT_TLOG_DEBUG("Transaction started")
            .With("TransactionId", transactionId)
            .With("ParentId", GetObjectId(parent))
            .With("PrerequisiteTransactionIds", MakeFormattableView(
                transaction->PrerequisiteTransactions(),
                [] (auto* builder, auto prerequisiteTransaction) {
                    FormatValue(builder, prerequisiteTransaction->GetId(), TStringBuf());
                }))
            .With("ReplicatedToCellTags", replicatedToCellTags)
            .With("Timeout", transaction->GetTimeout())
            .With("Deadline", transaction->GetDeadline())
            .With("User", user->GetName())
            .With("InitiatorId", transaction->GetInitiatorId())
            .WithIf(activeTransactionCount.has_value(), "InitiatorActiveTransactionCount", activeTransactionCount)
            .With("Title", title)
            .With("WallTime", time)
            .With("MirroredToSequoia", IsCypressTransactionMirroredToSequoia(transactionId));

        securityManager->ChargeUser(user, {EUserWorkloadType::Write, 1, time});

        CacheTransactionStarted(transaction);

        return transaction;
    }

    void MarkTransactionReplicated(TTransaction* transaction, TCellTagSet replicateToCellTags)
    {
        for (; transaction; transaction = transaction->GetParent()) {
            bool alreadyReplicated = true;
            for (auto cellTag : replicateToCellTags) {
                if (!transaction->IsReplicatedToCell(cellTag)) {
                    alreadyReplicated = false;
                    InsertOrCrash(transaction->ReplicatedToCellTags(), cellTag);
                }
            }
            if (alreadyReplicated) {
                break;
            }
        }
    }

    void CommitMasterTransaction(
        TTransaction* transaction,
        const TTransactionCommitOptions& options) override
    {
        YT_TLOG_ALERT_IF(
            transaction->IsCypressTransaction() && IsSequoiaId(transaction->GetId()),
            "Attempt to commit Cypress transaction in non-Sequoia way")
            .With("TransactionId", transaction->GetId());

        CommitTransaction(transaction, options);
    }

    bool ProcessBulkInsertStateOnTransactionCommit(
        TTransaction* transaction,
        TTimestamp commitTimestamp)
    {
        auto& bulkInsertState = transaction->BulkInsertState();
        bulkInsertState.OnTransactionCommitted(TimestampHolderMap_.contains(transaction->GetId()));

        // The timestamp from the holder is used by two parties:
        //  - chunk view sets override timestamp when fetched;
        //  - tablet manager sends this timestamp to the node when the tablet is unlocked.
        // If all outputs are empty, there are no chunk views so we have to ref the
        // holder so tablet manager has access to the timestamp.
        // There is a corner case when all outputs are empty and no table is locked
        // (the user may ignore atomicity and explicitly ask not to lock his tables,
        // mostly non-atomic ones). However, in this case the tablet may be safely
        // unlocked with null timestamp.
        bool temporarilyRefTimestampHolder = false;
        if (!bulkInsertState.LockedDynamicTables().empty()) {
            temporarilyRefTimestampHolder = true;
            CreateOrRefTimestampHolder(transaction->GetId());
        }

        SetTimestampHolderTimestamp(transaction->GetId(), commitTimestamp);
        for (auto transactionId : bulkInsertState.DescendantTransactionsPresentedInTimestampHolder()) {
            SetTimestampHolderTimestamp(transactionId, commitTimestamp);
        }

        return temporarilyRefTimestampHolder;
    }

    void CommitTransaction(
        TTransaction* transaction,
        const TTransactionCommitOptions& options)
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);
        YT_VERIFY(HasHydraContext());

        NProfiling::TWallTimer timer;

        YT_VERIFY(transaction->IsForeign() || transaction->NativeCommitRevision().Mutation == NHydra::NullRevision);

        auto transactionId = transaction->GetId();

        MaybeValidateWritePermission(transaction);

        auto state = transaction->GetPersistentState();
        if (state == ETransactionState::Committed) {
            YT_TLOG_DEBUG("Transaction is already committed")
                .With("TransactionId", transactionId);
            return;
        }

        if (state != ETransactionState::Active &&
            state != ETransactionState::PersistentCommitPrepared)
        {
            transaction->ThrowInvalidState();
        }

        // This is ensured by PrepareTransactionCommit in the same mutation.
        YT_VERIFY(transaction->GetSuccessorTransactionLeaseCount() == 0);

        bool temporarilyRefTimestampHolder = ProcessBulkInsertStateOnTransactionCommit(transaction, options.CommitTimestamp);

        // On every transaction finish:
        //   1. nested transactions are aborted (and their aborts are
        //      replicated);
        //   2. current transaction finish is replicated to participant (and
        //      external) cells via Hive;
        //   3. Cypress changes caused by transaction finish are handled.
        // At first glance, it's enough to replicate the finish of a topmost
        // transaction in a given subtree since every participant master cell
        // knows transaction hierarchy. But Cypress changes can be replicated to
        // external cells too (e.g. object destruction, waitable lock
        // acquisition). These actions together with transaction finish have to
        // be ordered in the same manner on every cell, so replication of finish
        // for every transaction is unavoidable.
        //
        // Tricky corner case to highlight the problem:
        // Consider the following client code:
        //   topmost_tx = start_tx()
        //   parent_tx = start_tx(tx=topmost_tx)
        //   nested_tx = start_tx(tx=parent_tx)
        //   nested_lock = lock(node, tx=nested_tx)
        //   parent_lock = lock(node, tx=parent_tx, waitable=True)
        //   commit(parent_tx)
        // Expected semantic:
        //   1. nested_tx is aborted;
        //   2. nested_lock is released;
        //   3. parent_lock is acquired since it's pending and there is no other
        //      locks for node;
        //   4. parent_tx is committed;
        //   5. parent_lock is promoted to topmost_tx.
        // Waitable lock acquisition occurs on node's native cell and is
        // replicated to external cell. On the one hand, waitable lock
        // acquisition must happen after nested_tx commit on external cell since
        // lock under parent_tx cannot be acquired while node is still locked
        // under nested_tx. On the other hand, waitable lock acquisition must
        // happen before parent_tx is committed because lock cannot be acquired
        // if transaction is not alive. Therefore, lock acquisition should be
        // replicated exactly between replication of parent_tx commit and
        // nested_tx abort.
        TCompactVector<TTransaction*, 16> nestedTransactions(
            transaction->NestedTransactions().begin(),
            transaction->NestedTransactions().end());
        std::sort(nestedTransactions.begin(), nestedTransactions.end(), TObjectIdComparer());
        for (auto* nestedTransaction : nestedTransactions) {
            YT_TLOG_DEBUG("Aborting nested transaction on parent commit")
                .With("TransactionId", nestedTransaction->GetId())
                .With("ParentId", transactionId);
            TTransactionAbortOptions options{
                .Force = true,
            };
            AbortTransaction(
                nestedTransaction,
                options,
                /*validatePermissions*/ false);
        }
        YT_VERIFY(transaction->NestedTransactions().empty());

        auto mutationRevision = GetCurrentMutationContext()
            ->GetVersion()
            .ToRevision();
        auto sequoiaRevision = mutationRevision;
        if (auto currentSequoiaRevision = GetCurrentSequoiaRevision()) {
            Visit(*currentSequoiaRevision,
                [&] (const TSequoiaRevisionPrepare&) {
                    YT_TLOG_ALERT_IF(
                        IsMirroringToSequoiaEnabled() && IsCypressTransactionMirroredToSequoia(transaction->GetId()),
                        "Mirrored transaction commit is executed outside of Sequoia transaction commit")
                        .With("TransactionId", transaction->GetId());
                },
                [&] (const TSequoiaRevisionCommit& revision) {
                    sequoiaRevision = revision.Revision;
                },
                [] (TSequoiaRevisionDisabled /*disabled*/) { });
        }

        const auto& multicellManager = Bootstrap_->GetMulticellManager();
        // NB: mirrored Cypress transactions are committed with Sequoia
        // transaction actions instead of Hive.
        auto replicateCommitViaHive = !IsCypressTransactionMirroredToSequoia(transactionId) || !GetSequoiaContext();
        if (replicateCommitViaHive && !transaction->ReplicatedToCellTags().empty()) {
            NProto::TReqCommitTransaction request;
            ToProto(request.mutable_transaction_id(), transactionId);
            request.set_commit_timestamp(ToProto(options.CommitTimestamp));
            request.set_native_commit_mutation_revision(ToProto(mutationRevision));
            request.set_native_commit_sequoia_revision(ToProto(sequoiaRevision));
            multicellManager->PostToMasters(request, transaction->ReplicatedToCellTags());
        }
        // Externalized transactions are always finished via Hive.
        if (!transaction->ExternalizedToCellTags().empty()) {
            NProto::TReqCommitTransaction request;
            ToProto(request.mutable_transaction_id(), MakeExternalizedTransactionId(transactionId, multicellManager->GetCellTag()));
            request.set_commit_timestamp(ToProto(options.CommitTimestamp));
            request.set_native_commit_mutation_revision(ToProto(mutationRevision));
            request.set_native_commit_sequoia_revision(ToProto(sequoiaRevision));
            multicellManager->PostToMasters(request, transaction->ExternalizedToCellTags());
        }

        if (IsLeader()) {
            CloseLease(transaction);
        }

        auto activeTransactionCount = MaybeDecrementUserActiveTransactionCount(transaction);

        transaction->SetPersistentState(ETransactionState::Committed);

        TTransactionContextGuard guard(Bootstrap_, transaction, options.CommitTimestamp);
        TransactionCommitted_.Fire(transaction);

        if (temporarilyRefTimestampHolder) {
            UnrefTimestampHolder(transactionId);
        }

        RunCommitTransactionActions(transaction, options);

        if (auto parent = transaction->GetParent()) {
            std::ranges::move(
                transaction->ExportedObjects(),
                std::back_inserter(parent->ExportedObjects()));
            std::ranges::move(
                transaction->ImportedObjects(),
                std::back_inserter(parent->ImportedObjects()));

            const auto& securityManager = Bootstrap_->GetSecurityManager();
            securityManager->RecomputeTransactionAccountResourceUsage(parent);
        }
        transaction->ExportedObjects().clear();
        transaction->ImportedObjects().clear();

        auto* user = transaction->Acd().GetOwner()->AsUser();

        YT_LOG_ACCESS("CommitTransaction", transaction);

        FinishTransaction(transaction);

        auto time = timer.GetElapsedTime();

        YT_TLOG_DEBUG("Transaction committed")
            .With("TransactionId", transactionId)
            .With("User", user->GetName())
            .With("InitiatorId", transaction->GetInitiatorId())
            .WithIf(activeTransactionCount.has_value(), "InitiatorActiveTransactionCount", activeTransactionCount)
            .WithFormat("CommitTimestamp", "%v@%v", options.CommitTimestamp, options.CommitTimestampClusterTag)
            .With("WallTime", time);

        const auto& securityManager = Bootstrap_->GetSecurityManager();
        securityManager->ChargeUser(user, {EUserWorkloadType::Write, 1, time});
    }

    void AbortMasterTransaction(
        TTransaction* transaction,
        const TTransactionAbortOptions& options) override
    {
        YT_TLOG_ALERT_IF(
            transaction->IsCypressTransaction() && IsSequoiaId(transaction->GetId()),
            "Attempt to abort mirrored Cypress transaction in non-Sequoia way")
            .With("TransactionId", transaction->GetId());

        AbortTransaction(
            transaction,
            options,
            /*validatePermissions*/ false);
    }

    void AbortTransaction(
        TTransaction* transaction,
        const TTransactionAbortOptions& options,
        bool validatePermissions)
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        NProfiling::TWallTimer timer;

        auto transactionId = transaction->GetId();

        auto state = transaction->GetPersistentState();
        if (state == ETransactionState::Aborted) {
            YT_TLOG_DEBUG("Transaction is already aborted")
                .With("TransactionId", transactionId);
            return;
        }

        if (state == ETransactionState::PersistentCommitPrepared && !options.Force ||
            state == ETransactionState::Committed)
        {
            transaction->ThrowInvalidState();
        }

        if (transaction->GetSuccessorTransactionLeaseCount() > 0) {
            if (options.Force) {
                DoRevokeLeases(transaction, /*force*/ true);
                YT_VERIFY(transaction->GetSuccessorTransactionLeaseCount() == 0);
            } else {
                ThrowTransactionSuccessorHasLeases(transaction);
            }
        }

        if (validatePermissions) {
            MaybeValidateWritePermission(transaction);
        }

        // See the same place in CommitTransaction().
        TCompactVector<TTransaction*, 16> nestedTransactions(
            transaction->NestedTransactions().begin(),
            transaction->NestedTransactions().end());
        std::sort(nestedTransactions.begin(), nestedTransactions.end(), TObjectIdComparer());
        for (auto* nestedTransaction : nestedTransactions) {
            TTransactionAbortOptions options{
                .Force = true,
            };

            // NB: It's not necessary to replicate every nested transaction's
            // abort since it will be aborted during ancestor's abort anyway.
            AbortTransaction(
                nestedTransaction,
                options,
                /*validatePermissions*/ false);
        }
        YT_VERIFY(transaction->NestedTransactions().empty());

        // NB: see similar place CommitTransaction().
        const auto& multicellManager = Bootstrap_->GetMulticellManager();
        auto replicateAbortViaHive = !IsCypressTransactionMirroredToSequoia(transactionId) || !GetSequoiaContext();
        if (replicateAbortViaHive && !transaction->ReplicatedToCellTags().empty()) {
            NProto::TReqAbortTransaction request;
            ToProto(request.mutable_transaction_id(), transactionId);
            request.set_force(true);
            multicellManager->PostToMasters(request, transaction->ReplicatedToCellTags());
        }
        if (!transaction->ExternalizedToCellTags().empty()) {
            NProto::TReqAbortTransaction request;
            ToProto(request.mutable_transaction_id(), MakeExternalizedTransactionId(transactionId, multicellManager->GetCellTag()));
            request.set_force(true);
            multicellManager->PostToMasters(request, transaction->ExternalizedToCellTags());
        }

        if (IsLeader()) {
            CloseLease(transaction);
        }

        transaction->BulkInsertState().OnTransactionAborted();

        auto activeTransactionCount = MaybeDecrementUserActiveTransactionCount(transaction);

        transaction->SetPersistentState(ETransactionState::Aborted);

        TTransactionContextGuard guard(Bootstrap_, transaction, /*commitTimestamp*/ std::nullopt);
        TransactionAborted_.Fire(transaction);
        RunAbortTransactionActions(transaction, options);

        const auto& objectManager = Bootstrap_->GetObjectManager();
        for (const auto& entry : transaction->ExportedObjects()) {
            auto* object = entry.Object.Get();
            // See ExportObject.
            objectManager->UnrefObject(object);
            const auto& handler = objectManager->GetHandler(object);
            handler->UnexportObject(object, entry.DestinationCellTag, 1);
        }
        for (const auto& object : transaction->ImportedObjects()) {
            object->ImportUnrefObject();
        }
        transaction->ExportedObjects().clear();
        transaction->ImportedObjects().clear();

        auto* user = transaction->Acd().GetOwner()->AsUser();

        YT_LOG_ACCESS("AbortTransaction", transaction);

        FinishTransaction(transaction);

        auto time = timer.GetElapsedTime();

        YT_TLOG_DEBUG("Transaction aborted")
            .With("TransactionId", transactionId)
            .With("User", user->GetName())
            .With("InitiatorId", transaction->GetInitiatorId())
            .WithIf(activeTransactionCount.has_value(), "InitiatorActiveTransactionCount", activeTransactionCount)
            .With("Force", options.Force)
            .With("Title", transaction->GetTitle())
            .With("WallTime", time);

        const auto& securityManager = Bootstrap_->GetSecurityManager();
        securityManager->ChargeUser(user, {EUserWorkloadType::Write, 1, time});
    }

    void ReplicateTransaction(TTransaction* transaction, TCellTagSet dstCellTags)
    {
        YT_VERIFY(IsObjectAlive(transaction));
        YT_VERIFY(transaction->IsNative());
        auto replicatedTransactionId = ExternalizeOrReplicateTransaction(
            transaction,
            dstCellTags,
            /*shouldExternalize*/ false);

        YT_VERIFY(replicatedTransactionId == transaction->GetId());
    }

    TTransactionId ExternalizeTransaction(
        TTransaction* transaction,
        TCellTagSet dstCellTags) override
    {
        if (!transaction) {
            return {};
        }

        return ExternalizeOrReplicateTransaction(transaction, dstCellTags, /*shouldExternalize*/ true);
    }

    TTransactionId ExternalizeOrReplicateTransaction(
        TTransaction* transaction,
        TCellTagSet dstCellTags,
        bool shouldExternalize)
    {
        if (transaction->IsUpload()) {
            return transaction->GetId();
        }

        auto checkTransactionState = [&] (TTransaction* transactionToCheck) {
            auto state = transactionToCheck->GetPersistentState();
            if (state != ETransactionState::Committed && state != ETransactionState::Aborted) {
                return;
            }

            if (transactionToCheck == transaction) {
                YT_TLOG_ALERT("Unexpected transaction state encountered while replicating")
                    .With("TransactionId", transaction->GetId())
                    .With("TransactionState", state);
            } else {
                YT_TLOG_ALERT("Unexpected ancestor transaction state encountered while replicating")
                    .With("TransactionId", transaction->GetId())
                    .With("AncestorTransactionId", transactionToCheck->GetId())
                    .With("AncestorTransactionState", state);
            }
        };

        TCompactVector<std::pair<TTransaction*, TCellTagSet>, 16> transactionsToDstCells;
        for (auto* currentTransaction = transaction; currentTransaction; currentTransaction = currentTransaction->GetParent()) {
            YT_VERIFY(IsObjectAlive(currentTransaction));
            checkTransactionState(currentTransaction);

            transactionsToDstCells.emplace_back(currentTransaction, TCellTagSet());

            for (auto dstCellTag : dstCellTags) {
                if (shouldExternalize) {
                    if (currentTransaction->IsExternalizedToCell(dstCellTag)) {
                        continue;
                    }
                    currentTransaction->ExternalizedToCellTags().insert(dstCellTag);
                } else {
                    if (currentTransaction->IsReplicatedToCell(dstCellTag)) {
                        continue;
                    }
                    currentTransaction->ReplicatedToCellTags().insert(dstCellTag);
                }

                transactionsToDstCells.back().second.insert(dstCellTag);
            }

            if (transactionsToDstCells.back().second.empty()) {
                // Already present on all dst cells.
                transactionsToDstCells.pop_back();
                break;
            }
        }

        std::reverse(transactionsToDstCells.begin(), transactionsToDstCells.end());

        const auto& multicellManager = Bootstrap_->GetMulticellManager();
        for (const auto& [currentTransaction, cellTags] : transactionsToDstCells) {
            auto transactionId = currentTransaction->GetId();
            auto parentTransactionId = GetObjectId(currentTransaction->GetParent());

            auto effectiveTransactionId = transactionId;
            auto effectiveParentTransactionId = parentTransactionId;

            if (shouldExternalize) {
                effectiveTransactionId = MakeExternalizedTransactionId(transactionId, multicellManager->GetCellTag());
                effectiveParentTransactionId = MakeExternalizedTransactionId(parentTransactionId, multicellManager->GetCellTag());

                YT_TLOG_DEBUG("Externalizing transaction")
                    .With("TransactionId", transactionId)
                    .With("ParentTransactionId", parentTransactionId)
                    .With("DstCellTags", cellTags)
                    .With("ExternalizedTransactionId", effectiveTransactionId)
                    .With("ExternalizedParentTransactionId", effectiveParentTransactionId);
            } else {
                YT_TLOG_DEBUG("Replicating transaction")
                    .With("TransactionId", transactionId)
                    .With("ParentTransactionId", parentTransactionId)
                    .With("DstCellTags", cellTags);
            }

            // NB: Technically, an externalized transaction *is* foreign, with its native cell being this one.
            // And it *is* coordinated by this cell, even though there's no corresponding 'native' object.

            PostForeignTransactionStart(
                currentTransaction,
                effectiveTransactionId,
                effectiveParentTransactionId,
                cellTags,
                transaction);
        }

        return shouldExternalize
            ? MakeExternalizedTransactionId(transaction->GetId(), multicellManager->GetCellTag())
            : transaction->GetId();
    }

    TTransactionId GetNearestExternalizedTransactionAncestor(
        TTransaction* transaction,
        TCellTag dstCellTag) override
    {
        if (!transaction) {
            return {};
        }

        if (transaction->IsUpload()) {
            return transaction->GetId();
        }

        // NB: The value of this property is the same among all relative
        // transactions.
        auto externalizationEnabled = IsCypressTransactionType(transaction->GetType());
        const auto& multicellManager = Bootstrap_->GetMulticellManager();
        for (auto* currentTransaction = transaction; currentTransaction; currentTransaction = currentTransaction->GetParent()) {
            if (externalizationEnabled && currentTransaction->IsExternalizedToCell(dstCellTag)) {
                return MakeExternalizedTransactionId(currentTransaction->GetId(), multicellManager->GetCellTag());
            }

            if (!externalizationEnabled && currentTransaction->IsReplicatedToCell(dstCellTag)) {
                return currentTransaction->GetId();
            }
        }

        return {};
    }

    void PostForeignTransactionStart(
        TTransaction* transaction,
        TTransactionId transactionId,
        TTransactionId parentTransactionId,
        TCellTagSet dstCellTags,
        TTransaction* transactionAttributeHolderOverride) override
    {
        NProto::TReqStartForeignTransaction startRequest;

        ToProto(startRequest.mutable_id(), transactionId);

        if (parentTransactionId) {
            ToProto(startRequest.mutable_parent_id(), parentTransactionId);
        }

        if (auto title = transaction->GetTitle()) {
            startRequest.set_title(*title);
        }

        if (GetDynamicConfig()->EnableStartForeignTransactionFixes) {
            if (const auto* attributes = transaction->GetAttributes()) {
                if (auto operationType = attributes->Find("operation_type")) {
                    startRequest.set_operation_type(ToProto(ConvertTo<std::string>(operationType)));
                }
                if (auto operationId = attributes->Find("operation_id")) {
                    startRequest.set_operation_id(ToProto(ConvertTo<std::string>(operationId)));
                }
                if (auto operationTitle = attributes->Find("operation_title")) {
                    startRequest.set_operation_title(ToProto(ConvertTo<std::string>(operationTitle)));
                }
            }

            auto* user = transaction->Acd().GetOwner()->AsUser();
            if (IsObjectAlive(user)) {
                startRequest.set_user(ToProto(user->GetName()));
            } else {
                YT_TLOG_ALERT("Transaction user is not alive")
                    .With("Operation", transaction->GetId() == transactionId
                        ? "replication"
                        : "externalization")
                    .With("TransactionId", transaction->GetId());
            }
        } else {
            // TODO(shakurov): this is a reproduction of an old bug. Remove.
            const auto* attributes = transactionAttributeHolderOverride
                ? transactionAttributeHolderOverride->GetAttributes()
                : transaction->GetAttributes();
            if (attributes) {
                if (auto operationType = attributes->Find("operation_type")) {
                    startRequest.set_operation_type(ToProto(ConvertTo<std::string>(operationType)));
                }
                if (auto operationId = attributes->Find("operation_id")) {
                    startRequest.set_operation_id(ToProto(ConvertTo<std::string>(operationId)));
                }
                if (auto operationTitle = attributes->Find("operation_title")) {
                    startRequest.set_operation_title(ToProto(ConvertTo<std::string>(operationTitle)));
                }
            }
        }

        const auto& multicellManager = Bootstrap_->GetMulticellManager();
        multicellManager->PostToMasters(startRequest, dstCellTags);
    }

    TTransaction* GetTransactionOrThrow(TTransactionId transactionId) override
    {
        VerifyPersistentStateRead();

        auto* transaction = FindTransaction(transactionId);
        if (!IsObjectAlive(transaction)) {
            ThrowNoSuchTransaction(transactionId);
        }
        return transaction;
    }

    ETransactionState GetTransactionStateOrThrow(TTransactionId transactionId) override
    {
        auto* transaction = GetTransactionOrThrow(transactionId);
        return transaction->GetPersistentState();
    }

    TFuture<TInstant> GetLastPingTime(const TTransaction* transaction) override
    {
        VerifyPersistentStateRead();

        return LeaseTracker_->GetLastPingTime(transaction->GetId());
    }

    TFuture<std::optional<std::string>> GetLastPingAddress(const TTransaction* transaction) override
    {
        VerifyPersistentStateRead();

        return LeaseTracker_->GetLastPingAddress(transaction->GetId());
    }

    void SetTransactionTimeout(
        TTransaction* transaction,
        TDuration timeout) override
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        transaction->SetTimeout(timeout);

        if (IsLeader()) {
            LeaseTracker_->SetTimeout(transaction->GetId(), timeout);
        }
    }

    void StageObject(TTransaction* transaction, TObject* object) override
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        YT_VERIFY(transaction->StagedObjects().insert(object).second);
        const auto& objectManager = Bootstrap_->GetObjectManager();
        objectManager->RefObject(object);
    }

    void UnstageObject(
        TTransaction* transaction,
        TObject* object,
        bool recursive) override
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        const auto& objectManager = Bootstrap_->GetObjectManager();
        const auto& handler = objectManager->GetHandler(object);
        handler->UnstageObject(object, recursive);

        if (transaction) {
            YT_VERIFY(transaction->StagedObjects().erase(object) == 1);
            objectManager->UnrefObject(object);
        }
    }

    void ImportObject(TTransaction* transaction, TObject* object) override
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        transaction->ImportedObjects().emplace_back(object);
        object->ImportRefObject();
    }

    using ITransactionManager::RegisterTransactionActionHandlers;

    void RegisterTransactionActionHandlers(TTypeErasedTransactionActionDescriptor descriptor) override
    {
        TTransactionManagerBase::RegisterTransactionActionHandlers(
            std::move(descriptor));
    }

    ITransactionActionStateFactory* GetTransactionActionStateFactory() override
    {
        return this;
    }

    void ExportObject(
        TTransaction* transaction,
        TObject* object,
        TCellTag destinationCellTag) override
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        // The remote master cell holds one ref and after object is removed on a remote,
        // it sends TReqUnrefExportedObjects to remove object here.
        const auto& objectManager = Bootstrap_->GetObjectManager();
        objectManager->RefObject(object);

        // The transaction holds the second ref and removes it after completion.
        // This ref is needed to avoid a race between the destruction
        // of an object on a remote cell and the ending of a transaction,
        // since these events come via Hive from different cells.
        transaction->ExportedObjects().push_back({
            .Object = TStrongObjectPtr<TObject>(object),
            .DestinationCellTag = destinationCellTag,
        });

        const auto& handler = objectManager->GetHandler(object);
        handler->ExportObject(object, destinationCellTag);
    }

    std::unique_ptr<TMutation> CreateStartTransactionMutation(
        TCtxStartTransactionPtr context,
        const NTransactionServer::NProto::TReqStartTransaction& request) override
    {
        return CreateMutation(
            Bootstrap_->GetHydraFacade()->GetHydraManager(),
            std::move(context),
            request,
            &TTransactionManager::HydraStartTransaction,
            this);
    }

    std::unique_ptr<TMutation> CreateRegisterTransactionActionsMutation(
        TCtxRegisterTransactionActionsPtr context) override
    {
        return CreateMutation(
            Bootstrap_->GetHydraFacade()->GetHydraManager(),
            std::move(context),
            &TTransactionManager::HydraRegisterTransactionActions,
            this);
    }

    std::unique_ptr<TMutation> CreateReplicateTransactionsMutation(
        TCtxReplicateTransactionsPtr context) override
    {
        return CreateMutation(
            Bootstrap_->GetHydraFacade()->GetHydraManager(),
            std::move(context),
            &TTransactionManager::HydraReplicateTransactions,
            this);
    }

    std::unique_ptr<TMutation> CreateIssueLeasesMutation(
        TCtxIssueLeasesPtr context) override
    {
        return CreateMutation(
            Bootstrap_->GetHydraFacade()->GetHydraManager(),
            std::move(context),
            &TTransactionManager::HydraIssueLeases,
            this);
    }

    std::unique_ptr<NHydra::TMutation> CreateRegisterLockableDynamicTablesMutation(
        TCtxRegisterLockableDynamicTablesPtr context) override
    {
        return CreateMutation(
            Bootstrap_->GetHydraFacade()->GetHydraManager(),
            std::move(context),
            &TTransactionManager::HydraRegisterLockableDynamicTables,
            this);
    }

    // ITransactionManager implementation.
    bool ParticipatesInCoordinatorCommitBarrier(
        TTransactionId transactionId,
        const TCellIdToStrongOrderingTagList& strongOrderingTags) const override
    {
        auto type = TypeFromId(transactionId);
        if (type != EObjectType::AtomicTabletTransaction) {
            // The controller uses ordered system transactions to merge mirrored Cypress branches into trunk.
            return type == EObjectType::SystemTransaction && !strongOrderingTags.empty();
        }

        // Cypress commits can be untagged. Replica actions add no other tags at prepare.
        bool replicaOnly = !strongOrderingTags.empty() &&
            std::ranges::all_of(strongOrderingTags, [] (const auto& entry) {
                const auto& tags = entry.second;
                return tags.size() == 1 && tags.front() == NApi::NNative::SequoiaReplicasOrderingTag;
            });
        return !replicaOnly;
    }

    TFuture<void> GetReadyToPrepareTransactionCommit(
        const std::vector<TTransactionId>& prerequisiteTransactionIds,
        const std::vector<TCellId>& cellIdsToSyncWith) override
    {
        return GetReadyToPrepareTransactionCommit(
            prerequisiteTransactionIds,
            cellIdsToSyncWith,
            /*transactionIdToRevokeLeases*/ NullTransactionId,
            NRpc::NullMutationId,
            NRpc::GetCurrentAuthenticationIdentity());
    }

    TFuture<void> GetReadyToPrepareTransactionCommit(
        const std::vector<TTransactionId>& prerequisiteTransactionIds,
        const std::vector<TCellId>& cellIdsToSyncWith,
        TTransactionId transactionIdToRevokeLeases,
        NRpc::TMutationId requestMutationId,
        const NRpc::TAuthenticationIdentity& authenticationIdentity)
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        if (prerequisiteTransactionIds.empty() &&
            cellIdsToSyncWith.empty() &&
            !transactionIdToRevokeLeases)
        {
            return OKFuture;
        }

        std::vector<TFuture<void>> asyncResults;
        asyncResults.reserve(cellIdsToSyncWith.size() + 3);

        // TODO(kvk1920): optimize.
        // For mirrored transactions it's enough to lock some rows in
        // "transactions" Sequoia table. Replication isn't necessary here.
        if (!prerequisiteTransactionIds.empty()) {
            const auto& hiveManager = Bootstrap_->GetHiveManager();
            const auto& leaseManager = Bootstrap_->GetLeaseManager();
            const auto& multicellManager = Bootstrap_->GetMulticellManager();

            std::vector<TTransactionId> leaseAgnosticPrerequisiteTransactionIds;
            std::vector<TTransactionId> leaseAwarePrerequisiteTransactionIds;
            leaseAgnosticPrerequisiteTransactionIds.reserve(prerequisiteTransactionIds.size());
            leaseAwarePrerequisiteTransactionIds.reserve(prerequisiteTransactionIds.size());
            for (auto transactionId : prerequisiteTransactionIds) {
                if (IsMirroringToSequoiaEnabled() && IsCypressTransactionMirroredToSequoia(transactionId)) {
                    leaseAwarePrerequisiteTransactionIds.push_back(transactionId);
                } else {
                    leaseAgnosticPrerequisiteTransactionIds.push_back(transactionId);
                }
            }

            SortUnique(leaseAwarePrerequisiteTransactionIds);
            asyncResults.push_back(IssueLeasesForCell(
                leaseAwarePrerequisiteTransactionIds,
                leaseManager,
                hiveManager,
                multicellManager->GetCellId(),
                /*synWithAllLeaseTransactionCoordinators*/ true,
                BIND([multicellManager] (TCellTag cellTag) {
                    return multicellManager->GetCellId(cellTag);
                }),
                BIND([multicellManager] (TCellTag cellTag) {
                    return multicellManager->FindMasterChannel(cellTag, EPeerKind::Leader);
                })));

            const auto& sequoiaManagerConfig = Bootstrap_->GetConfigManager()->GetConfig()->SequoiaManager;
            asyncResults.push_back(RunTransactionReplicationSession(
                /*syncWithUpstream*/ false,
                Bootstrap_,
                leaseAgnosticPrerequisiteTransactionIds,
                IsMirroringToSequoiaEnabled(),
                sequoiaManagerConfig->ReplicateCypressTransactionsViaSeparateSequoiaTransactionPerCoordinator));
        }

        if (!cellIdsToSyncWith.empty()) {
            const auto& hiveManager = Bootstrap_->GetHiveManager();
            for (auto cellId : cellIdsToSyncWith) {
                asyncResults.push_back(hiveManager->SyncWith(cellId, true));
            }
        }

        if (transactionIdToRevokeLeases) {
            NProto::TTransactionFinishRequest finishRequest;
            finishRequest.set_kind(ToProto(ETransactionFinishRequest::Commit));
            NRpc::WriteAuthenticationIdentityToProto(&finishRequest, authenticationIdentity);
            ToProto(finishRequest.mutable_mutation_id(), requestMutationId);
            ToProto(finishRequest.mutable_commit()->mutable_prerequisite_transaction_ids(), prerequisiteTransactionIds);
            asyncResults.push_back(RevokeTransactionLeases(transactionIdToRevokeLeases, &finishRequest));
        }

        return AllSucceeded(std::move(asyncResults));
    }

    void PrepareTransactionCommit(
        TTransactionId transactionId,
        const TTransactionPrepareOptions& options) override
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        auto* transaction = FindTransaction(transactionId);
        if (!IsObjectAlive(transaction)) {
            const auto& config = Bootstrap_->GetDynamicConfig();

            // NB: regular atomic tablet transactions cannot have mater cell
            // participants. Therefore, every atomic tablet transaction on
            // master is a Sequoia transaction.
            if (TypeFromId(transactionId) == EObjectType::AtomicTabletTransaction &&
                config->SequoiaManager->EnableAsyncSequoiaTransactionStart)
            {
                // NB: there is no need for SequoiaRetriableError because
                // participant failures are already retriable.
                THROW_ERROR_EXCEPTION(
                    "No such Sequoia transaction %v on master participant %v",
                    transactionId,
                    Bootstrap_->GetCellTag());
            }
            ThrowNoSuchTransaction(transactionId);
        }

        PrepareTransactionCommit(transaction, options);
    }

    void PrepareTransactionCommit(
        TTransaction* transaction,
        const TTransactionPrepareOptions& options)
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        auto persistent = options.Persistent;

        // Allow preparing transactions in Active and TransientCommitPrepared (for persistent mode) states.
        // This check applies not only to #transaction itself but also to all of its ancestors.
        {
            auto* currentTransaction = transaction;
            while (currentTransaction) {
                auto state = currentTransaction->GetState(persistent);
                if (state != ETransactionState::Active) {
                    currentTransaction->ThrowInvalidState();
                }
                currentTransaction = currentTransaction->GetParent();
            }
        }

        if (transaction->GetSuccessorTransactionLeaseCount() > 0) {
            ThrowTransactionSuccessorHasLeases(transaction);
        }

        MaybeValidateWritePermission(transaction);

        if (!persistent && !options.PrerequisiteTransactionIds.empty()) {
            THROW_ERROR_EXCEPTION("Prerequisite transactions are not supported for a transient transaction commit");
        }

        auto state = transaction->GetState(persistent);
        YT_VERIFY(state == ETransactionState::Active);

        if (transaction->IsNative() &&
            GetDynamicConfig()->Testing->PrerequisiteCheckFailureDuringCommitOfTransactions.contains(transaction->GetId()))
        {
            THROW_ERROR_EXCEPTION(
                NObjectClient::EErrorCode::PrerequisiteCheckFailed,
                "Prerequisite check failed: this failure is requested manually via dynamic config");
        }

        try {
            const auto& leaseManager = Bootstrap_->GetLeaseManager();
            // RefLease crashes if the same lease is referenced twice.
            THashSet<TTransactionId> referencedPrerequisiteTransactionIds;
            for (auto prerequisiteTransactionId : options.PrerequisiteTransactionIds) {
                if (IsCypressTransactionMirroredToSequoia(prerequisiteTransactionId)) {
                    if (!referencedPrerequisiteTransactionIds.insert(prerequisiteTransactionId).second) {
                        continue;
                    }
                    if (auto* lease = leaseManager->FindLease(prerequisiteTransactionId)) {
                        LeasePersistentReferenceTracker_.RefLease(transaction, lease); // May throw on inactive lease.
                    } else {
                        THROW_ERROR_EXCEPTION(
                            NObjectClient::EErrorCode::PrerequisiteCheckFailed,
                            "Prerequisite check failed: lease not found for prerequisite transaction %v",
                            prerequisiteTransactionId)
                            .With("prerequisite_transaction_id", prerequisiteTransactionId)
                            .With("sequoia_transaction_id", transaction->GetId())
                            .With("master_cell_id", Bootstrap_->GetCellId());
                    }
                } else {
                    GetAndValidatePrerequisiteTransaction(prerequisiteTransactionId);
                }
            }
        } catch (const TErrorException& ex) {
            if (ex.Error().GetCode() == NObjectClient::EErrorCode::PrerequisiteCheckFailed) {
                throw;
            }
            // Attempting to reference an inactive lease results in a generic error that needs wrapping.
            THROW_ERROR_EXCEPTION(NObjectClient::EErrorCode::PrerequisiteCheckFailed,
                "Prerequisite check failed")
                .With("sequoia_transaction_id", transaction->GetId())
                .With("master_cell_id", Bootstrap_->GetCellId())
                .With(ex);
        }

        TTransactionContextGuard guard(Bootstrap_, transaction, options.PrepareTimestamp, /*latePrepare*/ options.LatePrepare);

        if (transaction->IsSequoiaTransaction()) {
            try {
                RunPrepareTransactionActions(transaction, options);
            } catch (const std::exception& ex) {
                THROW_ERROR_EXCEPTION(
                    NSequoiaClient::EErrorCode::TransactionActionFailedOnMasterCell,
                    "Prepare action for Sequoia transaction %v failed on master participant %v",
                    transaction->GetId(),
                    Bootstrap_->GetCellId())
                    .With("sequoia_transaction_id", transaction->GetId())
                    .With("master_cell_id", Bootstrap_->GetCellId())
                    .With(ex);
            }
        } else {
            RunPrepareTransactionActions(transaction, options);
        }

        if (!transaction->GetBarrierCookies().empty()) {
            YT_TLOG_DEBUG("Adding transaction to barriers")
                .With("TransactionId", transaction->GetId())
                .With("BarrierTags", MakeShrunkFormattableView(
                    transaction->GetBarrierCookies(),
                    [] (auto* builder, const auto& pair) {
                        builder->AppendFormat("%v", pair.first);
                    },
                    /*limit*/ 100));
        }

        if (!IsRecovery()) {
            auto guard = WriterGuard(BarrierLock_);

            for (const auto& [tag, originalCookie] : transaction->GetBarrierCookies()) {
                YT_VERIFY(originalCookie == InvalidAsyncBarrierCookie);

                auto [it, _] = TagToBarrier_.emplace(
                    std::piecewise_construct,
                    std::forward_as_tuple(tag),
                    std::forward_as_tuple());

                auto cookie = it->second.Insert();
                transaction->RegisterBarrierCookie(tag, cookie);
            }
        }

        if (persistent) {
            transaction->SetPersistentState(ETransactionState::PersistentCommitPrepared);
        } else {
            transaction->SetTransientState(ETransactionState::TransientCommitPrepared);
        }

        YT_TLOG_DEBUG("Transaction commit prepared")
            .With("TransactionId", transaction->GetId())
            .With("Persistent", persistent)
            .WithFormat("PrepareTimestamp", "%v@%v", options.PrepareTimestamp, options.PrepareTimestampClusterTag);
    }

    void PrepareTransactionAbort(
        TTransactionId transactionId,
        const TTransactionAbortOptions& options) override
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        auto* transaction = GetTransactionOrThrow(transactionId);

        auto state = transaction->GetTransientState();
        if (state != ETransactionState::Active && !options.Force) {
            transaction->ThrowInvalidState();
        }
        if (state != ETransactionState::Active) {
            return;
        }

        if (transaction->GetSuccessorTransactionLeaseCount() > 0 && !options.Force) {
            ThrowTransactionSuccessorHasLeases(transaction);
        }

        const auto& securityManager = Bootstrap_->GetSecurityManager();
        TAuthenticatedUserGuard userGuard(securityManager);
        MaybeValidateWritePermission(transaction);

        transaction->SetTransientState(ETransactionState::TransientAbortPrepared);

        YT_TLOG_DEBUG("Transaction abort prepared")
            .With("TransactionId", transaction->GetId());
    }

    THashSet<std::string> GenerateStrongOrderingTags(TTransactionId transactionId) override
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        auto* transaction = FindTransaction(transactionId);
        if (!IsObjectAlive(transaction)) {
            YT_TLOG_DEBUG("Cannot fetch strong ordering tags; no such Sequoia transaction")
                .With("TransactionId", transactionId)
                .With("CellTag", Bootstrap_->GetCellTag());

            return {};
        }

        return TTransactionManagerBase::GenerateStrongOrderingTags(transaction);
    }

    void CommitTransaction(
        TTransactionId transactionId,
        const TTransactionCommitOptions& options,
        TTransaction::TNativeCommitRevision nativeCommitRevision)
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        ValidateMirroredTransactionFinish(transactionId, /*commit*/ true);

        auto* transaction = GetTransactionOrThrow(transactionId);
        transaction->NativeCommitRevision() = nativeCommitRevision;
        CommitTransaction(transaction, options);
    }

    void CommitTransaction(
        TTransactionId transactionId,
        const TTransactionCommitOptions& options) override
    {
        CommitTransaction(
            transactionId,
            options,
            /*nativeCommitMutationRevision*/ {});
    }

    void AbortTransaction(
        TTransactionId transactionId,
        const TTransactionAbortOptions& options) override
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        ValidateMirroredTransactionFinish(transactionId, /*commit*/ false);

        auto* transaction = GetTransactionOrThrow(transactionId);
        AbortTransaction(
            transaction,
            options,
            /*validatePermissions*/ true);
    }

    TFuture<void> PingTransaction(
        TTransactionId transactionId,
        bool pingAncestors,
        std::optional<std::string> pingerAddress) override
    {
        YT_ASSERT_THREAD_AFFINITY_ANY();

        return LeaseTracker_->PingTransaction(transactionId, pingAncestors, pingerAddress);
    }

    TTransactionId FindUsedNonMirroredTransaction(const TCtxStartCypressTransactionPtr& context)
    {
        TTransactionId mirroredSample, nonMirroredSample;

        auto onCypressTransaction = [&] (TTransactionId transactionId) {
            YT_ASSERT(IsCypressTransactionType(TypeFromId(transactionId)));

            if (IsCypressTransactionMirroredToSequoia(transactionId)) {
                mirroredSample = transactionId;
            } else {
                nonMirroredSample = transactionId;
            }
        };

        for (const auto& protoId : context->Request().prerequisite_transaction_ids()) {
            auto transactionId = FromProto<TTransactionId>(protoId);
            if (IsSystemTransactionType(TypeFromId(transactionId))) {
                YT_TLOG_ALERT("Attempt to use system transaction as a prerequisite for Cypress one")
                    .With("SystemTransactionId", transactionId);
                THROW_ERROR_EXCEPTION("System transactions cannot be prerequisites for Cypress ones")
                    .With("system_transaction_id", transactionId);
            } else {
                onCypressTransaction(transactionId);
            }
        }

        auto parentId = FromProto<TTransactionId>(context->Request().parent_id());
        if (parentId) {
            if (IsSystemTransactionType(TypeFromId(parentId))) {
                YT_TLOG_ALERT("Attempt to use system transaction as parent for Cypress one")
                    .With("SystemTransactionId", parentId);
                THROW_ERROR_EXCEPTION("System transactions cannot be parent for Cypress ones")
                    .With("system_transaction_id", parentId);
            } else {
                onCypressTransaction(parentId);
            }
        }

        if (mirroredSample && nonMirroredSample) {
            YT_TLOG_ALERT("Attempt to start Cypress transaction which depends on both mirrored and non-mirrored transaction")
                .With("MirroredTransactionId", mirroredSample)
                .With("NonMirroredTransactionId", nonMirroredSample)
                .With("Title", YT_OPTIONAL_FROM_PROTO(context->Request(), title));
            THROW_ERROR_EXCEPTION(
                "Cypress transaction cannot depend on both mirrored and non-mirrored "
                "transactions at the same time")
                .With("mirrored_transaction_id", mirroredSample)
                .With("non_mirrored_transaction_id", nonMirroredSample);
        }

        return nonMirroredSample;
    }

    void StartCypressTransaction(const TCtxStartCypressTransactionPtr& context) override
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        if (TryReplyFromResponseKeeper(context.Get())) {
            return;
        }

        auto* user = Bootstrap_->GetSecurityManager()->GetUserByNameOrAliasOrThrow(
            context->GetAuthenticationIdentity().User,
            /*activeLifeStageOnly*/ true);
        if (auto error = CheckUserActiveTransactionCount(user); !error.IsOK()) {
            context->Reply(std::move(error));
            return;
        }

        if (IsMirroringToSequoiaEnabled()) {
            auto nonMirroredTransactionId = FindUsedNonMirroredTransaction(context);
            if (!nonMirroredTransactionId) {
                StartCypressTransactionInSequoiaAndReply(Bootstrap_, context);
                return;
            }

            YT_TLOG_WARNING("Mirroring to Sequoia is enabled but non-mirrored Cypress transaction is started")
                .With("TransactionId", nonMirroredTransactionId);
        }

        auto hydraRequest = BuildStartCypressTransactionRequest(
            std::move(context->Request()),
            context->GetAuthenticationIdentity());

        auto mutation = CreateStartCypressTransactionMutation(context, hydraRequest);
        mutation->SetCurrentTraceContext();
        YT_UNUSED_FUTURE(mutation->CommitAndReply(context));
    }

    void ThrowIfDynamicTablesNotLocked(TTransaction* transaction, bool dynamicTablesLocked)
    {
        const auto& bulkInsertState = transaction->BulkInsertState();

        if (!transaction->GetParent() &&
            !bulkInsertState.LockableDynamicTables().empty() &&
            !dynamicTablesLocked)
        {
            THROW_ERROR_EXCEPTION(NTransactionClient::EErrorCode::NeedLockDynamicTablesBeforeCommit,
                "Lock dynamic tables before commit and pass \"dynamic_tables_locked\" flag")
                .With("transaction_id", transaction->GetId())
                .With("lockable_dynamic_tables", ConvertToYsonString(bulkInsertState.LockableDynamicTables(), EYsonFormat::Text));
        }
    }

    void CommitCypressTransaction(const TCtxCommitCypressTransactionPtr& context) override
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        const auto& request = context->Request();
        auto mutationId = context->GetMutationId();
        auto isRetry = context->IsRetry();
        auto transactionId = FromProto<TTransactionId>(request.transaction_id());

        if (!(IsMirroringToSequoiaEnabled() && IsCypressTransactionMirroredToSequoia(transactionId)) &&
            TryReplyFromResponseKeeper(context.Get()))
        {
            return;
        }

        auto* transaction = FindTransaction(transactionId);

        // NB: the main Sequoia tx which handles Cypress tx commit uses Sequoia
        // RK too. The reason of this early check is to not reply with "no such
        // tx" error when tx was just committed and commit-tx response is kept
        // in Sequoia RK.
        if (IsMirroringToSequoiaEnabled() &&
            IsCypressTransactionMirroredToSequoia(transactionId) &&
            !IsObjectAlive(transaction))
        {
            // NB: FinishNonAliveCypressTransactionInSequoia() requires tx to be
            // not alive from master point of view.
            context->ReplyFrom(FinishNonAliveCypressTransactionInSequoia(
                Bootstrap_,
                transactionId,
                mutationId,
                isRetry));
            return;
        }

        if (!IsObjectAlive(transaction)) {
            ThrowNoSuchTransaction(transactionId);
        }

        YT_VERIFY(transaction->IsCypressTransaction());

        ThrowIfDynamicTablesNotLocked(transaction, request.dynamic_tables_locked());

        auto prerequisiteTransactionIds = GetPrerequisiteTransactionIds(context->GetRequestHeader());

        // NB: even if lease issuing or transaction mirroring is disabled leases
        // still have to be revoked properly since Cypress transaction may be
        // started before leases were disabled.
        auto revokeLeases =
            transaction->GetSuccessorTransactionLeaseCount() > 0 || IsCypressTransactionMirroredToSequoia(transactionId);
        if (revokeLeases) {
            const auto& transactionFinisher = Bootstrap_->GetTransactionFinisher();
            transactionFinisher->BeginRequest(context, transaction);
        }

        auto readyEvent = GetReadyToPrepareTransactionCommit(
            prerequisiteTransactionIds,
            /*cellIdsToSyncWith*/ {},
            revokeLeases ? transactionId : NullTransactionId,
            context->GetMutationId(),
            context->GetAuthenticationIdentity());

        TFuture<TSharedRefArray> responseFuture;
        // Fast path.
        if (readyEvent.IsSet() && readyEvent.GetOrCrash().IsOK()) {
            responseFuture = DoCommitTransaction(
                transactionId,
                prerequisiteTransactionIds,
                mutationId,
                context->IsRetry(),
                context->GetRequestId(),
                /*prepareError*/ {});
        } else {
            responseFuture = readyEvent.Apply(
                BIND(
                    &TTransactionManager::DoCommitTransaction,
                    MakeStrong(this),
                    transactionId,
                    prerequisiteTransactionIds,
                    mutationId,
                    context->IsRetry(),
                    context->GetRequestId())
                    .AsyncVia(EpochAutomatonInvoker_));
        }

        context->ReplyFrom(responseFuture.WithDeadline(GetDeadline(context)));
    }

    // COMPAT(h0pless): Remove this after CTxS will be used by clients to manipulate Cypress transactions.
    bool CommitTransaction(TCtxCommitTransactionPtr context) override
    {
        if (GetDynamicConfig()->IgnoreCypressTransactions) {
            return false;
        }

        const auto& request = context->Request();
        auto transactionId = FromProto<TTransactionId>(request.transaction_id());
        auto* transaction = FindTransaction(transactionId);
        if (!transaction || !transaction->IsCypressTransaction()) {
            return false;
        }

        if (TryReplyFromResponseKeeper(context.Get())) {
            return true;
        }

        auto participantCellIds = FromProto<std::vector<TCellId>>(request.participant_cell_ids());
        bool force2PC = request.force_2pc();
        if (force2PC || !participantCellIds.empty()) {
            THROW_ERROR_EXCEPTION("Cypress transactions cannot be committed via 2PC")
                .With("transaction_id", transactionId)
                .With("force_2pc", force2PC)
                .With("participant_cell_ids", participantCellIds);
        }

        ThrowIfDynamicTablesNotLocked(transaction, request.dynamic_tables_locked());

        auto prerequisiteTransactionIds = GetPrerequisiteTransactionIds(context->GetRequestHeader());

        auto revokeLeases =
            transaction->GetSuccessorTransactionLeaseCount() > 0 ||
            IsCypressTransactionMirroredToSequoia(transactionId);
        if (revokeLeases) {
            const auto& transactionFinisher = Bootstrap_->GetTransactionFinisher();
            transactionFinisher->BeginRequest(context, transaction);
        }

        auto readyEvent = GetReadyToPrepareTransactionCommit(
            prerequisiteTransactionIds,
            /*cellIdsToSyncWith*/ {},
            revokeLeases ? transactionId : NullTransactionId,
            context->GetMutationId(),
            context->GetAuthenticationIdentity());

        TFuture<TSharedRefArray> responseFuture;
        // Fast path.
        if (readyEvent.IsSet() && readyEvent.GetOrCrash().IsOK()) {
            responseFuture = DoCommitTransaction(
                transactionId,
                prerequisiteTransactionIds,
                context->GetMutationId(),
                context->IsRetry(),
                context->GetRequestId(),
                /*prepareError*/ {});
        } else {
            responseFuture = readyEvent.Apply(
                BIND(
                    &TTransactionManager::DoCommitTransaction,
                    MakeStrong(this),
                    transactionId,
                    prerequisiteTransactionIds,
                    context->GetMutationId(),
                    context->IsRetry(),
                    context->GetRequestId())
                    .AsyncVia(EpochAutomatonInvoker_));
        }

        context->ReplyFrom(responseFuture.WithDeadline(GetDeadline(context)));
        return true;
    }

    TFuture<TSharedRefArray> DoCommitTransaction(
        TTransactionId transactionId,
        std::vector<TTransactionId> prerequisiteTransactionIds,
        NRpc::TMutationId mutationId,
        bool isRetry,
        NRpc::TRequestId requestId,
        const TError& prepareError)
    {
        if (!prepareError.IsOK()) {
            auto error = TError("Failed to get ready for transaction commit")
                .With(prepareError);
            return MakeFuture<TSharedRefArray>(error);
        }

        const auto& timestampProvider = Bootstrap_->GetTimestampProvider();
        auto asyncTimestamp = timestampProvider->GenerateTimestamps();
        return asyncTimestamp.Apply(
            BIND(
                &TTransactionManager::OnCommitTimestampKnown,
                MakeStrong(this),
                transactionId,
                prerequisiteTransactionIds,
                std::move(mutationId),
                NRpc::GetCurrentAuthenticationIdentity(),
                isRetry,
                requestId)
                    .AsyncVia(EpochAutomatonInvoker_));
    }

    TFuture<TSharedRefArray> OnCommitTimestampKnown(
        TTransactionId transactionId,
        std::vector<TTransactionId> prerequisiteTransactionIds,
        NRpc::TMutationId mutationId,
        NRpc::TAuthenticationIdentity authenticationIdentity,
        bool isRetry,
        NRpc::TRequestId requestId,
        const TErrorOr<TTimestamp>& timestampOrError)
    {
        if (!timestampOrError.IsOK()) {
            auto error = TError("Failed to generate commit timestamp")
                .With(timestampOrError);
            return MakeFuture<TSharedRefArray>(TError(timestampOrError));
        }

        auto commitTimestamp = timestampOrError.Value();
        YT_TLOG_DEBUG("Commit timestamp generated for transaction")
            .With("TransactionId", transactionId)
            .With("CommitTimestamp", commitTimestamp);

        if (IsMirroringToSequoiaEnabled() && IsCypressTransactionMirroredToSequoia(transactionId)) {
            return CommitCypressTransactionInSequoia(
                Bootstrap_,
                transactionId,
                std::move(prerequisiteTransactionIds),
                commitTimestamp,
                authenticationIdentity,
                mutationId,
                isRetry)
                .Apply(BIND([this, this_ = MakeStrong(this), transactionId, requestId] (const TErrorOr<TSharedRefArray>& errorOrResponse) -> TFuture<TSharedRefArray> {
                    // If Cypress transaction commit is failed in late prepare
                    // (e.g. because of prerequisite check failed) then
                    // transaction should be aborted _before_ sending response
                    // to client. Therefore, it's necesseary to wait here for
                    // transaction abort.
                    //
                    // Transaction abort is scheduled via transaction finisher
                    // during Sequoia tansaction action.
                    if (requestId &&
                        !errorOrResponse.IsOK() &&
                        errorOrResponse.FindMatching(NSequoiaClient::EErrorCode::TransactionActionFailedOnMasterCell))
                    {
                        const auto& transactionFinisher = Bootstrap_->GetTransactionFinisher();
                        return transactionFinisher->EndRequestAndGetFailedCommitCompletionFuture(requestId, transactionId)
                            .Apply(BIND([errorOrResponse] {
                                return errorOrResponse.ValueOrThrow();
                            }));
                    }

                    return MakeFuture(errorOrResponse);
                }).AsyncVia(EpochAutomatonInvoker_));
        }

        auto request = BuildCommitCypressTransactionRequest(
            transactionId,
            commitTimestamp,
            prerequisiteTransactionIds,
            authenticationIdentity);

        auto mutation = CreateMutation(HydraManager_, request);
        mutation->SetMutationId(mutationId, isRetry);
        mutation->SetCurrentTraceContext();
        return mutation->Commit().Apply(BIND([=] (const TMutationResponse& rsp) {
            return rsp.Data;
        }));
    }

    void AbortCypressTransaction(const TCtxAbortCypressTransactionPtr& context) override
    {
        const auto& rpcRequest = context->Request();
        auto transactionId = FromProto<TTransactionId>(rpcRequest.transaction_id());
        auto force = rpcRequest.force();
        auto authenticationIdentity = context->GetAuthenticationIdentity();

        if (!(IsMirroringToSequoiaEnabled() && IsCypressTransactionMirroredToSequoia(transactionId)) &&
            TryReplyFromResponseKeeper(context.Get()))
        {
            return;
        }

        auto* transaction = GetTransactionOrThrow(transactionId);
        YT_VERIFY(transaction->IsCypressTransaction());

        if (IsMirroringToSequoiaEnabled() && IsCypressTransactionMirroredToSequoia(transactionId)) {
            Bootstrap_->GetTransactionFinisher()->BeginRequest(context, transaction);

            NProto::TTransactionFinishRequest finishRequest;
            finishRequest.set_kind(ToProto(ETransactionFinishRequest::Abort));
            NRpc::WriteAuthenticationIdentityToProto(&finishRequest, authenticationIdentity);
            ToProto(finishRequest.mutable_mutation_id(), context->GetMutationId());
            finishRequest.mutable_abort()->set_force(force);
            context->ReplyFrom(
                RevokeTransactionLeases(transactionId, &finishRequest)
                .Apply(BIND([context, transactionId, force, authenticationIdentity, this, this_ = MakeStrong(this)] {
                    return AbortCypressTransactionInSequoia(
                        Bootstrap_,
                        transactionId,
                        force,
                        authenticationIdentity,
                        context->GetMutationId(),
                        context->IsRetry());
                }).AsyncVia(EpochAutomatonInvoker_)));
            return;
        }

        auto request = BuildAbortCypressTransactionRequest(
            transactionId,
            force,
            NRpc::GetCurrentAuthenticationIdentity());

        auto mutation = CreateMutation(HydraManager_, request);
        mutation->SetMutationId(context->GetMutationId(), context->IsRetry());

        context->ReplyFrom(DoAbortTransaction(
            std::move(mutation),
            transaction,
            force,
            context->GetAuthenticationIdentity())
            .WithDeadline(GetDeadline(context)));
    }

    // COMPAT(h0pless): Remove this after CTxS will be used by clients to manipulate Cypress transactions.
    bool AbortTransaction(TCtxAbortTransactionPtr context) override
    {
        if (GetDynamicConfig()->IgnoreCypressTransactions) {
            return false;
        }

        const auto& request = context->Request();
        auto transactionId = FromProto<TTransactionId>(request.transaction_id());
        auto force = request.force();
        auto* transaction = FindTransaction(transactionId);
        if (!IsObjectAlive(transaction) || !transaction->IsCypressTransaction()) {
            return false;
        }

        if (TryReplyFromResponseKeeper(context.Get())) {
            return true;
        }

        NProto::TReqAbortCypressTransaction req;
        ToProto(req.mutable_transaction_id(), transactionId);
        req.set_force(force);
        WriteAuthenticationIdentityToProto(&req, NRpc::GetCurrentAuthenticationIdentity());

        Bootstrap_->GetTransactionFinisher()->BeginRequest(context, transaction);

        auto mutation = CreateMutation(HydraManager_, req);
        mutation->SetMutationId(context->GetMutationId(), context->IsRetry());
        mutation->SetCurrentTraceContext();

        context->ReplyFrom(DoAbortTransaction(
            std::move(mutation),
            transaction,
            force,
            context->GetAuthenticationIdentity())
            .WithDeadline(GetDeadline(context)));
        return true;
    }

    TFuture<TSharedRefArray> DoAbortTransaction(
        std::unique_ptr<TMutation> abortMutation,
        TTransaction* transaction,
        bool force,
        const NRpc::TAuthenticationIdentity& authenticationIdentity)
    {
        auto transactionId = transaction->GetId();

        // Fast path.
        if (force || transaction->GetSuccessorTransactionLeaseCount() == 0) {
            return OnTransactionAbortPrepared(
                std::move(abortMutation),
                /*error*/ {});
        } else {
            NProto::TTransactionFinishRequest finishRequest;
            finishRequest.set_kind(ToProto(ETransactionFinishRequest::Abort));
            NRpc::WriteAuthenticationIdentityToProto(&finishRequest, authenticationIdentity);
            ToProto(finishRequest.mutable_mutation_id(), abortMutation->GetMutationId());
            finishRequest.mutable_abort()->set_force(force);
            return RevokeTransactionLeases(transactionId, &finishRequest).Apply(
                BIND(
                    &TTransactionManager::OnTransactionAbortPrepared,
                    MakeStrong(this),
                    Passed(std::move(abortMutation)))
                    .AsyncVia(EpochAutomatonInvoker_));
        }
    }

    TFuture<TSharedRefArray> OnTransactionAbortPrepared(
        std::unique_ptr<TMutation> abortMutation,
        const TError& error)
    {
        if (!error.IsOK()) {
            return MakeFuture<TSharedRefArray>(error);
        }

        return abortMutation->Commit().Apply(BIND([=] (const TMutationResponse& rsp) {
            return rsp.Data;
        }));
    }

    TTransaction* GetAndValidatePrerequisiteTransaction(TTransactionId transactionId) override
    {
        auto* prerequisiteTransaction = FindTransaction(transactionId);
        if (!IsObjectAlive(prerequisiteTransaction)) {
            THROW_ERROR_EXCEPTION(NObjectClient::EErrorCode::PrerequisiteCheckFailed,
                "Prerequisite check failed: transaction %v is missing",
                transactionId);
        }
        if (prerequisiteTransaction->GetPersistentState() != ETransactionState::Active) {
            THROW_ERROR_EXCEPTION(NObjectClient::EErrorCode::PrerequisiteCheckFailed,
                "Prerequisite check failed: transaction %v is in %Qlv state",
                transactionId,
                prerequisiteTransaction->GetPersistentState());
        }

        return prerequisiteTransaction;
    }

    void CreateOrRefTimestampHolder(TTransactionId transactionId) override
    {
        if (auto it = TimestampHolderMap_.find(transactionId)) {
            ++it->second.RefCount;
        }
        TimestampHolderMap_.emplace(transactionId, TTimestampHolder{});
    }

    void SetTimestampHolderTimestamp(TTransactionId transactionId, TTimestamp timestamp) override
    {
        if (auto it = TimestampHolderMap_.find(transactionId)) {
            it->second.Timestamp = timestamp;
        }
    }

    TTimestamp GetTimestampHolderTimestamp(TTransactionId transactionId) override
    {
        if (auto it = TimestampHolderMap_.find(transactionId)) {
            return it->second.Timestamp;
        }
        return NullTimestamp;
    }

    void UnrefTimestampHolder(TTransactionId transactionId) override
    {
        if (auto it = TimestampHolderMap_.find(transactionId)) {
            --it->second.RefCount;
            if (it->second.RefCount == 0) {
                TimestampHolderMap_.erase(it);
            }
        }
    }

    TMutableEntityMap<TTransaction>* MutableTransactionMap() override
    {
        return &TransactionMap_;
    }

    const THashSet<TTransaction*>& ForeignTransactions() const override
    {
        return ForeignTransactions_;
    }

    const THashSet<TTransaction*>& NativeTopmostTransactions() const override
    {
        return NativeTopmostTransactions_;
    }

    const THashSet<TTransaction*>& NativeTransactions() const override
    {
        return NativeTransactions_;
    }

private:
    struct TTimestampHolder
    {
        TTimestamp Timestamp = NullTimestamp;
        i64 RefCount = 1;

        void Persist(const NCellMaster::TPersistenceContext& context)
        {
            using ::NYT::Persist;
            Persist(context, Timestamp);
            Persist(context, RefCount);
        }
    };

    using TCtxCommitCypressTransaction = NRpc::TTypedServiceContext<
        NProto::TReqCommitCypressTransaction,
        TRspCommitTransaction>;
    using TCtxCommitCypressTransactionPtr = TIntrusivePtr<TCtxCommitCypressTransaction>;

    using TCtxAbortCypressTransaction = NRpc::TTypedServiceContext<
        NProto::TReqAbortCypressTransaction,
        TRspCommitTransaction>;
    using TCtxAbortCypressTransactionPtr = TIntrusivePtr<TCtxAbortCypressTransaction>;

    friend class TTransactionTypeHandler;

    const TBoomerangTrackerPtr BoomerangTracker_;

    NProfiling::TBufferedProducerPtr BufferedProducer_;
    NConcurrency::TPeriodicExecutorPtr ProfilingExecutor_;
    NConcurrency::TPeriodicExecutorPtr AlertFlushingExecutor_;

    const ITransactionLeaseTrackerPtr LeaseTracker_;

    TEntityMap<TTransaction> TransactionMap_;

    // COMPAT(h0pless): AbortStuckTransactions.
    std::vector<TTransactionId> StuckTransactions_;

    THashMap<TTransactionId, TTimestampHolder> TimestampHolderMap_;

    THashSet<TTransaction*> ForeignTransactions_;
    THashSet<TTransaction*> NativeTopmostTransactions_;
    THashSet<TTransaction*> NativeTransactions_;

    TLeasePersistentReferenceTracker LeasePersistentReferenceTracker_;

    THashMap<TUserId, int> UserIdToActiveTransactionCount_;

    struct TUserExceededActiveTransactionCountAlertThresholdReport
    {
        std::string Name;
        int AlertThresholdExceededCount = 0;
        int LimitExceededCount = 0;
        int DenyStartTransactionCount = 0;
        int ActiveTransactionCount = 0;
        int Limit = 0;
        int AlertThreshold = 0;
    };
    // This map is transient and used for alert accumulation.
    THashMap<TUserId, TUserExceededActiveTransactionCountAlertThresholdReport> UserIdToActiveTransactionCountExceededAlertReport_;

    YT_DECLARE_SPIN_LOCK(TReaderWriterSpinLock, BarrierLock_);
    // This map is not saved to the snapshot and should not be updated during recovery.
    THashMap<std::string, TAsyncBarrier> TagToBarrier_;

    YT_DECLARE_SPIN_LOCK(TSpinLock, BarrierProfilingLock_);
    // This map is transient and used for profiling.
    std::map<TInstant, int> BarrierTimestampStartMap_;

    // To ensure no data race with config, these values have to be atomic.
    YT_DECLARE_SPIN_LOCK(TReaderWriterSpinLock, ConfigLock_);
    bool EnableWaitUntilPreparedTransactionsFinished_ = false;
    std::optional<TDuration> PreparedTransactionsBarrierDelay_ = std::nullopt;

    DECLARE_THREAD_AFFINITY_SLOT(AutomatonThread);

    // This should become a mutation used to create system transactions only.
    void HydraStartTransaction(
        const TCtxStartTransactionPtr& context,
        NTransactionServer::NProto::TReqStartTransaction* request,
        NTransactionServer::NProto::TRspStartTransaction* response)
    {
        auto identity = NRpc::ParseAuthenticationIdentityFromProto(*request);

        const auto& securityManager = Bootstrap_->GetSecurityManager();
        TAuthenticatedUserGuard userGuard(securityManager, std::move(identity));

        // COMPAT(h0pless): This should always be false when clients will switch to Cypress tx service from tx service.
        auto isCypressTransaction = request->is_cypress_transaction();

        const auto& objectManager = Bootstrap_->GetObjectManager();
        if (!isCypressTransaction) {
            auto* schema = objectManager->GetSchema(EObjectType::SystemTransaction);
            securityManager->ValidatePermission(schema, EPermission::Create);
        } else {
            auto* schema = objectManager->GetSchema(EObjectType::Transaction);
            securityManager->ValidatePermission(schema, EPermission::Create);
        }

        auto parentId = FromProto<TTransactionId>(request->parent_id());
        auto* parent = parentId ? GetTransactionOrThrow(parentId) : nullptr;

        auto prerequisiteTransactionIds = FromProto<std::vector<TTransactionId>>(request->prerequisite_transaction_ids());
        std::vector<TTransactionRawPtr> prerequisiteTransactions;
        for (auto id : prerequisiteTransactionIds) {
            auto* prerequisiteTransaction = GetAndValidatePrerequisiteTransaction(id);
            prerequisiteTransactions.push_back(prerequisiteTransaction);
        }

        auto attributes = request->has_attributes()
            ? FromProto(request->attributes())
            : CreateEphemeralAttributes();

        auto title = request->has_title() ? std::optional(request->title()) : std::nullopt;

        auto timeout = FromProto<TDuration>(request->timeout());

        std::optional<TInstant> deadline;
        if (request->has_deadline()) {
            deadline = FromProto<TInstant>(request->deadline());
        }

        auto replicateToCellTags = FromProto<TCellTagSet>(request->replicate_to_cell_tags());
        auto* transaction = StartTransaction(
            isCypressTransaction ? ETransactionType::Cypress : ETransactionType::System,
            parent,
            prerequisiteTransactions,
            replicateToCellTags,
            timeout,
            deadline,
            title,
            *attributes);

        auto id = transaction->GetId();

        if (response) {
            ToProto(response->mutable_id(), id);
        }

        if (context) {
            context->AnnotateResponse()
                .With("TransactionId", id);
        }
    }

    void HydraPrepareAndCommitStartCypressTransactionInSequoia(
        TTransaction* /*sequoiaTransaction*/,
        NTransactionServer::NProto::TReqStartCypressTransaction* request,
        const TTransactionPrepareOptions& options)
    {
        YT_VERIFY(options.LatePrepare);

        HydraStartCypressTransaction(/*context*/ nullptr, request, /*response*/ nullptr);
    }

    void HydraStartCypressTransaction(
        const TCtxStartCypressTransactionPtr& context,
        NTransactionServer::NProto::TReqStartCypressTransaction* request,
        NProto::TRspStartCypressTransaction* response)
    {
        auto identity = NRpc::ParseAuthenticationIdentityFromProto(*request);

        const auto& securityManager = Bootstrap_->GetSecurityManager();
        TAuthenticatedUserGuard userGuard(securityManager, std::move(identity));

        auto hintId = YT_OPTIONAL_FROM_PROTO(*request, hint_id, TTransactionId)
            .value_or(NullTransactionId);

        if (!hintId || CellTagFromId(hintId) == Bootstrap_->GetCellTag()) {
            const auto& objectManager = Bootstrap_->GetObjectManager();
            auto* schema = objectManager->GetSchema(EObjectType::Transaction);
            securityManager->ValidatePermission(schema, EPermission::Create);
        }

        auto parentId = FromProto<TTransactionId>(request->parent_id());
        auto* parent = parentId ? GetTransactionOrThrow(parentId) : nullptr;

        auto prerequisiteTransactionIds = FromProto<std::vector<TTransactionId>>(request->prerequisite_transaction_ids());
        std::vector<TTransactionRawPtr> prerequisiteTransactions;
        for (auto id : prerequisiteTransactionIds) {
            auto* prerequisiteTransaction = GetAndValidatePrerequisiteTransaction(id);
            prerequisiteTransactions.push_back(prerequisiteTransaction);
        }

        auto attributes = request->has_attributes()
            ? FromProto(request->attributes())
            : CreateEphemeralAttributes();

        auto title = YT_OPTIONAL_FROM_PROTO(*request, title);
        auto timeout = FromProto<TDuration>(request->timeout());
        auto deadline = YT_OPTIONAL_FROM_PROTO(*request, deadline, TInstant);

        auto replicateToCellTags = FromProto<TCellTagSet>(request->replicate_to_cell_tags());
        auto* transaction = StartTransaction(
            ETransactionType::Cypress,
            parent,
            prerequisiteTransactions,
            replicateToCellTags,
            timeout,
            deadline,
            title,
            *attributes,
            hintId);

        auto id = transaction->GetId();

        if (response) {
            ToProto(response->mutable_id(), id);
        }

        if (context) {
            context->AnnotateResponse()
                .With("TransactionId", id);
        }
    }

    void HydraCommitStartForeignTransactionInSequoia(
        TTransaction* /*sequoiaTransaction*/,
        NProto::TReqStartForeignTransaction* request,
        const TTransactionCommitOptions& /*options*/)
    {
        auto hintId = FromProto<TTransactionId>(request->id());
        YT_VERIFY(IsSequoiaId(hintId));

        auto parentId = FromProto<TTransactionId>(request->parent_id());
        YT_VERIFY(!parentId || IsSequoiaId(parentId));

        HydraStartForeignTransaction(request);
    }

    void HydraStartForeignTransaction(NProto::TReqStartForeignTransaction* request)
    {
        auto hintId = FromProto<TTransactionId>(request->id());

        auto parentId = FromProto<TTransactionId>(request->parent_id());
        auto* parent = parentId ? FindTransaction(parentId) : nullptr;
        if (parentId && !parent) {
            THROW_ERROR_EXCEPTION("Failed to start foreign transaction: parent transaction not found")
                .With("transaction_id", hintId)
                .With("parent_transaction_id", parentId);
        }

        const auto& securityManager = Bootstrap_->GetSecurityManager();
        auto* user = securityManager->GetRootUser();
        // COMPAT(shakurov): in 24.2, user will never be null.
        if (request->has_user()) {
            const auto& userName = request->user();
            user = securityManager->FindUserByName(userName, true /*activeLifeStageOnly*/);
            if (!IsObjectAlive(user)) {
                YT_TLOG_ALERT("Foreign transaction user not found, falling back to root")
                    .With("User", userName);
                user = securityManager->GetRootUser();
            }
        }

        // NB: DoStartTransaction below cares about authenticated user.
        TAuthenticatedUserGuard userGuard(securityManager, user);

        auto attributes = CreateEphemeralAttributes();
        if (request->has_operation_type()) {
            attributes->Set("operation_type", request->operation_type());
        }
        if (request->has_operation_id()) {
            attributes->Set("operation_id", request->operation_id());
        }
        if (request->has_operation_title()) {
            attributes->Set("operation_title", request->operation_title());
        }

        auto transactionType = ObjectTypeToTransactionType(TypeFromId(hintId));
        CheckTransactionTypeCoherency(transactionType, hintId);

        auto title = YT_OPTIONAL_FROM_PROTO(*request, title);
        auto* transaction = DoStartTransaction(
            transactionType,
            parent,
            /*prerequisiteTransactions*/ {},
            /*replicatedToCellTags*/ {},
            /*timeout*/ std::nullopt,
            /*deadline*/ std::nullopt,
            title,
            *attributes,
            hintId);
        YT_VERIFY(transaction->GetId() == hintId);
    }

    void HydraRegisterTransactionActions(
        const TCtxRegisterTransactionActionsPtr& /*context*/,
        TReqRegisterTransactionActions* request,
        TRspRegisterTransactionActions* /*response*/)
    {
        auto transactionId = FromProto<TTransactionId>(request->transaction_id());

        auto* transaction = GetTransactionOrThrow(transactionId);

        auto state = transaction->GetPersistentState();
        if (state != ETransactionState::Active) {
            transaction->ThrowInvalidState();
        }

        if (GetDynamicConfig()->ForbidTransactionActionsForCypressTransactions) {
            if (transaction->IsCypressTransaction() && !request->actions().empty()) {
                YT_TLOG_ALERT("Transaction is Cypress but has actions")
                    .With("TransactionId", transaction->GetId())
                    .With("TransactionActionCount", request->actions_size());
                THROW_ERROR_EXCEPTION("Cypress transactions cannot have transaction actions");
            }
        }

        for (const auto& protoData : request->actions()) {
            auto data = FromProto<TTransactionActionData>(protoData);
            auto& action = transaction->Actions().emplace_back(std::move(data));

            YT_TLOG_DEBUG("Transaction action registered")
                .With("TransactionId", transactionId)
                .With("ActionType", action.Type);
        }
    }

    void HydraPrepareTransactionCommit(NProto::TReqPrepareTransactionCommit* request)
    {
        auto transactionId = FromProto<TTransactionId>(request->transaction_id());
        auto prepareTimestamp = FromProto<NTransactionClient::TTimestamp>(request->prepare_timestamp());
        auto identity = NRpc::ParseAuthenticationIdentityFromProto(*request);
        auto expectedPrepareSignature = request->has_expected_prepare_signature()
            ? FromProto<NTransactionClient::TTransactionSignature>(request->expected_prepare_signature())
            : NTransactionClient::FinalTransactionSignature;

        const auto& securityManager = Bootstrap_->GetSecurityManager();
        TAuthenticatedUserGuard userGuard(securityManager, std::move(identity));

        TTransactionPrepareOptions options{
            .Persistent = true,
            .PrepareTimestamp = prepareTimestamp,
            .ExpectedPrepareSignature = expectedPrepareSignature,
        };
        PrepareTransactionCommit(transactionId, options);
    }

    THashSet<std::string> GenerateStrongOrderingTagsForTransactionCommit(auto* request)
    {
        YT_VERIFY(HasHydraContext());

        const auto& config = Bootstrap_->GetConfigManager()->GetConfig();
        if (!config->SequoiaManager->UseFineGrainedOrderingTags) {
            return {};
        }

        auto transactionId = FromProto<TTransactionId>(request->transaction_id());
        YT_VERIFY(IsCypressTransactionMirroredToSequoia(transactionId));

        auto* transaction = FindTransaction(transactionId);
        if (!IsObjectAlive(transaction)) {
            return {};
        }

        THashSet<std::string> tags;
        for (auto& branchedNode : transaction->BranchedNodes()) {
            tags.insert(ToString(branchedNode->GetId()));
        }

        return tags;
    }

    THashSet<std::string> GenerateStrongOrderingTagsCommitTransactionInSequoia(
        TTransaction* /*sequoiaTransaction*/,
        NProto::TReqCommitTransaction* request)
    {
        return GenerateStrongOrderingTagsForTransactionCommit(request);
    }

    void HydraCommitCommitForeignTransactionInSequoia(
        TTransaction* /*sequoiaTransaction*/,
        NProto::TReqCommitTransaction* request,
        const TTransactionCommitOptions& /*options*/)
    {
        auto transactionId = FromProto<TTransactionId>(request->transaction_id());
        YT_VERIFY(IsSequoiaId(transactionId));

        HydraCommitTransaction(request);
    }

    void HydraCommitTransaction(NProto::TReqCommitTransaction* request)
    {
        auto transactionId = FromProto<TTransactionId>(request->transaction_id());
        auto commitTimestamp = FromProto<NTransactionClient::TTimestamp>(request->commit_timestamp());
        auto nativeCommitMutationRevision = FromProto<NHydra::TRevision>(request->native_commit_mutation_revision());

        // COMPAT(kvk1920): SequoiaRevision.
        auto nativeCommitSequoiaRevision = YT_OPTIONAL_FROM_PROTO(*request, native_commit_sequoia_revision, TRevision)
            .value_or(nativeCommitMutationRevision);

        TTransactionCommitOptions options{
            .CommitTimestamp = commitTimestamp,
        };
        CommitTransaction(transactionId, options, {nativeCommitMutationRevision, nativeCommitSequoiaRevision});
    }

    void HydraCommitAbortForeignTransactionInSequoia(
        TTransaction* /*sequoiaTransaction*/,
        NProto::TReqAbortTransaction* request,
        const TTransactionCommitOptions& /*options*/)
    {
        auto transactionId = FromProto<TTransactionId>(request->transaction_id());
        YT_VERIFY(IsSequoiaId(transactionId));
        YT_VERIFY(request->force());

        HydraAbortTransaction(request);
    }

    void HydraAbortTransaction(NProto::TReqAbortTransaction* request)
    {
        auto transactionId = FromProto<TTransactionId>(request->transaction_id());

        TTransactionAbortOptions options{
            .Force = request->force(),
        };
        AbortTransaction(transactionId, options);
    }

    void HydraPrepareCommitCypressTransactionInSequoia(
        TTransaction* /*sequoiaTransaction*/,
        NProto::TReqCommitCypressTransaction* request,
        const TTransactionPrepareOptions& options)
    {
        YT_VERIFY(HasHydraContext());
        YT_VERIFY(options.LatePrepare);

        auto transactionId = FromProto<TTransactionId>(request->transaction_id());
        YT_VERIFY(IsCypressTransactionMirroredToSequoia(transactionId));

        auto identity = NRpc::ParseAuthenticationIdentityFromProto(*request);
        NRpc::TCurrentAuthenticationIdentityGuard identityGuard(&identity);

        auto* transaction = GetTransactionOrThrow(transactionId);

        auto prerequisiteTransactionIds = FromProto<std::vector<TTransactionId>>(request->prerequisite_transaction_ids());

        try {
            TTransactionPrepareOptions prepareOptions{
                .Persistent = true,
                .LatePrepare = true, // Technically true.
                .PrepareTimestamp = FromProto<NTransactionClient::TTimestamp>(request->commit_timestamp()),
                .PrepareTimestampClusterTag = Bootstrap_->GetPrimaryCellTag(),
                .PrerequisiteTransactionIds = prerequisiteTransactionIds,
            };
            PrepareTransactionCommit(transaction, prepareOptions);
        } catch (const std::exception& ex) {
            if (TError(ex).GetNonTrivialCode() != NSecurityClient::EErrorCode::AuthorizationError) {
                TTransactionAbortRequest abortRequest;
                abortRequest.AuthenticationIdentity = identity;
                abortRequest.Force = true;

                const auto& transactionFinisher = Bootstrap_->GetTransactionFinisher();
                transactionFinisher->PersistRequest(transaction, abortRequest, /*update*/ true);
            }

            throw;
        }
    }

    THashSet<std::string> GenerateStrongOrderingTagsCommitCypressTransactionInSequoia(
        TTransaction* /*sequoiaTransaction*/,
        NProto::TReqCommitCypressTransaction* request)
    {
        return GenerateStrongOrderingTagsForTransactionCommit(request);
    }

    void HydraCommitCommitCypressTransactionInSequoia(
        TTransaction* /*sequoiaTransaction*/,
        NProto::TReqCommitCypressTransaction* request,
        const TTransactionCommitOptions& /*options*/)
    {
        auto* transaction = GetTransaction(FromProto<TTransactionId>(request->transaction_id()));

        TTransactionCommitOptions commitOptions{
            .CommitTimestamp = FromProto<NTransactionClient::TTimestamp>(request->commit_timestamp()),
            .CommitTimestampClusterTag = Bootstrap_->GetPrimaryCellTag(),
        };
        CommitTransaction(transaction, commitOptions);
    }

    void PrepareAndCommitCypressTransaction(
        TTransaction* transaction,
        const std::vector<TTransactionId>& prerequisiteTransactionIds,
        TTimestamp commitTimestamp)
    {
        YT_VERIFY(HasHydraContext());

        TTransactionPrepareOptions prepareOptions{
            .Persistent = true,
            .LatePrepare = true, // Technically true.
            .PrepareTimestamp = commitTimestamp,
            .PrepareTimestampClusterTag = Bootstrap_->GetPrimaryCellTag(),
            .PrerequisiteTransactionIds = prerequisiteTransactionIds,
        };
        PrepareTransactionCommit(transaction, prepareOptions);

        TTransactionCommitOptions commitOptions{
            .CommitTimestamp = commitTimestamp,
            .CommitTimestampClusterTag = Bootstrap_->GetPrimaryCellTag(),
        };
        CommitTransaction(transaction, commitOptions);
    }

    void HydraCommitCypressTransaction(
        const TCtxCommitCypressTransactionPtr& /*context*/,
        NProto::TReqCommitCypressTransaction* request,
        TRspCommitTransaction* /*response*/)
    {
        YT_VERIFY(HasHydraContext());

        auto identity = NRpc::ParseAuthenticationIdentityFromProto(*request);
        NRpc::TCurrentAuthenticationIdentityGuard identityGuard(&identity);

        auto transactionId = FromProto<TTransactionId>(request->transaction_id());
        auto* transaction = GetTransactionOrThrow(transactionId);

        const auto& securityManager = Bootstrap_->GetSecurityManager();
        TAuthenticatedUserGuard userGuard(securityManager);

        auto prerequisiteTransactionIds = FromProto<std::vector<TTransactionId>>(request->prerequisite_transaction_ids());

        try {
            PrepareAndCommitCypressTransaction(
                transaction,
                prerequisiteTransactionIds,
                FromProto<NTransactionClient::TTimestamp>(request->commit_timestamp()));
        } catch (const std::exception& ex) {
            YT_TLOG_DEBUG("Failed to commit transaction, aborting")
                .With("TransactionId", transactionId)
                .With(ex);

            TTransactionAbortOptions abortOptions{
                .Force = true,
            };
            AbortTransaction(
                transaction,
                abortOptions,
                /*validatePermissions*/ true);

            throw;
        }
    }

    void HydraPrepareAndCommitAbortCypressTransactionInSequoia(
        TTransaction* /*sequoiaTransaction*/,
        NProto::TReqAbortCypressTransaction* request,
        const TTransactionPrepareOptions& options)
    {
        YT_VERIFY(options.LatePrepare);

        auto transactionId = FromProto<TTransactionId>(request->transaction_id());
        YT_VERIFY(IsCypressTransactionMirroredToSequoia(transactionId));

        HydraAbortCypressTransaction(/*context*/ nullptr, request, /*response*/ nullptr);
    }

    void HydraAbortCypressTransaction(
        const TCtxAbortCypressTransactionPtr& /*context*/,
        NProto::TReqAbortCypressTransaction* request,
        TRspAbortTransaction* /*response*/)
    {
        YT_VERIFY(HasHydraContext());

        auto transactionId = FromProto<TTransactionId>(request->transaction_id());
        auto* transaction = GetTransactionOrThrow(transactionId);

        auto force = request->force();

        auto state = transaction->GetPersistentState();
        if (state != ETransactionState::Active && !force) {
            transaction->ThrowInvalidState();
        }

        if (state != ETransactionState::Active) {
            return;
        }

        auto identity = NRpc::ParseAuthenticationIdentityFromProto(*request);
        NRpc::TCurrentAuthenticationIdentityGuard identityGuard(&identity);

        const auto& securityManager = Bootstrap_->GetSecurityManager();
        TAuthenticatedUserGuard userGuard(securityManager);

        TTransactionAbortOptions abortOptions{
            .Force = force,
        };
        AbortTransaction(
            transaction,
            abortOptions,
            /*validatePermissions*/ true);
    }

    void HydraCommitMarkCypressTransactionsReplicatedToCell(
        TTransaction* /*sequoiaTransaction*/,
        NProto::TReqMarkCypressTransactionsReplicatedToCells* request,
        const TTransactionCommitOptions& /*options*/)
    {
        auto destinationCellTags = FromProto<TCellTagSet>(request->destination_cell_tags());

        for (const auto& protoId : request->transaction_ids()) {
            auto transactionId = FromProto<TTransactionId>(protoId);
            if (auto* transaction = FindTransaction(transactionId)) {
                MarkTransactionReplicated(transaction, destinationCellTags);
            }
        }
    }

    void MaterializeCypressTransactionReplica(NProto::TReqStartForeignTransaction* request)
    {
        YT_VERIFY(HasMutationContext());

        auto transactionId = FromProto<TTransactionId>(request->id());
        if (auto* transaction = FindTransaction(transactionId)) {
            THROW_ERROR_EXCEPTION_IF(transaction->GetPersistentState() != ETransactionState::Active,
                "Transaction already exists but is not active");

            // Concurrent tx replication should not lead to lock conflict.
            return;
        }

        YT_TLOG_ALERT_UNLESS(
            IsCypressTransactionType(TypeFromId(transactionId)),
            "Unexpected transaction object type encountered during replica materialization")
            .With("TransactionId", transactionId);

        HydraStartForeignTransaction(request);
    }

    void HydraCommitMaterializeCypressTransactionReplicas(
        TTransaction* /*sequoiaTransaction*/,
        NProto::TReqMaterializeCypressTransactionReplicas* request,
        const TTransactionCommitOptions& /*options*/)
    {
        for (auto& subrequest : *request->mutable_transactions()) {
            try {
                MaterializeCypressTransactionReplica(&subrequest);
            } catch (const std::exception& ex) {
                YT_TLOG_ALERT("Failed to prepare Cypress transaction replica materialization")
                    .With("TransactionId", FromProto<TTransactionId>(subrequest.id()))
                    .With(ex);
            }
        }
    }

    void HydraReplicateTransactions(
        const TCtxReplicateTransactionsPtr& context,
        TReqReplicateTransactions* request,
        TRspReplicateTransactions* response)
    {
        auto destinationCellTag = static_cast<TCellTag>(request->destination_cell_tag());

        const auto& multicellManager = Bootstrap_->GetMulticellManager();

        TCompactVector<TTransactionId, 4> postedTransactionIds;
        TCompactVector<TTransactionId, 4> skippedTransactionIds;
        TCompactVector<TTransactionId, 4> postedMissingTransactionIds;
        for (const auto& protoTransactionId : request->transaction_ids()) {
            auto transactionId = FromProto<TTransactionId>(protoTransactionId);
            YT_VERIFY(CellTagFromId(transactionId) == Bootstrap_->GetCellTag());

            bool externalize = false;
            if (GetDynamicConfig()->EnableLazyTransactionExternalization) {
                if (IsExternalizedTransactionType(TypeFromId(transactionId))) {
                    externalize = true;
                }
            } else {
                YT_TLOG_DEBUG_IF(
                    IsExternalizedTransactionType(TypeFromId(transactionId)),
                    "Lazy transaction externalization is disabled but someone requested it")
                    .With("TransactionId", transactionId)
                    .WithIf(
                        static_cast<bool>(context),
                        "RequestId",
                        YT_LAZY(context->GetRequestId()));
            }

            auto* transaction = FindTransaction(externalize ? OriginalFromExternalizedTransactionId(transactionId) : transactionId);

            if (!IsObjectAlive(transaction)) {
                NProto::TReqNoteNoSuchTransaction noSuchTransactionRequest;
                ToProto(noSuchTransactionRequest.mutable_id(), transactionId);
                multicellManager->PostToMaster(noSuchTransactionRequest, destinationCellTag);

                postedMissingTransactionIds.push_back(transactionId);

                continue;
            }

            if (externalize) {
                if (transaction->IsExternalizedToCell(destinationCellTag)) {
                    skippedTransactionIds.push_back(transactionId);
                    // Don't post anything.
                    continue;
                }
                ExternalizeTransaction(transaction, {destinationCellTag});
                YT_VERIFY(transaction->IsExternalizedToCell(destinationCellTag));
            } else {
                if (transaction->IsReplicatedToCell(destinationCellTag)) {
                    skippedTransactionIds.push_back(transactionId);
                    // Don't post anything.
                    continue;
                }
                MaybeLogMirroredTransactionReplicationDestination(transactionId, {destinationCellTag});
                ReplicateTransaction(transaction, {destinationCellTag});
                YT_VERIFY(transaction->IsReplicatedToCell(destinationCellTag));
            }

            postedTransactionIds.push_back(transactionId);
        }

        response->set_sync_implied(!postedTransactionIds.empty());

        // NB: may be empty.
        auto boomerangWaveId = FromProto<TBoomerangWaveId>(request->boomerang_wave_id());
        YT_ASSERT(!boomerangWaveId ||
            (request->has_boomerang_wave_id() &&
            request->has_boomerang_wave_size() &&
            request->has_boomerang_mutation_id() &&
            request->has_boomerang_mutation_type() &&
            request->has_boomerang_mutation_data()));
        auto boomerangMutationId = request->has_boomerang_mutation_id()
            ? FromProto<NRpc::TMutationId>(request->boomerang_mutation_id())
            : NRpc::TMutationId();
        auto boomerangWaveSize = request->boomerang_wave_size();

        if (boomerangWaveId) {
            NProto::TReqReturnBoomerang boomerangRequest;

            boomerangRequest.mutable_boomerang_wave_id()->Swap(request->mutable_boomerang_wave_id());
            boomerangRequest.set_boomerang_wave_size(request->boomerang_wave_size());

            boomerangRequest.mutable_boomerang_mutation_id()->Swap(request->mutable_boomerang_mutation_id());
            boomerangRequest.set_boomerang_mutation_type(request->boomerang_mutation_type());
            boomerangRequest.set_boomerang_mutation_data(request->boomerang_mutation_data());

            multicellManager->PostToMaster(boomerangRequest, destinationCellTag);
        }

        if (context) {
            context->AnnotateResponse()
                .With("ReplicatedTransactionIds", postedTransactionIds)
                .With("MissingTransactionIds", postedMissingTransactionIds)
                .With("SkippedTransactionIds", skippedTransactionIds)
                .With("BoomerangMutationId", boomerangMutationId)
                .With("BoomerangWaveId", boomerangWaveId)
                .With("BoomerangWaveSize", boomerangWaveSize);
        }
    }

    void HydraNoteNoSuchTransaction(NProto::TReqNoteNoSuchTransaction* request)
    {
        // NB: This has no effect on the persistent state, but it does notify
        // transient subscribers and does cache transaction absence.
        auto transactionId = FromProto<TTransactionId>(request->id());
        CacheTransactionFinished(transactionId);
    }

    void HydraReturnBoomerang(NProto::TReqReturnBoomerang* request)
    {
        BoomerangTracker_->ProcessReturnedBoomerang(request);
    }

    void HydraCommitReturnBoomerang(
        TTransaction* sequoiaTransaction,
        NProto::TReqReturnBoomerang* request,
        const TTransactionCommitOptions& /*options*/)
    {
        try {
            HydraReturnBoomerang(request);
        } catch (const std::exception& ex) {
            YT_TLOG_ALERT("Error during boomerang transaction action execution")
                .With("SequoiaTransactionId", sequoiaTransaction->GetId())
                .With(ex);
        }
    }

    void HydraRemoveStuckBoomerangWaves(NProto::TReqRemoveStuckBoomerangWaves* request)
    {
        BoomerangTracker_->RemoveStuckBoomerangWaves(request);
    }

    void HydraIssueLeases(
        const TCtxIssueLeasesPtr& /*context*/,
        NProto::TReqIssueLeases* request,
        NProto::TRspIssueLeases* /*response*/)
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);
        YT_VERIFY(HasHydraContext());

        const auto& hiveManager = Bootstrap_->GetHiveManager();

        auto transactionIds = FromProto<std::vector<TTransactionId>>(request->transaction_ids());
        auto cellId = FromProto<TCellId>(request->cell_id());
        auto cellType = TypeFromId(cellId);

        if (!IsValidCellTypeForLeaseIssue(cellType)) {
            YT_TLOG_ALERT("Requested to issue leases for unknown cell type, ignored")
                .With("TransactionIds", transactionIds)
                .With("CellType", cellType);
            return;
        }
        auto* cellLeaseTransactionIds = FindCellLeaseTransactionIds(cellId);
        if (!cellLeaseTransactionIds) {
            THROW_ERROR_EXCEPTION(NRpc::EErrorCode::Unavailable,
                "Requested to issue leases for missing cell")
                .With("transaction_ids", transactionIds)
                .With("cell_id", cellId)
                .With("cell_type", cellType);
        }

        for (auto transactionId : transactionIds) {
            auto* transaction = GetTransactionOrThrow(transactionId);
            if (transaction->GetPersistentState() != ETransactionState::Active) {
                transaction->ThrowInvalidState();
            }
            if (!transaction->IsCypressTransaction()) {
                THROW_ERROR_EXCEPTION("Leases cannot be issued for non-Cypress transactions")
                    .With("transaction_id", transaction->GetId());
            }
            if (transaction->GetTransactionLeasesState() != ETransactionLeasesState::Active) {
                THROW_ERROR_EXCEPTION("Transaction is revoking leases")
                    .With("transaction_id", transaction->GetId())
                    .With("transaction_leases_state", transaction->GetTransactionLeasesState());
            }

            if (RegisterTransactionLease(transaction, cellId, cellLeaseTransactionIds)) {
                NLeaseServer::NProto::TReqRegisterLease message;
                ToProto(message.mutable_lease_id(), transaction->GetId());

                auto mailbox = hiveManager->GetOrCreateCellMailbox(cellId);
                hiveManager->PostMessage(mailbox, message);
            }
        }
    }

    void HydraRegisterLockableDynamicTables(
        const TCtxRegisterLockableDynamicTablesPtr& /*context*/,
        NProto::TReqRegisterLockableDynamicTables* request,
        NProto::TRspRegisterLockableDynamicTables* /*response*/)
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        auto transactionId = FromProto<TTransactionId>(request->transaction_id());
        auto lockableDynamicTablesToAdd = FromProto<std::vector<std::pair<TCellTag, std::vector<TTableId>>>>(request->lockable_dynamic_tables());

        auto* transaction = GetTransactionOrThrow(transactionId);
        auto& bulkInsertState = transaction->BulkInsertState();

        THashSet<TTableId> tableIdsSet;
        for (const auto& [externalCellTag, tableIds] : lockableDynamicTablesToAdd) {
            for (auto tableId : tableIds) {
                if (bulkInsertState.HasConflict(tableId) || !tableIdsSet.insert(tableId).second) {
                    THROW_ERROR_EXCEPTION("Duplicate lockable dynamic table")
                        .With("transaction_id", transactionId)
                        .With("topmost_transaction_id", transaction->GetTopmostTransaction()->GetId())
                        .With("table_id", tableId);
                }
            }
        }

        bulkInsertState.AddLockableDynamicTables(std::move(lockableDynamicTablesToAdd));
    }

    void RevokeLeases(TTransactionId transactionId, const NProto::TTransactionFinishRequest* finishRequest)
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        auto* transaction = FindTransaction(transactionId);
        if (!IsObjectAlive(transaction)) {
            YT_TLOG_DEBUG("Requested to revoke leases for non-existent transaction, ignored")
                .With("TransactionId", transactionId);
            return;
        }

        auto transactionFinisherGuard = Finally([&] {
            const auto& transactionFinisher = Bootstrap_->GetTransactionFinisher();
            if (!finishRequest) {
                YT_TLOG_ALERT("Lease revocation without payload")
                    .With("TransactionId", transactionId);
                return;
            }

            auto* transaction = FindTransaction(transactionId);
            if (!IsObjectAlive(transaction)) {
                return;
            }

            auto fillUserFinishRequest = [&] (TTransactionFinishRequestBase* request) {
                request->MutationId = YT_OPTIONAL_FROM_PROTO(*finishRequest, mutation_id, NRpc::TMutationId)
                    .value_or(NRpc::NullMutationId);
                request->AuthenticationIdentity = NRpc::ParseAuthenticationIdentityFromProto(*finishRequest);
            };

            switch (FromProto<ETransactionFinishRequest>(finishRequest->kind())) {
                case ETransactionFinishRequest::Abort: {
                    TTransactionAbortRequest abortRequest = {.Force = finishRequest->abort().force() };
                    fillUserFinishRequest(&abortRequest);
                    transactionFinisher->PersistRequest(transaction, abortRequest);
                    break;
                }
                case ETransactionFinishRequest::Commit: {
                    TTransactionCommitRequest commitRequest;
                    FromProto(&commitRequest.PrerequisiteTransactionIds, finishRequest->commit().prerequisite_transaction_ids());
                    fillUserFinishRequest(&commitRequest);
                    transactionFinisher->PersistRequest(transaction, commitRequest);
                    break;
                }
                case ETransactionFinishRequest::Expiration:
                    transactionFinisher->PersistRequest(transaction, TTransactionExpirationRequest{}, /*update*/ true);
                    break;
            }
        });

        DoRevokeLeases(transaction, /*force*/ false);
    }

    void HydraPrepareAndCommitRevokeLeases(
        TTransaction* /*sequoiaTransaction*/,
        NProto::TReqRevokeCypressTransactionLeases* request,
        const TTransactionPrepareOptions& options)
    {
        YT_VERIFY(options.LatePrepare);

        auto transactionId = FromProto<TTransactionId>(request->transaction_id());
        RevokeLeases(transactionId, request->has_finish_request() ? &request->finish_request() : nullptr);
    }

    void HydraRevokeLeases(NProto::TReqRevokeLeases* request)
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);
        YT_VERIFY(HasHydraContext());

        auto transactionId = FromProto<TTransactionId>(request->transaction_id());
        RevokeLeases(transactionId, request->has_finish_request() ? &request->finish_request() : nullptr);
    }

    void DoRevokeLeases(TTransaction* transaction, bool force)
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);
        YT_VERIFY(HasHydraContext());

        const auto& hiveManager = Bootstrap_->GetHiveManager();

        auto revokeTransaction = [&] (TTransaction* transaction) {
            YT_TLOG_DEBUG("Revoking leases for transaction")
                .With("TransactionId", transaction->GetId())
                .With("TransactionLeaseCount", transaction->LeaseCellIds().size())
                .With("SuccessorTransactionLeaseCount", transaction->GetSuccessorTransactionLeaseCount());

            transaction->SetTransactionLeasesState(ETransactionLeasesState::Revoking);

            auto leaseCellIds = std::vector(
                transaction->LeaseCellIds().begin(),
                transaction->LeaseCellIds().end());
            Sort(leaseCellIds);
            for (auto cellId : leaseCellIds) {
                auto cellType = TypeFromId(cellId);

                NLeaseServer::NProto::TReqRevokeLease message;
                ToProto(message.mutable_lease_id(), transaction->GetId());
                message.set_force(force);

                auto mailbox = hiveManager->GetOrCreateCellMailbox(cellId);
                hiveManager->PostMessage(mailbox, message);

                if (force) {
                    if (!IsValidCellTypeForLeaseIssue(cellType)) {
                        YT_TLOG_ALERT("Requested to revoke leases for unknown cell type, ignored")
                            .With("TransactionId", transaction->GetId())
                            .With("CellType", cellType);
                        return;
                    }
                    auto* cellLeaseTransactionIds = FindCellLeaseTransactionIds(cellId);
                    if (!cellLeaseTransactionIds) {
                        if (!GetDynamicConfig()->IgnoreMissingLeaseCellsOnForcedTransactionAbort) {
                            THROW_ERROR_EXCEPTION("Requested to revoke leases from missing cell")
                                .With("transaction_id", transaction->GetId())
                                .With("cell_id", cellId)
                                .With("cell_type", cellType);
                        }
                    }
                    UnregisterTransactionLease(transaction, cellId, cellLeaseTransactionIds);
                }
            }
        };
        IterateSuccessorTransactions(transaction, BIND(revokeTransaction));
    }

    bool IsValidCellTypeForLeaseIssue(EObjectType cellType)
    {
        return cellType == EObjectType::TabletCell || cellType == EObjectType::MasterCell;
    }

    THashSet<TTransactionId>* FindCellLeaseTransactionIds(TCellId cellId)
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);
        YT_VERIFY(HasHydraContext());

        const auto& cellManager = Bootstrap_->GetTamedCellManager();
        const auto& multicellManager = Bootstrap_->GetMulticellManager();

        auto cellType = TypeFromId(cellId);

        switch (cellType) {
            case EObjectType::TabletCell: {
                auto* cell = cellManager->FindCell(cellId);
                if (IsObjectAlive(cell)) {
                    return &cell->LeaseTransactionIds();
                }
                return nullptr;
            }
            case EObjectType::MasterCell: {
                return multicellManager->FindLocalMasterIssuedLeaseIds(CellTagFromId(cellId));
            }
            default: {
                YT_TLOG_ALERT("Cell of unknown type requested to handle transaction leases")
                    .With("CellId", cellId)
                    .With("CellType", cellType);
                return nullptr;
            }
        }
    }

    TFuture<void> MaybeCommitTransactionWithoutLeaseRevocation(
        TTransaction* transaction,
        NRpc::TMutationId mutationId,
        const NRpc::TAuthenticationIdentity& identity,
        const std::vector<TTransactionId>& prerequisiteTransactionIds) override
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);
        YT_VERIFY(IsLeader());
        YT_VERIFY(IsObjectAlive(transaction));
        YT_VERIFY(transaction->GetPersistentState() == ETransactionState::Active);

        auto transactionId = transaction->GetId();
        if (!IsCypressTransactionType(TypeFromId(transactionId))) {
            // NB: non-Cypress transaction may use 2PC so it should be committed
            // via transaction supervisor.
            const auto& transactionSupervisor = Bootstrap_->GetTransactionSupervisor();
            return transactionSupervisor->CommitTransaction(transactionId);
        }

        const auto& securityManager = Bootstrap_->GetSecurityManager();
        TAuthenticatedUserGuard userGuard(securityManager, identity);

        return GetReadyToPrepareTransactionCommit(
            prerequisiteTransactionIds,
            {})
            .Apply(BIND(
                &TTransactionManager::DoCommitTransaction,
                MakeStrong(this),
                transactionId,
                prerequisiteTransactionIds,
                mutationId,
                /*isRetry*/ true,
                NRpc::NullRequestId)
                .AsyncVia(EpochAutomatonInvoker_))
            .Apply(BIND(&TTransactionManager::UnwrapResponseError));
    }

    static TError UnwrapResponseError(const TErrorOr<TSharedRefArray>& responseOrError)
    {
        if (!responseOrError.IsOK()) {
            return TError(responseOrError);
        }

        NRpc::NProto::TResponseHeader responseHeader;
        YT_VERIFY(NRpc::TryParseResponseHeader(responseOrError.Value(), &responseHeader));

        if (responseHeader.has_error()) {
            return FromProto<TError>(responseHeader.error());
        }

        return TError{};
    }

    TFuture<void> MaybeAbortTransactionWithoutLeaseRevocation(
        TTransaction* transaction,
        NRpc::TMutationId mutationId,
        const NRpc::TAuthenticationIdentity& identity,
        bool force) override
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);
        YT_VERIFY(IsLeader());
        YT_VERIFY(IsObjectAlive(transaction));
        YT_VERIFY(transaction->GetPersistentState() == ETransactionState::Active);

        auto transactionId = transaction->GetId();

        if (!IsCypressTransactionType(TypeFromId(transactionId))) {
            // NB: non-Cypress transaction may use 2PC so it should be committed
            // via transaction supervisor.
            const auto& transactionSupervisor = Bootstrap_->GetTransactionSupervisor();
            return transactionSupervisor->AbortTransaction(transactionId);
        }

        TFuture<TSharedRefArray> responseFuture;
        if (IsMirroringToSequoiaEnabled() && IsCypressTransactionMirroredToSequoia(transactionId)) {
            responseFuture = AbortCypressTransactionInSequoia(
                Bootstrap_,
                transactionId,
                force,
                identity,
                mutationId,
                /*retry*/ true);
        } else {
            auto request = BuildAbortCypressTransactionRequest(
                transactionId,
                force,
                identity);

            auto mutation = CreateMutation(HydraManager_, request);
            mutation->SetMutationId(mutationId, /*isRetry*/ true);
            responseFuture = OnTransactionAbortPrepared(std::move(mutation), /*error*/ {});
        }

        return responseFuture.Apply(BIND(&TTransactionManager::UnwrapResponseError));
    }

    TFuture<void> MaybeAbortExpiredTransactionWithoutLeaseRevocation(
        TTransaction* transaction) override
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);
        YT_VERIFY(IsLeader());
        YT_VERIFY(IsObjectAlive(transaction));

        auto transactionId = transaction->GetId();

        if (!IsCypressTransactionType(TypeFromId(transactionId))) {
            // NB: non-Cypress transaction may use 2PC so it should be committed
            // via transaction supervisor.
            const auto& transactionSupervisor = Bootstrap_->GetTransactionSupervisor();
            return transactionSupervisor->AbortTransaction(transactionId);
        }

        TFuture<TSharedRefArray> responseFuture;
        if (IsMirroringToSequoiaEnabled() && IsCypressTransactionMirroredToSequoia(transactionId)) {
            responseFuture = AbortExpiredCypressTransactionInSequoia(
                Bootstrap_,
                transactionId);
        } else {
            auto request = BuildAbortCypressTransactionRequest(
                transactionId,
                /*force*/ false,
                NRpc::GetRootAuthenticationIdentity());

            auto mutation = CreateMutation(HydraManager_, request);
            responseFuture = OnTransactionAbortPrepared(std::move(mutation), /*error*/ {});
        }

        return responseFuture.Apply(BIND(&TTransactionManager::UnwrapResponseError));
    }

    TFuture<void> RevokeLeasesForExpiredTransaction(TTransaction* transaction) override
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);
        YT_VERIFY(IsLeader());
        YT_VERIFY(IsObjectAlive(transaction));

        // NB: there is no fast path. Lease revocation cannot be skipped here
        // since abort request is persisted during lease revocation. Abort
        // request must be persisted even if there is already existing abort
        // request since the existing abort request may have non-root user with
        // insufficient rights.
        NProto::TTransactionFinishRequest finishRequest;
        finishRequest.set_kind(ToProto(ETransactionFinishRequest::Expiration));
        finishRequest.mutable_expiration();
        return RevokeTransactionLeases(transaction->GetId(), &finishRequest);
    }

    void RemoveTransactionFromBarriers(TTransaction* transaction)
    {
        if (IsRecovery()) {
            return;
        }

        const auto& barrierCookies = transaction->GetBarrierCookies();
        // Logging and validation, that can be removed once barriers are stable.
        if (!barrierCookies.empty()) {
            YT_TLOG_DEBUG("Attempting to remove transaction from barriers")
                .With("TransactionId", transaction->GetId());

            std::vector<std::string_view> registeredBarrierTags;
            std::vector<std::string_view> unpreparedBarrierTags;
            for (const auto& [tag, cookie] : barrierCookies) {
                if (cookie != InvalidAsyncBarrierCookie) {
                    registeredBarrierTags.push_back(tag);
                } else {
                    unpreparedBarrierTags.push_back(tag);
                }
            }

            YT_VERIFY(registeredBarrierTags.empty() || unpreparedBarrierTags.empty());

            if (!registeredBarrierTags.empty()) {
                YT_TLOG_DEBUG("Removing transaction from barriers")
                    .With("TransactionId", transaction->GetId())
                    .With("BarrierTags", MakeShrunkFormattableView(registeredBarrierTags, TDefaultFormatter(), /*limit*/ 100));
            }
        }

        {
            auto guard = WriterGuard(BarrierLock_);

            for (const auto& [tag, cookie] : barrierCookies) {
                // Transaction might not have been registered yet.
                // This can happen, for example, when prepare fails.
                if (cookie == InvalidAsyncBarrierCookie) {
                    continue;
                }

                auto it = GetIteratorOrCrash(TagToBarrier_, tag);
                it->second.Remove(cookie);

                if (it->second.Empty()) {
                    YT_TLOG_DEBUG("Barrier is empty, removing")
                        .With("BarrierTag", tag);
                    TagToBarrier_.erase(it);
                }
            }
        }
    }

public:
    void FinishTransaction(TTransaction* transaction)
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        RemoveTransactionFromBarriers(transaction);

        const auto& objectManager = Bootstrap_->GetObjectManager();

        for (auto object : transaction->StagedObjects()) {
            const auto& handler = objectManager->GetHandler(object);
            handler->UnstageObject(object, false);
            objectManager->UnrefObject(object);
        }
        transaction->StagedObjects().clear();

        for (auto node : transaction->StagedNodes()) {
            objectManager->UnrefObject(node);
        }
        transaction->StagedNodes().clear();

        auto parent = transaction->GetParent();
        if (parent) {
            EraseOrCrash(parent->NestedTransactions(), transaction);
            objectManager->UnrefObject(transaction);
            transaction->SetParent(nullptr);
        }

        YT_VERIFY(transaction->GetSuccessorTransactionLeaseCount() == 0);

        if (transaction->IsNative()) {
            EraseOrCrash(NativeTransactions_, transaction);
            if (!parent) {
                EraseOrCrash(NativeTopmostTransactions_, transaction);
            }
        } else {
            EraseOrCrash(ForeignTransactions_, transaction);
        }

        LeasePersistentReferenceTracker_.HandleTransactionFinish(transaction);

        for (auto prerequisiteTransaction : transaction->PrerequisiteTransactions()) {
            // NB: Duplicates are fine; prerequisite transactions may be duplicated.
            prerequisiteTransaction->DependentTransactions().erase(transaction);
        }
        transaction->PrerequisiteTransactions().clear();

        TCompactVector<TTransaction*, 16> dependentTransactions(
            transaction->DependentTransactions().begin(),
            transaction->DependentTransactions().end());
        std::sort(dependentTransactions.begin(), dependentTransactions.end(), TObjectIdComparer());
        for (auto* dependentTransaction : dependentTransactions) {
            if (!IsObjectAlive(dependentTransaction)) {
                continue;
            }
            if (dependentTransaction->GetPersistentState() != ETransactionState::Active) {
                continue;
            }
            YT_TLOG_DEBUG("Aborting dependent transaction")
                .With("DependentTransactionId", dependentTransaction->GetId())
                .With("PrerequisiteTransactionId", transaction->GetId());
            TTransactionAbortOptions options{
                .Force = true,
            };
            AbortTransaction(
                dependentTransaction,
                options,
                /*validatePermissions*/ false);
        }
        transaction->DependentTransactions().clear();

        transaction->SetDeadline(std::nullopt);

        const auto& securityManager = Bootstrap_->GetSecurityManager();
        securityManager->ResetTransactionAccountResourceUsage(transaction);

        CacheTransactionFinished(transaction);

        auto transactionId = transaction->GetId();

        // Kill the artificial reference thus destroying the object.
        int refCounter = objectManager->UnrefObject(transaction);
        YT_TLOG_ALERT_UNLESS(refCounter == 0, "Transaction is still alive after finishing")
            .With("TransactionId", transactionId)
            .With("RefCounter", refCounter);
    }

private:
    // Cf. TTransactionPresenceCache::GetTransactionPresence
    bool ShouldCacheTransactionPresence(TTransaction* transaction)
    {
        YT_ASSERT(TypeFromId(transaction->GetId()) == transaction->GetType());
        return ShouldCacheTransactionPresence(transaction->GetId());
    }

    bool ShouldCacheTransactionPresence(TTransactionId transactionId)
    {
        auto transactionType = TypeFromId(transactionId);
        if (transactionType == EObjectType::UploadTransaction ||
            transactionType == EObjectType::UploadNestedTransaction)
        {
            return false;
        }

        if (CellTagFromId(transactionId) == Bootstrap_->GetCellTag()) {
            return false;
        }

        return true;
    }

    void CacheTransactionStarted(TTransaction* transaction)
    {
        if (ShouldCacheTransactionPresence(transaction)) {
            TransactionPresenceCache_->SetTransactionReplicated(transaction->GetId());
        }
    }

    void CacheTransactionFinished(TTransaction* transaction)
    {
        if (ShouldCacheTransactionPresence(transaction)) {
            TransactionPresenceCache_->SetTransactionRecentlyFinished(transaction->GetId());
        }
    }

    void CacheTransactionFinished(TTransactionId transactionId)
    {
        if (ShouldCacheTransactionPresence(transactionId)) {
            TransactionPresenceCache_->SetTransactionRecentlyFinished(transactionId);
        }
    }

    bool RegisterTransactionLease(
        TTransaction* transaction,
        TCellId cellId,
        THashSet<TTransactionId>* cellLeaseTransactionIds)
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);
        YT_VERIFY(HasHydraContext());
        YT_VERIFY(cellLeaseTransactionIds);

        if (!transaction->LeaseCellIds().insert(cellId).second) {
            return false;
        }

        InsertOrCrash(*cellLeaseTransactionIds, transaction->GetId());

        auto accountTransactionLease = [&] (TTransaction* transaction) {
            transaction->SetSuccessorTransactionLeaseCount(
                transaction->GetSuccessorTransactionLeaseCount() + 1);
        };
        IteratePredecessorTransactions(transaction, accountTransactionLease);

        YT_TLOG_DEBUG("Transaction lease registered")
            .With("TransactionId", transaction->GetId())
            .With("CellId", cellId);

        return true;
    }

    bool UnregisterTransactionLease(
        TTransaction* transaction,
        TCellId cellId,
        THashSet<TTransactionId>* cellLeaseTransactionIds) override
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);
        YT_VERIFY(HasHydraContext());

        if (!transaction->LeaseCellIds().erase(cellId)) {
            return false;
        }

        if (cellLeaseTransactionIds) {
            EraseOrCrash(*cellLeaseTransactionIds, transaction->GetId());
        } else {
            YT_LOG_ALERT("Unregistering transaction lease for a missing cell (TransactionId: %v, MissingCellId: %v)",
                GetObjectId(transaction),
                cellId);
        }

        auto discountTransactionLease = [&] (TTransaction* transaction) {
            transaction->SetSuccessorTransactionLeaseCount(
                transaction->GetSuccessorTransactionLeaseCount() - 1);
        };
        IteratePredecessorTransactions(transaction, BIND(discountTransactionLease));

        YT_TLOG_DEBUG("Transaction lease unregistered")
            .With("TransactionId", transaction->GetId())
            .With("CellId", cellId)
            .With("SuccessorLeaseCount", transaction->GetSuccessorTransactionLeaseCount());

        return true;
    }

    /*
     * This function prevents a race between a reply being sent to the client and changes being actually applied.
     *
     * Let's look at a following example:
     * The user sends some mutating request, for simplicity, let's call it SET, waits for a reply and immediately
     * after that sends another request. It doesn't matter if the request is mutating or not, but let's call it GET.
     * SET involves a 2-phase commit with at least one master cell not using the late prepare mode.
     * Again, for illustrative purposes, let's say that there are two master cells.
     * Cell 1 is a coordinator in late-prepare mode.
     * Cell 2 executes actions normally.
     *
     * +------User------+-----Cell 1-----+-----Cell 2-----+
     * |      SET       |                |                |
     * |    waiting     |   Sequoia transaction started   |
     * |    waiting     |   Starting transaction commit   |
     * |    waiting     |                |    prepared    |
     * |    waiting     |    committed   |    prepared    |
     * |    waiting     |          Response sent          |
     * |  Got response  |    committed   |    prepared    |
     * |      GET       |    committed   |    prepared    | <--  GET arrives on a cell where the effects
     * +----------------+----------------+----------------+      of SET are not fully applied yet.
     *
     * This situation is trivially resolved by waiting until there are no more prepared,
     * but not committed transactions.
    */
    TFuture<void> WaitUntilPreparedTransactionsFinished(const std::vector<std::string>& barrierTags) override
    {
        YT_ASSERT_THREAD_AFFINITY_ANY();

        return DoWaitUntilPreparedTransactionsFinished(barrierTags);
    }

    TFuture<void> WaitUntilAllPreparedTransactionsFinished() override
    {
        YT_ASSERT_THREAD_AFFINITY_ANY();

        return DoWaitUntilPreparedTransactionsFinished(TAllBarrierTags{});
    }

    TFuture<void> DoWaitUntilPreparedTransactionsFinished(
        std::variant<TAllBarrierTags, std::vector<std::string>> barrierTags)
    {
        YT_ASSERT_THREAD_AFFINITY_ANY();

        std::optional<TDuration> preparedTransactionsBarrierDelay = std::nullopt;

        {
            auto guard = ReaderGuard(ConfigLock_);

            if (!EnableWaitUntilPreparedTransactionsFinished_) {
                return OKFuture;
            }

            preparedTransactionsBarrierDelay = PreparedTransactionsBarrierDelay_;
        }

        auto delayed = [delay = preparedTransactionsBarrierDelay] (TFuture<void> future) {
            if (delay) {
                return AllSucceeded<void>({std::move(future), TDelayedExecutor::MakeDelayed(*delay)});
            }

            return future;
        };

        // Only for logging.
        std::vector<std::string> tagsAssociatedWithPresentBarriers;

        std::vector<TFuture<void>> barriers;
        {
            auto guard = ReaderGuard(BarrierLock_);
            Visit(barrierTags,
                [&] (TAllBarrierTags) {
                    for (auto& [tag, barrier] : TagToBarrier_) {
                        barriers.push_back(barrier.GetBarrierFuture());
                        tagsAssociatedWithPresentBarriers.push_back(tag);
                    }
                },
                [&] (const std::vector<std::string>& specifiedTags) {
                    for (const auto& tag : specifiedTags) {
                        auto it = TagToBarrier_.find(tag);
                        if (it != TagToBarrier_.end()) {
                            barriers.push_back(it->second.GetBarrierFuture());
                            tagsAssociatedWithPresentBarriers.push_back(tag);
                        }
                    }
                }
            );
        }

        if (barriers.empty()) {
            auto barrierTagList = Visit(barrierTags,
                [] (TAllBarrierTags) {
                    return NLogging::TLoggingTagList()
                        .With("AllBarrierTags", true);
                },
                [] (const std::vector<std::string>& specifiedTags) {
                    return NLogging::TLoggingTagList()
                        .With("BarrierTags", specifiedTags);
                });
            YT_TLOG_DEBUG("No prepared transactions")
                .With(barrierTagList);

            return delayed(OKFuture);
        }

        auto now = GetInstant();
        {
            auto guard = Guard(BarrierProfilingLock_);
            BarrierTimestampStartMap_[now] += 1;
        }

        YT_TLOG_DEBUG("Waiting for barriers")
            .With("BarrierCount", std::ssize(barriers))
            .With("TagsAssociatedWithPresentBarriers", tagsAssociatedWithPresentBarriers);

        auto updateMetrics = BIND([this, this_ = MakeStrong(this), start = now] (const TError& error) {
            auto guard = Guard(BarrierProfilingLock_);
            auto& counter = BarrierTimestampStartMap_[start];
            --counter;

            YT_TLOG_ALERT_IF(counter < 0, "Barrier wait time metrics have negative counter")
                .With("StartTime", start);

            if (counter == 0) {
                BarrierTimestampStartMap_.erase(start);
            }

            return error;
        });

        auto newBarriers = AllSucceeded(barriers)
            .Apply(updateMetrics);

        return delayed(newBarriers);
    }

    void SaveKeys(NCellMaster::TSaveContext& context)
    {
        TransactionMap_.SaveKeys(context);
    }

    void SaveValues(NCellMaster::TSaveContext& context)
    {
        using NYT::Save;

        TransactionMap_.SaveValues(context);
        Save(context, TimestampHolderMap_);
        BoomerangTracker_->Save(context);
        LeasePersistentReferenceTracker_.Save(context);
    }

    void LoadKeys(NCellMaster::TLoadContext& context)
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        TransactionMap_.LoadKeys(context);
    }

    void LoadValues(NCellMaster::TLoadContext& context)
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        using NYT::Load;

        TransactionMap_.LoadValues(context);
        Load(context, TimestampHolderMap_);
        BoomerangTracker_->Load(context);

        // COMPAT(theevilbird)
        if (context.GetVersion() < EMasterReign::RemoveStagedNodesInTransactions ||
            (context.GetVersion() >= EMasterReign::Start_26_2 && context.GetVersion() < EMasterReign::RemoveStagedNodesInTransactions_26_2)) {
            NeedUnrefStagedNodes_ = true;
        }

        // COMPAT(shakurov)
        if ((context.GetVersion() >= EMasterReign::PrerequisiteTransactionsHeldFor2PCViaLeases_26_1 &&
            context.GetVersion() < EMasterReign::Start_26_2) ||
            context.GetVersion() >= EMasterReign::PrerequisiteTransactionsHeldFor2PCViaLeases_26_2)
        {
            LeasePersistentReferenceTracker_.Load(context);
        }
    }

    void OnAfterSnapshotLoaded() override
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        // Reconstruct NativeTransactions and NativeTopmostTransactions.
        for (auto [id, transaction] : TransactionMap_) {
            if (!IsObjectAlive(transaction)) {
                continue;
            }

            if (transaction->IsNative()) {
                InsertOrCrash(NativeTransactions_, transaction);
                if (!transaction->GetParent()) {
                    InsertOrCrash(NativeTopmostTransactions_, transaction);
                }
            } else {
                InsertOrCrash(ForeignTransactions_, transaction);
            }
        }

        // Fill transaction presence cache.
        for (auto [id, transaction] : TransactionMap_) {
            if (IsObjectAlive(transaction)) {
                CacheTransactionStarted(transaction);
            }
        }

        // COMPAT(h0pless): AbortStuckTransactions.
        for (auto [id, transaction] : TransactionMap_) {
            if (!IsCypressTransactionType(transaction->GetType())) {
                continue;
            }

            if (transaction->IsNativeTxExternalizationEnabled()) {
                continue;
            }

            YT_TLOG_ALERT("Found a stuck transaction; aborting")
                .With("TransactionId", id);

            StuckTransactions_.push_back(id);
        }

        // Reconstruct UserIdToActiveTransactionCount.
        for (auto [id, transaction] : TransactionMap_) {
            if (!IsObjectAlive(transaction)) {
                continue;
            }
            auto state = transaction->GetPersistentState();
            if (state == ETransactionState::Active || state == ETransactionState::PersistentCommitPrepared) {
                MaybeIncrementUserActiveTransactionCount(transaction);
            }
        }
        AlertOnUsersExceedingActiveTransactionCountAlertThresholds();

        // COMPAT(theevilbird): EMasterReign::RemoveStagedNodesInTransactions
        if (NeedUnrefStagedNodes_) {
            const auto& objectManager = Bootstrap_->GetObjectManager();
            for (auto [id, transaction] : TransactionMap_) {
                if (!IsObjectAlive(transaction)) {
                    continue;
                }
                for (auto node : transaction->StagedNodes()) {
                    objectManager->UnrefObject(node);
                }
                transaction->StagedNodes().clear();
            }
        }
    }

    void RestoreBarriers()
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        YT_TLOG_DEBUG("Restoring transaction barriers");

        for (auto [id, transaction] : TransactionMap_) {
            if (!IsObjectAlive(transaction)) {
                continue;
            }

            if (transaction->GetPersistentState() != ETransactionState::PersistentCommitPrepared) {
                continue;
            }

            {
                auto guard = WriterGuard(BarrierLock_);

                for (auto [tag, _] : transaction->GetBarrierCookies()) {
                    auto [it, emplaced] = TagToBarrier_.emplace(
                        std::piecewise_construct,
                        std::forward_as_tuple(tag),
                        std::forward_as_tuple());

                    auto cookie = it->second.Insert();
                    transaction->RegisterBarrierCookie(tag, cookie);
                }
            }
        }
    }

    void ClearBarriers(TError error = TError(BarrierAbandonedError))
    {
        YT_TLOG_DEBUG("Clearing transaction barriers");

        auto guard = WriterGuard(BarrierLock_);

        YT_VERIFY(!error.IsOK());

        for (auto& [tag, barrier] : TagToBarrier_) {
            barrier.Clear(error);
        }
        TagToBarrier_.clear();

        // Not clearing BarrierTimestampStartMap_ on purpose here, since it's
        // tied not to the automaton state, but to the requests that are being
        // currently executed.
    }

    void Clear() override
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        TMasterAutomatonPart::Clear();

        TransactionMap_.Clear();
        ForeignTransactions_.clear();
        NativeTopmostTransactions_.clear();
        NativeTransactions_.clear();
        UserIdToActiveTransactionCount_.clear();
        UserIdToActiveTransactionCountExceededAlertReport_.clear();
        TransactionPresenceCache_->Clear();
        // COMPAT(theevilbird): EMasterReign::RemoveStagedNodesInTransactions. Remove after 26.1.
        NeedUnrefStagedNodes_ = false;

        StuckTransactions_.clear();
        ClearBarriers();
        LeasePersistentReferenceTracker_.Clear();
        BoomerangTracker_->Clear();
    }

    void OnStartLeading() override
    {
        TMasterAutomatonPart::OnStartLeading();

        OnStartEpoch();
    }

    void OnStartFollowing() override
    {
        TMasterAutomatonPart::OnStartFollowing();

        OnStartEpoch();
    }

    void OnStartEpoch()
    {
        TransactionPresenceCache_->Start();
    }

    void OnLeaderActive() override
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        TMasterAutomatonPart::OnLeaderActive();

        // Recreate leases for all active transactions.
        for (auto [transactionId, transaction] : TransactionMap_) {
            auto state = transaction->GetTransientState();
            if (state == ETransactionState::Active ||
                state == ETransactionState::PersistentCommitPrepared)
            {
                CreateLease(transaction);
            }
        }

        // NB: all transaction must be registered in lease tracker before its
        // start to avoid "No such tx" errors on ping requests.
        LeaseTracker_->Start();

        BoomerangTracker_->Start();

        for (auto transactionId : StuckTransactions_) {
            auto* transaction = FindTransaction(transactionId);
            if (!IsObjectAlive(transaction)) {
                continue;
            }

            auto request = BuildAbortCypressTransactionRequest(
                transactionId,
                /*force*/ true,
                NRpc::GetRootAuthenticationIdentity());

            auto mutation = CreateMutation(HydraManager_, request);
            mutation->SetMutationId(NRpc::GenerateMutationId(), /*isRetry*/ false);
            YT_UNUSED_FUTURE(mutation->Commit());
        }
    }

    void OnStopLeading() override
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        TMasterAutomatonPart::OnStopLeading();

        BoomerangTracker_->Stop();
        LeaseTracker_->Stop();

        // Reset all transiently prepared transactions back into active state.
        auto error = TError(NRpc::EErrorCode::Unavailable, "Hydra peer has stopped");
        for (auto [transactionId, transaction] : TransactionMap_) {
            transaction->ResetTransientState();

            if (transaction->LeasesRevokedPromise()) {
                transaction->LeasesRevokedPromise().TrySet(error);
                transaction->LeasesRevokedPromise() = NewPromise<void>();
            }
        }

        OnStopEpoch(std::move(error));
    }

    void OnStopFollowing() override
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        TMasterAutomatonPart::OnStopFollowing();

        auto error = TError(NRpc::EErrorCode::Unavailable, "Hydra peer has stopped");
        OnStopEpoch(std::move(error));
    }

    void OnStopEpoch(TError error)
    {
        TransactionPresenceCache_->Stop();

        ClearBarriers(std::move(error));
    }

    void OnRecoveryStarted() override
    {
        TMasterAutomatonPart::OnRecoveryStarted();

        BufferedProducer_->SetEnabled(false);
    }

    void OnRecoveryComplete() override
    {
        TMasterAutomatonPart::OnRecoveryComplete();

        BufferedProducer_->SetEnabled(true);

        RestoreBarriers();
    }

    TFuture<void> GetReadyToEnterReadOnlyMode() override
    {
        return WaitUntilAllPreparedTransactionsFinished();
    }

    void CreateLease(TTransaction* transaction)
    {
        const auto& hydraFacade = Bootstrap_->GetHydraFacade();
        LeaseTracker_->RegisterTransaction(
            transaction->GetId(),
            GetObjectId(transaction->GetParent()),
            transaction->GetTimeout(),
            transaction->GetDeadline(),
            BIND_NO_PROPAGATE(&TTransactionManager::OnTransactionExpired, MakeStrong(this))
                .Via(hydraFacade->GetEpochAutomatonInvoker(EAutomatonThreadQueue::TransactionSupervisor)));
    }

    void CloseLease(TTransaction* transaction)
    {
        LeaseTracker_->UnregisterTransaction(transaction->GetId());
    }

    void OnTransactionExpired(TTransactionId transactionId)
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        auto* transaction = FindTransaction(transactionId);
        if (!IsObjectAlive(transaction)) {
            return;
        }
        if (transaction->GetTransientState() != ETransactionState::Active) {
            return;
        }

        auto traceContextGuard = NTracing::TTraceContextGuard(NTracing::GetOrCreateTraceContext("TransactionExpiration"));

        const auto& transactionFinisher = Bootstrap_->GetTransactionFinisher();
        transactionFinisher->ScheduleExpiredTransactionLeaseRevocation(transaction);
    }

    void IterateSuccessorTransactions(
        TTransaction* transaction,
        TCallback<void(TTransaction*)> callback)
    {
        TCompactSet<TTransaction*, 16> visitedTransactions;
        TCompactQueue<TTransaction*, 16> queue;

        auto tryEnqueue = [&] (TTransaction* transaction) {
            if (visitedTransactions.insert(transaction).second) {
                queue.Push(transaction);
            }
        };

        tryEnqueue(transaction);
        while (!queue.Empty()) {
            auto* currentTransaction = queue.Pop();
            callback(currentTransaction);

            TCompactVector<TTransaction*, 16> nextTransactions(
                currentTransaction->NestedTransactions().size() + currentTransaction->DependentTransactions().size());
            std::ranges::copy(currentTransaction->NestedTransactions(), nextTransactions.begin());
            std::ranges::copy(
                currentTransaction->DependentTransactions(),
                nextTransactions.begin() + currentTransaction->NestedTransactions().size());
            SortUniqueBy(nextTransactions, std::mem_fn(&TTransaction::GetId));
            for (auto* nextTransaction : nextTransactions) {
                tryEnqueue(nextTransaction);
            }
        }
    }

    void IteratePredecessorTransactions(
        TTransaction* transaction,
        auto callback)
    {
        TCompactSet<TTransaction*, 16> visitedTransactions;
        TCompactQueue<TTransaction*, 16> queue;

        auto tryEnqueue = [&] (auto transaction) {
            if (visitedTransactions.insert(transaction).second) {
                queue.Push(transaction);
            }
        };

        tryEnqueue(transaction);
        while (!queue.Empty()) {
            auto* currentTransaction = queue.Pop();
            callback(currentTransaction);

            if (auto nextTransaction = currentTransaction->GetParent()) {
                tryEnqueue(nextTransaction);
            }

            TCompactVector<TTransaction*, 16> prerequisiteTransactions(
                currentTransaction->PrerequisiteTransactions().begin(),
                currentTransaction->PrerequisiteTransactions().end());
            std::sort(
                prerequisiteTransactions.begin(),
                prerequisiteTransactions.end(),
                TObjectIdComparer());
            for (auto* nextTransaction : prerequisiteTransactions) {
                tryEnqueue(nextTransaction);
            }
        }
    }

    TFuture<void> GetLeaseRevocationFuture(TTransactionId transactionId)
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        auto* transaction = FindTransaction(transactionId);
        // Transaction was already committed or aborted. Let commit and abort
        // handlers deal with it.
        if (!IsObjectAlive(transaction) ||
            transaction->GetPersistentState() != ETransactionState::Active)
        {
            return OKFuture;
        }

        if (transaction->GetTransactionLeasesState() == ETransactionLeasesState::Active) {
            YT_TLOG_ALERT("Attempted to subscribe to lease revocation for a transaction in active leasing state")
                .With("TransactionId", transaction->GetId())
                .With("LeasesState", transaction->GetTransactionLeasesState());
            return OKFuture;
        }

        if (GetDynamicConfig()->Testing->ThrowOnLeaseRevocation) {
            auto error = TError("Testing error");
            return MakeFuture<void>(error);
        }

        auto leaseRevocationFuture = transaction->LeasesRevokedPromise().ToFuture();
        return leaseRevocationFuture.ToUncancelable();
    }

    TFuture<void> RevokeTransactionLeases(TTransactionId transactionId, NProto::TTransactionFinishRequest* finishRequest)
    {
        if (IsCypressTransactionMirroredToSequoia(transactionId) && IsMirroringToSequoiaEnabled()) {
            return DoomCypressTransactionInSequoia(Bootstrap_, transactionId, NRpc::GetRootAuthenticationIdentity(), *finishRequest)
                .Apply(BIND(
                    &TTransactionManager::GetLeaseRevocationFuture,
                    MakeStrong(this),
                    transactionId)
                        .AsyncVia(EpochAutomatonInvoker_));
        }

        NProto::TReqRevokeLeases request;
        ToProto(request.mutable_transaction_id(), transactionId);
        if (finishRequest) {
            request.mutable_finish_request()->Swap(finishRequest);
        }
        auto mutation = CreateMutation(HydraManager_, request);
        mutation->SetCurrentTraceContext();
        return mutation->Commit().AsVoid()
            .Apply(BIND(
                &TTransactionManager::GetLeaseRevocationFuture,
                MakeStrong(this),
                transactionId)
                    .AsyncVia(EpochAutomatonInvoker_));
    }

    void OnLeaseRevoked(TLeaseId leaseId, TCellId cellId)
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);
        YT_VERIFY(HasHydraContext());

        auto* transaction = FindTransaction(leaseId);
        if (!IsObjectAlive(transaction)) {
            YT_TLOG_DEBUG("Unknown lease was revoked, ignored")
                .With("LeaseId", leaseId)
                .With("CellId", cellId);
            return;
        }

        auto cellType = TypeFromId(cellId);
        if (!IsValidCellTypeForLeaseIssue(cellType)) {
            YT_TLOG_ALERT("Lease revoked for unknown cell type, ignored")
                .With("TransactionId", transaction->GetId())
                .With("CellType", cellType);
            return;
        }
        auto* cellLeaseTransactionIds = FindCellLeaseTransactionIds(cellId);
        if (!cellLeaseTransactionIds) {
            YT_TLOG_DEBUG("Lease was revoked on missing cell, ignored")
                .With("LeaseId", leaseId)
                .With("CellId", cellId);
            return;
        }

        if (!UnregisterTransactionLease(transaction, cellId, cellLeaseTransactionIds)) {
            YT_TLOG_DEBUG("Unregistered lease was revoked, ignored")
                .With("LeaseId", leaseId)
                .With("CellId", cellId);
        }
    }

    void OnLeaseRemoved(ILease* lease)
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);
        YT_VERIFY(HasHydraContext());

        LeasePersistentReferenceTracker_.HandleLeaseRemoval(lease);
    }

    void OnProfiling()
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        TSensorBuffer buffer;
        if (TransactionPresenceCache_) {
            buffer.AddGauge("/cached_replicated_transaction_count", TransactionPresenceCache_->GetReplicatedTransactionCount());
            buffer.AddGauge("/cached_recently_finished_transaction_count", TransactionPresenceCache_->GetRecentlyFinishedTransactionCount());
            buffer.AddGauge("/subscribed_remote_transaction_replication_count", TransactionPresenceCache_->GetSubscribedRemoteTransactionReplicationCount());
        }

        LeasePersistentReferenceTracker_.OnProfiling(&buffer);

        auto elapsedTime = TDuration::Zero();
        {
            auto now = GetInstant();
            auto guard = Guard(BarrierProfilingLock_);

            if (!BarrierTimestampStartMap_.empty()) {
                elapsedTime = now - BarrierTimestampStartMap_.begin()->first;
            }
        }

        // TODO(h0pless): Support AddEventTimer interface to the buffer.
        // NB: this metric takes into account only currently active barriers,
        // meaning that worst case scenario barrier wait time is equal to the
        // period with which OnProfiling is called.
        buffer.AddGauge("/max_barrier_wait_time", elapsedTime.SecondsFloat());

        const auto& transactionSupervisor = Bootstrap_->GetTransactionSupervisor();
        if (transactionSupervisor) {
            transactionSupervisor->OnProfiling(&buffer);
        }

        if (const auto& transactionFinisher = Bootstrap_->GetTransactionFinisher()) {
            transactionFinisher->OnProfiling(&buffer);
        }

        const auto& securityManager = Bootstrap_->GetSecurityManager();
        for (auto [userId, count] : UserIdToActiveTransactionCount_) {
            auto* user = securityManager->FindUser(userId);
            TWithTagGuard guard(&buffer);
            guard.AddTag("user_id", ToString(userId));
            guard.AddTag("user", IsObjectAlive(user) ? user->GetName() : "<unknown>");
            buffer.AddGauge("/active_transaction_count", count);
        }

        BufferedProducer_->Update(std::move(buffer));
    }

    std::vector<TError> GetAlerts()
    {
        VerifyPersistentStateRead();

        std::vector<TError> alerts;

        const auto& dynamicConfig = GetDynamicConfig();
        int alertThreshold = dynamicConfig->ActiveTransactionCountAlertThreshold;
        int limit = dynamicConfig->ActiveTransactionCountLimit;
        if (limit < alertThreshold) {
            alerts.push_back(TError("Possible transaction_manager misconfiguration: active_transaction_count_alert_threshold is greater than active_transaction_count_limit")
                .With("alert_threshold", alertThreshold)
                .With("limit", limit));
        }

        return alerts;
    }

    void FlushUserActiveTransactionCountAlertThresholdExceededReports()
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        for (const auto& [userId, alertReport] : UserIdToActiveTransactionCountExceededAlertReport_) {
            YT_TLOG_ALERT("User active transaction count exceeded alert threshold")
                .With("User", alertReport.Name)
                .With("ActiveTransactionCount", alertReport.ActiveTransactionCount)
                .With("AlertThreshold", alertReport.AlertThreshold)
                .With("Limit", alertReport.Limit)
                .With("AlertThresholdExceededCount", alertReport.AlertThresholdExceededCount)
                .With("LimitExceededCount", alertReport.LimitExceededCount)
                .With("DenyStartTransactionCount", alertReport.DenyStartTransactionCount);
        }
        UserIdToActiveTransactionCountExceededAlertReport_.clear();
    }

    void FlushAlerts()
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        FlushUserActiveTransactionCountAlertThresholdExceededReports();
    }

    const TDynamicTransactionManagerConfigPtr& GetDynamicConfig()
    {
        return Bootstrap_->GetConfigManager()->GetConfig()->TransactionManager;
    }

    void OnDynamicConfigChanged(TDynamicClusterConfigPtr oldConfig)
    {
        const auto& newConfig = GetDynamicConfig();
        ProfilingExecutor_->SetPeriod(newConfig->ProfilingPeriod);
        AlertFlushingExecutor_->SetPeriod(newConfig->AlertFlushPeriod);

        auto getCypressTransactionMirroringEnabled = [] (const TDynamicClusterConfigPtr& config) {
            const auto& sequoiaManager = config->SequoiaManager;
            return sequoiaManager->Enable && sequoiaManager->EnableCypressTransactionsInSequoia;
        };

        auto mirroringWasEnabled = getCypressTransactionMirroringEnabled(oldConfig);
        auto mirroringEnabled = getCypressTransactionMirroringEnabled(Bootstrap_->GetDynamicConfig());
        if (mirroringEnabled != mirroringWasEnabled) {
            YT_TLOG_INFO("Cypress transaction mirroring toggled")
                .With("Enabled", mirroringEnabled);
        }

        {
            auto guard = WriterGuard(ConfigLock_);

            auto barriersEnabled = newConfig->EnableWaitUntilPreparedTransactionsFinished;
            if (barriersEnabled != EnableWaitUntilPreparedTransactionsFinished_) {
                YT_TLOG_INFO("Barriers for 2pc transactions toggled")
                    .With("Enabled", barriersEnabled);
                EnableWaitUntilPreparedTransactionsFinished_ = barriersEnabled;
            }

            auto newDelay = newConfig->Testing->PreparedTransactionsBarrierDelay;
            if (newDelay != PreparedTransactionsBarrierDelay_) {
                YT_TLOG_INFO("Setting prepared transaction barrier delay")
                    .With("PreviousDelay", PreparedTransactionsBarrierDelay_)
                    .With("NewDelay", newDelay);
                PreparedTransactionsBarrierDelay_ = newDelay;
            }
        }

        const auto& transactionSupervisor = Bootstrap_->GetTransactionSupervisor();
        transactionSupervisor->SetArtificialParticipantCommitDelay(newConfig->Testing->ArtificialParticipantCommitDelay);
    }

    void ThrowTransactionSuccessorHasLeases(TTransaction* transaction)
    {
        THROW_ERROR_EXCEPTION(
            NTransactionClient::EErrorCode::TransactionSuccessorHasLeases,
            "Transaction successor has leases issued")
            .With("transaction_id", transaction->GetId())
            .With("successor_transaction_lease_count", transaction->GetSuccessorTransactionLeaseCount());
    }

    std::unique_ptr<NHydra::TMutation> CreateStartCypressTransactionMutation(
        TCtxStartCypressTransactionPtr context,
        const NProto::TReqStartCypressTransaction& request)
    {
        return CreateMutation(
            Bootstrap_->GetHydraFacade()->GetHydraManager(),
            std::move(context),
            request,
            &TTransactionManager::HydraStartCypressTransaction,
            this);
    }

    bool IsMirroringToSequoiaEnabled()
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        const auto& config = Bootstrap_->GetConfigManager()->GetConfig()->SequoiaManager;
        return config->Enable && config->EnableCypressTransactionsInSequoia;
    }

    void ValidateMirroredTransactionFinish(TTransactionId transactionId, bool commit)
    {
        if (IsCypressTransactionMirroredToSequoia(transactionId) &&
            IsMirroringToSequoiaEnabled() &&
            !GetSequoiaContext())
        {
            YT_TLOG_ALERT("Attempt to finish mirrored transaction via transaction supervisor")
                .With("Action", commit ? "commit" : "abort")
                .With("TransactionId", transactionId);

            THROW_ERROR_EXCEPTION(
                "Cannot %v mirrored transaction via TransactionSupervisor.%vTransaction",
                commit ? "commit" : "abort",
                commit ? "Commit" : "Abort")
                .With("transaction_id", transactionId);
        }
    }

    bool TryReplyFromResponseKeeper(NRpc::TServiceContextWrapper* context)
    {
        if (auto mutationId = context->GetMutationId()) {
            const auto& responseKeeper = Bootstrap_->GetHydraFacade()->GetResponseKeeper();
            if (auto result = responseKeeper->FindRequest(mutationId, context->IsRetry())) {
                context->ReplyFrom(std::move(result));
                return true;
            }
        }

        return false;
    }

    void MaybeValidateWritePermission(TTransaction* transaction)
    {
        if (transaction->IsNative() && !transaction->IsExternalized()) {
            const auto& securityManager = Bootstrap_->GetSecurityManager();
            securityManager->ValidatePermission(transaction, EPermission::Write);
        }
    }

    bool ShouldTransactionContributeToUserActiveTransactionCount(TTransaction* transaction)
    {
        return transaction->IsNative() && transaction->IsCypressTransaction();
    }

    std::optional<int> MaybeIncrementUserActiveTransactionCount(TTransaction* transaction)
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        if (!ShouldTransactionContributeToUserActiveTransactionCount(transaction)) {
            return std::nullopt;
        }
        return ++UserIdToActiveTransactionCount_[transaction->GetInitiatorId()];
    }

    std::optional<int> MaybeDecrementUserActiveTransactionCount(TTransaction* transaction)
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        if (!ShouldTransactionContributeToUserActiveTransactionCount(transaction)) {
            return std::nullopt;
        }

        auto userId = transaction->GetInitiatorId();
        auto it = UserIdToActiveTransactionCount_.insert({userId, 0}).first;
        if (--it->second < 0) {
            YT_TLOG_ALERT("User active transaction count went negative and was reset to zero")
                .With("UserId", userId)
                .With("ActiveTransactionCount", it->second)
                .With("TransactionId", transaction->GetId());
            it->second = 0;
        }
        auto count = it->second;
        if (count == 0) {
            UserIdToActiveTransactionCount_.erase(it);
        }
        return count;
    }

    TError CheckUserActiveTransactionCount(TUser* user)
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        const auto& dynamicConfig = GetDynamicConfig();

        auto [alertThreshold, limit] = user->GetActiveTransactionCountAlertThresholdAndLimitOverride()
            .value_or(TUser::TActiveTransactionCountLimitsOverride{
                .AlertThreshold = dynamicConfig->ActiveTransactionCountAlertThreshold,
                .Limit = dynamicConfig->ActiveTransactionCountLimit,
            });

        int count = GetOrDefault(UserIdToActiveTransactionCount_, user->GetId(), 0);

        bool alertThresholdExceeded = alertThreshold <= count;
        bool limitExceeded = limit <= count;
        bool denyStartTransaction = limitExceeded && dynamicConfig->EnforceActiveTransactionCountLimit &&
            !Bootstrap_->GetSecurityManager()->IsSuperuser(user);

        if (alertThresholdExceeded) {
            auto& alertReport = UserIdToActiveTransactionCountExceededAlertReport_[user->GetId()];
            alertReport.AlertThresholdExceededCount += 1;
            alertReport.LimitExceededCount += limitExceeded;
            alertReport.DenyStartTransactionCount += denyStartTransaction;
            alertReport.ActiveTransactionCount = count;
            alertReport.AlertThreshold = alertThreshold;
            alertReport.Limit = limit;
            if (alertReport.AlertThresholdExceededCount == 1) {
                alertReport.Name = user->GetName();
            }
        }

        if (denyStartTransaction) {
            return TError("Active transaction count limit exceeded")
                .With("user", user->GetName())
                .With("active_transaction_count", count)
                .With("active_transaction_count_limit", limit);
        }
        return TError();
    }

    void AlertOnUsersExceedingActiveTransactionCountAlertThresholds()
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        const auto& securityManager = Bootstrap_->GetSecurityManager();
        for (auto [userId, count] : UserIdToActiveTransactionCount_) {
            if (auto* user = securityManager->FindUser(userId); IsObjectAlive(user)) {
                Y_UNUSED(CheckUserActiveTransactionCount(user));
            } else {
                YT_TLOG_WARNING("User not found, but has non-zero active transaction count")
                    .With("UserId", userId)
                    .With("ActiveTransactionCount", count);
            }
        }

        FlushUserActiveTransactionCountAlertThresholdExceededReports();
    }

    void MaybeLogMirroredTransactionReplicationDestination(TTransactionId transactionId, const TCellTagSet& destinationCellTags)
    {
        if (!IsCypressTransactionMirroredToSequoia(transactionId) || destinationCellTags.empty()) {
            return;
        }

        constexpr static auto AllowedRoles =
            EMasterCellRoles::CypressNodeHost |
            EMasterCellRoles::SequoiaNodeHost |
            EMasterCellRoles::TransactionCoordinator |
            EMasterCellRoles::ExTransactionCoordinator;

        const auto& multicellManager = Bootstrap_->GetMulticellManager();

        TCellTagSet unexpectedCellTags;
        for (auto cellTag : destinationCellTags) {
            auto roles = multicellManager->GetMasterCellRoles(cellTag);
            if (Any(roles & AllowedRoles)) {
                continue;
            }

            unexpectedCellTags.insert(cellTag);
        }

        YT_TLOG_TRACE_IF(!unexpectedCellTags.empty(),
            "Starting mirrored Cypress transaction with replication to master cells with unexpected roles")
            .With("TransactionId", transactionId)
            .With("UnexpectedCellTags", unexpectedCellTags);
    }
};

DEFINE_ENTITY_MAP_ACCESSORS(TTransactionManager, Transaction, TTransaction, TransactionMap_);

////////////////////////////////////////////////////////////////////////////////

ITransactionManagerPtr CreateTransactionManager(TBootstrap* bootstrap)
{
    return New<TTransactionManager>(bootstrap);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NTransactionServer
