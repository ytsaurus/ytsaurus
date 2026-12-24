#include "transaction.h"

#include "cell_commit_session.h"
#include "client.h"
#include "config.h"
#include "connection.h"
#include "helpers.h"
#include "secondary_index_modification.h"
#include "sync_replica_cache.h"
#include "tablet_commit_session.h"
#include "tablet_helpers.h"

#include <yt/yt/ytlib/chaos_client/coordinator_service_proxy.h>

#include <yt/yt/ytlib/chaos_client/proto/coordinator_service.pb.h>

#include <yt/yt/ytlib/hive/cluster_directory.h>
#include <yt/yt/ytlib/hive/cluster_directory_synchronizer.h>
#include <yt/yt/ytlib/hive/downed_cell_tracker.h>

#include <yt/yt/ytlib/queue_client/helpers.h>
#include <yt/yt/ytlib/queue_client/registration_manager.h>

#include <yt/yt/ytlib/queue_client/records/queue_producer_session.record.h>

#include <yt/yt/ytlib/security_client/permission_cache.h>

#include <yt/yt/ytlib/table_client/helpers.h>
#include <yt/yt/ytlib/table_client/hunks.h>
#include <yt/yt/ytlib/table_client/schema.h>

#include <yt/yt/ytlib/tablet_client/tablet_service_proxy.h>

#include <yt/yt/ytlib/transaction_client/action.h>
#include <yt/yt/ytlib/transaction_client/transaction_manager.h>
#include <yt/yt/ytlib/transaction_client/transaction_service_proxy.h>

#include <yt/yt/client/api/dynamic_table_transaction_mixin.h>
#include <yt/yt/client/api/queue_transaction_mixin.h>

#include <yt/yt/client/chaos_client/chaos_lease.h>
#include <yt/yt/client/chaos_client/replication_card_cache.h>

#include <yt/yt/client/object_client/helpers.h>

#include <yt/yt/client/queue_client/consumer_client.h>

#include <yt/yt/client/table_client/name_table.h>
#include <yt/yt/client/table_client/record_helpers.h>
#include <yt/yt/client/table_client/row_buffer.h>
#include <yt/yt/client/table_client/wire_protocol.h>

#include <yt/yt/client/tablet_client/table_mount_cache.h>

#include <yt/yt/client/transaction_client/helpers.h>
#include <yt/yt/client/transaction_client/timestamp_provider.h>

#include <yt/yt/core/compression/codec.h>

#include <yt/yt/core/concurrency/action_queue.h>

#include <yt/yt/core/misc/sliding_window.h>

#include <yt/yt/library/query/engine_api/column_evaluator.h>

#include <yt/yt_proto/yt/client/table_chunk_format/proto/wire_protocol.pb.h>

#include <library/cpp/yt/misc/range_formatters.h>

#include <library/cpp/iterator/zip.h>

namespace NYT::NApi::NNative {

using namespace NYPath;
using namespace NTransactionClient;
using namespace NHiveClient;
using namespace NObjectClient;
using namespace NCypressClient;
using namespace NTabletClient;
using namespace NTableClient;
using namespace NQueryClient;
using namespace NChaosClient;
using namespace NYson;
using namespace NYTree;
using namespace NConcurrency;
using namespace NRpc;
using namespace NChunkClient;
using namespace NQueueClient;

////////////////////////////////////////////////////////////////////////////////

namespace {

////////////////////////////////////////////////////////////////////////////////

TTypeErasedRow GetTypeErasedRow(const TRowModification& modification)
{
    return Visit(modification,
        [] (const NRowModifications::TWriteRow& modification) {
            return modification.Row.ToTypeErasedRow();
        },
        [] (const NRowModifications::TDeleteRow& modification) {
            return modification.Key.ToTypeErasedRow();
        },
        [] (const NRowModifications::TVersionedWriteRow& modification) {
            return modification.Row;
        },
        [] (const NRowModifications::TWriteAndLockRow& modification) {
            return modification.Row.ToTypeErasedRow();
        });
}

bool IsVersionedRow(bool isVersionedWrite, const TTableMountInfoPtr& tableInfo)
{
    return isVersionedWrite && tableInfo->IsSorted();
}

TLockMask GetLocks(const TRowModification& modification)
{
    return Visit(modification,
        [] (const NRowModifications::TWriteRow&) -> TLockMask {
            return {};
        },
        [] (const NRowModifications::TDeleteRow&) -> TLockMask {
            return {};
        },
        [] (const NRowModifications::TVersionedWriteRow&) -> TLockMask {
            return {};
        },
        [] (const NRowModifications::TWriteAndLockRow& modification) {
            return modification.Locks;
        });
}

void ValidateChaosLeaseType(const TTransactionId& prerequisiteId, const std::string& path)
{
    auto prerequisiteType = TypeFromId(prerequisiteId);
    if (!IsChaosLeaseType(prerequisiteType)) {
        THROW_ERROR_EXCEPTION(
            "Transaction commit affects chaos tables, only chaos leases allowed as prerequisite ids")
            .With("prerequisite_id", prerequisiteId)
            .With("prerequisite_type", prerequisiteType)
            .With("table_path", path);
    }
}

////////////////////////////////////////////////////////////////////////////////

} // namespace

////////////////////////////////////////////////////////////////////////////////

DEFINE_ENUM(ETransactionState,
    (Active)
    (Committing)
    (Committed)
    (Flushing)
    (Flushed)
    (Aborted)
    (Detached)
);

DECLARE_REFCOUNTED_CLASS(TTransaction)

class TTransaction
    : public virtual ITransaction
    , public TDynamicTableTransactionMixin
    , public TQueueTransactionMixin
{
public:
    TTransaction(
        IClientPtr client,
        NTransactionClient::TTransactionPtr transaction,
        NLogging::TLogger logger)
        : Client_(std::move(client))
        , Transaction_(std::move(transaction))
        , Logger(logger
            .WithTag("TransactionId", GetId())
            .WithTag("ClusterTag", Client_->GetConnection()->GetClusterTag()))
        , Counters_(Client_->GetCounters().TransactionCounters)
        , SerializedInvoker_(CreateSerializedInvoker(
            Client_->GetConnection()->GetInvoker()))
        , HunkMemoryPool_(THunkTransactionTag())
        , OrderedRequestsSlidingWindow_(
            Client_->GetNativeConnection()->GetConfig()->MaxRequestWindowSize)
        , CellCommitSessionProvider_(CreateCellCommitSessionProvider(
            CreateRegisterTransactionActionsRequestFactory(Client_, Logger),
            MakeWeak(Transaction_),
            Logger,
            Client_->GetNativeConnection()->GetConfig()->UseUniformPrepareSignatures))
    {
        SubscribeCommitted(BIND_NO_PROPAGATE([counters = Counters_] { counters.CommittedTransactionCounter.Increment(); }));
        SubscribeAborted(BIND_NO_PROPAGATE([counters = Counters_] (const TError&) { counters.AbortedTransactionCounter.Increment(); }));
    }


    NApi::IConnectionPtr GetConnection() override
    {
        return Client_->GetConnection();
    }

    NApi::IClientPtr GetClient() const override
    {
        return Client_;
    }

    NTransactionClient::ETransactionType GetType() const override
    {
        return Transaction_->GetType();
    }

    TTransactionId GetId() const override
    {
        return Transaction_->GetId();
    }

    TTimestamp GetStartTimestamp() const override
    {
        return Transaction_->GetStartTimestamp();
    }

    EAtomicity GetAtomicity() const override
    {
        return Transaction_->GetAtomicity();
    }

    EDurability GetDurability() const override
    {
        return Transaction_->GetDurability();
    }

    TDuration GetTimeout() const override
    {
        return Transaction_->GetTimeout();
    }


    TFuture<void> Ping(const TPrerequisitePingOptions& options = {}) override
    {
        return Transaction_->Ping(options);
    }

    TFuture<TTransactionCommitResult> Commit(const TTransactionCommitOptions& options) override
    {
        Counters_.TransactionCounter.Increment();

        bool needsFlush;
        {
            auto guard = Guard(SpinLock_);

            if (State_ != ETransactionState::Active && State_ != ETransactionState::Flushed) {
                return MakeFuture<TTransactionCommitResult>(TError(
                    NTransactionClient::EErrorCode::InvalidTransactionState,
                    "Cannot commit since transaction %v is in %Qlv state",
                    GetId(),
                    State_));
            }

            needsFlush = (State_ == ETransactionState::Active);
            State_ = ETransactionState::Committing;
        }

        return BIND(&TTransaction::DoCommit, MakeStrong(this))
            .AsyncVia(SerializedInvoker_)
            .Run(options, needsFlush);
    }

    TFuture<void> Abort(const TTransactionAbortOptions& options) override
    {
        auto guard = Guard(SpinLock_);

        if (State_ == ETransactionState::Committed || State_ == ETransactionState::Detached) {
            return MakeFuture<void>(TError(
                NTransactionClient::EErrorCode::InvalidTransactionState,
                "Cannot abort since transaction %v is in %Qlv state",
                GetId(),
                State_));
        }

        return DoAbort(&guard, options);
    }

    void Detach() override
    {
        auto guard = Guard(SpinLock_);

        if (State_ != ETransactionState::Aborted) {
            State_ = ETransactionState::Detached;
            Transaction_->Detach();
        }
    }

    TFuture<TTransactionFlushResult> Flush() override
    {
        {
            auto guard = Guard(SpinLock_);

            if (State_ != ETransactionState::Active) {
                return MakeFuture<TTransactionFlushResult>(TError(
                    NTransactionClient::EErrorCode::InvalidTransactionState,
                    "Cannot flush transaction %v since it is in %Qlv state",
                    GetId(),
                    State_));
            }

            if (!AlienTransactions_.empty()) {
                return MakeFuture<TTransactionFlushResult>(TError(
                    NTransactionClient::EErrorCode::AlienTransactionsForbidden,
                    "Cannot flush transaction %v since it has %v alien transaction(s)",
                    GetId(),
                    AlienTransactions_.size()));
            }

            State_ = ETransactionState::Flushing;
        }

        YT_TLOG_DEBUG("Flushing transaction");

        return BIND(&TTransaction::DoFlush, MakeStrong(this))
            .AsyncVia(SerializedInvoker_)
            .Run();
    }

    void AddAction(TCellId cellId, const TTransactionActionData& data) override
    {
        auto guard = Guard(SpinLock_);

        if (State_ != ETransactionState::Active) {
            THROW_ERROR_EXCEPTION(
                NTransactionClient::EErrorCode::InvalidTransactionState,
                "Cannot add action since transaction %v is in %Qlv state",
                GetId(),
                State_);
        }

        DoAddAction(cellId, data);
    }


    void RegisterAlienTransaction(const NApi::ITransactionPtr& transaction) override
    {
        {
            auto guard = Guard(SpinLock_);

            if (State_ != ETransactionState::Active) {
                THROW_ERROR_EXCEPTION(
                    NTransactionClient::EErrorCode::InvalidTransactionState,
                    "Transaction %v is in %Qlv state",
                    GetId(),
                    State_);
            }

            if (GetType() != ETransactionType::Tablet) {
                THROW_ERROR_EXCEPTION(
                    NTransactionClient::EErrorCode::MalformedAlienTransaction,
                    "Transaction %v is of type %Qlv and hence does not allow alien transactions",
                    GetId(),
                    GetType());
            }

            if (GetId() != transaction->GetId()) {
                THROW_ERROR_EXCEPTION(
                    NTransactionClient::EErrorCode::MalformedAlienTransaction,
                    "Transaction id mismatch: local %v, alien %v",
                    GetId(),
                    transaction->GetId());
            }

            AlienTransactions_.push_back(transaction);
        }

        YT_TLOG_DEBUG("Alien transaction registered")
            .With("AlienConnectionId", transaction->GetConnection()->GetLoggingTags());
    }


    void SubscribeCommitted(const TCommittedHandler& callback) override
    {
        Transaction_->SubscribeCommitted(callback);
    }

    void UnsubscribeCommitted(const TCommittedHandler& callback) override
    {
        Transaction_->UnsubscribeCommitted(callback);
    }


    void SubscribeAborted(const TAbortedHandler& callback) override
    {
        Transaction_->SubscribeAborted(callback);
    }

    void UnsubscribeAborted(const TAbortedHandler& callback) override
    {
        Transaction_->UnsubscribeAborted(callback);
    }


    TFuture<ITransactionPtr> StartNativeTransaction(
        ETransactionType type,
        const TTransactionStartOptions& options) override
    {
        auto adjustedOptions = options;
        adjustedOptions.ParentId = GetId();
        return Client_->StartNativeTransaction(
            type,
            adjustedOptions);
    }

    TFuture<NApi::ITransactionPtr> StartTransaction(
        ETransactionType type,
        const TTransactionStartOptions& options) override
    {
        return StartNativeTransaction(type, options).As<NApi::ITransactionPtr>();
    }

    using TQueueTransactionMixin::AdvanceQueueConsumer;
    TFuture<void> AdvanceQueueConsumer(
        const NYPath::TRichYPath& consumerPath,
        const NYPath::TRichYPath& queuePath,
        int partitionIndex,
        std::optional<i64> oldOffset,
        i64 newOffset,
        const TAdvanceQueueConsumerOptions& options) override
    {
        return BIND(&TTransaction::DoAdvanceQueueConsumer, MakeStrong(this))
            .AsyncVia(SerializedInvoker_)
            .Run(consumerPath, queuePath, partitionIndex, oldOffset, newOffset, options);
    }

    TFuture<TPushQueueProducerResult> PushQueueProducer(
        const NYPath::TRichYPath& producerPath,
        const NYPath::TRichYPath& queuePath,
        const TQueueProducerSessionId& sessionId,
        TQueueProducerEpoch epoch,
        NTableClient::TNameTablePtr nameTable,
        TSharedRange<NTableClient::TUnversionedRow> rows,
        const TPushQueueProducerOptions& options) override
    {
        ValidateTabletTransactionId(GetId());

        return BIND(&TTransaction::DoPushQueueProducer, MakeStrong(this))
            .AsyncVia(SerializedInvoker_)
            .Run(producerPath, queuePath, sessionId, epoch, nameTable, rows, options);
    }

    TFuture<TPushQueueProducerResult> PushQueueProducer(
        const NYPath::TRichYPath& producerPath,
        const NYPath::TRichYPath& queuePath,
        const TQueueProducerSessionId& sessionId,
        TQueueProducerEpoch epoch,
        NTableClient::TNameTablePtr nameTable,
        const std::vector<TSharedRef>& serializedRows,
        const TPushQueueProducerOptions& options) override
    {
        ValidateTabletTransactionId(GetId());

        return BIND(&TTransaction::DoPushQueueProducerWithSerializedRows, MakeStrong(this))
            .AsyncVia(SerializedInvoker_)
            .Run(producerPath, queuePath, sessionId, epoch, nameTable, serializedRows, options);
    }

    void ModifyRows(
        const TYPath& path,
        TNameTablePtr nameTable,
        TSharedRange<TRowModification> modifications,
        const TModifyRowsOptions& options) override
    {
        ValidateTabletTransactionId(GetId());

        YT_TLOG_DEBUG("Buffering client row modifications")
            .With("Count", modifications.Size())
            .With("SequenceNumber", options.SequenceNumber)
            .With("SequenceNumberSourceId", options.SequenceNumberSourceId);

        auto guard = Guard(SpinLock_);

        try {
            if (State_ != ETransactionState::Active) {
                THROW_ERROR_EXCEPTION(
                    NTransactionClient::EErrorCode::InvalidTransactionState,
                    "Cannot modify rows since transaction %v is in %Qlv state",
                    GetId(),
                    State_);
            }

            EnqueueModificationRequest(
                std::make_unique<TModificationRequest>(
                    this,
                    Client_->GetNativeConnection(),
                    path,
                    std::move(nameTable),
                    &HunkMemoryPool_,
                    std::move(modifications),
                    options));
        } catch (const std::exception& ex) {
            YT_UNUSED_FUTURE(DoAbort(&guard));
            throw;
        }
    }


#define DELEGATE_METHOD(returnType, method, signature, args) \
    returnType method signature override \
    { \
        return Client_->method args; \
    }

#define DELEGATE_TRANSACTIONAL_METHOD(returnType, method, signature, args) \
    returnType method signature override \
    { \
        auto& originalOptions = options; \
        { \
            auto options = originalOptions; \
            options.TransactionId = GetId(); \
            return Client_->method args; \
        } \
    }

#define DELEGATE_TIMESTAMPED_METHOD(returnType, method, signature, args) \
    returnType method signature override \
    { \
        auto& originalOptions = options; \
        { \
            auto options = originalOptions; \
            options.Timestamp = GetReadTimestamp(); \
            return Client_->method args; \
        } \
    }

    DELEGATE_TIMESTAMPED_METHOD(TFuture<TUnversionedLookupRowsResult>, LookupRows, (
        const TYPath& path,
        TNameTablePtr nameTable,
        const TSharedRange<NTableClient::TLegacyKey>& keys,
        const TLookupRowsOptions& options),
        (path, nameTable, keys, options))
    DELEGATE_TIMESTAMPED_METHOD(TFuture<TVersionedLookupRowsResult>, VersionedLookupRows, (
        const TYPath& path,
        TNameTablePtr nameTable,
        const TSharedRange<NTableClient::TLegacyKey>& keys,
        const TVersionedLookupRowsOptions& options),
        (path, nameTable, keys, options))
    DELEGATE_TIMESTAMPED_METHOD(TFuture<std::vector<TUnversionedLookupRowsResult>>, MultiLookupRows, (
        const std::vector<TMultiLookupSubrequest>& subrequests,
        const TMultiLookupOptions& options),
        (subrequests, options))

    DELEGATE_TIMESTAMPED_METHOD(TFuture<TSelectRowsResult>, SelectRows, (
        const std::string& query,
        const TSelectRowsOptions& options),
        (query, options))

    DELEGATE_TIMESTAMPED_METHOD(TFuture<NYson::TYsonString>, ExplainQuery, (
        const std::string& query,
        const TExplainQueryOptions& options),
        (query, options))

    DELEGATE_METHOD(TFuture<TPullRowsResult>, PullRows, (
        const TYPath& path,
        const TPullRowsOptions& options),
        (path, options))

    DELEGATE_TRANSACTIONAL_METHOD(TFuture<TYsonString>, GetNode, (
        const TYPath& path,
        const TGetNodeOptions& options),
        (path, options))
    DELEGATE_TRANSACTIONAL_METHOD(TFuture<void>, SetNode, (
        const TYPath& path,
        const TYsonString& value,
        const TSetNodeOptions& options),
        (path, value, options))
    DELEGATE_TRANSACTIONAL_METHOD(TFuture<void>, MultisetAttributesNode, (
        const TYPath& path,
        const IMapNodePtr& attributes,
        const TMultisetAttributesNodeOptions& options),
        (path, attributes, options))
    DELEGATE_TRANSACTIONAL_METHOD(TFuture<void>, RemoveNode, (
        const TYPath& path,
        const TRemoveNodeOptions& options),
        (path, options))
    DELEGATE_TRANSACTIONAL_METHOD(TFuture<TYsonString>, ListNode, (
        const TYPath& path,
        const TListNodeOptions& options),
        (path, options))
    DELEGATE_TRANSACTIONAL_METHOD(TFuture<TNodeId>, CreateNode, (
        const TYPath& path,
        EObjectType type,
        const TCreateNodeOptions& options),
        (path, type, options))
    DELEGATE_TRANSACTIONAL_METHOD(TFuture<TLockNodeResult>, LockNode, (
        const TYPath& path,
        NCypressClient::ELockMode mode,
        const TLockNodeOptions& options),
        (path, mode, options))
    DELEGATE_TRANSACTIONAL_METHOD(TFuture<void>, UnlockNode, (
        const TYPath& path,
        const TUnlockNodeOptions& options),
        (path, options))
    DELEGATE_TRANSACTIONAL_METHOD(TFuture<TNodeId>, CopyNode, (
        const TYPath& srcPath,
        const TYPath& dstPath,
        const TCopyNodeOptions& options),
        (srcPath, dstPath, options))
    DELEGATE_TRANSACTIONAL_METHOD(TFuture<TNodeId>, MoveNode, (
        const TYPath& srcPath,
        const TYPath& dstPath,
        const TMoveNodeOptions& options),
        (srcPath, dstPath, options))
    DELEGATE_TRANSACTIONAL_METHOD(TFuture<TNodeId>, LinkNode, (
        const TYPath& srcPath,
        const TYPath& dstPath,
        const TLinkNodeOptions& options),
        (srcPath, dstPath, options))
    DELEGATE_TRANSACTIONAL_METHOD(TFuture<void>, ConcatenateNodes, (
        const std::vector<TRichYPath>& srcPaths,
        const TRichYPath& dstPath,
        const TConcatenateNodesOptions& options),
        (srcPaths, dstPath, options))
    DELEGATE_TRANSACTIONAL_METHOD(TFuture<void>, ExternalizeNode, (
        const TYPath& path,
        TCellTag cellTag,
        const TExternalizeNodeOptions& options),
        (path, cellTag, options))
    DELEGATE_TRANSACTIONAL_METHOD(TFuture<bool>, NodeExists, (
        const TYPath& path,
        const TNodeExistsOptions& options),
        (path, options))


    DELEGATE_METHOD(TFuture<TObjectId>, CreateObject, (
        EObjectType type,
        const TCreateObjectOptions& options),
        (type, options))


    DELEGATE_TRANSACTIONAL_METHOD(TFuture<IFileReaderPtr>, CreateFileReader, (
        const TYPath& path,
        const TFileReaderOptions& options),
        (path, options))
    DELEGATE_TRANSACTIONAL_METHOD(IFileWriterPtr, CreateFileWriter, (
        const TRichYPath& path,
        const TFileWriterOptions& options),
        (path, options))


    DELEGATE_TRANSACTIONAL_METHOD(IJournalReaderPtr, CreateJournalReader, (
        const TYPath& path,
        const TJournalReaderOptions& options),
        (path, options))
    DELEGATE_TRANSACTIONAL_METHOD(IJournalWriterPtr, CreateJournalWriter, (
        const TYPath& path,
        const TJournalWriterOptions& options),
        (path, options))

    DELEGATE_TRANSACTIONAL_METHOD(TFuture<ITableReaderPtr>, CreateTableReader, (
        const TRichYPath& path,
        const TTableReaderOptions& options),
        (path, options))

    DELEGATE_TRANSACTIONAL_METHOD(TFuture<ITableWriterPtr>, CreateTableWriter, (
        const TRichYPath& path,
        const TTableWriterOptions& options),
        (path, options))

    DELEGATE_TRANSACTIONAL_METHOD(TFuture<TDistributedWriteSessionWithCookies>, StartDistributedWriteSession, (
        const NYPath::TRichYPath& path,
        const TDistributedWriteSessionStartOptions& options),
        (path, options))

    DELEGATE_METHOD(TFuture<void>, PingDistributedWriteSession, (
        TSignedDistributedWriteSessionPtr session,
        const TDistributedWriteSessionPingOptions& options),
        (session, options))

    DELEGATE_METHOD(TFuture<void>, FinishDistributedWriteSession, (
        const TDistributedWriteSessionWithResults& sessionWithResults,
        const TDistributedWriteSessionFinishOptions& options),
        (sessionWithResults, options))

    DELEGATE_TRANSACTIONAL_METHOD(TFuture<TDistributedWriteFileSessionWithCookies>, StartDistributedWriteFileSession, (
        const NYPath::TRichYPath& path,
        const TDistributedWriteFileSessionStartOptions& options),
        (path, options))

    DELEGATE_METHOD(TFuture<void>, PingDistributedWriteFileSession, (
        const NFileClient::TSignedDistributedWriteFileSessionPtr& session,
        const TDistributedWriteFileSessionPingOptions& options),
        (session, options))

    DELEGATE_METHOD(TFuture<void>, FinishDistributedWriteFileSession, (
        const TDistributedWriteFileSessionWithResults& sessionWithResults,
        const TDistributedWriteFileSessionFinishOptions& options),
        (sessionWithResults, options))

#undef DELEGATE_METHOD
#undef DELEGATE_TRANSACTIONAL_METHOD
#undef DELEGATE_TIMESTAMPED_METHOD

private:
    const IClientPtr Client_;
    const NTransactionClient::TTransactionPtr Transaction_;

    const NLogging::TLogger Logger;

    const TTransactionCounters Counters_;

    struct TNativeTransactionBufferTag
    { };

    const TRowBufferPtr RowBuffer_ = New<TRowBuffer>(
        TNativeTransactionBufferTag(),
        TChunkedMemoryPool::DefaultStartChunkSize,
        Client_->GetHeavyRequestMemoryUsageTracker());

    const IInvokerPtr SerializedInvoker_;

    struct THunkTransactionTag
    { };
    TChunkedMemoryPool HunkMemoryPool_{THunkTransactionTag()};

    YT_DECLARE_SPIN_LOCK(TSpinLock, SpinLock_);
    ETransactionState State_ = ETransactionState::Active;
    TPromise<void> AbortPromise_;
    std::vector<NApi::ITransactionPtr> AlienTransactions_;

    class TTableCommitSession;
    using TTableCommitSessionPtr = TIntrusivePtr<TTableCommitSession>;

    struct TPrerequisites
    {
        std::vector<TTransactionId> PrerequisiteIds;
        std::vector<TChaosLeasePtr> ChaosLeases;
    };

    class TTabletCommitSession;
    using TTabletCommitSessionPtr = TIntrusivePtr<TTabletCommitSession>;

    class TModificationRequest
    {
    public:
        TModificationRequest(
            TTransaction* transaction,
            IConnectionPtr connection,
            TYPath path,
            TNameTablePtr nameTable,
            TChunkedMemoryPool* memoryPool,
            TSharedRange<TRowModification> modifications,
            const TModifyRowsOptions& options)
            : Transaction_(transaction)
            , Connection_(std::move(connection))
            , Path_(std::move(path))
            , NameTable_(std::move(nameTable))
            , HunkMemoryPool_(memoryPool)
            , Modifications_(std::move(modifications))
            , Options_(options)
            , Logger(transaction->Logger)
            , TableSession_(transaction->GetOrCreateTableSession(
                Path_,
                Options_.UpstreamReplicaId,
                Options_.ReplicationCard,
                Options_.TopmostTransaction))
        { }

        std::optional<TMultiSlidingWindowSequenceNumber> GetSequenceNumber()
        {
            if (Options_.SequenceNumber) {
                return TMultiSlidingWindowSequenceNumber{
                    .SourceId = Options_.SequenceNumberSourceId,
                    .Value = *Options_.SequenceNumber
                };
            } else {
                return {};
            }
        }

        void PrepareRows()
        {
            try {
                GuardedPrepareRows();
            } catch (const std::exception& ex) {
                THROW_ERROR_EXCEPTION("Error preparing rows for table %v",
                    TableSession_->GetInfo()->Path)
                    .With(ex);
            }
        }

        void GuardedPrepareRows()
        {
            auto transaction = Transaction_.Lock();
            if (!transaction) {
                return;
            }

            const auto& tableInfo = TableSession_->GetInfo();

            if (Options_.UpstreamReplicaId && tableInfo->IsReplicated()) {
                THROW_ERROR_EXCEPTION(
                    NTabletClient::EErrorCode::TableMustNotBeReplicated,
                    "Replicated table %v cannot act as a replication sink",
                    tableInfo->Path);
            }

            const auto& syncReplicas = TableSession_->GetSyncReplicas();

            if (!tableInfo->Replicas.empty() &&
                syncReplicas.empty() &&
                Options_.RequireSyncReplica)
            {
                THROW_ERROR_EXCEPTION(
                    NTabletClient::EErrorCode::NoSyncReplicas,
                    "Table %v has no synchronous replicas and \"require_sync_replica\" option is set",
                    tableInfo->Path);
            }

            if (!Options_.ReplicationCard) {
                for (const auto& syncReplica : syncReplicas) {
                    auto replicaOptions = Options_;
                    replicaOptions.UpstreamReplicaId = syncReplica.ReplicaInfo->ReplicaId;
                    replicaOptions.SequenceNumber.reset();
                    replicaOptions.ReplicationCard = syncReplica.ReplicationCard;
                    replicaOptions.TopmostTransaction = false;

                    if (syncReplica.Transaction) {
                        YT_TLOG_DEBUG("Submitting remote sync replication modifications")
                            .With("Count", Modifications_.Size());
                        syncReplica.Transaction->ModifyRows(
                            syncReplica.ReplicaInfo->ReplicaPath,
                            NameTable_,
                            Modifications_,
                            replicaOptions);
                    } else {
                        // YT-7571: Local sync replicas must be handled differently.
                        // We cannot add more modifications via ITransactions interface since
                        // the transaction is already committing.

                        // For chaos replicated tables this branch is used to send data to itself.

                        YT_TLOG_DEBUG("Buffering local sync replication modifications")
                            .With("Count", Modifications_.Size());
                        transaction->EnqueueModificationRequest(std::make_unique<TModificationRequest>(
                            transaction.Get(),
                            Connection_,
                            syncReplica.ReplicaInfo->ReplicaPath,
                            NameTable_,
                            HunkMemoryPool_,
                            Modifications_,
                            replicaOptions));
                    }
                }
            }

            if (Options_.TopmostTransaction && tableInfo->ReplicationCardId) {
                // For chaos tables we write to all replicas via nested invocations above.
                return;
            }

            std::optional<int> tabletIndexColumnId;
            if (!tableInfo->IsSorted()) {
                tabletIndexColumnId = NameTable_->GetIdOrRegisterName(TabletIndexColumnName);
            }

            const auto& primarySchema = tableInfo->Schemas[ETableSchemaKind::Primary];
            const auto& primaryIdMapping = GetColumnIdMapping(transaction, tableInfo, ETableSchemaKind::Primary);

            const auto& primarySchemaWithTabletIndex = tableInfo->Schemas[ETableSchemaKind::PrimaryWithTabletIndex];
            const auto& primaryWithTabletIndexIdMapping = GetColumnIdMapping(transaction, tableInfo, ETableSchemaKind::PrimaryWithTabletIndex);

            auto writeSchemaKind = Options_.WriteViaQueueProducer ? ETableSchemaKind::WriteViaQueueProducer : ETableSchemaKind::Write;
            const auto& writeSchema = tableInfo->Schemas[writeSchemaKind];
            const auto& writeIdMapping = GetColumnIdMapping(transaction, tableInfo, writeSchemaKind);

            const auto& versionedWriteSchema = tableInfo->Schemas[ETableSchemaKind::VersionedWrite];
            const auto& versionedWriteIdMapping = GetColumnIdMapping(transaction, tableInfo, ETableSchemaKind::VersionedWrite);

            const auto& deleteSchema = tableInfo->Schemas[ETableSchemaKind::Delete];
            const auto& deleteIdMapping = GetColumnIdMapping(transaction, tableInfo, ETableSchemaKind::Delete);

            const auto& modificationSchema = !tableInfo->IsPhysicallyLog() && !tableInfo->IsSorted() ? primarySchema : primarySchemaWithTabletIndex;
            const auto& modificationIdMapping = !tableInfo->IsPhysicallyLog() && !tableInfo->IsSorted() ? primaryIdMapping : primaryWithTabletIndexIdMapping;

            std::vector<int> columnIndexToLockIndex;
            GetLocksMapping(
                *writeSchema,
                transaction->GetAtomicity() == NTransactionClient::EAtomicity::Full,
                &columnIndexToLockIndex);

            for (const auto& modification : Modifications_) {
                Visit(modification,
                    [&] (const NRowModifications::TWriteRow& modification) {
                        ValidateClientDataRow(
                            modification.Row,
                            *writeSchema,
                            writeIdMapping,
                            NameTable_,
                            tabletIndexColumnId,
                            Options_.AllowMissingKeyColumns);
                    },
                    [&] (const NRowModifications::TVersionedWriteRow& modification) {
                        if (tableInfo->IsReplicated()) {
                            THROW_ERROR_EXCEPTION(
                                NTabletClient::EErrorCode::TableMustNotBeReplicated,
                                "Cannot perform versioned writes into a replicated table %v",
                                tableInfo->Path);
                        }
                        if (tableInfo->IsSorted()) {
                            ValidateClientDataRow(
                                TVersionedRow(modification.Row),
                                *versionedWriteSchema,
                                versionedWriteIdMapping,
                                NameTable_,
                                Options_.AllowMissingKeyColumns);
                        } else {
                            ValidateClientDataRow(
                                TUnversionedRow(modification.Row),
                                *versionedWriteSchema,
                                versionedWriteIdMapping,
                                NameTable_,
                                tabletIndexColumnId,
                                Options_.AllowMissingKeyColumns);
                        }
                    },
                    [&] (const NRowModifications::TDeleteRow& modification) {
                        if (!tableInfo->IsSorted()) {
                            THROW_ERROR_EXCEPTION(
                                NTabletClient::EErrorCode::TableMustBeSorted,
                                "Cannot perform deletes in a non-sorted table %v",
                                tableInfo->Path);
                        }
                        ValidateClientKey(
                            modification.Key,
                            *deleteSchema,
                            deleteIdMapping,
                            NameTable_,
                            Options_.AllowMissingKeyColumns);
                    },
                    [&] (const NRowModifications::TWriteAndLockRow& modification) {
                        if (!tableInfo->IsSorted()) {
                            THROW_ERROR_EXCEPTION(
                                NTabletClient::EErrorCode::TableMustBeSorted,
                                "Cannot perform lock in a non-sorted table %v",
                                tableInfo->Path);
                        }

                        bool hasNonKeyColumns = ValidateNonKeyColumnsAgainstLock(
                            modification.Row,
                            modification.Locks,
                            *writeSchema,
                            writeIdMapping, // NB: Should be consistent with columnIndexToLockIndex.
                            NameTable_,
                            columnIndexToLockIndex);

                        if (hasNonKeyColumns) {
                            // Lock with write.
                            ValidateClientDataRow(
                                modification.Row,
                                *writeSchema,
                                writeIdMapping,
                                NameTable_,
                                tabletIndexColumnId,
                                Options_.AllowMissingKeyColumns);
                        } else {
                            // Lock without write.
                            ValidateClientKey(
                                modification.Row,
                                *deleteSchema,
                                deleteIdMapping,
                                NameTable_);
                        }
                    });
            }

            RandomTabletInfo_ = tableInfo->GetRandomMountedTablet()
                .ValueOrThrow();

            const auto& rowBuffer = transaction->RowBuffer_;

            ModificationsData_.resize(Modifications_.size());
            for (int modificationIndex = 0; modificationIndex < std::ssize(Modifications_); ++modificationIndex) {
                const auto& modification = Modifications_[modificationIndex];
                auto& modificationData = ModificationsData_[modificationIndex];

                auto isVersionedWrite = std::holds_alternative<NRowModifications::TVersionedWriteRow>(modification);
                if (IsVersionedRow(isVersionedWrite, tableInfo)) {
                    auto capturedRow = rowBuffer->CaptureAndPermuteRow(
                        TVersionedRow(GetTypeErasedRow(modification)),
                        *primarySchema,
                        primaryIdMapping,
                        /*validateDuplicateAndRequiredValueColumns*/ true,
                        Options_.AllowMissingKeyColumns);
                    modificationData.CapturedRow = capturedRow.ToTypeErasedRow();
                } else {
                    // Ordered versioned writes also carry unversioned rows with timestamps.
                    auto capturedRow = rowBuffer->CaptureAndPermuteRow(
                        TUnversionedRow(GetTypeErasedRow(modification)),
                        *modificationSchema,
                        modificationSchema->GetKeyColumnCount(),
                        modificationIdMapping,
                        /*validateDuplicateAndRequiredValueColumns*/ isVersionedWrite ||
                            std::holds_alternative<NRowModifications::TWriteRow>(modification));
                    modificationData.CapturedRow = capturedRow.ToTypeErasedRow();
                }

                if (tableInfo->IsUsingHunkStorage()) {
                    auto rowPayloads = IsVersionedRow(isVersionedWrite, tableInfo)
                        ? ExtractHunks(TVersionedRow(modificationData.CapturedRow), modificationSchema)
                        : ExtractHunks(TUnversionedRow(modificationData.CapturedRow), modificationSchema);
                    modificationData.HunkCount = std::ssize(rowPayloads);
                    HunkPayloads_.insert(
                        HunkPayloads_.end(),
                        std::make_move_iterator(rowPayloads.begin()),
                        std::make_move_iterator(rowPayloads.end()));
                }
            }
        }

        TFuture<void> WriteHunks()
        {
            if (HunkPayloads_.empty()) {
                return OKFuture;
            }

            auto transaction = Transaction_.Lock();
            if (!transaction) {
                return OKFuture;
            }

            // NB: We need to guarantee that for each tablet session, that is created later during submit
            // and may contain rows from multiple modification requests, there is a unique assigned hunk tablet.
            // As tablet session is created later on, we simply match a single hunk tablet to each table.
            auto hunkTabletInfo = transaction->GetAssignedHunkTabletInfo(
                TableSession_->GetInfo()->TableId,
                TableSession_->GetHunkTableInfo(),
                /*createIfMissing*/ true);

            auto cellChannel = transaction->Client_->GetCellChannelOrThrow(hunkTabletInfo->CellId);
            TTabletServiceProxy proxy(cellChannel);
            // TODO(nadya02): Set the correct timeout here.
            proxy.SetDefaultTimeout(NRpc::HugeDoNotUseRpcRequestTimeout);
            auto req = proxy.WriteHunks();
            ToProto(req->mutable_tablet_id(), hunkTabletInfo->TabletId);
            req->set_mount_revision(ToProto(hunkTabletInfo->MountRevision));

            auto payloadCount = std::ssize(HunkPayloads_);
            auto payloadHolder = MakeSharedRangeHolder(transaction);
            req->Attachments().reserve(payloadCount);
            for (const auto& payload : HunkPayloads_) {
                req->Attachments().push_back(TSharedRef(payload, payloadHolder));
            }

            // Another hunk write may fail and release the commit's reference to the transaction
            // before this response arrives. The transaction owns this modification request.
            return req->Invoke().Apply(BIND([this, payloadCount, weakTransaction = MakeWeak(transaction)]
                (const TTabletServiceProxy::TErrorOrRspWriteHunksPtr& rspOrError) mutable {
                    auto transaction = weakTransaction.Lock();
                    if (!transaction) {
                        THROW_ERROR_EXCEPTION("Received WriteHunks response corresponding to already destroyed transaction");
                    }

                    if (!rspOrError.IsOK()) {
                        THROW_ERROR_EXCEPTION("Failed to write hunks")
                            .With(rspOrError);
                    }

                    const auto& rsp = rspOrError.Value();
                    YT_VERIFY(payloadCount == rsp->descriptors_size());
                    HunkDescriptors_.reserve(payloadCount);
                    for (const auto& protoDescriptor : rsp->descriptors()) {
                        auto hunkChunkId = FromProto<TChunkId>(protoDescriptor.chunk_id());
                        HunkDescriptors_.push_back(THunkDescriptor{
                            .ChunkId = hunkChunkId,
                            .ErasureCodec = FromProto<NErasure::ECodec>(protoDescriptor.erasure_codec()),
                            .BlockIndex = protoDescriptor.record_index(),
                            .BlockOffset = protoDescriptor.record_offset(),
                            .Length = protoDescriptor.length(),
                            .BlockSize = protoDescriptor.record_size(),
                        });
                    }
            }));
        }

        void SubmitRows()
        {
            try {
                GuardedSubmitRows();
            } catch (const std::exception& ex) {
                THROW_ERROR_EXCEPTION("Error submitting rows for table %v",
                    TableSession_->GetInfo()->Path)
                    .With(ex);
            }
        }

        void GuardedSubmitRows()
        {
            auto transaction = Transaction_.Lock();
            if (!transaction) {
                return;
            }

            const auto& tableInfo = TableSession_->GetInfo();
            if (Options_.TopmostTransaction && tableInfo->ReplicationCardId) {
                // For chaos tables we write to all replicas via nested invocations in GuardedPrepareRows.
                return;
            }

            std::optional<int> tabletIndexColumnId;
            if (!tableInfo->IsSorted()) {
                tabletIndexColumnId = NameTable_->GetIdOrRegisterName(TabletIndexColumnName);
            }

            const auto& primarySchema = tableInfo->Schemas[ETableSchemaKind::Primary];
            const auto& primaryIdMapping = GetColumnIdMapping(transaction, tableInfo, ETableSchemaKind::Primary);

            const auto& primarySchemaWithTabletIndex = tableInfo->Schemas[ETableSchemaKind::PrimaryWithTabletIndex];

            const auto& modificationSchema = !tableInfo->IsPhysicallyLog() && !tableInfo->IsSorted() ? primarySchema : primarySchemaWithTabletIndex;

            const auto& rowBuffer = transaction->RowBuffer_;

            auto evaluator = tableInfo->NeedKeyEvaluation
                ? Connection_->GetColumnEvaluatorCache()->Find(primarySchema)
                : nullptr;

            std::vector<int> columnIndexToLockIndex;
            GetLocksMapping(
                *primarySchema,
                transaction->GetAtomicity() == NTransactionClient::EAtomicity::Full,
                &columnIndexToLockIndex);

            int currentHunkDescriptorIndex = 0;
            for (int modificationIndex = 0; modificationIndex < std::ssize(Modifications_); ++modificationIndex) {
                const auto& modification = Modifications_[modificationIndex];
                auto& modificationData = ModificationsData_[modificationIndex];

                if (std::holds_alternative<NRowModifications::TWriteRow>(modification) ||
                    std::holds_alternative<NRowModifications::TDeleteRow>(modification) ||
                    std::holds_alternative<NRowModifications::TWriteAndLockRow>(modification))
                {
                    auto capturedRow = TMutableUnversionedRow(modificationData.CapturedRow);

                    TTabletInfoPtr tabletInfo;
                    if (tableInfo->IsSorted()) {
                        if (evaluator) {
                            evaluator->EvaluateKeys(capturedRow, rowBuffer, /*preserveColumnsIds*/ false);
                        }
                        tabletInfo = GetSortedTabletForRow(tableInfo, capturedRow, true);
                    } else {
                        tabletInfo = GetOrderedTabletForRow(
                            tableInfo,
                            RandomTabletInfo_,
                            tabletIndexColumnId,
                            TUnversionedRow(GetTypeErasedRow(modification)),
                            true);
                    }

                    auto command = GetCommand(modification);
                    auto locks = GetLocks(modification);

                    bool hasIndex = !tableInfo->Indices.empty() ||
                        (Options_.ReplicationCard && !Options_.ReplicationCard->SecondaryIndices.empty());

                    if (hasIndex) {
                        for (int index = 0; index < locks.GetSize(); ++index) {
                            THROW_ERROR_EXCEPTION_IF(locks.Get(index) == ELockType::SharedWrite,
                                "Unsupported %Qlv lock for table %v with a secondary index",
                                ELockType::SharedWrite,
                                tableInfo->Path);
                        }
                    }

                    if (tableInfo->IsPhysicallyLog() && command == EWireProtocolCommand::WriteAndLockRow) {
                        if (tableInfo->IsChaosReplica() &&
                            capturedRow.GetCount() == static_cast<ui32>(modificationSchema->GetKeyColumnCount()))
                        {
                            continue;
                        }

                        command = EWireProtocolCommand::WriteRow;
                        locks = {};
                    }

                    auto session = transaction->GetOrCreateTabletSession(
                        tabletInfo,
                        tableInfo,
                        TableSession_,
                        Options_.ReplicationStreamId);
                    if (modificationData.HunkCount != 0) {
                        PrepareHunks(
                            transaction.Get(),
                            capturedRow,
                            modificationSchema,
                            modificationData.HunkCount,
                            session,
                            &currentHunkDescriptorIndex);
                    }

                    if (command == EWireProtocolCommand::WriteRow &&
                        tableInfo->IsSorted() &&
                        !tableInfo->IsPhysicallyLog())
                    {
                        YT_VERIFY(locks.IsNone());
                        for (const auto& value : TUnversionedRow(GetTypeErasedRow(modification))) {
                            int mappedId = ApplyIdMapping(value, &primaryIdMapping);

                            auto lockIndex = columnIndexToLockIndex[mappedId];
                            if (lockIndex == -1) {
                                continue;
                            }

                            locks.Set(lockIndex, ELockType::Exclusive);
                        }

                        command = EWireProtocolCommand::WriteAndLockRow;
                    }

                    session->SubmitUnversionedRow(command, capturedRow, std::move(locks));
                } else {
                    const auto* versionedWrite = std::get_if<NRowModifications::TVersionedWriteRow>(&modification);
                    YT_VERIFY(versionedWrite);

                    TTabletInfoPtr tabletInfo;
                    if (tableInfo->IsSorted()) {
                        auto capturedRow = TMutableVersionedRow(modificationData.CapturedRow);
                        if (evaluator) {
                            evaluator->EvaluateKeys(capturedRow, rowBuffer, /*preserveColumnsIds*/ false);
                        }
                        tabletInfo = GetSortedTabletForRow(tableInfo, capturedRow, true);
                    } else {
                        tabletInfo = GetOrderedTabletForRow(
                            tableInfo,
                            RandomTabletInfo_,
                            tabletIndexColumnId,
                            TUnversionedRow(versionedWrite->Row),
                            true);
                    }

                    auto session = transaction->GetOrCreateTabletSession(
                        tabletInfo,
                        tableInfo,
                        TableSession_,
                        Options_.ReplicationStreamId);
                    if (modificationData.HunkCount != 0) {
                        if (tableInfo->IsSorted()) {
                            PrepareHunks(
                                transaction.Get(),
                                TMutableVersionedRow(modificationData.CapturedRow),
                                modificationSchema,
                                modificationData.HunkCount,
                                session,
                                &currentHunkDescriptorIndex);
                        } else {
                            PrepareHunks(
                                transaction.Get(),
                                TMutableUnversionedRow(modificationData.CapturedRow),
                                modificationSchema,
                                modificationData.HunkCount,
                                session,
                                &currentHunkDescriptorIndex);
                        }
                    }

                    session->SubmitVersionedRow(modificationData.CapturedRow);
                }
            }
            YT_VERIFY(currentHunkDescriptorIndex == std::ssize(HunkDescriptors_));
        }

    protected:
        const TWeakPtr<TTransaction> Transaction_;
        const IConnectionPtr Connection_;
        const TYPath Path_;
        const TNameTablePtr NameTable_;
        TChunkedMemoryPool* HunkMemoryPool_;
        const TSharedRange<TRowModification> Modifications_;
        const TModifyRowsOptions Options_;

        const NLogging::TLogger& Logger;
        const TTableCommitSessionPtr TableSession_;

        TTabletInfoPtr RandomTabletInfo_;

        struct TModificationData
        {
            TTypeErasedRow CapturedRow;
            int HunkCount = 0;
        };
        std::vector<TModificationData> ModificationsData_;

        std::vector<TRef> HunkPayloads_;
        std::vector<THunkDescriptor> HunkDescriptors_;

        template <class TRow>
        void PrepareHunks(
            TTransaction* transaction,
            TRow capturedRow,
            const TTableSchemaPtr& schema,
            int hunkCount,
            const ITabletCommitSessionPtr& session,
            int* currentHunkDescriptorIndex)
        {
            YT_VERIFY(hunkCount != 0);

            auto hunkTabletInfo = transaction->GetAssignedHunkTabletInfo(
                TableSession_->GetInfo()->TableId,
                TableSession_->GetHunkTableInfo(),
                /*createIfMissing*/ false);

            THunkChunksInfo hunkInfo{
                .CellId = hunkTabletInfo->CellId,
                .HunkTabletId = hunkTabletInfo->TabletId,
                .MountRevision = hunkTabletInfo->MountRevision,
            };

            int lastHunkDescriptorIndex = *currentHunkDescriptorIndex + hunkCount;
            YT_VERIFY(lastHunkDescriptorIndex <= std::ssize(HunkDescriptors_));

            std::vector<THunkDescriptor> descriptors(
                HunkDescriptors_.begin() + *currentHunkDescriptorIndex,
                HunkDescriptors_.begin() + lastHunkDescriptorIndex);

            for (const auto& descriptor : descriptors) {
                auto& ref = hunkInfo.HunkChunkRefs[descriptor.ChunkId];
                ref.ChunkId = descriptor.ChunkId;
                ++ref.HunkCount;
                ref.TotalHunkLength += descriptor.Length - sizeof(THunkPayloadHeader);
                ref.ErasureCodec = descriptor.ErasureCodec;
            }

            ReplaceHunks(
                capturedRow,
                schema,
                descriptors,
                HunkMemoryPool_);

            session->MemorizeHunkInfo(hunkInfo);
            *currentHunkDescriptorIndex = lastHunkDescriptorIndex;
        }

        static EWireProtocolCommand GetCommand(const TRowModification& modification)
        {
            return Visit(modification,
                [] (const NRowModifications::TWriteRow&) {
                    return EWireProtocolCommand::WriteRow;
                },
                [] (const NRowModifications::TDeleteRow&) {
                    return EWireProtocolCommand::DeleteRow;
                },
                [] (const NRowModifications::TVersionedWriteRow&) {
                    return EWireProtocolCommand::VersionedWriteRow;
                },
                [] (const NRowModifications::TWriteAndLockRow&) {
                    return EWireProtocolCommand::WriteAndLockRow;
                });
        }

        const TNameTableToSchemaIdMapping& GetColumnIdMapping(
            const NYT::NApi::NNative::TTransactionPtr& transaction,
            const TTableMountInfoPtr& tableInfo,
            ETableSchemaKind kind)
        {
            return transaction->GetColumnIdMapping(tableInfo, NameTable_, kind, Options_.AllowMissingKeyColumns);
        }
    };

    std::vector<std::unique_ptr<TModificationRequest>> Requests_;
    std::vector<TModificationRequest*> PendingRequests_;
    TMultiSlidingWindow<TModificationRequest*> OrderedRequestsSlidingWindow_;
    bool SecondaryIndicesProcessed_ = false;

    YT_DECLARE_SPIN_LOCK(TSpinLock, QueueProducerSessionSpinLock_);
    THashMap<std::tuple<TRichYPath, TRichYPath, TQueueProducerSessionId>, TQueueProducerSequenceNumber> QueueProducerSessionToSequenceNumber_;

    struct TSyncReplica
    {
        TTableReplicaInfoPtr ReplicaInfo;
        NApi::ITransactionPtr Transaction;
        TReplicationCardPtr ReplicationCard;
    };

    class TTableCommitSession
        : public TRefCounted
    {
    public:
        TTableCommitSession(
            TTransaction* transaction,
            const TYPath& path,
            TTableReplicaId upstreamReplicaId,
            TReplicationCardPtr replicationCard)
            : Transaction_(transaction)
            , UpstreamReplicaId_(upstreamReplicaId)
            , ReplicationCard_(std::move(replicationCard))
            , Logger(transaction->Logger().WithTag("Path", path))
        {
            const auto& tableMountCache = transaction->Client_->GetTableMountCache();
            auto tableInfoFuture = tableMountCache->GetTableInfo(path);
            auto maybeTableInfoOrError = tableInfoFuture.TryGet();
            PrepareFuture_ = maybeTableInfoOrError && maybeTableInfoOrError->IsOK()
                ? OnGotTableInfo(maybeTableInfoOrError->Value())
                : tableInfoFuture
                    .Apply(BIND(&TTableCommitSession::OnGotTableInfo, MakeStrong(this))
                        .AsyncVia(transaction->SerializedInvoker_));
        }

        const TFuture<void>& GetPrepareFuture()
        {
            return PrepareFuture_;
        }

        const TTableMountInfoPtr& GetInfo() const
        {
            YT_VERIFY(TableInfo_);
            return TableInfo_;
        }

        const TTableMountInfoPtr& GetHunkTableInfo() const
        {
            YT_VERIFY(HunkTableInfo_);
            return HunkTableInfo_;
        }

        TTableReplicaId GetUpstreamReplicaId() const
        {
            return UpstreamReplicaId_;
        }

        const std::vector<TSyncReplica>& GetSyncReplicas() const
        {
            YT_VERIFY(PrepareFuture_.IsSet());
            return SyncReplicas_;
        }

        const TReplicationCardPtr& GetReplicationCard() const
        {
            return ReplicationCard_;
        }

    private:
        const TWeakPtr<TTransaction> Transaction_;

        TFuture<void> PrepareFuture_;
        TTableMountInfoPtr TableInfo_;
        TTableMountInfoPtr HunkTableInfo_;
        TTableReplicaId UpstreamReplicaId_;
        TReplicationCardPtr ReplicationCard_;
        std::vector<TSyncReplica> SyncReplicas_;

        const NLogging::TLogger Logger;

        TFuture<void> GetReplicationCardFuture()
        {
            YT_ASSERT_THREAD_AFFINITY_ANY();

            if (!UpstreamReplicaId_ && TableInfo_->ReplicationCardId) {
                UpstreamReplicaId_ = TableInfo_->UpstreamReplicaId;
            }
            if (!TableInfo_->ReplicationCardId) {
                return OnGotReplicationCard(true);
            } else if (ReplicationCard_) {
                return OnGotReplicationCard(false);
            } else {
                auto transaction = Transaction_.Lock();
                if (!transaction) {
                    return OKFuture;
                }

                const auto& replicationCardCache = transaction->Client_->GetReplicationCardCache();
                return replicationCardCache->GetReplicationCard({
                        .CardId = TableInfo_->ReplicationCardId,
                        .FetchOptions = {
                            .IncludeCoordinators = true,
                            .IncludeHistory = true
                        }
                    }).Apply(BIND([=, this, this_ = MakeStrong(this)] (const TReplicationCardPtr& replicationCard) {
                        YT_TLOG_DEBUG("Got replication card from cache")
                            .With("Path", TableInfo_->Path)
                            .With("ReplicationCardId", TableInfo_->ReplicationCardId)
                            .With("CoordinatorCellIds", replicationCard->CoordinatorCellIds);

                        if (!TableInfo_->IsChaosReplicated()) {
                            auto replica = replicationCard->Replicas.FindPtr(TableInfo_->UpstreamReplicaId);
                            if (!replica) {
                                THROW_ERROR_EXCEPTION("Table uses upstream_replica_id that is not present in replication card")
                                    .With("upstream_replica_id", TableInfo_->UpstreamReplicaId)
                                    .With("replication_card_id", TableInfo_->ReplicationCardId)
                                    .With("table_path", TableInfo_->Path);
                            }

                            const auto& clusterName = transaction->Client_->GetNativeConnection()->GetClusterName().value();
                            if (!NChaosClient::IsReplicaLocationValid(replica, TableInfo_->PhysicalPath, clusterName)) {
                                THROW_ERROR_EXCEPTION("Table uses upstream_replica_id of other replica")
                                    .With("upstream_replica_id", TableInfo_->UpstreamReplicaId)
                                    .With("replication_card_id", TableInfo_->ReplicationCardId)
                                    .With("table_path", TableInfo_->Path)
                                    .With("table_physical_path", TableInfo_->PhysicalPath)
                                    .With("expected_path", replica->ReplicaPath)
                                    .With("table_cluster", clusterName)
                                    .With("expected_cluster", replica->ClusterName);
                            }
                        }

                        ReplicationCard_ = replicationCard;
                        return OnGotReplicationCard(true);
                    }).AsyncVia(transaction->SerializedInvoker_));
            }
        }

        TFuture<void> GetHunkStorageInfoFuture()
        {
            YT_ASSERT_THREAD_AFFINITY_ANY();

            if (!TableInfo_->IsUsingHunkStorage()) {
                return OKFuture;
            }

            auto transaction = Transaction_.Lock();
            if (!transaction) {
                return OKFuture;
            }

            auto hunkStorageId = TableInfo_->HunkStorageId;
            const auto& tableMountCache = transaction->Client_->GetTableMountCache();

            auto tableInfoFuture = tableMountCache->GetTableInfo(FromObjectId(hunkStorageId));
            auto maybeTableInfoOrError = tableInfoFuture.TryGet();
            if (maybeTableInfoOrError && maybeTableInfoOrError->IsOK()) {
                OnGotHunkTableMountInfo(maybeTableInfoOrError->Value());
                return OKFuture;
            } else {
                return tableInfoFuture
                    .Apply(BIND(
                        &TTableCommitSession::OnGotHunkTableMountInfo,
                        MakeStrong(this))
                    .AsyncVia(transaction->SerializedInvoker_));
            }
        }

        void OnGotHunkTableMountInfo(const TTableMountInfoPtr& hunkTableInfo)
        {
            YT_ASSERT_THREAD_AFFINITY_ANY();

            HunkTableInfo_ = hunkTableInfo;

            YT_TLOG_DEBUG("Got hunk table info")
                .With("Path", TableInfo_->Path)
                .With("HunkStorageId", TableInfo_->HunkStorageId);
        }

        TFuture<void> OnGotTableInfo(const TTableMountInfoPtr& tableInfo)
        {
            YT_ASSERT_THREAD_AFFINITY_ANY();

            TableInfo_ = tableInfo;

            return AllSucceeded(std::vector{GetReplicationCardFuture(), GetHunkStorageInfoFuture()});
        }

        TFuture<void> OnGotReplicationCard(bool exploreReplicas)
        {
            YT_ASSERT_THREAD_AFFINITY_ANY();

            std::vector<TFuture<void>> futures;
            CheckPermissions(&futures);
            if (exploreReplicas) {
                RegisterSyncReplicas(&futures);
            }

            return AllSucceeded(std::move(futures));
        }

        void CheckPermissions(std::vector<TFuture<void>>* futures)
        {
            YT_ASSERT_THREAD_AFFINITY_ANY();

            auto transaction = Transaction_.Lock();
            if (!transaction) {
                return;
            }

            const auto& client = transaction->Client_;
            const auto& permissionCache = client->GetNativeConnection()->GetPermissionCache();
            NSecurityClient::TPermissionKey permissionKey{
                .Path = FromObjectId(TableInfo_->TableId),
                .User = client->GetOptions().GetAuthenticatedUser(),
                .Permission = NYTree::EPermission::Write,
            };
            // NB(coteeq): It's ok to drop TPermissionValue (via `AsVoid` cast)
            // because we did not set `TPermissionKey::IsCallerRlsAware`, so we
            // are sure that `TPermissionValue::RowLevelAcl` is nullopt.
            //
            // Note also that this is not a compat. The key here requests "write"
            // permission, so it should never receive row-level acl in the response.
            auto future = permissionCache->Get(permissionKey).AsVoid();
            if (future.IsSetOK()) {
                return;
            }
            if (UpstreamReplicaId_) {
                future = future.Apply(BIND([
                    replicaCluster = client->GetNativeConnection()->GetClusterName().value(),
                    replicaPath = TableInfo_->Path
                ] (const TError& error) {
                    return error.IsOK()
                        ? error
                        : error
                            .With("replica_cluster", replicaCluster)
                            .With("replica_path", replicaPath);
                }));
            }
            futures->push_back(std::move(future));
        }

        void RegisterSyncReplicas(std::vector<TFuture<void>>* futures)
        {
            YT_ASSERT_THREAD_AFFINITY_ANY();

            auto transaction = Transaction_.Lock();
            if (!transaction) {
                return;
            }

            YT_VERIFY(
                !HasSimpleReplicas() ||
                !HasChaosReplicas());

            if (HasSimpleReplicas()) {
                const auto& syncReplicaCache = transaction->Client_->GetNativeConnection()->GetSyncReplicaCache();
                auto future = syncReplicaCache->Get(TableInfo_->Path);
                if (auto result = future.TryGet()) {
                    DoRegisterSyncReplicas(
                        futures,
                        transaction,
                        result->ValueOrThrow());
                } else {
                    futures->push_back(future
                        .Apply(BIND([=, this, this_ = MakeStrong(this)] (const TTableReplicaInfoPtrList& syncReplicas) {
                            std::vector<TFuture<void>> futures;
                            DoRegisterSyncReplicas(
                                &futures,
                                transaction,
                                syncReplicas);
                            return AllSucceeded(std::move(futures));
                        })
                        .AsyncVia(transaction->SerializedInvoker_)));
                }
            } else if (HasChaosReplicas()) {
                DoRegisterSyncReplicas(futures, transaction, /*syncReplicas*/ {});
            }
        }

        void DoRegisterSyncReplicas(
            std::vector<TFuture<void>>* futures,
            const TTransactionPtr& transaction,
            const TTableReplicaInfoPtrList& syncReplicas)
        {
            YT_ASSERT_THREAD_AFFINITY_ANY();

            auto registerReplica = [&] (const auto& replicaInfo) {
                if (replicaInfo->Mode != ETableReplicaMode::Sync) {
                    return;
                }

                YT_TLOG_DEBUG("Sync table replica registered")
                    .With("ReplicaId", replicaInfo->ReplicaId)
                    .With("ClusterName", replicaInfo->ClusterName)
                    .With("ReplicaPath", replicaInfo->ReplicaPath);

                futures->push_back(
                    transaction->GetSyncReplicaTransaction(replicaInfo)
                        .Apply(BIND([=, this, this_ = MakeStrong(this)] (const NApi::ITransactionPtr& transaction) {
                            SyncReplicas_.push_back(TSyncReplica{
                                replicaInfo,
                                transaction,
                                ReplicationCard_
                            });
                        }).AsyncVia(transaction->SerializedInvoker_)));
            };

            if (HasSimpleReplicas()) {
                THashSet<TTableReplicaId> syncReplicaIds;
                syncReplicaIds.reserve(syncReplicas.size());
                for (const auto& syncReplicaInfo : syncReplicas) {
                    syncReplicaIds.insert(syncReplicaInfo->ReplicaId);
                }

                for (const auto& replicaInfo : TableInfo_->Replicas) {
                    if (replicaInfo->Mode != ETableReplicaMode::Sync) {
                        continue;
                    }
                    if (!syncReplicaIds.contains(replicaInfo->ReplicaId)) {
                        auto error = TError(
                            NTabletClient::EErrorCode::SyncReplicaNotInSync,
                            "Cannot write to sync replica %v since it is not in-sync yet",
                            replicaInfo->ReplicaId)
                            .With("replica_cluster", replicaInfo->ClusterName)
                            .With("replica_path", replicaInfo->ReplicaPath);
                        futures->push_back(MakeFuture(std::move(error)));
                        return;
                    }
                }

                for (const auto& replicaInfo : TableInfo_->Replicas) {
                    registerReplica(replicaInfo);
                }
            } else if (HasChaosReplicas()) {
                for (const auto& [chaosReplicaId, chaosReplicaInfo] : ReplicationCard_->Replicas) {
                    if (IsReplicaReallySync(chaosReplicaInfo.Mode, chaosReplicaInfo.State, chaosReplicaInfo.History)) {
                        auto replicaInfo = New<TTableReplicaInfo>();
                        replicaInfo->ReplicaId = chaosReplicaId;
                        replicaInfo->ClusterName = chaosReplicaInfo.ClusterName;
                        replicaInfo->ReplicaPath = chaosReplicaInfo.ReplicaPath;
                        registerReplica(replicaInfo);
                    }
                }
            }
        }

        bool HasSimpleReplicas() const
        {
            return !TableInfo_->Replicas.empty();
        }

        bool HasChaosReplicas() const
        {
            return static_cast<bool>(ReplicationCard_);
        }
    };

    //! Maintains per-table commit info.
    THashMap<TYPath, TTableCommitSessionPtr> TablePathToSession_;
    std::vector<TTableCommitSessionPtr> PendingSessions_;

    //! Maintains per-tablet commit info.
    THashMap<TTabletId, ITabletCommitSessionPtr> TabletIdToSession_;

    //! Maintains per-table info on corresponding hunk tablet in case of hunk writes.
    THashMap<TTabletId, TTabletInfoPtr> TableIdToHunkTabletInfo_;

    //! Maintains per-cell commit info.
    ICellCommitSessionProviderPtr CellCommitSessionProvider_;

    //! Maps replica cluster name to sync replica transaction.
    YT_DECLARE_SPIN_LOCK(TSpinLock, ClusterNameToSyncReplicaTransactionPromiseSpinLock_);
    THashMap<std::string, TPromise<NApi::ITransactionPtr>> ClusterNameToSyncReplicaTransactionPromise_;

    //! Caches mappings from name table ids to schema ids.
    THashMap<std::tuple<TTableId, TNameTablePtr, ETableSchemaKind, bool>, TNameTableToSchemaIdMapping> IdMappingCache_;

    //! The actual options to be used during commit.
    TTransactionCommitOptions CommitOptions_;


    const TNameTableToSchemaIdMapping& GetColumnIdMapping(
        const TTableMountInfoPtr& tableInfo,
        const TNameTablePtr& nameTable,
        ETableSchemaKind kind,
        bool allowMissingKeyColumns)
    {
        auto key = std::tuple(tableInfo->TableId, nameTable, kind, allowMissingKeyColumns);
        auto it = IdMappingCache_.find(key);
        if (it == IdMappingCache_.end()) {
            auto mapping = BuildColumnIdMapping(*tableInfo->Schemas[kind], nameTable, allowMissingKeyColumns);
            it = IdMappingCache_.emplace(key, std::move(mapping)).first;
        }
        return it->second;
    }

    TFuture<NApi::ITransactionPtr> GetSyncReplicaTransaction(const TTableReplicaInfoPtr& replicaInfo)
    {
        YT_ASSERT_THREAD_AFFINITY_ANY();

        TPromise<NApi::ITransactionPtr> promise;
        {
            auto guard = Guard(ClusterNameToSyncReplicaTransactionPromiseSpinLock_);

            auto it = ClusterNameToSyncReplicaTransactionPromise_.find(replicaInfo->ClusterName);
            if (it != ClusterNameToSyncReplicaTransactionPromise_.end()) {
                return it->second.ToFuture();
            } else {
                promise = NewPromise<NApi::ITransactionPtr>();
                EmplaceOrCrash(ClusterNameToSyncReplicaTransactionPromise_, replicaInfo->ClusterName, promise);
            }
        }

        return
            [&] {
                const auto& clusterDirectory = Client_->GetNativeConnection()->GetClusterDirectory();
                if (clusterDirectory->FindConnection(replicaInfo->ClusterName)) {
                    return OKFuture;
                }

                YT_TLOG_DEBUG("Replica cluster is not known; waiting for cluster directory sync")
                    .With("ClusterName", replicaInfo->ClusterName);

                return Client_
                    ->GetNativeConnection()
                    ->GetClusterDirectorySynchronizer()
                    ->Sync();
            }()
            .Apply(BIND([=, this, this_ = MakeStrong(this)] {
                const auto& clusterDirectory = Client_->GetNativeConnection()->GetClusterDirectory();
                return clusterDirectory->GetConnectionOrThrow(replicaInfo->ClusterName);
            }) /* serialization intentionally omitted */)
            .Apply(BIND([=, this, this_ = MakeStrong(this)] (const NApi::NNative::IConnectionPtr& connection) {
                if (connection->GetClusterTag() == Client_->GetConnection()->GetClusterTag()) {
                    return MakeFuture<NApi::ITransactionPtr>(nullptr);
                }

                TTransactionStartOptions options;
                options.Id = Transaction_->GetId();
                options.StartTimestamp = Transaction_->GetStartTimestamp();

                auto client = connection->CreateClient(Client_->GetOptions());
                return client->StartTransaction(ETransactionType::Tablet, options);
            }) /* serialization intentionally omitted */)
            .Apply(BIND([=, this, this_ = MakeStrong(this)] (const NApi::ITransactionPtr& transaction) {
                promise.Set(transaction);

                if (transaction) {
                    YT_TLOG_DEBUG("Sync replica transaction started")
                        .With("ClusterName", replicaInfo->ClusterName);
                    DoRegisterSyncReplicaAlienTransaction(transaction);
                }

                return transaction;
                // NB: Serialized invoker below is needed since DoRegisterSyncReplicaAlienTransaction acquires
                // a spinlock and in the worst will deadlock with ModifyRows.
            }).AsyncVia(SerializedInvoker_));
    }


    void DoEnqueueModificationRequest(TModificationRequest* request)
    {
        PendingRequests_.push_back(request);
    }

    void EnqueueModificationRequest(std::unique_ptr<TModificationRequest> request)
    {
        YT_ASSERT_THREAD_AFFINITY_ANY();

        if (auto sequenceNumber = request->GetSequenceNumber()) {
            if (sequenceNumber->Value < 0) {
                THROW_ERROR_EXCEPTION(
                    NRpc::EErrorCode::ProtocolError,
                    "Packet sequence number is negative")
                    .With("sequence_number", sequenceNumber->Value)
                    .With("sequence_number_source_id", sequenceNumber->SourceId);
            }
            // This may call DoEnqueueModificationRequest right away.
            OrderedRequestsSlidingWindow_.AddPacket(
                *sequenceNumber,
                request.get(),
                [&] (TModificationRequest* request) {
                    DoEnqueueModificationRequest(request);
                });
        } else {
            DoEnqueueModificationRequest(request.get());
        }
        Requests_.push_back(std::move(request));
    }


    TTableCommitSessionPtr GetOrCreateTableSession(
        const TYPath& path,
        TTableReplicaId upstreamReplicaId,
        const TReplicationCardPtr& replicationCard,
        bool topmostTransaction)
    {
        YT_ASSERT_THREAD_AFFINITY_ANY();

        auto it = TablePathToSession_.find(path);
        if (it == TablePathToSession_.end()) {
            auto session = New<TTableCommitSession>(this, path, upstreamReplicaId, replicationCard);
            PendingSessions_.push_back(session);
            it = TablePathToSession_.emplace(path, session).first;
        } else {
            const auto& session = it->second;

            // For topmost transaction user-provided upstream replica id could be zero. However if we write to sync chaos replica
            // session->UpstreamReplicaId will be resolved as soon as replication card is fetched. Since there could be several
            // modification requests to the same table we don't validate upstream replica id matching in this case.

            // For a nested transaction (typically sync replicas write) this upstream replica mismatch is more likely a bug.

            if ((!topmostTransaction || upstreamReplicaId) && session->GetUpstreamReplicaId() != upstreamReplicaId) {
                THROW_ERROR_EXCEPTION(
                    NTabletClient::EErrorCode::UpstreamReplicaMismatch,
                    "Mismatched upstream replica is specified for modifications to table %v: %v != %v",
                    path,
                    upstreamReplicaId,
                    session->GetUpstreamReplicaId());
            }
        }

        return it->second;
    }

    std::vector<TFuture<void>> GetTableSessionsPrepareFutures(const std::vector<TTableCommitSessionPtr>& tableSessions)
    {
        std::vector<TFuture<void>> prepareFutures;
        prepareFutures.reserve(tableSessions.size());
        for (const auto& tableSession : tableSessions) {
            prepareFutures.push_back(tableSession->GetPrepareFuture());
        }

        return prepareFutures;
    }

    ITabletCommitSessionPtr GetOrCreateTabletSession(
        const TTabletInfoPtr& tabletInfo,
        const TTableMountInfoPtr& tableInfo,
        const TTableCommitSessionPtr& tableSession,
        TReplicationStreamId replicationStreamId)
    {
        auto tabletId = tabletInfo->TabletId;
        auto it = TabletIdToSession_.find(tabletId);
        if (it == TabletIdToSession_.end()) {
            TTabletCommitOptions options{
                .UpstreamReplicaId = tableSession->GetUpstreamReplicaId(),
                .ReplicationStreamId = replicationStreamId,
                .ReplicationCard = tableSession->GetReplicationCard(),
                .PrerequisiteTransactionIds = CommitOptions_.PrerequisiteTransactionIds,
            };
            it = TabletIdToSession_.emplace(
                tabletId,
                CreateTabletCommitSession(
                    Client_,
                    options,
                    MakeWeak(Transaction_),
                    CellCommitSessionProvider_,
                    tabletInfo,
                    tableInfo,
                    Logger)).first;
        } else if (it->second->GetReplicationStreamId() != replicationStreamId) {
            THROW_ERROR_EXCEPTION(
                "Cannot have two different replication streams in transaction %v",
                Transaction_->GetId())
                .With("tablet_id", tabletId)
                .With("existing_replication_stream_id", it->second->GetReplicationStreamId())
                .With("replication_stream_id", replicationStreamId);
        }
        return it->second;
    }

    TTabletInfoPtr GetAssignedHunkTabletInfo(
        TTableId tableId,
        const TTableMountInfoPtr& hunkTableInfo,
        bool createIfMissing)
    {
        auto it = TableIdToHunkTabletInfo_.find(tableId);
        if (it == TableIdToHunkTabletInfo_.end()) {
            YT_VERIFY(createIfMissing);

            auto hunkTabletInfo = hunkTableInfo->GetRandomMountedTablet()
                .ValueOrThrow();
            it = EmplaceOrCrash(
                TableIdToHunkTabletInfo_,
                tableId,
                hunkTabletInfo);
        }
        return it->second;
    }

    TFuture<void> DoAbort(TGuard<TSpinLock>* guard, const TTransactionAbortOptions& options = {})
    {
        YT_ASSERT_THREAD_AFFINITY_ANY();
        YT_ASSERT_SPINLOCK_AFFINITY(SpinLock_);

        if (State_ == ETransactionState::Aborted) {
            return AbortPromise_.ToFuture();
        }

        State_ = ETransactionState::Aborted;
        AbortPromise_ = NewPromise<void>();
        auto abortFuture = AbortPromise_.ToFuture();

        guard->Release();

        for (const auto& transaction : GetAlienTransactions()) {
            YT_UNUSED_FUTURE(transaction->Abort());
        }

        AbortPromise_.SetFrom(Transaction_->Abort(options));
        return abortFuture;
    }

    void DoAdvanceQueueConsumer(
        const NYPath::TRichYPath& consumerPath,
        const NYPath::TRichYPath& queuePath,
        int partitionIndex,
        std::optional<i64> oldOffset,
        i64 newOffset,
        const TAdvanceQueueConsumerOptions& /*options*/)
    {
        const auto& tableMountCache = Client_->GetNativeConnection()->GetTableMountCache();
        auto tableInfo = WaitFor(tableMountCache->GetTableInfo(consumerPath.GetPath()))
            .ValueOrThrow();

        CheckReadPermission(consumerPath.GetPath(), tableInfo, Client_->GetOptions(), Client_->GetNativeConnection());

        auto registrationCheckResult = Client_->GetNativeConnection()->GetQueueConsumerRegistrationManagerOrThrow()->GetRegistrationOrThrow(queuePath, consumerPath);

        auto queueClient = GetClient();
        if (auto queueCluster = registrationCheckResult.ResolvedQueue.GetCluster()) {
            auto queueConnection = FindRemoteConnection(Client_->GetNativeConnection(), *queueCluster);
            if (!queueConnection) {
                THROW_ERROR_EXCEPTION(
                    "Queue cluster %Qv was not found for path %v",
                    *queueCluster,
                    queuePath);
            }

            auto queueClientOptions = NNative::TClientOptions::FromUser(Client_->GetOptions().GetAuthenticatedUser());
            queueClient = queueConnection->CreateNativeClient(queueClientOptions);
        }

        auto subConsumerClient = CreateSubConsumerClient(
            GetClient(),
            queueClient,
            consumerPath,
            registrationCheckResult.ResolvedQueue);
        subConsumerClient->Advance(this, partitionIndex, oldOffset, newOffset);
    }

    TPushQueueProducerResult DoPushQueueProducerWithSerializedRows(
        const NYPath::TRichYPath& producerPath,
        const NYPath::TRichYPath& queuePath,
        const TQueueProducerSessionId& sessionId,
        TQueueProducerEpoch epoch,
        NTableClient::TNameTablePtr nameTable,
        const std::vector<TSharedRef>& serializedRows,
        const TPushQueueProducerOptions& options)
    {
        auto rowBuffer = New<TRowBuffer>(
            TNativeTransactionBufferTag(),
            TChunkedMemoryPool::DefaultStartChunkSize,
            Client_->GetHeavyRequestMemoryUsageTracker());

        auto data = MergeRefsToRef<TNativeTransactionBufferTag>(serializedRows);
        auto reader = CreateWireProtocolReader(data, std::move(rowBuffer));
        auto rows = reader->ReadUnversionedRowset(/*captureValues*/ true);
        return DoPushQueueProducer(
            producerPath,
            queuePath,
            sessionId,
            epoch,
            nameTable,
            rows,
            options);
    }

    TPushQueueProducerResult DoPushQueueProducer(
        const NYPath::TRichYPath& producerPath,
        const NYPath::TRichYPath& queuePath,
        const TQueueProducerSessionId& sessionId,
        TQueueProducerEpoch epoch,
        NTableClient::TNameTablePtr nameTable,
        TSharedRange<NTableClient::TUnversionedRow> rows,
        const TPushQueueProducerOptions& options)
    {
        const auto& tableMountCache = Client_->GetNativeConnection()->GetTableMountCache();
        auto producerTableInfoFuture = tableMountCache->GetTableInfo(producerPath.GetPath());
        auto queueTableInfoFuture = tableMountCache->GetTableInfo(queuePath.GetPath());

        auto producerTableInfo = WaitFor(producerTableInfoFuture).ValueOrThrow();
        // TODO(nadya73): use special producer permission.
        CheckWritePermission(producerPath.GetPath(), producerTableInfo, Client_->GetOptions(), Client_->GetNativeConnection());

        auto queueTableInfo = WaitFor(queueTableInfoFuture).ValueOrThrow();
        CheckWritePermission(queuePath.GetPath(), queueTableInfo, Client_->GetOptions(), Client_->GetNativeConnection());

        // TODO(nadya73): check queue producer registration.

        // Cluster for queue and producer should be the same.
        auto cluster = WaitFor(Client_->GetClusterName())
            .ValueOrThrow();
        if (!cluster) {
            THROW_ERROR_EXCEPTION("Cannot serve request, there is a server-side misconfiguration, "
                "cluster connection was not properly configured with a cluster name");
        }

        // TODO(nadya73): resolve RT/CRT paths by replicas.

        auto producerNameTable = NQueueClient::NRecords::TQueueProducerSessionDescriptor::Get()->GetNameTable();
        NQueueClient::NRecords::TQueueProducerSessionKey sessionKey{
            .QueueCluster = *cluster,
            .QueuePath = queuePath.GetPath(),
            .SessionId = sessionId,
        };

        auto keys = FromRecordKeys(TRange(std::array{sessionKey}));

        auto sessionRowset = WaitFor(LookupRows(
            producerPath.GetPath(),
            producerNameTable,
            keys,
            TLookupRowsOptions{}))
            .ValueOrThrow()
            .Rowset;

        auto sessions = ToRecords<NRecords::TQueueProducerSession>(sessionRowset);
        THROW_ERROR_EXCEPTION_IF(sessions.empty(), "Unknown queue producer session %Qv", sessionId);

        YT_VERIFY(sessions.size() == 1);
        const auto& session = sessions[0];

        THROW_ERROR_EXCEPTION_IF(
            session.Epoch > epoch,
            NQueueClient::EErrorCode::ZombieEpoch,
            "Received session epoch %v is less than the actual %v epoch, probably it is a zombie",
            epoch,
            session.Epoch);

        THROW_ERROR_EXCEPTION_IF(
            session.Epoch < epoch,
            NQueueClient::EErrorCode::InvalidEpoch,
            "Received epoch %v is greater than the actual %v epoch",
            epoch,
            session.Epoch);

        auto lastProducerSequenceNumber = TQueueProducerSequenceNumber(session.SequenceNumber);

        // If we push in the same transaction using the same session several times,
        // we should save last sequence number in the transaction state for the correct checking of sequence numbers.
        auto guard = Guard(QueueProducerSessionSpinLock_);
        auto actualLastProducerSequenceNumberIt = QueueProducerSessionToSequenceNumber_.find(std::tuple(producerPath, queuePath, sessionId));
        if (actualLastProducerSequenceNumberIt != QueueProducerSessionToSequenceNumber_.end()) {
            lastProducerSequenceNumber = actualLastProducerSequenceNumberIt->second;
        }

        auto validateResult = ValidatePushQueueProducerRows(
            nameTable, rows, lastProducerSequenceNumber, options.SequenceNumber);

        YT_TLOG_DEBUG("Rows were validated")
            .With("SkipRowCount", validateResult.SkipRowCount)
            .With("LastSequenceNumber", validateResult.LastSequenceNumber);

        if (validateResult.SkipRowCount >= std::ssize(rows)) {
            YT_TLOG_DEBUG("After validation all rows should be skipped, do nothing")
                .With("RowCount", std::ssize(rows))
                .With("SkipRowCount", validateResult.SkipRowCount);
            return TPushQueueProducerResult{
                .LastSequenceNumber = lastProducerSequenceNumber,
                .SkippedRowCount = validateResult.SkipRowCount,
            };
        }

        auto filteredRows = rows.Slice(validateResult.SkipRowCount, rows.Size());
        WriteRows(
            queuePath.GetPath(),
            nameTable,
            filteredRows,
            TModifyRowsOptions{
                .RequireSyncReplica = options.RequireSyncReplica,
                .WriteViaQueueProducer = true,
            });

        QueueProducerSessionToSequenceNumber_[std::tuple(producerPath, queuePath, sessionId)] = validateResult.LastSequenceNumber;

        NQueueClient::NRecords::TQueueProducerSessionPartial updatedSession{
            .Key = sessionKey,
            .SequenceNumber = validateResult.LastSequenceNumber,
            .Epoch = epoch,
        };
        if (options.UserMeta) {
            updatedSession.UserMeta = ConvertToYsonString(options.UserMeta);
        }

        auto updatedSessionRows = FromRecords(TRange(std::array{updatedSession}));
        WriteRows(producerPath.GetPath(), producerNameTable, updatedSessionRows);

        return TPushQueueProducerResult{
            .LastSequenceNumber = validateResult.LastSequenceNumber,
            .SkippedRowCount = validateResult.SkipRowCount,
        };
    }

    TFuture<void> PrepareRequests()
    {
        if (auto optionalMissingNumber = OrderedRequestsSlidingWindow_.TryGetMissingSequenceNumber()) {
            auto missingNumber = *optionalMissingNumber;
            return MakeFuture(TError(
                NRpc::EErrorCode::ProtocolError,
                "Cannot prepare transaction %v since sequence number %v from source %v is missing",
                GetId(),
                missingNumber.Value,
                missingNumber.SourceId));
        }

        return DoPrepareRequests();
    }

    void PrepareRequestsForTablesWithIndices()
    {
        SecondaryIndicesProcessed_ = true;

        const auto& connection = Client_->GetNativeConnection();
        THashMap<TTableId, std::vector<TUnversionedSubmittedRow>> mergedRowsByTable;
        THashMap<TTableId, TTableMountInfoPtr> mountInfosByTable;
        std::vector<TSharedRange<TUnversionedSubmittedRow>> holders;

        struct TChaosIndexModifierData
        {
            TReplicationCardPtr ReplicationCard;
            TTableMountInfoPtr MountInfo;
            std::vector<TUnversionedSubmittedRow> MergedRows;
            std::vector<TIndexInfo> IndexInfos;
            std::vector<TYPath> IndexSyncReplicaPaths;
        };

        THashMap<TReplicationCardId, TChaosIndexModifierData> chaosIndexModifierDataByCardId;
        THashSet<TReplicationCardId> indexlessCards;

        for (const auto& [tabletId, tabletSession] : TabletIdToSession_) {
            auto tableMountInfo = tabletSession->GetTableMountInfo();
            if (auto cardId = tableMountInfo->ReplicationCardId) {
                if (indexlessCards.contains(cardId)) {
                    continue;
                }
                TReplicationCardPtr replicationCard;
                if (auto it = chaosIndexModifierDataByCardId.find(cardId); it != chaosIndexModifierDataByCardId.end()) {
                    replicationCard = it->second.ReplicationCard;
                } else {
                    replicationCard = WaitFor(Client_
                        ->GetReplicationCardCache()
                        ->GetReplicationCard({.CardId = cardId}))
                        .ValueOrThrow();
                }
                if (replicationCard->SecondaryIndices.empty()) {
                    indexlessCards.insert(cardId);
                    continue;
                }

                auto [it, inserted] = chaosIndexModifierDataByCardId.insert({cardId, {}});
                if (inserted) {
                    // TODO(sabdenovch): Relax this condition if lookup will not be needed.
                    if (!tableMountInfo->IsPhysicallyLog()) {
                        it->second.MountInfo = tableMountInfo;
                    }
                    it->second.ReplicationCard = std::move(replicationCard);
                    if (!it->second.MountInfo) {
                        continue;
                    }
                } else if (!it->second.MountInfo && !tableMountInfo->IsPhysicallyLog()) {
                    it->second.MountInfo = tableMountInfo;
                } else if (!it->second.MountInfo || it->second.MountInfo->TableId != tableMountInfo->TableId) {
                    continue;
                }

                auto sessionMergedRows = tabletSession->PrepareRequests();

                it->second.MergedRows.insert(
                    it->second.MergedRows.end(),
                    sessionMergedRows.begin(),
                    sessionMergedRows.end());
                holders.push_back(std::move(sessionMergedRows));
            } else {
                if (tableMountInfo->Indices.empty()) {
                    continue;
                }

                auto tableId = tableMountInfo->TableId;
                auto sessionMergedRows = tabletSession->PrepareRequests();
                auto& tableMergedRows = mergedRowsByTable[tableId];
                mountInfosByTable.insert({tableId, std::move(tableMountInfo)});

                tableMergedRows.insert(tableMergedRows.end(), sessionMergedRows.begin(), sessionMergedRows.end());
                holders.push_back(std::move(sessionMergedRows));
            }
        }

        for (const auto& [cardId, chaosIndexModifierData] : chaosIndexModifierDataByCardId) {
            if (!chaosIndexModifierData.MountInfo) {
                THROW_ERROR_EXCEPTION(NTabletClient::EErrorCode::NoInSyncReplicas,
                    "No in-sync data replicas found for replication card %v with secondary indices",
                    cardId);
            }
        }

        for (auto& [_, chaosIndexModifierData] : chaosIndexModifierDataByCardId) {
            std::vector<TIndexInfo> indexInfos;
            std::vector<TYPath> indexSyncReplicaPaths;
            for (const auto& [indexReplicationCardId, indexInfo] :
                chaosIndexModifierData.ReplicationCard->SecondaryIndices)
            {
                auto indexReplicationCard = WaitFor(Client_
                    ->GetReplicationCardCache()
                    ->GetReplicationCard({
                        .CardId = indexReplicationCardId,
                        .FetchOptions = MinimalFetchOptions,
                    }))
                    .ValueOrThrow();

                TYPath indexSyncReplicaPath;
                for (const auto& [_, replica] : indexReplicationCard->Replicas) {
                    // Can filter by client's native cluster due to replication collocation of table and index.
                    // Otherwise, modifier would have to allow for the clusters other than the native one.
                    if (replica.ClusterName == Client_->GetNativeConnection()->GetClusterName() &&
                        replica.ContentType == NTabletClient::ETableReplicaContentType::Data &&
                        IsReplicaReallySync(replica.Mode, replica.State, replica.History))
                    {
                        indexSyncReplicaPath = replica.ReplicaPath;
                        break;
                    }
                }

                if (indexSyncReplicaPath.empty()) {
                    THROW_ERROR_EXCEPTION(NTabletClient::EErrorCode::NoInSyncReplicas,
                        "No in-sync replicas for index replication card %v",
                        indexReplicationCardId);
                }

                indexSyncReplicaPaths.push_back(std::move(indexSyncReplicaPath));

                indexInfos.push_back(indexInfo);
            }

            chaosIndexModifierData.IndexInfos = std::move(indexInfos);
            chaosIndexModifierData.IndexSyncReplicaPaths = std::move(indexSyncReplicaPaths);
        }

        if (mergedRowsByTable.empty() && chaosIndexModifierDataByCardId.empty()) {
            return;
        }

        std::vector<ISecondaryIndexModifierPtr> indexModifiers;
        std::vector<TFuture<void>> lookupRowsFutures;

        for (auto& [tableId, mergedRows] : mergedRowsByTable) {
            const auto& mountInfo = GetOrCrash(mountInfosByTable, tableId);

            std::vector<TFuture<TTableMountInfoPtr>> indexTableInfoFutures;
            indexTableInfoFutures.reserve(mountInfo->Indices.size());
            for (const auto& indexInfo : mountInfo->Indices) {
                YT_ASSERT(IsTableType(TypeFromId(indexInfo.IndexObjectId)));

                indexTableInfoFutures.push_back(Client_
                    ->GetNativeConnection()
                    ->GetTableMountCache()
                    ->GetTableInfo(FromObjectId(indexInfo.IndexObjectId)));
            }

            auto indexTableInfos = WaitFor(AllSucceeded(indexTableInfoFutures).AsUnique())
                .ValueOrThrow();

            auto indexModifier = CreateSecondaryIndexModifier(
                this,
                mountInfo,
                mountInfo->Indices,
                std::move(indexTableInfos),
                mergedRows,
                connection->GetColumnEvaluatorCache(),
                Logger);

            lookupRowsFutures.push_back(indexModifier->LookupRows());
            indexModifiers.push_back(std::move(indexModifier));
        }

        for (const auto& [_, chaosIndexModifierData] : chaosIndexModifierDataByCardId) {
            std::vector<TFuture<TTableMountInfoPtr>> indexMountInfoFutures;
            indexMountInfoFutures.reserve(chaosIndexModifierData.IndexSyncReplicaPaths.size());
            for (const auto& indexSyncReplicaPath : chaosIndexModifierData.IndexSyncReplicaPaths) {
                indexMountInfoFutures.push_back(Client_
                    ->GetNativeConnection()
                    ->GetTableMountCache()
                    ->GetTableInfo(indexSyncReplicaPath));
            }

            auto indexMountInfos = WaitFor(AllSucceeded(indexMountInfoFutures))
                .ValueOrThrow();

            auto indexModifier = CreateSecondaryIndexModifier(
                this,
                chaosIndexModifierData.MountInfo,
                chaosIndexModifierData.IndexInfos,
                std::move(indexMountInfos),
                chaosIndexModifierData.MergedRows,
                connection->GetColumnEvaluatorCache(),
                Logger);

            lookupRowsFutures.push_back(indexModifier->LookupRows());
            indexModifiers.push_back(std::move(indexModifier));
        }

        WaitFor(AllSucceeded(std::move(lookupRowsFutures)))
            .ThrowOnError();

        std::vector<TFuture<void>> modificationsEnqueuedFutures;

        for (const auto& modifier : indexModifiers) {
            TModifyRowsOptions modifyRowsOptions{
                .RequireSyncReplica = false,
                .AllowMissingKeyColumns = true,
            };

            modificationsEnqueuedFutures.push_back(
                modifier->OnIndexModifications([&, modifyRowsOptions = std::move(modifyRowsOptions)] (
                    TYPath path,
                    TNameTablePtr nameTable,
                    TSharedRange<TRowModification> modifications)
                {
                    EnqueueModificationRequest(std::make_unique<TModificationRequest>(
                        this,
                        connection,
                        std::move(path),
                        std::move(nameTable),
                        &HunkMemoryPool_,
                        std::move(modifications),
                        modifyRowsOptions));
                }));
        }

        WaitForFast(AllSucceeded(std::move(modificationsEnqueuedFutures)))
            .ThrowOnError();
    }

    TFuture<void> DoPrepareRequests()
    {
        // Tables with local sync replicas pose a problem since modifications in such tables
        // induce more modifications that need to be taken care of.
        // Here we iterate over requests and sessions until no more new items are added.
        auto pending = !PendingRequests_.empty() || !PendingSessions_.empty();
        if (pending || !SecondaryIndicesProcessed_) {
            if (!pending) {
                PrepareRequestsForTablesWithIndices();
                return DoPrepareRequests();
            }

            decltype(PendingRequests_) pendingRequests;
            std::swap(PendingRequests_, pendingRequests);

            decltype(PendingSessions_) pendingSessions;
            std::swap(PendingSessions_, pendingSessions);

            return AllSucceeded(GetTableSessionsPrepareFutures(pendingSessions))
                .Apply(BIND([=, this, pendingRequests = std::move(pendingRequests)] {
                    std::vector<TFuture<void>> writeHunksFutures;

                    for (auto* request : pendingRequests) {
                        request->PrepareRows();
                    }

                    writeHunksFutures.reserve(pendingRequests.size());
                    for (auto* request : pendingRequests) {
                        writeHunksFutures.push_back(request->WriteHunks());
                    }

                    return AllSucceeded(std::move(writeHunksFutures))
                        .Apply(BIND([=, this, pendingRequests = std::move(pendingRequests)] {
                            for (auto* request : pendingRequests) {
                                request->SubmitRows();
                            }

                            return DoPrepareRequests();
                    }).AsyncVia(SerializedInvoker_));
                }).AsyncVia(SerializedInvoker_));
        } else {
            for (const auto& [tabletId, tabletSession] : TabletIdToSession_) {
                tabletSession->PrepareRequests();
            }

            return OKFuture;
        }
    }

    TFuture<void> SendRequests()
    {
        std::vector<TFuture<void>> futures = {
            DoCommitTabletSessions(),
            CellCommitSessionProvider_->InvokeAll(),
        };
        return AllSucceeded(std::move(futures));
    }

    TFuture<void> DoCommitTabletSessions()
    {
        if (TabletIdToSession_.empty()) {
            return OKFuture;
        }

        std::vector<ITabletCommitSessionPtr> sessions;
        sessions.reserve(TabletIdToSession_.size());
        for (const auto& [tabletId, session] : TabletIdToSession_) {
            sessions.push_back(session);
        }

        auto dynamicConfig = Client_->GetNativeConnection()->GetConfig();
        return CommitTabletSessions(
            std::move(sessions),
            dynamicConfig->TabletWriteBackoff,
            Logger,
            Counters_);
    }

    std::vector<TTransactionId> GetPrerequisiteIds(const TTransactionCommitOptions& options) const
    {
        // NB: Include prerequisite ids which have been set during start_transaction call.
        std::vector<TTransactionId> prerequisiteIds;
        prerequisiteIds.reserve(
            Transaction_->GetPrerequisiteTransactionIds().size() +
            options.PrerequisiteTransactionIds.size());
        prerequisiteIds.insert(prerequisiteIds.end(),
            Transaction_->GetPrerequisiteTransactionIds().begin(),
            Transaction_->GetPrerequisiteTransactionIds().end());
        prerequisiteIds.insert(prerequisiteIds.end(),
            options.PrerequisiteTransactionIds.begin(),
            options.PrerequisiteTransactionIds.end());
        SortUnique(prerequisiteIds);

        return prerequisiteIds;
    }

    bool IsChaosTableCommitSession(
        const TTableCommitSessionPtr& session,
        const TTransactionCommitOptions& options) const
    {
        return session->GetInfo()->ReplicationCardId &&
            session->GetReplicationCard()->Era > InitialReplicationEra &&
            !options.CoordinatorCellId;
    }

    TFuture<TPrerequisites> FetchPrerequisites(
        const TTransactionCommitOptions& options,
        bool enableChaosLeaseTransactionParticipants)
    {
        TPrerequisites prerequisites{
            .PrerequisiteIds = GetPrerequisiteIds(options),
        };

        if (!enableChaosLeaseTransactionParticipants || prerequisites.PrerequisiteIds.empty()) {
            return MakeFuture(std::move(prerequisites));
        }

        std::optional<TYPath> chaosTablePath;
        for (const auto& [path, session] : TablePathToSession_) {
            if (IsChaosTableCommitSession(session, options)) {
                chaosTablePath = path;
                break;
            }
        }

        if (!chaosTablePath) {
            return MakeFuture(std::move(prerequisites));
        }

        std::vector<TFuture<TChaosLeasePtr>> futures;
        futures.reserve(prerequisites.PrerequisiteIds.size());
        for (auto prerequisiteId : prerequisites.PrerequisiteIds) {
            try {
                ValidateChaosLeaseType(prerequisiteId, *chaosTablePath);
            } catch (const std::exception& ex) {
                return MakeFuture<TPrerequisites>(TError(ex));
            }
            futures.push_back(Client_->GetChaosLease(prerequisiteId));
        }
        return AllSucceeded(std::move(futures))
            .AsUnique()
            .Apply(BIND([prerequisites = std::move(prerequisites)] (std::vector<TChaosLeasePtr>&& chaosLeases) mutable {
                prerequisites.ChaosLeases = std::move(chaosLeases);
                return std::move(prerequisites);
            }));
    }

    void BuildAdjustedCommitOptions(
        const TTransactionCommitOptions& options,
        TPrerequisites prerequisites,
        bool enableChaosLeaseTransactionParticipants)
    {
        CommitOptions_ = options;

        THashSet<NObjectClient::TCellId> selectedCellIds;
        THashSet<NChaosClient::TReplicationCardId> requestedReplicationCardIds;
        bool affectsChaosTables = false;

        for (const auto& [path, session] : TablePathToSession_) {
            if (session->GetInfo()->SerializationType == ETabletTransactionSerializationType::PerRow ||
                session->GetInfo()->IsReplicated())
            {
                CommitOptions_.Force2PC = true;
            }

            const auto& replicationCard = session->GetReplicationCard();
            auto replicationCardId = session->GetInfo()->ReplicationCardId;
            if (IsChaosTableCommitSession(session, options)) {
                affectsChaosTables = true;
                if (!requestedReplicationCardIds.insert(replicationCardId).second) {
                    YT_TLOG_DEBUG("Coordinator for replication card already selected, skipping")
                        .With("Path", path)
                        .With("ReplicationCardId", replicationCardId)
                        .With("Era", replicationCard->Era);

                    continue;
                }

                const auto& coordinatorCellIds = replicationCard->CoordinatorCellIds;

                YT_TLOG_DEBUG("Considering replication card")
                    .With("Path", path)
                    .With("ReplicationCardId", replicationCardId)
                    .With("Era", replicationCard->Era)
                    .With("CoordinatorCellIds", coordinatorCellIds);

                if (coordinatorCellIds.empty()) {
                    THROW_ERROR_EXCEPTION(NTransactionClient::EErrorCode::ChaosCoordinatorsAreNotAvailable,
                        "Coordinators are not available")
                        .With("replication_card_id", replicationCardId);
                }

                if (options.CoordinatorCommitMode == ETransactionCoordinatorCommitMode::Lazy) {
                    THROW_ERROR_EXCEPTION("Coordinator commit mode %Qlv is incompatible with chaos tables",
                        options.CoordinatorCommitMode);
                }

                NObjectClient::TCellId coordinatorCellId;
                // The actual problem is NP-hard, so use a simple heuristic (however greedy approach could do better here):
                // if we've already seen given cell id, use it. Otherwise select a random one.
                for (auto coordinatorCellIdCandidate : coordinatorCellIds) {
                    if (selectedCellIds.contains(coordinatorCellIdCandidate)) {
                        coordinatorCellId = coordinatorCellIdCandidate;
                        break;
                    }
                }

                bool isNewCoordinator = !coordinatorCellId;
                if (isNewCoordinator) {
                    const auto& downedCellTracker = Client_->GetNativeConnection()->GetDownedCellTracker();
                    coordinatorCellId = downedCellTracker->ChooseOne(coordinatorCellIds);
                    selectedCellIds.insert(coordinatorCellId);
                    Transaction_->RegisterParticipant(coordinatorCellId);
                }

                NChaosClient::NProto::TReqReplicatedCommit request;
                ToProto(request.mutable_chaos_object_id(), replicationCardId);
                request.set_chaos_object_era(session->GetReplicationCard()->Era);
                if (!enableChaosLeaseTransactionParticipants &&
                    isNewCoordinator &&
                    !prerequisites.PrerequisiteIds.empty())
                {
                    request.mutable_prerequisite_ids()->Reserve(prerequisites.PrerequisiteIds.size());
                    for (const auto& prerequisiteId : prerequisites.PrerequisiteIds) {
                        ValidateChaosLeaseType(prerequisiteId, path);
                        ToProto(request.add_prerequisite_ids(), prerequisiteId);
                    }
                }

                DoAddAction(coordinatorCellId, MakeTransactionActionData(request));

                CommitOptions_.Force2PC = true;
                if (!CommitOptions_.CoordinatorCellId) {
                    CommitOptions_.CoordinatorCellId = coordinatorCellId;
                    YT_TLOG_DEBUG("2PC coordinator selected")
                        .With("CoordinatorCellId", coordinatorCellId);
                }

                YT_TLOG_DEBUG("Coordinator selected")
                    .With("Path", path)
                    .With("ReplicationCardId", replicationCardId)
                    .With("Era", replicationCard->Era)
                    .With("CoordinatorCellId", coordinatorCellId);
            }
        }

        if (affectsChaosTables) {
            if (enableChaosLeaseTransactionParticipants) {
                YT_VERIFY(prerequisites.ChaosLeases.size() == prerequisites.PrerequisiteIds.size());
                for (int index = 0; index < std::ssize(prerequisites.PrerequisiteIds); ++index) {
                    auto chaosLeaseId = prerequisites.PrerequisiteIds[index];
                    const auto& coordinatorCellIds = prerequisites.ChaosLeases[index]->CoordinatorCellIds;

                    YT_TLOG_DEBUG("Considering chaos lease")
                        .With("ChaosLeaseId", chaosLeaseId)
                        .With("CoordinatorCellIds", coordinatorCellIds);

                    if (coordinatorCellIds.empty()) {
                        THROW_ERROR_EXCEPTION(
                            NTransactionClient::EErrorCode::ChaosCoordinatorsAreNotAvailable,
                            "Coordinators are not available")
                            .With("chaos_lease_id", chaosLeaseId);
                    }

                    NObjectClient::TCellId coordinatorCellId;
                    for (auto candidate : coordinatorCellIds) {
                        if (selectedCellIds.contains(candidate)) {
                            coordinatorCellId = candidate;
                            break;
                        }
                    }

                    if (!coordinatorCellId) {
                        const auto& downedCellTracker = Client_->GetNativeConnection()->GetDownedCellTracker();
                        coordinatorCellId = downedCellTracker->ChooseOne(coordinatorCellIds);
                        selectedCellIds.insert(coordinatorCellId);
                        Transaction_->RegisterParticipant(coordinatorCellId);
                    }

                    NChaosClient::NProto::TReqReplicatedCommit request;
                    ToProto(request.mutable_chaos_object_id(), chaosLeaseId);
                    request.set_chaos_object_era(InitialReplicationEra);
                    DoAddAction(coordinatorCellId, MakeTransactionActionData(request));

                    YT_TLOG_DEBUG("Coordinator selected for chaos lease")
                        .With("ChaosLeaseId", chaosLeaseId)
                        .With("CoordinatorCellId", coordinatorCellId);
                }
            }

            // NB: If commit affects chaos tables, then the list of prerequisite ids can contain only chaos leases,
            // As the tab nodes can only handle master transactions as prerequisites, we send them only to chaos coordinators.
            CommitOptions_.PrerequisiteTransactionIds = {};
        } else {
            CommitOptions_.PrerequisiteTransactionIds = std::move(prerequisites.PrerequisiteIds);
        }
    }

    void DoAddAction(TCellId cellId, const TTransactionActionData& data)
    {
        YT_VERIFY(
            TypeFromId(cellId) == EObjectType::TabletCell ||
            TypeFromId(cellId) == EObjectType::ChaosCell ||
            TypeFromId(cellId) == EObjectType::MasterCell);

        if (GetAtomicity() != EAtomicity::Full) {
            THROW_ERROR_EXCEPTION(
                NTransactionClient::EErrorCode::InvalidTransactionAtomicity,
                "Cannot add action since transaction %v has wrong atomicity: actual %Qlv, expected %Qlv",
                GetId(),
                GetAtomicity(),
                EAtomicity::Full);
        }

        auto session = GetOrCreateCellCommitSession(cellId);
        session->RegisterAction(data);

        YT_TLOG_DEBUG("Transaction action added")
            .With("CellId", cellId)
            .With("ActionType", data.Type);
    }

    TFuture<TTransactionCommitResult> DoCommit(const TTransactionCommitOptions& options, bool needsFlush)
    {
        bool enableChaosLeaseTransactionParticipants =
            Client_->GetNativeConnection()->GetConfig()->EnableChaosLeaseTransactionParticipants;

        for (auto cellId : options.AdditionalParticipantCellIds) {
            Transaction_->RegisterParticipant(cellId);
        }

        return
            [&] {
                return needsFlush
                    ? AllSucceeded(GetTableSessionsPrepareFutures(PendingSessions_))
                    : OKFuture;
            }()
            .Apply(
                BIND([=, this, this_ = MakeStrong(this)] {
                    return FetchPrerequisites(options, enableChaosLeaseTransactionParticipants);
                }).AsyncVia(SerializedInvoker_))
            .AsUnique()
            .Apply(
                BIND([=, this, this_ = MakeStrong(this)] (TPrerequisites&& prerequisites) {
                    BuildAdjustedCommitOptions(
                        options,
                        std::move(prerequisites),
                        enableChaosLeaseTransactionParticipants);
                    return needsFlush ? PrepareRequests() : OKFuture;
                }).AsyncVia(SerializedInvoker_))
            .Apply(
                BIND([=, this, this_ = MakeStrong(this)] {
                    Transaction_->ChoosePreliminaryCoordinator(CommitOptions_);

                    return Transaction_->ValidateNoDownedParticipants();
                }).AsyncVia(SerializedInvoker_))
            .Apply(
                BIND([=, this, this_ = MakeStrong(this)] {
                    std::vector<TFuture<TTransactionFlushResult>> futures;
                    if (needsFlush) {
                        for (const auto& transaction : GetAlienTransactions()) {
                            futures.push_back(transaction->Flush());
                        }
                        futures.push_back(SendRequests()
                            .Apply(BIND([] { return TTransactionFlushResult{}; })));
                    }
                    return AllSucceeded(std::move(futures));
                }).AsyncVia(SerializedInvoker_))
            .Apply(
                BIND([=, this, this_ = MakeStrong(this)] (const std::vector<TTransactionFlushResult>& results) {
                    THashMap<TCellId, TTransactionSignature> participantExpectedPrepareSignatures;

                    CellCommitSessionProvider_->UnregisterUnusedParticipants();
                    Transaction_->ChooseCoordinator(CommitOptions_);

                    for (const auto& result : results) {
                        for (auto [cellId, signature] : Zip(result.ParticipantCellIds, result.ExpectedPrepareSignatures)) {
                            Transaction_->RegisterParticipant(cellId);
                            EmplaceOrCrash(participantExpectedPrepareSignatures, cellId, signature);
                        }
                    }

                    for (auto [cellId, signature] : Zip(options.AdditionalParticipantCellIds, options.ExpectedPrepareSignatures)) {
                        EmplaceOrCrash(participantExpectedPrepareSignatures, cellId, signature);
                    }

                    if (GetType() == ETransactionType::Tablet) {
                        // NB: Master prerequisite transactions for tablet transactions are already handled
                        // at the data sending stage (TReqWrite) and are not used during commit stage.
                        // Chaos leases are excluded from prerequisite transaction ids even earlier,
                        // in BuildAdjustedCommitOptions.
                        CommitOptions_.PrerequisiteTransactionIds = {};
                    }

                    for (const auto& [cellId, session] : CellCommitSessionProvider_->GetCellCommitSessions()) {
                        EmplaceOrCrash(participantExpectedPrepareSignatures, cellId, session->GetPrepareSignatureGenerator()->GetFinalSignature());
                    }

                    Transaction_->SetExpectedPrepareSignatures(std::move(participantExpectedPrepareSignatures));
                    return Transaction_->Commit(CommitOptions_);
                }).AsyncVia(SerializedInvoker_))
            .Apply(
                BIND([=, this, this_ = MakeStrong(this)] (const TErrorOr<TTransactionCommitResult>& resultOrError) {
                    {
                        auto guard = Guard(SpinLock_);
                        if (resultOrError.IsOK() && State_ == ETransactionState::Committing) {
                            State_ = ETransactionState::Committed;
                        } else if (!resultOrError.IsOK()) {
                            YT_UNUSED_FUTURE(DoAbort(&guard));

                            auto error = TError("Error committing transaction %v", GetId())
                                .With(MakeClusterIdErrorAttribute())
                                .With(ShouldBeStrippedErrorAttributeKey, true)
                                .With(resultOrError);

                            Client_->GetTableMountCache()->InvalidateOnError(error, /*forceRetry*/ true);

                            THROW_ERROR(error);
                        }
                    }

                    for (const auto& transaction : GetAlienTransactions()) {
                        transaction->Detach();
                    }

                    return resultOrError.Value();
                }) /*serialization intentionally omitted*/);
    }

    TFuture<TTransactionFlushResult> DoFlush()
    {
        return PrepareRequests()
            .Apply(
                BIND([this, this_ = MakeStrong(this)] {
                    return SendRequests();
                }).AsyncVia(SerializedInvoker_))
            .Apply(
                BIND([this, this_ = MakeStrong(this)] (const TError& error) {
                    {
                        auto guard = Guard(SpinLock_);
                        if (error.IsOK() && State_ == ETransactionState::Flushing) {
                            State_ = ETransactionState::Flushed;
                        } else if (!error.IsOK()) {
                            YT_TLOG_DEBUG("Error flushing transaction")
                                .With(error);
                            YT_UNUSED_FUTURE(DoAbort(&guard));
                            THROW_ERROR_EXCEPTION("Error flushing transaction %v",
                                GetId())
                                .With(MakeClusterIdErrorAttribute())
                                .With(error);
                        }
                    }

                    CellCommitSessionProvider_->UnregisterUnusedParticipants();

                    TTransactionFlushResult result;
                    auto cellToCommitSession = CellCommitSessionProvider_->GetCellCommitSessions();
                    result.ParticipantCellIds.reserve(cellToCommitSession.size());
                    result.ExpectedPrepareSignatures.reserve(cellToCommitSession.size());
                    for (const auto& [cellId, session] : cellToCommitSession) {
                        result.ParticipantCellIds.push_back(cellId);
                        result.ExpectedPrepareSignatures.push_back(
                            session->GetPrepareSignatureGenerator()->GetFinalSignature());
                    }

                    YT_TLOG_DEBUG("Transaction flushed")
                        .With("ParticipantCellIds", result.ParticipantCellIds)
                        .With("ExpectedPrepareSignatures", result.ExpectedPrepareSignatures);

                    return result;
                }).AsyncVia(SerializedInvoker_));
    }


    ICellCommitSessionPtr GetOrCreateCellCommitSession(TCellId cellId)
    {
        YT_ASSERT_THREAD_AFFINITY_ANY();

        return CellCommitSessionProvider_->GetOrCreateCellCommitSession(cellId);
    }

    ICellCommitSessionPtr GetCommitSession(TCellId cellId)
    {
        YT_ASSERT_THREAD_AFFINITY_ANY();

        return CellCommitSessionProvider_->GetCellCommitSession(cellId);
    }


    TTimestamp GetReadTimestamp() const
    {
        switch (Transaction_->GetAtomicity()) {
            case EAtomicity::Full:
                return GetStartTimestamp();
            case EAtomicity::None:
                // NB: Start timestamp is approximate.
                return SyncLastCommittedTimestamp;
            default:
                YT_ABORT();
        }
    }


    void DoRegisterSyncReplicaAlienTransaction(const NApi::ITransactionPtr& transaction)
    {
        auto guard = Guard(SpinLock_);
        AlienTransactions_.push_back(transaction);
    }

    std::vector<NApi::ITransactionPtr> GetAlienTransactions()
    {
        auto guard = Guard(SpinLock_);
        return AlienTransactions_;
    }

    TErrorAttribute MakeClusterIdErrorAttribute()
    {
        return {"cluster_id", Client_->GetConnection()->GetClusterId()};
    }
};

DEFINE_REFCOUNTED_TYPE(TTransaction)

////////////////////////////////////////////////////////////////////////////////

ITransactionPtr CreateTransaction(
    IClientPtr client,
    NTransactionClient::TTransactionPtr transaction,
    const NLogging::TLogger& logger)
{
    return New<TTransaction>(
        std::move(client),
        std::move(transaction),
        logger);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NApi::NNative
