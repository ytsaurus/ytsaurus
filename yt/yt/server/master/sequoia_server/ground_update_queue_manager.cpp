#include "ground_update_queue_manager.h"

#include "private.h"
#include "config.h"

#include <yt/yt/server/master/cell_master/automaton.h>
#include <yt/yt/server/master/cell_master/bootstrap.h>
#include <yt/yt/server/master/cell_master/hydra_facade.h>
#include <yt/yt/server/master/cell_master/config_manager.h>
#include <yt/yt/server/master/cell_master/serialize.h>
#include <yt/yt/server/master/cell_master/config.h>

#include <yt/yt/server/master/cypress_server/cypress_manager.h>

#include <yt/yt/server/master/transaction_server/transaction.h>
#include <yt/yt/server/master/transaction_server/transaction_manager.h>

#include <yt/yt/server/master/sequoia_server/proto/ground_update_queue_manager.pb.h>

#include <yt/yt/server/master/sequoia_server/sequoia_manager.h>

#include <yt/yt/server/lib/hydra/mutation_context.h>

#include <yt/yt/ytlib/transaction_client/action.h>
#include <yt/yt/ytlib/transaction_client/transaction_manager.h>

#include <yt/yt/ytlib/sequoia_client/client.h>
#include <yt/yt/ytlib/sequoia_client/transaction.h>

#include <yt/yt/client/table_client/unversioned_row.h>

#include <yt/yt/core/phoenix/type_def.h>
#include <yt/yt/core/phoenix/yson_def.h>

#include <yt/yt/core/concurrency/periodic_executor.h>

#include <yt/yt/library/profiling/producer.h>

#include <yt/yt/library/numeric/algorithm_helpers.h>

#include <ranges>

namespace NYT::NSequoiaServer {

using namespace NCellMaster;
using namespace NConcurrency;
using namespace NHydra;
using namespace NTransactionServer;
using namespace NYTree;
using namespace NProto;
using namespace NSequoiaClient;
using namespace NTableClient;
using namespace NProfiling;
using namespace NYson;
using namespace NObjectServer;

////////////////////////////////////////////////////////////////////////////////

constinit const auto Logger = SequoiaServerLogger;

////////////////////////////////////////////////////////////////////////////////

struct TTableUpdateQueueRecord
{
    NSequoiaClient::ESequoiaTable Table;
    NTableClient::TUnversionedOwningRow Row;
    i64 SequenceNumber;
    EGroundUpdateAction Action;
    TPromise<void> SyncPromise;

    using TSaveContext = NCellMaster::TSaveContext;
    using TLoadContext = NCellMaster::TLoadContext;

    PHOENIX_DECLARE_TYPE(TTableUpdateQueueRecord, 0x8da78285);
    PHOENIX_DECLARE_YSON_DUMPABLE_MIXIN(TTableUpdateQueueRecord);
};

void TTableUpdateQueueRecord::RegisterMetadata(auto&& registrar)
{
    PHOENIX_REGISTER_FIELD(1, Table);
    PHOENIX_REGISTER_FIELD(2, Row);
    PHOENIX_REGISTER_FIELD(3, SequenceNumber);
    PHOENIX_REGISTER_FIELD(4, Action);
}

PHOENIX_DEFINE_TYPE(TTableUpdateQueueRecord);
PHOENIX_DEFINE_YSON_DUMPABLE_TYPE_MIXIN(TTableUpdateQueueRecord);

////////////////////////////////////////////////////////////////////////////////

struct TTableUpdateQueueState
{
    std::deque<TTableUpdateQueueRecord> Records;
    TTransactionId OngoingFlushTransactionId;
    i64 NextRecordSequenceNumber = 0;
    i64 LastFlushedSequenceNumber = 0;

    bool IsFlushNeeded() const
    {
        return !Records.empty() && !OngoingFlushTransactionId;
    }

    using TSaveContext = NCellMaster::TSaveContext;
    using TLoadContext = NCellMaster::TLoadContext;

    PHOENIX_DECLARE_TYPE(TTableUpdateQueueState, 0xba6eb808);
    PHOENIX_DECLARE_YSON_DUMPABLE_MIXIN(TTableUpdateQueueState);
};

void TTableUpdateQueueState::RegisterMetadata(auto&& registrar)
{
    PHOENIX_REGISTER_FIELD(1, Records);
    PHOENIX_REGISTER_FIELD(2, OngoingFlushTransactionId);
    PHOENIX_REGISTER_FIELD(3, NextRecordSequenceNumber);
    PHOENIX_REGISTER_FIELD(4, LastFlushedSequenceNumber);
}

PHOENIX_DEFINE_TYPE(TTableUpdateQueueState);
PHOENIX_DEFINE_YSON_DUMPABLE_TYPE_MIXIN(TTableUpdateQueueState);

////////////////////////////////////////////////////////////////////////////////

class TGroundUpdateQueueManager
    : public IGroundUpdateQueueManager
    , public TMasterAutomatonPart
{
public:
    explicit TGroundUpdateQueueManager(TBootstrap* bootstrap)
        : TMasterAutomatonPart(bootstrap, EAutomatonThreadQueue::GroundUpdateQueueManager)
    {
        RegisterLoader(
            "GroundUpdateQueueManager",
            BIND_NO_PROPAGATE(&TGroundUpdateQueueManager::Load, Unretained(this)));
        RegisterSaver(
            ESyncSerializationPriority::Values,
            "GroundUpdateQueueManager",
            BIND_NO_PROPAGATE(&TGroundUpdateQueueManager::Save, Unretained(this)));
    }

    void Initialize() override
    {
        const auto& transactionManager = Bootstrap_->GetTransactionManager();
        YT_VERIFY(transactionManager);
        transactionManager->RegisterTransactionActionHandlers<TReqFlushGroundUpdateQueue>({
            .Prepare = BIND_NO_PROPAGATE(&TGroundUpdateQueueManager::HydraPrepareFlushTableUpdateQueue, Unretained(this)),
            .Commit = BIND_NO_PROPAGATE(&TGroundUpdateQueueManager::HydraCommitFlushTableUpdateQueue, Unretained(this)),
            .Abort = BIND_NO_PROPAGATE(&TGroundUpdateQueueManager::HydraAbortFlushTableUpdateQueue, Unretained(this)),
        });

        const auto& configManager = Bootstrap_->GetConfigManager();
        configManager->SubscribeConfigChanged(BIND_NO_PROPAGATE(&TGroundUpdateQueueManager::OnDynamicConfigChanged, MakeWeak(this)));

        BufferedProducer_ = New<TBufferedProducer>();
        SequoiaServerProfiler()
            .WithGlobal()
            .WithPrefix("/ground_update_queue_manager")
            .WithTag("cell_tag", ToString(Bootstrap_->GetMulticellManager()->GetCellTag()))
            .AddProducer("", BufferedProducer_);

        ProfilingExecutor_ = New<TPeriodicExecutor>(
            Bootstrap_->GetHydraFacade()->GetAutomatonInvoker(EAutomatonThreadQueue::Periodic),
            BIND(&TGroundUpdateQueueManager::OnProfiling, MakeWeak(this)),
            TDynamicGroundUpdateQueueManagerConfig::DefaultProfilingPeriod);
        ProfilingExecutor_->Start();
    }

    IYPathServicePtr GetOrchidService() override
    {
        YT_ASSERT_THREAD_AFFINITY_ANY();

        return IYPathService::FromProducer(BIND(&TGroundUpdateQueueManager::BuildOrchid, MakeStrong(this)))
            ->Via(Bootstrap_->GetHydraFacade()->GetGuardedAutomatonInvoker(EAutomatonThreadQueue::GroundUpdateQueueManager));
    }

    void SetFlushPausedForSnapshot(bool paused) override
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        FlushPausedForSnapshot_ = paused;
    }

    void BuildOrchid(IYsonConsumer* consumer) const
    {
        YT_ASSERT_THREAD_AFFINITY(AutomatonThread);

        BuildYsonFluently(consumer)
            .DoMapFor(TEnumTraits<EGroundUpdateQueue>::GetDomainValues(), [&] (TFluentMap fluent, const auto& queue) {
                const auto& state = QueueStates_[queue];
                fluent.Item(FormatEnum(queue)).BeginMap()
                    .Item("record_count").Value(state.Records.size())
                    .Item("ongoing_flush_transaction_id").Value(state.OngoingFlushTransactionId)
                    .Item("next_record_sequence_number").Value(state.NextRecordSequenceNumber)
                    .Item("last_flushed_sequence_number").Value(state.LastFlushedSequenceNumber)
                .EndMap();
            });
    }

    void EnqueueRow(
        EGroundUpdateQueue queue,
        ESequoiaTable table,
        TUnversionedOwningRow row,
        EGroundUpdateAction action) override
    {
        YT_VERIFY(HasMutationContext());

        const auto& config = Bootstrap_->GetConfigManager()->GetConfig()->SequoiaManager;
        if (!config->EnableGroundUpdateQueues) {
            return;
        }

        auto& queueState = QueueStates_[queue];

        TTableUpdateQueueRecord record{
            .Table = table,
            .Row = std::move(row),
            .SequenceNumber = queueState.NextRecordSequenceNumber,
            .Action = action,
        };

        YT_TLOG_DEBUG("Table update queue record enqueued")
            .With("Queue", queue)
            .With("SequenceNumber", record.SequenceNumber)
            .With("Table", record.Table)
            .With("Action", record.Action)
            .With("Row", record.Row);

        queueState.Records.push_back(std::move(record));

        auto* mutationContext = GetCurrentMutationContext();
        mutationContext->SetGroundUpdateQueueSequenceNumber(queueState.NextRecordSequenceNumber);
        queueState.NextRecordSequenceNumber++;
    }

    i64 GetLastRecordSequenceNumber(EGroundUpdateQueue queue) const override
    {
        VerifyPersistentStateRead();

        const auto& queueState = QueueStates_[queue];
        // Turns into -1 if no records were ever enqueued, seems OK.
        return queueState.NextRecordSequenceNumber - 1;
    }

    i64 GetLastFlushedSequenceNumber(EGroundUpdateQueue queue) const override
    {
        VerifyPersistentStateRead();

        const auto& queueState = QueueStates_[queue];
        return queueState.LastFlushedSequenceNumber;
    }

    void VisitPendingRecordsInReverse(
        EGroundUpdateQueue queue,
        TFunctionRef<void(ESequoiaTable, TUnversionedRow, EGroundUpdateAction)> visitor) const override
    {
        VerifyPersistentStateRead();

        const auto& queueState = QueueStates_[queue];
        if (queueState.OngoingFlushTransactionId) {
            THROW_ERROR_EXCEPTION("Ground update queue %Qlv has an ongoing flush", queue)
                .With("cell_id", Bootstrap_->GetCellId())
                .With("transaction_id", queueState.OngoingFlushTransactionId);
        }

        for (const auto& record : std::views::reverse(queueState.Records)) {
            visitor(record.Table, record.Row.Get(), record.Action);
        }
    }

    TFuture<void> Sync(
        EGroundUpdateQueue queue,
        std::optional<i64> recordSequenceNumber) override
    {
        VerifyPersistentStateRead();

        YT_TLOG_DEBUG("Ground update queue sync requested")
            .With("RecordSequenceNumberToSync", recordSequenceNumber);

        auto& queueState = QueueStates_[queue];
        if (queueState.Records.empty()) {
            return OKFuture;
        }

        if (recordSequenceNumber && queueState.Records.front().SequenceNumber > *recordSequenceNumber) {
            return OKFuture;
        }

        auto it = recordSequenceNumber
            ? BinarySearch(
                queueState.Records.begin(),
                queueState.Records.end(),
                [recordSequenceNumber] (const auto& record) {
                    return record->SequenceNumber <= recordSequenceNumber;
                })
            : queueState.Records.end();
        it = std::prev(it);

        YT_TLOG_DEBUG("Actually syncing ground update queue")
            .With("AskedSequenceNumber", recordSequenceNumber)
            .With("RecordSequenceNumberToSync", it->SequenceNumber)
            .With("LastSequenceNumber", queueState.Records.back().SequenceNumber);

        auto& syncPromise = it->SyncPromise;
        if (!syncPromise) {
            syncPromise = NewPromise<void>();
        }
        return syncPromise.ToFuture().ToUncancelable();
    }

private:
    TEnumIndexedArray<EGroundUpdateQueue, TPeriodicExecutorPtr> FlushExecutors_;
    TEnumIndexedArray<EGroundUpdateQueue, TTableUpdateQueueState> QueueStates_;
    bool FlushPausedForSnapshot_ = false;

    TPeriodicExecutorPtr ProfilingExecutor_;
    TBufferedProducerPtr BufferedProducer_;

    DECLARE_THREAD_AFFINITY_SLOT(AutomatonThread);

    void HydraPrepareFlushTableUpdateQueue(
        TTransaction* transaction,
        TReqFlushGroundUpdateQueue* request,
        const NTransactionSupervisor::TTransactionPrepareOptions& /*options*/)
    {
        auto queue = FromProto<EGroundUpdateQueue>(request->queue());
        auto& queueState = QueueStates_[queue];
        auto& queueRecords = queueState.Records;

        if (queueState.OngoingFlushTransactionId) {
            THROW_ERROR_EXCEPTION("Queue is already being flushed by transaction %v", queueState.OngoingFlushTransactionId);
        }

        if (queueRecords.empty()) {
            static constexpr auto Message = "There are no updates to flush"_sb;
            YT_TLOG_DEBUG(Message);
            THROW_ERROR_EXCEPTION(TError(Message));
        }
        if (queueRecords.front().SequenceNumber != request->start_sequence_number()) {
            auto error = TError("First record sequence number %v is different from requested sequence number %v",
                queueRecords.front().SequenceNumber,
                request->start_sequence_number());
            YT_TLOG_DEBUG("First record sequence number differs from the requested one")
                .With(error);
            THROW_ERROR_EXCEPTION(error);
        }
        if (queueRecords.back().SequenceNumber < request->end_sequence_number()) {
            auto error = TError("Last queue sequence number %v is less than requested sequence number %v",
                queueRecords.back().SequenceNumber,
                request->end_sequence_number());
            // This is still alert, looks weird.
            YT_TLOG_ALERT("Last queue sequence number is less than the requested one")
                .With(error);
            THROW_ERROR_EXCEPTION(error);
        }

        queueState.OngoingFlushTransactionId = transaction->GetId();

        YT_TLOG_DEBUG("Table update queue flush prepared")
            .With("Queue", queue)
            .With("TransactionId", queueState.OngoingFlushTransactionId);
    }

    void HydraCommitFlushTableUpdateQueue(
        TTransaction* transaction,
        TReqFlushGroundUpdateQueue* request,
        const NTransactionSupervisor::TTransactionCommitOptions& /*options*/)
    {
        auto queue = FromProto<EGroundUpdateQueue>(request->queue());
        auto& queueState = QueueStates_[queue];
        auto& queueRecords = queueState.Records;

        YT_VERIFY(queueState.OngoingFlushTransactionId == transaction->GetId());
        queueState.OngoingFlushTransactionId = {};

        auto startSequenceNumber = request->start_sequence_number();
        auto endSequenceNumber = request->end_sequence_number();
        YT_VERIFY(startSequenceNumber <= endSequenceNumber);

        YT_VERIFY(!queueRecords.empty() && queueRecords.front().SequenceNumber == startSequenceNumber);

        i64 lastSequenceNumber = -1;
        int recordCount = 0;

        while (!queueRecords.empty() && queueRecords.front().SequenceNumber <= endSequenceNumber) {
            lastSequenceNumber = queueRecords.front().SequenceNumber;
            ++recordCount;
            if (const auto& syncPromise = queueRecords.front().SyncPromise) {
                YT_TLOG_DEBUG("Ground update queue sync completed")
                    .With("SequenceNumber", lastSequenceNumber);
                syncPromise.Set();
            }
            queueRecords.pop_front();
        }

        // Ensure we actually have all requested records in queue.
        YT_VERIFY(lastSequenceNumber == endSequenceNumber);
        YT_VERIFY(queueState.LastFlushedSequenceNumber <= endSequenceNumber);
        queueState.LastFlushedSequenceNumber = endSequenceNumber;

        YT_TLOG_DEBUG("Table update queue records flushed")
            .With("Queue", queue)
            .With("TransactionId", transaction->GetId())
            .With("StartSequenceNumber", startSequenceNumber)
            .With("EndSequenceNumber", endSequenceNumber)
            .With("RecordCount", recordCount);

        // I don't like it here.
        if (queue == EGroundUpdateQueue::Sequoia) {
            const auto& cypressManager = Bootstrap_->GetCypressManager();
            cypressManager->DrainGroundUpdateQueueManagerSequenceNumber(endSequenceNumber);
        }
    }

    void HydraAbortFlushTableUpdateQueue(
        TTransaction* transaction,
        TReqFlushGroundUpdateQueue* request,
        const NTransactionSupervisor::TTransactionAbortOptions& /*options*/)
    {
        auto queue = FromProto<EGroundUpdateQueue>(request->queue());
        auto& queueState = QueueStates_[queue];

        if (queueState.OngoingFlushTransactionId == transaction->GetId()) {
            queueState.OngoingFlushTransactionId = {};
            YT_TLOG_DEBUG("Table update queue flush aborted")
                .With("Queue", queue)
                .With("TransactionId", transaction->GetId());
        } else {
            YT_TLOG_DEBUG("Table update queue flush abort ignored")
                .With("Queue", queue)
                .With("TransactionId", transaction->GetId())
                .With("OngoingFlushTransactionId", queueState.OngoingFlushTransactionId);
        }
    }

    void OnLeaderActive() override
    {
        TMasterAutomatonPart::OnLeaderActive();

        if (Bootstrap_->IsSequoiaConfigured()) {
            const auto& config = GetDynamicConfig();
            for (auto queue : TEnumTraits<EGroundUpdateQueue>::GetDomainValues()) {
                const auto& queueConfig = config->GetQueueConfig(queue);
                auto executor = New<TPeriodicExecutor>(
                    Bootstrap_->GetHydraFacade()->GetEpochAutomatonInvoker(EAutomatonThreadQueue::GroundUpdateQueueManager),
                    BIND(&TGroundUpdateQueueManager::OnQueueFlush, MakeWeak(this), queue),
                    queueConfig->FlushPeriod);
                executor->Start();
                FlushExecutors_[queue] = std::move(executor);
            }
        }
    }

    void OnStopLeading() override
    {
        TMasterAutomatonPart::OnStopLeading();

        for (auto queue : TEnumTraits<EGroundUpdateQueue>::GetDomainValues()) {
            if (auto& executor = FlushExecutors_[queue]) {
                YT_UNUSED_FUTURE(executor->Stop());
            }
        }
        FlushExecutors_ = {};
        FlushPausedForSnapshot_ = false;
    }

    void OnQueueFlush(EGroundUpdateQueue queue)
    {
        const auto& config = GetDynamicConfig();
        const auto& queueConfig = config->GetQueueConfig(queue);

        if (queueConfig->PauseFlush || FlushPausedForSnapshot_) {
            return;
        }

        auto& queueState = QueueStates_[queue];

        if (!queueState.IsFlushNeeded()) {
            return;
        }

        Y_UNUSED(WaitFor(Bootstrap_
            ->GetRootSequoiaClient()
            ->StartTransaction(
                ESequoiaTransactionType::GroundUpdateQueueFlush,
                /*options*/ {},
                TSequoiaTransactionOptions{.Features = Bootstrap_->GetSequoiaManager()->GetSequoiaTransactionFeatures()})
            .Apply(BIND([queue, this, this_ = MakeStrong(this)] (const ISequoiaTransactionPtr& transaction) {
                auto& queueState = QueueStates_[queue];

                if (FlushPausedForSnapshot_ || !queueState.IsFlushNeeded()) {
                    return OKFuture;
                }

                const auto& config = GetDynamicConfig();
                const auto& queueConfig = config->GetQueueConfig(queue);

                auto startSequenceNumber = queueState.Records.front().SequenceNumber;
                auto recordsToFlush = std::min<int>(std::size(queueState.Records), queueConfig->FlushBatchSize);
                // If there are several records from one mutation this might not actually be
                // the last record to flush.
                const auto& lastRecordToFlush = queueState.Records[recordsToFlush - 1];
                auto endSequenceNumber = lastRecordToFlush.SequenceNumber;

                TReqFlushGroundUpdateQueue request;
                request.set_queue(ToProto(queue));
                request.set_start_sequence_number(startSequenceNumber);
                request.set_end_sequence_number(endSequenceNumber);

                YT_TLOG_DEBUG("Started flushing table update queue records")
                    .With("Queue", queue)
                    .With("StartSequenceNumber", startSequenceNumber)
                    .With("EndSequenceNumber", endSequenceNumber);

                for (const auto& record : queueState.Records) {
                    if (record.SequenceNumber > endSequenceNumber) {
                        break;
                    }

                    // TODO(aleksandra-zh): remove this logging when sequoia queues are stable.
                    YT_TLOG_DEBUG("Flushing table update queue row")
                        .With("Queue", queue)
                        .With("SequenceNumber", record.SequenceNumber)
                        .With("Action", record.Action)
                        .With("Row", record.Row.Get());

                    switch (record.Action) {
                        case EGroundUpdateAction::Write:
                            transaction->WriteRow(
                                record.Table,
                                record.Row.Get());
                            break;

                        case EGroundUpdateAction::Delete:
                            transaction->DeleteRow(
                                record.Table,
                                record.Row.Get());
                            break;

                        default:
                            YT_ABORT();
                    }
                }

                transaction->AddTransactionAction(
                    Bootstrap_->GetCellTag(),
                    NTransactionClient::MakeTransactionActionData(request));

                transaction->AddBarrierTags({NApi::NNative::SequoiaCypressOrderingTag});

                const auto& features = transaction->GetFeatures();
                if (features.UseCoarseGrainedOrderingTags.value_or(true)) {
                    transaction->AddStrongOrderingTags({NApi::NNative::SequoiaCypressOrderingTag});
                }
                if (features.UseFineGrainedOrderingTags.value_or(false)) {
                    transaction->AddStrongOrderingTags({NApi::NNative::GroundUpdateQueueOrderingTag});
                }

                NApi::TTransactionCommitOptions commitOptions{
                    .CoordinatorCellId = Bootstrap_->GetCellId(),
                    .CoordinatorPrepareMode = NApi::ETransactionCoordinatorPrepareMode::Late,
                };
                return transaction->Commit(std::move(commitOptions));
            }).AsyncVia(EpochAutomatonInvoker_))));
    }

    void OnProfiling()
    {
        if (!IsLeader()) {
            BufferedProducer_->SetEnabled(false);
            return;
        }

        BufferedProducer_->SetEnabled(true);

        TSensorBuffer buffer;
        for (auto queue : TEnumTraits<EGroundUpdateQueue>::GetDomainValues()) {
            TWithTagGuard tagGuard(&buffer, "queue", FormatEnum(queue));

            const auto& queueState = QueueStates_[queue];
            buffer.AddGauge("/record_count", queueState.Records.size());
        }

        BufferedProducer_->Update(buffer);
    }

    void OnDynamicConfigChanged(TDynamicClusterConfigPtr /*oldConfig*/)
    {
        const auto& config = GetDynamicConfig();

        ProfilingExecutor_->SetPeriod(GetDynamicConfig()->ProfilingPeriod);

        for (auto queue : TEnumTraits<EGroundUpdateQueue>::GetDomainValues()) {
            const auto& queueConfig = config->GetQueueConfig(queue);
            if (const auto& executor = FlushExecutors_[queue]) {
                executor->SetPeriod(queueConfig->FlushPeriod);
            }
        }
    }

    const TDynamicGroundUpdateQueueManagerConfigPtr& GetDynamicConfig() const
    {
        return Bootstrap_->GetConfigManager()->GetConfig()->GroundUpdateQueueManager;
    }

    void Clear() override
    {
        QueueStates_ = {};
    }

    void Save(NCellMaster::TSaveContext& context) const
    {
        using NYT::Save;

        Save(context, QueueStates_);
    }

    void Load(NCellMaster::TLoadContext& context)
    {
        using NYT::Load;

        Load(context, QueueStates_);
    }
};

////////////////////////////////////////////////////////////////////////////////

IGroundUpdateQueueManagerPtr CreateGroundUpdateQueueManager(TBootstrap* bootstrap)
{
    return New<TGroundUpdateQueueManager>(bootstrap);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NSequoiaServer
