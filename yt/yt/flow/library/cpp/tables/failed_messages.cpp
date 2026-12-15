#include "failed_messages.h"

#include "context.h"

#include <yt/yt/flow/library/cpp/common/stream_spec_storage.h>

#include <yt/yt/flow/library/cpp/native_client/public.h>

#include <yt/yt/flow/library/cpp/misc/load_throughput_throttler.h>
#include <yt/yt/flow/library/cpp/misc/retryable_transaction.h>
#include <yt/yt/flow/library/cpp/status_profiler/status_profiler.h>

#include <yt/yt/client/api/transaction.h>

#include <yt/yt/client/table_client/name_table.h>
#include <yt/yt/client/table_client/row_buffer.h>
#include <yt/yt/client/table_client/schema.h>
#include <yt/yt/client/table_client/unversioned_row.h>

#include <yt/yt/core/concurrency/delayed_executor.h>
#include <yt/yt/core/concurrency/throughput_throttler.h>

#include <yt/yt/core/misc/protobuf_helpers.h>

#include <yt/yt/core/ypath/helpers.h>

#include <yt/yt/core/ytree/fluent.h>

#include <util/datetime/base.h>

#include <util/generic/hash_set.h>

#include <tuple>
#include <utility>

namespace NYT::NFlow::NTables {

using namespace NApi;
using namespace NConcurrency;
using namespace NTableClient;
using namespace NYTree;
using namespace NYson;

////////////////////////////////////////////////////////////////////////////////

TFailedMessagesStore::TFailedMessagesStore(
    TContextPtr context,
    TStreamSpecsPtr streamSpecs,
    std::string workerId,
    TFlowCoreTarget flowCoreTarget,
    IThroughputThrottlerPtr writeThrottler,
    IStatusErrorStatePtr writeQuotaErrorState)
    : Context_(context->WithTableName(FailedMessagesTableName))
    , StreamSpecs_(std::move(streamSpecs))
    , WorkerId_(std::move(workerId))
    , FlowCoreTarget_(std::move(flowCoreTarget))
    , WriteThrottler_(std::move(writeThrottler))
    , WriteQuotaErrorState_(std::move(writeQuotaErrorState))
    , TablePath_(NYPath::YPathJoin(Context_->PipelinePath.GetPath(), FailedMessagesTableName))
    , CapturedRows_(Context_->Profiler
            .WithTag("tag", Context_->Tag.value_or(std::string(FailedMessagesTableName)))
            .WithMemOnly()
            .Counter("/captured_rows"))
{ }

std::vector<TPreparedFailedMessage> TFailedMessagesStore::Prepare(
    const TPartitionId& partitionId,
    TSystemTimestamp systemTimestamp,
    const std::vector<TFailedMessage>& messages)
{
    std::vector<TPreparedFailedMessage> result;
    THashSet<std::tuple<TStreamId, TKey, TMessageId>> seen;
    for (const auto& failure : messages) {
        const auto& message = failure.Message;
        if (!seen.emplace(message->StreamId, message->Key, message->MessageId).second) {
            continue;
        }

        auto payload = ToProto<TProtobufString>(message->Payload);
        std::optional<TStreamSpecId> streamSpecId;
        if (StreamSpecs_) {
            streamSpecId = StreamSpecs_->GetStreamSpecId(message->PayloadSchema);
        }
        // clang-format off
        auto diagnostic = BuildYsonStringFluently()
            .BeginMap()
                .Item("partition_id").Value(partitionId.Underlying())
                .Item("system_timestamp").Value(message->SystemTimestamp.Underlying())
                .Item("flow_core_target").Value(FlowCoreTarget_.Underlying())
                .Item("worker_id").Value(WorkerId_)
                .Item("error").Value(failure.Reason)
            .EndMap();
        // clang-format on
        result.push_back({
            .Message = message,
            .Payload = std::move(payload),
            .StreamSpecId = streamSpecId,
            .FailedAt = TInstant::Seconds(systemTimestamp.Underlying()),
            .Diagnostic = std::move(diagnostic),
        });
    }

    CapturedRows_.Increment(std::ssize(result));

    // Wait before a native transaction is opened; a low capture limit may delay the epoch for minutes.
    for (i64 index = 0; index < std::ssize(result); ++index) {
        while (true) {
            auto error = WaitFor(WriteThrottler_->Throttle(1));
            if (error.IsOK()) {
                WriteQuotaErrorState_->ClearError();
                break;
            }

            if (error.FindMatching(NYT::EErrorCode::Canceled)) {
                error.ThrowOnError();
            }

            WriteQuotaErrorState_->SetError(error);
            TDelayedExecutor::WaitForDuration(TDuration::Seconds(1));
        }
    }
    return result;
}

void TFailedMessagesStore::Register(
    const TComputationId& computationId,
    const TPartitionId& partitionId,
    TSystemTimestamp systemTimestamp,
    std::vector<TFailedMessage> messages)
{
    if (messages.empty()) {
        return;
    }

    YT_VERIFY(!PendingBatch_);

    PendingBatch_ = TPendingBatch{
        .ComputationId = computationId,
        .PartitionId = partitionId,
        .SystemTimestamp = systemTimestamp,
        .Messages = std::move(messages),
    };
}

void TFailedMessagesStore::Sync(const IRetryableTransactionPtr& transaction)
{
    auto batch = std::exchange(PendingBatch_, std::nullopt);
    if (!batch) {
        return;
    }

    auto prepared = Prepare(batch->PartitionId, batch->SystemTimestamp, batch->Messages);
    auto nameTable = New<TNameTable>();
    const auto computationIdField = nameTable->GetIdOrRegisterName("computation_id");
    const auto streamIdField = nameTable->GetIdOrRegisterName("stream_id");
    const auto keyField = nameTable->GetIdOrRegisterName("key");
    const auto messageIdField = nameTable->GetIdOrRegisterName("message_id");
    const auto eventTimestampField = nameTable->GetIdOrRegisterName("event_timestamp");
    const auto payloadField = nameTable->GetIdOrRegisterName("payload");
    const auto streamSpecIdField = nameTable->GetIdOrRegisterName("stream_spec_id");
    const auto failedAtField = nameTable->GetIdOrRegisterName("failed_at");
    const auto replayAttemptsField = nameTable->GetIdOrRegisterName("replay_attempts");
    const auto diagnosticField = nameTable->GetIdOrRegisterName("diagnostic");
    auto rowBuffer = New<TRowBuffer>();
    std::vector<TUnversionedRow> keys;
    std::vector<TUnversionedRow> rows;
    for (const auto& failure : prepared) {
        const auto& message = failure.Message;
        TUnversionedRowBuilder builder;
        builder.AddValue(MakeUnversionedStringValue(batch->ComputationId.Underlying(), computationIdField));
        builder.AddValue(MakeUnversionedStringValue(message->StreamId.Underlying(), streamIdField));
        auto key = ConvertToYsonString(message->Key.Underlying());
        builder.AddValue(MakeUnversionedAnyValue(key.AsStringBuf(), keyField));
        builder.AddValue(MakeUnversionedStringValue(message->MessageId.Underlying(), messageIdField));
        keys.push_back(rowBuffer->CaptureRow(builder.GetRow()));
        builder.AddValue(MakeUnversionedUint64Value(message->EventTimestamp.Underlying(), eventTimestampField));
        builder.AddValue(MakeUnversionedStringValue(failure.Payload, payloadField));
        builder.AddValue(failure.StreamSpecId
                ? MakeUnversionedInt64Value(failure.StreamSpecId->Underlying(), streamSpecIdField)
                : MakeUnversionedNullValue(streamSpecIdField));
        builder.AddValue(MakeUnversionedUint64Value(failure.FailedAt.MilliSeconds(), failedAtField));
        builder.AddValue(MakeUnversionedUint64Value(0, replayAttemptsField));
        builder.AddValue(MakeUnversionedAnyValue(failure.Diagnostic.AsStringBuf(), diagnosticField));
        rows.push_back(rowBuffer->CaptureRow(builder.GetRow()));
    }

    // Check every attempt to keep a repeated capture from overwriting an existing failure.
    transaction->Apply(BIND([
        path = TablePath_,
        nameTable,
        rowBuffer,
        computationIdField,
        throttler = Context_->LoadThroughputThrottler,
        tag = Context_->Tag.value_or(std::string(FailedMessagesTableName)),
        keys = MakeSharedRange(std::move(keys), rowBuffer),
        rows = MakeSharedRange(std::move(rows), rowBuffer)
    ] (const ITransactionPtr& attempt) {
        WaitFor(throttler->ThrottleRows(tag, keys.Size()))
            .ThrowOnError();
        TLookupRowsOptions options;
        options.KeepMissingRows = true;
        options.ColumnFilter = TColumnFilter({computationIdField});
        options.Timestamp = attempt->GetStartTimestamp();
        auto existing = WaitFor(attempt->LookupRows(path, nameTable, keys, options))
            .ValueOrThrow()
            .Rowset;
        YT_VERIFY(existing->GetRows().Size() == rows.Size());

        std::vector<TRowModification> modifications;
        for (i64 index = 0; index < static_cast<i64>(rows.Size()); ++index) {
            if (!existing->GetRows()[index]) {
                modifications.push_back(NRowModifications::TWriteRow(rows[index]));
            }
        }
        if (!modifications.empty()) {
            attempt->ModifyRows(path, nameTable, MakeSharedRange(std::move(modifications), rowBuffer));
        }
    }));
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow::NTables
