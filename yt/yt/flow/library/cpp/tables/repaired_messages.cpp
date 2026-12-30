#include "repaired_messages.h"

#include "context.h"

#include <yt/yt/flow/library/cpp/common/flow_view.h>
#include <yt/yt/flow/library/cpp/common/key.h>
#include <yt/yt/flow/library/cpp/common/stream_spec_storage.h>

#include <yt/yt/flow/library/cpp/misc/load_throughput_throttler.h>
#include <yt/yt/flow/library/cpp/misc/retryable_transaction.h>

#include <yt/yt/flow/library/cpp/native_client/public.h>

#include <yt/yt/client/api/client.h>
#include <yt/yt/client/api/transaction.h>

#include <yt/yt/client/table_client/helpers.h>
#include <yt/yt/client/table_client/name_table.h>
#include <yt/yt/client/table_client/row_buffer.h>
#include <yt/yt/client/table_client/schema.h>

#include <yt/yt/client/transaction_client/public.h>

#include <yt/yt/library/query/base/ast.h>

#include <yt/yt/core/misc/protobuf_helpers.h>

#include <yt/yt/core/concurrency/throughput_throttler.h>

#include <yt/yt/core/ypath/helpers.h>

#include <yt/yt/core/ytree/convert.h>

#include <util/string/join.h>

#include <limits>
#include <tuple>

namespace NYT::NFlow::NTables {

using namespace NApi;
using namespace NConcurrency;
using namespace NTableClient;
using namespace NYTree;
using namespace NYson;

using NYT::FromProto;

////////////////////////////////////////////////////////////////////////////////

struct TRepairedMessagesStore::TReadQuery
{
    std::string Query;
    TSelectRowsOptions Options;
};

////////////////////////////////////////////////////////////////////////////////

TRepairedMessagesStore::TRepairedMessagesStore(
    TContextPtr context,
    TPartitionPtr partition,
    TComputationStreamSpecStoragePtr streamSpecs,
    THashSet<TStreamId> inputStreamIds)
    : Context_(context->WithTableName(RepairedMessagesTableName))
    , Partition_(std::move(partition))
    , StreamSpecs_(std::move(streamSpecs))
    , InputStreamIds_(std::move(inputStreamIds))
    , TablePath_(NYPath::YPathJoin(Context_->PipelinePath.GetPath(), RepairedMessagesTableName))
{
    THROW_ERROR_EXCEPTION_UNLESS((Partition_->LowerKey && Partition_->UpperKey) || Partition_->SourceKey, "Repair reader requires a partition key range or a source key");
}

TRepairedMessagesStore::TReadQuery TRepairedMessagesStore::BuildReadQuery(
    const TStreamId& streamId,
    i64 rowLimit) const
{
    THROW_ERROR_EXCEPTION_UNLESS(InputStreamIds_.contains(streamId), "Repair stream is not an input of the computation")
        .With("stream_id", streamId);

    std::vector<std::string> conditions;
    conditions.push_back(Format("computation_id = %Qv", Partition_->ComputationId));
    if (Partition_->LowerKey && Partition_->UpperKey) {
        if (*Partition_->LowerKey != MinKey()) {
            conditions.push_back(Format("key >= yson_string_to_any(%Qv)",
                ConvertToYsonString(*Partition_->LowerKey, EYsonFormat::Text)));
        }
        if (*Partition_->UpperKey != MaxKey()) {
            conditions.push_back(Format("key < yson_string_to_any(%Qv)",
                ConvertToYsonString(*Partition_->UpperKey, EYsonFormat::Text)));
        }
    } else {
        conditions.push_back(Format("key = yson_string_to_any(%Qv)",
            ConvertToYsonString(*Partition_->SourceKey, EYsonFormat::Text)));
    }
    conditions.push_back(Format("stream_id = %Qv", streamId));
    auto query = Format("computation_id, key, stream_id, message_id, payload, stream_spec_id, event_timestamp "
        "from %v where %v order by computation_id, key, stream_id, message_id limit %v",
        NQueryClient::NAst::FormatId(TablePath_),
        JoinSeq(" and ", conditions),
        rowLimit);
    TSelectRowsOptions options;
    options.Timestamp = NTransactionClient::SyncLastCommittedTimestamp;
    options.OutputRowLimit = rowLimit;
    options.FailOnIncompleteResult = true;
    return {std::move(query), std::move(options)};
}

std::vector<TInputMessageConstPtr> TRepairedMessagesStore::DecodeMessages(const IUnversionedRowsetPtr& rows, i64 byteLimit) const
{
    const auto& schema = rows->GetSchema();
    auto field = [&] (TUnversionedRow row, const char* name) {
        return row[schema->GetColumnIndexOrThrow(name)];
    };
    std::vector<TInputMessageConstPtr> messages;
    for (auto row : rows->GetRows()) {
        auto streamId = FromUnversionedValue<TStreamId>(field(row, "stream_id"));
        auto key = ConvertTo<TKey>(FromUnversionedValue<TYsonString>(field(row, "key")));

        THROW_ERROR_EXCEPTION_UNLESS(Partition_->ContainsKey(key), "Repair row is outside the job's partition");
        THROW_ERROR_EXCEPTION_UNLESS(InputStreamIds_.contains(streamId), "Repair stream is not an input of the computation")
            .With("stream_id", streamId);

        auto specId = FromUnversionedValue<TStreamSpecId>(field(row, "stream_spec_id"));

        THROW_ERROR_EXCEPTION_UNLESS(StreamSpecs_->GetStreamSpecs()->GetStreamId(specId) == streamId, "Repair schema does not belong to its stream");

        TMessage message{};
        message.StreamId = streamId;
        message.MessageId = FromUnversionedValue<TMessageId>(field(row, "message_id"));
        message.PayloadSchema = StreamSpecs_->GetSchema(specId);
        message.Payload = FromProto<TPayload>(FromUnversionedValue<TProtobufString>(field(row, "payload")));
        message.EventTimestamp = FromUnversionedValue<TSystemTimestamp>(field(row, "event_timestamp"));
        // The computation replaces these timestamps with the replay epoch time before processing.
        message.SystemTimestamp = TSystemTimestamp(TInstant::Now().Seconds());
        message.AlignmentTimestamp = message.SystemTimestamp;

        THROW_ERROR_EXCEPTION_IF(message.MessageId.Underlying().empty(), "Repair message id is empty");
        THROW_ERROR_EXCEPTION_UNLESS(message.EventTimestamp > ZeroSystemTimestamp && message.EventTimestamp <= MaxAdequateTimestamp, "Repair event timestamp is outside the supported message timestamp range");
        auto byteSize = GetMessageByteSize(message);
        THROW_ERROR_EXCEPTION_IF(byteSize > MaxStringValueLength, "Repair message is too big");

        DoValidatePayload("message.Payload", message.Payload, "message.PayloadSchema", message.PayloadSchema)
            .ThrowOnError();

        THROW_ERROR_EXCEPTION_UNLESS(StreamSpecs_->ComputeKey(message) == key, "Repair payload does not preserve its grouping key");

        byteLimit -= byteSize;
        messages.push_back(New<TInputMessage>(std::move(message), std::move(key)));
        if (byteLimit <= 0) {
            break;
        }
    }
    return messages;
}

TFuture<std::vector<TInputMessageConstPtr>> TRepairedMessagesStore::Read(TStreamId streamId, i64 rowLimit, i64 byteLimit)
{
    // Like ordinary input batches, accept the first message even when a limit is zero.
    rowLimit = std::max<i64>(1, rowLimit);
    byteLimit = std::max<i64>(1, byteLimit);
    return BIND([this, this_ = MakeStrong(this), streamId = std::move(streamId), rowLimit, byteLimit] {
        auto query = BuildReadQuery(streamId, rowLimit);
        const auto tag = Context_->Tag.value_or(std::string(RepairedMessagesTableName));
        WaitFor(Context_->LoadThroughputThrottler->ThrottleRows(tag, rowLimit))
            .ThrowOnError();
        auto rows = WaitFor(Context_->Client->SelectRows(query.Query, query.Options))
            .ValueOrThrow()
            .Rowset;
        std::vector<i64> sizes;
        for (auto row : rows->GetRows()) {
            sizes.push_back(GetDataWeight(row));
        }
        Context_->LoadThroughputThrottler->RegisterRows(tag, sizes);
        return DecodeMessages(rows, byteLimit);
    })
        .AsyncVia(GetCurrentInvoker())
        .Run();
}

struct TRepairedMessagesStore::TConfirmation
{
    TNameTablePtr Names = New<TNameTable>();
    TRowBufferPtr Buffer = New<TRowBuffer>();
    TSharedRange<TUnversionedRow> Keys;
    std::vector<std::string> Payloads;
    std::vector<TStreamSpecId> SpecIds;
    std::vector<TSystemTimestamp> EventTimestamps;
    std::vector<std::optional<TPreparedFailedMessage>> Outcomes;

    void Apply(
        const ITransactionPtr& transaction,
        const NYPath::TYPath& repairedPath,
        const NYPath::TYPath& failedPath,
        TInstant replayAt) const;

    ui64 ValidateRow(
        i64 index,
        const IUnversionedRowsetPtr& repaired,
        const IUnversionedRowsetPtr& failed) const;

    TUnversionedRow BuildUpdate(
        i64 index,
        ui64 attempts,
        TInstant replayAt,
        const TRowBufferPtr& buffer) const;
};

void TRepairedMessagesStore::TConfirmation::Apply(
    const ITransactionPtr& transaction,
    const NYPath::TYPath& repairedPath,
    const NYPath::TYPath& failedPath,
    TInstant replayAt) const
{
    TLookupRowsOptions options;
    options.KeepMissingRows = true;
    options.Timestamp = transaction->GetStartTimestamp();
    options.ColumnFilter = TColumnFilter({
        Names->GetIdOrThrow("payload"),
        Names->GetIdOrThrow("stream_spec_id"),
        Names->GetIdOrThrow("event_timestamp"),
    });
    auto repaired = WaitFor(transaction->LookupRows(repairedPath, Names, Keys, options))
        .ValueOrThrow()
        .Rowset;
    options.ColumnFilter = TColumnFilter({
        Names->GetIdOrThrow("replay_status"),
        Names->GetIdOrThrow("replay_action"),
        Names->GetIdOrThrow("repair_payload"),
        Names->GetIdOrThrow("replay_attempts"),
    });
    auto failed = WaitFor(transaction->LookupRows(failedPath, Names, Keys, options))
        .ValueOrThrow()
        .Rowset;
    YT_VERIFY(repaired->GetRows().Size() == Keys.Size());
    YT_VERIFY(failed->GetRows().Size() == Keys.Size());

    std::vector<TRowModification> updates;
    std::vector<TRowModification> erases;
    auto buffer = New<TRowBuffer>();
    for (i64 index = 0; index < static_cast<i64>(Keys.Size()); ++index) {
        auto attempts = ValidateRow(index, repaired, failed);
        updates.push_back(NRowModifications::TWriteRow(BuildUpdate(index, attempts, replayAt, buffer)));
        erases.push_back(NRowModifications::TDeleteRow(Keys[index]));
    }
    transaction->ModifyRows(failedPath, Names, MakeSharedRange(std::move(updates), buffer));
    transaction->ModifyRows(repairedPath, Names, MakeSharedRange(std::move(erases), Buffer));
}

ui64 TRepairedMessagesStore::TConfirmation::ValidateRow(
    i64 index,
    const IUnversionedRowsetPtr& repaired,
    const IUnversionedRowsetPtr& failed) const
{
    auto field = [index] (const IUnversionedRowsetPtr& rowset, const char* name) {
        return rowset->GetRows()[index][rowset->GetSchema()->GetColumnIndexOrThrow(name)];
    };
    THROW_ERROR_EXCEPTION_UNLESS(repaired->GetRows()[index] && failed->GetRows()[index], "Repair or its audit disappeared before epoch commit");
    THROW_ERROR_EXCEPTION_UNLESS(
        FromUnversionedValue<std::string>(field(repaired, "payload")) == Payloads[index] &&
            FromUnversionedValue<TStreamSpecId>(field(repaired, "stream_spec_id")) == SpecIds[index] &&
            FromUnversionedValue<TSystemTimestamp>(field(repaired, "event_timestamp")) == EventTimestamps[index],
        "Repair changed before epoch commit");
    THROW_ERROR_EXCEPTION_UNLESS(
        FromUnversionedValue<std::optional<std::string>>(field(failed, "replay_status")) == "Queued" &&
            FromUnversionedValue<std::optional<std::string>>(field(failed, "replay_action")) == "Repair" &&
            FromUnversionedValue<std::optional<std::string>>(field(failed, "repair_payload")) == Payloads[index],
        "Repair audit changed before epoch commit");
    auto attempts = FromUnversionedValue<ui64>(field(failed, "replay_attempts"));
    THROW_ERROR_EXCEPTION_IF(attempts == std::numeric_limits<ui64>::max(), "Repair attempt count overflow");
    return attempts;
}

TUnversionedRow TRepairedMessagesStore::TConfirmation::BuildUpdate(
    i64 index,
    ui64 attempts,
    TInstant replayAt,
    const TRowBufferPtr& buffer) const
{
    TUnversionedRowBuilder builder;
    for (const auto& value : Keys[index]) {
        builder.AddValue(value);
    }
    const auto& failure = Outcomes[index];
    builder.AddValue(MakeUnversionedStringValue(failure ? "Failed" : "Repaired", Names->GetIdOrThrow("replay_status")));
    builder.AddValue(MakeUnversionedUint64Value(attempts + 1, Names->GetIdOrThrow("replay_attempts")));
    builder.AddValue(MakeUnversionedUint64Value(replayAt.MilliSeconds(), Names->GetIdOrThrow("replay_at")));
    if (failure) {
        builder.AddValue(MakeUnversionedStringValue(failure->Payload, Names->GetIdOrThrow("payload")));

        YT_VERIFY(failure->StreamSpecId);

        builder.AddValue(MakeUnversionedInt64Value(failure->StreamSpecId->Underlying(), Names->GetIdOrThrow("stream_spec_id")));
        builder.AddValue(MakeUnversionedUint64Value(failure->Message->EventTimestamp.Underlying(), Names->GetIdOrThrow("event_timestamp")));
        builder.AddValue(MakeUnversionedUint64Value(failure->FailedAt.MilliSeconds(), Names->GetIdOrThrow("failed_at")));
        builder.AddValue(MakeUnversionedAnyValue(failure->Diagnostic.AsStringBuf(), Names->GetIdOrThrow("diagnostic")));
    }
    return buffer->CaptureRow(builder.GetRow());
}

TRepairedMessagesStore::TConfirmation TRepairedMessagesStore::PrepareConfirmation(
    const std::vector<TInputMessageConstPtr>& messages,
    const std::vector<TPreparedFailedMessage>& failures) const
{
    THashMap<std::tuple<TStreamId, TKey, TMessageId>, TPreparedFailedMessage> failuresByKey;
    for (const auto& failure : failures) {
        const auto& message = failure.Message;
        failuresByKey.emplace(std::tuple(message->StreamId, message->Key, message->MessageId), failure);
    }

    TConfirmation confirmation;
    const auto& names = confirmation.Names;
    std::vector<TUnversionedRow> keys;
    for (const auto& message : messages) {
        THROW_ERROR_EXCEPTION_UNLESS(Partition_->ContainsKey(message->Key), "Cannot complete a repair outside the job's partition");

        TUnversionedRowBuilder builder;
        builder.AddValue(MakeUnversionedStringValue(Partition_->ComputationId.Underlying(), names->GetIdOrRegisterName("computation_id")));
        auto key = ConvertToYsonString(message->Key.Underlying());
        builder.AddValue(MakeUnversionedAnyValue(key.AsStringBuf(), names->GetIdOrRegisterName("key")));
        builder.AddValue(MakeUnversionedStringValue(message->StreamId.Underlying(), names->GetIdOrRegisterName("stream_id")));
        builder.AddValue(MakeUnversionedStringValue(message->MessageId.Underlying(), names->GetIdOrRegisterName("message_id")));
        keys.push_back(confirmation.Buffer->CaptureRow(builder.GetRow()));
        confirmation.Payloads.push_back(ToProto<TProtobufString>(message->Payload));
        confirmation.SpecIds.push_back(StreamSpecs_->GetStreamSpecs()->GetStreamSpecId(message->PayloadSchema));
        confirmation.EventTimestamps.push_back(message->EventTimestamp);
        auto failureIt = failuresByKey.find(std::tuple(message->StreamId, message->Key, message->MessageId));
        if (failureIt == failuresByKey.end()) {
            confirmation.Outcomes.emplace_back(std::nullopt);
        } else {
            confirmation.Outcomes.emplace_back(std::move(failureIt->second));
            failuresByKey.erase(failureIt);
        }
    }

    THROW_ERROR_EXCEPTION_UNLESS(failuresByKey.empty(), "Repeated capture has no pending repair");

    confirmation.Keys = MakeSharedRange(std::move(keys), confirmation.Buffer);
    const auto columnNames = {
        "payload",
        "stream_spec_id",
        "event_timestamp",
        "replay_status",
        "replay_action",
        "repair_payload",
        "replay_attempts",
        "replay_at",
        "failed_at",
        "diagnostic",
    };
    for (const auto* name : columnNames) {
        names->GetIdOrRegisterName(name);
    }
    return confirmation;
}

void TRepairedMessagesStore::Confirm(
    const IRetryableTransactionPtr& transaction,
    const std::vector<TInputMessageConstPtr>& messages,
    TInstant replayAt,
    const std::vector<TPreparedFailedMessage>& failures)
{
    if (messages.empty()) {
        THROW_ERROR_EXCEPTION_UNLESS(failures.empty(), "Repeated capture has no pending repair");

        return;
    }
    transaction->Apply(BIND([
        confirmation = PrepareConfirmation(messages, failures),
        repairedPath = TablePath_,
        failedPath = NYPath::YPathJoin(Context_->PipelinePath.GetPath(), FailedMessagesTableName),
        replayAt
    ] (const ITransactionPtr& attempt) {
        confirmation.Apply(attempt, repairedPath, failedPath, replayAt);
    }));
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow::NTables
