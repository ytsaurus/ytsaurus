#include "failed_message_actions.h"

#include <yt/yt/flow/library/cpp/common/key.h>
#include <yt/yt/flow/library/cpp/common/message.h>
#include <yt/yt/flow/library/cpp/common/payload_validation.h>
#include <yt/yt/flow/library/cpp/common/select_literals.h>
#include <yt/yt/flow/library/cpp/common/stream_spec_storage.h>

#include <yt/yt/flow/library/cpp/native_client/public.h>

#include <yt/yt/client/api/transaction.h>

#include <yt/yt/client/table_client/helpers.h>
#include <yt/yt/client/table_client/name_table.h>
#include <yt/yt/client/table_client/row_buffer.h>
#include <yt/yt/client/table_client/schema.h>
#include <yt/yt/client/table_client/unversioned_row.h>

#include <yt/yt/library/query/base/ast.h>

#include <yt/yt/core/misc/protobuf_helpers.h>

#include <yt/yt/core/ypath/helpers.h>

#include <yt/yt/core/ytree/convert.h>
#include <yt/yt/core/ytree/fluent.h>
#include <yt/yt/core/ytree/node.h>

#include <initializer_list>
#include <limits>

namespace NYT::NFlow::NTables {

using namespace NApi;
using namespace NConcurrency;
using namespace NTableClient;
using namespace NYTree;
using namespace NYson;

////////////////////////////////////////////////////////////////////////////////

namespace {

////////////////////////////////////////////////////////////////////////////////

struct TPreparedRepair
{
    std::string Payload;
    ui64 EventTimestamp = 0;
    i64 StreamSpecId = 0;
};

TPayload ParseRepairedPayload(
    const TYsonString& payload,
    const TTableSchemaPtr& schema,
    const NQueryClient::IColumnEvaluatorCachePtr& evaluatorCache,
    const NLogging::TLogger& logger)
{
    auto node = ConvertToNode(payload);
    // Normalize nested maps identically in both payload forms.
    TYsonString namedPayload;
    if (node->GetType() == ENodeType::List) {
        auto values = node->AsList()->GetChildren();

        THROW_ERROR_EXCEPTION_UNLESS(std::ssize(values) == schema->GetColumnCount(), "Payload and stream schema column count mismatch");

        // clang-format off
        namedPayload = BuildYsonStringFluently()
            .BeginMap()
                .Do([&] (TFluentMap fluent) {
                    for (int index = 0; index < schema->GetColumnCount(); ++index) {
                        fluent.Item(schema->Columns()[index].Name()).Value(values[index]);
                    }
                })
            .EndMap();
        // clang-format on
    } else {
        THROW_ERROR_EXCEPTION_UNLESS(node->GetType() == ENodeType::Map, "Payload must be a list or a map");

        auto fields = node->AsMap();
        for (const auto& column : schema->Columns()) {
            // clang-format off
            THROW_ERROR_EXCEPTION_UNLESS(fields->FindChild(column.Name()), "Missing column %Qv in payload",
                column.Name());
            // clang-format on
        }
        namedPayload = ConvertToYsonString(node);
    }
    return TPayload(BuildKeyFromYson(namedPayload, schema, evaluatorCache, logger).Underlying());
}

TPreparedRepair PrepareRepairedMessage(
    const TFailedMessageActionArg& argument,
    const IUnversionedRowsetPtr& failedRows,
    const TComputationStreamSpecStoragePtr& streamSpecs,
    const NQueryClient::IColumnEvaluatorCachePtr& evaluatorCache,
    const NLogging::TLogger& logger)
{
    const auto& schema = failedRows->GetSchema();
    auto failed = failedRows->GetRows()[0];
    auto streamSpecId = FromUnversionedValue<i64>(failed[schema->GetColumnIndexOrThrow("stream_spec_id")]);

    THROW_ERROR_EXCEPTION_UNLESS(streamSpecs->GetStreamSpecs()->GetStreamId(TStreamSpecId(streamSpecId)) == *argument.StreamId, "Stored stream spec does not belong to the requested stream");

    TMessage message;
    message.MessageId = argument.MessageId;
    message.StreamId = *argument.StreamId;
    message.PayloadSchema = streamSpecs->GetSchema(TStreamSpecId(streamSpecId));
    message.Payload = ParseRepairedPayload(*argument.Payload, message.PayloadSchema, evaluatorCache, logger);
    DoValidatePayload("payload", message.Payload, "stream schema", message.PayloadSchema)
        .ThrowOnError();

    THROW_ERROR_EXCEPTION_UNLESS(streamSpecs->ComputeKey(message) == *argument.Key, "Repair must preserve the grouping key");

    auto eventTimestamp = argument.EventTimestamp.value_or(
        FromUnversionedValue<ui64>(failed[schema->GetColumnIndexOrThrow("event_timestamp")]));

    THROW_ERROR_EXCEPTION_UNLESS(eventTimestamp > 0 && eventTimestamp <= MaxAdequateTimestamp.Underlying(), "Repair event timestamp is outside the supported message timestamp range");

    auto payload = ToProto<TProtobufString>(message.Payload);
    // Measure the decoded representation used by the repair reader.
    message.Payload = NYT::FromProto<TPayload>(payload);
    auto messageByteSize = GetMessageByteSize(message);
    THROW_ERROR_EXCEPTION_IF(messageByteSize > MaxStringValueLength, "Repair message is too big: size %v, limit %v", messageByteSize, MaxStringValueLength);

    return {
        .Payload = std::move(payload),
        .EventTimestamp = eventTimestamp,
        .StreamSpecId = streamSpecId,
    };
}

void ValidateQueuedRepair(
    const TPreparedRepair& preparedRepair,
    const IUnversionedRowsetPtr& failedRows,
    const IUnversionedRowsetPtr& repairedRows)
{
    auto failed = failedRows->GetRows()[0];
    auto repaired = repairedRows->GetRows()[0];
    const auto& failedSchema = failedRows->GetSchema();
    const auto& repairedSchema = repairedRows->GetSchema();

    bool matches = repaired &&
        FromUnversionedValue<std::string>(repaired[repairedSchema->GetColumnIndexOrThrow("payload")]) == preparedRepair.Payload &&
        FromUnversionedValue<ui64>(repaired[repairedSchema->GetColumnIndexOrThrow("event_timestamp")]) == preparedRepair.EventTimestamp &&
        FromUnversionedValue<i64>(repaired[repairedSchema->GetColumnIndexOrThrow("stream_spec_id")]) == preparedRepair.StreamSpecId &&
        FromUnversionedValue<std::string>(failed[failedSchema->GetColumnIndexOrThrow("repair_payload")]) == preparedRepair.Payload;

    THROW_ERROR_EXCEPTION_UNLESS(matches, "Queued repair differs from the request or its persisted audit");
}

////////////////////////////////////////////////////////////////////////////////

} // namespace

////////////////////////////////////////////////////////////////////////////////

void TFailedMessageActionArg::Register(TRegistrar registrar)
{
    registrar.Parameter("computation_id", &TThis::ComputationId);
    registrar.Parameter("stream_id", &TThis::StreamId).Optional();
    registrar.Parameter("key", &TThis::Key).Optional();
    registrar.Parameter("message_id", &TThis::MessageId);
    registrar.Parameter("payload", &TThis::Payload).Optional();
    registrar.Parameter("event_timestamp", &TThis::EventTimestamp).Optional();
    registrar.UnrecognizedStrategy(EUnrecognizedStrategy::Throw);
}

TFailedMessageActionArg ResolveFailedMessageActionArg(
    const ITransactionPtr& transaction,
    const NYPath::TYPath& pipelinePath,
    const TFailedMessageActionArg& argument)
{
    if (argument.StreamId && argument.Key) {
        return argument;
    }

    TSelectPlaceholders placeholders;
    auto query = Format("stream_id, key from %v where (computation_id, message_id) = (%v, %v)",
        NQueryClient::NAst::FormatId(NYPath::YPathJoin(pipelinePath, FailedMessagesTableName)),
        placeholders.Bind("computation_id", MakeUnversionedStringValue(argument.ComputationId.Underlying())),
        placeholders.Bind("message_id", MakeUnversionedStringValue(argument.MessageId.Underlying())));
    if (argument.StreamId) {
        query += Format(" and stream_id = %v",
            placeholders.Bind("stream_id", MakeUnversionedStringValue(argument.StreamId->Underlying())));
    }
    if (argument.Key) {
        auto keyYson = ConvertToYsonString(argument.Key->Underlying());
        query += Format(" and key = yson_string_to_any(%v)",
            placeholders.Bind("key", MakeUnversionedStringValue(keyYson.AsStringBuf())));
    }
    query += " limit 2";
    TSelectRowsOptions options;
    options.Timestamp = transaction->GetStartTimestamp();
    options.PlaceholderValues = placeholders.Build();
    options.InputRowLimit = std::numeric_limits<i64>::max();
    options.OutputRowLimit = 2;
    options.FailOnIncompleteResult = true;
    auto rowset = WaitFor(transaction->SelectRows(query, options))
        .ValueOrThrow()
        .Rowset;
    const auto& rows = rowset->GetRows();
    const auto* missingFields = argument.StreamId ? "key" : argument.Key ? "stream_id"
                                                                         : "stream_id and/or key";

    THROW_ERROR_EXCEPTION_UNLESS(!rows.Empty(), "Failed message does not exist");
    // clang-format off
    THROW_ERROR_EXCEPTION_IF(rows.Size() > 1, "Several failed messages match; specify %v to select one row",
        missingFields)
        .With("computation_id", argument.ComputationId)
        .With("message_id", argument.MessageId);
    // clang-format on

    auto resolved = argument;
    auto row = rows[0];
    resolved.StreamId = TStreamId(FromUnversionedValue<std::string>(row[rowset->GetNameTable()->GetIdOrRegisterName("stream_id")]));
    resolved.Key = ConvertTo<TKey>(FromUnversionedValue<TYsonString>(row[rowset->GetNameTable()->GetIdOrRegisterName("key")]));
    return resolved;
}

std::string ApplyFailedMessageAction(
    const ITransactionPtr& transaction,
    const NYPath::TYPath& pipelinePath,
    const TFailedMessageActionArg& argument,
    bool repair,
    const TComputationStreamSpecStoragePtr& streamSpecs,
    const NQueryClient::IColumnEvaluatorCachePtr& evaluatorCache,
    const NLogging::TLogger& logger)
{
    THROW_ERROR_EXCEPTION_UNLESS(argument.StreamId && argument.Key, "Failed message key must be resolved");
    THROW_ERROR_EXCEPTION_UNLESS(repair == argument.Payload.has_value(), "Repair requires payload; discard does not accept payload");
    THROW_ERROR_EXCEPTION_IF(!repair && argument.EventTimestamp, "Discard does not accept event_timestamp");

    auto names = New<TNameTable>();
    auto keyYson = ConvertToYsonString(argument.Key->Underlying());
    TUnversionedRowsBuilder keyBuilder;
    keyBuilder.AddRow(
        TAnnotatedValue(argument.ComputationId.Underlying(), names->GetIdOrRegisterName("computation_id")),
        TAnnotatedValue(argument.StreamId->Underlying(), names->GetIdOrRegisterName("stream_id")),
        TAnnotatedValue(keyYson, names->GetIdOrRegisterName("key")),
        TAnnotatedValue(argument.MessageId.Underlying(), names->GetIdOrRegisterName("message_id")));
    auto keys = keyBuilder.Build();
    auto failedPath = NYPath::YPathJoin(pipelinePath, FailedMessagesTableName);
    auto repairedPath = NYPath::YPathJoin(pipelinePath, RepairedMessagesTableName);
    auto lookup = [&] (const NYPath::TYPath& path, std::initializer_list<TStringBuf> columns) {
        std::vector<int> columnIds;
        for (const auto& column : columns) {
            columnIds.push_back(names->GetIdOrRegisterName(column));
        }
        TLookupRowsOptions options;
        options.KeepMissingRows = true;
        options.Timestamp = transaction->GetStartTimestamp();
        options.ColumnFilter = TColumnFilter(columnIds);
        return WaitFor(transaction->LookupRows(path, names, keys, options))
            .ValueOrThrow()
            .Rowset;
    };
    auto failedRows = repair
        ? lookup(failedPath, {"replay_status", "replay_action", "stream_spec_id", "event_timestamp", "repair_payload"})
        : lookup(failedPath, {"replay_status", "replay_action"});
    auto failed = failedRows->GetRows()[0];

    THROW_ERROR_EXCEPTION_UNLESS(failed, "Failed message does not exist");

    const auto& failedSchema = failedRows->GetSchema();
    auto status = FromUnversionedValue<std::optional<std::string>>(failed[failedSchema->GetColumnIndexOrThrow("replay_status")]);
    auto action = FromUnversionedValue<std::optional<std::string>>(failed[failedSchema->GetColumnIndexOrThrow("replay_action")]);
    const std::string targetStatus = repair ? "Queued" : "Discarded";
    const std::string targetAction = repair ? "Repair" : "Discard";

    const auto failedReplay = status == "Failed" && action == "Repair";
    THROW_ERROR_EXCEPTION_IF(status && !failedReplay && (status != targetStatus || action != targetAction), "Failed message already has a different or terminal action")
        .With("replay_status", status)
        .With("replay_action", action);
    THROW_ERROR_EXCEPTION_IF(!status && action, "Failed message has an action without a status");

    auto repairedRows = repair
        ? lookup(repairedPath, {"payload", "event_timestamp", "stream_spec_id"})
        : lookup(repairedPath, {"message_id"});
    auto repaired = repairedRows->GetRows()[0];
    std::optional<TPreparedRepair> preparedRepair;
    if (repair) {
        preparedRepair = PrepareRepairedMessage(argument, failedRows, streamSpecs, evaluatorCache, logger);
        if (status == "Queued") {
            ValidateQueuedRepair(*preparedRepair, failedRows, repairedRows);
            return targetStatus;
        }
    } else if (status == "Discarded") {
        THROW_ERROR_EXCEPTION_IF(repaired, "Discarded message has a repair request");

        return targetStatus;
    }

    THROW_ERROR_EXCEPTION_IF(repaired, "Failed message has an orphan repair request");

    TUnversionedRowBuilder auditBuilder;
    for (const auto& value : keys[0]) {
        auditBuilder.AddValue(value);
    }
    auditBuilder.AddValue(MakeUnversionedStringValue(targetAction, names->GetIdOrRegisterName("replay_action")));
    auditBuilder.AddValue(MakeUnversionedStringValue(targetStatus, names->GetIdOrRegisterName("replay_status")));
    auditBuilder.AddValue(MakeUnversionedUint64Value(TInstant::Now().MilliSeconds(), names->GetIdOrRegisterName("action_timestamp")));
    if (preparedRepair) {
        auditBuilder.AddValue(MakeUnversionedStringValue(preparedRepair->Payload, names->GetIdOrRegisterName("repair_payload")));
    }
    auto buffer = New<TRowBuffer>();
    auto audit = buffer->CaptureRow(auditBuilder.GetRow());
    transaction->WriteRows(failedPath, names, MakeSharedRange(std::vector<TUnversionedRow>{audit}, buffer));

    if (preparedRepair) {
        TUnversionedRowBuilder repairedBuilder;
        for (const auto& value : keys[0]) {
            repairedBuilder.AddValue(value);
        }
        repairedBuilder.AddValue(MakeUnversionedStringValue(preparedRepair->Payload, names->GetIdOrRegisterName("payload")));
        repairedBuilder.AddValue(MakeUnversionedUint64Value(preparedRepair->EventTimestamp, names->GetIdOrRegisterName("event_timestamp")));
        repairedBuilder.AddValue(MakeUnversionedInt64Value(preparedRepair->StreamSpecId, names->GetIdOrRegisterName("stream_spec_id")));
        auto row = buffer->CaptureRow(repairedBuilder.GetRow());
        transaction->WriteRows(repairedPath, names, MakeSharedRange(std::vector<TUnversionedRow>{row}, buffer));
    }

    return targetStatus;
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow::NTables
