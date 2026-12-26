#include "handler_base.h"

#include "config.h"
#include "helpers.h"
#include "profiler.h"

#include <yt/yt/ytlib/query_tracker_client/records/query.record.h>

#include <yt/yt/client/api/client.h>
#include <yt/yt/client/api/transaction.h>

#include <yt/yt/client/table_client/row_buffer.h>

#include <yt/yt/client/table_client/record_helpers.h>
#include <yt/yt/client/table_client/wire_protocol.h>

#include <yt/yt/client/chunk_client/data_statistics.h>

#include <yt/yt/core/yson/string.h>

#include <yt/yt/core/ytree/convert.h>

#include <library/cpp/iterator/functools.h>

namespace NYT::NQueryTracker {

using namespace NApi;
using namespace NTransactionClient;
using namespace NLogging;
using namespace NConcurrency;
using namespace NQueryTrackerClient;
using namespace NQueryTrackerClient::NRecords;
using namespace NTableClient;
using namespace NFuncTools;
using namespace NYson;
using namespace NYTree;
using namespace NChunkClient::NProto;

////////////////////////////////////////////////////////////////////////////////

static TLogger Logger("QueryHandler");

////////////////////////////////////////////////////////////////////////////////

namespace NDetail {

////////////////////////////////////////////////////////////////////////////////

TSharedRef TruncateRowset(TSharedRange<NTableClient::TUnversionedRow>& rows)
{
    if (rows.Empty()) {
        return TSharedRef::MakeEmpty();
    }

    auto baseWeight = GetUnversionedRowByteSize(rows.Size());

    // Wire format doesn't provide result size before serializing, so we have to make some estimations and verify them.
    i64 estimationThresholds[] = {MaxStringValueLength, MaxStringValueLength - 1_MB, 1_MB, (i64)baseWeight + (i64)GetDataWeight(rows[0])};
    for (auto threshold : estimationThresholds) {
        auto weight = baseWeight;
        i64 rowCount = 0;
        for (const auto& row : rows) {
            if (weight + GetDataWeight(row) <= (size_t)threshold) {
                rowCount++;
                weight += GetDataWeight(row);
            } else {
                break;
            }
        }

        auto writer = CreateWireProtocolWriter();
        writer->WriteSchemafulRowset(rows.Slice(0, rowCount));
        auto refs = writer->Finish();
        struct THandlerTag { };
        auto truncatedRowset = MergeRefsToRef<THandlerTag>(refs);
        if (truncatedRowset.Size() <= MaxStringValueLength) {
            return truncatedRowset;
        }
    }

    return TSharedRef::MakeEmpty();
}

void ProcessRowset(TFinishedQueryResultPartial& newRecord, TWireRowset wireSchemaAndSchemafulRowset, i64 ValueLengthLimit)
{
    try {
        YT_TLOG_DEBUG("Processing wire rowset");
        // Process schema.
        YT_TLOG_DEBUG("Reading schema");
        TWireProtocolOptions readerOptions;
        readerOptions.MaxStringValueLength = ValueLengthLimit;
        readerOptions.MaxAnyValueLength = ValueLengthLimit;
        readerOptions.MaxCompositeValueLength = ValueLengthLimit;
        auto reader = CreateWireProtocolReader(wireSchemaAndSchemafulRowset.Rowset, TRowBufferPtr(), readerOptions);
        auto schema = reader->ReadTableSchema();
        auto schemaNode = ConvertToNode(schema);
        // Values in tables cannot have top-level attributes, but we do not need them anyway.
        schemaNode->MutableAttributes()->Clear();
        newRecord.Schema = ConvertToYsonString(schemaNode);

        // Process schemaful rowset.
        YT_TLOG_DEBUG("Reading schemaful rowset");
        auto rowset = reader->Slice(reader->GetCurrent(), reader->GetEnd());
        auto schemaData = IWireProtocolReader::GetSchemaData(schema);
        TSharedRange<NTableClient::TUnversionedRow> rows;
        try {
            rows = reader->ReadSchemafulRowset(schemaData, /*captureValues*/ false);
        } catch (const std::exception& ex) {
            THROW_ERROR_EXCEPTION("Failed to read resulting rowset. Try using INSERT INTO to save result").With(ex);
        }
        TDataStatistics dataStatistics;
        dataStatistics.set_row_count(rows.size());
        dataStatistics.set_data_weight(GetDataWeight(rows));
        newRecord.DataStatistics = ConvertToYsonString(dataStatistics);
        newRecord.IsTruncated = wireSchemaAndSchemafulRowset.IsTruncated;
        if (wireSchemaAndSchemafulRowset.FullResult) {
            newRecord.FullResult = wireSchemaAndSchemafulRowset.FullResult;
        }
        if (rowset.Size() <= MaxStringValueLength) {
            // Fast path. Copy full rowset.
            YT_TLOG_DEBUG("Copying full rowset")
                .With("Size", rowset.Size());
            newRecord.Error = TError();
            newRecord.Rowset = TString(rowset.ToStringBuf());
        } else {
            // Slow path. Truncate rowset.
            YT_TLOG_DEBUG("Truncating rowset")
                .With("Size", rowset.Size());
            newRecord.IsTruncated = true;
            auto truncatedRowset = TruncateRowset(rows);
            YT_TLOG_DEBUG("Copying truncated rowset")
                .With("Size", truncatedRowset.Size());
            newRecord.Error = TError();
            newRecord.Rowset = TString(truncatedRowset.ToStringBuf());
        }
    } catch (const std::exception& ex) {
        YT_TLOG_WARNING("Failed to save rowset")
            .With(ex);
        newRecord.Schema = ConvertToYsonString(TString());
        newRecord.DataStatistics = ConvertToYsonString(TDataStatistics());
        newRecord.IsTruncated = true;
        newRecord.Error = TError("Failed to save rowset").With(ex);
        newRecord.Rowset = TString();
    }
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NDetail

////////////////////////////////////////////////////////////////////////////////

TQueryHandlerBase::TQueryHandlerBase(
    const IClientPtr& stateClient,
    const NYPath::TYPath& stateRoot,
    const IInvokerPtr controlInvoker,
    const TEngineConfigBasePtr& config,
    const NQueryTrackerClient::NRecords::TActiveQuery& activeQuery)
    : StateClient_(stateClient)
    , StateRoot_(stateRoot)
    , ControlInvoker_(std::move(controlInvoker))
    , Config_(config)
    , Query_(activeQuery.Query)
    , QueryId_(activeQuery.Key.QueryId)
    , Incarnation_(activeQuery.Incarnation)
    , User_(activeQuery.User)
    , Engine_(activeQuery.Engine)
    , AccessControlObjects_(activeQuery.AccessControlObjects)
    , SettingsNode_(ConvertToNode(activeQuery.Settings))
    , IsIndexed_(activeQuery.IsIndexed)
    , AcquisitionTime_(TInstant::Now())
    , Logger(NQueryTracker::Logger()
        .WithTag("QueryId", activeQuery.Key.QueryId)
        .WithTag("Engine", activeQuery.Engine))
    , ProgressWriter_(New<TPeriodicExecutor>(
        ControlInvoker_,
        BIND([weakThis = MakeWeak(this)] {
            if (auto self = weakThis.Lock()) {
                self->TryWriteProgress();
            }
        }),
        Config_->QueryProgressWritePeriod))
{
    YT_TLOG_INFO("Query handler instantiated");
}

void TQueryHandlerBase::StartProgressWriter()
{
    YT_TLOG_INFO("Starting progress writer");
    ProgressWriter_->Start();
}

TFuture<void> TQueryHandlerBase::StopProgressWriter()
{
    YT_TLOG_INFO("Stopping progress writer");
    return ProgressWriter_->Stop();
}

std::pair<ITransactionPtr, TActiveQuery> TQueryHandlerBase::StartIncarnationTransaction(EQueryState previousState) const
{
    YT_TLOG_DEBUG("Starting incarnation transaction");
    auto transaction = WaitFor(StateClient_->StartTransaction(ETransactionType::Tablet))
        .ValueOrThrow();
    TLookupRowsOptions options;
    options.Timestamp = transaction->GetStartTimestamp();
    const auto& idMapping = TActiveQueryDescriptor::Get()->GetIdMapping();
    options.ColumnFilter = {
        idMapping.AssignedTracker,
        idMapping.Engine,
        idMapping.Incarnation,
        idMapping.StartTime,
        idMapping.State,
        idMapping.Annotations,
        idMapping.IsIndexed,
    };
    options.KeepMissingRows = true;
    TActiveQueryKey key{.QueryId = QueryId_};
    auto rowBuffer = New<TRowBuffer>();
    std::vector keys{
        key.ToKey(rowBuffer),
    };
    auto rowset = WaitFor(StateClient_->LookupRows(
        StateRoot_ + "/active_queries",
        TActiveQueryDescriptor::Get()->GetNameTable(),
        MakeSharedRange(std::move(keys), std::move(rowBuffer)),
        options))
        .ValueOrThrow()
        .Rowset;
    auto optionalRecords = ToOptionalRecords<TActiveQuery>(rowset);
    YT_VERIFY(optionalRecords.size() == 1);
    if (!optionalRecords[0]) {
        THROW_ERROR_EXCEPTION(
            NQueryTrackerClient::EErrorCode::IncarnationMismatch,
            "Query %v record is missing",
            QueryId_);
    }
    if (optionalRecords[0]->Incarnation != Incarnation_) {
        THROW_ERROR_EXCEPTION(
            NQueryTrackerClient::EErrorCode::IncarnationMismatch,
            "Query %v incarnation mismatch: expected %v, actual %v",
            QueryId_,
            Incarnation_,
            optionalRecords[0]->Incarnation);
    }
    if (optionalRecords[0]->State != previousState) {
        THROW_ERROR_EXCEPTION(
            NQueryTrackerClient::EErrorCode::StateMismatch,
            "Query %v is not in state %Qlv, actual state is %Qlv",
            QueryId_,
            previousState,
            optionalRecords[0]->State);
    }
    YT_TLOG_DEBUG("Incarnation transaction started")
        .With("TransactionId", transaction->GetId());
    return {transaction, *optionalRecords[0]};
}

void TQueryHandlerBase::OnProgress(TYsonString progress, std::optional<TError> issues)
{
    YT_TLOG_DEBUG("Query progress received")
        .With("ProgressBytes", progress.AsStringBuf().size())
        .With("HasIssues", issues.has_value());

    auto guard = Guard(ProgressSpinLock_);
    std::swap(Progress_, progress);
    if (issues) {
        Issues_ = std::move(issues);
    }
    ProgressVersion_++;
}

void TQueryHandlerBase::OnQueryFailed(const TError& error, std::optional<TError> issues)
{
    YT_TLOG_INFO("Query failed")
        .With(error);

    if (!issues) {
        auto guard = Guard(ProgressSpinLock_);
        issues = Issues_ ? error.With(*Issues_) : error;
    }

    while (true) {
        if (TryWriteQueryState(EQueryState::Failing, EQueryState::Running, error, {}, issues)) {
            break;
        }
        TDelayedExecutor::WaitForDuration(Config_->QueryStateWriteBackoff);
    }
}

void TQueryHandlerBase::OnQueryStarted()
{
    YT_TLOG_INFO("Query started");

    while (true) {
        if (TryWriteQueryState(EQueryState::Running, EQueryState::Pending, {}, {}, std::nullopt)) {
            break;
        }
        TDelayedExecutor::WaitForDuration(Config_->QueryStateWriteBackoff);
    }
}

void TQueryHandlerBase::OnQueryStarted(std::optional<std::string> assignedEngine)
{
    AssignedEngine_ = assignedEngine;
    OnQueryStarted();
}

void TQueryHandlerBase::OnQueryThrottled()
{
    YT_TLOG_INFO("Query throttled");

    while (true) {
        if (TryWriteQueryState(EQueryState::Pending, EQueryState::Running, {}, {}, std::nullopt)) {
            break;
        }
        TDelayedExecutor::WaitForDuration(Config_->QueryStateWriteBackoff);
    }
}

void TQueryHandlerBase::OnQueryCompleted(const std::vector<TErrorOr<TRowset>>& rowsetOrErrors)
{
    std::vector<TQueryResultData> results;
    for (const auto& rowsetOrError : rowsetOrErrors) {
        if (rowsetOrError.IsOK()) {
            const auto& rowset = rowsetOrError.Value().Rowset;
            auto writer = CreateWireProtocolWriter();
            writer->WriteTableSchema(*rowset->GetSchema());
            writer->WriteSchemafulRowset(rowset->GetRows());
            auto refs = writer->Finish();
            struct THandlerTag { };
            auto wireRowset = MergeRefsToRef<THandlerTag>(refs);
            results.push_back({
                .WireRowset = TWireRowset{
                    .Rowset = std::move(wireRowset),
                    .IsTruncated = rowsetOrError.Value().IsTruncated,
                    .FullResult = rowsetOrError.Value().FullResult,
                },
            });
        } else {
            results.push_back({.WireRowset = static_cast<TError>(rowsetOrError)});
        }
    }
    OnQueryCompletedWire(results, std::nullopt);
}

void TQueryHandlerBase::OnQueryCompletedWire(
    const std::vector<TQueryResultData>& results,
    std::optional<TError> issues)
{
    YT_TLOG_INFO("Query completed")
        .With("ResultCount", results.size());
    for (const auto& [index, result] : Enumerate(results)) {
        const auto& wireRowsetOrError = result.WireRowset;
        if (wireRowsetOrError.IsOK()) {
            YT_TLOG_DEBUG("Result rowset")
                .With("Index", index)
                .With("WireRowsetBytes", wireRowsetOrError.Value().Rowset.size());
        } else {
            YT_TLOG_DEBUG("Result error")
                .With("Index", index)
                .With(static_cast<TError>(wireRowsetOrError));
        }
    }

    while (true) {
        if (TryWriteQueryState(EQueryState::Completing, EQueryState::Running, {}, results, issues)) {
            break;
        }
        TDelayedExecutor::WaitForDuration(Config_->QueryStateWriteBackoff);
    }
}

void TQueryHandlerBase::WriteProgress()
{
    YT_TLOG_DEBUG("Writing query progress");

    while (true) {
        if (TryWriteProgress()) {
            break;
        }
        TDelayedExecutor::WaitForDuration(Config_->QueryStateWriteBackoff);
    }
}

bool TQueryHandlerBase::TryWriteProgress()
{
    TYsonString progress;
    std::optional<TError> issues;
    int progressVersion;
    {
        auto guard = Guard(ProgressSpinLock_);
        if (LastSavedProgressVersion_ == ProgressVersion_) {
            return true;
        }
        progress = Progress_;
        issues = Issues_;
        progressVersion = ProgressVersion_;
    }

    YT_TLOG_DEBUG("Trying to save progress")
        .With("Version", progressVersion);
    try {
        auto transaction = StartIncarnationTransaction().first;
        auto rowBuffer = New<TRowBuffer>();
        {
            TActiveQueryPartial newRecord{
                .Key = {.QueryId = QueryId_},
                .Progress = Compress(progress.ToString(), MaxDyntableStringSize),
            };
            if (issues) {
                newRecord.Issues = std::move(*issues);
            }
            std::vector newRows{
                newRecord.ToUnversionedRow(rowBuffer, TActiveQueryDescriptor::Get()->GetPartialIdMapping()),
            };
            transaction->WriteRows(
                StateRoot_ + "/active_queries",
                TActiveQueryDescriptor::Get()->GetNameTable(),
                MakeSharedRange(std::move(newRows), rowBuffer));
        }
        WaitFor(transaction->Commit())
            .ThrowOnError();

        LastSavedProgressVersion_ = progressVersion;

        YT_TLOG_DEBUG("Query progress written");
    } catch (const std::exception& ex) {
        return OnProgressWriteFailed(ex);
    }

    return true;
}

bool TQueryHandlerBase::OnProgressWriteFailed(const std::exception& ex)
{
    if (const auto* errorException = dynamic_cast<const TErrorException*>(&ex)) {
        if (errorException->Error().FindMatching(NQueryTrackerClient::EErrorCode::IncarnationMismatch)) {
            YT_TLOG_INFO("Stopping trying to write query progress due to incarnation mismatch")
                .With(ex);
            Detach();
            return true;
        }
    }
    YT_TLOG_ERROR("Failed to write query progress")
        .With(ex);
    return false;
}

bool TQueryHandlerBase::TryWriteQueryState(
    EQueryState state,
    EQueryState previousState,
    const TError& error,
    const std::vector<TQueryResultData>& results,
    std::optional<TError> issues)
{
    try {
        YT_TLOG_INFO("Writing query state")
            .With("State", state)
            .With("PreviousState", previousState);
        ITransactionPtr transaction;
        TActiveQuery record;
        std::tie(transaction, record) = StartIncarnationTransaction(previousState);

        auto now = TInstant::Now();
        auto rowBuffer = New<TRowBuffer>();
        {
            if (!issues) {
                auto guard = Guard(ProgressSpinLock_);
                issues = Issues_;
            }
            TActiveQueryPartial newRecord{
                .Key = {.QueryId = QueryId_},
                .State = state,
                .Progress = Compress(Progress_.ToString(), MaxDyntableStringSize),
                .Error = error,
            };
            if (issues) {
                newRecord.Issues = std::move(*issues);
            }
            if (state == EQueryState::Completing || state == EQueryState::Failing) {
                newRecord.FinishTime = now;
                newRecord.ResultCount = results.size();
            }
            if (state == EQueryState::Running) {
                newRecord.ExecutionStartTime = now;
            }
            if (AssignedEngine_.has_value()) {
                newRecord.Annotations = SetYsonAttribute(record.Annotations, "assigned_engine", ConvertToYsonString(AssignedEngine_.value()));
                AssignedEngine_.reset();
            }

            std::vector newRows{
                newRecord.ToUnversionedRow(rowBuffer, TActiveQueryDescriptor::Get()->GetPartialIdMapping()),
            };
            YT_TLOG_DEBUG("Writing active query state")
                .With("FinishTime", newRecord.FinishTime)
                .With("ResultCount", newRecord.ResultCount);
            transaction->WriteRows(
                StateRoot_ + "/active_queries",
                TActiveQueryDescriptor::Get()->GetNameTable(),
                MakeSharedRange(std::move(newRows), rowBuffer));
        }
        {
            std::vector<TUnversionedRow> newRows;
            for (const auto& [index, result] : Enumerate(results)) {
                const auto& wireRowsetOrError = result.WireRowset;
                TFinishedQueryResultPartial newRecord{
                    .Key = {
                        .QueryId = QueryId_,
                        .Index = i64(index),
                    },
                    .IsRawTruncated = result.IsRawTruncated,
                };
                if (!record.IsIndexed) {
                    if (auto ttl = Config_->NotIndexedQueriesTtl) {
                        newRecord.Ttl = ttl->MilliSeconds();
                    }
                }
                if (wireRowsetOrError.IsOK()) {
                    NDetail::ProcessRowset(newRecord, wireRowsetOrError.Value(), Config_->ResultingRowsetValueLengthLimit);
                } else {
                    newRecord.Error = static_cast<TError>(wireRowsetOrError);
                    newRecord.DataStatistics = ConvertToYsonString(TDataStatistics());
                }
                if (result.RawResult) {
                    newRecord.RawResult = result.RawResult.ToString();
                }
                YT_TLOG_DEBUG("Writing finished query result")
                    .With("Index", index)
                    .With("ErrorMessageSize", newRecord.Error ? newRecord.Error->GetMessage().size() : 0)
                    .With("RowsetSize", newRecord.Rowset && *newRecord.Rowset ? (**newRecord.Rowset).size() : 0);
                newRows.push_back(newRecord.ToUnversionedRow(rowBuffer, TFinishedQueryResultDescriptor::Get()->GetPartialIdMapping()));
            }
            YT_TLOG_INFO("Writing finished query result");
            transaction->WriteRows(
                StateRoot_ + "/finished_query_results",
                TFinishedQueryResultDescriptor::Get()->GetNameTable(),
                MakeSharedRange(std::move(newRows), rowBuffer));
        }
        WaitFor(transaction->Commit())
            .ThrowOnError();

        StateTimes_[previousState] += now - LastStateChange_.value_or(AcquisitionTime_);
        LastStateChange_ = now;

        for (auto& [state, time] : StateTimes_) {
            // Save profile counter.
            auto& stateTimeGauge = GetOrCreateProfilingCounter<TStateTimeProfilingCounter>(
                QueryTrackerProfiler,
                ProfilingTagsFromActiveQueryRecord(record))->StateTime;
            stateTimeGauge.Update(time);
        }

        YT_TLOG_INFO("Query state written")
            .With("State", state);
        return true;
    } catch (const std::exception& ex) {
        if (const auto* errorException = dynamic_cast<const TErrorException*>(&ex)) {
            if (errorException->Error().FindMatching(NQueryTrackerClient::EErrorCode::IncarnationMismatch)) {
                YT_TLOG_INFO("Stopping trying to write query state due to incarnation mismatch")
                    .With(ex);
                return true;
            }
        }
        YT_TLOG_ERROR("Failed to write query state, backing off")
            .With(ex);
        return false;
    }
}

TYsonString TQueryHandlerBase::SetYsonAttribute(const TYsonString& to, const std::string& key, const TYsonString& value)
{
    auto map = ConvertToNode(to)->AsMap();
    map->RemoveChild(key);
    map->AddChild(key, ConvertToNode(value));
    return ConvertToYsonString(map);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NQueryTracker
