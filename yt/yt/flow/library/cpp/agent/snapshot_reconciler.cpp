#include "snapshot_reconciler.h"

#include "state.h"

#include <yt/yt/flow/library/cpp/client/public.h>

#include <yt/yt/client/api/client.h>
#include <yt/yt/client/api/table_reader.h>

#include <yt/yt/client/object_client/helpers.h>

#include <yt/yt/client/table_client/helpers.h>
#include <yt/yt/client/table_client/name_table.h>
#include <yt/yt/client/table_client/row_batch.h>
#include <yt/yt/client/table_client/row_buffer.h>

#include <yt/yt/client/ypath/rich.h>

#include <yt/yt/core/concurrency/periodic_executor.h>
#include <yt/yt/core/concurrency/scheduler.h>

#include <yt/yt/core/logging/log.h>

#include <yt/yt/core/ytree/convert.h>
#include <yt/yt/core/ytree/fluent.h>

#include <limits>

namespace NYT::NFlow::NAgent {

using namespace NApi;
using namespace NConcurrency;
using namespace NObjectClient;
using namespace NTableClient;
using namespace NTransactionClient;
using namespace NYPath;
using namespace NYTree;
using namespace NYson;

////////////////////////////////////////////////////////////////////////////////

static const NLogging::TLogger Logger("FlowAgentSnapshotReconciler");

namespace {

constexpr TStringBuf LatestSnapshotExportPath = "//sys/admin/snapshots/snapshot_exports/latest";
constexpr int MaxPipelineNameLength = 512;
constexpr i64 MaxPipelinePathLength = 4_KBs;

struct TCandidate
{
    std::string PipelineId;
    TFlowPipelineMetadata Metadata;
};

std::optional<i64> ParseFormatVersion(const TUnversionedValue& marker)
{
    // Any integer marker identifies a Flow pipeline; polling classifies unsupported versions.
    if (marker.Type == EValueType::Int64) {
        return marker.Data.Int64;
    }
    if (marker.Type == EValueType::Uint64 && marker.Data.Uint64 <= static_cast<ui64>(std::numeric_limits<i64>::max())) {
        return static_cast<i64>(marker.Data.Uint64);
    }
    return std::nullopt;
}

std::vector<TCandidate> ParseCandidates(
    TRange<TUnversionedRow> rows,
    const TNameTablePtr& nameTable,
    THashSet<TObjectId>* seenIds)
{
    auto pipelineIdIndex = nameTable->GetIdOrThrow("id");
    auto livePathIndex = nameTable->GetIdOrThrow("path");
    auto versionIndex = nameTable->GetIdOrThrow("pipeline_format_version");
    auto pipelineNameIndex = nameTable->FindId("pipeline_name");
    auto transactionIndex = nameTable->GetIdOrThrow("cypress_transaction_id");
    auto orphanedIndex = nameTable->GetIdOrThrow("orphaned");

    std::vector<TCandidate> candidates;
    for (const auto& row : rows) {
        auto getValue = [&] (int id) {
            for (const auto& value : row) {
                if (value.Id == id) {
                    return value;
                }
            }
            return MakeUnversionedNullValue(id);
        };
        auto formatVersion = ParseFormatVersion(getValue(versionIndex));
        auto orphaned = getValue(orphanedIndex);
        if (getValue(transactionIndex).Type != EValueType::Null ||
            (orphaned.Type == EValueType::Boolean && orphaned.Data.Boolean) ||
            !formatVersion)
        {
            continue;
        }
        auto pipelineId = getValue(pipelineIdIndex);
        auto path = getValue(livePathIndex);
        TObjectId objectId;
        if (pipelineId.Type != EValueType::String ||
            !TObjectId::FromString(pipelineId.AsStringBuf(), &objectId) ||
            path.Type != EValueType::String ||
            path.Length > MaxPipelinePathLength ||
            !path.AsStringBuf().StartsWith("//") ||
            !seenIds->insert(objectId).second)
        {
            continue;
        }
        TCandidate candidate{
            .PipelineId = ToString(objectId),
            .Metadata = {
                .LivePath = FromUnversionedValue<std::string>(path),
                .PipelineFormatVersion = *formatVersion,
            },
        };
        if (pipelineNameIndex) {
            auto name = getValue(*pipelineNameIndex);
            if (name.Type == EValueType::String && name.Length <= MaxPipelineNameLength) {
                candidate.Metadata.PipelineName = FromUnversionedValue<std::string>(name);
            }
        }
        candidates.push_back(std::move(candidate));
    }
    return candidates;
}

void UpsertCandidates(
    const IClientPtr& client,
    const TFlowAgentConfigPtr& config,
    const std::vector<TCandidate>& candidates,
    bool writePipelineName,
    TTransactionId leaderTransactionId)
{
    if (candidates.empty()) {
        return;
    }

    auto nameTable = CreateFlowAgentPipelinesNameTable();
    auto livePathColumnId = nameTable->RegisterName("live_path");
    auto formatVersionColumnId = nameTable->RegisterName("pipeline_format_version");
    // Without an exported name, omit the column so that the name set by polling survives.
    auto pipelineNameColumnId = writePipelineName
        ? std::make_optional(nameTable->RegisterName("pipeline_name"))
        : std::nullopt;
    auto rowBuffer = New<TRowBuffer>();
    std::vector<TUnversionedRow> rows;
    rows.reserve(candidates.size());
    for (const auto& candidate : candidates) {
        TUnversionedOwningRowBuilder builder;
        AddFlowAgentPipelineKey(&builder, config, candidate.PipelineId);
        builder.AddValue(MakeUnversionedStringValue(candidate.Metadata.LivePath, livePathColumnId));
        builder.AddValue(MakeUnversionedInt64Value(candidate.Metadata.PipelineFormatVersion, formatVersionColumnId));
        if (pipelineNameColumnId) {
            builder.AddValue(candidate.Metadata.PipelineName
                    ? MakeUnversionedStringValue(*candidate.Metadata.PipelineName, *pipelineNameColumnId)
                    : MakeUnversionedNullValue(*pipelineNameColumnId));
        }
        rows.push_back(rowBuffer->CaptureRow(builder.FinishRow()));
    }

    WriteFlowAgentPipelineRows(
        client,
        config,
        std::move(nameTable),
        MakeSharedRange(std::move(rows), std::move(rowBuffer)),
        leaderTransactionId);
}

} // namespace

////////////////////////////////////////////////////////////////////////////////

TFlowAgentSnapshotReconciler::TFlowAgentSnapshotReconciler(
    IInvokerPtr invoker,
    IClientPtr stateClient,
    IClientPtr targetClient,
    TFlowAgentConfigPtr config)
    : StateClient_(std::move(stateClient))
    , TargetClient_(std::move(targetClient))
    , Config_(std::move(config))
    , Executor_(New<TPeriodicExecutor>(
        std::move(invoker),
        BIND(&TFlowAgentSnapshotReconciler::Reconcile, MakeWeak(this)),
        TPeriodicExecutorOptions::WithJitter(Config_->SnapshotPeriod)))
{ }

void TFlowAgentSnapshotReconciler::Start(TTransactionId leaderTransactionId)
{
    {
        auto guard = Guard(Lock_);
        if (Started_) {
            return;
        }
        Started_ = true;
        LeaderTransactionId_ = leaderTransactionId;
    }

    Executor_->Start();
    Executor_->ScheduleOutOfBand();
}

TFuture<void> TFlowAgentSnapshotReconciler::Stop()
{
    {
        auto guard = Guard(Lock_);
        Started_ = false;
    }
    return Executor_->Stop();
}

void TFlowAgentSnapshotReconciler::BuildOrchid(IYsonConsumer* consumer) const
{
    auto guard = Guard(Lock_);
    // clang-format off
    BuildYsonFluently(consumer)
        .BeginMap()
            .Item("running_under_leader").Value(Started_)
            .Item("last_pass_at").Value(LastPassAt_)
            .Item("last_error").Value(CurrentError_)
        .EndMap();
    // clang-format on
}

void TFlowAgentSnapshotReconciler::Reconcile()
{
    TTransactionId leaderTransactionId;
    {
        auto guard = Guard(Lock_);
        if (!Started_) {
            return;
        }
        leaderTransactionId = LeaderTransactionId_;
    }

    try {
        ReconcileOnce(leaderTransactionId);
        {
            auto guard = Guard(Lock_);
            LastPassAt_ = TInstant::Now();
            CurrentError_ = TError();
        }

        YT_TLOG_INFO("Flow snapshot discovery pass completed");
    } catch (const std::exception& ex) {
        {
            auto guard = Guard(Lock_);
            CurrentError_ = TError(ex).Truncate();
        }

        YT_TLOG_ERROR("Flow snapshot discovery pass failed")
            .With(ex);
    }
}

void TFlowAgentSnapshotReconciler::ReconcileOnce(TTransactionId leaderTransactionId)
{
    TGetNodeOptions getOptions;
    getOptions.Timeout = TDuration::Seconds(30);
    getOptions.ReadFrom = EMasterChannelKind::Leader;
    auto snapshotObjectId = ConvertTo<TObjectId>(WaitFor(TargetClient_->GetNode(
        Format("%v/@id", LatestSnapshotExportPath),
        getOptions))
            .ValueOrThrow());
    {
        auto guard = Guard(Lock_);
        if (LastSnapshotId_ == snapshotObjectId) {
            return;
        }
    }
    auto path = TRichYPath(FromObjectId(snapshotObjectId));
    std::vector<std::string> columns{
        "id",
        "path",
        "pipeline_format_version",
        "cypress_transaction_id",
        "orphaned",
        "pipeline_name",
    };
    path.SetColumns(columns);
    auto reader = WaitFor(TargetClient_->CreateTableReader(path))
        .ValueOrThrow();
    const auto& schema = reader->GetTableSchema();
    bool hasPipelineName = schema->FindColumn("pipeline_name");
    if (!hasPipelineName) {
        columns.pop_back();
    }
    const auto& nameTable = reader->GetNameTable();
    for (const auto& column : columns) {
        schema->GetColumnIndexOrThrow(column);
        nameTable->GetIdOrRegisterName(column);
    }
    THashSet<TObjectId> seenIds;
    while (auto batch = ReadRowBatch(reader, TRowBatchReadOptions{.MaxRowsPerRead = Config_->ScanBatchSize})) {
        auto candidates = ParseCandidates(batch->MaterializeRows(), nameTable, &seenIds);
        UpsertCandidates(StateClient_, Config_, candidates, hasPipelineName, leaderTransactionId);
    }

    // The export is the only source of rows, so a row absent from it is no longer a pipeline.
    ScanFlowAgentPipelineIds(StateClient_, Config_, [&] (const std::vector<std::string>& pipelineIds) {
        std::vector<std::string> absentIds;
        for (const auto& pipelineId : pipelineIds) {
            TObjectId objectId;
            if (!TObjectId::FromString(pipelineId, &objectId) || !seenIds.contains(objectId)) {
                absentIds.push_back(pipelineId);
            }
        }
        if (!absentIds.empty()) {
            DeleteFlowAgentPipelineRows(StateClient_, Config_, absentIds, leaderTransactionId);

            YT_TLOG_INFO("Deleted Flow pipelines absent from the snapshot export from the inventory table")
                .With("Count", absentIds.size());
        }
    });

    auto guard = Guard(Lock_);
    LastSnapshotId_ = snapshotObjectId;
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow::NAgent
