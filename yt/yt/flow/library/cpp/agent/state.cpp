#include "state.h"

#include <yt/yt/client/api/client.h>
#include <yt/yt/client/api/rowset.h>
#include <yt/yt/client/api/transaction.h>

#include <yt/yt/client/security_client/public.h>

#include <yt/yt/client/table_client/helpers.h>
#include <yt/yt/client/table_client/name_table.h>
#include <yt/yt/client/table_client/row_base.h>
#include <yt/yt/client/table_client/row_buffer.h>
#include <yt/yt/client/table_client/schema.h>
#include <yt/yt/client/table_client/unversioned_row.h>

#include <yt/yt/core/concurrency/scheduler.h>

#include <yt/yt/core/ytree/fluent.h>
#include <yt/yt/core/ytree/permission.h>

namespace NYT::NFlow::NAgent {

using namespace NApi;
using namespace NConcurrency;
using namespace NTableClient;
using namespace NYTree;

////////////////////////////////////////////////////////////////////////////////

namespace {

constexpr int ClusterColumnId = 0;
constexpr int PipelineIdColumnId = 1;

ITransactionPtr StartPipelinesTableTransaction(
    const IClientPtr& client,
    NTransactionClient::TTransactionId leaderTransactionId)
{
    return WaitFor(client->StartTransaction(
        NTransactionClient::ETransactionType::Tablet,
        TTransactionStartOptions{
            .PrerequisiteTransactionIds = {leaderTransactionId},
        }))
        .ValueOrThrow();
}

std::vector<std::string> ParsePipelineIds(const IUnversionedRowsetPtr& rowset)
{
    auto pipelineIdIndex = rowset->GetSchema()->GetColumnIndexOrThrow("pipeline_id");
    std::vector<std::string> pipelineIds;
    pipelineIds.reserve(rowset->GetRows().Size());
    for (const auto& row : rowset->GetRows()) {
        pipelineIds.push_back(FromUnversionedValue<std::string>(row[pipelineIdIndex]));
    }
    return pipelineIds;
}

} // namespace

////////////////////////////////////////////////////////////////////////////////

bool IsFlowAgentReadDenial(const TError& error)
{
    return error.FindMatching([] (const TError& candidate) {
                    if (candidate.GetCode() != NSecurityClient::EErrorCode::AuthorizationError) {
                        return false;
                    }
                    try {
                        return candidate.Attributes().Find<EPermission>("permission") == EPermission::Read;
                    } catch (const std::exception&) {
                        return false;
                    }
                })
        .has_value();
}

TNameTablePtr CreateFlowAgentPipelinesNameTable()
{
    auto nameTable = New<TNameTable>();

    YT_VERIFY(nameTable->RegisterName("cluster") == ClusterColumnId);
    YT_VERIFY(nameTable->RegisterName("pipeline_id") == PipelineIdColumnId);

    return nameTable;
}

void AddFlowAgentPipelineKey(
    TUnversionedOwningRowBuilder* builder,
    const TFlowAgentConfigPtr& config,
    TStringBuf pipelineId)
{
    builder->AddValue(MakeUnversionedStringValue(config->Cluster, ClusterColumnId));
    builder->AddValue(MakeUnversionedStringValue(pipelineId, PipelineIdColumnId));
}

void ScanFlowAgentPipelineIds(
    const IClientPtr& client,
    const TFlowAgentConfigPtr& config,
    const std::function<void(const std::vector<std::string>&)>& onPage)
{
    // The scan ends because the cursor makes strict progress over a finite table.
    std::optional<std::string> lastPipelineId;
    while (true) {
        // A scan may outlive the retained timestamp range of the table, so each page reads the latest data.
        TSelectRowsOptions options;
        // clang-format off
        options.PlaceholderValues = BuildYsonStringFluently()
            .BeginMap()
                .Item("cluster").Value(config->Cluster)
                .OptionalItem("last_pipeline_id", lastPipelineId)
            .EndMap();
        // clang-format on
        auto query = Format("pipeline_id from [%v] where cluster = {cluster} %v order by pipeline_id limit %v",
            config->PipelinesTablePath,
            lastPipelineId ? "and pipeline_id > {last_pipeline_id}" : "",
            config->ScanBatchSize);
        auto result = WaitFor(client->SelectRows(query, options))
            .ValueOrThrow();
        THROW_ERROR_EXCEPTION_IF(
            result.Statistics.IncompleteInput || result.Statistics.IncompleteOutput,
            "Incomplete result while scanning the Flow agent pipelines table");

        auto pipelineIds = ParsePipelineIds(result.Rowset);
        for (const auto& pipelineId : pipelineIds) {
            THROW_ERROR_EXCEPTION_IF(
                lastPipelineId && pipelineId <= *lastPipelineId,
                "Flow agent pipelines table scan did not make strict progress");
            lastPipelineId = pipelineId;
        }

        onPage(pipelineIds);

        if (std::ssize(pipelineIds) < config->ScanBatchSize) {
            return;
        }
    }
}

void WriteFlowAgentPipelineRows(
    const IClientPtr& client,
    const TFlowAgentConfigPtr& config,
    TNameTablePtr nameTable,
    TSharedRange<TUnversionedRow> rows,
    NTransactionClient::TTransactionId leaderTransactionId)
{
    auto transaction = StartPipelinesTableTransaction(client, leaderTransactionId);
    transaction->WriteRows(
        config->PipelinesTablePath,
        std::move(nameTable),
        std::move(rows),
        {.AllowMissingKeyColumns = true});
    WaitFor(transaction->Commit())
        .ThrowOnError();
}

void DeleteFlowAgentPipelineRows(
    const IClientPtr& client,
    const TFlowAgentConfigPtr& config,
    const std::vector<std::string>& pipelineIds,
    NTransactionClient::TTransactionId leaderTransactionId)
{
    auto rowBuffer = New<TRowBuffer>();
    std::vector<TLegacyKey> keys;
    keys.reserve(pipelineIds.size());
    for (const auto& pipelineId : pipelineIds) {
        TUnversionedOwningRowBuilder builder;
        AddFlowAgentPipelineKey(&builder, config, pipelineId);
        keys.push_back(rowBuffer->CaptureRow(builder.FinishRow()));
    }

    auto transaction = StartPipelinesTableTransaction(client, leaderTransactionId);
    transaction->DeleteRows(
        config->PipelinesTablePath,
        CreateFlowAgentPipelinesNameTable(),
        MakeSharedRange(std::move(keys), std::move(rowBuffer)));
    WaitFor(transaction->Commit())
        .ThrowOnError();
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow::NAgent
