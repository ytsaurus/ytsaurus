#pragma once

#include "config.h"

#include <yt/yt/client/api/public.h>
#include <yt/yt/client/api/transaction_client.h>

#include <yt/yt/client/table_client/public.h>

#include <yt/yt/core/ypath/public.h>

#include <functional>
#include <optional>

namespace NYT::NFlow::NAgent {

////////////////////////////////////////////////////////////////////////////////

struct TFlowPipelineMetadata
{
    NYPath::TYPath LivePath;
    i64 PipelineFormatVersion = 0;
    std::optional<std::string> PipelineName;
};

//! Returns true if |error| denies the caller `read` permission on an object.
//! Other authorization failures (e.g. on an RPC proxy role) do not qualify.
bool IsFlowAgentReadDenial(const TError& error);

//! Returns a name table that starts with the (cluster, pipeline_id) key columns of the pipelines table.
NTableClient::TNameTablePtr CreateFlowAgentPipelinesNameTable();

//! Adds the key of the |pipelineId| row of |config|'s cluster to |builder|.
//! The row must use a name table returned by #CreateFlowAgentPipelinesNameTable().
void AddFlowAgentPipelineKey(
    NTableClient::TUnversionedOwningRowBuilder* builder,
    const TFlowAgentConfigPtr& config,
    TStringBuf pipelineId);

//! Calls |onPage| for each page of pipeline ids of |config|'s cluster rows, in key order.
//! Each page reads the latest data.
void ScanFlowAgentPipelineIds(
    const NApi::IClientPtr& client,
    const TFlowAgentConfigPtr& config,
    const std::function<void(const std::vector<std::string>&)>& onPage);

//! Writes |rows| to the pipelines table in one tablet transaction fenced by |leaderTransactionId|.
void WriteFlowAgentPipelineRows(
    const NApi::IClientPtr& client,
    const TFlowAgentConfigPtr& config,
    NTableClient::TNameTablePtr nameTable,
    TSharedRange<NTableClient::TUnversionedRow> rows,
    NTransactionClient::TTransactionId leaderTransactionId);

//! Deletes the rows of |pipelineIds| of |config|'s cluster in one tablet transaction fenced by
//! |leaderTransactionId|.
void DeleteFlowAgentPipelineRows(
    const NApi::IClientPtr& client,
    const TFlowAgentConfigPtr& config,
    const std::vector<std::string>& pipelineIds,
    NTransactionClient::TTransactionId leaderTransactionId);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow::NAgent
