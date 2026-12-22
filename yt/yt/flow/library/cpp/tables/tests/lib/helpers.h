#pragma once

#include <yt/yt/flow/library/cpp/pipeline_tables/public.h>

#include <yt/yt/flow/library/cpp/tables/public.h>

#include <yt/yt/client/api/client.h>
#include <yt/yt/client/api/transaction.h>

#include <yt/yt/core/ypath/public.h>

namespace NYT::NFlow::NTables::NTesting {

////////////////////////////////////////////////////////////////////////////////

TContextPtr CreateTablesContext(
    const NApi::IClientPtr& client,
    const NYPath::TYPath& pipelinePath,
    const NLogging::TLogger& logger);

//! Creates and mounts table |name| under |pipelinePath| from a catalogue definition.
void CreatePipelineTable(
    const NApi::IClientPtr& client,
    const NYPath::TYPath& pipelinePath,
    TStringBuf name,
    const TPipelineTableDefinition& definition);

void WaitUntilTableMounted(const NApi::IClientPtr& client, const NYPath::TYPath& tablePath);

//! Runs |action| in a tablet transaction and commits it.
template <class TAction>
void CommitTabletTransaction(const NApi::IClientPtr& client, TAction&& action);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow::NTables::NTesting

#define HELPERS_INL_H_
#include "helpers-inl.h"
#undef HELPERS_INL_H_
