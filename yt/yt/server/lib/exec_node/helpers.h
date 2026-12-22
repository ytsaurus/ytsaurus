#pragma once

#include "public.h"

#include <yt/yt/server/lib/scheduler/public.h>

#include <yt/yt/ytlib/chunk_client/public.h>

#include <yt/yt/ytlib/controller_agent/public.h>

#include <yt/yt/client/node_tracker_client/public.h>

#include <yt/yt/core/misc/error.h>

#include <util/generic/hash_set.h>

namespace NYT::NExecNode {

////////////////////////////////////////////////////////////////////////////////

std::string GetRootFSUserDirectory();

const std::string& GetSandboxRelPath(ESandboxKind sandboxKind);

////////////////////////////////////////////////////////////////////////////////

TErrorCode GetDisableErrorCode(
    const TError& error,
    TErrorCode fallbackErrorCode);

////////////////////////////////////////////////////////////////////////////////

NScheduler::EAllocationState JobStateToAllocationState(EJobState jobState);

////////////////////////////////////////////////////////////////////////////////

//! Returns no reason if the error should fail the job rather than abort it.
std::optional<NScheduler::EAbortReason> DeduceJobAbortReason(
    const TError& resultError,
    const TJobCommonConfig& config,
    bool abortJobIfAccountLimitExceeded,
    bool hasFailedChunks);

////////////////////////////////////////////////////////////////////////////////

THashSet<NNodeTrackerClient::TNodeId> CollectLocalInputNodeIds(
    const NControllerAgent::NProto::TJobSpecExt& jobSpecExt,
    const NChunkClient::TDataSourceDirectoryPtr& dataSourceDirectory,
    bool includeHunkChunks);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NExecNode
