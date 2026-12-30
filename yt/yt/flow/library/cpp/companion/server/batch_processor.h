#pragma once

#include "codec.h"

#include <yt/yt/core/actions/callback.h>

#include <library/cpp/yt/memory/ref.h>

namespace NYT::NFlow::NCompanionServer {

////////////////////////////////////////////////////////////////////////////////

// SDKs may supply custom stream codecs and accept absent event timestamps.
// Keep the original metadata and attachment slices until the SDK decodes its rows.
struct TJobBatchInput
{
    const NProto::NCompanion::TReqProcessBatch& Request;
    const TStreamSpecsPtr& StreamSpecs;
    const std::vector<TSharedRef>& Attachments;
};

struct TJobBatchOutput
{
    std::vector<TOutputGroup> Groups;
    std::vector<NCompanion::TStateHolder<std::string>> InternalStates;
    std::vector<NCompanion::TStateHolder<TPayload>> ExternalStates;
};

// Runs on the host's per-job invoker. The input is borrowed for this call only.
using TJobBatchProcessor = TCallback<void(const TJobBatchInput& input, TJobBatchOutput* output)>;

// Creates the processor owned by one hosted job.
using TJobBatchProcessorFactory = TCallback<TJobBatchProcessor(
    const TJobId& jobId,
    const TComputationId& computationId,
    const NProto::NCompanion::TJobInfo& jobInfo)>;

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow::NCompanionServer
