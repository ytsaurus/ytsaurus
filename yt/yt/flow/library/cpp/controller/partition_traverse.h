#pragma once

#include "source_traverse.h"

namespace NYT::NFlow::NPartitioning {

struct TSourceProgress;

} // namespace NYT::NFlow::NPartitioning

namespace NYT::NFlow::NController {

////////////////////////////////////////////////////////////////////////////////

struct TPartitionTraverseResult
{
    TNodeTraverseDataPtr AcceptedTraverseData;
    THashMap<TStreamId, TStreamTraverseDataMetricsPtr> StreamMetrics;
    std::optional<TSystemTimestamp> ReadAlignmentEventWatermark;
    TSourceWatermarkPolicyResult SourcePolicy;
};

TPartitionTraverseResult AggregatePartitionTraverse(
    const TComputationId& computationId,
    const THashMap<TPartitionId, TNodeTraverseDataPtr>& traverseData,
    const TNodeTraverseDataPtr& currentTraverseData,
    const TFlowViewPtr& flowView,
    const NPartitioning::TSourceProgress& sourceProgress);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow::NController
