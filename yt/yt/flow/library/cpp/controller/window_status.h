#pragma once

#include "window_progress_tracker.h"

#include <yt/yt/flow/library/cpp/common/computation_controller.h>

#include <yt/yt/flow/library/cpp/partitioning/public.h>

namespace NYT::NFlow::NController {

////////////////////////////////////////////////////////////////////////////////

struct TPartitionProgressReports
{
    //! A completed partition is present with a null report.
    THashMap<TPartitionId, TJobStatusPtr> Current;
    THashMap<TStreamId, TFutureStreamInflight> Future;
    THashSet<TKey> ReadAlignmentExcludedKeys;
};

struct TWindowObservations
{
    THashMap<TComputationId, TComputationProgressObservation> Computations;
    THashMap<TComputationId, TPartitionProgressReports> PartitionReports;
    //! Fresh bounds still constrain drain when the sampled reports are reused on retry.
    THashMap<TComputationId, TStreamBoundsMap> LocalBounds;
};

TWindowObservations CollectWindowObservations(
    const TFlowViewPtr& view,
    NPartitioning::TPartitioningCoordinator* coordinator,
    const THashMap<TJobId, TJobStatusPtr>& jobReports,
    const IInvokerPtr& scanInvoker = nullptr);

bool HasSameProgressCoverage(
    const TComputationProgressObservation& sampled,
    const TComputationProgressObservation& fresh);

std::optional<TSystemTimestamp> GetWindowReadAlignmentWatermark(
    const TFlowViewPtr& view,
    const TComputationSpecPtr& spec,
    const TPartitionProgressReports& reports);

void FinalizeWindowStatus(
    const TFlowViewPtr& view,
    const TWindowObservations& observations,
    const TWindowProgressResult& result,
    const TPipelineStatusPtr& previous,
    const IInvokerPtr& scanInvoker = nullptr);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow::NController
