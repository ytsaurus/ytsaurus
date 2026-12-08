#pragma once

#include "window_progress_tracker.h"

#include <yt/yt/flow/library/cpp/common/computation_controller.h>

#include <yt/yt/flow/library/cpp/partitioning/public.h>

namespace NYT::NFlow::NController {

////////////////////////////////////////////////////////////////////////////////

struct TCurrentStreamState
{
    bool Empty = true;
    bool Suspended = true;
    bool EmptyOrSuspended = true;

    void Add(const TStreamInflightBounds& bounds);
};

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
    THashMap<TComputationId, THashMap<TStreamId, TCurrentStreamState>> LocalStates;
};

TWindowObservations CollectWindowObservations(
    const TFlowViewPtr& view,
    NPartitioning::TPartitioningCoordinator* coordinator,
    const THashMap<TJobId, TJobStatusPtr>& jobReports);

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
    TSystemTimestamp previousInputWatermark);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow::NController
