#pragma once

#include <yt/yt/flow/library/cpp/common/public.h>

#include <yt/yt/library/profiling/sensor.h>

namespace NYT::NFlow::NController {

////////////////////////////////////////////////////////////////////////////////

class TComputationDurationMetrics
{
public:
    TComputationDurationMetrics(const NProfiling::TProfiler& profiler, const TComputationId& computationId);

    void Apply(TDuration batchDuration, double avgEpochDuration, double maxEpochDuration);

private:
    NProfiling::TGauge BatchDurationGauge_;
    NProfiling::TGauge PartitionEpochDurationAvgGauge_;
    NProfiling::TGauge PartitionEpochDurationMaxGauge_;
};

void UpdateComputationDurationMetrics(
    THashMap<TComputationId, TComputationDurationMetrics>* metrics,
    const TFlowViewPtr& flowView,
    TInstant minJobStatusUpdateTime,
    const NProfiling::TProfiler& profiler);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow::NController
