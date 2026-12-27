#include "computation_duration_metrics.h"

#include <yt/yt/flow/library/cpp/common/computation_statistics.h>
#include <yt/yt/flow/library/cpp/common/flow_view.h>
#include <yt/yt/flow/library/cpp/common/spec.h>
#include <yt/yt/flow/library/cpp/common/traverse.h>

#include <yt/yt/core/misc/collection_helpers.h>

namespace NYT::NFlow::NController {
namespace {

////////////////////////////////////////////////////////////////////////////////

struct TEpochDurationAggregate
{
    TDuration Total;
    TDuration Max;
    i64 Count = 0;
};

THashMap<TComputationId, TEpochDurationAggregate> CollectEpochDurations(
    const TFlowViewPtr& flowView,
    TInstant minJobStatusUpdateTime)
{
    const auto& flowLayout = flowView->State->ExecutionSpec->Layout;
    THashMap<TComputationId, TEpochDurationAggregate> result;
    for (const auto& [partitionId, partition] : flowLayout->Partitions) {
        if (partition->State != EPartitionState::Executing) {
            continue;
        }

        const auto& status = flowView->Feedback->GetFreshCurrentJobStatus(partitionId, minJobStatusUpdateTime);
        if (!status || !status->has_processing_observation()) {
            continue;
        }

        const auto& observation = status->processing_observation();
        if (observation.nonempty_epoch_count() > 0 && observation.has_nonempty_epoch_duration()) {
            auto duration = TDuration::MicroSeconds(observation.nonempty_epoch_duration()) / observation.nonempty_epoch_count();
            auto& aggregate = result[partition->ComputationId];
            aggregate.Total += duration;
            aggregate.Max = std::max(aggregate.Max, duration);
            ++aggregate.Count;
        }
    }

    return result;
}

////////////////////////////////////////////////////////////////////////////////

} // namespace

TComputationDurationMetrics::TComputationDurationMetrics(
    const NProfiling::TProfiler& profiler,
    const TComputationId& computationId)
{
    auto localProfiler = profiler
        .WithPrefix("/computations")
        .WithRequiredTag("computation_id", computationId.Underlying());
    BatchDurationGauge_ = localProfiler.Gauge("/batch_duration");
    PartitionEpochDurationAvgGauge_ = localProfiler.Gauge("/partition_epoch_duration.avg");
    PartitionEpochDurationMaxGauge_ = localProfiler.Gauge("/partition_epoch_duration.max");
}

void TComputationDurationMetrics::Apply(TDuration batchDuration, double avgEpochDuration, double maxEpochDuration)
{
    BatchDurationGauge_.Update(batchDuration.SecondsFloat());
    PartitionEpochDurationAvgGauge_.Update(avgEpochDuration);
    PartitionEpochDurationMaxGauge_.Update(maxEpochDuration);
}

void UpdateComputationDurationMetrics(
    THashMap<TComputationId, TComputationDurationMetrics>* metrics,
    const TFlowViewPtr& flowView,
    TInstant minJobStatusUpdateTime,
    const NProfiling::TProfiler& profiler)
{
    auto epochDurations = CollectEpochDurations(flowView, minJobStatusUpdateTime);
    const auto& dynamicComputationSpecs = flowView->State->ExecutionSpec->DynamicPipelineSpec->GetValue()->Computations;
    const auto defaultDynamicSpec = New<TDynamicComputationSpec>();
    for (const auto& [computationId, node] : flowView->State->TraverseData->Computations) {
        auto it = dynamicComputationSpecs.find(computationId);
        const auto& dynamicSpec = it == dynamicComputationSpecs.end() ? defaultDynamicSpec : it->second;
        const auto& aggregate = epochDurations[computationId];
        auto& computationMetrics = metrics->try_emplace(computationId, profiler, computationId).first->second;
        auto avgEpochDuration = aggregate.Count == 0 ? 0.0 : aggregate.Total.SecondsFloat() / aggregate.Count;
        computationMetrics.Apply(
            dynamicSpec->BatchDuration,
            avgEpochDuration,
            aggregate.Max.SecondsFloat());
    }

    DropMissingKeys(*metrics, flowView->State->TraverseData->Computations);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow::NController
