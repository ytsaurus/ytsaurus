#include "partition_traverse.h"

#include <yt/yt/flow/library/cpp/common/flow_view.h>
#include <yt/yt/flow/library/cpp/common/trigger_condition.h>

#include <yt/yt/flow/library/cpp/partitioning/partitioning_coordinator.h>

namespace NYT::NFlow::NController {

////////////////////////////////////////////////////////////////////////////////

namespace {

void ResolveTimerReadyWatermarks(
    const TComputationSpecPtr& spec,
    const std::vector<TNodeTraverseDataPtr>& partitionTraverseData,
    const TNodeTraverseDataPtr& acceptedTraverseData,
    const TPipelineWatermarkHistory& watermarkHistory,
    TSystemTimestamp now)
{
    auto conditions = BuildTimerTriggerConditions(spec->TimerStreams, spec->StreamsDependency);
    for (const auto& [streamId, condition] : conditions) {
        auto readyWatermark = now;
        bool unknown = false;
        // Resolved per partition: merging trigger timestamps across partitions first would pair
        // one partition's due timers with another partition's creation times.
        for (const auto& node : partitionTraverseData) {
            const auto& stream = GetOrCrash(node->Streams, streamId);
            auto candidate = ResolvePartitionReadyWatermark(condition, stream->MinTriggerTimestamp, stream->SystemWatermark, watermarkHistory, now);
            if (!candidate) {
                unknown = true;
                break;
            }
            readyWatermark = std::min(readyWatermark, *candidate);
        }

        // The accepted stream may be shared with the current traverse data.
        auto& acceptedStream = GetOrCrash(acceptedTraverseData->Streams, streamId);
        acceptedStream = NYTree::CloneYsonStruct(acceptedStream);
        acceptedStream->ReadyWatermarkUnknown = unknown;
        acceptedStream->ReadyWatermark = unknown
            ? std::nullopt
            : std::optional(std::max(readyWatermark, acceptedStream->SystemWatermark));
    }
}

THashMap<TStreamId, TStreamTraverseDataMetricsPtr> ComputeStreamMetrics(
    const std::vector<TNodeTraverseDataPtr>& traverseData)
{
    struct TMinMaxTimestamps
    {
        TSystemTimestamp Min = InfinitySystemTimestamp;
        TSystemTimestamp Max = ZeroSystemTimestamp;
    };

    THashMap<TStreamId, TStreamTraverseDataMetricsPtr> metrics;

    auto computeMinMaxDifference = [&] (auto&& getter, auto&& setter) {
        THashMap<TStreamId, TMinMaxTimestamps> streamTimestamps;
        for (const auto& nodeTraverseData : traverseData) {
            for (const auto& [streamId, streamTraverseData] : nodeTraverseData->Streams) {
                auto& timestamps = streamTimestamps[streamId];
                timestamps.Min = std::min(timestamps.Min, getter(streamTraverseData));
                timestamps.Max = std::max(timestamps.Max, getter(streamTraverseData));
            }
        }
        for (const auto& [streamId, timestamps] : streamTimestamps) {
            auto& streamMetrics = metrics[streamId];
            if (!streamMetrics) {
                streamMetrics = New<TStreamTraverseDataMetrics>();
            }
            if (timestamps.Min == InfinitySystemTimestamp || timestamps.Min == ZeroSystemTimestamp) {
                // If there is no partitions or some partitions has uninitialized watermark.
                setter(streamMetrics, -1);
            } else {
                setter(streamMetrics, timestamps.Max.Underlying() - timestamps.Min.Underlying());
            }
        }
    };
    computeMinMaxDifference(
        [] (const auto& streamTraverseData) {
            return streamTraverseData->SystemWatermark;
        },
        [] (auto& metrics, double value) {
            metrics->SystemWatermarkMinMaxDifference = value;
        });
    computeMinMaxDifference(
        [] (const auto& streamTraverseData) {
            return streamTraverseData->EventWatermark;
        },
        [] (auto& metrics, double value) {
            metrics->EventWatermarkMinMaxDifference = value;
        });

    return metrics;
}

std::optional<TSystemTimestamp> ComputeReadAlignmentEventWatermark(
    const TComputationSpecPtr& spec,
    const THashMap<TPartitionId, TNodeTraverseDataPtr>& traverseData,
    const TNodeTraverseDataPtr& acceptedTraverseData,
    const THashSet<TKey>& excludedKeys,
    const TFlowViewPtr& flowView)
{
    if (!spec->WatermarkStrategy->WatermarkAlignment || spec->OutputStreamIds.empty()) {
        return std::nullopt;
    }

    const auto& layout = flowView->State->ExecutionSpec->Layout;
    bool hasExcludedPartitions = false;
    bool hasEligiblePartitions = false;
    auto eligibleEventWatermark = InfinitySystemTimestamp;
    for (const auto& [partitionId, node] : traverseData) {
        const auto& partition = GetOrCrash(layout->Partitions, partitionId);
        if (!partition->SourceKey) {
            continue;
        }
        if (excludedKeys.contains(*partition->SourceKey)) {
            hasExcludedPartitions = true;
            continue;
        }
        hasEligiblePartitions = true;
        for (const auto& outputStreamId : spec->OutputStreamIds) {
            auto streamIt = node->Streams.find(outputStreamId);
            if (streamIt == node->Streams.end()) {
                return std::nullopt;
            }
            eligibleEventWatermark = std::min(eligibleEventWatermark, streamIt->second->EventWatermark);
        }
    }
    if (!hasExcludedPartitions || !hasEligiblePartitions) {
        return std::nullopt;
    }

    // Raw partition data misses idle and unavailable hiding, so the override never goes below the published floor.
    auto publishedEventWatermark = InfinitySystemTimestamp;
    for (const auto& outputStreamId : spec->OutputStreamIds) {
        publishedEventWatermark = std::min(
            publishedEventWatermark,
            GetOrCrash(acceptedTraverseData->Streams, outputStreamId)->EventWatermark);
    }
    return std::max(eligibleEventWatermark, publishedEventWatermark);
}

TNodeTraverseDataPtr MakeFuturePartitionsTraverse(
    const THashMap<TStreamId, TFutureStreamInflight>& futurePartitions,
    const TFlowViewPtr& flowView)
{
    if (futurePartitions.empty()) {
        return nullptr;
    }

    auto node = New<TNodeTraverseData>();
    node->ReportTime = flowView->State->CurrentTimestamp;
    for (const auto& [streamId, future] : futurePartitions) {
        auto stream = New<TStreamTraverseData>();
        stream->Epoch = flowView->State->ExecutionSpec->GetEpoch();
        const auto& bounds = future.Bounds;
        if (bounds.Empty) {
            stream->State = EStreamState::Completed;
        } else if (bounds.Suspended) {
            stream->State = EStreamState::Drained;
        }
        stream->SystemWatermark = bounds.MinSystemTimestamp.value_or(node->ReportTime);
        stream->EventWatermark = bounds.MinEventTimestamp.value_or(node->ReportTime);
        stream->InflightMetrics = future.Metrics;
        node->Streams.emplace(streamId, std::move(stream));
    }
    return node;
}

} // namespace

////////////////////////////////////////////////////////////////////////////////

TPartitionTraverseResult AggregatePartitionTraverse(
    const TComputationId& computationId,
    const THashMap<TPartitionId, TNodeTraverseDataPtr>& traverseData,
    const TNodeTraverseDataPtr& currentTraverseData,
    const TFlowViewPtr& flowView,
    const NPartitioning::TSourceProgress& sourceProgress)
{
    const auto& spec = GetOrCrash(flowView->State->ExecutionSpec->PipelineSpec->GetValue()->Computations, computationId);
    THashMap<TPartitionId, TNodeTraverseDataPtr> relevantTraverseData;
    const bool usesSourcePartitioning = !spec->SourceStreams.empty();
    auto& partitions = flowView->State->ExecutionSpec->Layout->Partitions;
    for (const auto& [partitionId, node] : traverseData) {
        const auto& partition = GetOrCrash(partitions, partitionId);
        const bool matchesCurrentPartitioning = usesSourcePartitioning
            ? partition->SourceKey.has_value()
            : partition->LowerKey.has_value() && partition->UpperKey.has_value();
        // An opposite-shaped interrupting partition may outlive an input/source spec transition.
        if (matchesCurrentPartitioning) {
            relevantTraverseData.emplace(partitionId, node);
        }
    }

    auto futurePartitionsTraverse = MakeFuturePartitionsTraverse(sourceProgress.FuturePartitions, flowView);
    THROW_ERROR_EXCEPTION_IF(
        relevantTraverseData.empty() && !futurePartitionsTraverse,
        "Computation %Qv has no partitions to process (neither current nor future). "
        "Check that source partition filters are well-formed and not over-restrictive",
        computationId);

    TPartitionTraverseResult result;
    std::vector<TNodeTraverseDataPtr> preparedTraverseData;
    if (!spec->SourceStreams.empty() && spec->WatermarkStrategy->WatermarkGenerator) {
        TNodesByAvailabilityGroupBySource grouped;
        for (const auto& [partitionId, node] : relevantTraverseData) {
            const auto& key = GetOrCrash(partitions, partitionId)->SourceKey;
            if (const auto* origin = sourceProgress.Groups.FindPtr(*key)) {
                grouped[origin->StreamId][origin->Group].push_back(node);
            }
        }
        preparedTraverseData = ApplyEventWatermarkComputeRule(
            grouped,
            spec,
            &result.SourcePolicy);
    } else {
        preparedTraverseData = GetValues(relevantTraverseData);
    }
    if (futurePartitionsTraverse) {
        preparedTraverseData.push_back(std::move(futurePartitionsTraverse));
    }
    result.StreamMetrics = ComputeStreamMetrics(preparedTraverseData);
    auto merged = MergeNodeTraverseData(preparedTraverseData);
    result.AcceptedTraverseData = AdvanceNodeTraverseData(currentTraverseData, merged);
    ResolveTimerReadyWatermarks(
        spec,
        preparedTraverseData,
        result.AcceptedTraverseData,
        *flowView->State->WatermarkHistory,
        flowView->State->CurrentTimestamp);

    result.ReadAlignmentEventWatermark = ComputeReadAlignmentEventWatermark(
        spec,
        traverseData,
        result.AcceptedTraverseData,
        sourceProgress.ReadAlignmentExcludedKeys,
        flowView);
    return result;
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow::NController
