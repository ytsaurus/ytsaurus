#include "partition_traverse.h"

#include <yt/yt/flow/library/cpp/common/flow_view.h>
#include <yt/yt/flow/library/cpp/common/trigger_condition.h>

#include <yt/yt/flow/library/cpp/partitioning/partitioning_coordinator.h>

#include <algorithm>

namespace NYT::NFlow::NController {

////////////////////////////////////////////////////////////////////////////////

namespace {

void ResolveTimerReadyWatermarks(
    const TComputationSpecPtr& spec,
    const std::vector<TTraverseSnapshot>& partitionTraverseData,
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
            const auto& stream = node.GetStream(streamId);
            auto candidate = ResolvePartitionReadyWatermark(
                condition,
                YT_OPTIONAL_FROM_PROTO(stream, min_trigger_timestamp, TSystemTimestamp),
                TSystemTimestamp(stream.system_watermark()),
                watermarkHistory,
                now);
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

TNodeTraverseDataPtr MergePartitions(
    const std::vector<TTraverseSnapshot>& nodes,
    THashMap<TStreamId, TStreamTraverseDataMetricsPtr>* metrics)
{
    auto merged = New<TNodeTraverseData>();
    if (nodes.empty()) {
        return merged;
    }

    // All reports have the same sorted stream IDs. Only the aggregate outlives this pass.
    const auto& streams = nodes.front()->streams();
    merged->ReportTime = TSystemTimestamp(nodes.front()->report_time());
    for (const auto& node : nodes) {
        merged->ReportTime = std::min(merged->ReportTime, TSystemTimestamp(node->report_time()));

        THROW_ERROR_EXCEPTION_UNLESS(node->streams().values_size() == streams.ids_size(), "Different streams sizes");
    }

    auto difference = [] (TSystemTimestamp min, TSystemTimestamp max) -> double {
        if (min == InfinitySystemTimestamp || min == ZeroSystemTimestamp) {
            return -1;
        }
        return max.Underlying() - min.Underlying();
    };

    auto scratch = New<TStreamTraverseData>();
    for (int index = 0; index < streams.ids_size(); ++index) {
        auto streamId = TStreamId(streams.ids(index));
        auto stream = New<TStreamTraverseData>();
        FromProto(stream.Get(), streams.values(index));
        if (stream->ReadyWatermarkUnknown) {
            stream->ReadyWatermark.reset();
        }

        auto maxSystem = stream->SystemWatermark;
        auto maxEvent = stream->EventWatermark;
        for (int partitionIndex = 1; partitionIndex < std::ssize(nodes); ++partitionIndex) {
            FromProto(scratch.Get(), nodes[partitionIndex]->streams().values(index));
            maxSystem = std::max(maxSystem, scratch->SystemWatermark);
            maxEvent = std::max(maxEvent, scratch->EventWatermark);
            InPlaceMergeStreamTraverseData(stream, scratch, EInflightMerge::Sum, /*allowPartial*/ true);
        }
        auto spread = New<TStreamTraverseDataMetrics>();
        spread->SystemWatermarkMinMaxDifference = difference(stream->SystemWatermark, maxSystem);
        spread->EventWatermarkMinMaxDifference = difference(stream->EventWatermark, maxEvent);
        metrics->emplace(streamId, std::move(spread));
        merged->Streams.emplace(streamId, std::move(stream));
    }
    return merged;
}

std::optional<TSystemTimestamp> ComputeReadAlignmentEventWatermark(
    const TComputationSpecPtr& spec,
    const THashMap<TPartitionId, TTraverseSnapshot>& traverseData,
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
            const auto* stream = FindJobStream(node->streams(), outputStreamId.Underlying());
            if (!stream) {
                return std::nullopt;
            }
            eligibleEventWatermark = std::min(eligibleEventWatermark, TSystemTimestamp(stream->event_watermark()));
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
    const THashMap<TPartitionId, TTraverseSnapshot>& traverseData,
    const TNodeTraverseDataPtr& currentTraverseData,
    const TFlowViewPtr& flowView,
    const NPartitioning::TSourceProgress& sourceProgress)
{
    const auto& spec = GetOrCrash(flowView->State->ExecutionSpec->PipelineSpec->GetValue()->Computations, computationId);
    THashMap<TPartitionId, TTraverseSnapshot> relevantTraverseData;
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
    std::vector<TTraverseSnapshot> preparedTraverseData;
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
            &result.SourcePolicy,
            sourceProgress.UnavailableGroups);
    } else {
        preparedTraverseData = GetValues(relevantTraverseData);
    }
    if (futurePartitionsTraverse) {
        auto future = TTraverseSnapshot::FromNode(*futurePartitionsTraverse);
        if (!preparedTraverseData.empty()) {
            const bool sameStreams = std::ranges::equal(future->streams().ids(), preparedTraverseData.front()->streams().ids());

            THROW_ERROR_EXCEPTION_UNLESS(sameStreams, "Future partitions have different streams");
        }
        preparedTraverseData.push_back(std::move(future));
    }
    auto merged = MergePartitions(preparedTraverseData, &result.StreamMetrics);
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
