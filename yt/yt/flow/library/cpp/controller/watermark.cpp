#include "watermark.h"

#include <yt/yt/flow/library/cpp/common/spec.h>

#include <yt/yt/core/misc/collection_helpers.h>

#include <algorithm>

namespace NYT::NFlow::NController {

////////////////////////////////////////////////////////////////////////////////

std::optional<TSystemTimestamp> FindGroupUnavailableTimestamp(
    const TUnavailableGroupsBySourceMap& unavailableGroups,
    const TStreamId& source,
    const std::string& group)
{
    if (const auto* groups = unavailableGroups.FindPtr(source)) {
        if (const auto* timestamp = groups->FindPtr(group)) {
            return *timestamp;
        }
    }

    return std::nullopt;
}

bool HasSourceWatermarkRules(const TWatermarkGeneratorSpecPtr& spec)
{
    return spec->IdlePartitions || spec->UnavailablePartitionGroups || spec->LateDataPartitions;
}

bool IsAffectedBySourceWatermarkRules(
    const TComputationSpecPtr& spec,
    const TStreamId& sourceStreamId,
    const TStreamId& streamId)
{
    return !spec->InputStreamIds.contains(streamId) &&
        (!spec->SourceStreams.contains(streamId) || streamId == sourceStreamId);
}

namespace {

void ApplyUnavailableGroupsRule(
    const TStreamId& sourceStreamId,
    const std::vector<TSourceWatermarkPartition>& partitions,
    std::vector<TSystemTimestamp>* watermarks,
    const TWatermarkGeneratorSpecPtr& spec,
    TSourceWatermarkPolicyResult* result)
{
    if (!spec->UnavailablePartitionGroups) {
        return;
    }

    auto& statistics = result->Groups[sourceStreamId];
    THashMap<std::string, TSystemTimestamp> earliestConfirmation;
    for (const auto& partition : partitions) {
        const auto& group = partition.Origin.Group;
        auto& counts = statistics[group];
        ++counts.Total;
        if (partition.UnavailableTimestamp) {
            ++counts.Unavailable;
            auto& earliest = earliestConfirmation.emplace(group, *partition.UnavailableTimestamp).first->second;
            earliest = std::min(earliest, *partition.UnavailableTimestamp);
        }
    }

    THashSet<std::string> unavailable;
    for (const auto& [group, counts] : statistics) {
        if (counts.Unavailable == counts.Total) {
            unavailable.insert(group);
        }
    }

    const auto& rule = *spec->UnavailablePartitionGroups;
    if (unavailable.empty() || std::ssize(unavailable) > rule.MaxUnavailableGroups ||
        std::ssize(statistics) - std::ssize(unavailable) < rule.MinAvailableGroups)
    {
        return;
    }

    const auto delay = spec->OutOfOrdernessBound.Seconds();
    for (int index = 0; index < std::ssize(partitions); ++index) {
        const auto& partition = partitions[index];
        if (unavailable.contains(partition.Origin.Group)) {
            const auto confirmed = GetOrCrash(earliestConfirmation, partition.Origin.Group).Underlying();
            auto& watermark = (*watermarks)[index];
            watermark = std::max(watermark, TSystemTimestamp(std::max(confirmed, delay) - delay));
        }
    }
    result->SuppressedGroups.emplace(sourceStreamId, std::move(unavailable));
}

void ApplyIdleRule(
    const std::vector<TSourceWatermarkPartition>& partitions,
    std::vector<TSystemTimestamp>* watermarks,
    const TWatermarkGeneratorSpecPtr& spec,
    TSourceWatermarkPolicyResult* result)
{
    if (!spec->IdlePartitions) {
        return;
    }

    const auto count = std::ssize(partitions);
    const auto limit = static_cast<i64>(spec->IdlePartitions->MaxRatio * count);
    const auto delay = spec->OutOfOrdernessBound.Seconds();
    TPartitionRuleCounters idle;
    for (int index = 0; index < std::ssize(partitions); ++index) {
        const auto& partition = partitions[index];
        if (partition.IdleTimestamp) {
            ++idle.Detected;
            if (idle.Ignored < limit) {
                ++idle.Ignored;
                const auto idleBound = TSystemTimestamp(std::max(partition.IdleTimestamp->Underlying(), delay) - delay);
                auto& watermark = (*watermarks)[index];
                watermark = std::max(watermark, idleBound);
            }
        }
    }
    result->Idle.Detected += idle.Detected;
    result->Idle.Ignored += idle.Ignored;
    if (idle.Detected > limit && idle.Detected < count) {
        result->IdleStall.Detected += idle.Detected;
        result->IdleStall.Ignored += idle.Ignored;
        result->StalledPartitions += count;
    }
}

void ApplyLateDataRule(
    const std::vector<TSourceWatermarkPartition>& partitions,
    std::vector<TSystemTimestamp>* watermarks,
    const TWatermarkGeneratorSpecPtr& spec,
    TSourceWatermarkPolicyResult* result)
{
    if (!spec->LateDataPartitions || watermarks->empty()) {
        return;
    }

    const auto& rule = *spec->LateDataPartitions;
    const auto count = std::ssize(*watermarks);
    const auto index = GetLateDataPartitionRank(rule, count);
    if (index == count) {
        return;
    }

    auto ordered = *watermarks;
    std::nth_element(ordered.begin(), ordered.begin() + index, ordered.end());
    const auto [threshold, lowerBound] = GetLateDataCutoff(ordered[index], *spec);
    for (int partitionIndex = 0; partitionIndex < count; ++partitionIndex) {
        auto& watermark = (*watermarks)[partitionIndex];
        if (watermark < threshold) {
            ++result->LateData.Detected;
            ++result->LateData.Ignored;
            watermark = std::max(watermark, std::min(lowerBound, partitions[partitionIndex].LateDataLimit));
        }
    }
}

} // namespace

i64 GetLateDataPartitionRank(const TLateDataPartitionsSpec& rule, i64 count)
{
    return count * (PreciseWatermarkPercentile.Underlying() - rule.Value.Underlying()) /
        PreciseWatermarkPercentile.Underlying();
}

TLateDataCutoff GetLateDataCutoff(TSystemTimestamp percentile, const TWatermarkGeneratorSpec& generator)
{
    const auto delay = generator.LateDataPartitions->Delay.Seconds();
    const auto threshold = std::max(percentile.Underlying(), delay) - delay;
    const auto reserve = generator.OutOfOrdernessBound.Seconds();
    return {TSystemTimestamp(threshold), TSystemTimestamp(std::max(threshold, reserve) - reserve)};
}

std::vector<TSystemTimestamp> ComputePartitionHealthWatermarks(
    const TStreamId& sourceStreamId,
    const std::vector<TSourceWatermarkPartition>& partitions,
    const TWatermarkGeneratorSpecPtr& spec,
    TSourceWatermarkPolicyResult* result)
{
    std::vector<TSystemTimestamp> watermarks;
    watermarks.reserve(partitions.size());
    for (const auto& partition : partitions) {
        watermarks.push_back(partition.EventWatermark);
    }
    ApplyUnavailableGroupsRule(sourceStreamId, partitions, &watermarks, spec, result);
    ApplyIdleRule(partitions, &watermarks, spec, result);
    return watermarks;
}

std::vector<TSystemTimestamp> ComputePartitionEventWatermarks(
    const TStreamId& sourceStreamId,
    const std::vector<TSourceWatermarkPartition>& partitions,
    const TWatermarkGeneratorSpecPtr& spec,
    TSourceWatermarkPolicyResult* result)
{
    auto watermarks = ComputePartitionHealthWatermarks(sourceStreamId, partitions, spec, result);
    ApplyLateDataRule(partitions, &watermarks, spec, result);
    return watermarks;
}

TSourceWatermarkPolicyResult ComputeSourceWatermarkPolicy(
    std::vector<TSourceWatermarkPartition> partitions,
    const TWatermarkGeneratorSpecPtr& spec)
{
    THashMap<TStreamId, std::vector<TSourceWatermarkPartition>> bySource;
    for (auto& partition : partitions) {
        bySource[partition.Origin.StreamId].push_back(std::move(partition));
    }

    TSourceWatermarkPolicyResult result;
    for (auto& [source, rows] : bySource) {
        if (spec->IdlePartitions) {
            std::ranges::sort(rows, {}, &TSourceWatermarkPartition::PartitionId);
        }
        const auto watermarks = ComputePartitionEventWatermarks(source, rows, spec, &result);
        for (int index = 0; index < std::ssize(rows); ++index) {
            if (watermarks[index] > rows[index].EventWatermark) {
                result.AdvancedEventWatermarks.emplace(rows[index].PartitionId, watermarks[index]);
            }
        }
    }
    return result;
}

////////////////////////////////////////////////////////////////////////////////

std::optional<TSystemTimestamp> ResolvePartitionReadyWatermark(
    const TTimerTriggerCondition& condition,
    std::optional<TSystemTimestamp> minTriggerTimestamp,
    TSystemTimestamp systemWatermark,
    const TPipelineWatermarkHistory& history,
    TSystemTimestamp now)
{
    if (!minTriggerTimestamp) {
        return systemWatermark;
    }
    if (auto reach = ResolveTriggerReach(condition, *minTriggerTimestamp, history, now)) {
        return std::max(systemWatermark, *reach);
    }
    return std::nullopt;
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow::NController
