#include "source_traverse.h"

#include <yt/yt/flow/library/cpp/status_profiler/status_profiler.h>

#include <yt/yt/core/misc/collection_helpers.h>

#include <library/cpp/iterator/zip.h>

namespace NYT::NFlow::NController {

using namespace NProfiling;

////////////////////////////////////////////////////////////////////////////////

namespace {

void UpdateIdlePartitionsObservability(
    const TPartitionRuleCounters& counters,
    const TPartitionRuleCounters& stallCounters,
    i64 stalledPartitionCount,
    const TComputationSpecPtr& spec,
    const TSensorsOwner& sensorsOwner,
    const IStatusErrorStatePtr& watermarkStallErrorState)
{
    struct TIdlePartitionsSensors
    {
        TProfiler Profiler;
        TGauge Detected = Profiler.Gauge("/idle_partitions_detected");
        TGauge Ignored = Profiler.Gauge("/idle_partitions_ignored");
    };

    auto& sensors = sensorsOwner.Get<TIdlePartitionsSensors>();
    sensors.Detected.Update(counters.Detected);
    sensors.Ignored.Update(counters.Ignored);

    if (stalledPartitionCount == 0) {
        watermarkStallErrorState->ClearError();
        return;
    }

    watermarkStallErrorState->SetError(TError(
        "Watermark cannot advance because too many source partitions are idle")
            .With("idle_partitions", stallCounters.Detected)
            .With("total_partitions", stalledPartitionCount)
            .With("watermark_gating_partitions", stallCounters.Detected - stallCounters.Ignored)
            .With("max_ratio", spec->WatermarkStrategy->WatermarkGenerator->IdlePartitions->MaxRatio));
}

void UpdateLateDataPartitionsSensors(
    const TPartitionRuleCounters& counters,
    const TSensorsOwner& sensorsOwner)
{
    struct TLateDataPartitionsSensors
    {
        TProfiler Profiler;
        TGauge Detected = Profiler.Gauge("/late_data_partitions_detected");
        TGauge Ignored = Profiler.Gauge("/late_data_partitions_ignored");
    };

    auto& sensors = sensorsOwner.Get<TLateDataPartitionsSensors>();
    sensors.Detected.Update(counters.Detected);
    sensors.Ignored.Update(counters.Ignored);
}

TSourceWatermarkPartition GetSourceWatermarkPartition(
    const TTraverseSnapshot& node,
    const TComputationSpecPtr& spec,
    const TStreamId& source,
    const std::string& group,
    std::optional<TSystemTimestamp> groupTimestamp)
{
    const auto& generator = spec->WatermarkStrategy->WatermarkGenerator;
    const auto& streams = node->streams();
    TSourceWatermarkPartition partition{
        .Origin = {.StreamId = source, .Group = group},
        .EventWatermark = InfinitySystemTimestamp,
    };
    bool idle = static_cast<bool>(generator->IdlePartitions);
    for (const auto& [streamIdString, stream] : Zip(streams.ids(), streams.values())) {
        auto streamId = TStreamId(streamIdString);
        if (IsAffectedBySourceWatermarkRules(spec, source, streamId)) {
            partition.EventWatermark = std::min(partition.EventWatermark, TSystemTimestamp(stream.event_watermark()));
        }
        if (spec->SourceStreams.contains(streamId) && streamId != source) {
            continue;
        }
        if (stream.inflight_metrics().count() != 0 ||
            (spec->InputStreamIds.contains(streamId) && stream.state() != TJobStatus::TStream::COMPLETED))
        {
            idle = false;
        }
    }

    const auto& metrics = node.GetStream(source).inflight_metrics();
    if (idle) {
        partition.IdleTimestamp = GetSourceIdleTimestamp(
            TSystemTimestamp(node->report_time()),
            YT_APPLY_PROTO_OPTIONAL(metrics, idle_duration, TDuration::MicroSeconds),
            YT_OPTIONAL_FROM_PROTO(metrics, last_idle_timestamp, TSystemTimestamp),
            generator);
    }
    if (generator->UnavailablePartitionGroups) {
        partition.UnavailableTimestamp = std::max(groupTimestamp, YT_OPTIONAL_FROM_PROTO(metrics, unavailable_timestamp, TSystemTimestamp));
    }
    return partition;
}

} // namespace

////////////////////////////////////////////////////////////////////////////////

void TSourceWatermarkDiagnostics::Publish(
    const TSourceWatermarkPolicyResult& result,
    const TComputationSpecPtr& spec) const
{
    struct TAvailabilityGroupSensors
    {
        TProfiler Profiler;
        std::string Key;

        TProfiler LocalProfiler = Profiler.WithTag("availability_group", Key);
        TGauge UnavailablePartitions = LocalProfiler.Gauge("/unavailable_partitions");
        TGauge ConfirmedUnavailablePartitions = LocalProfiler.Gauge("/confirmed_unavailable_partitions");
    };

    for (const auto& [source, groups] : result.Groups) {
        int unavailable = 0;
        for (const auto& [group, counts] : groups) {
            auto name = Format("%v-%v", source, group);
            auto& sensors = Sensors.Get<TAvailabilityGroupSensors>(name);
            sensors.UnavailablePartitions.Update(counts.Unavailable);
            bool fullyUnavailable = counts.Unavailable == counts.Total;
            sensors.ConfirmedUnavailablePartitions.Update(fullyUnavailable ? counts.Total : 0);
            if (fullyUnavailable) {
                ++unavailable;
                YT_TLOG_WARNING("Availability group is unavailable (all partitions of group are unavailable)")
                    .With("AvailabilityGroup", name)
                    .With("TotalPartitions", counts.Total);
            }
        }
        if (unavailable > 0 && !result.SuppressedGroups.contains(source)) {
            const auto& rule = spec->WatermarkStrategy->WatermarkGenerator->UnavailablePartitionGroups;
            YT_TLOG_ERROR("Cannot advance the watermark past unavailable availability groups")
                .With("UnavailableGroups", unavailable)
                .With("AvailableGroups", std::ssize(groups) - unavailable)
                .With("TotalGroups", groups.size())
                .With("MaxUnavailableGroups", rule->MaxUnavailableGroups)
                .With("MinAvailableGroups", rule->MinAvailableGroups);
        }
    }

    if (result.Idle.Detected) {
        YT_TLOG_DEBUG("IdlePartitions rule summary")
            .With("Detected", result.Idle.Detected)
            .With("Ignored", result.Idle.Ignored);
    }
    if (result.LateData.Detected) {
        YT_TLOG_DEBUG("LateDataPartitions rule summary")
            .With("Detected", result.LateData.Detected)
            .With("Ignored", result.LateData.Ignored);
    }

    UpdateIdlePartitionsObservability(
        result.Idle,
        result.IdleStall,
        result.StalledPartitions,
        spec,
        Sensors,
        IdleStall);
    UpdateLateDataPartitionsSensors(result.LateData, Sensors);
}

std::vector<TTraverseSnapshot> ApplyEventWatermarkComputeRule(
    const TNodesByAvailabilityGroupBySource& nodesByAvailabilityGroupBySource,
    const TComputationSpecPtr& spec,
    TSourceWatermarkPolicyResult* policy,
    const TUnavailableGroupsBySourceMap& unavailableGroups)
{
    const auto& generator = spec->WatermarkStrategy->WatermarkGenerator;
    *policy = {};
    std::vector<TTraverseSnapshot> prepared;
    for (const auto& [source, groups] : nodesByAvailabilityGroupBySource) {
        if (!HasSourceWatermarkRules(generator)) {
            for (const auto& [_, nodes] : groups) {
                prepared.insert(prepared.end(), nodes.begin(), nodes.end());
            }
            continue;
        }

        std::vector<TSourceWatermarkPartition> partitions;
        auto first = std::ssize(prepared);
        auto addGroup = [&] (const std::string& group, const std::vector<TTraverseSnapshot>& nodes) {
            const auto groupTimestamp = FindGroupUnavailableTimestamp(unavailableGroups, source, group);
            for (const auto& node : nodes) {
                partitions.push_back(GetSourceWatermarkPartition(node, spec, source, group, groupTimestamp));
                prepared.push_back(node);
            }
        };
        if (generator->UnavailablePartitionGroups && generator->IdlePartitions) {
            // Traverse breaks idle quota ties by the iteration order of its nonempty availability groups.
            THashMap<std::string, const std::vector<TTraverseSnapshot>*> nonemptyGroups;
            for (const auto& [group, nodes] : groups) {
                if (!nodes.empty()) {
                    nonemptyGroups.emplace(group, &nodes);
                }
            }
            for (const auto& [group, nodes] : nonemptyGroups) {
                addGroup(group, *nodes);
            }
        } else {
            for (const auto& [group, nodes] : groups) {
                addGroup(group, nodes);
            }
        }

        const auto watermarks = ComputePartitionEventWatermarks(source, partitions, generator, policy);
        for (int index = 0; index < std::ssize(partitions); ++index) {
            const auto watermark = watermarks[index];
            if (watermark == partitions[index].EventWatermark) {
                continue;
            }
            auto& node = prepared[first + index];
            NFlow::NProto::TJobStatus adjusted;
            *adjusted.mutable_traverse() = *node;
            auto* streams = adjusted.mutable_traverse()->mutable_streams();
            for (int streamIndex = 0; streamIndex < streams->ids_size(); ++streamIndex) {
                if (IsAffectedBySourceWatermarkRules(spec, source, TStreamId(streams->ids(streamIndex)))) {
                    auto* stream = streams->mutable_values(streamIndex);
                    stream->set_event_watermark(std::max<ui64>(stream->event_watermark(), watermark.Underlying()));
                }
            }
            node = TTraverseSnapshot(New<TJobStatus>(std::move(adjusted)));
        }
    }

    return prepared;
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow::NController
