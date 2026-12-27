#include "window_status.h"

#include "private.h"
#include "watermark.h"

#include <yt/yt/flow/library/cpp/common/trigger_condition.h>

#include <yt/yt/flow/library/cpp/partitioning/partitioning_coordinator.h>

#include <yt/yt/core/actions/bind.h>
#include <yt/yt/core/actions/invoker.h>

#include <yt/yt/core/concurrency/scheduler_api.h>

#include <yt/yt/core/misc/collection_helpers.h>
#include <yt/yt/core/misc/finally.h>

#include <library/cpp/iterator/zip.h>

#include <algorithm>
#include <ranges>
#include <utility>

namespace NYT::NFlow::NController {

////////////////////////////////////////////////////////////////////////////////

namespace {

// The stream map is fixed throughout the scan. Use its keys to avoid allocating a #TStreamId per report.
template <class TValue>
THashMap<std::string_view, TValue*> IndexStreams(THashMap<TStreamId, TValue>* streams)
{
    THashMap<std::string_view, TValue*> index;
    index.reserve(streams->size());
    for (auto& [streamId, stream] : *streams) {
        index.emplace(streamId.Underlying(), &stream);
    }
    return index;
}

template <class TComputations, class TIsLarge>
std::optional<TComputationId> FindConcurrentComputation(
    const IInvokerPtr& invoker,
    const TComputations& computations,
    TIsLarge isLarge)
{
    if (!invoker || invoker->IsSerialized()) {
        return std::nullopt;
    }
    bool sawLarge = false;
    for (const auto& [computationId, spec] : computations) {
        if (isLarge(computationId, spec)) {
            if (sawLarge) {
                // Offload the second large computation so the caller can process the first while it runs.
                return computationId;
            }
            sawLarge = true;
        }
    }
    return std::nullopt;
}

bool IsLargeWindowScan(const TPartitionProgressReports* nodes, size_t streamCount)
{
    constexpr size_t MinEntries = 128 * 1024;
    return nodes && streamCount && nodes->Current.size() > (MinEntries - 1) / streamCount;
}

template <class TReports>
std::optional<TStreamBoundsMap> CollectCurrentBounds(
    const THashSet<TStreamId>& streamIds,
    const TReports& reports,
    bool background)
{
    const auto completed = MakeCompletedInflightBounds();
    TStreamBoundsMap result;
    result.reserve(streamIds.size());
    for (const auto& streamId : streamIds) {
        result.emplace(streamId, completed);
    }
    const auto streams = IndexStreams(&result);
    bool hasBounds = false;
    i64 count = 0;
    for (const auto& report : reports) {
        if (background && ++count % 512 == 0) {
            NConcurrency::Yield();
        }
        if (!report) {
            continue;
        }
        const auto& streamReports = report->stream_reports();
        if (streamReports.ids_size() != std::ssize(streams)) {
            return std::nullopt;
        }
        for (const auto& [streamId, stream] : Zip(streamReports.ids(), streamReports.values())) {
            if (!stream.has_inflight_metrics() || !streams.contains(streamId)) {
                return std::nullopt;
            }
        }
        if (const auto* point = GetLatestInflightPoint(*report)) {
            if (point->epoch() < 0 || point->epoch() > report->epoch()) {
                return std::nullopt;
            }
            // #ExtractInflightHistory() has already checked the uniqueness of stream IDs in each point.
            if (point->stream_indexes_size() != std::ssize(streams)) {
                return std::nullopt;
            }
            bool valid = VisitInflightBounds(*report, *point, [&] (std::string_view streamId, const TStreamInflightBounds& bounds) {
                auto it = streams.find(streamId);
                if (it == streams.end()) {
                    return false;
                }
                MergeInflightBounds(it->second, bounds);
                return true;
            });
            if (!valid) {
                return std::nullopt;
            }
            hasBounds |= !streams.empty();
        }
    }
    if (!hasBounds) {
        result.clear();
    }
    return result;
}

} // namespace

TWindowObservations CollectWindowObservations(
    const TFlowViewPtr& view,
    NPartitioning::TPartitioningCoordinator* coordinator,
    const THashMap<TJobId, TJobStatusPtr>& jobReports,
    const IInvokerPtr& scanInvoker)
{
    const auto& execution = view->State->ExecutionSpec;
    const auto& computations = execution->ExtendedPipelineSpec->GetValue()->Computations;
    const auto epoch = execution->GetEpoch();
    const auto minUpdate = TInstant::Now() - execution->DynamicPipelineSpec->GetValue()->JobManager->LostJobTimeout;
    auto& uncovered = view->EphemeralState->TraverseUncoveredComputations;
    uncovered.clear();
    if (execution->Layout->GetUpdated()) {
        for (const auto& [computationId, _] : computations) {
            uncovered.insert(computationId);
        }
        return {};
    }

    THashSet<TComputationId> olderReports;
    const auto completed = MakeCompletedInflightBounds();
    TWindowObservations result;
    for (const auto& [partitionId, partition] : execution->Layout->Partitions) {
        const auto& computation = partition->ComputationId;
        if (!computations.contains(computation) || partition->State == EPartitionState::Interrupted) {
            continue;
        }
        if (partition->State == EPartitionState::Completed) {
            result.PartitionReports[computation].Current.emplace(partitionId, nullptr);
            continue;
        }
        const auto& status = view->Feedback->GetFreshCurrentJobStatus(partitionId, minUpdate);
        auto isLive = [&] (const TJobStatusPtr& report) {
            return report && report->error().code() == 0 && !report->is_finished() &&
                report->epoch() >= 0 && report->epoch() <= epoch &&
                NYT::FromProto<TJobId>(report->job_id()) == *partition->CurrentJobId;
        };
        if (!partition->CurrentJobId || !isLive(status)) {
            uncovered.insert(computation);
            continue;
        }
        const auto& report = GetOrDefaultReference(jobReports, *partition->CurrentJobId, status);
        if (report != status && !isLive(report)) {
            uncovered.insert(computation);
            continue;
        }
        const auto point = GetLatestInflightPoint(*report);
        if (status->epoch() != epoch || report->epoch() != epoch || (point && point->epoch() != epoch)) {
            olderReports.insert(computation);
        }
        auto& current = result.Computations[computation];
        current.HasCurrentPoints &= point && point->epoch() == epoch && report->epoch() == epoch;
        current.JobReports.emplace(*partition->CurrentJobId, report);
        result.PartitionReports[computation].Current.emplace(partitionId, report);
    }
    const auto concurrent = FindConcurrentComputation(scanInvoker, computations, [&] (const auto& computationId, const auto& spec) {
        return !uncovered.contains(computationId) && IsLargeWindowScan(result.PartitionReports.FindPtr(computationId), spec->AllStreamIds.size());
    });
    TFuture<std::optional<TStreamBoundsMap>> backgroundBounds;
    if (concurrent) {
        backgroundBounds = BIND_NO_PROPAGATE([
            streamIds = GetOrCrash(computations, *concurrent)->AllStreamIds,
            reports = GetValues(GetOrCrash(result.PartitionReports, *concurrent).Current)
        ] {
            return CollectCurrentBounds(streamIds, reports, /*background*/ true);
        }).AsyncVia(scanInvoker)
            .Run();
    }
    auto cancelScan = Finally([&] {
        if (backgroundBounds && !backgroundBounds.IsSet()) {
            backgroundBounds.Cancel(TError("The controller iteration ended"));
        }
    });
    for (const auto& [computationId, spec] : computations) {
        if (uncovered.contains(computationId)) {
            continue;
        }
        auto& nodes = result.PartitionReports[computationId];
        auto localBounds = concurrent == computationId
            ? NConcurrency::WaitFor(std::exchange(backgroundBounds, {}).AsUnique())
                .ValueOrThrow()
            : CollectCurrentBounds(spec->AllStreamIds, nodes.Current | std::views::values, /*background*/ false);
        if (!localBounds) {
            uncovered.insert(computationId);
            continue;
        }
        if (!result.Computations[computationId].HasCurrentPoints) {
            for (const auto& streamId : spec->AllStreamIds) {
                (*localBounds)[streamId] = TStreamInflightBounds{};
            }
        }
        if (!localBounds->empty()) {
            result.LocalBounds.emplace(computationId, std::move(*localBounds));
        }
        try {
            const auto partitions = GetKeys(nodes.Current);
            auto snapshot = coordinator->ObserveProgress(computationId, partitions, view);
            if (!coordinator->IsFullCoverage(snapshot.Topology, partitions, view)) {
                uncovered.insert(computationId);
                continue;
            }
            auto& observation = result.Computations[computationId];
            auto& source = snapshot.SourceProgress
                .ValueOrThrow();
            observation.Groups = std::move(source.Groups);
            observation.UnavailableGroups = std::move(source.UnavailableGroups);
            nodes.Future = std::move(source.FuturePartitions);
            nodes.ReadAlignmentExcludedKeys = std::move(source.ReadAlignmentExcludedKeys);
            const auto& sources = GetOrCrash(execution->PipelineSpec->GetValue()->Computations, computationId)->SourceStreams;
            for (const auto& [streamId, future] : nodes.Future) {
                // Use the coordinator's output projection only in the absence of local reports.
                if (!observation.JobReports.empty() && !sources.contains(streamId)) {
                    continue;
                }
                observation.FutureBounds.emplace(streamId, future.Bounds);
                auto& aggregate = result.LocalBounds[computationId].try_emplace(streamId, completed).first->second;
                MergeInflightBounds(&aggregate, future.Bounds);
            }
        } catch (const std::exception& ex) {
            YT_TLOG_EVENT(PublicControllerLogger, NLogging::ELogLevel::Warning, "Failed to collect progress coverage")
                .With("ComputationId", computationId)
                .With(TError(ex));
            uncovered.insert(computationId);
        }
    }
    for (const auto& computationId : uncovered) {
        result.Computations.erase(computationId);
    }
    // Older reports identify the owners of historical points. Live metrics and GC require the current epoch.
    uncovered.insert(olderReports.begin(), olderReports.end());
    for (const auto& computationId : uncovered) {
        result.PartitionReports.erase(computationId);
        result.LocalBounds.erase(computationId);
    }
    return result;
}

bool HasSameProgressCoverage(
    const TComputationProgressObservation& sampled,
    const TComputationProgressObservation& fresh)
{
    if (sampled.JobReports.size() != fresh.JobReports.size() ||
        sampled.Groups != fresh.Groups ||
        sampled.UnavailableGroups != fresh.UnavailableGroups)
    {
        return false;
    }
    for (const auto& [jobId, report] : fresh.JobReports) {
        const auto* prior = sampled.JobReports.FindPtr(jobId);
        const auto previousPoint = prior ? GetLatestInflightPoint(**prior) : nullptr;
        const auto currentPoint = GetLatestInflightPoint(*report);
        if (!previousPoint || !currentPoint || (*prior)->epoch() != report->epoch() ||
            previousPoint->commit_timestamp() != currentPoint->commit_timestamp())
        {
            return false;
        }
        // The reports cover the same computation and use the same stream order.
        const auto& before = (*prior)->stream_reports();
        const auto& after = report->stream_reports();
        if (!std::ranges::equal(before.ids(), after.ids())) {
            return false;
        }
        for (const auto& [previous, stream] : Zip(before.values(), after.values())) {
            if (YT_OPTIONAL_FROM_PROTO(stream.inflight_metrics(), unavailable_timestamp) !=
                YT_OPTIONAL_FROM_PROTO(previous.inflight_metrics(), unavailable_timestamp))
            {
                return false;
            }
        }
    }
    return sampled.FutureBounds == fresh.FutureBounds;
}

std::optional<TSystemTimestamp> GetWindowReadAlignmentWatermark(
    const TFlowViewPtr& view,
    const TComputationSpecPtr& spec,
    const TPartitionProgressReports& reports)
{
    if (!spec->WatermarkStrategy->WatermarkAlignment || spec->OutputStreamIds.empty() || reports.ReadAlignmentExcludedKeys.empty()) {
        return std::nullopt;
    }

    const auto& layout = view->State->ExecutionSpec->Layout;
    auto eligible = InfinitySystemTimestamp;
    bool hasExcluded = false;
    bool hasEligible = false;
    for (const auto& [partitionId, report] : reports.Current) {
        const auto& key = GetOrCrash(layout->Partitions, partitionId)->SourceKey;
        if (!key) {
            continue;
        }
        if (reports.ReadAlignmentExcludedKeys.contains(*key)) {
            hasExcluded = true;
            continue;
        }
        hasEligible = true;
        for (const auto& output : spec->OutputStreamIds) {
            auto watermark = view->State->CurrentTimestamp;
            if (report) {
                const auto* stream = FindJobStream(report->stream_reports(), output.Underlying());
                YT_VERIFY(stream);
                watermark = TSystemTimestamp(stream->event_watermark());
            }
            eligible = std::min(eligible, watermark);
        }
    }
    if (!hasExcluded || !hasEligible) {
        return std::nullopt;
    }

    auto published = InfinitySystemTimestamp;
    for (const auto& output : spec->OutputStreamIds) {
        published = std::min(published, GetOrCrash(view->State->Progress->Streams, output)->Progress->EventWatermark);
    }
    return std::max(eligible, published);
}

namespace {

struct TWatermarkRange
{
    TSystemTimestamp Min = InfinitySystemTimestamp;
    TSystemTimestamp Max = ZeroSystemTimestamp;

    void Add(TSystemTimestamp value)
    {
        Min = std::min(Min, value);
        Max = std::max(Max, value);
    }

    double GetDifference() const
    {
        if (Min == ZeroSystemTimestamp || Min == InfinitySystemTimestamp) {
            return -1;
        }
        return Max.Underlying() - Min.Underlying();
    }
};

void MergeMinTriggerTimestamp(std::optional<TSystemTimestamp>* current, std::optional<TSystemTimestamp> value)
{
    if (value) {
        *current = std::min(current->value_or(*value), *value);
    }
}

struct TLiveStreamMetrics
{
    TInflightMetricsPtr Metrics;
    TWatermarkRange SystemWatermarks;
    TWatermarkRange EventWatermarks;
    std::optional<TSystemTimestamp> MinTriggerTimestamp;
    TSystemTimestamp ReadyWatermark;
    bool ReadyWatermarkUnknown = false;
    const TTimerTriggerCondition* Condition = nullptr;

    void Add(
        const TJobStatus::TStream& report,
        const TInflightMetricsPtr& metrics,
        const TPipelineWatermarkHistoryPtr& history,
        TSystemTimestamp now)
    {
        const auto systemWatermark = TSystemTimestamp(report.system_watermark());
        const auto trigger = YT_APPLY_PROTO_OPTIONAL(report, min_trigger_timestamp, TSystemTimestamp);
        SystemWatermarks.Add(systemWatermark);
        EventWatermarks.Add(TSystemTimestamp(report.event_watermark()));
        MergeMinTriggerTimestamp(&MinTriggerTimestamp, trigger);
        InPlaceMergeInflightMetrics(Metrics, metrics, EInflightMerge::Sum, /*allowPartial*/ true);
        if (Condition && !ReadyWatermarkUnknown) {
            auto candidate = ResolvePartitionReadyWatermark(
                *Condition,
                trigger,
                systemWatermark,
                *history,
                now);
            if (candidate) {
                ReadyWatermark = std::min(ReadyWatermark, *candidate);
            } else {
                ReadyWatermarkUnknown = true;
            }
        }
    }
};

using TLiveStreamMetricsMap = THashMap<TStreamId, TLiveStreamMetrics>;

template <class TReports>
TLiveStreamMetricsMap CollectLiveStreamMetrics(
    TLiveStreamMetricsMap result,
    const TReports& reports,
    const TPipelineWatermarkHistoryPtr& history,
    const TInflightMetricsPtr& completedMetrics,
    TSystemTimestamp now,
    bool background)
{
    const auto streams = IndexStreams(&result);
    auto metrics = New<TInflightMetrics>();
    // Completed partitions have identical watermarks and zero lifecycle metrics.
    bool sawCompleted = false;
    i64 count = 0;
    for (const auto& report : reports) {
        if (background && ++count % 512 == 0) {
            NConcurrency::Yield();
        }
        if (!report) {
            if (!sawCompleted) {
                for (auto& [streamId, stream] : result) {
                    stream.SystemWatermarks.Add(now);
                    stream.EventWatermarks.Add(now);
                    InPlaceMergeInflightMetrics(stream.Metrics, completedMetrics, EInflightMerge::Sum, /*allowPartial*/ true);
                }
                sawCompleted = true;
            }
            continue;
        }

        const auto& streamReports = report->stream_reports();
        YT_VERIFY(streamReports.ids_size() == std::ssize(result));
        for (const auto& [streamId, stream] : Zip(streamReports.ids(), streamReports.values())) {
            FromProto(metrics.Get(), stream.inflight_metrics());
            GetOrCrash(streams, std::string_view(streamId))->Add(stream, metrics, history, now);
        }
    }
    return result;
}

TStreamTraverseDataPtr ProjectStreamStatus(const TStreamStatusPtr& status)
{
    auto result = New<TStreamTraverseData>();
    result->Epoch = status->Progress->Epoch;
    result->State = status->Progress->State;
    result->SystemWatermark = status->Progress->SystemWatermark;
    result->EventWatermark = status->Progress->EventWatermark;
    result->InflightMetrics = status->InflightMetrics;
    result->MinTriggerTimestamp = status->MinTriggerTimestamp;
    result->ReadyWatermark = status->ReadyWatermark;
    result->ReadyWatermarkUnknown = status->ReadyWatermarkUnknown;
    return result;
}

TStreamStatusPtr MergeStatuses(const auto& streams, i64 epoch, TSystemTimestamp now)
{
    auto result = New<TStreamStatus>();
    result->Progress->Epoch = epoch;
    result->Progress->State = EStreamState::Completed;
    result->Progress->SystemWatermark = now;
    result->Progress->EventWatermark = now;
    result->Bounds = MakeCompletedInflightBounds();
    result->Time = streams.empty() ? NTransactionClient::NullTimestamp : (*streams.begin())->Time;
    auto ready = now;
    bool hasReady = false;
    for (const auto& stream : streams) {
        result->Time = std::min(result->Time, stream->Time);
        const auto& progress = stream->Progress;
        result->Progress->Epoch = std::min(result->Progress->Epoch, progress->Epoch);
        result->Progress->State = std::min(result->Progress->State, progress->State);
        result->Progress->SystemWatermark = std::min(result->Progress->SystemWatermark, progress->SystemWatermark);
        result->Progress->EventWatermark = std::min(result->Progress->EventWatermark, progress->EventWatermark);
        MergeMinTriggerTimestamp(&result->MinTriggerTimestamp, stream->MinTriggerTimestamp);
        MergeInflightBounds(&result->Bounds, stream->Bounds);
        InPlaceMergeInflightMetrics(result->InflightMetrics, stream->InflightMetrics, EInflightMerge::Sum, /*allowPartial*/ true);
        ready = std::min(ready, stream->ReadyWatermark.value_or(progress->SystemWatermark));
        hasReady |= stream->ReadyWatermark.has_value();
        result->ReadyWatermarkUnknown |= stream->ReadyWatermarkUnknown;
    }
    if (hasReady && !result->ReadyWatermarkUnknown) {
        result->ReadyWatermark = ready;
    }
    return result;
}

} // namespace

void FinalizeWindowStatus(
    const TFlowViewPtr& view,
    const TWindowObservations& observations,
    const TWindowProgressResult& result,
    const TPipelineStatusPtr& previous,
    const IInvokerPtr& scanInvoker)
{
    const auto& execution = view->State->ExecutionSpec;
    const auto& projection = view->State->TraverseData;
    const auto previousInputWatermark = previous ? previous->InputSystemWatermark : projection->InputSystemWatermark;
    const auto epoch = execution->GetEpoch();
    const auto now = view->State->CurrentTimestamp;

    auto pipeline = New<TPipelineStatus>();
    pipeline->Epoch = epoch;

    std::vector<TStreamStatusPtr> sources;
    std::vector<TStreamStatusPtr> timers;
    std::vector<TStreamStatusPtr> visitors;
    std::vector<TStreamStatusPtr> outputs;
    const auto completedMetrics = MakeCompletedInflightMetrics();
    const bool gcCovered = !execution->Layout->GetUpdated() && view->EphemeralState->TraverseUncoveredComputations.empty();
    const auto& computations = execution->PipelineSpec->GetValue()->Computations;
    const auto& extended = execution->ExtendedPipelineSpec->GetValue()->Computations;
    const auto concurrent = FindConcurrentComputation(scanInvoker, computations, [&] (const auto& computationId, const auto& spec) {
        // Timer resolution needs the scheduler-owned watermark history.
        return spec->TimerStreams.empty() && IsLargeWindowScan(observations.PartitionReports.FindPtr(computationId), GetOrCrash(extended, computationId)->AllStreamIds.size());
    });
    auto takeMetrics = [&] (const TComputationId& computation, const TTimerTriggerConditions& conditions) {
        const auto& statuses = GetOrCrash(result.Streams, computation);
        TLiveStreamMetricsMap metrics;
        metrics.reserve(statuses.size());
        for (const auto& [streamId, status] : statuses) {
            auto& stream = metrics[streamId];
            stream.Metrics = std::move(status->InflightMetrics);
            stream.ReadyWatermark = now;
            stream.Condition = conditions.FindPtr(streamId);
        }
        return metrics;
    };
    TFuture<TLiveStreamMetricsMap> backgroundMetrics;
    if (concurrent) {
        backgroundMetrics = BIND_NO_PROPAGATE([
            metrics = takeMetrics(*concurrent, {}),
            reports = GetValues(GetOrCrash(observations.PartitionReports, *concurrent).Current),
            completedMetrics,
            now
        ] () mutable {
            return CollectLiveStreamMetrics(std::move(metrics), reports, nullptr, completedMetrics, now, /*background*/ true);
        }).AsyncVia(scanInvoker)
            .Run();
    }
    auto cancelScan = Finally([&] {
        if (backgroundMetrics && !backgroundMetrics.IsSet()) {
            backgroundMetrics.Cancel(TError("The controller iteration ended"));
        }
    });
    for (const auto& [computation, spec] : computations) {
        auto& node = projection->Computations[computation] = New<TNodeTraverseData>();
        const auto* nodes = observations.PartitionReports.FindPtr(computation);
        const auto& streamIds = GetOrCrash(extended, computation)->AllStreamIds;
        if (nodes) {
            view->EphemeralState->StreamTraverseDataMetrics[computation].clear();
        }
        if (streamIds.empty()) {
            continue;
        }
        const auto& statuses = GetOrCrash(result.Streams, computation);
        const auto conditions = BuildTimerTriggerConditions(spec->TimerStreams, spec->StreamsDependency);
        TLiveStreamMetricsMap liveMetrics;
        if (nodes) {
            liveMetrics = concurrent == computation
                ? NConcurrency::WaitFor(std::exchange(backgroundMetrics, {}).AsUnique())
                    .ValueOrThrow()
                : CollectLiveStreamMetrics(
                    takeMetrics(computation, conditions),
                    nodes->Current | std::views::values,
                    view->State->WatermarkHistory,
                    completedMetrics,
                    now,
                    /*background*/ false);
        }
        for (const auto& streamId : streamIds) {
            const bool input = spec->InputStreamIds.contains(streamId);
            const auto globalId = MakeGlobalStreamId(computation, streamId, spec);
            const auto& status = GetOrCrash(statuses, streamId);
            const auto* condition = conditions.FindPtr(streamId);
            status->ReadyWatermarkUnknown = condition && !nodes;
            if (nodes) {
                auto& live = GetOrCrash(liveMetrics, streamId);
                status->MinTriggerTimestamp = live.MinTriggerTimestamp;
                status->ReadyWatermarkUnknown = live.ReadyWatermarkUnknown;
                if (condition && !status->ReadyWatermarkUnknown) {
                    status->ReadyWatermark = std::max(live.ReadyWatermark, status->Progress->SystemWatermark);
                }
                if (const auto* future = nodes->Future.FindPtr(streamId)) {
                    live.SystemWatermarks.Add(future->Bounds.MinSystemTimestamp.value_or(now));
                    live.EventWatermarks.Add(future->Bounds.MinEventTimestamp.value_or(now));
                    InPlaceMergeInflightMetrics(live.Metrics, future->Metrics, EInflightMerge::Sum, /*allowPartial*/ true);
                }
                auto& spread = view->EphemeralState->StreamTraverseDataMetrics[computation][streamId] = New<TStreamTraverseDataMetrics>();
                spread->SystemWatermarkMinMaxDifference = live.SystemWatermarks.GetDifference();
                spread->EventWatermarkMinMaxDifference = live.EventWatermarks.GetDifference();
                status->InflightMetrics = std::move(live.Metrics);
            } else if (previous) {
                const auto* oldStatuses = input ? previous->ConsumerInputs.FindPtr(computation) : &previous->Streams;
                if (const auto* old = oldStatuses ? oldStatuses->FindPtr(globalId) : nullptr) {
                    status->InflightMetrics = (*old)->InflightMetrics;
                    status->MinTriggerTimestamp = (*old)->MinTriggerTimestamp;
                }
            }
            if (input) {
                pipeline->ConsumerInputs[computation].emplace(streamId, status);
                continue;
            }
            pipeline->Streams.emplace(globalId, status);
            node->Streams[streamId] = projection->Streams[globalId] = ProjectStreamStatus(status);
            auto* group = &outputs;
            if (spec->SourceStreams.contains(streamId)) {
                group = &sources;
            } else if (spec->TimerStreams.contains(streamId)) {
                group = &timers;
            } else if (spec->KeyVisitorStreams.contains(streamId)) {
                group = &visitors;
            }
            group->push_back(status);
        }
    }
    pipeline->UnitedSourceStream = MergeStatuses(sources, epoch, now);
    pipeline->UnitedTimerStream = MergeStatuses(timers, epoch, now);
    pipeline->UnitedKeyVisitorStream = MergeStatuses(visitors, epoch, now);
    pipeline->UnitedOutputStream = MergeStatuses(outputs, epoch, now);
    pipeline->UnitedStream = MergeStatuses(pipeline->Streams | std::views::values, epoch, now);
    pipeline->InputSystemWatermark = gcCovered ? std::max(previousInputWatermark, result.InputSystemWatermark) : previousInputWatermark;

    // Consumers constrain drain but must not count the producer's backlog twice.
    const auto& united = pipeline->UnitedStream->Progress;
    for (const auto& [computation, inputs] : pipeline->ConsumerInputs) {
        const auto& node = GetOrCrash(projection->Computations, computation);
        for (const auto& [streamId, consumer] : inputs) {
            united->State = std::min(united->State, consumer->Progress->State);
            united->Epoch = std::min(united->Epoch, consumer->Progress->Epoch);
            const auto& producer = GetOrCrash(projection->Streams, streamId);
            node->Streams[streamId] = BuildConsumerStreamTraverseData(ProjectStreamStatus(consumer), producer);
        }
    }
    projection->UnitedSourceStream = ProjectStreamStatus(pipeline->UnitedSourceStream);
    projection->UnitedTimerStream = ProjectStreamStatus(pipeline->UnitedTimerStream);
    projection->UnitedKeyVisitorStream = ProjectStreamStatus(pipeline->UnitedKeyVisitorStream);
    projection->UnitedOutputStream = ProjectStreamStatus(pipeline->UnitedOutputStream);
    projection->UnitedStream = ProjectStreamStatus(pipeline->UnitedStream);
    projection->InputSystemWatermark = pipeline->InputSystemWatermark;
    view->State->Progress = std::move(pipeline);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow::NController
