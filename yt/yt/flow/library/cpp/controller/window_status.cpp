#include "window_status.h"

#include "private.h"
#include "watermark.h"

#include <yt/yt/flow/library/cpp/common/trigger_condition.h>

#include <yt/yt/flow/library/cpp/partitioning/partitioning_coordinator.h>

#include <yt/yt/core/misc/collection_helpers.h>

#include <algorithm>
#include <ranges>

namespace NYT::NFlow::NController {

////////////////////////////////////////////////////////////////////////////////

TWindowObservations CollectWindowObservations(
    const TFlowViewPtr& view,
    NPartitioning::TPartitioningCoordinator* coordinator,
    const THashMap<TJobId, TJobStatusPtr>& jobReports)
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
        const auto* spec = computations.FindPtr(computation);
        if (!spec || partition->State == EPartitionState::Interrupted) {
            continue;
        }
        if (partition->State == EPartitionState::Completed) {
            result.PartitionReports[computation].Current.emplace(partitionId, nullptr);
            continue;
        }
        const auto& status = view->Feedback->GetFreshCurrentJobStatus(partitionId, minUpdate);
        if (!status || !status->Error.IsOK() || status->IsFinished || status->Epoch < 0 || status->Epoch > epoch ||
            !partition->CurrentJobId || status->JobId != *partition->CurrentJobId) {
            uncovered.insert(computation);
            continue;
        }
        const auto& report = GetOrDefault(jobReports, status->JobId, status);
        if (!report || report->JobId != status->JobId || !report->Error.IsOK() || report->IsFinished || report->Epoch < 0 || report->Epoch > epoch) {
            uncovered.insert(computation);
            continue;
        }
        const auto point = report->GetLatestInflightPoint();
        const auto& ids = (*spec)->AllStreamIds;
        if (report->StreamReports.size() != ids.size() || (point && (point->Epoch < 0 || point->Epoch > report->Epoch || point->Bounds.size() != ids.size())) ||
            std::ranges::any_of(ids, [&] (const auto& stream) {
                const auto* feedback = report->StreamReports.FindPtr(stream);
                return !feedback || !*feedback || !(*feedback)->InflightMetrics || (point && !point->Bounds.contains(stream));
            }))
        {
            uncovered.insert(computation);
            continue;
        }
        if (status->Epoch != epoch || report->Epoch != epoch || (point && point->Epoch != epoch)) {
            olderReports.insert(computation);
        }
        auto& current = result.Computations[computation];
        current.HasCurrentPoints &= point && point->Epoch == epoch && report->Epoch == epoch;
        current.JobReports.emplace(status->JobId, report);
        if (point) {
            auto& local = result.LocalBounds[computation];
            for (const auto& [streamId, bounds] : point->Bounds) {
                auto& aggregate = local.try_emplace(streamId, completed).first->second;
                MergeInflightBounds(&aggregate, bounds);
            }
        }
        result.PartitionReports[computation].Current.emplace(partitionId, report);
    }
    for (const auto& [computationId, spec] : computations) {
        if (uncovered.contains(computationId)) {
            continue;
        }
        auto& nodes = result.PartitionReports[computationId];
        try {
            const auto partitions = GetKeys(nodes.Current);
            auto snapshot = coordinator->ObserveProgress(computationId, partitions, view);
            if (!coordinator->IsFullCoverage(snapshot.Topology, partitions, view)) {
                uncovered.insert(computationId);
                continue;
            }
            auto& observation = result.Computations[computationId];
            if (!observation.HasCurrentPoints) {
                for (const auto& stream : spec->AllStreamIds) {
                    result.LocalBounds[computationId][stream] = TStreamInflightBounds{};
                }
            }
            auto& source = snapshot.SourceProgress
                .ValueOrThrow();
            observation.Groups = std::move(source.Groups);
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
    if (sampled.JobReports.size() != fresh.JobReports.size() || sampled.Groups != fresh.Groups) {
        return false;
    }
    for (const auto& [jobId, report] : fresh.JobReports) {
        const auto* prior = sampled.JobReports.FindPtr(jobId);
        const auto previousPoint = prior ? (*prior)->GetLatestInflightPoint() : nullptr;
        const auto currentPoint = report->GetLatestInflightPoint();
        if (!previousPoint || !currentPoint || (*prior)->Epoch != report->Epoch ||
            previousPoint->CommitTimestamp != currentPoint->CommitTimestamp)
        {
            return false;
        }
        for (const auto& [streamId, stream] : report->StreamReports) {
            const auto& previous = GetOrCrash((*prior)->StreamReports, streamId);
            if (stream->InflightMetrics->UnavailableTimestamp != previous->InflightMetrics->UnavailableTimestamp) {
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
    if (!spec->WatermarkStrategy->WatermarkAlignment || spec->OutputStreamIds.empty()) {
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
            const auto watermark = report
                ? GetOrCrash(report->StreamReports, output)->EventWatermark
                : view->State->CurrentTimestamp;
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

void MergeMinTriggerTimestamp(std::optional<TSystemTimestamp>* current, std::optional<TSystemTimestamp> value)
{
    if (value) {
        *current = std::min(current->value_or(*value), *value);
    }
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
    const TPipelineStatusPtr& previous)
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
    for (const auto& [computation, spec] : execution->PipelineSpec->GetValue()->Computations) {
        auto& node = projection->Computations[computation] = New<TNodeTraverseData>();
        const auto* nodes = observations.PartitionReports.FindPtr(computation);
        const auto& streamIds = GetOrCrash(execution->ExtendedPipelineSpec->GetValue()->Computations, computation)->AllStreamIds;
        if (nodes) {
            view->EphemeralState->StreamTraverseDataMetrics[computation].clear();
        }
        if (streamIds.empty()) {
            continue;
        }
        const auto& statuses = GetOrCrash(result.Streams, computation);
        const auto conditions = BuildTimerTriggerConditions(spec->TimerStreams, spec->StreamsDependency);
        for (const auto& streamId : streamIds) {
            const bool input = spec->InputStreamIds.contains(streamId);
            const auto globalId = MakeGlobalStreamId(computation, streamId, spec);
            const auto& status = GetOrCrash(statuses, streamId);
            const auto* condition = conditions.FindPtr(streamId);
            auto ready = now;
            status->ReadyWatermarkUnknown = condition && !nodes;
            if (nodes) {
                const auto& metrics = status->InflightMetrics;
                TWatermarkRange systemWatermarks;
                TWatermarkRange eventWatermarks;
                for (const auto& [_, report] : nodes->Current) {
                    if (!report) {
                        systemWatermarks.Add(now);
                        eventWatermarks.Add(now);
                        InPlaceMergeInflightMetrics(metrics, completedMetrics, EInflightMerge::Sum, /*allowPartial*/ true);
                        continue;
                    }
                    const auto& stream = GetOrCrash(report->StreamReports, streamId);
                    systemWatermarks.Add(stream->SystemWatermark);
                    eventWatermarks.Add(stream->EventWatermark);
                    MergeMinTriggerTimestamp(&status->MinTriggerTimestamp, stream->MinTriggerTimestamp);
                    InPlaceMergeInflightMetrics(metrics, stream->InflightMetrics, EInflightMerge::Sum, /*allowPartial*/ true);
                    if (condition && !status->ReadyWatermarkUnknown) {
                        auto candidate = ResolvePartitionReadyWatermark(
                            *condition,
                            stream->MinTriggerTimestamp,
                            stream->SystemWatermark,
                            *view->State->WatermarkHistory,
                            now);
                        if (candidate) {
                            ready = std::min(ready, *candidate);
                        } else {
                            status->ReadyWatermarkUnknown = true;
                        }
                    }
                }
                if (const auto* future = nodes->Future.FindPtr(streamId)) {
                    systemWatermarks.Add(future->Bounds.MinSystemTimestamp.value_or(now));
                    eventWatermarks.Add(future->Bounds.MinEventTimestamp.value_or(now));
                    InPlaceMergeInflightMetrics(metrics, future->Metrics, EInflightMerge::Sum, /*allowPartial*/ true);
                }
                auto& spread = view->EphemeralState->StreamTraverseDataMetrics[computation][streamId] = New<TStreamTraverseDataMetrics>();
                spread->SystemWatermarkMinMaxDifference = systemWatermarks.GetDifference();
                spread->EventWatermarkMinMaxDifference = eventWatermarks.GetDifference();
                if (condition && !status->ReadyWatermarkUnknown) {
                    status->ReadyWatermark = std::max(ready, status->Progress->SystemWatermark);
                }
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
