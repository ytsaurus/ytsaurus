#include "window_status.h"

#include "private.h"
#include "watermark.h"

#include <yt/yt/flow/library/cpp/common/trigger_condition.h>

#include <yt/yt/flow/library/cpp/partitioning/partitioning_coordinator.h>

#include <yt/yt/core/misc/collection_helpers.h>

#include <algorithm>

namespace NYT::NFlow::NController {

////////////////////////////////////////////////////////////////////////////////

void TCurrentStreamState::Add(const TStreamInflightBounds& bounds)
{
    Empty &= bounds.Empty;
    Suspended &= bounds.Suspended;
    EmptyOrSuspended &= bounds.Empty || bounds.Suspended;
}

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
    THashSet<TComputationId> olderReports;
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
        result.Computations[computation].JobReports.emplace(status->JobId, report);
        if (point) {
            for (const auto& [streamId, bounds] : point->Bounds) {
                result.LocalStates[computation][streamId].Add(bounds);
            }
        }
        result.PartitionReports[computation].Current.emplace(partitionId, report);
    }
    for (const auto& [computationId, _] : computations) {
        auto& nodes = result.PartitionReports[computationId];
        if (execution->Layout->GetUpdated() || uncovered.contains(computationId)) {
            uncovered.insert(computationId);
            continue;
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
            nodes.Future = std::move(source.FuturePartitions);
            nodes.ReadAlignmentExcludedKeys = std::move(source.ReadAlignmentExcludedKeys);
            for (const auto& [streamId, future] : nodes.Future) {
                observation.FutureBounds.emplace(streamId, future.Bounds);
                result.LocalStates[computationId][streamId].Add(future.Bounds);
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
        result.LocalStates.erase(computationId);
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

void ClampWindowStates(const TFlowViewPtr& view, const TWindowObservations& observations)
{
    struct TNode
    {
        TCurrentStreamState Local;
        std::vector<TStreamStatus*> Parents;
        bool Resolved = false;
    };

    const auto& execution = view->State->ExecutionSpec;
    const auto& pipeline = view->State->Progress;
    const auto& extended = execution->ExtendedPipelineSpec->GetValue();
    THashMap<TStreamStatus*, TNode> nodes;
    for (const auto& [computationId, spec] : execution->PipelineSpec->GetValue()->Computations) {
        auto getStatus = [&] (const TStreamId& localId) {
            auto& status = spec->InputStreamIds.contains(localId)
                ? pipeline->ConsumerInputs[computationId][localId]
                : pipeline->Streams[MakeGlobalStreamId(computationId, localId, spec)];
            if (!status) {
                status = New<TStreamStatus>();
            }
            return status.Get();
        };
        for (const auto& localId : GetOrCrash(extended->Computations, computationId)->AllStreamIds) {
            auto* status = getStatus(localId);
            auto& node = nodes[status];
            if (status->Progress->Epoch != execution->GetEpoch() ||
                (!observations.PartitionReports.contains(computationId) && !observations.LocalStates.contains(computationId)))
            {
                status->Progress->State = EStreamState::Active;
            } else if (const auto* states = observations.LocalStates.FindPtr(computationId)) {
                node.Local = GetOrDefault(*states, localId, TCurrentStreamState{});
            }
            if (spec->InputStreamIds.contains(localId)) {
                auto& producer = pipeline->Streams[localId];
                if (!producer) {
                    producer = New<TStreamStatus>();
                }
                node.Parents.push_back(producer.Get());
            }
            for (const auto& parentId : GetOrDefault(spec->StreamsDependency, localId, {})) {
                if (parentId == localId && spec->AllowTimerSelfDependency && spec->TimerStreams.contains(localId)) {
                    continue;
                }
                node.Parents.push_back(getStatus(parentId));
            }
        }
    }

    auto resolve = [&] (auto& self, TStreamStatus* status) -> EStreamState {
        auto& node = GetOrCrash(nodes, status);
        auto& state = status->Progress->State;
        if (!node.Resolved) {
            auto upstream = EStreamState::Completed;
            for (auto* parent : node.Parents) {
                upstream = std::min(upstream, self(self, parent));
            }
            auto limit = EStreamState::Active;
            if (node.Local.Empty && upstream == EStreamState::Completed) {
                limit = EStreamState::Completed;
            } else if (node.Local.Suspended || (node.Local.EmptyOrSuspended && upstream >= EStreamState::Drained)) {
                limit = EStreamState::Drained;
            }
            state = std::min(state, limit);
            node.Resolved = true;
        }
        return state;
    };
    for (const auto& [status, _] : nodes) {
        resolve(resolve, status);
    }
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

void MergeMinTriggerTimestamp(std::optional<TSystemTimestamp>* current, std::optional<TSystemTimestamp> value)
{
    if (value) {
        *current = std::min(current->value_or(*value), *value);
    }
}

TStreamStatusPtr MergeStatuses(const std::vector<TStreamStatusPtr>& streams, i64 epoch, TSystemTimestamp now)
{
    auto result = New<TStreamStatus>();
    result->Progress->Epoch = epoch;
    result->Progress->State = EStreamState::Completed;
    result->Progress->SystemWatermark = now;
    result->Progress->EventWatermark = now;
    result->Bounds.Empty = true;
    result->Bounds.Suspended = true;
    auto ready = now;
    bool hasReady = false;
    for (const auto& stream : streams) {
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
    if (!streams.empty()) {
        result->Time = (*std::ranges::min_element(streams, {}, [] (const auto& stream) {
            return stream->Time;
        }))->Time;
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
    TSystemTimestamp previousInputWatermark)
{
    const auto& execution = view->State->ExecutionSpec;
    const auto& pipeline = view->State->Progress;
    const auto& projection = view->State->TraverseData;
    const auto epoch = execution->GetEpoch();
    const auto now = view->State->CurrentTimestamp;

    std::vector<TStreamStatusPtr> sources;
    std::vector<TStreamStatusPtr> timers;
    std::vector<TStreamStatusPtr> visitors;
    std::vector<TStreamStatusPtr> outputs;
    const auto completedMetrics = MakeCompletedInflightMetrics();
    const bool gcCovered = !execution->Layout->GetUpdated() && view->EphemeralState->TraverseUncoveredComputations.empty();
    ClampWindowStates(view, observations);
    auto consumerState = EStreamState::Completed;
    auto consumerEpoch = epoch;
    for (const auto& [computation, spec] : execution->PipelineSpec->GetValue()->Computations) {
        const auto* nodes = observations.PartitionReports.FindPtr(computation);
        const auto& streamIds = GetOrCrash(execution->ExtendedPipelineSpec->GetValue()->Computations, computation)->AllStreamIds;
        if (nodes) {
            view->EphemeralState->StreamTraverseDataMetrics[computation].clear();
        }
        auto conditions = BuildTimerTriggerConditions(spec->TimerStreams, spec->StreamsDependency);
        for (const auto& streamId : streamIds) {
            const bool input = spec->InputStreamIds.contains(streamId);
            const auto globalId = MakeGlobalStreamId(computation, streamId, spec);
            auto& status = input ? pipeline->ConsumerInputs[computation][streamId] : pipeline->Streams[globalId];
            if (!status) {
                status = New<TStreamStatus>();
            }
            const auto* condition = conditions.FindPtr(streamId);
            auto metrics = New<TInflightMetrics>();
            auto ready = now;
            status->ReadyWatermark.reset();
            status->ReadyWatermarkUnknown = condition && !nodes;
            if (nodes) {
                status->MinTriggerTimestamp.reset();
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
                    systemWatermarks.Add(future->Bounds.MinSystemTimestamp.value_or(InfinitySystemTimestamp));
                    eventWatermarks.Add(future->Bounds.MinEventTimestamp.value_or(InfinitySystemTimestamp));
                    InPlaceMergeInflightMetrics(metrics, future->Metrics, EInflightMerge::Sum, /*allowPartial*/ true);
                }
                auto& spread = view->EphemeralState->StreamTraverseDataMetrics[computation][streamId] = New<TStreamTraverseDataMetrics>();
                spread->SystemWatermarkMinMaxDifference = systemWatermarks.GetDifference();
                spread->EventWatermarkMinMaxDifference = eventWatermarks.GetDifference();
                status->InflightMetrics = std::move(metrics);
            }
            if (condition && !status->ReadyWatermarkUnknown) {
                status->ReadyWatermark = std::max(ready, status->Progress->SystemWatermark);
            }
            if (input) {
                consumerState = std::min(consumerState, status->Progress->State);
                consumerEpoch = std::min(consumerEpoch, status->Progress->Epoch);
                continue;
            }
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
    pipeline->UnitedStream = MergeStatuses(GetValues(pipeline->Streams), epoch, now);
    pipeline->UnitedStream->Progress->State = std::min(pipeline->UnitedStream->Progress->State, consumerState);
    pipeline->UnitedStream->Progress->Epoch = std::min(pipeline->UnitedStream->Progress->Epoch, consumerEpoch);
    pipeline->InputSystemWatermark = gcCovered ? std::max(previousInputWatermark, pipeline->InputSystemWatermark) : previousInputWatermark;

    // Keep the legacy FlowView readable for clients that consume TraverseData.
    for (const auto& [computation, spec] : execution->PipelineSpec->GetValue()->Computations) {
        auto& node = projection->Computations[computation] = New<TNodeTraverseData>();
        const auto& ids = GetOrCrash(execution->ExtendedPipelineSpec->GetValue()->Computations, computation)->AllStreamIds;
        for (const auto& streamId : ids) {
            if (spec->InputStreamIds.contains(streamId)) {
                const auto& consumer = GetOrCrash(GetOrCrash(pipeline->ConsumerInputs, computation), streamId);
                const auto& producer = GetOrCrash(pipeline->Streams, streamId);
                node->Streams[streamId] = BuildConsumerStreamTraverseData(ProjectStreamStatus(consumer), ProjectStreamStatus(producer));
            } else {
                const auto globalId = MakeGlobalStreamId(computation, streamId, spec);
                node->Streams[streamId] = projection->Streams[globalId] = ProjectStreamStatus(GetOrCrash(pipeline->Streams, globalId));
            }
        }
    }
    projection->UnitedSourceStream = ProjectStreamStatus(pipeline->UnitedSourceStream);
    projection->UnitedTimerStream = ProjectStreamStatus(pipeline->UnitedTimerStream);
    projection->UnitedKeyVisitorStream = ProjectStreamStatus(pipeline->UnitedKeyVisitorStream);
    projection->UnitedOutputStream = ProjectStreamStatus(pipeline->UnitedOutputStream);
    projection->UnitedStream = ProjectStreamStatus(pipeline->UnitedStream);
    projection->InputSystemWatermark = pipeline->InputSystemWatermark;
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow::NController
