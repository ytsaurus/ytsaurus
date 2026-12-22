#include "partitioning_helpers.h"

#include <yt/yt/flow/library/cpp/common/flow_view.h>

namespace NYT::NFlow {

using namespace NYT::NLogging;

////////////////////////////////////////////////////////////////////////////////

TBlockedStreamComputer::TBlockedStreamComputer(
    const TFlowViewPtr& flowView,
    const THashSet<TPartitionId>& interruptingPartitions,
    const TLogger& logger)
    : Logger(logger.WithMinLevel(ELogLevel::Trace))
    , FlowView_(flowView)
{
    BlockingRanges_[MinKey()] = {MaxKey(), {}};
    for (const auto& partitionId : interruptingPartitions) {
        AddInterruptingPartition(partitionId);
    }
}

void TBlockedStreamComputer::AddInterruptingPartition(const TPartitionId& partitionId)
{
    const auto& executionSpec = FlowView_->State->ExecutionSpec;
    auto partition = GetOrCrash(executionSpec->Layout->Partitions, partitionId);
    const auto& pipelineSpec = executionSpec->PipelineSpec->GetValue();
    const auto& computationSpec = GetOrCrash(pipelineSpec->Computations, partition->ComputationId);
    if (computationSpec->DistributionOrdering == EDistributionOrdering::Relaxed || computationSpec->OutputStreamIds.empty()) {
        return;
    }
    if (!partition->SourceKey && (!partition->LowerKey || !partition->UpperKey)) {
        YT_TLOG_WARNING("Ignoring malformed interrupting partition as a blocked-stream source")
            .With("ComputationId", partition->ComputationId)
            .With("PartitionId", partitionId);
        return;
    }

    auto blockingStreams = computationSpec->OutputStreamIds;
    const auto& statuses = FlowView_->Feedback->PartitionJobStatuses;
    if (const auto* feedback = statuses.FindPtr(partitionId)) {
        if (pipelineSpec->ExperimentalProgressMode == EProgressMode::InflightWindows) {
            const auto& status = (*feedback)->CurrentJobStatus;
            if (partition->CurrentJobId && (*feedback)->CurrentJobId == partition->CurrentJobId &&
                status && status->epoch() == executionSpec->GetEpoch())
            {
                for (const auto& streamId : (*feedback)->LastCompletedOutputStreamIds) {
                    blockingStreams.erase(streamId);
                }
            }
        } else if (const auto& traverse = (*feedback)->LastTraverseData) {
            for (const auto& streamId : computationSpec->OutputStreamIds) {
                const auto* stream = FindJobStream(traverse->streams(), streamId.Underlying());
                if (stream && stream->state() == TJobStatus::TStream::COMPLETED) {
                    blockingStreams.erase(streamId);
                }
            }
        }
    }
    if (blockingStreams.empty()) {
        return;
    }

    YT_TLOG_TRACE("TBlockedStreamComputer: adding not trivial interrupting partition")
        .With("ComputationId", partition->ComputationId)
        .With("PartitionId", partitionId)
        .With("BlockingStreams", ConvertToYsonString(blockingStreams, NYson::EYsonFormat::Text));

    if (partition->SourceKey.has_value()) {
        BlockingKeys_[*partition->SourceKey].insert(blockingStreams.begin(), blockingStreams.end());
        return;
    }
    const auto& lower = partition->LowerKey.value();
    const auto& upper = partition->UpperKey.value();

    auto it = BlockingRanges_.lower_bound(lower);
    if (it == BlockingRanges_.end() || it->first > lower) {
        --it;
    }

    // Now it - first range overlapping with new partition.

    if (it->first < lower) {
        // Split it into two ranges by partition->LowerKey. And skip not overlapping range.
        BlockingRanges_[lower] = it->second;
        it->second.Upper = lower;
        ++it;
    }

    YT_VERIFY(it->first == lower);

    // Process "internal" ranges.
    while (it != BlockingRanges_.end() && it->second.Upper <= upper) {
        it->second.BlockingStreams.insert(blockingStreams.begin(), blockingStreams.end());
        ++it;
    }

    if (it != BlockingRanges_.end() && it->first < upper) {
        // Split and process last part of range.
        BlockingRanges_[upper] = it->second;
        it->second.Upper = upper;
        it->second.BlockingStreams.insert(blockingStreams.begin(), blockingStreams.end());
    }
}

THashSet<TStreamId> TBlockedStreamComputer::GetBlockedStreams(const TKey& lower, const TKey& upper) const
{
    THashSet<TStreamId> blockedStreams;

    auto it = BlockingRanges_.lower_bound(lower);
    if (it == BlockingRanges_.end() || it->first > lower) {
        --it;
    }

    while (it != BlockingRanges_.end() && it->first < upper) {
        blockedStreams.insert(it->second.BlockingStreams.begin(), it->second.BlockingStreams.end());
        ++it;
    }

    YT_TLOG_TRACE("TBlockedStreamComputer: blocked streams computed")
        .With("BlockedStreams", ConvertToYsonString(blockedStreams, NYson::EYsonFormat::Text));

    return blockedStreams;
}

THashSet<TStreamId> TBlockedStreamComputer::GetBlockedStreams(const TKey& sourceKey) const
{
    return GetOrDefault(BlockingKeys_, sourceKey);
}

////////////////////////////////////////////////////////////////////////////////

std::vector<std::pair<TPartitionId, TKeyRange>> GetSortedPartitionRanges(
    const THashMap<TPartitionId, TKeyRange>& partitionRanges)
{
    std::vector<std::pair<TPartitionId, TKeyRange>> sortedRanges(
        partitionRanges.begin(),
        partitionRanges.end());
    Sort(sortedRanges, [] (const auto& lhs, const auto& rhs) {
        return std::tie(lhs.second, lhs.first) < std::tie(rhs.second, rhs.first);
    });
    return sortedRanges;
}

////////////////////////////////////////////////////////////////////////////////

THashMap<TComputationId, i64> ComputeResourceBalancingWorkerCounts(const TFlowViewPtr& flowView)
{
    const auto& executionSpec = flowView->State->ExecutionSpec;
    const auto& jobManagerSpec = executionSpec->DynamicPipelineSpec->GetValue()->JobManager;
    THashMap<TComputationId, THashSet<std::string>> workersByComputation;
    for (const auto& [computationId, spec] : executionSpec->PipelineSpec->GetValue()->Computations) {
        const auto& groupSpec = GetOrDefault(jobManagerSpec->WorkerGroupOverride, spec->WorkerGroup, jobManagerSpec);
        if (groupSpec->BalancerType == EJobBalancerType::ResourceQueue) {
            workersByComputation.emplace(computationId, THashSet<std::string>{});
        }
    }

    if (workersByComputation.empty()) {
        return {};
    }

    const auto& layout = executionSpec->Layout;
    for (const auto& [jobId, job] : layout->Jobs) {
        auto partitionIt = layout->Partitions.find(job->PartitionId);
        if (partitionIt == layout->Partitions.end() ||
            !partitionIt->second->IsWorking() || partitionIt->second->CurrentJobId != jobId)
        {
            continue;
        }

        auto workersIt = workersByComputation.find(partitionIt->second->ComputationId);
        if (workersIt == workersByComputation.end()) {
            continue;
        }

        if (auto workerIt = flowView->State->Workers.find(job->WorkerAddress);
            workerIt != flowView->State->Workers.end() && workerIt->second->IncarnationId == job->WorkerIncarnationId)
        {
            workersIt->second.insert(job->WorkerAddress);
        }
    }

    THashMap<TComputationId, i64> result;
    for (const auto& [computationId, workers] : workersByComputation) {
        result.emplace(computationId, std::ssize(workers));
    }

    return result;
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow
