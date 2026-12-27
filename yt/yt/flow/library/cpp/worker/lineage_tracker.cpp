#include "lineage_tracker.h"

#include <yt/yt/flow/library/cpp/common/job_lineage_tracker.h>
#include <yt/yt/flow/library/cpp/common/spec.h>

namespace NYT::NFlow::NWorker {

////////////////////////////////////////////////////////////////////////////////

namespace {

class TJobLineageTracker
    : public IJobLineageTracker
{
public:
    TJobLineageTracker(
        TLineageTrackerPtr lineageTracker,
        TComputationId computationId,
        TComputationSpecPtr computationSpec,
        TBufferIOTrackerPtr ioTracker)
        : LineageTracker_(std::move(lineageTracker))
        , ComputationId_(std::move(computationId))
        , ComputationSpec_(std::move(computationSpec))
        , IOTracker_(std::move(ioTracker))
    { }

    void Add(TLineageDelta delta) override
    {
        LineageTracker_->Add(ComputationId_, ComputationSpec_, delta);
        if (IOTracker_) {
            IOTracker_->SetPendingDelta(std::move(delta));
        }
    }

private:
    const TLineageTrackerPtr LineageTracker_;
    const TComputationId ComputationId_;
    const TComputationSpecPtr ComputationSpec_;
    const TBufferIOTrackerPtr IOTracker_;
};

TBufferIOTracker::TVolumes GetVolumes(const TLineageDeltaValue& value)
{
    return {
        .Input = value.InputByteSize + value.InputCount * InputMessageExtraTechnicalMemoryCost,
        .Output = value.ByteSize + value.Count * OutputMessageExtraTechnicalMemoryCost,
    };
}

void AccumulateInputs(
    TBufferIOTracker::TInputVolumeMap* totals,
    const THashMap<TStreamId, TLineageDeltaValue>& parents)
{
    for (const auto& [parent, value] : parents) {
        auto volumes = GetVolumes(value);
        if (volumes.Input > 0) {
            auto& total = (*totals)[parent];
            total.Input += volumes.Input;
            total.Output += volumes.Output;
        }
    }
}

} // namespace

////////////////////////////////////////////////////////////////////////////////

void TLineageTracker::Add(
    const TComputationId& computationId,
    const TComputationSpecPtr& computationSpec,
    const TLineageDelta& delta)
{
    auto guard = Guard(Lock_);
    DoAdd(computationId, computationSpec, delta, TInstant::Now());
}

void TLineageTracker::Add(
    const TComputationId& computationId,
    const TComputationSpecPtr& computationSpec,
    const TLineageDelta& delta,
    TInstant now)
{
    auto guard = Guard(Lock_);
    DoAdd(computationId, computationSpec, delta, now);
}

void TLineageTracker::DoAdd(
    const TComputationId& computationId,
    const TComputationSpecPtr& computationSpec,
    const TLineageDelta& delta,
    TInstant now)
{
    LastObservationTime_ = std::max(now, LastObservationTime_);

    auto updateEdge = [&] (
        const TStreamId& localOutputStreamId,
        const TStreamId& localParentStreamId,
        const TLineageDeltaValue& value) {
        const auto outputStreamId = MakeGlobalStreamId(computationId, localOutputStreamId, computationSpec);
        const auto parentStreamId = MakeGlobalStreamId(computationId, localParentStreamId, computationSpec);
        auto& counters = Counters_[outputStreamId][parentStreamId];
        counters.CountCounter.Add(value.Count, now);
        counters.ByteCounter.Add(value.ByteSize, now);
        counters.InputCountCounter.Add(value.InputCount, now);
        counters.InputByteCounter.Add(value.InputByteSize, now);
        counters.LastUpdateTime = std::max(counters.LastUpdateTime, now);
    };

    for (const auto& [localOutputStreamId, parentDeltas] : delta) {
        const auto* parentStreamIds = computationSpec->StreamsDependency.FindPtr(localOutputStreamId);
        YT_VERIFY(parentStreamIds);
        for (const auto& [localParentStreamId, _] : parentDeltas) {
            YT_VERIFY(parentStreamIds->contains(localParentStreamId));
        }
    }

    for (const auto& [localOutputStreamId, localParentStreamIds] : computationSpec->StreamsDependency) {
        for (const auto& localParentStreamId : localParentStreamIds) {
            TLineageDeltaValue value;
            if (auto outputIt = delta.find(localOutputStreamId); outputIt != delta.end()) {
                if (auto parentIt = outputIt->second.find(localParentStreamId); parentIt != outputIt->second.end()) {
                    value = parentIt->second;
                }
            }
            updateEdge(localOutputStreamId, localParentStreamId, value);
        }
    }
}

TLineageRatios TLineageTracker::GetRatios(TInstant now)
{
    auto guard = Guard(Lock_);
    return DoGetRatios(std::max(now, LastObservationTime_));
}

TLineageRatios TLineageTracker::DoGetRatios(TInstant now)
{
    TLineageRatios result;
    for (auto outputIt = Counters_.begin(); outputIt != Counters_.end();) {
        auto& parentCounters = outputIt->second;
        for (auto parentIt = parentCounters.begin(); parentIt != parentCounters.end();) {
            if (parentIt->second.LastUpdateTime + LineageRetentionTime <= now) {
                auto staleIt = parentIt++;
                parentCounters.erase(staleIt);
                continue;
            }
            auto getRatio = [now] (const TDecayedSum& output, const TDecayedSum& input) -> std::optional<TWeightedRatio> {
                if (input.GetLastValue() == 0) {
                    return std::nullopt;
                }
                TWeightedRatio result;
                result.Ratio = output.GetLastValue() / input.GetLastValue();
                result.Weight = input.GetDecayedValue(now);
                return result;
            };
            const auto& counters = parentIt->second;
            auto& ratio = result[outputIt->first][parentIt->first];
            ratio.Count = getRatio(counters.CountCounter, counters.InputCountCounter);
            ratio.ByteSize = getRatio(counters.ByteCounter, counters.InputByteCounter);
            ++parentIt;
        }
        if (parentCounters.empty()) {
            auto emptyIt = outputIt++;
            Counters_.erase(emptyIt);
        } else {
            ++outputIt;
        }
    }
    return result;
}

////////////////////////////////////////////////////////////////////////////////

void TBufferIOTracker::Reset(bool enabled)
{
    auto guard = Guard(Lock_);
    Enabled_ = enabled;
    Pending_.clear();
    Committed_ = {};
}

void TBufferIOTracker::SetPendingDelta(TLineageDelta delta)
{
    auto guard = Guard(Lock_);
    if (Enabled_) {
        // Transform and SwiftMap each register one result per serialized iteration.
        Pending_.swap(delta);
    }
}

void TBufferIOTracker::Commit()
{
    TLineageDelta first;
    TLineageDelta delta;
    auto guard = Guard(Lock_);
    if (Pending_.empty()) {
        return;
    }

    delta.swap(Pending_);
    if (Committed_.Single.empty() && Committed_.Totals.empty()) {
        // Keep a lone edge inline so the job can release its delta before the manager tick.
        auto& edge = Committed_.Edge;
        if (delta.size() == 1 && delta.begin()->second.size() == 1) {
            const auto& [output, parents] = *delta.begin();
            const auto& [parent, value] = *parents.begin();
            auto volumes = GetVolumes(value);
            if (!(volumes.Input > 0)) {
                return;
            }

            if (!edge) {
                edge = TEdge{
                    .Output = output,
                    .Parent = parent,
                    .Volumes = volumes,
                };
                return;
            }

            if (edge->Output == output && edge->Parent == parent) {
                edge->Volumes.Input += volumes.Input;
                edge->Volumes.Output += volumes.Output;
                return;
            }
        }

        // A single commit between ticks needs no second copy of the edge map.
        if (!edge) {
            Committed_.Single.swap(delta);
            return;
        }

        Committed_.Totals[edge->Output][edge->Parent] = edge->Volumes;
        edge.reset();
    }

    first.swap(Committed_.Single);
    for (const auto* batch : {&first, &delta}) {
        for (const auto& [output, parents] : *batch) {
            AccumulateInputs(&Committed_.Totals[output], parents);
        }
    }
}

TBufferIOTracker::TCommitted TBufferIOTracker::TakeCommitted()
{
    auto guard = Guard(Lock_);
    return std::exchange(Committed_, {});
}

void TBufferIOTracker::TCommitted::ForEachInput(
    const TStreamId& output,
    TFunctionRef<void(const TStreamId&, TVolumes)> callback) const
{
    if (Edge) {
        if (Edge->Output == output) {
            callback(Edge->Parent, Edge->Volumes);
        }
        return;
    }

    const auto* inputs = Totals.FindPtr(output);
    TInputVolumeMap totals;
    if (const auto* parents = Single.FindPtr(output)) {
        if (parents->size() == 1) {
            const auto& [parent, value] = *parents->begin();
            auto volumes = GetVolumes(value);
            if (volumes.Input > 0) {
                callback(parent, volumes);
            }
            return;
        }

        // Match the summation order of the aggregated path for multiple parents.
        AccumulateInputs(&totals, *parents);
        inputs = &totals;
    }

    if (inputs) {
        for (const auto& [parent, volumes] : *inputs) {
            callback(parent, volumes);
        }
    }
}

////////////////////////////////////////////////////////////////////////////////

IJobLineageTrackerPtr CreateJobLineageTracker(
    TLineageTrackerPtr lineageTracker,
    TComputationId computationId,
    TComputationSpecPtr computationSpec,
    TBufferIOTrackerPtr ioTracker)
{
    return New<TJobLineageTracker>(
        std::move(lineageTracker),
        std::move(computationId),
        std::move(computationSpec),
        std::move(ioTracker));
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow::NWorker
