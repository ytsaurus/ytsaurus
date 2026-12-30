#include "trigger_condition.h"

#include "flow_view.h"
#include "spec.h"
#include "traverse.h"

#include <limits>

namespace NYT::NFlow {

////////////////////////////////////////////////////////////////////////////////

namespace {

TSystemTimestamp ApplyDelay(TSystemTimestamp timestamp, TDuration delay)
{
    return TSystemTimestamp(std::max(timestamp.Underlying(), delay.Seconds()) - delay.Seconds());
}

TSystemTimestamp GetRequiredTimestamp(TSystemTimestamp triggerTimestamp, TDuration delay)
{
    return triggerTimestamp.Underlying() > std::numeric_limits<ui64>::max() - delay.Seconds()
        ? InfinitySystemTimestamp
        : TSystemTimestamp(triggerTimestamp.Underlying() + delay.Seconds());
}

} // namespace

////////////////////////////////////////////////////////////////////////////////

TTimerTriggerCondition BuildTimerTriggerCondition(
    const TTimerCondition& spec,
    const THashSet<TStreamId>& defaultStreams)
{
    TTimerTriggerCondition condition;
    condition.TimeType = spec.TimeType;
    if (spec.TimeType == ETimeType::CurrentTime) {
        condition.CurrentTimeDelay = spec.Delay;
    }
    if (spec.StreamsWithDelays) {
        condition.StreamsWithDelays = *spec.StreamsWithDelays;
    } else {
        const auto& streams = spec.Streams ? *spec.Streams : defaultStreams;
        for (const auto& streamId : streams) {
            condition.StreamsWithDelays.emplace(streamId, spec.Delay);
        }
    }
    return condition;
}

TTimerTriggerConditions BuildTimerTriggerConditions(
    const THashMap<TStreamId, TTimerSpecPtr>& timerSpecs,
    const THashMap<TStreamId, THashSet<TStreamId>>& streamsDependency)
{
    TTimerTriggerConditions conditions;
    for (const auto& [timerId, spec] : timerSpecs) {
        if (spec->Streams || spec->StreamsWithDelays) {
            conditions[timerId] = BuildTimerTriggerCondition(*spec, {});
        } else {
            conditions[timerId] = BuildTimerTriggerCondition(*spec, GetOrCrash(streamsDependency, timerId));
        }
    }
    return conditions;
}

TSystemTimestamp ComputeTriggerWatermark(
    const TWatermarkState& watermarkState,
    const TTimerTriggerCondition& condition)
{
    if (condition.TimeType == ETimeType::CurrentTime) {
        return ApplyDelay(watermarkState.GetCurrentTimestamp(), condition.CurrentTimeDelay);
    }

    auto watermark = InfinitySystemTimestamp;
    for (const auto& [streamId, delay] : condition.StreamsWithDelays) {
        auto streamWatermark = watermarkState.GetWatermark(streamId, condition.TimeType);
        watermark = std::min(watermark, ApplyDelay(streamWatermark, delay));
    }
    return watermark;
}

std::vector<std::vector<TStreamId>> BuildTimerStreamGroups(const TTimerTriggerConditions& conditions)
{
    THashMap<std::pair<ETimeType, TStreamId>, TStreamId> firstTimerByCondition;
    THashMap<TStreamId, std::vector<TStreamId>> neighbours;
    for (const auto& [timerId, condition] : conditions) {
        neighbours[timerId];
        auto addCondition = [&] (const TStreamId& inputId) {
            auto [it, inserted] = firstTimerByCondition.emplace(std::pair(condition.TimeType, inputId), timerId);
            if (!inserted && it->second != timerId) {
                neighbours[timerId].push_back(it->second);
                neighbours[it->second].push_back(timerId);
            }
        };
        if (condition.TimeType == ETimeType::CurrentTime) {
            addCondition(TStreamId());
        } else {
            for (const auto& [inputId, delay] : condition.StreamsWithDelays) {
                addCondition(inputId);
            }
        }
    }

    std::vector<std::vector<TStreamId>> groups;
    THashSet<TStreamId> visited;
    for (const auto& [timerId, adjacent] : neighbours) {
        if (!visited.insert(timerId).second) {
            continue;
        }
        auto& group = groups.emplace_back();
        group.push_back(timerId);
        for (int index = 0; index < std::ssize(group); ++index) {
            for (const auto& neighbour : GetOrCrash(neighbours, group[index])) {
                if (visited.insert(neighbour).second) {
                    group.push_back(neighbour);
                }
            }
        }
    }
    return groups;
}

std::optional<TSystemTimestamp> ResolveTriggerReach(
    const TTimerTriggerCondition& condition,
    TSystemTimestamp triggerTimestamp,
    const TPipelineWatermarkHistory& history,
    TSystemTimestamp now)
{
    // The delayed watermark saturates at zero.
    if (triggerTimestamp == ZeroSystemTimestamp) {
        return ZeroSystemTimestamp;
    }

    if (condition.TimeType == ETimeType::CurrentTime) {
        auto reach = GetRequiredTimestamp(triggerTimestamp, condition.CurrentTimeDelay);
        return reach <= now ? reach : InfinitySystemTimestamp;
    }

    if (condition.StreamsWithDelays.empty()) {
        return ZeroSystemTimestamp;
    }

    // The trigger watermark reaches a positive key once every stream watermark reaches the key plus its delay.
    const auto& histories = history.Get(condition.TimeType);
    std::optional<TSystemTimestamp> reachedMax;
    // Streams whose reach instant precedes their history reached the key no later than their history start.
    std::optional<TSystemTimestamp> maxUnresolvedStartTime;
    bool unresolvable = false;
    for (const auto& [streamId, delay] : condition.StreamsWithDelays) {
        auto key = GetRequiredTimestamp(triggerTimestamp, delay);
        const auto* streamHistory = histories.FindPtr(streamId);
        if (!streamHistory || streamHistory->Elements.empty()) {
            unresolvable = true;
            continue;
        }

        auto reach = streamHistory->FindReachInstant(key);
        if (!reach) {
            maxUnresolvedStartTime = std::max(maxUnresolvedStartTime.value_or(ZeroSystemTimestamp), streamHistory->GetStartTime());
        } else if (*reach == InfinitySystemTimestamp) {
            return reach;
        } else {
            reachedMax = std::max(reachedMax.value_or(ZeroSystemTimestamp), *reach);
        }
    }

    if (unresolvable || !reachedMax || (maxUnresolvedStartTime && *reachedMax < *maxUnresolvedStartTime)) {
        return std::nullopt;
    }

    return reachedMax;
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow
