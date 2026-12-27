#pragma once

#include "public.h"

#include "watermark_history.h"

namespace NYT::NFlow {

////////////////////////////////////////////////////////////////////////////////

struct TTimerTriggerCondition
{
    ETimeType TimeType = ETimeType::EventTime;
    THashMap<TStreamId, TDuration> StreamsWithDelays;
    TDuration CurrentTimeDelay = TDuration::Zero();
};

using TTimerTriggerConditions = THashMap<TStreamId, TTimerTriggerCondition>;

TTimerTriggerCondition BuildTimerTriggerCondition(
    const TTimerCondition& spec,
    const THashSet<TStreamId>& defaultStreams);

TTimerTriggerConditions BuildTimerTriggerConditions(
    const THashMap<TStreamId, TTimerSpecPtr>& timerSpecs,
    const THashMap<TStreamId, THashSet<TStreamId>>& streamsDependency);

TSystemTimestamp ComputeTriggerWatermark(
    const TWatermarkState& watermarkState,
    const TTimerTriggerCondition& condition);

//! Splits the timer streams of |conditions| into the groups that are blocked together: the streams of the same
//! time type whose watermark inputs overlap, transitively; all current time streams form one group.
std::vector<std::vector<TStreamId>> BuildTimerStreamGroups(const TTimerTriggerConditions& conditions);

//! Returns a conservative estimate of the first instant at which the trigger watermark of |condition| reached
//! |triggerTimestamp|, as published up to |now|: never later than that instant, and for event and system time
//! earlier by at most 1/K of its age, K being the history thinning factor. For current time, a positive trigger
//! timestamp is reached after the configured delay.
//! A zero trigger timestamp and an empty stream-based condition are reached at the zero instant.
//! #InfinitySystemTimestamp means not reached yet; null means the instant precedes the history.
std::optional<TSystemTimestamp> ResolveTriggerReach(
    const TTimerTriggerCondition& condition,
    TSystemTimestamp triggerTimestamp,
    const TPipelineWatermarkHistory& history,
    TSystemTimestamp now);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow
