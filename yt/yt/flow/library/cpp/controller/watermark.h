#pragma once

#include <yt/yt/flow/library/cpp/common/availability_group.h>
#include <yt/yt/flow/library/cpp/common/trigger_condition.h>

namespace NYT::NFlow::NController {

////////////////////////////////////////////////////////////////////////////////

struct TSourceWatermarkPartition
{
    TPartitionId PartitionId;
    TAvailabilityGroupOrigin Origin;
    TSystemTimestamp EventWatermark;
    std::optional<TSystemTimestamp> IdleTimestamp;
    std::optional<TSystemTimestamp> UnavailableTimestamp;
    TSystemTimestamp LateDataLimit = InfinitySystemTimestamp;
};

struct TPartitionRuleCounters
{
    i64 Detected = 0;
    i64 Ignored = 0;
};

struct TAvailabilityGroupStatistics
{
    i64 Total = 0;
    i64 Unavailable = 0;
};

struct TSourceWatermarkPolicyResult
{
    THashMap<TPartitionId, TSystemTimestamp> AdvancedEventWatermarks;
    TSuppressedAvailabilityGroupsBySource SuppressedGroups;
    THashMap<TStreamId, THashMap<std::string, TAvailabilityGroupStatistics>> Groups;
    TPartitionRuleCounters Idle;
    TPartitionRuleCounters IdleStall;
    i64 StalledPartitions = 0;
    TPartitionRuleCounters LateData;
};

struct TLateDataCutoff
{
    TSystemTimestamp Threshold;
    TSystemTimestamp LowerBound;
};

std::optional<TSystemTimestamp> FindGroupUnavailableTimestamp(
    const TUnavailableGroupsBySourceMap& unavailableGroups,
    const TStreamId& source,
    const std::string& group);

bool HasSourceWatermarkRules(const TWatermarkGeneratorSpecPtr& spec);

//! Includes the active source and local output, timer and key visitor streams.
bool IsAffectedBySourceWatermarkRules(
    const TComputationSpecPtr& spec,
    const TStreamId& sourceStreamId,
    const TStreamId& streamId);

i64 GetLateDataPartitionRank(const TLateDataPartitionsSpec& rule, i64 count);

TLateDataCutoff GetLateDataCutoff(TSystemTimestamp percentile, const TWatermarkGeneratorSpec& generator);

//! Returns watermarks in input order after applying unavailable-group and idle rules.
//! Pass partitions in partition-id order to break idle ties by id.
std::vector<TSystemTimestamp> ComputePartitionHealthWatermarks(
    const TStreamId& sourceStreamId,
    const std::vector<TSourceWatermarkPartition>& partitions,
    const TWatermarkGeneratorSpecPtr& spec,
    TSourceWatermarkPolicyResult* result);

//! Returns effective event watermarks in partition order. That order also breaks idle ties.
std::vector<TSystemTimestamp> ComputePartitionEventWatermarks(
    const TStreamId& sourceStreamId,
    const std::vector<TSourceWatermarkPartition>& partitions,
    const TWatermarkGeneratorSpecPtr& spec,
    TSourceWatermarkPolicyResult* result);

//! Reports event watermarks raised by source rules, breaking idle ties by partition id.
TSourceWatermarkPolicyResult ComputeSourceWatermarkPolicy(
    std::vector<TSourceWatermarkPartition> partitions,
    const TWatermarkGeneratorSpecPtr& spec);

////////////////////////////////////////////////////////////////////////////////

//! Returns the ready watermark of a timer partition, or null if its trigger history is insufficient.
std::optional<TSystemTimestamp> ResolvePartitionReadyWatermark(
    const TTimerTriggerCondition& condition,
    std::optional<TSystemTimestamp> minTriggerTimestamp,
    TSystemTimestamp systemWatermark,
    const TPipelineWatermarkHistory& history,
    TSystemTimestamp now);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow::NController
