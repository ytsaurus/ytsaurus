#pragma once
#include "public.h"

#include "computation_statistics.h"

#include <yt/yt/core/ytree/yson_struct.h>

namespace NYT::NFlow {

////////////////////////////////////////////////////////////////////////////////

// TODO(mikari): rename Stream to something else
// TODO(mikari): write documentation about StreamTraverse.

struct TInflightMetrics
    : public NYTree::TYsonStruct
{
    i64 Count{};
    // Undefined - is not supported.
    std::optional<i64> ByteSize;

    // Last timestamp when idleness was observed. nullopt if partition is not idle at the last observed moment.
    std::optional<TSystemTimestamp> LastIdleTimestamp;
    std::optional<TDuration> IdleDuration;

    // Last moment when partition get reading error. The value is null if there was a success later.
    std::optional<TSystemTimestamp> UnavailableTimestamp;

    std::optional<double> NewCountPerSec;
    std::optional<double> NewBytesPerSec;
    std::optional<i64> ReadyCount;
    std::optional<i64> ReadyByteSize;
    std::optional<double> OfferedCountPerSec;
    std::optional<double> OfferedBytesPerSec;
    //! Estimated maximum read rate in rows per second, when the stream has a read limit.
    std::optional<double> ReadRateLimit;
    std::optional<double> ProcessedCountPerSec;
    std::optional<double> ProcessedBytesPerSec;

    REGISTER_YSON_STRUCT(TInflightMetrics);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TInflightMetrics);

TInflightMetricsPtr MakeCompletedInflightMetrics();

void InPlaceMergeInflightMetrics(
    const TInflightMetricsPtr& current,
    const TInflightMetricsPtr& other,
    EInflightMerge inflightMerge,
    bool allowPartial = false);

////////////////////////////////////////////////////////////////////////////////

struct TStreamTraverseData
    : public NYTree::TYsonStruct
{
    i64 Epoch{};

    EStreamState State{};
    TSystemTimestamp SystemWatermark;
    TSystemTimestamp EventWatermark;

    // Approximate. Information about current inflight. So even with State == Active, InflightMetrics->Count could be equal 0.
    TInflightMetricsPtr InflightMetrics;

    //! Minimum trigger timestamp over unprocessed timers of a timer stream.
    std::optional<TSystemTimestamp> MinTriggerTimestamp;

    //! Earliest instant at which some unprocessed message of the stream became ready for processing.
    //! Resolved by the controller; unset with #ReadyWatermarkUnknown when it cannot be resolved,
    //! unset without it when it was never resolved (#SystemWatermark applies then).
    std::optional<TSystemTimestamp> ReadyWatermark;
    bool ReadyWatermarkUnknown{};

    REGISTER_YSON_STRUCT(TStreamTraverseData);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TStreamTraverseData);

struct TWeightedRatio
    : public NYTree::TYsonStructLite
{
    double Ratio = 0;
    double Weight = 0;

    REGISTER_YSON_STRUCT_LITE(TWeightedRatio);

    static void Register(TRegistrar registrar);
};

struct TLineageRatio
    : public NYTree::TYsonStructLite
{
    std::optional<TWeightedRatio> Count;
    std::optional<TWeightedRatio> ByteSize;

    REGISTER_YSON_STRUCT_LITE(TLineageRatio);

    static void Register(TRegistrar registrar);
};

struct TLineageDeltaValue
{
    double Count{};
    double ByteSize{};
    double InputCount{};
    double InputByteSize{};
};

//! Paired input totals and attributed output totals per completed processing observation, keyed by computation-local streams.
using TLineageDelta = THashMap<TStreamId, THashMap<TStreamId, TLineageDeltaValue>>;

//! Output/input ratios weighted by decayed input observations, keyed by pipeline-global streams.
using TLineageRatios = THashMap<TStreamId, THashMap<TStreamId, TLineageRatio>>;

constexpr auto LineageDecayTime = TDuration::Minutes(5);
constexpr auto LineageRetentionTime = TDuration::Minutes(50);

////////////////////////////////////////////////////////////////////////////////

TStreamTraverseDataPtr MakeCompletedStreamTraverseData(
    i64 epoch,
    TSystemTimestamp systemWatermark,
    TSystemTimestamp eventWatermark);

void InPlaceMergeStreamTraverseData(
    const TStreamTraverseDataPtr& current,
    const TStreamTraverseDataPtr& other,
    EInflightMerge inflightMerge,
    bool allowPartial);

TStreamTraverseDataPtr MergeStreamTraverseData(
    const std::vector<TStreamTraverseDataPtr>& streams,
    EInflightMerge inflightMerge,
    bool allowPartial = false);

TStreamTraverseDataPtr AdvanceStreamTraverseData(
    const TStreamTraverseDataPtr& currentStream,
    const TStreamTraverseDataPtr& newStream);

TStreamTraverseDataPtr BuildConsumerStreamTraverseData(
    const TStreamTraverseDataPtr& consumerStream,
    const TStreamTraverseDataPtr& producerStream);

////////////////////////////////////////////////////////////////////////////////

struct TInflightStreamTraverseData
    : public NYTree::TYsonStruct
{
    bool Suspended{};
    bool Empty{};

    std::optional<TSystemTimestamp> MinSystemTimestamp;
    std::optional<TSystemTimestamp> MinEventTimestamp;
    std::optional<TSystemTimestamp> MinTriggerTimestamp;

    // Approximate inflight metrics
    TInflightMetricsPtr InflightMetrics;

    REGISTER_YSON_STRUCT(TInflightStreamTraverseData);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TInflightStreamTraverseData);

////////////////////////////////////////////////////////////////////////////////

TStreamTraverseDataPtr ApplyInflightTraverseData(
    const TStreamTraverseDataPtr& stream,
    const TInflightStreamTraverseDataPtr& inflight);

TInflightStreamTraverseDataPtr MergeInflightTraverseData(
    const std::vector<TInflightStreamTraverseDataPtr>& inflights,
    bool allowPartial = false);

////////////////////////////////////////////////////////////////////////////////

struct TNodeTraverseData
    : public NYTree::TYsonStruct
{
    TSystemTimestamp ReportTime;

    std::optional<i64> IterationCycle;

    THashMap<TStreamId, TStreamTraverseDataPtr> Streams;

    REGISTER_YSON_STRUCT(TNodeTraverseData);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TNodeTraverseData);

////////////////////////////////////////////////////////////////////////////////

TNodeTraverseDataPtr MergeNodeTraverseData(const std::vector<TNodeTraverseDataPtr>& nodes);

TNodeTraverseDataPtr AdvanceNodeTraverseData(
    const TNodeTraverseDataPtr& currentNode,
    const TNodeTraverseDataPtr& newNode);

////////////////////////////////////////////////////////////////////////////////

struct TFromPartitionTraverseData
    : public NYTree::TYsonStruct
{
    TNodeTraverseDataPtr Node;

    REGISTER_YSON_STRUCT(TFromPartitionTraverseData);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TFromPartitionTraverseData);

TFromPartitionTraverseDataPtr MakeCompletedPartitionTraverseData(
    i64 epoch,
    TSystemTimestamp timestamp,
    const TExtendedComputationSpecPtr& spec);

////////////////////////////////////////////////////////////////////////////////

struct TToPartitionTraverseData
    : public NYTree::TYsonStruct
{
    THashMap<TStreamId, TStreamTraverseDataPtr> InputStreams;

    REGISTER_YSON_STRUCT(TToPartitionTraverseData);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TToPartitionTraverseData);

////////////////////////////////////////////////////////////////////////////////

// TODO(mikari): revise validation

void ValidateComputationInflights(
    const THashMap<TStreamId, TInflightStreamTraverseDataPtr>& inflights,
    const TComputationSpecPtr& spec);

void ValidateToPartitionTraverseData(
    const TToPartitionTraverseDataPtr& traverseData,
    const TComputationSpecPtr& spec,
    const TExtendedComputationSpecPtr& extendedSpec);

////////////////////////////////////////////////////////////////////////////////

struct TPipelineTraverseData
    : public NYTree::TYsonStruct
{
    THashMap<TComputationId, TNodeTraverseDataPtr> Computations;
    TStreamsTraverse Streams;
    TStreamTraverseDataPtr UnitedSourceStream;
    TStreamTraverseDataPtr UnitedTimerStream;
    TStreamTraverseDataPtr UnitedKeyVisitorStream;
    TStreamTraverseDataPtr UnitedOutputStream;
    TStreamTraverseDataPtr UnitedStream;

    TSystemTimestamp InputSystemWatermark;

    REGISTER_YSON_STRUCT(TPipelineTraverseData);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TPipelineTraverseData);

////////////////////////////////////////////////////////////////////////////////

std::optional<TSystemTimestamp> GetSourceIdleTimestamp(
    TSystemTimestamp reportTime,
    std::optional<TDuration> idleDuration,
    std::optional<TSystemTimestamp> lastIdleTimestamp,
    const TWatermarkGeneratorSpecPtr& generator,
    bool relaxed = false);

std::optional<TSystemTimestamp> GetPartitionLastIdleTimestamp(
    const TNodeTraverseDataPtr& traverseData,
    const TComputationSpecPtr& spec,
    const TStreamId& sourceStreamId,
    // Return true even if emptiness is not stable.
    bool relaxed = false);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow
