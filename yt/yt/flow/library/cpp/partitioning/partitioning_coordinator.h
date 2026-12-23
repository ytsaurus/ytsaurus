#pragma once

#include "connector_controllers.h"
#include "key_count_partitioning.h"
#include "public.h"

#include <yt/yt/flow/library/cpp/common/availability_group.h>
#include <yt/yt/flow/library/cpp/common/computation_controller.h>
#include <yt/yt/flow/library/cpp/common/flow_view.h>
#include <yt/yt/flow/library/cpp/common/init_context.h>
#include <yt/yt/flow/library/cpp/common/state_client.h>

#include <yt/yt/flow/library/cpp/status_profiler/public.h>
#include <yt/yt/flow/library/cpp/throughput_autoscaler/processing_meter.h>
#include <yt/yt/flow/library/cpp/throughput_autoscaler/throughput_autoscaler.h>

#include <yt/yt/library/profiling/sensor.h>

namespace NYT::NFlow::NPartitioning {

////////////////////////////////////////////////////////////////////////////////

struct TPartitioningDescription
{
    struct TRange
    {
        TPartitioningSpecPtr PartitioningSpec;
        TDynamicPartitioningSpecPtr DynamicPartitioningSpec;
        //! Widest last-known channel count among currently configured sinks, or null when none is available.
        std::optional<i64> MaxSinkChannelCount;
        //! Version of the accumulated last-known per-sink channel counts; zero means none were observed.
        TVersion SinkTopologyVersion;
    };

    struct TSource
    {
        //! Desired source keys and worker specs, or null when enumeration is unavailable.
        std::optional<THashMap<TKey, NYTree::IMapNodePtr>> ExpectedKeys;
    };

    std::variant<TRange, TSource> Value;
};

struct TPartitioningTopology
{
    struct TRange
    { };

    struct TSource
    {
        //! Expected source keys; null means enumeration is unavailable.
        std::optional<THashSet<TKey>> ExpectedKeys;
    };

    std::variant<TRange, TSource> Value;
};

struct TSourceProgress
{
    THashSet<TKey> ReadAlignmentExcludedKeys;
    THashMap<TKey, TAvailabilityGroupOrigin> Groups;
    THashMap<TStreamId, TFutureStreamInflight> FuturePartitions;
    TUnavailableGroupsBySourceMap UnavailableGroups;
};

struct TProgressSnapshot
{
    TPartitioningTopology Topology;
    //! An unavailable source bound can coexist with a known topology.
    TErrorOr<TSourceProgress> SourceProgress = TSourceProgress{};
};

//! Persisted coordinator state for one computation.
struct TComputationPartitioningState
    : public NYTree::TYsonStruct
{
    TIntrusivePtr<TVersionedValue<THashMap<TSinkId, i64>>> SinkChannelCounts;
    std::optional<TVersion> LastAppliedSinkTopologyVersion;
    std::optional<TSuppressedAvailabilityGroupsBySource> SuppressedGroups;
    //! Flat legacy names awaiting a successful source listing.
    THashSet<std::string> PendingLegacySuppressedGroups;
    //! Source partitions to remove after their key disappears and they finish draining.
    THashSet<TPartitionId> RetiringSourcePartitions;
    TThroughputFeedbackState ThroughputAutoscaler;
    NYson::TYsonString ThroughputDemandHistory;
    TKeyCountPartitioningStatePtr KeyCountPartitioning;

    REGISTER_YSON_STRUCT(TComputationPartitioningState);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TComputationPartitioningState);

////////////////////////////////////////////////////////////////////////////////

//! Persisted pipeline-wide partitioning state.
struct TPartitioningCoordinatorState
    : public NYTree::TYsonStruct
{
    THashMap<TComputationId, TComputationPartitioningStatePtr> Computations;

    REGISTER_YSON_STRUCT(TPartitioningCoordinatorState);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TPartitioningCoordinatorState);

////////////////////////////////////////////////////////////////////////////////

//! Owns partitioning policy and all execution-layout mutations for the pipeline.
class TPartitioningCoordinator
    : public TRefCounted
{
public:
    static constexpr int DefaultMinInputPartitionCount = TDynamicPartitioningSpec::DefaultMinPartitionCount;
    static constexpr int DefaultMaxInputPartitionCount = TDynamicPartitioningSpec::DefaultMaxPartitionCount;
    static constexpr int DefaultSinkChannelMultiplier = 3;
    static constexpr int DefaultResourceBalancingPartitionsPerWorker = 20;
    static constexpr double DefaultDesiredAveragePartitionCpuLoad = 0.1;
    static constexpr double DefaultDesiredAveragePartitionMemoryUsed = 0;
    static constexpr double DefaultDesiredAveragePartitionMessagesPerSecond = 0;
    static constexpr double DefaultDesiredAveragePartitionBytesPerSecond = 0;
    static constexpr double DefaultDesiredAveragePartitionTimerCount = 50'000;
    static constexpr double DefaultAllowedPartitionCountDeviation = 1.1;
    static constexpr TDuration DefaultPartitionCountDoubleDelay = TDuration::Minutes(20);
    static constexpr TDuration DefaultPartitionCountHalfDelay = TDuration::Minutes(200);

    TPartitioningCoordinator(
        const THashMap<TComputationId, IComputationControllerPtr>& computationControllers,
        const THashMap<TComputationId, TComputationConnectorControllers>& connectors,
        TPipelineSpecPtr pipelineSpec,
        IInitContextPtr initContext,
        const THashMap<TComputationId, NYson::TYsonString>& legacyPartitioningStates,
        IVersionProviderPtr versionProvider,
        NLogging::TLogger logger,
        NLogging::TLogger publicLogger,
        NProfiling::TProfiler profiler = {},
        IStatusProfilerPtr statusProfiler = {});

    void BeginIteration(const TFlowViewPtr& committedFlowView);
    void UpdateSuppressedGroups(const TComputationId& computationId, const TSuppressedAvailabilityGroupsBySource& groups);
    TProgressSnapshot ObserveProgress(
        const TComputationId& computationId,
        const std::vector<TPartitionId>& partitions,
        const TFlowViewPtr& flowView);
    //! Returns whether the computation's current partitions cover its desired partitioning.
    bool IsFullCoverage(
        const TPartitioningTopology& topology,
        const std::vector<TPartitionId>& computationPartitions,
        const TFlowViewPtr& flowView);
    void DoPartitioning(const TFlowViewPtr& flowView);
    const THashMap<TComputationId, NYson::TYsonString>& Sync();
    void Commit();

    //! Peak-hold envelope follower used to damp partition-count reductions.
    static double ApplyPeakHoldRelease(
        double previous,
        double target,
        TDuration elapsed,
        TDuration releaseHalfDelay);

private:
    struct TGroupedPartitions
    {
        THashMap<TPartitionId, TKeyRange> RangePartitions;
        THashMap<TPartitionId, TKey> KeyPartitions;
        THashSet<TPartitionId> BadPartitions;
        THashSet<TPartitionId> InterruptingPartitions;
    };

    struct TPreparedComputationPartitioning
    {
        TGroupedPartitions Grouped;
        TPartitioningDescription Description;
    };

    struct TCriterionEmaState
    {
        double ProposedCount{};
        TInstant UpdatedAt;
    };

    struct TThroughputSensors
    {
        NProfiling::TGauge Demand;
        NProfiling::TGauge SteadyDemand;
        NProfiling::TGauge PeakSteadyDemand;
        NProfiling::TGauge Processed;
        NProfiling::TGauge Capacity;
        NProfiling::TGauge DemandKnown;
        NProfiling::TGauge SteadyDemandKnown;
        NProfiling::TGauge ProcessedKnown;
        NProfiling::TGauge CapacityKnown;
        NProfiling::TGauge TargetPartitionCount;
        NProfiling::TGauge TargetPartitionCountKnown;
        NProfiling::TGauge AnchorPartitionCount;
        NProfiling::TGauge AnchorCapacity;
        NProfiling::TGauge AnchorKnown;
        NProfiling::TGauge ExplorationOriginPartitionCount;
        NProfiling::TGauge ExplorationOriginProcessed;
        NProfiling::TGauge ExplorationBestProcessed;
        NProfiling::TGauge ExplorationPartitionCountLimit;
        NProfiling::TGauge ExplorationKnown;
        NProfiling::TGauge SearchPhase;
        NProfiling::TGauge CapacityDegraded;
        NProfiling::TGauge RetryWarmupSeconds;
        NProfiling::TGauge WarmupReady;
        NProfiling::TGauge Repartitioning;

        explicit TThroughputSensors(const NProfiling::TProfiler& profiler);
    };

    struct TCriterionSensors
    {
        NProfiling::TGauge Average;
        NProfiling::TGauge ProposedPartitionCount;
        NProfiling::TCounter DecisionCount;

        explicit TCriterionSensors(const NProfiling::TProfiler& profiler);
    };

    struct TComputationState
    {
        IComputationControllerPtr Controller;
        TComputationConnectorControllers Connectors;
        std::optional<THashMap<TStreamId, std::optional<TSourceObservation>>> SourceObservations;
        std::unique_ptr<TKeyCountPartitioning> KeyCount;
        TComputationSpecPtr Spec;
        std::vector<TStreamId> TopologicalStreamOrder;
        NLogging::TLogger Logger;
        NLogging::TLogger PublicLogger;

        NProfiling::TProfiler Profiler;
        NProfiling::TGauge ProposedPartitionCountGauge;
        std::optional<TThroughputSensors> ThroughputSensors;
        THashMap<EPartitioningCriterion, TCriterionSensors> CriterionSensors;
        THashMap<std::string, NProfiling::TCounter> RepartitionCounters;

        TInstant LastRepartitionTime = TInstant::Zero();
        TInstant LastPartitionCountChangeTime = TInstant::Zero();
        TInstant LastObservedCommonRepartitioningInstant = TInstant::Zero();
        THashMap<EPartitioningCriterion, TCriterionEmaState> CriterionProposedCountEma;
        TComputationPartitioningStatePtr PersistedState;
        IStatusErrorStatePtr ThroughputErrorState;
        TVersion SerializedSinkTopologyVersion{0};
        std::optional<TVersion> PendingAppliedSinkTopologyVersion;
        std::optional<TVersion> PreviousAppliedSinkTopologyVersion;
        std::optional<THashSet<TPartitionId>> PreviousRetiringSourcePartitions;
    };

    void ProfileThroughput(
        TComputationState& state,
        const TThroughputAutoscalerTelemetry& telemetry);

    struct TRangePartitioningParameters
    {
        TComputationId ComputationId;
        TDynamicPartitioningSpecPtr PartitioningSpec;
        THashSet<TStreamId> TimerStreamIds;
        bool FirstKeyIsUint = false;
        bool NeedsPivots = false;
    };

    struct TInputAutoPartitioningContext
    {
        const TFlowViewPtr& FlowView;
        const THashMap<TPartitionId, TKeyRange>& PartitionRanges;

        bool AllPartitionsHaveStatuses = false;
        bool HasRequiredPivots = false;
        bool AnotherComputationRecentlyRepartitioned = false;
        TDuration NormalFlightDuration;
        TDuration RebalanceFlightDuration;

        i64 ProposedCount = 0;
        bool RecreateNow = false;
        std::string DecisionInitiator;
        std::string DecisionReason;
        THashMap<TPartitionId, double> Weights;
        std::optional<i64> MaxSinkChannelCount;

        THashSet<TPartitionId> RetainedPartitions;
        std::vector<TKeyRange> NewRanges;
        std::vector<double> NewWeights;

        TInputAutoPartitioningContext(
            const TFlowViewPtr& flowView,
            const THashMap<TPartitionId, TKeyRange>& partitionRanges);
    };

    struct TPendingPartitionChange
    {
        TComputationId ComputationId;
        i64 PreviousPartitionCount = 0;
        i64 NewPartitionCount = 0;
        std::string Initiator;
        std::string Reason;
    };

    struct TPartitionSettings
    {
        NYTree::IMapNodePtr ActiveSource;
        THashSet<TStreamId> BlockedOutputStreams;
    };

    using TPartitionSettingsMap = THashMap<TPartitionId, TPartitionSettings>;

    void ObserveSources(
        TComputationState* computation,
        const std::vector<TPartitionId>& partitions,
        const TFlowViewPtr& flowView);

    TProgressSnapshot ObserveSourceProgress(
        const TComputationState& computation,
        const TFlowViewPtr& flowView) const;

    TPartitioningDescription DescribePartitioning(
        TComputationState& computation) const;

    void ApplyDynamicPartitionSpecs(
        const TFlowViewPtr& flowView,
        const TPartitionSettingsMap& settings) const;

    void DoComputationPartitioning(
        const TComputationId& computationId,
        TComputationState& state,
        TPreparedComputationPartitioning prepared,
        const TFlowViewPtr& flowView,
        TPartitionSettingsMap* settings);

    static TGroupedPartitions GroupPartitions(
        const std::vector<TPartitionId>& computationPartitions,
        const TFlowViewPtr& flowView);

    TRangePartitioningParameters BuildRangePartitioningParameters(
        const TPartitioningDescription::TRange& rangeDescription,
        const TComputationId& computationId,
        const TFlowViewPtr& flowView) const;

    void InputAutoPartitioningCollectData(
        TComputationState& state,
        TInputAutoPartitioningContext& context) const;
    void InputAutoPartitioningCalculateOptimalCount(
        TComputationState& state,
        const TRangePartitioningParameters& parameters,
        TInputAutoPartitioningContext& context);
    void InputAutoPartitioningBuildRanges(
        const TComputationState& state,
        const TRangePartitioningParameters& parameters,
        TInputAutoPartitioningContext& context) const;
    void InputAutoPartitioningTryRebalance(
        const TComputationState& state,
        const TRangePartitioningParameters& parameters,
        TInputAutoPartitioningContext& context) const;

    void InterruptPartition(
        const TFlowViewPtr& flowView,
        const TPartitionId& partitionId) const;
    void CompletePartition(
        const TFlowViewPtr& flowView,
        const TPartitionId& partitionId) const;
    TPartitionId CreateSourcePartition(
        const TComputationId& computationId,
        const TFlowViewPtr& flowView,
        const TKey& sourceKey) const;
    TPartitionId CreateRangePartition(
        const TComputationId& computationId,
        const TFlowViewPtr& flowView,
        const TKey& lowerKey,
        const TKey& upperKey) const;

private:
    const IVersionProviderPtr VersionProvider_;
    TMutableStateClient<TPartitioningCoordinatorState> PersistedState_;
    THashMap<TComputationId, NYson::TYsonString> LegacySinkStates_;
    THashMap<TComputationId, TComputationState> Computations_;
    THashMap<TComputationId, i64> ResourceBalancingWorkerCounts_;
    std::vector<TComputationId> ComputationOrder_;
    TInstant LastRepartitioningInstant_ = TInstant::Zero();
    bool EnableThroughputAutoscaler_{};
    bool ThroughputStatusPrepared_ = false;
    TThroughputAutoscaler ThroughputAutoscaler_;
    TProcessingMeter ProcessingMeter_;
    TFlowStatePtr CommittedState_;
    const NLogging::TLogger Logger;
    const NLogging::TLogger PublicLogger;
    std::vector<TPendingPartitionChange> PendingPartitionChanges_;
};

DEFINE_REFCOUNTED_TYPE(TPartitioningCoordinator);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow::NPartitioning
