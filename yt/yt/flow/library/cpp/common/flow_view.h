#pragma once

#include "public.h"

#include "key.h"
#include "persisted_state_control.h"
#include "progress.h"
#include "spec.h"
#include "stream_spec_storage_state.h"
#include "stream_statistics.h"
#include "timestamp_statistics.h"
#include "traverse.h"

#include <yt/yt/flow/library/cpp/file_storage/public.h>
#include <yt/yt/flow/library/cpp/misc/indexed_yson_string.h>

#include <yt/yt/client/ypath/rich.h>

#include <yt/yt/core/ytree/yson_struct.h>

#include <yt/yt/core/misc/ema_counter.h>
#include <yt/yt/flow/library/cpp/misc/node_info.h>

#include <yt/yt/core/compression/public.h>

#include <yt/yt/core/actions/public.h>

#include <library/cpp/yt/memory/intrusive_ptr.h>
#include <library/cpp/yt/memory/ref.h>

#include <optional>

namespace NYT::NFlow {

////////////////////////////////////////////////////////////////////////////////

//! Persisted state serializer.
//! Supports two key types:
//!   - std::string: encoded/decoded as-is.
//!   - Strong-guid key (e.g. TJobId): encoded via ToString(key.Underlying()), decoded via TKey{TGuid::FromString(...)}.
//! The value is always a shared ptr to a yson struct, serialized via YSON.
template <class TKey, class TValue>
class TCommonSerializer
{
public:
    std::string Encode(const std::optional<TKey>& value) const
    {
        if (!value.has_value()) {
            return "";
        }
        if constexpr (std::is_same_v<TKey, std::string>) {
            return value.value();
        } else {
            return ToString(value.value().Underlying());
        }
    }

    std::string Encode(const std::optional<TValue>& value) const
    {
        return value.has_value() ? NYson::ConvertToYsonString(value.value()).ToString() : "";
    }

    std::optional<TKey> Decode(const std::string& serial, std::type_identity<TKey>) const
    {
        if (serial.empty()) {
            return {std::nullopt};
        }
        if constexpr (std::is_same_v<TKey, std::string>) {
            return {serial};
        } else {
            return {TKey{TGuid::FromString(serial)}};
        }
    }

    std::optional<TValue> Decode(const std::string& serial, std::type_identity<TValue>) const
    {
        if (serial.empty()) {
            return {std::nullopt};
        }
        return {ConvertTo<TValue>(NYson::TYsonStringBuf(serial))};
    }
};

////////////////////////////////////////////////////////////////////////////////

struct TPartition
    : public NYTree::TYsonStruct
{
    // const
    TPartitionId PartitionId;
    TComputationId ComputationId;

    std::optional<TKey> LowerKey;
    std::optional<TKey> UpperKey;
    std::optional<TKey> SourceKey;

    // dynamic
    std::optional<TJobId> CurrentJobId;
    EPartitionState State{};
    i64 StateEpoch{};
    TInstant StateTimestamp;

    bool ContainsKey(const TKey& key) const;
    //! Check the State for states that requires execution (now Executing, Completing, Interrupting).
    bool IsWorking() const;

    REGISTER_YSON_STRUCT(TPartition);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TPartition);

////////////////////////////////////////////////////////////////////////////////

struct TJob
    : public NYTree::TYsonStruct
{
    TJobId JobId;
    //! Monotonically increasing fencing token; every subsequently created job for the same partition has a greater value.
    TUniqueSeqNo Generation;
    std::string WorkerAddress;
    TIncarnationId WorkerIncarnationId;
    TPartitionId PartitionId;
    //! The prerequisite the worker attaches to the commits of this job's epochs: a master
    //! transaction of the leader under the Cypress backend, a chaos lease under the Chaos one.
    TLeaseId LeaseId;
    //! When set, the job is fenced by rows of the pipeline's leases dynamic table instead of a
    //! prerequisite (LeaseId stays null).
    //!
    //! The counterpart of #LeaseId for the dyntable backend: both are filled once the fence of
    //! this job exists — the rows are committed by their own transaction before the layout that
    //! carries this flag — and the controller tells jobs that still need a fence from those that
    //! already have one by exactly these two fields.
    bool DyntableLease = false;

    REGISTER_YSON_STRUCT(TJob);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TJob);

////////////////////////////////////////////////////////////////////////////////

struct TResourceInstance
    : public NYTree::TYsonStruct
{
    TResourceInstanceId ResourceInstanceId;
    TResourceId ResourceId;
    std::string WorkerAddress;
    TIncarnationId WorkerIncarnationId;

    REGISTER_YSON_STRUCT(TResourceInstance);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TResourceInstance);

////////////////////////////////////////////////////////////////////////////////

struct TResourceInstanceDynamicSpec
    : public NYTree::TYsonStruct
{
    TDynamicResourceSpecPtr DynamicResourceSpec;
    TResourceRevisionPtr TargetRevision;
    bool Preload = false;

    REGISTER_YSON_STRUCT(TResourceInstanceDynamicSpec);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TResourceInstanceDynamicSpec);

////////////////////////////////////////////////////////////////////////////////

struct TNodePerformanceMetrics
    : public NYTree::TYsonStruct
{
    std::optional<double> CpuUsageCurrent;
    std::optional<double> CpuUsage30s;
    std::optional<double> CpuUsage10m;

    std::optional<i64> MemoryUsageCurrent;
    std::optional<i64> MemoryUsage30s;
    std::optional<i64> MemoryUsage10m;

    std::optional<double> MessagesPerSecond30s;
    std::optional<double> MessagesPerSecond10m;

    //! When the job's rate counters were (re)started; the windowed rates above are measured from here.
    std::optional<TInstant> MetricsStartTime;
    //! True while the counters still cover the job's first iteration and will be marked steady once
    //! it ends; such rates describe initialization, not steady-state work.
    std::optional<bool> MetricsSteadyPending;

    //! Versions of the worker binary and the pipeline spec the job was running with.
    std::optional<std::string> FlowCoreVersion;
    std::optional<TVersion> PipelineSpecVersion;

    REGISTER_YSON_STRUCT(TNodePerformanceMetrics);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TNodePerformanceMetrics);

void NodePerformanceMetricsAdd(const TNodePerformanceMetricsPtr& result, const TNodePerformanceMetricsPtr& metric);

////////////////////////////////////////////////////////////////////////////////

struct TAggregatedNodePerformanceMetrics
    : public NYTree::TYsonStruct
{
    TNodePerformanceMetricsPtr Total;
    TNodePerformanceMetricsPtr Avg;
    TNodePerformanceMetricsPtr Max;

    REGISTER_YSON_STRUCT(TAggregatedNodePerformanceMetrics);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TAggregatedNodePerformanceMetrics);

TAggregatedNodePerformanceMetricsPtr AggregateNodePerformanceMetrics(const std::vector<TNodePerformanceMetricsPtr>& metrics);

////////////////////////////////////////////////////////////////////////////////

// Vector of pairs of key frequency and key itself.
using THeavyHitters = std::vector<std::pair<double, TKey>>;

struct TNodeInputStreamMetrics
    : public NYTree::TYsonStructLite
{
    double MessagesPerSecond{};
    double BytesPerSecond{};
    THeavyHitters HeavyHitters;
    std::vector<TKey> Pivots;

    REGISTER_YSON_STRUCT_LITE(TNodeInputStreamMetrics);

    static void Register(TRegistrar registrar);
};

////////////////////////////////////////////////////////////////////////////////

struct TAggregatedNodeInputStreamMetrics
    : public NYTree::TYsonStruct
{
    TNodeInputStreamMetrics Total; // Unite heavy hitters.
    TNodeInputStreamMetrics Avg;   // Ignores heavy hitters.
    TNodeInputStreamMetrics Max;   // Ignores heavy hitters.

    REGISTER_YSON_STRUCT(TAggregatedNodeInputStreamMetrics);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TAggregatedNodeInputStreamMetrics);

TAggregatedNodeInputStreamMetricsPtr AggregateNodeInputStreamMetrics(const std::vector<TNodeInputStreamMetrics>& metrics);

////////////////////////////////////////////////////////////////////////////////

struct TNodeInputMetrics
    : public NYTree::TYsonStruct
{
    TNodeInputStreamMetrics Global;

    THashMap<TStreamId, TNodeInputStreamMetrics> Streams;

    REGISTER_YSON_STRUCT(TNodeInputMetrics);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TNodeInputMetrics);

////////////////////////////////////////////////////////////////////////////////

struct TAggregatedNodeInputMetrics
    : public NYTree::TYsonStruct
{
    TAggregatedNodeInputStreamMetricsPtr Global;

    THashMap<TStreamId, TAggregatedNodeInputStreamMetricsPtr> Streams;

    REGISTER_YSON_STRUCT(TAggregatedNodeInputMetrics);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TAggregatedNodeInputMetrics);

TAggregatedNodeInputMetricsPtr AggregateNodeInputMetrics(const std::vector<TNodeInputMetricsPtr>& metrics);
THashMap<TComputationId, TAggregatedNodeInputMetricsPtr> AggregateInputMetricsByComputation(
    const TFlowViewPtr& flowView,
    TInstant minJobStatusUpdateTime);

////////////////////////////////////////////////////////////////////////////////

//! Keys of the per-limit maps in #TJobStatus::InputLimits and OutputLimits.
inline constexpr TStringBuf InputBufferBytesLimitType = "input_buffer_bytes";
inline constexpr TStringBuf OutputBufferBytesLimitType = "output_buffer_bytes";
//! Not a buffer: the controller withholding a stream. Carries a blocked-time
//! share and nothing else.
inline constexpr TStringBuf ControllerLimitType = "controller";
//! Not a buffer either: a saturated async processor holding back a swift timer stream. The limit type
//! is the prefix with the name of the processor; its entries are in #TJobStatus::InputLimits.
inline constexpr TStringBuf AsyncProcessorLimitTypePrefix = "async_processor/";

inline std::string MakeAsyncProcessorLimitType(TStringBuf processorName)
{
    return std::string(AsyncProcessorLimitTypePrefix) + std::string(processorName);
}

//! Whether the entries of |limitType| carry a blocked-time share and nothing else.
inline bool IsBlockedTimeOnlyLimitType(TStringBuf limitType)
{
    return limitType == ControllerLimitType || limitType.StartsWith(AsyncProcessorLimitTypePrefix);
}

////////////////////////////////////////////////////////////////////////////////

struct TJobEntityLimitStatus
    : public NYTree::TYsonStructLite
{
    i64 Limit{};
    i64 Used{};
    std::optional<i64> Pending;
    //! Demand-backed buffer reservation before pool scaling, in the units of #Used.
    //! Excludes speculative output probes. Absent for an override, in v1 mode and before the
    //! first manage tick of a job.
    std::optional<i64> Demand;
    //! Share of the time the job spent with this buffer blocking the epoch loop,
    //! averaged over the window from the spec. Normalized by the job lifetime, so
    //! a job blocked since its start reports ~1 however young it is.
    double BlockedTimeShare{};

    REGISTER_YSON_STRUCT_LITE(TJobEntityLimitStatus);

    static void Register(TRegistrar registrar);
};

////////////////////////////////////////////////////////////////////////////////

struct TJobStatus
    : public NYTree::TYsonStruct
{
    TJobId JobId;

    bool IsFinished{};
    TError Error;
    // Component -> error.
    THashMap<std::string, TError> RetryableErrors;
    TInstant StartTime;
    std::optional<TInstant> FinishTime;
    TInstant UpdateTime;
    std::optional<TInstant> InitedTime;

    i64 Epoch{};

    TFromPartitionTraverseDataPtr FromPartitionTraverseData;
    THashMap<TStreamId, TStreamProgressReportPtr> StreamReports;
    std::vector<TInflightPointPtr> InflightHistory;
    TProcessingObservationPtr ProcessingObservation;
    std::optional<THashMap<TKey, TInstant>> ObservedKeys;

    TNodePerformanceMetricsPtr PerformanceMetrics;
    TNodeInputMetricsPtr InputMetrics;

    TComputationPartitionStatusPtr PartitionStatus;

    THashMap<std::string, double> EpochPartTimes;
    // Limits of input buffer. Source buffers and the async processors that hold back swift timers may be added.
    THashMap<std::string, THashMap<TStreamId, TJobEntityLimitStatus>> InputLimits;
    // Output buffer limits and controller blocking. Sink buffers may be added.
    THashMap<std::string, THashMap<TStreamId, TJobEntityLimitStatus>> OutputLimits;

    TInflightPointPtr GetLatestInflightPoint() const;

    REGISTER_YSON_STRUCT(TJobStatus);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TJobStatus);

////////////////////////////////////////////////////////////////////////////////

struct TMessageDistributorStatus
    : public NYTree::TYsonStruct
{
    THashMap<TStreamId, TTimestampStatistics> StreamTimestampStatistics;

    REGISTER_YSON_STRUCT(TMessageDistributorStatus);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TMessageDistributorStatus);

////////////////////////////////////////////////////////////////////////////////

struct TFileSnapshotStatus
    : public NYTree::TYsonStruct
{
    TFileSnapshotId SnapshotId;
    EFileSnapshotState State = EFileSnapshotState::Preparing;
    std::optional<EFileSnapshotPreparationStage> PreparationStage;
    TError Error;
    std::optional<TInstant> NextRetryAt;

    REGISTER_YSON_STRUCT(TFileSnapshotStatus);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TFileSnapshotStatus);

////////////////////////////////////////////////////////////////////////////////

struct TWorkerResourceStatus
    : public NYTree::TYsonStruct
{
    TResourceId ResourceId;
    EResourceLoadState LoadState = EResourceLoadState::NotLoaded;
    TError LoadError;

    std::optional<double> QueueSize30s;
    std::optional<double> QueueSize10m;
    std::optional<double> QueueGrowthRate30s;
    std::optional<double> QueueGrowthRate10m;
    std::optional<double> QueuePushRate30s;
    std::optional<double> QueuePushRate10m;
    std::optional<double> QueueFetchRate30s;
    std::optional<double> QueueFetchRate10m;

    //! Id of the revision this resource actually serves on the worker; missing when the
    //! resource does not track revisions.
    std::optional<i64> AppliedRevisionId;
    //! Id of the delivered target revision the resource is switching to.
    std::optional<i64> TargetRevisionId;

    std::optional<TResourceInstanceId> ResourceInstanceId;
    std::optional<ui64> ResourceIncarnationGeneration;
    //! Last fully active file snapshot on this instance.
    std::optional<TFileSnapshotId> ActiveFileSnapshotId;
    //! File snapshot currently being prepared or activated.
    TFileSnapshotStatusPtr PreparingFileSnapshot;
    //! Number of live accessor leases by file snapshot.
    THashMap<TFileSnapshotId, i64> LiveAccessorCounts;

    REGISTER_YSON_STRUCT(TWorkerResourceStatus);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TWorkerResourceStatus);

////////////////////////////////////////////////////////////////////////////////

struct TWorkerStatistics
    : public NYTree::TYsonStruct
{
    TLineageRatios LineageRatios;

    REGISTER_YSON_STRUCT(TWorkerStatistics);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TWorkerStatistics);

////////////////////////////////////////////////////////////////////////////////

struct TWorkerStatus
    : public NYTree::TYsonStruct
{
    std::optional<TIncarnationId> WorkerIncarnationId;
    TError PreviousCrashError;
    THashMap<std::string, TError> Errors;
    TMessageDistributorStatusPtr MessageDistributorStatus;
    THashMap<TResourceId, TWorkerResourceStatusPtr> ResourceStatuses;
    THashMap<TResourceId, EPreloadedResourceState> PreloadedResourceStates;
    TWorkerStatisticsPtr Statistics;
    THashMap<TResourceInstanceId, TWorkerResourceStatusPtr> ResourceInstanceStatuses;

    REGISTER_YSON_STRUCT(TWorkerStatus);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TWorkerStatus);

////////////////////////////////////////////////////////////////////////////////

class TFlowStateMutationNotifier
    : public TRefCounted
{
public:
    virtual void OnCreatePartition(const TPartitionPtr& newPartition);
    virtual void OnUpdatePartition(const TPartitionPtr& oldPartition, const TPartitionPtr& newPartition);
    virtual void OnRemovePartition(const TPartitionPtr& oldPartition);
    virtual void OnCreateJob(const TJobPtr& newJob);
    virtual void OnUpdateJob(const TJobPtr& oldJob, const TJobPtr& newJob);
    virtual void OnRemoveJob(const TJobPtr& oldJob, EJobFinishReason reason);
};

using TFlowStateMutationNotifierPtr = TIntrusivePtr<TFlowStateMutationNotifier>;

////////////////////////////////////////////////////////////////////////////////

struct TWorkerSpec
    : public NYTree::TYsonStruct
{
    THashSet<TResourceId> PreloadResources;
    //! When each of |PreloadResources| was requested.
    THashMap<TResourceId, TInstant> PreloadRequestTimes;
    //! Incarnation of the worker that received these preloads. A new incarnation of the same
    //! address has no preloaded resources, so the spec does not apply to it.
    std::optional<TIncarnationId> WorkerIncarnationId;

    REGISTER_YSON_STRUCT(TWorkerSpec);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TWorkerSpec);

////////////////////////////////////////////////////////////////////////////////

struct TFlowLayout
    : public NYTree::TYsonStruct
{
public:
    //! General content access.
    TTransactionalPersistedState<TJobId, TJobPtr> Jobs;
    TTransactionalPersistedState<TResourceInstanceId, TResourceInstancePtr> ResourceInstances;
    TTransactionalPersistedState<TPartitionId, TPartitionPtr> Partitions;

    //! Per-worker specs (keyed by worker RPC address). Filled by the controller.
    TTransactionalPersistedState<std::string, TWorkerSpecPtr> WorkerSpecs;

    DEFINE_BYVAL_RO_PROPERTY(ssize_t, Updated);

private:
    TPersistedStateControlPtr<std::string> PersistedStateControl_;
    TPersistedStatePtr<TPartitionId, TPartitionPtr> CommittedPartitions_;
    TPersistedStatePtr<TJobId, TJobPtr> CommittedJobs_;
    TPersistedStatePtr<TResourceInstanceId, TResourceInstancePtr> CommittedResourceInstances_;
    TPersistedStatePtr<std::string, TWorkerSpecPtr> CommittedWorkerSpecs_;
    TPersistedStateTransactionPtr Txn_;
    //! Transient: a clone captures the source layout's live write transaction here so that
    //! CreateSnapshot(/*committed*/ false) can seed the snapshot with its uncommitted writes.
    TPersistedStateTransactionPtr SourceWriteTransaction_;
    TFlowStateMutationNotifierPtr MutationNotifier_ = nullptr;
    std::optional<TSequenceId> SnapshotSequenceId_;

public:
    TVersion GetVersion() const;

    void AttachToControl(TPersistedStateControlPtr<std::string> control);
    void SetAsSlave();
    TFlowLayoutPtr Clone() const;
    //! Serializes the layout's "partitions"/"jobs" maps in addition to the struct's own yson output.
    void SerializeAsYson(NYson::IYsonConsumer* consumer);
    void Apply(const std::vector<TPersistedStateStorageRow<std::string>>& rows);
    std::vector<TPersistedStateStorageRow<std::string>> Follow(TSequenceId from) const;

    void StartMutation(TFlowStateMutationNotifierPtr notifier = nullptr);
    void CreateSnapshot(bool committed = true);
    void CommitMutation(TPersistedStateCommitContext* context = nullptr);
    void CreatePartition(TPartitionPtr partition);
    void UpdatePartition(TPartitionPtr partition);
    void UpdatePartition(TPartitionId id, EPartitionState state, i64 stateEpoch, TInstant stateTimestamp);
    void RemovePartition(const TPartitionId& id);
    void CreateJob(TJobPtr job);
    void UpdateJob(TJobPtr job);
    void UpdateJob(TJobId id, TLeaseId leaseId);
    void RemoveJob(const TJobId& id, EJobFinishReason jobFinishReason);
    void Commit();

    REGISTER_YSON_STRUCT(TFlowLayout);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TFlowLayout);

////////////////////////////////////////////////////////////////////////////////

struct TWorker
    : public TNodeInfo
{
    std::string LegacyAddress; // TODO: Remove after 2026-08-01.
    //! Worker groups provided by worker.
    std::vector<TWorkerGroupId> Groups;
    //! A map of capability->value pairs that the worker is able to provide (provided by worker).
    //! Note that zero value and absence of the key are cases with different meaning.
    //! A requirement with some key and zero value meet the first case while does not meet the second.
    THashMap<std::string, ssize_t> Capabilities;
    //! Instant of handshake with the worker.
    TInstant RegisterTime;

    REGISTER_YSON_STRUCT(TWorker);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TWorker);

////////////////////////////////////////////////////////////////////////////////

struct TWatermarks
    : public NYTree::TYsonStruct
{
    TSystemTimestamp SystemWatermark;
    TSystemTimestamp EventWatermark;

    REGISTER_YSON_STRUCT(TWatermarks);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TWatermarks);

////////////////////////////////////////////////////////////////////////////////

struct TWatermarkState
    : public NYTree::TYsonStruct
{
    TSystemTimestamp CurrentTimestamp;
    THashMap<TStreamId, TWatermarksPtr> Streams;
    THashMap<TWatermarkAlignmentGroup, TWatermarksPtr> AlignmentGroups;

    TSystemTimestamp GetCurrentTimestamp() const;
    TSystemTimestamp GetEventWatermark(const TStreamId& streamId) const;
    TSystemTimestamp GetSystemWatermark(const TStreamId& streamId) const;
    TSystemTimestamp GetWatermark(const TStreamId& streamId, ETimeType timeType) const;

    TSystemTimestamp GetAlignmentEventWatermark(const TWatermarkAlignmentGroup& groupId) const;
    TSystemTimestamp GetAlignmentSystemWatermark(const TWatermarkAlignmentGroup& groupId) const;

    REGISTER_YSON_STRUCT(TWatermarkState);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TWatermarkState);
DEFINE_REFCOUNTED_TYPE(TVersionedWatermarkState);

////////////////////////////////////////////////////////////////////////////////

DEFINE_REFCOUNTED_TYPE(TVersionedPipelineState);
DEFINE_REFCOUNTED_TYPE(TVersionedStreamsTraverse);
DEFINE_REFCOUNTED_TYPE(TVersionedInputProgress);
DEFINE_REFCOUNTED_TYPE(TVersionedFlowCoreTarget);
DEFINE_REFCOUNTED_TYPE(TVersionedResourceTargetRevisions);

struct TExecutionSpec
    : public NYTree::TYsonStruct
{
    TVersionedPipelineStatePtr PipelineState;

    TVersionedPipelineSpecPtr PipelineSpec; // It is not ground of truth, it is just replica.
    TVersionedExtendedPipelineSpecPtr ExtendedPipelineSpec;

    TVersionedDynamicPipelineSpecPtr DynamicPipelineSpec; // It is not ground of truth, it is just replica.

    TFlowLayoutPtr Layout;

    //! Flow core binary target explicitly set by user.
    TVersionedFlowCoreTargetPtr FlowCoreTarget;

    i64 GetEpoch() const;

    TVersionedStreamSpecStorageStatePtr StreamSpecStorageState;

    TVersionedStreamsTraversePtr InputStreamsTraverse;
    TVersionedInputProgressPtr InputStreamsProgress;
    TVersionedWatermarkStatePtr WatermarkState;

    //! Target revisions published by the resource controllers, delivered to every worker.
    TVersionedResourceTargetRevisionsPtr ResourceTargetRevisions;

    void AttachToControl(TPersistedStateControlPtr<std::string> control);
    void SetAsSlave();
    TExecutionSpecPtr Clone() const;
    void SerializeAsYson(NYson::IYsonConsumer* consumer) const;

    void StartMutation(TFlowStateMutationNotifierPtr notifier = nullptr);
    void CreateSnapshot(bool committed = true);
    void CommitMutation(TPersistedStateCommitContext* context = nullptr);

    REGISTER_YSON_STRUCT(TExecutionSpec);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TExecutionSpec);

bool CheckFlowCoreTarget(const TFlowCoreTarget& flowCoreTarget, const std::string& actualFlowCoreVersion);
bool CheckFlowCoreTarget(const TFlowViewPtr& flowView, const std::string& actualFlowCoreVersion);

////////////////////////////////////////////////////////////////////////////////

struct TExecutionSpecVersions
    : public NYTree::TYsonStruct
{
    i64 GetEpoch() const;

    TVersion PipelineStateVersion;

    TVersion PipelineSpecVersion;
    TVersion ExtendedPipelineSpecVersion;
    TVersion DynamicPipelineSpecVersion;

    TVersion LayoutVersion;
    TVersion FlowCoreTargetVersion;

    TVersion StreamSpecStorageStateVersion;

    TVersion InputStreamsTraverseVersion;
    TVersion InputStreamsProgressVersion;
    TVersion WatermarkStateVersion;
    TVersion ResourceTargetRevisionsVersion;

    REGISTER_YSON_STRUCT(TExecutionSpecVersions);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TExecutionSpecVersions);

TExecutionSpecVersionsPtr BuildExecutionSpecVersions(const TExecutionSpecPtr& executionSpec);

std::pair<TExecutionSpecPtr, std::vector<TPersistedStateStorageRow<std::string>>> PrepareExecutionSpecUpdate(const TExecutionSpecPtr& current, const TExecutionSpecVersionsPtr& versions);

TExecutionSpecPtr ApplyExecutionSpecUpdate(const TExecutionSpecPtr& current, const TExecutionSpecPtr& update, const std::vector<TPersistedStateStorageRow<std::string>>& stateUpdate);

////////////////////////////////////////////////////////////////////////////////

//! Aggregated observations of how much CPU per message a partition burned on two workers,
//! see #NBalancer::TWorkerCoefEstimator. One per observed pair, |From| < |To|.
struct TWorkerCoefEdge
    : public NYTree::TYsonStructLite
{
    std::string From;
    std::string To;
    //! Weighted mean of the observed log(coef(To) / coef(From)).
    double Obs{};
    double Weight{};
    TInstant UpdatedAt;

    REGISTER_YSON_STRUCT_LITE(TWorkerCoefEdge);

    static void Register(TRegistrar registrar);
};

//! Steady-state metrics last measured for a partition, kept across its jobs so that a freshly
//! started job does not make the partition look weightless to the balancer.
struct TPartitionMetricsHistory
    : public NYTree::TYsonStruct
{
    //! Worker the metrics were measured on.
    std::string WorkerAddress;
    double CpuUsage{};
    std::optional<double> MessagesPerSecond;
    //! Implementation the metrics were measured with, see #TNodePerformanceMetrics.
    std::optional<std::string> FlowCoreVersion;
    std::optional<TVersion> PipelineSpecVersion;

    REGISTER_YSON_STRUCT(TPartitionMetricsHistory);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TPartitionMetricsHistory);

////////////////////////////////////////////////////////////////////////////////

//! Persisted state of the CpuAware balancer of one worker group.
struct TBalancerGroupState
    : public NYTree::TYsonStruct
{
    //! Keyed by the pair: From, then To, with From < To.
    THashMap<std::string, THashMap<std::string, TWorkerCoefEdge>> WorkerCoefEdges;
    //! The last solution, log(coef) per worker.
    THashMap<std::string, double> WorkerLogCoefs;
    //! When each worker was last present in the group; absent workers are forgotten eventually.
    THashMap<std::string, TInstant> WorkerLastSeen;

    REGISTER_YSON_STRUCT(TBalancerGroupState);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TBalancerGroupState);

struct TBalancerState
    : public NYTree::TYsonStruct
{
    THashMap<TWorkerGroupId, TBalancerGroupStatePtr> Groups;
    //! Kept out of the layout: workers have no use for it, and a layout row would make every one
    //! of them rebuild its routing. An entry lives until the partition's next job matures.
    THashMap<TPartitionId, TPartitionMetricsHistoryPtr> PartitionHistories;

    REGISTER_YSON_STRUCT(TBalancerState);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TBalancerState);

////////////////////////////////////////////////////////////////////////////////

struct TJobManagerState
    : public NYTree::TYsonStruct
{
    THashMap<TComputationId, THashMap<std::string, NYson::TYsonString>> Computations;
    //! Computations whose legacy partitioning blob was written for rollback.
    THashSet<TComputationId> ProjectedLegacySinkStates;

    REGISTER_YSON_STRUCT(TJobManagerState);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TJobManagerState);

////////////////////////////////////////////////////////////////////////////////

struct TPartitionJobStatusBase
{
    TFromPartitionTraverseDataPtr LastTraverseData;
    //! Outputs reported complete by the current job in the current window epoch.
    THashSet<TStreamId> LastCompletedOutputStreamIds;
    TComputationPartitionStatusPtr LastPartitionStatus;
    std::optional<TJobId> CurrentJobId;
    TInstant CurrentJobStatusUpdateTime; // max(statusInstanceCreateTime, actualStatusReceivingTime).
    TJobStatusPtr CurrentJobStatus;      // Can be nullptr.
    TInstant LastRetryableErrorInstant;
};

struct TPartitionJobStatus
    : public NYTree::TYsonStruct
    , public TPartitionJobStatusBase
{
    REGISTER_YSON_STRUCT(TPartitionJobStatus);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TPartitionJobStatus);

////////////////////////////////////////////////////////////////////////////////

struct TFlowFeedback
    : public NYTree::TYsonStruct
{
    THashMap<TPartitionId, TPartitionJobStatusPtr> PartitionJobStatuses;
    THashMap<std::string, TWorkerStatusPtr, THash<TStringBuf>, TEqualTo<TStringBuf>> WorkerStatuses;
    TInstant UpdateTime;

    //! Returns the current job status for the given partition, or nullptr if the
    //! partition has no status snapshot or its CurrentJobStatus is not set.
    const TJobStatusPtr& GetCurrentJobStatus(const TPartitionId& partitionId) const;

    //! Returns the current job status only if its snapshot is fresh enough.
    const TJobStatusPtr& GetFreshCurrentJobStatus(
        const TPartitionId& partitionId,
        TInstant minUpdateTime) const;

    REGISTER_YSON_STRUCT(TFlowFeedback);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TFlowFeedback);

////////////////////////////////////////////////////////////////////////////////

//! Partition controls and computation-specific parameters delivered to the job on each heartbeat.
struct TDynamicPartitionSpec
    : public NYTree::TYsonStruct
{
    //! Finish the current job after its epoch so the partition can move to another worker.
    bool FinishAfterCurrentEpoch = false;

    //! Outputs blocked until overlapping interrupting partitions finish those streams.
    THashSet<TStreamId> BlockedOutputStreams;

    //! Suppress source diagnostics for this partition's unavailable group.
    bool AvailabilityGroupUnavailable{};

    //! Settings from the source that owns this partition.
    NYTree::IMapNodePtr ActiveSource;

    //! A non-null map means the coordinator has prepared this partition for the worker.
    NYTree::IMapNodePtr ComputationPartitionSpec;

    REGISTER_YSON_STRUCT(TDynamicPartitionSpec);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TDynamicPartitionSpec);

////////////////////////////////////////////////////////////////////////////////

struct TPartitionEphemeralState
    : public NYTree::TYsonStruct
{
    TInstant LastOkTime;
    EJobFinishReason PreviousJobFinishReason{};

    TInstant PreviousJobFailInstant;
    TError PreviousJobFailError;

    TInstant PreviousRebalancingInstant;

    TDynamicPartitionSpecPtr DynamicPartitionSpec;

    //! Only the controller tracks the target worker for the current job's graceful rebalance.
    std::optional<std::string> PendingGracefulRebalanceWorkerAddress;

    void ClearGracefulRebalance();

    REGISTER_YSON_STRUCT(TPartitionEphemeralState);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TPartitionEphemeralState);

////////////////////////////////////////////////////////////////////////////////

struct TStreamTraverseDataMetrics
    : public NYTree::TYsonStruct
{
    double SystemWatermarkMinMaxDifference{};
    double EventWatermarkMinMaxDifference{};

    REGISTER_YSON_STRUCT(TStreamTraverseDataMetrics);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TStreamTraverseDataMetrics);

////////////////////////////////////////////////////////////////////////////////

struct TPipelineSpeedStatistics
    : public NYTree::TYsonStructLite
{
    THashMap<TStreamId, TStreamSpeedStatistics> StreamSpeed1d; // EMA speeds with half-decay period of 1 day.
    TSystemTimestamp LastUpdated;                              // Timestamp of the last EMA update. Zero means never updated.

    REGISTER_YSON_STRUCT_LITE(TPipelineSpeedStatistics);

    static void Register(TRegistrar registrar);
};

////////////////////////////////////////////////////////////////////////////////

struct TMessageTransferingInfo
    : public virtual NYTree::TYsonStruct
{
    THashMap<TStreamId, TTimestampStatistics> StreamTimestampStatistics;

    TPipelineSpeedStatistics SpeedStatistics;

    REGISTER_YSON_STRUCT(TMessageTransferingInfo);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TMessageTransferingInfo);

////////////////////////////////////////////////////////////////////////////////

struct TFlowEphemeralState
    : public NYTree::TYsonStruct
{
    THashMap<TPartitionId, TPartitionEphemeralStatePtr> Partitions;
    THashMap<TComputationId, THashMap<TStreamId, TStreamTraverseDataMetricsPtr>> StreamTraverseDataMetrics;
    THashMap<TWorkerGroupId, TSequenceId> MaxAppliedBalancerSequenceIds;
    //! #TFlowLayout::Jobs grouped by worker incarnation, maintained by the layout mutation notifier.
    //! Never trimmed by the registered workers: a worker that registers late still owns its jobs.
    THashMap<TIncarnationId, THashSet<TJobId>> WorkerIncarnationsJobs;
    TMessageTransferingInfoPtr MessageTransferingInfo;
    NYPath::TRichYPath PipelinePath;
    THashSet<TComputationId> TraverseUncoveredComputations;
    THashSet<TComputationId> KeyCountPartitioningBlockedComputations;
    THashMap<TComputationId, NYTree::IMapNodePtr> KeyCountPartitioning;

    TLineageRatios LineageRatios;

    THashMap<TResourceId, NYTree::IMapNodePtr> ResourceControllerViews;

    //! Workers excluded from scheduling due to FlowCoreTarget mismatch, grouped by their FlowCoreVersion.
    struct TFlowCoreTargetMismatchedVersionGroup
    {
        std::string ExampleAddress;
        ui64 Count = 0;
    };

    THashMap<std::string, TFlowCoreTargetMismatchedVersionGroup> FlowCoreTargetMismatchedWorkers;

    const TPartitionEphemeralStatePtr& GetPartitionState(const TPartitionId& partitionId);

    REGISTER_YSON_STRUCT(TFlowEphemeralState);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TFlowEphemeralState);

////////////////////////////////////////////////////////////////////////////////

struct TFlowState
    : public NYTree::TYsonStruct
{
    TSystemTimestamp CurrentTimestamp;
    // To be synced with workers.
    TExecutionSpecPtr ExecutionSpec;

    // materialized ExecutionSpec->GetEpoch()
    // for debug reasons
    i64 Epoch{};

    THashMap<std::string, TWorkerPtr> Workers;

    // Aggregated TraverseData
    TPipelineTraverseDataPtr TraverseData;
    TPipelineStatusPtr Progress;

    TJobManagerStatePtr JobManagerState;

    TBalancerStatePtr BalancerState;

    // Used to warm up buffer demand on pipeline restart. Stored here to survive controller restarts.
    TPipelineSpeedStatistics SpeedStatistics;

    // Used to resolve when timers became due. Stored here to survive controller restarts.
    TPipelineWatermarkHistoryPtr WatermarkHistory;

    void AttachToControl(TPersistedStateControlPtr<std::string> control);
    void SetAsSlave();
    TFlowStatePtr Clone() const;
    void SerializeAsYson(NYson::IYsonConsumer* consumer) const;

    void StartMutation(TFlowStateMutationNotifierPtr notifier = nullptr);
    void CreateSnapshot(bool committed = true);
    void CommitMutation(TPersistedStateCommitContext* context = nullptr);

    REGISTER_YSON_STRUCT(TFlowState);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TFlowState);

////////////////////////////////////////////////////////////////////////////////

struct TFlowViewBase
{
    TFlowFeedbackPtr Feedback;             // Not persisted, filled from heartbeats.
    TFlowEphemeralStatePtr EphemeralState; // Not persisted, filled from DoIteration.
    TFlowStatePtr State;                   // Persisted, filled from DoIteration.
    TVersionedPipelineSpecPtr CurrentSpec;
    TVersionedDynamicPipelineSpecPtr CurrentDynamicSpec;

    bool IsSynced() const
    {
        return CurrentSpec->GetVersion() == State->ExecutionSpec->PipelineSpec->GetVersion() &&
            CurrentDynamicSpec->GetVersion() == State->ExecutionSpec->DynamicPipelineSpec->GetVersion();
    }

    void EnsureIsSynced() const
    {
        THROW_ERROR_EXCEPTION_IF(!IsSynced(), "FlowView is not synced");
    }
};

struct TFlowView
    : public NYTree::TYsonStruct
    , public TFlowViewBase
{
    void SerializeAsYson(NYson::IYsonConsumer* consumer) const;
    NYson::TYsonString SerializeAsYsonString() const;

    //! Deserializes a flow view from the serialized node and rebuilds its queryable layout
    //! (Partitions/Jobs) in one call, so consumers (e.g. describe) can resolve a partition or job by id.
    //!
    //! CAVEAT: the layout is restored from the node, not from real persisted state. The resulting flow
    //! view has no persisted-state backing and MUST NOT be used to save or persist back to YT.
    static TFlowViewPtr LoadFromNode(const NYTree::INodePtr& node, TPersistedStateControlPtr<std::string> control);

    TFlowViewPtr CopyPtr() const;

    REGISTER_YSON_STRUCT(TFlowView);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TFlowView);

////////////////////////////////////////////////////////////////////////////////

NYson::TYsonString SerializeFlowViewByPath(
    const TFlowViewPtr& flowView,
    const NYPath::TYPath& path);

////////////////////////////////////////////////////////////////////////////////

//! A pre-compressed full flow view plus the codec used, so callers can decompress.
struct TCompressedFlowView
{
    TSharedRef Data;
    NCompression::ECodec Codec{};
};

TCompressedFlowView CompressFlowViewYson(
    const NYson::TYsonString& ysonString,
    NCompression::ECodec codec);

class TFlowViewKeeper
    : public TRefCounted
{
public:
    TFlowViewKeeper();
    ~TFlowViewKeeper() override;

    void Init(TFlowStatePtr state, TFlowEphemeralStatePtr ephemeralState, TVersionedPipelineSpecPtr spec, TVersionedDynamicPipelineSpecPtr dynamicSpec);
    void Reset();

    // Returns true if the |feedback| was installed; false if dropped because the current static spec
    // version no longer matches |expectedSpecVersion| (the version captured at snapshot time, against
    // which the |feedback| was computed).
    bool SetFeedback(TFlowFeedbackPtr feedback, TVersion expectedSpecVersion);
    void SetStates(TFlowStatePtr state, TFlowEphemeralStatePtr ephemeralState);
    void SetSpecs(
        std::optional<TVersionedPipelineSpecPtr> spec,
        std::optional<TVersionedDynamicPipelineSpecPtr> dynamicSpec);
    void SetFlowCoreTarget(TVersionedFlowCoreTargetPtr flowCoreTarget);

    TFlowViewPtr TryGetFlowView() const;
    TFlowViewPtr GetFlowView() const;
    NYson::TYsonString GetYsonString(bool cache) const;
    //! Returns the subtree of the flow view at |path| (served from the by-path index for the cached view).
    NYson::TYsonString GetYsonStringByPath(const NYPath::TYPath& path, bool cache) const;
    //! Returns the cached compressed full flow view (rebuilt by RebuildNodeCache) and its codec.
    TCompressedFlowView GetCompressedYsonString() const;
    //! Compresses arbitrary flow view YSON (e.g. a sub-path result) with the current dynamic-spec codec.
    TCompressedFlowView CompressYson(const NYson::TYsonString& yson) const;
    //! |invoker| is a pool invoker used to build the by-path index in parallel with the compression.
    void RebuildNodeCache(const IInvokerPtr& invoker);

private:
    YT_DECLARE_SPIN_LOCK(TSpinLock, Lock_);
    TFlowViewPtr FlowView_ = nullptr;
    NYson::TYsonString CachedYsonString_;
    TIndexedYsonStringPtr CachedYsonIndex_;
    TSharedRef CachedCompressedFlowView_;
    NCompression::ECodec CachedCompressionCodec_{};

    void EnsureInit(TGuard<TSpinLock>& guard) const;
};

DEFINE_REFCOUNTED_TYPE(TFlowViewKeeper);

////////////////////////////////////////////////////////////////////////////////

struct TPipelineImportantVersions
    : public NYTree::TYsonStruct
{
    TVersion PipelineSpecVersion;
    TVersion PipelineStateVersion;
    TVersion FlowCoreTargetVersion;

    //! Throws if any version in |this| (the expected) differs from |actual|.
    void EnsureEqual(const TPipelineImportantVersions& actual) const;

    REGISTER_YSON_STRUCT(TPipelineImportantVersions);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TPipelineImportantVersions);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow
