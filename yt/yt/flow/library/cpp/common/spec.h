#pragma once

#include "dynamic_spec.h"
#include "file_provider.h"
#include "public.h"
#include "spec_validation.h"
#include "yt_path_option.h"

#include <yt/yt/flow/library/cpp/misc/retryable_client_spec.h>
#include <yt/yt/flow/library/cpp/source_read_delay/public.h>

#include <yt/yt/client/table_client/schema.h>
#include <yt/yt/core/concurrency/public.h>
#include <yt/yt/core/misc/config.h>
#include <yt/yt/core/misc/public.h>
#include <yt/yt/core/rpc/public.h>

#include <yt/yt/flow/library/cpp/client/public.h>
#include <yt/yt/flow/library/cpp/serializer/state.h>

#include <yt/yt/core/ytree/size.h>
#include <yt/yt/core/ytree/yson_struct.h>

#include <mutex>

namespace NYT::NFlow {

////////////////////////////////////////////////////////////////////////////////

TStreamId MakeGlobalStreamId(const TComputationId& computationId, const TStreamId& localStreamId, const TComputationSpecPtr& spec);

////////////////////////////////////////////////////////////////////////////////

struct TStreamSpec
    : public NYTree::TYsonStruct
{
    std::optional<std::string> ClassName;
    NTableClient::TTableSchemaPtr Schema;
    std::string MigrationFunction;

    REGISTER_YSON_STRUCT(TStreamSpec);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TStreamSpec);

bool operator==(const TStreamSpec& lhs, const TStreamSpec& rhs);

////////////////////////////////////////////////////////////////////////////////

struct TResourceDescription
    : public NYTree::TYsonStruct
{
    //! Alias is used to distinguish different resources for computations
    //! with the same class. This way computation implementation can refer its
    //! required resources by predefined name.
    std::optional<TResourceId> Alias;
    bool Worker{};
    bool Controller{};

    REGISTER_YSON_STRUCT(TResourceDescription);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TResourceDescription);

////////////////////////////////////////////////////////////////////////////////

struct TResourceSpec
    : public NYTree::TYsonStruct
{
    std::string ResourceClassName;
    NYTree::IMapNodePtr Parameters;
    THashMap<TFileProviderId, TFileProviderSpecPtr> FileProviders;
    THashMap<TResourceId, TResourceDescriptionPtr> Dependencies;
    THashMap<std::string, ssize_t> RequiredCapabilities;
    bool PreloadRequired{};
    //! Loads the resource eagerly on units where a computation requires it. Worker instances
    //! remain resident while assigned in the layout and are released after pipeline jobs stop.
    //! Controller instances retain their existing lifetime. Mutually exclusive with preload_required.
    bool AlwaysOn{};

    REGISTER_YSON_STRUCT(TResourceSpec);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TResourceSpec);

////////////////////////////////////////////////////////////////////////////////

struct TEventTimestampAssignerSpec
    : public NYTree::TYsonStruct
{
    std::optional<std::string> Column;
    ETimestampFormat Format{};
    bool LimitBySystemTimestamp{};

    REGISTER_YSON_STRUCT(TEventTimestampAssignerSpec);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TEventTimestampAssignerSpec);

////////////////////////////////////////////////////////////////////////////////

struct TIdlePartitionsSpec
    : public NYTree::TYsonStruct
{
    TDuration Duration;
    double MaxRatio{};

    REGISTER_YSON_STRUCT(TIdlePartitionsSpec);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TIdlePartitionsSpec);

////////////////////////////////////////////////////////////////////////////////

struct TUnavailablePartitionGroupsSpec
    : public NYTree::TYsonStruct
{
    // Advance the watermark past unavailable groups only while unavailable groups <= MaxUnavailableGroups
    // and available groups >= MinAvailableGroups. The latter keeps a single-group source (lbkx,
    // non-LB) from advancing when its only group is down.
    int MaxUnavailableGroups{};
    int MinAvailableGroups{};

    REGISTER_YSON_STRUCT(TUnavailablePartitionGroupsSpec);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TUnavailablePartitionGroupsSpec);

////////////////////////////////////////////////////////////////////////////////

struct TLateDataPartitionsSpec
    : public virtual NYTree::TYsonStruct
{
    TWatermarkPercentile Value;
    TDuration Delay;

    REGISTER_YSON_STRUCT(TLateDataPartitionsSpec);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TLateDataPartitionsSpec);

////////////////////////////////////////////////////////////////////////////////

struct TWatermarkGeneratorSpec
    : public NYTree::TYsonStruct
{
    bool UseSourceWatermark{};
    TDuration OutOfOrdernessBound;
    TIdlePartitionsSpecPtr IdlePartitions;
    TUnavailablePartitionGroupsSpecPtr UnavailablePartitionGroups;
    TLateDataPartitionsSpecPtr LateDataPartitions;

    REGISTER_YSON_STRUCT(TWatermarkGeneratorSpec);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TWatermarkGeneratorSpec);

////////////////////////////////////////////////////////////////////////////////

struct TWatermarkAlignmentSpec
    : public NYTree::TYsonStruct
{
    TWatermarkAlignmentGroup GroupName;
    TDuration DriftBound;
    std::optional<THashMap<TStreamId, TDuration>> ReadDelays;

    REGISTER_YSON_STRUCT(TWatermarkAlignmentSpec);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TWatermarkAlignmentSpec);

////////////////////////////////////////////////////////////////////////////////

struct TWatermarkPercentileSpec
    : public NYTree::TYsonStruct
{
    TWatermarkPercentile Value;
    TDuration Delay;

    REGISTER_YSON_STRUCT(TWatermarkPercentileSpec);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TWatermarkPercentileSpec);

////////////////////////////////////////////////////////////////////////////////

struct TWatermarkStrategySpec
    : public NYTree::TYsonStruct
{
    // Would applied to all OutputStreams.
    // Would not override already set EventTimestamps.
    TEventTimestampAssignerSpecPtr EventTimestampAssigner;
    TWatermarkGeneratorSpecPtr WatermarkGenerator;
    TWatermarkAlignmentSpecPtr WatermarkAlignment;
    TWatermarkPercentileSpecPtr WatermarkPercentile;

    REGISTER_YSON_STRUCT(TWatermarkStrategySpec);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TWatermarkStrategySpec);

////////////////////////////////////////////////////////////////////////////////

struct TSourceSpec
    : public NYTree::TYsonStruct
{
    std::string SourceClassName;

    NYTree::IMapNodePtr Parameters;

    REGISTER_YSON_STRUCT(TSourceSpec);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TSourceSpec);

////////////////////////////////////////////////////////////////////////////////

struct TSinkSpec
    : public NYTree::TYsonStruct
{
    std::string SinkClassName;

    THashSet<TStreamId> InputStreamIds;

    NYTree::IMapNodePtr Parameters;

    REGISTER_YSON_STRUCT(TSinkSpec);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TSinkSpec);

////////////////////////////////////////////////////////////////////////////////

struct TTimerCondition
    : public NYTree::TYsonStruct
{
    ETimeType TimeType{};
    TDuration Delay;
    std::optional<THashSet<TStreamId>> Streams;
    std::optional<THashMap<TStreamId, TDuration>> StreamsWithDelays;

    REGISTER_YSON_STRUCT(TTimerCondition);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TTimerCondition);

////////////////////////////////////////////////////////////////////////////////

struct TTimerSpec
    : public TTimerCondition
{
    bool DeduplicateEqualTimestamps{};
    // A swift timer is acknowledged once its tasks of #IOutputCollector::Add() complete. It requires disabled
    // DeduplicateEqualTimestamps and the in-memory timer store, and its trigger timestamp must not be ahead
    // of the current one.
    bool Swift{};

    REGISTER_YSON_STRUCT(TTimerSpec);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TTimerSpec);

////////////////////////////////////////////////////////////////////////////////

struct TKeyVisitorStreamSpec
    : public NYTree::TYsonStruct
{
    // Internal state names to visit.
    // Null means all internal states when ExternalNames is null too (the scan-all mode) and nothing
    // otherwise; empty means nothing.
    std::optional<THashSet<TStateName>> Names;
    // External-state-manager and joiner names to visit. A joiner is swept only when explicitly
    // listed here. A visitor-driven joiner may be listed in at most one key-visitor stream.
    // Null means all external state managers, but no joiners, when Names is null too (the scan-all
    // mode) and nothing otherwise; empty means nothing.
    std::optional<THashSet<TStateName>> ExternalNames;

    // Visitor-driven joiners swept alongside the stream without contributing keys: each is listed
    // over the same key ranges as the stream's own sources, so its rows are available to the
    // visit handler, but a key present only in the joiner produces no visit — a weak (left) join
    // against the keys of Names/ExternalNames. Disjoint with ExternalNames; the one-stream rule
    // above counts both lists.
    // Null means nothing, the same as empty.
    std::optional<THashSet<TStateName>> WeakExternalNames;

    // Input and source streams whose completion the visitor waits for before it may finalize.
    // Narrowing lets a visitor retire once the streams it actually feeds on are done, ignoring
    // the ones that outlive it.
    // Null means all: every input and source stream of the computation; empty means nothing, so
    // the visitor may finalize right away.
    std::optional<THashSet<TStreamId>> UpstreamStreams;

    TTimerConditionPtr TimeFilter;

    //! Target number of uniform hash buckets per partition.
    int BucketCount{};

    REGISTER_YSON_STRUCT(TKeyVisitorStreamSpec);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TKeyVisitorStreamSpec);

////////////////////////////////////////////////////////////////////////////////

struct TDynamicKeyVisitorStreamSpec
    : public NYTree::TYsonStruct
{
    //! Duration of a calendar round. A visit covers all missed rounds for its key.
    //! Event time reflects generated progress. Stream lag reflects committed progress.
    TDuration Period;

    //! Maximum number of visits buffered between the background fill task
    //! and the consumer, in rows.
    NYTree::TSize BufferRowLimit;

    //! Maximum total number of source rows read in one background fill iteration, before filtering.
    NYTree::TSize MaxScanRowsPerIteration;

    //! Delay between idle background fill iterations. Unfinished pages and pass
    //! rollover schedule the next iteration immediately.
    TDuration BackgroundFillPeriod;

    //! Deprecated. Catch-up starts as soon as the scan falls behind.
    TDuration CatchupLagThreshold;

    //! Rate multiplier for overdue work. Values above 1.2 are capped at 1.2.
    double CatchupSpeedupMultiplier{};

    //! Whether the visitor follows the computation's upstreams, the way a source follows its
    //! input: when set (the default), the pass that starts once the upstreams are Completed is
    //! marked Final and the visit stream reports itself empty after it. Unset it for a periodic
    //! scanner that must sweep for as long as the pipeline runs — a computation with no input
    //! and no source streams has no upstream to follow, so leaving this set retires its
    //! partitions after a single pass. Dynamic on purpose: it can be switched on a running
    //! pipeline to ask a scanner to finish.
    bool Finite{};

    //! Whether the final pass must be a complete sweep started after the upstreams completed.
    //! Set by default, which is the documented guarantee. Unset it to let the visitor finalize
    //! the pass it already has in flight instead, trading the guarantee for a faster stop.
    bool FullFinalPass{};

    REGISTER_YSON_STRUCT(TDynamicKeyVisitorStreamSpec);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TDynamicKeyVisitorStreamSpec);

////////////////////////////////////////////////////////////////////////////////

struct THeavyHittersSpec
    : public virtual NYTree::TYsonStructLite
{
    TDuration Window;
    double Threshold{};
    i64 Limit{};

    REGISTER_YSON_STRUCT_LITE(THeavyHittersSpec);

    static void Register(TRegistrar registrar);
};

////////////////////////////////////////////////////////////////////////////////

struct TPivotFinderSpec
    : public virtual NYTree::TYsonStructLite
{
    ssize_t PartCount{};
    ssize_t WindowSize{};

    REGISTER_YSON_STRUCT_LITE(TPivotFinderSpec);

    static void Register(TRegistrar registrar);
};

////////////////////////////////////////////////////////////////////////////////

struct TInputOrderingSpec
    : public NYTree::TYsonStruct
{
    ETimeType TimeType{};
    THashMap<TStreamId, TDuration> StreamDelays;
    //! Higher value is more important; streams not listed have priority 0. Range [-15, 15].
    THashMap<TStreamId, int> StreamPriorities;

    REGISTER_YSON_STRUCT(TInputOrderingSpec);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TInputOrderingSpec);

////////////////////////////////////////////////////////////////////////////////

struct TExternalStateTimestampSpec
    : public NYTree::TYsonStruct
{
    std::string Column;
    ETimestampFormat Format{};

    REGISTER_YSON_STRUCT(TExternalStateTimestampSpec);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TExternalStateTimestampSpec);

////////////////////////////////////////////////////////////////////////////////

//! Spec entry for an external state manager bound to a name inside a computation.
//! ``ExternalStateManagerClassName`` is ``TypeName<TManager>()`` looked up in
//! ``TRegistry``; ``Parameters`` is the manager-specific YSON parameters.
struct TExternalStateManagerSpec
    : public NYTree::TYsonStruct
{
    std::string ExternalStateManagerClassName;
    TExternalStateTimestampSpecPtr Timestamp;
    //! When ``true`` (default), the framework preloads every message, timer and visit key of the
    //! epoch before each #DoProcess(); when ``false``, the computation preloads the keys it needs
    //! itself.
    bool AutoPreload{};
    NYTree::IMapNodePtr Parameters;

    REGISTER_YSON_STRUCT(TExternalStateManagerSpec);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TExternalStateManagerSpec);

////////////////////////////////////////////////////////////////////////////////

struct TDynamicExternalStateManagerSpec
    : public NYTree::TYsonStruct
{
    NYTree::IMapNodePtr Parameters;

    REGISTER_YSON_STRUCT(TDynamicExternalStateManagerSpec);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TDynamicExternalStateManagerSpec);

////////////////////////////////////////////////////////////////////////////////

//! Describes how the joiner is joined with the computation's streams.
struct TStateJoinSpec
    : public NYTree::TYsonStruct
{
    //! When set, the joiner's lookup key is re-extracted from each input message under this
    //! schema (instead of using the computation's group-by key as-is).
    NTableClient::TTableSchemaPtr KeySchemaOverride;
    //! Streams whose messages and timers provide keys for this joiner. ``nullopt`` means
    //! "every input/timer/source stream of the computation".
    std::optional<THashSet<TStreamId>> KeyProviderStreams;

    REGISTER_YSON_STRUCT(TStateJoinSpec);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TStateJoinSpec);

////////////////////////////////////////////////////////////////////////////////

//! Read-only counterpart of #TExternalStateManagerSpec.
struct TExternalStateJoinerSpec
    : public NYTree::TYsonStruct
{
    std::string ExternalStateJoinerClassName;
    TExternalStateTimestampSpecPtr Timestamp;
    //! When set, the framework looks up this static resource (must implement
    //! #IYTClientProvider) and uses its #Get() as the joiner's YT client. The joiner's
    //! ``GetClient(cluster)`` ignores the ``cluster`` argument when this is set.
    std::optional<TResourceId> ClientProviderResourceId;
    //! When set, the framework looks up this static resource (must implement
    //! #IYTClientProvider) and uses ``GetClient(cluster)`` against it. Mutually exclusive with
    //! ``ClientProviderResourceId`` (the latter takes precedence).
    std::optional<TResourceId> ClientFactoryResourceId;
    TStateJoinSpecPtr JoinOn;
    //! When ``true`` (default), framework auto-preloads keys before each #DoProcess().
    //! When ``false``, the computation must call #PreloadKeyStates() itself.
    bool AutoPreload{};
    NYTree::IMapNodePtr Parameters;

    REGISTER_YSON_STRUCT(TExternalStateJoinerSpec);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TExternalStateJoinerSpec);

////////////////////////////////////////////////////////////////////////////////

struct TDynamicExternalStateJoinerSpec
    : public NYTree::TYsonStruct
{
    NYTree::IMapNodePtr Parameters;

    REGISTER_YSON_STRUCT(TDynamicExternalStateJoinerSpec);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TDynamicExternalStateJoinerSpec);

////////////////////////////////////////////////////////////////////////////////

//! Read-only join over the internal per-key state of another computation. Unlike
//! ``TExternalStateJoinerSpec`` (which reads an arbitrary YT table through a user-registered
//! class), this reads the foreign computation's framework-managed state table directly, so it
//! carries no ``class_name``/``parameters`` — only the target and the join key.
struct TStateJoinerSpec
    : public NYTree::TYsonStruct
{
    //! Computation whose internal state is read.
    TComputationId ComputationId;
    //! State-client name within the target computation — the prefix it passed to ``InitClient``
    //! (must start with ``/``).
    TStateName StateName;
    TStateJoinSpecPtr JoinOn;
    //! When ``true`` (default), framework auto-preloads keys before each ``DoProcess``.
    //! When ``false``, the computation must call ``PreloadKeyStates`` itself.
    bool AutoPreload{};

    REGISTER_YSON_STRUCT(TStateJoinerSpec);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TStateJoinerSpec);

////////////////////////////////////////////////////////////////////////////////

struct TDynamicStateJoinerSpec
    : public NYTree::TYsonStruct
{
    //! TTL cache of loaded states. Disabled by default (``ttl = 0``): each epoch reloads at
    //! ``SyncLastCommittedTimestamp``.
    TDynamicExpiringJobNamedStateCacheSpecPtr Cache;

    REGISTER_YSON_STRUCT(TDynamicStateJoinerSpec);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TDynamicStateJoinerSpec);

////////////////////////////////////////////////////////////////////////////////

struct TKeyCountPartitioningSpec
    : public NYTree::TYsonStruct
{
    bool Enable = false;
    i64 MaxKeysPerPartition = 1;

    REGISTER_YSON_STRUCT(TKeyCountPartitioningSpec);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TKeyCountPartitioningSpec);

////////////////////////////////////////////////////////////////////////////////

struct TPartitioningSpec
    : public virtual NYTree::TYsonStruct
{
    TKeyCountPartitioningSpecPtr KeyCountPartitioning;

    REGISTER_YSON_STRUCT(TPartitioningSpec);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TPartitioningSpec);

////////////////////////////////////////////////////////////////////////////////

struct TDynamicKeyCountPartitioningSpec
    : public NYTree::TYsonStruct
{
    TDuration KeyRetentionPeriod;
    TDuration RebalancePeriod;

    REGISTER_YSON_STRUCT(TDynamicKeyCountPartitioningSpec);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TDynamicKeyCountPartitioningSpec);

////////////////////////////////////////////////////////////////////////////////

struct TDynamicPartitioningSpec
    : public virtual NYTree::TYsonStruct
{
    static constexpr int DefaultMinPartitionCount = 3;
    static constexpr int DefaultMaxPartitionCount = 20'000;
    TDynamicKeyCountPartitioningSpecPtr KeyCountPartitioning;

    std::optional<int> DesiredPartitionCount;
    std::optional<int> MinPartitionCount;
    std::optional<int> MaxPartitionCount;
    std::optional<int> SinkChannelMultiplier;
    std::optional<int> ResourceBalancingPartitionsPerWorker;
    std::optional<double> DesiredAveragePartitionCpuLoad;
    std::optional<double> DesiredAveragePartitionMemoryUsed;
    std::optional<double> DesiredAveragePartitionMessagesPerSecond;
    std::optional<double> DesiredAveragePartitionBytesPerSecond;
    std::optional<double> DesiredAveragePartitionTimerCount;
    std::optional<double> AllowedPartitionCountDeviation;
    std::optional<TDuration> PartitionCountDoubleDelay;
    std::optional<TDuration> PartitionCountHalfDelay;
    std::optional<TDuration> ThroughputWarmupPeriod;
    double ThroughputMaxExplorationFactor{};

    std::pair<i64, i64> GetPartitionCountBounds() const;

    REGISTER_YSON_STRUCT(TDynamicPartitioningSpec);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TDynamicPartitioningSpec);

////////////////////////////////////////////////////////////////////////////////

struct TComputationSpec
    : public NYTree::TYsonStruct
{
    static constexpr bool ExperimentalEnableNonUintKeyDefault = false;
    static constexpr ETimerStoreBackend DefaultTimerStoreBackend = ETimerStoreBackend::InMemory;
    static constexpr i64 DefaultTimerPageSize = 4096;
    static constexpr i64 MinTimerPageSize = 16;

    std::string ComputationClassName;

    //! For the generic process-function adapters (computation_class_name selects the adapter):
    //! the registered name of the process function to host and its static parameters block.
    //! Ignored by computations that are not process-function adapters.
    std::optional<std::string> ProcessingFunction;
    NYTree::IMapNodePtr ProcessingFunctionParameters;

    //! Process functions connected by stream IDs; replaced with the generated fields by #ResolveProcessFunctionGraphs().
    TProcessFunctionGraphSpecPtr ProcessFunctionGraph;

    NTableClient::TTableSchemaPtr GroupBySchema;
    std::optional<bool> ExperimentalEnableNonUintKey;
    THashSet<TStreamId> InputStreamIds;
    THashSet<TStreamId> OutputStreamIds;
    //! Output messages up to this size are allowed when every output stream is consumed only by local sinks.
    //! Only #TSwiftOrderedSourceComputation honors it.
    std::optional<i64> MaxLocalMessageByteSize;

    THashMap<TStreamId, THashSet<TStreamId>> StreamsDependency;

    TWatermarkStrategySpecPtr WatermarkStrategy;

    THashMap<TResourceId, TResourceDescriptionPtr> RequiredResourceIds;

    NYTree::IMapNodePtr Parameters;

    THashMap<TStreamId, TTimerSpecPtr> TimerStreams;
    THashMap<TStreamId, TKeyVisitorStreamSpecPtr> KeyVisitorStreams;
    THashMap<TStreamId, TSourceSpecPtr> SourceStreams;
    THashMap<TSinkId, TSinkSpecPtr> Sinks;

    //! External state managers/joiners bound to user-facing client names. Look up the
    //! ``ClassName`` of each entry in ``TRegistry`` to obtain the implementation.
    THashMap<TStateName, TExternalStateManagerSpecPtr> ExternalStateManagers;
    THashMap<TStateName, TExternalStateJoinerSpecPtr> ExternalStateJoiners;

    //! Read-only joiners over other computations' internal state, bound to client names.
    THashMap<TStateName, TStateJoinerSpecPtr> StateJoiners;


    THeavyHittersSpec HeavyHitters;
    std::optional<TPivotFinderSpec> PivotFinder;

    TInputOrderingSpecPtr InputOrdering;

    EDistributionOrdering DistributionOrdering{};

    TWorkerGroupId WorkerGroup;

    bool AllowTimerSelfDependency{};
    std::optional<bool> UseCompactInputMessages;
    //! Forbids consumers to deduplicate this computation's outputs by per-source frontiers; required
    //! to emit output message id suffixes other than sequence numbers.
    bool DisableFrontierDeduplication{};
    //! Input deduplication of a transform; frontier modes apply to eligible input streams only.
    EInputDeduplication InputDeduplication{};

    //! Timer store backend and page size. A backend change is applied by a conversion at
    //! the next job start; pages are split and merged gradually to approach the configured page size.
    ETimerStoreBackend TimerStoreBackend{};
    NYTree::TSize TimerPageSize;

    bool NeedsPivots(const TPartitioningSpecPtr& partitioning) const;
    std::optional<TPivotFinderSpec> ResolvePivotFinder(const TPartitioningSpecPtr& partitioning) const;
    bool UsesRangePartitioning() const;
    void ValidateRangePartitioning() const;

    bool AllowsFrontierDeduplicationOfOutputs() const;

    REGISTER_YSON_STRUCT(TComputationSpec);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TComputationSpec);

////////////////////////////////////////////////////////////////////////////////

std::vector<TStreamId> BuildTopologicalStreamOrder(const TComputationSpec& spec);

THashSet<TStreamId> ComputeAllowedInputStreams(
    const THashSet<TStreamId>& allowedOutputStreams,
    const TComputationSpecPtr& spec);

////////////////////////////////////////////////////////////////////////////////

//! The input and source streams whose completion the key-visitor stream |visitStreamId|
//! waits for: its ``upstream_streams`` when set, every input and source stream of the
//! computation otherwise. An empty result means the visitor has nothing to wait for and
//! may finalize as soon as it starts.
THashSet<TStreamId> ComputeKeyVisitorUpstreamStreams(
    const TComputationSpec& computationSpec,
    const TStreamId& visitStreamId);

////////////////////////////////////////////////////////////////////////////////

//! Whether the computation keeps the event ordering of its timers, which only a percentile
//! watermark needs; meaningful for the paged backend only.
bool ResolveTimerEventOrdering(const TComputationSpecPtr& spec);

////////////////////////////////////////////////////////////////////////////////

//! Resolves the effective ``use_compact_input_messages`` decision for a computation.
//! An explicit spec value wins; otherwise compact deduplication is enabled whenever
//! ``experimental_enable_non_uint_key`` is not set, i.e. partitioning is exclusively by
//! the required uint64 hash column.
bool ResolveUseCompactInputMessages(const TComputationSpecPtr& spec);

////////////////////////////////////////////////////////////////////////////////

struct TFailureHandlerSpec
    : public NYTree::TYsonStruct
{
    bool Enabled = false;

    REGISTER_YSON_STRUCT(TFailureHandlerSpec);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TFailureHandlerSpec);

////////////////////////////////////////////////////////////////////////////////

struct TPipelineSpec
    : public NYTree::TYsonStruct
{
    THashMap<TComputationId, TComputationSpecPtr> Computations;
    THashMap<TResourceId, TResourceSpecPtr> Resources;
    THashMap<TStreamId, TStreamSpecPtr> Streams;

    TFailureHandlerSpecPtr FailureHandler;
    EProgressMode ExperimentalProgressMode = EProgressMode::Traverse;

    REGISTER_YSON_STRUCT(TPipelineSpec);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TPipelineSpec);

////////////////////////////////////////////////////////////////////////////////

struct TExtendedComputationSpec
    : public NYTree::TYsonStruct
{
    THashSet<TStreamId> AllStreamIds;
    THashMap<TStreamId, THashSet<TComputationId>> Subscribers;
    //! Input streams deduplicated by frontiers: every producer emits source-ordered output and allows it.
    //! Filled only for computations with frontier input deduplication.
    THashSet<TStreamId> FrontierDeduplicationInputStreamIds;

    REGISTER_YSON_STRUCT(TExtendedComputationSpec);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TExtendedComputationSpec);

////////////////////////////////////////////////////////////////////////////////

struct TExtendedPipelineSpec
    : public NYTree::TYsonStruct
{
    THashMap<TComputationId, TExtendedComputationSpecPtr> Computations;

    REGISTER_YSON_STRUCT(TExtendedPipelineSpec);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TExtendedPipelineSpec);

////////////////////////////////////////////////////////////////////////////////

TExtendedPipelineSpecPtr BuildExtendedPipelineSpec(const TPipelineSpecPtr& spec);

////////////////////////////////////////////////////////////////////////////////

struct TDynamicSourceSpec
    : public NYTree::TYsonStruct
{
    NYTree::IMapNodePtr Parameters;
    bool Draining{};

    REGISTER_YSON_STRUCT(TDynamicSourceSpec);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TDynamicSourceSpec);

////////////////////////////////////////////////////////////////////////////////

struct TDynamicSinkSpec
    : public NYTree::TYsonStruct
{
    NYTree::IMapNodePtr Parameters;

    REGISTER_YSON_STRUCT(TDynamicSinkSpec);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TDynamicSinkSpec);

////////////////////////////////////////////////////////////////////////////////

struct TDynamicStateFormatSpec
    : public NYsonSerializer::TFormat
{
    bool Compress{};
    double RecodeProbability{};

    REGISTER_YSON_STRUCT(TDynamicStateFormatSpec);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TDynamicStateFormatSpec);

////////////////////////////////////////////////////////////////////////////////

struct TDynamicTableRequestSpec
    : public NYTree::TYsonStruct
{
    NYTree::TSize SelectMinLimit;
    i64 SelectLimitMultiplier{};
    NYTree::TSize SelectMaxLimit;
    //! Byte budget of a page when the loaded rows carry their sizes.
    NYTree::TSize SelectMaxDataWeight;

    REGISTER_YSON_STRUCT(TDynamicTableRequestSpec);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TDynamicTableRequestSpec);

////////////////////////////////////////////////////////////////////////////////

struct TDynamicStateSpec
    : public NYTree::TYsonStruct
{
    TDynamicStateFormatSpecPtr Format;
    TDynamicTableRequestSpecPtr TableRequest;

    REGISTER_YSON_STRUCT(TDynamicStateSpec);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TDynamicStateSpec);

////////////////////////////////////////////////////////////////////////////////

struct TDynamicStateManagerSpec
    : public TDynamicStateSpec
{
    THashMap<TStateName, TDynamicStateFormatSpecPtr> FormatOverrides;

    REGISTER_YSON_STRUCT(TDynamicStateManagerSpec);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TDynamicStateManagerSpec);

////////////////////////////////////////////////////////////////////////////////

struct TDynamicInputStoreSpec
    : public NYTree::TYsonStruct
{
    //! Frontier deduplication only.
    TDynamicTableRequestSpecPtr TableRequest;
    NCompression::ECodec StateCodec{};
    //! How long a successor keeps a retired predecessor row after its newest entry passed the watermark.
    TDuration RetiredFrontierDeduplicationDelay;

    REGISTER_YSON_STRUCT(TDynamicInputStoreSpec);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TDynamicInputStoreSpec);

////////////////////////////////////////////////////////////////////////////////

struct TDynamicTimerStoreSpec
    : public NYTree::TYsonStruct
{
    TDynamicTableRequestSpecPtr TableRequest;

    // Paged backend only.
    //! Maximum timer row writes per required insertion in one epoch.
    double TimerWriteMultiplier{};

    REGISTER_YSON_STRUCT(TDynamicTimerStoreSpec);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TDynamicTimerStoreSpec);

////////////////////////////////////////////////////////////////////////////////

struct TDynamicOutputStoreSpec
    : public NYTree::TYsonStruct
{
    TDynamicTableRequestSpecPtr TableRequest;
    NCompression::ECodec CompressionCodec{};
    NYTree::TSize MaxChunkMessageCount;

    REGISTER_YSON_STRUCT(TDynamicOutputStoreSpec);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TDynamicOutputStoreSpec);

////////////////////////////////////////////////////////////////////////////////

struct TMessageBatcherSettings
    : public NYTree::TYsonStruct
{
    // Maximum time to collect input batch.
    TDuration BatchDuration;

    // Existing producers apply row and byte limits independently to their own batches.
    NYTree::TSize MaxRowsPerBatch;
    NYTree::TSize MaxBytesPerBatch;

    // Maximum number of distinct keys in a keyed input-message batch. Unset disables this limit.
    std::optional<NYTree::TSize> MaxKeysPerBatch;

    REGISTER_YSON_STRUCT(TMessageBatcherSettings);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TMessageBatcherSettings);

////////////////////////////////////////////////////////////////////////////////

struct TDynamicRetryableRequestSpec
    : public TDynamicRetryableClientSpec
{
    TDuration LeaseCheckPeriod;

    REGISTER_YSON_STRUCT(TDynamicRetryableRequestSpec);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TDynamicRetryableRequestSpec);

////////////////////////////////////////////////////////////////////////////////

//! Limits of an async processor of a computation, see #IJobInitContext::InitAsyncProcessor().
struct TDynamicAsyncProcessorSpec
    : public NYTree::TYsonStruct
{
    //! Tasks running at once; reaching it pauses the swift timers.
    NYTree::TSize MaxRunningTasks;
    //! Byte size of the results that wait for an epoch; reaching it pauses the swift timers.
    NYTree::TSize MaxReadyByteSize;
    //! A task that runs longer fails with a timeout error. A change applies to the tasks that start after it.
    std::optional<TDuration> Timeout;

    REGISTER_YSON_STRUCT(TDynamicAsyncProcessorSpec);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TDynamicAsyncProcessorSpec);

////////////////////////////////////////////////////////////////////////////////

struct TDynamicComputationSpec
    : public TMessageBatcherSettings
{
    bool Draining{};

    TSourceReadDelayEstimatorSpecPtr SourceReadDelayEstimator;

    // TODO(mikari): revise parameters

    // Caps the input buffer delay while draining after all upstream streams have drained.
    std::optional<TDuration> DrainedBatchPeriod;

    // Would sleep for EmptyBatchBackoff if batch is empty.
    TDuration EmptyBatchBackoff;

    // Every real transaction checks lease,
    // and real transactions occur at least once every LeaseCheckPeriod (with applied jitter).
    TDuration LeaseCheckPeriod;

    TDynamicRetryableRequestSpecPtr RetryableRequest;

    TDynamicPartitionTracerSpecPtr Tracer;

    NYTree::IMapNodePtr Parameters;

    //! Dynamic counterpart of ``TComputationSpec::ProcessingFunctionParameters``: the
    //! reconfigurable parameters block of the hosted process function.
    NYTree::IMapNodePtr ProcessingFunctionParameters;

    THashMap<TStreamId, TDynamicSourceSpecPtr> SourceStreams;

    THashMap<TStreamId, TDynamicKeyVisitorStreamSpecPtr> KeyVisitorStreams;

    THashMap<TSinkId, TDynamicSinkSpecPtr> Sinks;

    //! Dynamic counterpart of ``TComputationSpec::ExternalStateManagers``/``ExternalStateJoiners``.
    //! Keys must match the static side; missing entries default to empty dynamic parameters.
    THashMap<TStateName, TDynamicExternalStateManagerSpecPtr> ExternalStateManagers;
    THashMap<TStateName, TDynamicExternalStateJoinerSpecPtr> ExternalStateJoiners;
    THashMap<TStateName, TDynamicStateJoinerSpecPtr> StateJoiners;

    //! Limits of the async processors by name; a processor without an entry has the default limits.
    //! An entry for an unregistered processor fails the job.
    THashMap<std::string, TDynamicAsyncProcessorSpecPtr> AsyncProcessors;

    TDynamicStateManagerSpecPtr StateManager;
    TDynamicInputStoreSpecPtr InputStore;
    TDynamicTimerStoreSpecPtr TimerStore;
    TDynamicOutputStoreSpecPtr OutputStore;

    // Limits for TimerStore.
    // In case of too much data in memory - some computations may fail, some may suspend processing new data.
    NYTree::TSize TimerStoreCountLimit;
    NYTree::TSize TimerStoreByteSizeLimit;

    //! Averaging window of the blocked-time shares reported in
    //! #TJobEntityLimitStatus::BlockedTimeShare.
    TDuration BlockedTimeWindow;

    //! Input messages older than this by SystemTimestamp are processed first; zero disables the boost.
    TDuration StaleInputBoostAge;

    //! Stop reporting a stream's limit after this much inactivity on that stream and connection. Zero disables the timeout.
    TDuration InputStreamLimitIdleTimeout;

    //! Optional throttlers for the input batch.
    //! Before each Process step the computation draws its batch row count
    //! and byte size from the respective throttler. Null means "no limit in
    //! this dimension". Ids must be listed in TDynamicPipelineSpec::Throttlers.
    std::optional<TThrottlerId> InputRowsThrottlerId;
    std::optional<TThrottlerId> InputBytesThrottlerId;

    //! Quota classes attached to the requests each automatic input throttler
    //! makes; each is validated against the classes its own throttler declares.
    //! The class covers every request the computation sends to that throttler,
    //! including ones made through a manually obtained handle for the same id.
    //! A throttler with no class configured is served from the reserved
    //! "default" class.
    std::optional<TQuotaClassId> InputRowsThrottlerClassId;
    std::optional<TQuotaClassId> InputBytesThrottlerClassId;

    //! YTQL predicate over message meta and payload; a message is skipped when it holds.
    std::optional<std::string> SkipIfExpression;

    THashMap<std::string, std::string> GetThrottlerQuotaClasses() const;

    REGISTER_YSON_STRUCT(TDynamicComputationSpec);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TDynamicComputationSpec);

////////////////////////////////////////////////////////////////////////////////

struct TDynamicPartitionTracerSpec
    : public NYTree::TYsonStruct
{
    int EpochsInTraceContext{};
    double TraceProbability{};
    THashMap<TPartitionId, double> TraceProbabilityPartitionOverride;

    TDuration WallTimeHalfDecayPeriod;

    REGISTER_YSON_STRUCT(TDynamicPartitionTracerSpec);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TDynamicPartitionTracerSpec);

////////////////////////////////////////////////////////////////////////////////

struct TDynamicResourceSpec
    : public NYTree::TYsonStruct
{
    NYTree::IMapNodePtr Parameters;
    THashMap<TFileProviderId, TDynamicFileProviderSpecPtr> FileProviders;
    //! Controller-side discovery period for every named file provider.
    TDuration FileProviderDiscoverPeriod;
    //! Worker-side retry period for preparing a delivered file-provider target.
    TDuration FileProviderUpdateRetryPeriod;
    //! Minimum interval between selecting new file snapshots for this resource.
    TDuration FileSnapshotMinCreationPeriod;
    //! Maximum number of file snapshots retained in controller state.
    i64 FileSnapshotCatalogMaxEntries{};
    //! Time after which an incomplete file snapshot rollout is reported.
    TDuration FileSnapshotRolloutWarningPeriod;

    REGISTER_YSON_STRUCT(TDynamicResourceSpec);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TDynamicResourceSpec);

////////////////////////////////////////////////////////////////////////////////

struct TDynamicThrottlerClassSpec
    : public NYTree::TYsonStruct
{
    double Weight = 1.0;

    REGISTER_YSON_STRUCT(TDynamicThrottlerClassSpec);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TDynamicThrottlerClassSpec);

////////////////////////////////////////////////////////////////////////////////

struct TAdaptiveThrottlerConfig
    : public NYTree::TYsonStruct
{
    TDuration AcceptableLag;
    double DoublingBoost{};
    TDuration HeartbeatPeriod;
    TDuration RateLeaseTimeout;
    TDuration LocalBucketPeriod;

    REGISTER_YSON_STRUCT(TAdaptiveThrottlerConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TAdaptiveThrottlerConfig);

////////////////////////////////////////////////////////////////////////////////

struct TDynamicThrottlerSpec
    : public NYTree::TYsonStruct
{
    EThrottlerMode Mode = EThrottlerMode::Prefetching;
    TAdaptiveThrottlerConfigPtr Adaptive;

    //! Quota emitted globally per second. Null means unlimited, unless
    //! |UseClassWeightsAsLimit| derives the rate from the class weights.
    std::optional<double> Limit;

    //! Reads the class weights as absolute rates: the global limit becomes the
    //! sum of the declared class weights, so a backlogged class is served at
    //! its weight in quota units per second. Mutually exclusive with |Limit|.
    bool UseClassWeightsAsLimit{};

    //! Server bucket refill window in Prefetching mode.
    TDuration Period;

    //! Target interval between quota requests in Prefetching mode.
    TDuration RequestPeriod;

    //! Retrying channel for tolerating transient RPC errors and controller failover.
    NRpc::TRetryingChannelConfigPtr RetryingChannel;

    //! RPC timeout for a Prefetching quota request or an Adaptive heartbeat.
    TDuration RpcTimeout;

    //! Maximum wait for a local Throttle call.
    TDuration ThrottleTimeout;

    THashMap<TQuotaClassId, TDynamicThrottlerClassSpecPtr> Classes;

    //! Maximum quota granted in one server scheduling step in Prefetching mode.
    std::optional<i64> MaxGrantAmount;

    //! Quota emitted globally per second once |UseClassWeightsAsLimit| is
    //! applied. Null means unlimited.
    std::optional<double> GetEffectiveLimit() const;

    //! Server-side token bucket config.
    NConcurrency::TThroughputThrottlerConfigPtr BuildThroughputConfig() const;

    //! Client-side prefetching config.
    NConcurrency::TPrefetchingThrottlerConfigPtr BuildPrefetchingConfig() const;

    THashMap<std::string, double> BuildClassWeights() const;

    bool ClientConfigEquals(const TDynamicThrottlerSpec& other) const;

    REGISTER_YSON_STRUCT(TDynamicThrottlerSpec);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TDynamicThrottlerSpec);

////////////////////////////////////////////////////////////////////////////////

DEFINE_ENUM(EJobBalancerType,
    (Greedy)
    (CpuAware)
    (ResourceQueue)
);

//! Where the CpuAware balancer takes a partition's CPU usage from.
DEFINE_ENUM(EBalancerMetricsSource,
    //! The running job's status only: the 10-minute rate, or the 30-second and immediate ones until it exists.
    (Job)
    //! The 10-minute rate of the running job, or the partition's persisted history until it exists.
    (Partition)
);

//! How the CpuAware balancer estimates the relative speed of workers.
DEFINE_ENUM(EWorkerCoefMode,
    //! From the current CPU usage of each worker's partitions against their computation averages.
    (Legacy)
    //! From partitions that moved between workers, see #NBalancer::TWorkerCoefEstimator.
    (Probing)
);

//! Worker resources the CpuAware balancer can balance by.
DEFINE_ENUM(EBalanceResource,
    (Cpu)
    (Memory)
);

DECLARE_REFCOUNTED_STRUCT(TEvenLoadThresholds)

//! Per-resource thresholds of the even-load gate. Unset fields fall back to per-resource
//! defaults in the balancer.
struct TEvenLoadThresholds
    : public NYTree::TYsonStruct
{
    //! Minimal max-min gap of the per-worker usage, in the resource's own units.
    std::optional<double> Spread;
    //! Minimal max/min ratio of the per-worker usage.
    std::optional<double> Ratio;

    REGISTER_YSON_STRUCT(TEvenLoadThresholds);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TEvenLoadThresholds);

struct TDynamicJobBalancerSpec
    : public NYTree::TYsonStruct
{
    EJobBalancerType BalancerType{};
    // Deprecated. Use BalancerType = "CpuAware" instead.
    std::optional<bool> UseCpuAwareBalancer;
    TDuration RebalanceDelayAfterPipelineSync;
    double RebalanceTargetDeviation{};
    double RebalanceHotModeCoef{};
    TDuration RebalanceActionMinTime;
    TDuration RebalanceActionMaxTime;
    TDuration RebalanceSyncPeriod;
    double RebalanceCountExceedAllowed{};
    //! Even-load gate thresholds per resource; only weighted resources are consulted.
    THashMap<EBalanceResource, TEvenLoadThresholdsPtr> RebalanceEvenLoadThresholds;
    //! Deprecated: the CPU entry of #RebalanceEvenLoadThresholds. Kept so that live dynamic specs
    //! setting these keys keep working; an explicit per-resource threshold takes precedence.
    std::optional<double> RebalanceMinCpuSpread;
    std::optional<double> RebalanceMinCpuRatio;
    //! Relative importance of each resource for the CpuAware balancer. Provided entries merge into
    //! the default {cpu: 1.0, memory: 0.0} per key; weights are normalized before use, so only
    //! ratios matter. Note that rebalance_target_deviation thresholds apply to the normalized
    //! weighted mix: weighting a second resource in proportionally shrinks the first one's
    //! contribution, making the balancer correspondingly more tolerant to its imbalance.
    //! The memory of a partition is its measured job memory plus the input buffer bytes its
    //! streams hold or want.
    THashMap<EBalanceResource, double> BalanceWeights;
    // TODO(thenewone): Temporary switch, remove after the metrics-history balancer rollout.
    EBalancerMetricsSource BalancerMetricsSource{};
    //! Never move a running job whose metrics are not mature yet (see #EBalancerMetricsSource):
    //! it is still paying for its previous move, and its weight is not known.
    // TODO(thenewone): Temporary switch, remove after the metrics-history balancer rollout.
    bool BalanceWarmupProtection{};
    //! The protection is lifted while at least this share of the group's workers run no job of
    //! the group: filling them matters more than the metrics of the jobs that would move.
    double BalanceWarmupIdleWorkerShare{};
    // TODO(thenewone): Temporary switch, remove after the metrics-history balancer rollout.
    EWorkerCoefMode WorkerCoefMode{};
    //! Parameters of the probing estimator, see #NBalancer::TWorkerCoefEstimatorConfig.
    TDuration WorkerCoefHalfLife;
    TDuration WorkerCoefRetention;
    double WorkerCoefPriorWeight{};
    double WorkerCoefMaxRatio{};
    // Test-only: when set to true, the even-load gate is bypassed and rebalancing always runs.
    std::optional<bool> DisableEvenLoadGate;
    bool AsyncBalancing{};
    bool GracefulMove{};
    TDuration ZeroQueueLatency;
    TDuration PlanningHorizon;
    //! The resource_queue balancer does not release a preload that is still loading for this long after the request.
    TDuration PreloadingTimeout;

    REGISTER_YSON_STRUCT(TDynamicJobBalancerSpec);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TDynamicJobBalancerSpec);

////////////////////////////////////////////////////////////////////////////////

struct TDynamicJobManagerGroupSpec
    : public TDynamicJobBalancerSpec
{
    ui64 MinimumWorkerCount{};
    TDuration LostJobTimeout;
    TDuration FaultyAddressWindow;
    ui64 FaultyAddressAttempts{};

    REGISTER_YSON_STRUCT(TDynamicJobManagerGroupSpec);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TDynamicJobManagerGroupSpec);

////////////////////////////////////////////////////////////////////////////////

struct TThroughputSpec
    : public NYTree::TYsonStruct
{
    TDuration WarmupPeriod;
    double MinimumLoadShare{};
    double MinimumBusyTimeShare{};
    double MinimumComparablePartitionShare{};
    double MinimumExplorationLoadShare{};
    double MaximumOutputWaitingShare{};

    TDuration CatchUpPeriod;
    double NormalBacklogBatchCount{};
    double ReadRateLimitThreshold{};
    double MinimumGrowthFactor{};
    double MaximumSteadyGrowthFactor{};
    double MaximumCatchUpGrowthFactor{};
    double CapacityChangeTolerance{};
    double MinimumScalingEffectiveness{};

    TDuration MaxRetryWarmupPeriod;
    int RetryWarmupFactor{};
    i64 ResetGeneration{};

    double ScaleDownCapacityReserve{};
    double ScaleDownTolerance{};
    int MaximumScaleDownFactor{};
    TDuration ScaleDownInterval;
    TDuration PeakDemandWindow;

    REGISTER_YSON_STRUCT(TThroughputSpec);
    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TThroughputSpec);

////////////////////////////////////////////////////////////////////////////////

struct TDynamicPartitioningCoordinatorSpec
    : public NYTree::TYsonStruct
{
    bool EnableThroughputAutoscaler{};
    TThroughputSpecPtr Throughput;

    REGISTER_YSON_STRUCT(TDynamicPartitioningCoordinatorSpec);
    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TDynamicPartitioningCoordinatorSpec);

////////////////////////////////////////////////////////////////////////////////

struct TDynamicJobManagerSpec
    : public TDynamicJobManagerGroupSpec
{
    // Per-worker-group overrides of the settings above. The value type deliberately excludes
    // WorkerGroupOverride itself, so the spec is not self-referential (nested overrides make no
    // sense and would make the YSON schema infinitely recursive).
    THashMap<TWorkerGroupId, TDynamicJobManagerGroupSpecPtr> WorkerGroupOverride;
    //! Most partition histories kept in the balancer state; the lightest one goes when it is full.
    i64 PartitionHistoryLimit{};
    //! A merged element of a timer watermark history spans at most 1/K of its age.
    int WatermarkHistoryThinningFactor{};

    TDynamicPartitioningCoordinatorSpecPtr Partitioning;

    REGISTER_YSON_STRUCT(TDynamicJobManagerSpec);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TDynamicJobManagerSpec);

////////////////////////////////////////////////////////////////////////////////

struct TDynamicBufferStateManagerSpec
    : public NYTree::TYsonStruct
{
    struct TOneSideBufferSpec
        : public virtual NYTree::TYsonStruct
    {
        NYTree::TSize FairSharePool;
        //! FairSharePool replacement for workers of the listed groups (for
        //! installations whose worker flavours differ in memory). A worker in
        //! several listed groups takes the max: the pool reflects the memory the
        //! worker actually has, so the largest claim wins.
        THashMap<TWorkerGroupId, NYTree::TSize> WorkerGroupFairSharePoolOverrides;
        //! Minimal limit of every non-override stream. In V2 it is granted on top
        //! of FairSharePool.
        NYTree::TSize JobGuarantee;
        //! Per-stream cap of the sizing; the effective cap is max(JobLimit,
        //! JobGuarantee), and explicit JobOverrides may exceed both.
        NYTree::TSize JobLimit;
        //! Upper cap on buffered time. V2 may use a shorter automatic per-stream
        //! duration; legacy outputs may probe up to an equal share of half
        //! FairSharePool. JobLimit and the worker pool still apply.
        TDuration MaxDuration;
        std::optional<TDuration> MinDuration;
        double DurationMultiplier{};
        THashMap<TComputationId, THashMap<TStreamId, NYTree::TSize>> JobOverrides;

        REGISTER_YSON_STRUCT(TOneSideBufferSpec);

        static void Register(TRegistrar registrar);
    };

    using TOneSideBufferSpecPtr = TIntrusivePtr<TOneSideBufferSpec>;

    TDuration ManagePeriod;
    TDuration DemandWindow;

    //! Sample window of the per-job epoch-cycle median.
    int EpochCycleWindowSamples{};
    //! Bucket count of the windowed-max drain-rate estimator; changing it
    //! restarts the estimate.
    int MaxRateEstimatorBuckets{};
    //! How often a job polls its converged warmup for persisting.
    TDuration WarmupRefreshPeriod;

    TOneSideBufferSpecPtr InputBuffer;
    TOneSideBufferSpecPtr OutputBuffer;

    //! V2 strategy: target floor = v2_gain_epochs × demand × epoch cycle (the
    //! bandwidth-delay product, BDP), issued gradually (used + headroom, growth
    //! gated on utilization). The demand × buffer-sizing window cap (max_duration,
    //! or the automatic window when enabled) is raised by announced input backlog
    //! or, for a producing output without automatic window selection, by its equal
    //! share of half the worker pool; demand-backed limits are allocated before
    //! speculative probes. Every non-override stream is issued at least
    //! job_guarantee on top of the pool, so per side
    //! Σissued ≤ pool + N_streams × job_guarantee.
    bool EnableV2{};
    //! Target buffered time as a count of epochs (the BDP floor is this many
    //! epochs of demand): headroom for speed and latency spikes.
    double V2GainEpochs{};
    //! Include the announced-backlog offered rate in the demand estimate. Can be
    //! disabled if a producer's announced backlog over-reports the sustainable rate.
    bool V2UseOfferedRate{};
    //! Upper bound on fast buffer discovery. For streams without an override,
    //! #JobGuarantee sets the minimum limit.
    NYTree::TSize V2Floor;
    //! Headroom multiplies by this factor per manage tick while utilization is high.
    double V2HeadroomGrowthFactor{};
    //! Utilization above this grows headroom; below half of it, headroom decays.
    double V2HighUtilizationThreshold{};
    //! Do not publish a new limit if it differs from the current one by less
    //! than this fraction (anti-oscillation); shrinks always publish. Growth also
    //! publishes regardless of it for an explicit override, for a limit below
    //! JobGuarantee and for a backlogged limit below V2Floor.
    double V2PublishThreshold{};
    //! Collect per-stream sizing details and expose them in the worker orchid.
    bool EnableOrchidDiagnostics{};

    REGISTER_YSON_STRUCT(TDynamicBufferStateManagerSpec);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TDynamicBufferStateManagerSpec);

////////////////////////////////////////////////////////////////////////////////

struct TDynamicMessageDistributorSpec
    : public NYTree::TYsonStruct
{
    NYTree::TSize SendQueueMaxRowsPerBatch;
    NYTree::TSize SendQueueMaxBytesPerBatch;
    TDuration SendQueueBatchDuration;

    TDuration PushMessagesTimeout;
    int OfferRecalculationPeriodMultiplier{};
    int OfferGCTimeoutMultiplier{};

    NCompression::ECodec CompressionCodec{};

    int ThreadCount{};

    TDuration HungTaskThreshold;

    i64 MaxProcessedBatchSize{};

    REGISTER_YSON_STRUCT(TDynamicMessageDistributorSpec);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TDynamicMessageDistributorSpec);

////////////////////////////////////////////////////////////////////////////////

struct TDynamicJobTrackerSpec
    : public NYTree::TYsonStruct
{
    static constexpr int DefaultJobThreads = 30;

    int JobControlThreads{};
    std::optional<int> JobThreads;

    TDynamicBufferStateManagerSpecPtr BufferStateManager;

    TLoadThroughputThrottlerSpecPtr LoadThroughputThrottler;

    TDynamicStateCacheSpecPtr StateCache;

    //! Report the job's rate counters as steady only once its first iteration with input has
    //! completed (or once a minute has passed without input), so that the balancer reads the windowed
    //! metrics after the initialization of the job has decayed out of them.
    // TODO(thenewone): Temporary switch, remove after the metrics-history balancer rollout.
    bool MarkPerformanceMetricsSteadyAfterFirstIteration{};

    REGISTER_YSON_STRUCT(TDynamicJobTrackerSpec);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TDynamicJobTrackerSpec);

////////////////////////////////////////////////////////////////////////////////

struct TDynamicControllerConnectorSpec
    : public NYTree::TYsonStruct
{
    //! After ControllerWaitTimeout without alive connection to Controller,
    //! Worker should stop still alive jobs.
    TDuration ControllerWaitTimeout;
    TDuration ControllerDiscoverPeriod;
    TDuration ControllerHeartbeatPeriod;
    TDuration WorkerStatisticsReportPeriod;
    TDuration ControllerHeartbeatRpcTimeout;
    TDuration ControllerHeartbeatFailureBackoff;

    TDuration ControllerHandshakeRpcTimeout;
    TDuration ControllerHandshakeFailureBackoff;

    TDuration OrchidUpdatePeriod;

    REGISTER_YSON_STRUCT(TDynamicControllerConnectorSpec);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TDynamicControllerConnectorSpec);

////////////////////////////////////////////////////////////////////////////////

struct TStateCacheConfig
    : public virtual NYTree::TYsonStruct
{
    int UncompressedCacheShardCount{};
    int CompressedCacheShardCount{};

    REGISTER_YSON_STRUCT(TStateCacheConfig);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TStateCacheConfig);

////////////////////////////////////////////////////////////////////////////////

struct TDynamicStateCacheSpec
    : public virtual NYTree::TYsonStruct
{
    NYTree::TSize CompressedCacheWeight;
    NYTree::TSize UncompressedCacheWeight;

    REGISTER_YSON_STRUCT(TDynamicStateCacheSpec);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TDynamicStateCacheSpec);

////////////////////////////////////////////////////////////////////////////////

struct TDynamicFailureHandlerSpec
    : public NYTree::TYsonStruct
{
    TDuration RepairedMessagesPollPeriod;
    i64 RepairedMessagesMaxRowsPerRead;

    REGISTER_YSON_STRUCT(TDynamicFailureHandlerSpec);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TDynamicFailureHandlerSpec);

////////////////////////////////////////////////////////////////////////////////

struct TDynamicPipelineSpec
    : public NYTree::TYsonStruct
{
    EPipelineState TargetState{};

    THashMap<TComputationId, TDynamicComputationSpecPtr> Computations;
    THashMap<TResourceId, TDynamicResourceSpecPtr> Resources;
    THashMap<TThrottlerId, TDynamicThrottlerSpecPtr> Throttlers;

    TDynamicFailureHandlerSpecPtr FailureHandler;

    TDynamicJobManagerSpecPtr JobManager;
    TDynamicMessageDistributorSpecPtr MessageDistributor;
    TDynamicJobTrackerSpecPtr JobTracker;
    TDynamicControllerConnectorSpecPtr ControllerConnector;

    TSingletonsDynamicConfigPtr Singletons;

    //! Experimental: enable the describe-pipeline mermaid diagnostic graph.
    bool EnableMermaidGraphDescribe = false;

    bool EnableUnitedStreamMetrics = true;

    //! Codec for the compressed flow view served by the get-flow-view-v2 command.
    NCompression::ECodec FlowViewCacheCodec{};

    REGISTER_YSON_STRUCT(TDynamicPipelineSpec);

    static void Register(TRegistrar registrar);
};

DEFINE_REFCOUNTED_TYPE(TDynamicPipelineSpec);

////////////////////////////////////////////////////////////////////////////////

struct TVersionedDynamicPipelineSpec
    : public TVersionedValue<TDynamicPipelineSpecPtr>
{
    std::vector<TDynamicSpecPatchPtr> Patches;

    const TDynamicPipelineSpecPtr& GetBaseSpec() const;
    const TDynamicPipelineSpecPtr& GetValue() const;
    bool TrySetValue(TDynamicPipelineSpecPtr spec, const IVersionProviderPtr& versionProvider);
    void SetEffectiveSpec(TDynamicPipelineSpecPtr spec);

    REGISTER_YSON_STRUCT(TVersionedDynamicPipelineSpec);

    static void Register(TRegistrar registrar);

private:
    mutable std::mutex EffectiveSpecMutex_;
    mutable TDynamicPipelineSpecPtr EffectiveSpec_;
};

////////////////////////////////////////////////////////////////////////////////

DEFINE_REFCOUNTED_TYPE(TVersionedPipelineSpec);
DEFINE_REFCOUNTED_TYPE(TVersionedExtendedPipelineSpec);
DEFINE_REFCOUNTED_TYPE(TVersionedDynamicPipelineSpec);

////////////////////////////////////////////////////////////////////////////////

THashMap<TStreamId, std::vector<TStreamId>> BuildStreamGraph(const TPipelineSpecPtr& spec, bool addReadDelayEdges = false);
void ValidateIsDirectedAcyclicGraph(const THashMap<TStreamId, std::vector<TStreamId>>& streamGraph);
void ValidatePipelineSpec(const TPipelineSpecPtr& spec, const TSpecValidationContext& context);
void ValidateDynamicPipelineSpec(const TDynamicPipelineSpecPtr& spec);

//! Resources required on the controller, including their transitive dependencies.
THashSet<TResourceId> GetControllerResourceIds(const TPipelineSpecPtr& spec);

//! Throws unless |id| is a valid ID of a user-defined entity of kind |entityKind|, such as a stream or a timer.
void ValidateUserDefinedEntityId(TStringBuf entityKind, TStringBuf id);

//! Shared quota-class invariants, used by both the pipeline spec and the
//! distributed-throttler bucket config so the two cannot drift.
void ValidateQuotaClassName(TStringBuf className);
void ValidateQuotaClassWeight(double weight);

//! Returns the deduplicated, stably sorted list of YT-path ownership claims declared by every
//! entity in the pipeline. Same collection that ValidatePipelineSpec uses for conflict detection.
std::vector<TYTPathClaim> CollectPipelineYTPaths(const TPipelineSpecPtr& spec);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow
