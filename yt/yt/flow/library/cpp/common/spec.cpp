#include "spec.h"
#include "buffer_warmup.h"
#include "process_function_graph.h"
#include "registry.h"
#include "schema.h"
#include "state.h"
#include "state_cache.h"
#include "timestamp_filter.h"
#include "timestamp_statistics.h"
#include "trigger_condition.h"
#include "yt_path_option.h"

#include <yt/yt/flow/library/cpp/misc/load_throughput_throttler.h>
#include <yt/yt/flow/library/cpp/misc/retryable_client_spec.h>
#include <yt/yt/flow/library/cpp/source_read_delay/estimator.h>

#include <yt/yt/client/table_client/logical_type.h>
#include <yt/yt/client/table_client/schema.h>

#include <yt/yt/core/concurrency/config.h>
#include <yt/yt/core/misc/configurable_singleton_def.h>
#include <yt/yt/core/misc/topological_ordering.h>
#include <yt/yt/core/rpc/config.h>
#include <yt/yt/core/yson/consumer.h>

#include <yt/yt/core/ytree/ephemeral_node_factory.h>

#include <library/cpp/iterator/concatenate.h>

#include <util/generic/bitops.h>

#include <algorithm>
#include <cmath>
#include <limits>

namespace NYT::NFlow {

using namespace NYTree;
using namespace NTableClient;

////////////////////////////////////////////////////////////////////////////////

void TVersionedDynamicPipelineSpec::Register(TRegistrar registrar)
{
    registrar.Parameter("patches", &TThis::Patches)
        .Default();
}

const TDynamicPipelineSpecPtr& TVersionedDynamicPipelineSpec::GetBaseSpec() const
{
    return Value_;
}

bool TVersionedDynamicPipelineSpec::TrySetValue(TDynamicPipelineSpecPtr spec, const IVersionProviderPtr& versionProvider)
{
    std::lock_guard guard(EffectiveSpecMutex_);
    if (AreNodesEqual(ConvertToNode(Value_), ConvertToNode(spec))) {
        return false;
    }
    Bump(versionProvider);
    Value_ = std::move(spec);
    EffectiveSpec_ = nullptr;
    return true;
}

void TVersionedDynamicPipelineSpec::SetEffectiveSpec(TDynamicPipelineSpecPtr spec)
{
    std::lock_guard guard(EffectiveSpecMutex_);
    EffectiveSpec_ = std::move(spec);
}

////////////////////////////////////////////////////////////////////////////////

void ValidateUserDefinedEntityId(TStringBuf entityKind, TStringBuf id)
{
    static constexpr TStringBuf AllowedCharacters =
        "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz_-";

    THROW_ERROR_EXCEPTION_IF(
        id.empty() || id.find_first_not_of(AllowedCharacters) != TStringBuf::npos,
        "Invalid %v ID %Qv: expected a non-empty ID matching %v",
        entityKind,
        id,
        "[0-9A-Za-z_-]+");
}

namespace {

constexpr TStringBuf SimpleExternalStateManagerClassName =
    "NYT::NFlow::TSimpleExternalStateManager";

template <class TMap>
void ValidateDeclarationIds(TStringBuf entityKind, const TMap& declarations)
{
    for (const auto& [id, _] : declarations) {
        ValidateUserDefinedEntityId(entityKind, id.Underlying());
    }
}

void ValidatePipelineDeclarationIds(const TPipelineSpec* spec)
{
    ValidateDeclarationIds("computation", spec->Computations);
    ValidateDeclarationIds("stream", spec->Streams);
    ValidateDeclarationIds("resource", spec->Resources);

    for (const auto& [_, computationSpec] : spec->Computations) {
        ValidateDeclarationIds("timer stream", computationSpec->TimerStreams);
        ValidateDeclarationIds("key visitor stream", computationSpec->KeyVisitorStreams);
        ValidateDeclarationIds("source stream", computationSpec->SourceStreams);
        ValidateDeclarationIds("sink", computationSpec->Sinks);
    }

    for (const auto& [_, resourceSpec] : spec->Resources) {
        ValidateDeclarationIds("file provider", resourceSpec->FileProviders);
    }
}

TDynamicThrottlerSpecPtr CreateDefaultFailedMessagesThrottlerSpec()
{
    auto throttler = New<TDynamicThrottlerSpec>();
    throttler->Limit = 100.0 / 60.0;
    return throttler;
}

void ValidateThrottlerIds(const TDynamicPipelineSpec* spec)
{
    ValidateDeclarationIds("throttler", spec->Throttlers);
}

void ValidateDynamicPipelineDeclarationIds(const TDynamicPipelineSpec* spec)
{
    ValidateThrottlerIds(spec);
    for (const auto& [_, throttlerSpec] : spec->Throttlers) {
        ValidateDeclarationIds("quota class", throttlerSpec->Classes);
    }
}

} // namespace

////////////////////////////////////////////////////////////////////////////////

TStreamId MakeGlobalStreamId(const TComputationId& computationId, const TStreamId& localStreamId, const TComputationSpecPtr& spec)
{
    if (spec->InputStreamIds.contains(localStreamId) || spec->OutputStreamIds.contains(localStreamId)) {
        return localStreamId;
    }

    return TStreamId(Format("%v/%v", computationId, localStreamId));
}

////////////////////////////////////////////////////////////////////////////////

void TStreamSpec::Register(TRegistrar registrar)
{
    registrar.Parameter("class_name", &TThis::ClassName)
        .Default();

    registrar.Parameter("schema", &TThis::Schema);

    registrar.Parameter("migration_function", &TThis::MigrationFunction)
        .Default("NYT::NFlow::DefaultMigrationFunction");
}

bool operator==(const TStreamSpec& lhs, const TStreamSpec& rhs)
{
    return lhs.ClassName == rhs.ClassName &&
        (lhs.Schema && rhs.Schema ? *lhs.Schema == *rhs.Schema : lhs.Schema == rhs.Schema) &&
        lhs.MigrationFunction == rhs.MigrationFunction;
}

////////////////////////////////////////////////////////////////////////////////

void TEventTimestampAssignerSpec::Register(TRegistrar registrar)
{
    registrar.Parameter("column", &TThis::Column)
        .Default();
    registrar.Parameter("format", &TThis::Format)
        .Default(ETimestampFormat::Seconds);
    registrar.Parameter("limit_by_system_timestamp", &TThis::LimitBySystemTimestamp)
        .Default(false);
}

////////////////////////////////////////////////////////////////////////////////

void TIdlePartitionsSpec::Register(TRegistrar registrar)
{
    registrar.Parameter("duration", &TThis::Duration)
        .Default(TDuration::Minutes(1));
    registrar.Parameter("max_ratio", &TThis::MaxRatio)
        .Default(0.4);
}

////////////////////////////////////////////////////////////////////////////////

void TUnavailablePartitionGroupsSpec::Register(TRegistrar registrar)
{
    registrar.Parameter("max_unavailable_groups", &TThis::MaxUnavailableGroups)
        .Default(1);
    registrar.Parameter("min_available_groups", &TThis::MinAvailableGroups)
        .Default(1);
}

////////////////////////////////////////////////////////////////////////////////

void TLateDataPartitionsSpec::Register(TRegistrar registrar)
{
    registrar.Parameter("value", &TThis::Value)
        .Default(PreciseWatermarkPercentile)
        .InRange(IgnoreInflightWatermarkPercentile, PreciseWatermarkPercentile);
    registrar.Parameter("delay", &TThis::Delay)
        .Default(TDuration::Minutes(1));
}

////////////////////////////////////////////////////////////////////////////////

void TWatermarkGeneratorSpec::Register(TRegistrar registrar)
{
    registrar.Parameter("use_source_watermark", &TThis::UseSourceWatermark)
        .Default(false);
    registrar.Parameter("out_of_orderness_bound", &TThis::OutOfOrdernessBound)
        .Default(TDuration::Zero());
    registrar.Parameter("idle_partitions", &TThis::IdlePartitions)
        .Default();
    registrar.Parameter("unavailable_partition_groups", &TThis::UnavailablePartitionGroups)
        .DefaultNew();
    registrar.Parameter("late_data_partitions", &TThis::LateDataPartitions)
        .Default();
}

////////////////////////////////////////////////////////////////////////////////

void TWatermarkAlignmentSpec::Register(TRegistrar registrar)
{
    registrar.Parameter("group_name", &TThis::GroupName)
        .Default(TWatermarkAlignmentGroup("default-alignment-group"));
    registrar.Parameter("drift_bound", &TThis::DriftBound)
        .Default(TDuration::Minutes(20));
    registrar.Parameter("read_delays", &TThis::ReadDelays)
        .Default();
}

////////////////////////////////////////////////////////////////////////////////

void TWatermarkPercentileSpec::Register(TRegistrar registrar)
{
    registrar.Parameter("value", &TThis::Value)
        .Default(PreciseWatermarkPercentile)
        .InRange(IgnoreInflightWatermarkPercentile, PreciseWatermarkPercentile);
    registrar.Parameter("delay", &TThis::Delay)
        .Default(TDuration::Minutes(1));
}

////////////////////////////////////////////////////////////////////////////////

void TWatermarkStrategySpec::Register(TRegistrar registrar)
{
    registrar.Parameter("event_timestamp_assigner", &TThis::EventTimestampAssigner)
        .DefaultNew();
    registrar.Parameter("watermark_generator", &TThis::WatermarkGenerator)
        .Default();
    registrar.Parameter("watermark_alignment", &TThis::WatermarkAlignment)
        .Default();
    registrar.Parameter("watermark_percentile", &TThis::WatermarkPercentile)
        .DefaultNew();
}

////////////////////////////////////////////////////////////////////////////////

void TSourceSpec::Register(TRegistrar registrar)
{
    registrar.Parameter("source_class_name", &TThis::SourceClassName)
        .Default();
    registrar.Parameter("parameters", &TThis::Parameters)
        .DefaultCtor([] {
            return GetEphemeralNodeFactory()->CreateMap();
        })
        .ResetOnLoad();
}

////////////////////////////////////////////////////////////////////////////////

void TSinkSpec::Register(TRegistrar registrar)
{
    registrar.Parameter("sink_class_name", &TThis::SinkClassName)
        .Default();
    registrar.Parameter("input_stream_ids", &TThis::InputStreamIds)
        .Default();
    registrar.Parameter("parameters", &TThis::Parameters)
        .DefaultCtor([] {
            return GetEphemeralNodeFactory()->CreateMap();
        })
        .ResetOnLoad();
}

////////////////////////////////////////////////////////////////////////////////

void TTimerCondition::Register(TRegistrar registrar)
{
    registrar.Parameter("time_type", &TThis::TimeType)
        .Default(ETimeType::EventTime);
    registrar.Parameter("delay", &TThis::Delay)
        .Default(TDuration::Zero());
    registrar.Parameter("streams", &TThis::Streams)
        .Default();
    registrar.Parameter("streams_with_delays", &TThis::StreamsWithDelays)
        .Default();
}

////////////////////////////////////////////////////////////////////////////////

void TTimerSpec::Register(TRegistrar registrar)
{
    registrar.Parameter("deduplicate_equal_timestamps", &TThis::DeduplicateEqualTimestamps)
        .Default(true);
    registrar.Parameter("swift", &TThis::Swift)
        .Default(false);
}

////////////////////////////////////////////////////////////////////////////////

void TKeyVisitorStreamSpec::Register(TRegistrar registrar)
{
    registrar.Parameter("time_filter", &TThis::TimeFilter)
        .Default();
    registrar.Parameter("names", &TThis::Names)
        .Default();
    registrar.Parameter("external_names", &TThis::ExternalNames)
        .Default();
    registrar.Parameter("weak_external_names", &TThis::WeakExternalNames)
        .Default();
    registrar.Parameter("upstream_streams", &TThis::UpstreamStreams)
        .Default();
    registrar.Parameter("bucket_count", &TThis::BucketCount)
        .GreaterThanOrEqual(1)
        .Default(16);
}

////////////////////////////////////////////////////////////////////////////////

void TDynamicKeyVisitorStreamSpec::Register(TRegistrar registrar)
{
    registrar.Parameter("period", &TThis::Period)
        .GreaterThan(TDuration::Zero())
        .Default(TDuration::Days(1));
    registrar.Parameter("buffer_row_limit", &TThis::BufferRowLimit)
        .GreaterThan(NYTree::TSize(0))
        .Default(NYTree::TSize(5'000));
    registrar.Parameter("max_scan_rows_per_iteration", &TThis::MaxScanRowsPerIteration)
        .GreaterThan(NYTree::TSize(0))
        .Default(NYTree::TSize(10'000));
    registrar.Parameter("background_fill_period", &TThis::BackgroundFillPeriod)
        .GreaterThan(TDuration::Zero())
        .Default(TDuration::MilliSeconds(500));
    registrar.Parameter("catchup_lag_threshold", &TThis::CatchupLagThreshold)
        .GreaterThanOrEqual(TDuration::Zero())
        .Default(TDuration::Minutes(1));
    registrar.Parameter("catchup_speedup_multiplier", &TThis::CatchupSpeedupMultiplier)
        .GreaterThan(1.0)
        .Default(1.5);
    registrar.Parameter("finite", &TThis::Finite)
        .Default(true);
    registrar.Parameter("full_final_pass", &TThis::FullFinalPass)
        .Default(true);
}

////////////////////////////////////////////////////////////////////////////////

void THeavyHittersSpec::Register(TRegistrar registrar)
{
    registrar.Parameter("window", &TThis::Window)
        .Default(TDuration::Minutes(5));
    registrar.Parameter("threshold", &TThis::Threshold)
        .GreaterThan(NYTree::TSize(0))
        .LessThan(1)
        .Default(0.01);
    registrar.Parameter("limit", &TThis::Limit)
        .GreaterThanOrEqual(0)
        .Default(5);
}

////////////////////////////////////////////////////////////////////////////////

void TPivotFinderSpec::Register(TRegistrar registrar)
{
    registrar.Parameter("part_count", &TThis::PartCount)
        .GreaterThanOrEqual(0)
        .Default(16);
    registrar.Parameter("window_size", &TThis::WindowSize)
        .GreaterThan(0)
        .Default(16 * 1024);
}

////////////////////////////////////////////////////////////////////////////////

void TInputOrderingSpec::Register(TRegistrar registrar)
{
    registrar.Parameter("time_type", &TThis::TimeType)
        .Default(ETimeType::EventTime);
    registrar.Parameter("stream_delays", &TThis::StreamDelays)
        .Default();
    registrar.Parameter("stream_priorities", &TThis::StreamPriorities)
        .Default();
}

////////////////////////////////////////////////////////////////////////////////

void TExternalStateTimestampSpec::Register(TRegistrar registrar)
{
    registrar.Parameter("column", &TThis::Column)
        .CheckThat([] (const std::string& column) {
            THROW_ERROR_EXCEPTION_IF(column.empty(), "State timestamp column must not be empty");
        });
    registrar.Parameter("format", &TThis::Format)
        .Default(ETimestampFormat::Seconds)
        .CheckThat([] (ETimestampFormat format) {
            GetTimestampUnitsPerSecond(format);
        });
}

////////////////////////////////////////////////////////////////////////////////

void TExternalStateManagerSpec::Register(TRegistrar registrar)
{
    registrar.Parameter("timestamp", &TThis::Timestamp)
        .Default();
    registrar.Parameter("external_state_manager_class_name", &TThis::ExternalStateManagerClassName)
        .Alias("class_name")
        .Default(std::string(SimpleExternalStateManagerClassName));
    registrar.Parameter("auto_preload", &TThis::AutoPreload)
        .Default(true);
    registrar.Parameter("parameters", &TThis::Parameters)
        .Default();
}

////////////////////////////////////////////////////////////////////////////////

void TDynamicExternalStateManagerSpec::Register(TRegistrar registrar)
{
    registrar.Parameter("parameters", &TThis::Parameters)
        .Default();
}

////////////////////////////////////////////////////////////////////////////////

void TExternalStateJoinerSpec::Register(TRegistrar registrar)
{
    registrar.Parameter("timestamp", &TThis::Timestamp)
        .Default();
    registrar.Parameter("external_state_joiner_class_name", &TThis::ExternalStateJoinerClassName)
        .Alias("class_name")
        .Default("NYT::NFlow::TSimpleExternalStateJoiner");
    registrar.Parameter("client_provider_resource_id", &TThis::ClientProviderResourceId)
        .Default();
    registrar.Parameter("client_factory_resource_id", &TThis::ClientFactoryResourceId)
        .Default();
    registrar.Parameter("join_on", &TThis::JoinOn)
        .DefaultNew();
    registrar.Parameter("auto_preload", &TThis::AutoPreload)
        .Default(true);
    registrar.Parameter("parameters", &TThis::Parameters)
        .Default();
}

////////////////////////////////////////////////////////////////////////////////

void TStateJoinSpec::Register(TRegistrar registrar)
{
    registrar.Parameter("key_schema_override", &TThis::KeySchemaOverride)
        .Default();
    registrar.Parameter("key_provider_streams", &TThis::KeyProviderStreams)
        .Default();
}

////////////////////////////////////////////////////////////////////////////////

void TDynamicExternalStateJoinerSpec::Register(TRegistrar registrar)
{
    registrar.Parameter("parameters", &TThis::Parameters)
        .Default();
}

////////////////////////////////////////////////////////////////////////////////

void TStateJoinerSpec::Register(TRegistrar registrar)
{
    registrar.Parameter("computation_id", &TThis::ComputationId);
    registrar.Parameter("state_name", &TThis::StateName);
    registrar.Parameter("join_on", &TThis::JoinOn)
        .DefaultNew();
    registrar.Parameter("auto_preload", &TThis::AutoPreload)
        .Default(true);
}

////////////////////////////////////////////////////////////////////////////////

void TDynamicStateJoinerSpec::Register(TRegistrar registrar)
{
    registrar.Parameter("cache", &TThis::Cache)
        .DefaultNew();
}

////////////////////////////////////////////////////////////////////////////////

void TKeyCountPartitioningSpec::Register(TRegistrar registrar)
{
    registrar.Parameter("enable", &TThis::Enable)
        .Default(false);
    registrar.Parameter("max_keys_per_partition", &TThis::MaxKeysPerPartition)
        .Default(1)
        .GreaterThan(0);
}

////////////////////////////////////////////////////////////////////////////////

bool TComputationSpec::NeedsPivots(const TPartitioningSpecPtr& partitioning) const
{
    return UsesRangePartitioning() &&
        ExperimentalEnableNonUintKey.value_or(ExperimentalEnableNonUintKeyDefault) &&
        (!partitioning || !partitioning->KeyCountPartitioning->Enable);
}

std::optional<TPivotFinderSpec> TComputationSpec::ResolvePivotFinder(const TPartitioningSpecPtr& partitioning) const
{
    if (PivotFinder) {
        return PivotFinder->PartCount >= 2 ? PivotFinder : std::nullopt;
    }

    if (!InputStreamIds.empty() && NeedsPivots(partitioning)) {
        return TPivotFinderSpec{};
    }

    return std::nullopt;
}

bool TComputationSpec::UsesRangePartitioning() const
{
    return SourceStreams.empty() && (!InputStreamIds.empty() || !KeyVisitorStreams.empty());
}

void TComputationSpec::ValidateRangePartitioning() const
{
    if (!UsesRangePartitioning()) {
        return;
    }

    if (GroupBySchema->GetColumnCount() < 1) {
        THROW_ERROR_EXCEPTION("Range-partitioned computation should have non-empty group-by schema");
    }
    const auto& firstColumn = GroupBySchema->Columns()[0];
    if (!ExperimentalEnableNonUintKey.value_or(ExperimentalEnableNonUintKeyDefault)) {
        const auto requiredType = SimpleLogicalType(ESimpleLogicalValueType::Uint64);
        if (*firstColumn.LogicalType() != *requiredType) {
            THROW_ERROR_EXCEPTION("First column in GroupBySchema is expected to have type %Qv but it has %Qv",
                *requiredType,
                *firstColumn.LogicalType());
        }
    }
    if (const auto& expression = firstColumn.Expression()) {
        static const THashSet<std::string> forbiddenTokens = {
            "bigb_hash",
            "%",
        };
        for (const auto& token : forbiddenTokens) {
            if (expression->find(token) != std::string::npos) {
                THROW_ERROR_EXCEPTION("%Qv is not allowed for usage in expression of the first column", token);
            }
        }
    }
}

void TComputationSpec::Register(TRegistrar registrar)
{
    registrar.Parameter("computation_class_name", &TThis::ComputationClassName);

    registrar.Parameter("process_function_graph", &TThis::ProcessFunctionGraph)
        .Default();

    registrar.Parameter("processing_function", &TThis::ProcessingFunction)
        .Default();
    registrar.Parameter("processing_function_parameters", &TThis::ProcessingFunctionParameters)
        .Default();

    registrar.Parameter("group_by_schema", &TThis::GroupBySchema)
        // Because default constructor of TTableSchema has different behaviour.
        .DefaultCtor([] {
            return New<NTableClient::TTableSchema>(std::vector<TColumnSchema>{});
        })
        .ResetOnLoad();

    registrar.Parameter("experimental_enable_non_uint_key", &TThis::ExperimentalEnableNonUintKey)
        .Default();

    registrar.Parameter("input_stream_ids", &TThis::InputStreamIds)
        .Default();
    registrar.Parameter("output_stream_ids", &TThis::OutputStreamIds)
        .Default();
    registrar.Parameter("max_local_message_byte_size", &TThis::MaxLocalMessageByteSize)
        .Optional()
        .InRange(NTableClient::MaxStringValueLength, NTableClient::MaxRowWeightLimit);

    registrar.Parameter("streams_dependency", &TThis::StreamsDependency)
        .Default();

    registrar.Parameter("watermark_strategy", &TThis::WatermarkStrategy)
        .DefaultNew();

    registrar.Parameter("required_resource_ids", &TThis::RequiredResourceIds)
        .Default();

    registrar.Parameter("parameters", &TThis::Parameters)
        .DefaultCtor([] {
            return GetEphemeralNodeFactory()->CreateMap();
        })
        .ResetOnLoad();

    registrar.Parameter("timer_streams", &TThis::TimerStreams)
        .Default();

    registrar.Parameter("key_visitor_streams", &TThis::KeyVisitorStreams)
        .Default();

    registrar.Parameter("source_streams", &TThis::SourceStreams)
        .Default();

    registrar.Parameter("sinks", &TThis::Sinks)
        .Default();

    registrar.Parameter("external_state_managers", &TThis::ExternalStateManagers)
        .Default();
    registrar.Parameter("external_state_joiners", &TThis::ExternalStateJoiners)
        .Default();
    registrar.Parameter("state_joiners", &TThis::StateJoiners)
        .Default();

    registrar.Parameter("heavy_hitters", &TThis::HeavyHitters)
        .Default();

    registrar.Parameter("pivot_finder", &TThis::PivotFinder)
        .Default();

    registrar.Parameter("input_ordering", &TThis::InputOrdering)
        .DefaultNew();
    registrar.Parameter("distribution_ordering", &TThis::DistributionOrdering)
        .Default(EDistributionOrdering::Strict);

    registrar.Parameter("worker_group", &TThis::WorkerGroup)
        .Default();

    registrar.Parameter("allow_timer_self_dependency", &TThis::AllowTimerSelfDependency)
        .Default(false);

    registrar.Parameter("use_compact_input_messages", &TThis::UseCompactInputMessages)
        .Default();
    registrar.Parameter("input_deduplication", &TThis::InputDeduplication)
        .Default(EInputDeduplication::InputMessages);

    registrar.Parameter("timer_store_backend", &TThis::TimerStoreBackend)
        .Default(TComputationSpec::DefaultTimerStoreBackend);
    registrar.Parameter("timer_page_size", &TThis::TimerPageSize)
        .Default(NYTree::TSize(TComputationSpec::DefaultTimerPageSize))
        .GreaterThanOrEqual(NYTree::TSize(TComputationSpec::MinTimerPageSize));

    registrar.Postprocessor([] (TThis* computationSpec) {
        if (!computationSpec->SourceStreams.empty() && !computationSpec->WatermarkStrategy->WatermarkGenerator) {
            computationSpec->WatermarkStrategy->WatermarkGenerator = New<TWatermarkGeneratorSpec>();
        }

        // Dependencies and timers of a graph are generated by ResolveProcessFunctionGraphs().
        if (computationSpec->ProcessFunctionGraph) {
            ValidateProcessFunctionGraphAuthoringSpec(computationSpec);
            return;
        }

        // All other validations are placed in ValidatePipelineSpec().

        for (const auto& timerStreamId : GetKeys(computationSpec->TimerStreams)) {
            if (!computationSpec->StreamsDependency.contains(timerStreamId)) {
                computationSpec->StreamsDependency[timerStreamId] = {};
                for (const auto& inputStreamId : computationSpec->InputStreamIds) {
                    computationSpec->StreamsDependency[timerStreamId].insert(inputStreamId);
                }
                for (const auto& sourceStreamId : GetKeys(computationSpec->SourceStreams)) {
                    computationSpec->StreamsDependency[timerStreamId].insert(sourceStreamId);
                }
            }
        }
        // key_visitor streams are intentionally NOT auto-added to the graph:
        // visitors are usually internal cleanup loops with no downstream
        // output, and a still-running visitor must not gate output completion.
        // The last-pass signal reaches the visitor through the worker-local
        // `SetUpstreamCompleted` path (computation_base.cpp), which does not
        // depend on `streams_dependency`. If a computation emits into an
        // output from `DoProcessVisit` and wants the output's watermark to
        // wait for the visitor, the user must list the key-visitor stream as
        // a parent of that output explicitly.
        for (const auto& outputStreamId : computationSpec->OutputStreamIds) {
            if (!computationSpec->StreamsDependency.contains(outputStreamId)) {
                computationSpec->StreamsDependency[outputStreamId] = {};
                for (const auto& inputStreamId : computationSpec->InputStreamIds) {
                    computationSpec->StreamsDependency[outputStreamId].insert(inputStreamId);
                }
                for (const auto& sourceStreamId : GetKeys(computationSpec->SourceStreams)) {
                    computationSpec->StreamsDependency[outputStreamId].insert(sourceStreamId);
                }
                for (const auto& timerStreamId : GetKeys(computationSpec->TimerStreams)) {
                    computationSpec->StreamsDependency[outputStreamId].insert(timerStreamId);
                }
            }
        }
    });
}

////////////////////////////////////////////////////////////////////////////////

std::vector<TStreamId> BuildTopologicalStreamOrder(const TComputationSpec& spec)
{
    TIncrementalTopologicalOrdering<TStreamId> graph;
    for (const auto& streamId : spec.InputStreamIds) {
        graph.AddVertex(streamId);
    }
    for (const auto& [streamId, _] : spec.SourceStreams) {
        graph.AddVertex(streamId);
    }
    for (const auto& [streamId, _] : spec.KeyVisitorStreams) {
        graph.AddVertex(streamId);
    }
    for (const auto& [streamId, parentStreams] : spec.StreamsDependency) {
        for (const auto& parentStreamId : parentStreams) {
            if (streamId == parentStreamId && spec.TimerStreams.contains(streamId) && spec.AllowTimerSelfDependency) {
                continue;
            }
            graph.AddEdge(parentStreamId, streamId);
        }
        graph.AddVertex(streamId);
    }
    return graph.GetOrdering();
}

THashSet<TStreamId> ComputeAllowedInputStreams(
    const THashSet<TStreamId>& allowedOutputStreams,
    const TComputationSpecPtr& spec)
{
    // Fill by all input/injected/timer/key-visitor streams.
    auto allStreamsView = Concatenate(
        spec->InputStreamIds,
        GetKeys(spec->SourceStreams),
        GetKeys(spec->TimerStreams),
        GetKeys(spec->KeyVisitorStreams));
    THashSet<TStreamId> result(allStreamsView.begin(), allStreamsView.end());

    // Remove prohibited streams.
    for (const auto& outputStreamId : spec->OutputStreamIds) {
        if (allowedOutputStreams.contains(outputStreamId)) {
            continue;
        }
        for (const auto& prohibitedInputStream : GetOrCrash(spec->StreamsDependency, outputStreamId)) {
            result.erase(prohibitedInputStream);
        }
    }

    return result;
}

////////////////////////////////////////////////////////////////////////////////

THashSet<TStreamId> ComputeKeyVisitorUpstreamStreams(
    const TComputationSpec& computationSpec,
    const TStreamId& visitStreamId)
{
    const auto& streamSpec = GetOrCrash(computationSpec.KeyVisitorStreams, visitStreamId);
    if (streamSpec->UpstreamStreams) {
        return *streamSpec->UpstreamStreams;
    }
    auto allUpstreamStreams = Concatenate(
        computationSpec.InputStreamIds,
        GetKeys(computationSpec.SourceStreams));
    return THashSet<TStreamId>(allUpstreamStreams.begin(), allUpstreamStreams.end());
}

////////////////////////////////////////////////////////////////////////////////

bool ResolveTimerEventOrdering(const TComputationSpecPtr& spec)
{
    return spec->WatermarkStrategy->WatermarkPercentile->Value < PreciseWatermarkPercentile;
}

bool ResolveUseCompactInputMessages(const TComputationSpecPtr& spec)
{
    if (spec->UseCompactInputMessages) {
        return *spec->UseCompactInputMessages;
    }
    // With a uint key the first key column is a required uint64 hash and partitioning splits
    // purely by it, so the compact key[0]-only deduplication key uniquely identifies a message.
    return !spec->ExperimentalEnableNonUintKey.value_or(TComputationSpec::ExperimentalEnableNonUintKeyDefault);
}

////////////////////////////////////////////////////////////////////////////////

////////////////////////////////////////////////////////////////////////////////

std::pair<i64, i64> TDynamicPartitioningSpec::GetPartitionCountBounds() const
{
    const int minimum = MinPartitionCount.value_or(DefaultMinPartitionCount);
    const int maximum = MaxPartitionCount.value_or(DefaultMaxPartitionCount);
    if (minimum <= maximum) {
        return {minimum, maximum};
    }
    // An explicit bound takes precedence over the opposite default.
    return MinPartitionCount ? std::pair{minimum, minimum} : std::pair{maximum, maximum};
}

void TPartitioningSpec::Register(TRegistrar registrar)
{
    registrar.Parameter("key_count_partitioning", &TThis::KeyCountPartitioning)
        .DefaultNew();
}

void TDynamicPartitioningSpec::Register(TRegistrar registrar)
{
    registrar.Parameter("key_count_partitioning", &TThis::KeyCountPartitioning)
        .DefaultNew();
    registrar.Parameter("throughput_warmup_period", &TThis::ThroughputWarmupPeriod)
        .Default()
        .GreaterThan(TDuration::Zero());
    registrar.Parameter("throughput_max_exploration_factor", &TThis::ThroughputMaxExplorationFactor)
        .Default(8)
        .GreaterThanOrEqual(1.0);
    registrar.Parameter("desired_partition_count", &TThis::DesiredPartitionCount)
        .Default();
    registrar.Parameter("min_partition_count", &TThis::MinPartitionCount)
        .Default();
    registrar.Parameter("max_partition_count", &TThis::MaxPartitionCount)
        .Default();
    registrar.Parameter("sink_channel_multiplier", &TThis::SinkChannelMultiplier)
        .Default();
    registrar.Parameter("resource_balancing_partitions_per_worker", &TThis::ResourceBalancingPartitionsPerWorker)
        .Default()
        .GreaterThanOrEqual(0);
    registrar.Parameter("desired_average_partition_cpu_load", &TThis::DesiredAveragePartitionCpuLoad)
        .Default();
    registrar.Parameter("desired_average_partition_memory_used", &TThis::DesiredAveragePartitionMemoryUsed)
        .Default();
    registrar.Parameter("desired_average_partition_messages_per_second", &TThis::DesiredAveragePartitionMessagesPerSecond)
        .Default();
    registrar.Parameter("desired_average_partition_bytes_per_second", &TThis::DesiredAveragePartitionBytesPerSecond)
        .Default();
    registrar.Parameter("desired_average_partition_timer_count", &TThis::DesiredAveragePartitionTimerCount)
        .Default();
    registrar.Parameter("allowed_partition_count_deviation", &TThis::AllowedPartitionCountDeviation)
        .InRange(1.01, 100)
        .Default();
    registrar.Parameter("partition_count_double_delay", &TThis::PartitionCountDoubleDelay)
        .Default();
    registrar.Parameter("partition_count_half_delay", &TThis::PartitionCountHalfDelay)
        .Default();
    registrar.Postprocessor([] (TThis* arg) {
        if (arg->MinPartitionCount && arg->MaxPartitionCount && *arg->MinPartitionCount > *arg->MaxPartitionCount) {
            THROW_ERROR_EXCEPTION("\"min_partition_count\" must be less than or equal to \"max_partition_count\": got %v > %v",
                *arg->MinPartitionCount,
                *arg->MaxPartitionCount);
        }
    });
}

////////////////////////////////////////////////////////////////////////////////

void TResourceDescription::Register(TRegistrar registrar)
{
    registrar.Parameter("alias", &TThis::Alias)
        .Default();
    registrar.Parameter("worker", &TThis::Worker)
        .Default(true);
    registrar.Parameter("controller", &TThis::Controller)
        .Default(true);
}

////////////////////////////////////////////////////////////////////////////////

void TResourceSpec::Register(TRegistrar registrar)
{
    registrar.Parameter("resource_class_name", &TThis::ResourceClassName);
    registrar.Parameter("parameters", &TThis::Parameters)
        .DefaultCtor([] {
            return GetEphemeralNodeFactory()->CreateMap();
        })
        .ResetOnLoad();
    registrar.Parameter("file_providers", &TThis::FileProviders)
        .Default();
    registrar.Parameter("dependencies", &TThis::Dependencies)
        .Default();
    registrar.Parameter("required_capabilities", &TThis::RequiredCapabilities)
        .Default();
    registrar.Parameter("preload_required", &TThis::PreloadRequired)
        .Default(false);
    registrar.Parameter("always_on", &TThis::AlwaysOn)
        .Default(false);

    registrar.Postprocessor([] (TThis* spec) {
        if (spec->PreloadRequired && spec->AlwaysOn) {
            THROW_ERROR_EXCEPTION("Resource spec cannot set both \"preload_required\" and \"always_on\"");
        }
    });
}

////////////////////////////////////////////////////////////////////////////////

void TFailureHandlerSpec::Register(TRegistrar registrar)
{
    registrar.Parameter("enabled", &TThis::Enabled)
        .Default(false);
}

////////////////////////////////////////////////////////////////////////////////

void TPipelineSpec::Register(TRegistrar registrar)
{
    // Keep unrecognized fields so they survive the round-trip through the struct;
    // they are surfaced as warnings by ValidateSpecs instead of being silently dropped.
    registrar.UnrecognizedStrategy(EUnrecognizedStrategy::KeepRecursive);

    registrar.Parameter("computations", &TThis::Computations)
        .Default();
    registrar.Parameter("resources", &TThis::Resources)
        .Default();
    registrar.Parameter("streams", &TThis::Streams)
        .Default();
    registrar.Parameter("failure_handler", &TThis::FailureHandler)
        .DefaultNew();
    registrar.Parameter("experimental_progress_mode", &TThis::ExperimentalProgressMode)
        .Default(EProgressMode::Traverse)
        .DontSerializeDefault();

    registrar.Postprocessor([] (TThis* spec) {
        ValidatePipelineDeclarationIds(spec);
    });
}

////////////////////////////////////////////////////////////////////////////////

void TExtendedComputationSpec::Register(TRegistrar registrar)
{
    registrar.Parameter("all_stream_ids", &TThis::AllStreamIds)
        .Default();
    registrar.Parameter("subscribers_new", &TThis::Subscribers)
        .Default();
    registrar.Parameter("frontier_deduplication_input_stream_ids", &TThis::FrontierDeduplicationInputStreamIds)
        .Default();
}

////////////////////////////////////////////////////////////////////////////////

void TExtendedPipelineSpec::Register(TRegistrar registrar)
{
    registrar.Parameter("computations", &TThis::Computations)
        .Default();
}

////////////////////////////////////////////////////////////////////////////////

TExtendedPipelineSpecPtr BuildExtendedPipelineSpec(const TPipelineSpecPtr& spec)
{
    auto extendedSpec = New<TExtendedPipelineSpec>();

    THashMap<TStreamId, THashSet<TComputationId>> subscribers;
    for (const auto& [computationId, computationSpec] : spec->Computations) {
        for (const auto& streamId : computationSpec->InputStreamIds) {
            subscribers[streamId].insert(computationId);
        }
    }

    // A frontier is exact only on direct edges from producers that distribute and replay the outputs of
    // each source in message id order; anything else, swift maps included, falls back to input_messages.
    THashMap<TStreamId, bool> frontierEligibleStreams;
    for (const auto& [computationId, computationSpec] : spec->Computations) {
        const bool eligible = TRegistry::Get()->EmitsOriginOrderedOutput(computationSpec->ComputationClassName);
        for (const auto& streamId : computationSpec->OutputStreamIds) {
            auto it = frontierEligibleStreams.emplace(streamId, eligible).first;
            it->second = it->second && eligible;
        }
    }

    for (const auto& [computationId, computationSpec] : spec->Computations) {
        auto extendedComputationSpec = New<TExtendedComputationSpec>();
        for (const auto& streamId : computationSpec->InputStreamIds) {
            extendedComputationSpec->AllStreamIds.insert(streamId);
            if (computationSpec->InputDeduplication != EInputDeduplication::InputMessages &&
                GetOrDefault(frontierEligibleStreams, streamId, false))
            {
                extendedComputationSpec->FrontierDeduplicationInputStreamIds.insert(streamId);
            }
        }

        for (const auto& streamId : computationSpec->OutputStreamIds) {
            extendedComputationSpec->Subscribers[streamId] = GetOrDefault(subscribers, streamId, {});
            extendedComputationSpec->AllStreamIds.insert(streamId);
        }
        for (const auto& streamId : GetKeys(computationSpec->TimerStreams)) {
            extendedComputationSpec->AllStreamIds.insert(streamId);
        }
        for (const auto& streamId : GetKeys(computationSpec->KeyVisitorStreams)) {
            extendedComputationSpec->AllStreamIds.insert(streamId);
        }
        for (const auto& streamId : GetKeys(computationSpec->SourceStreams)) {
            extendedComputationSpec->AllStreamIds.insert(streamId);
        }
        extendedSpec->Computations[computationId] = extendedComputationSpec;
    }


    return extendedSpec;
}

////////////////////////////////////////////////////////////////////////////////

void TDynamicSourceSpec::Register(TRegistrar registrar)
{
    registrar.Parameter("parameters", &TThis::Parameters)
        .DefaultCtor([] {
            return GetEphemeralNodeFactory()->CreateMap();
        })
        .ResetOnLoad();
    registrar.Parameter("draining", &TThis::Draining)
        .Default(false);
}

////////////////////////////////////////////////////////////////////////////////

void TDynamicSinkSpec::Register(TRegistrar registrar)
{
    registrar.Parameter("parameters", &TThis::Parameters)
        .DefaultCtor([] {
            return GetEphemeralNodeFactory()->CreateMap();
        })
        .ResetOnLoad();
}

////////////////////////////////////////////////////////////////////////////////

void TDynamicStateFormatSpec::Register(TRegistrar registrar)
{
    registrar.Parameter("compress", &TThis::Compress)
        .Default(true);
    registrar.Parameter("recode_probability", &TThis::RecodeProbability)
        .Default(0.1);
}

////////////////////////////////////////////////////////////////////////////////

void TDynamicTableRequestSpec::Register(TRegistrar registrar)
{
    registrar.Parameter("select_min_limit", &TThis::SelectMinLimit)
        .Default(NYTree::TSize::FromString("10"))
        .GreaterThan(NYTree::TSize(0));
    registrar.Parameter("select_limit_multiplier", &TThis::SelectLimitMultiplier)
        .Default(5)
        .GreaterThan(0);
    registrar.Parameter("select_max_limit", &TThis::SelectMaxLimit)
        .Default(NYTree::TSize::FromString("10K"))
        .GreaterThan(NYTree::TSize(0));
    registrar.Parameter("select_max_data_weight", &TThis::SelectMaxDataWeight)
        .Default(NYTree::TSize::FromString("128M"))
        .GreaterThan(NYTree::TSize(0));
}

////////////////////////////////////////////////////////////////////////////////

void TDynamicStateSpec::Register(TRegistrar registrar)
{
    registrar.Parameter("format", &TThis::Format)
        .DefaultNew();
    registrar.Parameter("table_request", &TThis::TableRequest)
        .DefaultNew();
}

////////////////////////////////////////////////////////////////////////////////

void TDynamicStateManagerSpec::Register(TRegistrar registrar)
{
    registrar.Parameter("format_overrides", &TThis::FormatOverrides)
        .Default();
}

////////////////////////////////////////////////////////////////////////////////

void TDynamicInputStoreSpec::Register(TRegistrar registrar)
{
    registrar.Parameter("table_request", &TThis::TableRequest)
        .DefaultNew();
    registrar.Parameter("state_codec", &TThis::StateCodec)
        .Default(NCompression::ECodec::Zstd_1);
    registrar.Parameter("retired_frontier_deduplication_delay", &TThis::RetiredFrontierDeduplicationDelay)
        .Default(TDuration::Hours(1));
}

////////////////////////////////////////////////////////////////////////////////

void TDynamicTimerStoreSpec::Register(TRegistrar registrar)
{
    registrar.Parameter("table_request", &TThis::TableRequest)
        .DefaultNew();

    registrar.Parameter("timer_write_multiplier", &TThis::TimerWriteMultiplier)
        .Default(2.0)
        .CheckThat([] (double value) {
            THROW_ERROR_EXCEPTION_IF(!std::isfinite(value) || value < 1.0,
                "Timer write multiplier must be finite and at least one");
        });
}

////////////////////////////////////////////////////////////////////////////////

void TDynamicOutputStoreSpec::Register(TRegistrar registrar)
{
    registrar.Parameter("table_request", &TThis::TableRequest)
        .DefaultNew();
    registrar.Parameter("compression_codec", &TThis::CompressionCodec)
        .Default(NCompression::ECodec::Zstd_6);
    registrar.Parameter("max_chunk_message_count", &TThis::MaxChunkMessageCount)
        .Default(NYTree::TSize(1024))
        .GreaterThan(NYTree::TSize(0))
        .LessThanOrEqual(NYTree::TSize(1 << 20));
}

////////////////////////////////////////////////////////////////////////////////

void TMessageBatcherSettings::Register(TRegistrar registrar)
{
    registrar.Parameter("batch_duration", &TThis::BatchDuration)
        .Default(TDuration::Seconds(1));
    registrar.Parameter("max_rows_per_batch", &TThis::MaxRowsPerBatch)
        .Default(NYTree::TSize(1'000));
    registrar.Parameter("max_bytes_per_batch", &TThis::MaxBytesPerBatch)
        .Default(NYTree::TSize(10_MB));
    registrar.Parameter("max_keys_per_batch", &TThis::MaxKeysPerBatch)
        .Default()
        .GreaterThan(NYTree::TSize(0));
}

////////////////////////////////////////////////////////////////////////////////

void TDynamicRetryableRequestSpec::Register(TRegistrar registrar)
{
    registrar.Parameter("lease_check_period", &TThis::LeaseCheckPeriod)
        .Default(TDuration::Seconds(60));
}

////////////////////////////////////////////////////////////////////////////////

void TDynamicKeyCountPartitioningSpec::Register(TRegistrar registrar)
{
    registrar.Parameter("key_retention_period", &TThis::KeyRetentionPeriod)
        .Default(TDuration::Days(1))
        .GreaterThan(TDuration::Zero());
    registrar.Parameter("rebalance_period", &TThis::RebalancePeriod)
        .Default(TDuration::Hours(3))
        .GreaterThan(TDuration::Zero());
}

////////////////////////////////////////////////////////////////////////////////

void TDynamicAsyncProcessorSpec::Register(TRegistrar registrar)
{
    registrar.Parameter("max_running_tasks", &TThis::MaxRunningTasks)
        .Default(NYTree::TSize(100))
        .GreaterThan(NYTree::TSize(0));
    registrar.Parameter("max_ready_byte_size", &TThis::MaxReadyByteSize)
        .Default(NYTree::TSize(64_MB))
        .GreaterThan(NYTree::TSize(0));
    registrar.Parameter("timeout", &TThis::Timeout)
        .Default()
        .GreaterThan(TDuration::Zero());
}

////////////////////////////////////////////////////////////////////////////////

THashMap<std::string, std::string> TDynamicComputationSpec::GetThrottlerQuotaClasses() const
{
    THashMap<std::string, std::string> result;
    auto add = [&] (
        const std::optional<TThrottlerId>& throttlerId,
        const std::optional<TQuotaClassId>& quotaClassId) {
        if (throttlerId && quotaClassId) {
            result[throttlerId->Underlying()] = quotaClassId->Underlying();
        }
    };
    add(InputRowsThrottlerId, InputRowsThrottlerClassId);
    add(InputBytesThrottlerId, InputBytesThrottlerClassId);
    return result;
}

void TDynamicComputationSpec::Register(TRegistrar registrar)
{
    registrar.Parameter("source_read_delay_estimator", &TThis::SourceReadDelayEstimator)
        .DefaultNew();

    registrar.Parameter("draining", &TThis::Draining)
        .Default(false);

    registrar.Parameter("drained_batch_period", &TThis::DrainedBatchPeriod)
        .Default(TDuration::Seconds(15))
        .GreaterThanOrEqual(TDuration::MilliSeconds(1));

    registrar.Parameter("empty_batch_backoff", &TThis::EmptyBatchBackoff)
        .Default(TDuration::MilliSeconds(250));

    registrar.Parameter("lease_check_period", &TThis::LeaseCheckPeriod)
        .Default(TDuration::Seconds(60));

    registrar.Parameter("retryable_request", &TThis::RetryableRequest)
        .DefaultNew();

    registrar.Parameter("tracer", &TThis::Tracer)
        .DefaultNew();

    registrar.Parameter("parameters", &TThis::Parameters)
        .DefaultCtor([] {
            return GetEphemeralNodeFactory()->CreateMap();
        })
        .ResetOnLoad();

    registrar.Parameter("processing_function_parameters", &TThis::ProcessingFunctionParameters)
        .Default();

    registrar.Parameter("source_streams", &TThis::SourceStreams)
        .Default();
    registrar.Parameter("key_visitor_streams", &TThis::KeyVisitorStreams)
        .Default();
    registrar.Parameter("sinks", &TThis::Sinks)
        .Default();

    registrar.Parameter("external_state_managers", &TThis::ExternalStateManagers)
        .Default();
    registrar.Parameter("external_state_joiners", &TThis::ExternalStateJoiners)
        .Default();
    registrar.Parameter("state_joiners", &TThis::StateJoiners)
        .Default();

    registrar.Parameter("async_processors", &TThis::AsyncProcessors)
        .Default();

    registrar.Parameter("state_manager", &TThis::StateManager)
        .DefaultNew();
    registrar.Parameter("input_store", &TThis::InputStore)
        .DefaultNew();
    registrar.Parameter("timer_store", &TThis::TimerStore)
        .DefaultNew();
    registrar.Parameter("output_store", &TThis::OutputStore)
        .DefaultNew();

    // 400 bytes per timer.
    registrar.Parameter("timer_store_count_limit", &TThis::TimerStoreCountLimit)
        .Default(NYTree::TSize::FromString("250K"));
    registrar.Parameter("timer_store_byte_size_limit", &TThis::TimerStoreByteSizeLimit)
        .Default(NYTree::TSize(100_MB));

    registrar.Parameter("blocked_time_window", &TThis::BlockedTimeWindow)
        .Default(TDuration::Minutes(10));

    registrar.Parameter("stale_input_boost_age", &TThis::StaleInputBoostAge)
        .Default(TDuration::Hours(2));

    registrar.Parameter("input_stream_limit_idle_timeout", &TThis::InputStreamLimitIdleTimeout)
        .Default(TDuration::Minutes(10));

    registrar.Parameter("input_rows_throttler_id", &TThis::InputRowsThrottlerId)
        .Default();
    registrar.Parameter("input_bytes_throttler_id", &TThis::InputBytesThrottlerId)
        .Default();
    registrar.Parameter("input_rows_throttler_class_id", &TThis::InputRowsThrottlerClassId)
        .Default();
    registrar.Parameter("input_bytes_throttler_class_id", &TThis::InputBytesThrottlerClassId)
        .Default();

    registrar.Parameter("skip_if_expression", &TThis::SkipIfExpression)
        .Default();
}

////////////////////////////////////////////////////////////////////////////////

void TDynamicPartitionTracerSpec::Register(TRegistrar registrar)
{
    registrar.Parameter("epochs_in_trace_context", &TThis::EpochsInTraceContext)
        .GreaterThanOrEqual(1)
        .Default(3);
    registrar.Parameter("trace_probability", &TThis::TraceProbability)
        .InRange(0.0, 1.0)
        .Default(0.0);
    registrar.Parameter("trace_probability_partition_override", &TThis::TraceProbabilityPartitionOverride)
        .CheckThat([] (const THashMap<TPartitionId, double>& value) {
            for (const auto& [partitionId, probability] : value) {
                THROW_ERROR_EXCEPTION_UNLESS(0.0 <= probability && probability <= 1.0, "Probability %v is not in range [0.0, 1.0]", probability);
            }
        })
        .Optional();
    registrar.Parameter("wall_time_half_decay_period", &TThis::WallTimeHalfDecayPeriod)
        .GreaterThanOrEqual(TDuration::MilliSeconds(1))
        .Default(TDuration::Minutes(1));
}

////////////////////////////////////////////////////////////////////////////////

void TDynamicResourceSpec::Register(TRegistrar registrar)
{
    registrar.Parameter("parameters", &TThis::Parameters)
        .DefaultCtor([] {
            return GetEphemeralNodeFactory()->CreateMap();
        })
        .ResetOnLoad();
    registrar.Parameter("file_providers", &TThis::FileProviders)
        .Default();
    registrar.Parameter("file_provider_discover_period", &TThis::FileProviderDiscoverPeriod)
        .GreaterThan(TDuration::Zero())
        .Default(TDuration::Seconds(30));
    registrar.Parameter("file_provider_update_retry_period", &TThis::FileProviderUpdateRetryPeriod)
        .GreaterThan(TDuration::Zero())
        .Default(TDuration::Minutes(1));
    registrar.Parameter("file_snapshot_min_creation_period", &TThis::FileSnapshotMinCreationPeriod)
        .GreaterThan(TDuration::Zero())
        .Default(TDuration::Minutes(5));
    registrar.Parameter("file_snapshot_catalog_max_entries", &TThis::FileSnapshotCatalogMaxEntries)
        .GreaterThanOrEqual(2)
        .Default(1024);
    registrar.Parameter("file_snapshot_rollout_warning_period", &TThis::FileSnapshotRolloutWarningPeriod)
        .GreaterThan(TDuration::Zero())
        .Default(TDuration::Minutes(15));
}

////////////////////////////////////////////////////////////////////////////////

void TDynamicThrottlerClassSpec::Register(TRegistrar registrar)
{
    registrar.Parameter("weight", &TThis::Weight)
        .Default(1.0)
        .CheckThat(&ValidateQuotaClassWeight);
}

////////////////////////////////////////////////////////////////////////////////

void TAdaptiveThrottlerConfig::Register(TRegistrar registrar)
{
    registrar.Parameter("acceptable_lag", &TThis::AcceptableLag)
        .Default(TDuration::Minutes(2))
        .GreaterThan(TDuration::Zero());
    registrar.Parameter("doubling_boost", &TThis::DoublingBoost)
        .Default(0.3)
        .InRange(0.0, 1.0);
    registrar.Parameter("heartbeat_period", &TThis::HeartbeatPeriod)
        .Default(TDuration::Seconds(10))
        .GreaterThan(TDuration::Zero());
    registrar.Parameter("rate_lease_timeout", &TThis::RateLeaseTimeout)
        .Default(TDuration::Seconds(30))
        .GreaterThan(TDuration::Zero());
    registrar.Parameter("local_bucket_period", &TThis::LocalBucketPeriod)
        .Default(TDuration::MilliSeconds(100))
        .GreaterThan(TDuration::Zero());
}

////////////////////////////////////////////////////////////////////////////////

void TDynamicThrottlerSpec::Register(TRegistrar registrar)
{
    registrar.Parameter("mode", &TThis::Mode)
        .Default(EThrottlerMode::Prefetching);
    registrar.Parameter("adaptive", &TThis::Adaptive)
        .DefaultNew();
    registrar.Parameter("limit", &TThis::Limit)
        .Default()
        .InRange(0.0, std::numeric_limits<double>::max());
    registrar.Parameter("period", &TThis::Period)
        .Default(TDuration::Seconds(10))
        .GreaterThanOrEqual(TDuration::MilliSeconds(1));
    registrar.Parameter("request_period", &TThis::RequestPeriod)
        .Default(TDuration::Seconds(5))
        .GreaterThanOrEqual(TDuration::MilliSeconds(1));
    registrar.Parameter("retrying_channel", &TThis::RetryingChannel)
        .DefaultCtor([] {
            auto config = New<NRpc::TRetryingChannelConfig>();
            // Generous defaults to ride out controller failover.
            config->RetryAttempts = 100;
            config->EnableExponentialRetryBackoffs = true;
            config->RetryTimeout = TDuration::Minutes(10);
            return config;
        });
    registrar.Parameter("rpc_timeout", &TThis::RpcTimeout)
        .Default(TDuration::Seconds(30));
    registrar.Parameter("throttle_timeout", &TThis::ThrottleTimeout)
        .Default(TDuration::Minutes(5))
        .GreaterThan(TDuration::Zero());
    registrar.Parameter("classes", &TThis::Classes)
        .Default();
    registrar.Parameter("max_grant_amount", &TThis::MaxGrantAmount)
        .Default()
        .GreaterThan(0);
    registrar.Parameter("use_class_weights_as_limit", &TThis::UseClassWeightsAsLimit)
        .Default(false);

    registrar.Postprocessor([] (TThis* spec) {
        for (const auto& [classId, _] : spec->Classes) {
            ValidateUserDefinedEntityId("quota class", classId.Underlying());
            ValidateQuotaClassName(classId.Underlying());
        }

        if (spec->UseClassWeightsAsLimit) {
            THROW_ERROR_EXCEPTION_IF(
                spec->Limit.has_value(),
                "%Qv and %Qv are mutually exclusive",
                "limit",
                "use_class_weights_as_limit");
            // The sum would be zero, and the throttler would grant nothing at
            // all with no hint as to why.
            THROW_ERROR_EXCEPTION_IF(
                spec->Classes.empty(),
                "%Qv requires at least one class in %Qv",
                "use_class_weights_as_limit",
                "classes");
        }

        if (auto limit = spec->GetEffectiveLimit()) {
            auto period = spec->Mode == EThrottlerMode::Adaptive
                ? spec->Adaptive->LocalBucketPeriod
                : spec->Period;
            THROW_ERROR_EXCEPTION_IF(*limit * period.SecondsFloat() >= std::ldexp(1.0, 63),
                "Throttler bucket capacity must fit in a signed 64-bit quota amount")
                .With("mode", spec->Mode)
                .With("limit", *limit)
                .With("bucket_period", period);
        }
    });
}

std::optional<double> TDynamicThrottlerSpec::GetEffectiveLimit() const
{
    if (Limit || !UseClassWeightsAsLimit) {
        return Limit;
    }

    double limit = 0;
    for (const auto& [_, classSpec] : Classes) {
        limit += classSpec->Weight;
    }
    return limit;
}

NConcurrency::TThroughputThrottlerConfigPtr TDynamicThrottlerSpec::BuildThroughputConfig() const
{
    auto config = New<NConcurrency::TThroughputThrottlerConfig>();
    config->Limit = GetEffectiveLimit();
    config->Period = Period;
    return config;
}

NConcurrency::TPrefetchingThrottlerConfigPtr TDynamicThrottlerSpec::BuildPrefetchingConfig() const
{
    auto config = New<NConcurrency::TPrefetchingThrottlerConfig>();
    config->TargetRps = 1.0 / RequestPeriod.SecondsFloat();
    config->MinPrefetchAmount = 1;
    if (auto limit = GetEffectiveLimit()) {
        // The limit is already a per-second rate, and |Period| is only the leaky
        // bucket's refill granularity, so it must not divide the rate here.
        auto maxPrefetch = std::ceil(*limit * RequestPeriod.SecondsFloat());
        config->MaxPrefetchAmount = maxPrefetch >= static_cast<double>(std::numeric_limits<i64>::max())
            ? std::numeric_limits<i64>::max()
            : std::max<i64>(static_cast<i64>(maxPrefetch), 1);
    } else {
        // Unlimited: no meaningful upper bound; pick a large batch so the
        // prefetcher does not call into the server for every unit.
        config->MaxPrefetchAmount = 1'000'000'000;
    }
    config->Window = std::max(RequestPeriod * 10, TDuration::Seconds(1));
    return config;
}

THashMap<std::string, double> TDynamicThrottlerSpec::BuildClassWeights() const
{
    THashMap<std::string, double> result;
    result.reserve(Classes.size());
    for (const auto& [classId, classSpec] : Classes) {
        result.emplace(classId.Underlying(), classSpec->Weight);
    }
    return result;
}

bool TDynamicThrottlerSpec::ClientConfigEquals(const TDynamicThrottlerSpec& other) const
{
    return *BuildPrefetchingConfig() == *other.BuildPrefetchingConfig() &&
        *RetryingChannel == *other.RetryingChannel &&
        RpcTimeout == other.RpcTimeout;
}

////////////////////////////////////////////////////////////////////////////////

void TEvenLoadThresholds::Register(TRegistrar registrar)
{
    registrar.Parameter("spread", &TThis::Spread)
        .Default();
    registrar.Parameter("ratio", &TThis::Ratio)
        .Default();
    registrar.Postprocessor([] (TThis* thresholds) {
        if (thresholds->Ratio && *thresholds->Ratio < 1.0) {
            THROW_ERROR_EXCEPTION("Even-load ratio threshold must be at least 1 (Ratio: %v)",
                *thresholds->Ratio);
        }
    });
}

////////////////////////////////////////////////////////////////////////////////

void TDynamicJobBalancerSpec::Register(TRegistrar registrar)
{
    registrar.Parameter("balancer_type", &TThis::BalancerType)
        .Default(EJobBalancerType::CpuAware);
    registrar.Parameter("use_cpu_aware_balancer", &TThis::UseCpuAwareBalancer)
        .Default();
    registrar.Parameter("rebalance_delay_after_pipeline_sync", &TThis::RebalanceDelayAfterPipelineSync)
        .Default(TDuration::Seconds(30));
    registrar.Parameter("rebalance_target_deviation", &TThis::RebalanceTargetDeviation)
        .Default(0.1);
    registrar.Parameter("rebalance_hot_mode_coeff", &TThis::RebalanceHotModeCoef)
        .Default(2);
    registrar.Parameter("rebalance_action_min_time", &TThis::RebalanceActionMinTime)
        .Default(TDuration::Seconds(4));
    registrar.Parameter("rebalance_action_max_time", &TThis::RebalanceActionMaxTime)
        .Default(TDuration::Seconds(12));
    registrar.Parameter("rebalance_sync_period", &TThis::RebalanceSyncPeriod)
        .Default(TDuration::Seconds(10));
    registrar.Parameter("rebalance_count_exceeded_allowed", &TThis::RebalanceCountExceedAllowed)
        .Default(1.2);
    registrar.Parameter("rebalance_even_load_thresholds", &TThis::RebalanceEvenLoadThresholds)
        .Default();
    registrar.Parameter("rebalance_min_cpu_spread", &TThis::RebalanceMinCpuSpread)
        .Default();
    registrar.Parameter("rebalance_min_cpu_ratio", &TThis::RebalanceMinCpuRatio)
        .Default();
    registrar.Parameter("balance_weights", &TThis::BalanceWeights)
        .Default({{EBalanceResource::Cpu, 1.0}, {EBalanceResource::Memory, 0.0}});
    registrar.Parameter("balancer_metrics_source", &TThis::BalancerMetricsSource)
        .Default(EBalancerMetricsSource::Partition);
    registrar.Parameter("balance_warmup_protection", &TThis::BalanceWarmupProtection)
        .Default(true);
    registrar.Parameter("balance_warmup_idle_worker_share", &TThis::BalanceWarmupIdleWorkerShare)
        .Default(0.2)
        .GreaterThan(0.0)
        .LessThanOrEqual(1.0);
    registrar.Parameter("worker_coef_mode", &TThis::WorkerCoefMode)
        .Default(EWorkerCoefMode::Probing);
    registrar.Parameter("worker_coef_half_life", &TThis::WorkerCoefHalfLife)
        .Default(TDuration::Hours(24))
        .GreaterThan(TDuration::Zero());
    registrar.Parameter("worker_coef_retention", &TThis::WorkerCoefRetention)
        .Default(TDuration::Days(7))
        .GreaterThanOrEqual(TDuration::Zero());
    registrar.Parameter("worker_coef_prior_weight", &TThis::WorkerCoefPriorWeight)
        .Default(0.05)
        .GreaterThan(0.);
    registrar.Parameter("worker_coef_max_ratio", &TThis::WorkerCoefMaxRatio)
        .Default(4.)
        .InRange(1., 1000.);
    registrar.Parameter("disable_even_load_gate", &TThis::DisableEvenLoadGate)
        .Default();
    registrar.Parameter("async_balancing", &TThis::AsyncBalancing)
        .Default(true);
    registrar.Parameter("graceful_move", &TThis::GracefulMove)
        .Default(true);
    registrar.Parameter("zero_queue_latency", &TThis::ZeroQueueLatency)
        .Default(TDuration::Seconds(1));
    registrar.Parameter("planning_horizon", &TThis::PlanningHorizon)
        .Default(TDuration::Minutes(10));
    registrar.Parameter("preloading_timeout", &TThis::PreloadingTimeout)
        .Default(TDuration::Minutes(30));

    registrar.Postprocessor([] (TThis* spec) {
        // Handle deprecated UseCpuAwareBalancer field.
        if (spec->UseCpuAwareBalancer.has_value()) {
            spec->BalancerType = *spec->UseCpuAwareBalancer
                ? EJobBalancerType::CpuAware
                : EJobBalancerType::Greedy;
        }

        // Handle the deprecated flat CPU thresholds: they feed the CPU entry of the per-resource map
        // unless that entry already sets the same field explicitly.
        if (spec->RebalanceMinCpuSpread || spec->RebalanceMinCpuRatio) {
            auto& thresholds = spec->RebalanceEvenLoadThresholds[EBalanceResource::Cpu];
            if (!thresholds) {
                thresholds = New<TEvenLoadThresholds>();
            }
            if (!thresholds->Spread) {
                thresholds->Spread = spec->RebalanceMinCpuSpread;
            }
            if (!thresholds->Ratio) {
                thresholds->Ratio = spec->RebalanceMinCpuRatio;
            }
            if (thresholds->Ratio && *thresholds->Ratio < 1.0) {
                THROW_ERROR_EXCEPTION("Even-load ratio threshold must be at least 1 (Ratio: %v)",
                    *thresholds->Ratio);
            }
        }

        double balanceWeightSum = 0.0;
        for (const auto& [resource, weight] : spec->BalanceWeights) {
            if (weight < 0.0) {
                THROW_ERROR_EXCEPTION("Balance weight must be non-negative (Resource: %Qlv, Weight: %v)",
                    resource,
                    weight);
            }
            balanceWeightSum += weight;
        }
        if (balanceWeightSum <= 0.0) {
            THROW_ERROR_EXCEPTION("Balance weights must have a positive sum");
        }
    });
}

////////////////////////////////////////////////////////////////////////////////

void TDynamicJobManagerGroupSpec::Register(TRegistrar registrar)
{
    registrar.Parameter("minimum_worker_count", &TThis::MinimumWorkerCount)
        .Default(1);
    registrar.Parameter("lost_job_timeout", &TThis::LostJobTimeout)
        .Default(TDuration::Seconds(10));
    registrar.Parameter("faulty_address_window", &TThis::FaultyAddressWindow)
        .Default(TDuration::Minutes(5));
    registrar.Parameter("faulty_address_attempts", &TThis::FaultyAddressAttempts)
        .Default(5);
}

////////////////////////////////////////////////////////////////////////////////

void TDynamicJobManagerSpec::Register(TRegistrar registrar)
{
    registrar.Parameter("partitioning", &TThis::Partitioning)
        .DefaultNew();

    registrar.Parameter("worker_group_override", &TThis::WorkerGroupOverride)
        .Default();
    registrar.Parameter("partition_history_limit", &TThis::PartitionHistoryLimit)
        .Default(4096)
        .GreaterThanOrEqual(0);
    registrar.Parameter("watermark_history_thinning_factor", &TThis::WatermarkHistoryThinningFactor)
        .Default(4)
        .GreaterThanOrEqual(1);
}

////////////////////////////////////////////////////////////////////////////////

void TDynamicBufferStateManagerSpec::TOneSideBufferSpec::Register(TRegistrar registrar)
{
    registrar.Parameter("fair_share_pool", &TThis::FairSharePool)
        .Default(NYTree::TSize(3_GB));
    registrar.Parameter("worker_group_fair_share_pool_overrides", &TThis::WorkerGroupFairSharePoolOverrides)
        .Default();
    registrar.Parameter("job_guarantee", &TThis::JobGuarantee)
        .Default(NYTree::TSize(5_MB));
    registrar.Parameter("job_limit", &TThis::JobLimit)
        .Default(NYTree::TSize(500_MB));

    registrar.Parameter("max_duration", &TThis::MaxDuration)
        .GreaterThan(TDuration::Zero())
        .Default(TDuration::Seconds(60));
    registrar.Parameter("min_duration", &TThis::MinDuration)
        .Default()
        .GreaterThan(TDuration::Zero());
    registrar.Parameter("duration_multiplier", &TThis::DurationMultiplier)
        .GreaterThan(0.0)
        .Default(3.0);
    registrar.Parameter("job_overrides", &TThis::JobOverrides)
        .Default();
    registrar.Postprocessor([] (TThis* spec) {
        THROW_ERROR_EXCEPTION_IF(!std::isfinite(spec->DurationMultiplier), "Buffer duration multiplier must be finite, got %v", spec->DurationMultiplier);
    });
}

////////////////////////////////////////////////////////////////////////////////

void TDynamicBufferStateManagerSpec::Register(TRegistrar registrar)
{
    registrar.Parameter("manage_period", &TThis::ManagePeriod)
        .GreaterThan(TDuration::Zero())
        .Default(TDuration::MilliSeconds(1000));
    registrar.Parameter("demand_window", &TThis::DemandWindow)
        .Default(TDuration::Seconds(60));
    registrar.Parameter("epoch_cycle_window_samples", &TThis::EpochCycleWindowSamples)
        .InRange(1, 256)
        .Default(16);
    registrar.Parameter("max_rate_estimator_buckets", &TThis::MaxRateEstimatorBuckets)
        .InRange(1, 256)
        .Default(8);
    registrar.Parameter("warmup_refresh_period", &TThis::WarmupRefreshPeriod)
        .GreaterThan(TDuration::Zero())
        .Default(DefaultWarmupRefreshPeriod);

    registrar.Parameter("input_buffer", &TThis::InputBuffer)
        .DefaultNew();
    registrar.Parameter("output_buffer", &TThis::OutputBuffer)
        .DefaultNew();

    registrar.Parameter("enable_v2", &TThis::EnableV2)
        .Default(true);
    registrar.Parameter("v2_gain_epochs", &TThis::V2GainEpochs)
        .GreaterThan(1.0)
        .Default(2.0);
    registrar.Parameter("v2_use_offered_rate", &TThis::V2UseOfferedRate)
        .Default(true);
    registrar.Parameter("v2_floor", &TThis::V2Floor)
        .GreaterThan(NYTree::TSize(0))
        .Default(NYTree::TSize(2_MB));
    registrar.Parameter("v2_headroom_growth_factor", &TThis::V2HeadroomGrowthFactor)
        .GreaterThan(1.0)
        .Default(2.0);
    registrar.Parameter("v2_high_utilization_threshold", &TThis::V2HighUtilizationThreshold)
        .InRange(0.0, 1.0)
        .Default(0.65);
    registrar.Parameter("v2_publish_threshold", &TThis::V2PublishThreshold)
        .InRange(0.0, 1.0)
        .Default(0.25);
    registrar.Parameter("enable_orchid_diagnostics", &TThis::EnableOrchidDiagnostics)
        .Default(false);
}

////////////////////////////////////////////////////////////////////////////////

void TDynamicMessageDistributorSpec::Register(TRegistrar registrar)
{
    registrar.Parameter("send_queue_max_rows_per_batch", &TThis::SendQueueMaxRowsPerBatch)
        .Default(NYTree::TSize(10'000));
    registrar.Parameter("send_queue_max_bytes_per_batch", &TThis::SendQueueMaxBytesPerBatch)
        .Default(NYTree::TSize(10_MB));
    registrar.Parameter("send_queue_batch_duration", &TThis::SendQueueBatchDuration)
        .Default(TDuration::MilliSeconds(100));

    registrar.Parameter("max_parallel_pushes", &TThis::MaxParallelPushes)
        .InRange(1, 64)
        .Default(1);
    registrar.Parameter("max_parallel_pushes_per_job", &TThis::MaxParallelPushesPerJob)
        .InRange(1, 64)
        .Default(2);
    registrar.Parameter("push_part_size", &TThis::PushPartSize)
        .GreaterThan(NYTree::TSize(0))
        .Default(NYTree::TSize(2_MB));
    registrar.Parameter("max_in_flight_bytes_per_connection", &TThis::MaxInFlightBytesPerConnection)
        .GreaterThan(NYTree::TSize(0))
        .Default(NYTree::TSize(32_MB));
    registrar.Parameter("max_in_flight_bytes", &TThis::MaxInFlightBytes)
        .GreaterThanOrEqual(NYTree::TSize(32_MB))
        .Default(NYTree::TSize(128_MB));

    registrar.Parameter("push_messages_timeout", &TThis::PushMessagesTimeout)
        .Default(TDuration::Seconds(10));
    registrar.Parameter("offer_recalculation_period_multiplier", &TThis::OfferRecalculationPeriodMultiplier)
        .GreaterThan(0)
        .Default(3);
    registrar.Parameter("offer_gc_timeout_multiplier", &TThis::OfferGCTimeoutMultiplier)
        .GreaterThan(0)
        .Default(2);

    registrar.Parameter("compression_codec", &TThis::CompressionCodec)
        .Default(NCompression::ECodec::Lz4);

    registrar.Parameter("thread_count", &TThis::ThreadCount)
        .GreaterThan(NYTree::TSize(0))
        .Default(4);

    registrar.Parameter("hung_task_threshold", &TThis::HungTaskThreshold)
        .Default(TDuration::Minutes(5));

    registrar.Parameter("max_processed_batch_size", &TThis::MaxProcessedBatchSize)
        .GreaterThan(0)
        .Default(500'000);
}

////////////////////////////////////////////////////////////////////////////////

void TDynamicJobTrackerSpec::Register(TRegistrar registrar)
{
    registrar.Parameter("job_control_threads", &TThis::JobControlThreads)
        .Default(3);

    registrar.Parameter("job_threads", &TThis::JobThreads)
        .Default();

    registrar.Parameter("buffer_state_manager", &TThis::BufferStateManager)
        .DefaultNew();

    registrar.Parameter("load_throughput_throttler", &TThis::LoadThroughputThrottler)
        .DefaultCtor([] () {
            auto throttler = New<TLoadThroughputThrottlerSpec>();
            throttler->Limit = 128_MB;
            throttler->Period = TDuration::Seconds(1);
            return throttler;
        });

    registrar.Parameter("state_cache", &TThis::StateCache)
        .DefaultNew();

    registrar.Parameter("mark_performance_metrics_steady_after_first_iteration", &TThis::MarkPerformanceMetricsSteadyAfterFirstIteration)
        .Default(true);
}

////////////////////////////////////////////////////////////////////////////////

void TDynamicControllerConnectorSpec::Register(TRegistrar registrar)
{
    registrar.Parameter("controller_wait_timeout", &TThis::ControllerWaitTimeout)
        .Default(TDuration::Minutes(5));
    registrar.Parameter("controller_discover_period", &TThis::ControllerDiscoverPeriod)
        .Default(TDuration::Seconds(10));
    registrar.Parameter("controller_heartbeat_period", &TThis::ControllerHeartbeatPeriod)
        .Default(TDuration::Seconds(1));
    registrar.Parameter("worker_statistics_report_period", &TThis::WorkerStatisticsReportPeriod)
        .Default(TDuration::Seconds(30))
        .GreaterThan(TDuration::Zero());
    registrar.Parameter("controller_heartbeat_rpc_timeout", &TThis::ControllerHeartbeatRpcTimeout)
        .Default(TDuration::Seconds(10));
    registrar.Parameter("controller_heartbeat_failure_backoff", &TThis::ControllerHeartbeatFailureBackoff)
        .Default(TDuration::Seconds(1));

    registrar.Parameter("controller_handshake_rpc_timeout", &TThis::ControllerHandshakeRpcTimeout)
        .Default(TDuration::Seconds(10));
    registrar.Parameter("controller_handshake_failure_backoff", &TThis::ControllerHandshakeFailureBackoff)
        .Default(TDuration::Seconds(1));

    registrar.Parameter("orchid_update_period", &TThis::OrchidUpdatePeriod)
        .Default(TDuration::Seconds(1));
}

////////////////////////////////////////////////////////////////////////////////

void TStateCacheConfig::Register(TRegistrar registrar)
{
    constexpr int MaxShardCount = 65536;

    registrar.Parameter("uncompressed_cache_shard_count", &TThis::UncompressedCacheShardCount)
        .Default(16)
        .InRange(1, MaxShardCount);
    registrar.Parameter("compressed_cache_shard_count", &TThis::CompressedCacheShardCount)
        .Default(16)
        .InRange(1, MaxShardCount);

    registrar.Postprocessor([] (TThis* config) {
        if (!IsPowerOf2(config->UncompressedCacheShardCount)) {
            THROW_ERROR_EXCEPTION("\"uncompressed_cache_shard_count\" must be power of two, actual: %v",
                config->UncompressedCacheShardCount);
        }

        if (!IsPowerOf2(config->CompressedCacheShardCount)) {
            THROW_ERROR_EXCEPTION("\"compressed_cache_shard_count\" must be power of two, actual: %v",
                config->CompressedCacheShardCount);
        }
    });
}

////////////////////////////////////////////////////////////////////////////////

void TDynamicStateCacheSpec::Register(TRegistrar registrar)
{
    registrar.Parameter("compressed_cache_weight", &TThis::CompressedCacheWeight)
        .Default(NYTree::TSize(1_GB));
    registrar.Parameter("uncompressed_cache_weight", &TThis::UncompressedCacheWeight)
        .Default(NYTree::TSize(100_MB));
}

////////////////////////////////////////////////////////////////////////////////

void TThroughputSpec::Register(TRegistrar registrar)
{
    registrar.Parameter("warmup_period", &TThis::WarmupPeriod)
        .Default(TDuration::Minutes(3))
        .GreaterThan(TDuration::Zero());
    registrar.Parameter("minimum_load_share", &TThis::MinimumLoadShare)
        .Default(0.25)
        .InRange(0.0, 1.0);
    registrar.Parameter("capacity_change_tolerance", &TThis::CapacityChangeTolerance)
        .Default(0.1)
        .GreaterThan(0.0)
        .LessThan(1.0);
    registrar.Parameter("max_retry_warmup_period", &TThis::MaxRetryWarmupPeriod)
        .Default(TDuration::Minutes(24))
        .GreaterThan(TDuration::Zero());
    registrar.Parameter("reset_generation", &TThis::ResetGeneration)
        .Default(0)
        .GreaterThanOrEqual(0);
    registrar.Parameter("catch_up_period", &TThis::CatchUpPeriod)
        .Default(TDuration::Minutes(15))
        .GreaterThan(TDuration::Zero());
    registrar.Parameter("scale_down_capacity_reserve", &TThis::ScaleDownCapacityReserve)
        .Default(2.0)
        .GreaterThanOrEqual(1.0);
    registrar.Parameter("scale_down_interval", &TThis::ScaleDownInterval)
        .Default(TDuration::Hours(1))
        .GreaterThanOrEqual(TDuration::Zero());
    registrar.Parameter("peak_demand_window", &TThis::PeakDemandWindow)
        .Default(TDuration::Days(9))
        .GreaterThan(TDuration::Zero());
    registrar.Parameter("normal_backlog_batch_count", &TThis::NormalBacklogBatchCount)
        .Default(2)
        .GreaterThanOrEqual(0);
    registrar.Parameter("read_rate_limit_threshold", &TThis::ReadRateLimitThreshold)
        .Default(0.95)
        .DontSerializeDefault()
        .GreaterThan(0.0)
        .LessThanOrEqual(1.0);
    registrar.Parameter("minimum_busy_time_share", &TThis::MinimumBusyTimeShare)
        .Default(0.75)
        .GreaterThan(0.0)
        .LessThanOrEqual(1.0);
    registrar.Parameter("minimum_comparable_partition_share", &TThis::MinimumComparablePartitionShare)
        .Default(0.75)
        .GreaterThan(0.0)
        .LessThanOrEqual(1.0);
    registrar.Parameter("minimum_exploration_load_share", &TThis::MinimumExplorationLoadShare)
        .Default(0.75)
        .InRange(0.0, 1.0);
    registrar.Parameter("maximum_output_waiting_share", &TThis::MaximumOutputWaitingShare)
        .Default(0.25)
        .GreaterThan(0.0)
        .LessThanOrEqual(1.0);
    registrar.Parameter("minimum_growth_factor", &TThis::MinimumGrowthFactor)
        .Default(1.5)
        .GreaterThan(1.0);
    registrar.Parameter("maximum_steady_growth_factor", &TThis::MaximumSteadyGrowthFactor)
        .Default(4.0)
        .GreaterThan(1.0);
    registrar.Parameter("maximum_catch_up_growth_factor", &TThis::MaximumCatchUpGrowthFactor)
        .Default(2.0)
        .GreaterThan(1.0);
    registrar.Parameter("minimum_scaling_effectiveness", &TThis::MinimumScalingEffectiveness)
        .Default(0.1)
        .InRange(0.0, 1.0);
    registrar.Parameter("scale_down_tolerance", &TThis::ScaleDownTolerance)
        .Default(0.1)
        .InRange(0.0, 1.0);
    registrar.Parameter("maximum_scale_down_factor", &TThis::MaximumScaleDownFactor)
        .Default(2)
        .GreaterThanOrEqual(2);
    registrar.Parameter("retry_warmup_factor", &TThis::RetryWarmupFactor)
        .Default(2)
        .GreaterThanOrEqual(2);

    registrar.Postprocessor([] (TThis* spec) {
        THROW_ERROR_EXCEPTION_IF(
            spec->MinimumGrowthFactor > spec->MaximumCatchUpGrowthFactor ||
                spec->MaximumCatchUpGrowthFactor > spec->MaximumSteadyGrowthFactor,
            "Throughput growth factors must satisfy minimum_growth_factor <= maximum_catch_up_growth_factor <= maximum_steady_growth_factor")
            .With("minimum_growth_factor", spec->MinimumGrowthFactor)
            .With("maximum_catch_up_growth_factor", spec->MaximumCatchUpGrowthFactor)
            .With("maximum_steady_growth_factor", spec->MaximumSteadyGrowthFactor);
    });
}

////////////////////////////////////////////////////////////////////////////////

void TDynamicPartitioningCoordinatorSpec::Register(TRegistrar registrar)
{
    registrar.Parameter("enable_throughput_autoscaler", &TThis::EnableThroughputAutoscaler)
        .Default(false);
    registrar.Parameter("throughput", &TThis::Throughput)
        .DefaultNew();
}

////////////////////////////////////////////////////////////////////////////////

void TDynamicFailureHandlerSpec::Register(TRegistrar registrar)
{
    registrar.Parameter("repaired_messages_poll_period", &TThis::RepairedMessagesPollPeriod)
        .Default(TDuration::Minutes(1))
        .GreaterThan(TDuration::Zero());
    registrar.Parameter("repaired_messages_max_rows_per_read", &TThis::RepairedMessagesMaxRowsPerRead)
        .Default(1)
        .GreaterThan(0);
}

////////////////////////////////////////////////////////////////////////////////

void TDynamicPipelineSpec::Register(TRegistrar registrar)
{
    // Keep unrecognized fields so they survive the round-trip through the struct;
    // they are surfaced as warnings by ValidateSpecs instead of being silently dropped.
    registrar.UnrecognizedStrategy(EUnrecognizedStrategy::KeepRecursive);

    registrar.Parameter("target_state", &TThis::TargetState)
        .Default(EPipelineState::Unknown);

    registrar.Parameter("computations", &TThis::Computations)
        .Default();
    registrar.Parameter("resources", &TThis::Resources)
        .Default();
    registrar.Parameter("throttlers", &TThis::Throttlers)
        .DefaultCtor([] {
            return THashMap<TThrottlerId, TDynamicThrottlerSpecPtr>{
                {FailedMessagesThrottlerId, CreateDefaultFailedMessagesThrottlerSpec()},
            };
        });

    registrar.Parameter("failure_handler", &TThis::FailureHandler)
        .DefaultNew();

    registrar.Parameter("job_manager", &TThis::JobManager)
        .DefaultNew();

    registrar.Parameter("message_distributor", &TThis::MessageDistributor)
        .DefaultNew();

    registrar.Parameter("job_tracker", &TThis::JobTracker)
        .DefaultNew();

    registrar.Parameter("controller_connector", &TThis::ControllerConnector)
        .DefaultNew();

    registrar.Parameter("singletons", &TThis::Singletons)
        .DefaultNew();

    registrar.Parameter("enable_mermaid_graph_describe", &TThis::EnableMermaidGraphDescribe)
        .Default(false);

    registrar.Parameter("enable_united_stream_metrics", &TThis::EnableUnitedStreamMetrics)
        .Default(true);

    registrar.Parameter("flow_view_cache_codec", &TThis::FlowViewCacheCodec)
        .Default(NCompression::ECodec::Zstd_2);

    registrar.Postprocessor([] (TThis* spec) {
        ValidateThrottlerIds(spec);
    });
}

////////////////////////////////////////////////////////////////////////////////

namespace {

DEFINE_ENUM(EStreamColor,
    ((White)  (0))
    ((Gray)   (1))
    ((Black)  (2))
);

void ValidateIsDirectedAcyclicGraph(
    const TStreamId& streamId,
    const THashMap<TStreamId, std::vector<TStreamId>>& outputStreams,
    THashMap<TStreamId, EStreamColor>& colors)
{
    colors[streamId] = EStreamColor::Gray;
    for (const auto& outputStreamId : GetOrCrash(outputStreams, streamId)) {
        switch (colors[outputStreamId]) {
            case EStreamColor::White:
                ValidateIsDirectedAcyclicGraph(outputStreamId, outputStreams, colors);
                break;
            case EStreamColor::Gray:
                THROW_ERROR_EXCEPTION("Stream graph should be acyclic. Cycle found around the edge %Qv => %Qv",
                    streamId,
                    outputStreamId);
                break;
            case EStreamColor::Black:
                break;
        }
    }
    colors[streamId] = EStreamColor::Black;
}

} // namespace

THashMap<TStreamId, std::vector<TStreamId>> BuildStreamGraph(const TPipelineSpecPtr& spec, bool addReadDelayEdges)
{
    THashMap<TStreamId, std::vector<TStreamId>> streamGraph;
    for (const auto& [computationId, computationSpec] : spec->Computations) {
        for (const auto& localStreamId : Concatenate(computationSpec->InputStreamIds, GetKeys(computationSpec->SourceStreams))) {
            streamGraph.try_emplace(MakeGlobalStreamId(computationId, localStreamId, computationSpec));
        }
        for (const auto& [localStreamId, localParentStreamIds] : computationSpec->StreamsDependency) {
            const auto streamId = MakeGlobalStreamId(computationId, localStreamId, computationSpec);
            streamGraph.try_emplace(streamId);
            for (const auto& localParentStreamId : localParentStreamIds) {
                const auto parentStreamId = MakeGlobalStreamId(computationId, localParentStreamId, computationSpec);
                if (streamId == parentStreamId && computationSpec->TimerStreams.contains(localStreamId) && computationSpec->AllowTimerSelfDependency) {
                    continue;
                }
                streamGraph[parentStreamId].push_back(streamId);
            }
        }
    }

    if (!addReadDelayEdges) {
        return streamGraph;
    }

    // Add read delay edges: blocker stream -> source stream.
    for (const auto& [computationId, computationSpec] : spec->Computations) {
        if (!computationSpec->WatermarkStrategy->WatermarkAlignment || !computationSpec->WatermarkStrategy->WatermarkAlignment->ReadDelays) {
            continue;
        }
        for (const auto& localSourceStreamId : GetKeys(computationSpec->SourceStreams)) {
            const auto sourceStreamId = MakeGlobalStreamId(computationId, localSourceStreamId, computationSpec);
            for (const auto& [blockerStreamId, delay] : *computationSpec->WatermarkStrategy->WatermarkAlignment->ReadDelays) {
                THROW_ERROR_EXCEPTION_UNLESS(streamGraph.contains(blockerStreamId), "Blocker stream %Qv not found", blockerStreamId);
                YT_ASSERT(streamGraph.contains(sourceStreamId)); // It is ensured in first part of this function.
                streamGraph[blockerStreamId].push_back(sourceStreamId);
            }
        }
    }
    return streamGraph;
}

void ValidateIsDirectedAcyclicGraph(const THashMap<TStreamId, std::vector<TStreamId>>& streamGraph)
{
    THashMap<TStreamId, EStreamColor> colors;
    for (const auto& streamId : GetKeys(streamGraph)) {
        if (colors[streamId] == EStreamColor::White) {
            ValidateIsDirectedAcyclicGraph(streamId, streamGraph, colors);
        }
    }
}

namespace {

std::vector<TYTPathClaim> CollectAllYTPathClaims(const TPipelineSpecPtr& spec, const std::optional<std::string>& pipelineCluster)
{
    std::vector<TYTPathClaim> allClaims;

    auto sortedComputationIds = GetKeys(spec->Computations);
    Sort(sortedComputationIds);
    for (const auto& computationId : sortedComputationIds) {
        const auto& computationSpec = GetOrCrash(spec->Computations, computationId);

        auto collect = [&] (
            TStringBuf kind,
            const auto& name,
            const TYsonStructPtr& parameters) {
            std::vector<TYTPathClaim> claims;
            try {
                claims = TRegistry::Get()->CollectYTPathClaims(parameters, pipelineCluster);
            } catch (const std::exception& ex) {
                THROW_ERROR_EXCEPTION(ex)
                    .With("computation_id", computationId)
                    .With(TString(kind), name);
            }
            for (auto& claim : claims) {
                claim.Origin = Format("computation %Qv / %v %Qv / parameter %Qv",
                    computationId,
                    kind,
                    name,
                    claim.ParameterKey);
                allClaims.push_back(std::move(claim));
            }
        };

        collect("computation", computationId, TRegistry::Get()->ParseComputationParameters(computationSpec));

        auto sortedSources = GetKeys(computationSpec->SourceStreams);
        Sort(sortedSources);
        for (const auto& name : sortedSources) {
            const auto& sourceSpec = GetOrCrash(computationSpec->SourceStreams, name);
            collect("source_stream", name, TRegistry::Get()->ParseSourceParameters(sourceSpec));
        }

        auto sortedSinks = GetKeys(computationSpec->Sinks);
        Sort(sortedSinks);
        for (const auto& name : sortedSinks) {
            const auto& sinkSpec = GetOrCrash(computationSpec->Sinks, name);
            collect("sink", name, TRegistry::Get()->ParseSinkParameters(sinkSpec));
        }

        auto sortedManagers = GetKeys(computationSpec->ExternalStateManagers);
        Sort(sortedManagers);
        for (const auto& name : sortedManagers) {
            const auto& managerSpec = GetOrCrash(computationSpec->ExternalStateManagers, name);
            collect("external_state_manager", name, TRegistry::Get()->ParseExternalStateManagerParameters(managerSpec));
        }

        auto sortedJoiners = GetKeys(computationSpec->ExternalStateJoiners);
        Sort(sortedJoiners);
        for (const auto& name : sortedJoiners) {
            const auto& joinerSpec = GetOrCrash(computationSpec->ExternalStateJoiners, name);
            collect("external_state_joiner", name, TRegistry::Get()->ParseExternalStateJoinerParameters(joinerSpec));
        }
    }

    return allClaims;
}

void CollectAndValidateYTPaths(const TPipelineSpecPtr& spec, const std::optional<std::string>& pipelineCluster)
{
    auto allClaims = CollectAllYTPathClaims(spec, pipelineCluster);

    struct TGroup
    {
        const TYTPathClaim* FirstWriter = nullptr;
        const TYTPathClaim* FirstExclusive = nullptr;
    };

    THashMap<std::pair<std::string, NYPath::TYPath>, TGroup> groups;
    for (const auto& claim : allClaims) {
        if (claim.Ownership == EYTPathOwnership::ReadOnly) {
            continue;
        }
        auto& group = groups[std::pair(claim.Cluster, claim.Path)];
        bool isExclusive = claim.Ownership == EYTPathOwnership::ExclusiveWrite;
        if ((isExclusive && group.FirstWriter) || group.FirstExclusive) {
            const auto& other = group.FirstExclusive ? *group.FirstExclusive : *group.FirstWriter;
            THROW_ERROR_EXCEPTION(
                "YT path %v on cluster %Qv is claimed for writing by %v and %v; "
                "an exclusive writer cannot coexist with any other writer",
                claim.Path,
                claim.Cluster,
                other.Origin,
                claim.Origin);
        }
        if (isExclusive && !group.FirstExclusive) {
            group.FirstExclusive = &claim;
        }
        if (!group.FirstWriter) {
            group.FirstWriter = &claim;
        }
    }
}

void ValidateControllerResourceFileProviders(const TPipelineSpecPtr& spec)
{
    for (const auto& resourceId : GetControllerResourceIds(spec)) {
        const auto& resourceSpec = GetOrCrash(spec->Resources, resourceId);
        THROW_ERROR_EXCEPTION_IF(
            !resourceSpec->FileProviders.empty(),
            "File-provider-backed resource %Qv cannot be loaded on the controller; "
            "named file providers are worker-only",
            resourceId);
    }
}

//! Throws if a swift timer stream shares its timer group: pausing the stream would hold back the whole group.
void ValidateSwiftTimerStreamGroups(const TComputationId& computationId, const TComputationSpec& computationSpec)
{
    const auto& timerStreams = computationSpec.TimerStreams;
    bool hasSwiftStreams = std::ranges::any_of(timerStreams, [] (const auto& pair) {
        return pair.second->Swift;
    });
    if (!hasSwiftStreams) {
        return;
    }
    for (auto& group : BuildTimerStreamGroups(BuildTimerTriggerConditions(timerStreams, computationSpec.StreamsDependency))) {
        if (std::ssize(group) == 1) {
            continue;
        }
        std::ranges::sort(group);
        for (const auto& streamId : group) {
            THROW_ERROR_EXCEPTION_IF(GetOrCrash(timerStreams, streamId)->Swift,
                "Swift timer stream %Qv of computation %Qv shares its timer group %v with other timer streams; "
                "a swift stream must not share its time type and watermark inputs, and all current time streams "
                "form one group",
                streamId,
                computationId,
                group);
        }
    }
}

} // namespace

THashSet<TResourceId> GetControllerResourceIds(const TPipelineSpecPtr& spec)
{
    THashSet<TResourceId> visited;
    std::vector<TResourceId> pending;
    for (const auto& [_, computationSpec] : spec->Computations) {
        for (const auto& [resourceId, description] : computationSpec->RequiredResourceIds) {
            if (description->Controller) {
                pending.push_back(resourceId);
            }
        }
    }

    while (!pending.empty()) {
        auto resourceId = pending.back();
        pending.pop_back();
        auto resourceIt = spec->Resources.find(resourceId);
        if (resourceIt == spec->Resources.end() || !visited.insert(resourceId).second) {
            continue;
        }
        const auto& resourceSpec = resourceIt->second;
        for (const auto& [dependencyId, _] : resourceSpec->Dependencies) {
            pending.push_back(dependencyId);
        }
    }
    return visited;
}

std::vector<TYTPathClaim> CollectPipelineYTPaths(const TPipelineSpecPtr& spec)
{
    auto claims = CollectAllYTPathClaims(spec, /*pipelineCluster*/ std::nullopt);
    SortBy(claims, [] (const TYTPathClaim& claim) {
        return std::tuple(claim.Cluster, claim.Path, claim.Ownership);
    });
    claims.erase(
        std::unique(
            claims.begin(),
            claims.end(),
            [] (const TYTPathClaim& lhs, const TYTPathClaim& rhs) {
                return lhs.Cluster == rhs.Cluster &&
                    lhs.Path == rhs.Path &&
                    lhs.Ownership == rhs.Ownership;
            }),
        claims.end());
    return claims;
}

////////////////////////////////////////////////////////////////////////////////

void ValidatePipelineSpec(
    const TPipelineSpecPtr& spec,
    const TSpecValidationContext& context)
{
    ValidatePipelineDeclarationIds(spec.Get());

    ValidateControllerResourceFileProviders(spec);

    for (const auto& [streamId, streamSpec] : spec->Streams) {
        try {
            ValidateStreamSchema(*streamSpec->Schema);
            TRegistry::Get()->ValidateStreamSpec(streamSpec);
        } catch (const std::exception& ex) {
            THROW_ERROR_EXCEPTION(ex)
                .With("stream_id", streamId);
        }
    }

    // Validate computation specs.
    for (const auto& [computationId, computationSpec] : spec->Computations) {
        try {
            THROW_ERROR_EXCEPTION_IF(
                computationSpec->SourceStreams.empty() &&
                    computationSpec->WatermarkStrategy &&
                    computationSpec->WatermarkStrategy->WatermarkGenerator,
                "\"watermark_generator\" requires at least one source stream");

            ValidateGroupBySchema(computationSpec->GroupBySchema, context.ColumnEvaluatorCache);
            if (!computationSpec->KeyVisitorStreams.empty()) {
                const auto& columns = computationSpec->GroupBySchema->Columns();
                if (columns.empty() ||
                    columns[0].GetWireType() != NTableClient::EValueType::Uint64)
                {
                    THROW_ERROR_EXCEPTION(
                        "Computations using key_visitor_streams must have group_by_schema "
                        "with Uint64 as the first column (used as bucket hash)");
                }
                for (const auto& [streamId, streamSpec] : computationSpec->KeyVisitorStreams) {
                    if (streamSpec->TimeFilter) {
                        auto condition = BuildTimerTriggerCondition(*streamSpec->TimeFilter, {});
                        for (const auto& [watchedStreamId, delay] : condition.StreamsWithDelays) {
                            if (!computationSpec->InputStreamIds.contains(watchedStreamId) &&
                                !computationSpec->SourceStreams.contains(watchedStreamId))
                            {
                                THROW_ERROR_EXCEPTION("key_visitor_streams[%Qv].time_filter references %Qv, which is not an input or source stream of the computation",
                                    streamId,
                                    watchedStreamId);
                            }
                        }
                    }
                    if (streamSpec->Names) {
                        for (const auto& name : *streamSpec->Names) {
                            try {
                                ValidateStateName(name);
                            } catch (const std::exception& ex) {
                                THROW_ERROR_EXCEPTION(ex)
                                    .With("key_visitor_stream", streamId);
                            }
                        }
                    }
                    if (streamSpec->ExternalNames) {
                        for (const auto& name : *streamSpec->ExternalNames) {
                            try {
                                ValidateStateName(name);
                            } catch (const std::exception& ex) {
                                THROW_ERROR_EXCEPTION(ex)
                                    .With("key_visitor_stream", streamId);
                            }
                            if (!computationSpec->ExternalStateManagers.contains(name) &&
                                !computationSpec->ExternalStateJoiners.contains(name))
                            {
                                THROW_ERROR_EXCEPTION(
                                    "key_visitor_streams[%Qv].external_names references "
                                    "unknown external state manager or joiner %Qv",
                                    streamId,
                                    name);
                            }
                        }
                    }
                    if (streamSpec->WeakExternalNames) {
                        for (const auto& name : *streamSpec->WeakExternalNames) {
                            try {
                                ValidateStateName(name);
                            } catch (const std::exception& ex) {
                                THROW_ERROR_EXCEPTION(ex)
                                    .With("key_visitor_stream", streamId);
                            }
                            auto joinerIt = computationSpec->ExternalStateJoiners.find(name);
                            if (joinerIt == computationSpec->ExternalStateJoiners.end()) {
                                THROW_ERROR_EXCEPTION(
                                    "key_visitor_streams[%Qv].weak_external_names references "
                                    "unknown external state joiner %Qv",
                                    streamId,
                                    name);
                            }
                            // Only a sequential (visitor-driven) joiner is read in step with the
                            // sweep; a lookup joiner is fed per visit and has nothing to list.
                            const auto& className = joinerIt->second->ExternalStateJoinerClassName;
                            if (!TRegistry::Get()->IsExternalStateJoinerVisitorDriven(className)) {
                                THROW_ERROR_EXCEPTION(
                                    "key_visitor_streams[%Qv].weak_external_names references "
                                    "joiner %Qv of class %Qv, which is not a registered "
                                    "visitor-driven joiner class",
                                    streamId,
                                    name,
                                    className);
                            }
                            if (streamSpec->ExternalNames && streamSpec->ExternalNames->contains(name)) {
                                THROW_ERROR_EXCEPTION(
                                    "key_visitor_streams[%Qv] lists joiner %Qv in both "
                                    "external_names and weak_external_names",
                                    streamId,
                                    name);
                            }
                        }
                    }
                    if (streamSpec->UpstreamStreams) {
                        for (const auto& upstreamStreamId : *streamSpec->UpstreamStreams) {
                            if (!computationSpec->InputStreamIds.contains(upstreamStreamId) &&
                                !computationSpec->SourceStreams.contains(upstreamStreamId))
                            {
                                THROW_ERROR_EXCEPTION(
                                    "key_visitor_streams[%Qv].upstream_streams references %Qv, "
                                    "which is not an input or source stream of the computation",
                                    streamId,
                                    upstreamStreamId);
                            }
                        }
                    }
                }
            }

            for (const auto& [streamId, priority] : computationSpec->InputOrdering->StreamPriorities) {
                THROW_ERROR_EXCEPTION_UNLESS(computationSpec->InputStreamIds.contains(streamId), "input_ordering.stream_priorities references %Qv, which is not an input stream of the computation", streamId);
                THROW_ERROR_EXCEPTION_UNLESS(priority >= -MaxStreamPriority && priority <= MaxStreamPriority, "input_ordering.stream_priorities[%Qv] = %v is out of range [%v, %v]", streamId, priority, -MaxStreamPriority, MaxStreamPriority);
            }

            for (const auto& [streamId, delay] : computationSpec->InputOrdering->StreamDelays) {
                THROW_ERROR_EXCEPTION_IF(delay > MaxStreamDelay, "input_ordering.stream_delays[%Qv] = %v exceeds the maximum of %v", streamId, delay, MaxStreamDelay);
            }

            TRegistry::Get()->ValidateComputationSpec(computationSpec, context);
            for (const auto& [streamId, timerSpec] : computationSpec->TimerStreams) {
                if (!timerSpec->Swift) {
                    continue;
                }
                THROW_ERROR_EXCEPTION_IF(timerSpec->DeduplicateEqualTimestamps,
                    "Swift timer stream %Qv of computation %Qv requires disabled \"deduplicate_equal_timestamps\"",
                    streamId,
                    computationId);
                THROW_ERROR_EXCEPTION_IF(computationSpec->TimerStoreBackend == ETimerStoreBackend::Paged,
                    "Swift timer stream %Qv of computation %Qv is not supported by \"timer_store_backend\" = \"paged\"",
                    streamId,
                    computationId);
            }
            ValidateSwiftTimerStreamGroups(computationId, *computationSpec);
            if (computationSpec->ProcessingFunction == ProcessFunctionGraphFunctionName) {
                ValidateProcessFunctionGraphComputation(spec, computationId, computationSpec);
            }

            if (computationSpec->TimerStoreBackend == ETimerStoreBackend::Paged &&
                !computationSpec->TimerStreams.empty() &&
                ResolveTimerEventOrdering(computationSpec))
            {
                THROW_ERROR_EXCEPTION(
                    "\"timer_store_backend\" = \"paged\" does not support \"watermark_percentile\" below %v yet",
                    PreciseWatermarkPercentile);
            }

            if (ResolveUseCompactInputMessages(computationSpec) &&
                computationSpec->ExperimentalEnableNonUintKey.value_or(TComputationSpec::ExperimentalEnableNonUintKeyDefault))
            {
                THROW_ERROR_EXCEPTION(
                    "\"use_compact_input_messages\" cannot be enabled while "
                    "\"experimental_enable_non_uint_key\" is set: compact deduplication keys on the uint64 hash "
                    "and require the full key otherwise");
            }

            if (computationSpec->InputDeduplication != EInputDeduplication::InputMessages) {
                THROW_ERROR_EXCEPTION_UNLESS(
                    TRegistry::Get()->SupportsFrontierDeduplication(computationSpec->ComputationClassName),
                    "\"input_deduplication\" = %Qlv requires a transform computation, but computation %Qv has class %Qv",
                    computationSpec->InputDeduplication,
                    computationId,
                    computationSpec->ComputationClassName);
            }

            auto validateExternalStateKey = [] (TStringBuf kind, const TStateName& name) {
                try {
                    ValidateStateName(name);
                } catch (const std::exception& ex) {
                    THROW_ERROR_EXCEPTION("Invalid %v key %Qv: state names must start with \"/\"",
                        kind,
                        name)
                        .With(ex);
                }
            };
            for (const auto& name : GetKeys(computationSpec->ExternalStateManagers)) {
                validateExternalStateKey("external_state_managers", name);
                const auto& manager =
                    GetOrCrash(computationSpec->ExternalStateManagers, name);
                TStringBuf className = manager->ExternalStateManagerClassName;
                if (className == SimpleExternalStateManagerClassName) {
                    auto evaluation =
                        BuildGroupByEvaluationSchema(computationSpec->GroupBySchema);

                    if (!evaluation.MessageMetaColumnIndices.empty()) {
                        constexpr TStringBuf ErrorFormat =
                            "Simple external state manager %Qv does not support virtual "
                            "message metadata in \"group_by_schema\" expressions";

                        THROW_ERROR_EXCEPTION(ErrorFormat,
                            name);
                    }
                }
            }
            for (const auto& [name, joinerSpec] : computationSpec->ExternalStateJoiners) {
                validateExternalStateKey("external_state_joiners", name);
                if (joinerSpec->JoinOn->KeySchemaOverride) {
                    try {
                        ValidateSchemaExpressions(joinerSpec->JoinOn->KeySchemaOverride, context.ColumnEvaluatorCache);
                    } catch (const std::exception& ex) {
                        THROW_ERROR_EXCEPTION(
                            "Invalid \"key_schema_override\" of external state joiner %Qv",
                            name)
                            .With(ex);
                    }
                }
            }
            for (const auto& [name, joinerSpec] : computationSpec->StateJoiners) {
                validateExternalStateKey("state_joiners", name);
                try {
                    ValidateStateName(joinerSpec->StateName);
                } catch (const std::exception& ex) {
                    THROW_ERROR_EXCEPTION("Invalid \"state_name\" of state joiner %Qv", name)
                        .With(ex);
                }
                if (joinerSpec->JoinOn->KeySchemaOverride) {
                    try {
                        ValidateSchemaExpressions(joinerSpec->JoinOn->KeySchemaOverride, context.ColumnEvaluatorCache);
                    } catch (const std::exception& ex) {
                        THROW_ERROR_EXCEPTION(
                            "Invalid \"key_schema_override\" of state joiner %Qv",
                            name)
                            .With(ex);
                    }
                }
                // The joiner reads the target computation's state keyed by its group-by key, so the
                // key it computes (``key_schema_override``, or its own group-by key) must yield the
                // full target key with matching column types. Names and expressions may differ.
                auto targetIt = spec->Computations.find(joinerSpec->ComputationId);
                if (targetIt == spec->Computations.end()) {
                    THROW_ERROR_EXCEPTION("State joiner %Qv references unknown computation %Qv",
                        name,
                        joinerSpec->ComputationId);
                }
                const auto& targetKeySchema = targetIt->second->GroupBySchema;
                const auto& joinerKeySchema = joinerSpec->JoinOn->KeySchemaOverride
                    ? joinerSpec->JoinOn->KeySchemaOverride
                    : computationSpec->GroupBySchema;
                if (joinerKeySchema->GetColumnCount() != targetKeySchema->GetColumnCount()) {
                    THROW_ERROR_EXCEPTION(
                        "State joiner %Qv key has %v columns but the group-by key of target computation "
                        "%Qv has %v",
                        name,
                        joinerKeySchema->GetColumnCount(),
                        joinerSpec->ComputationId,
                        targetKeySchema->GetColumnCount());
                }
                for (int i = 0; i < joinerKeySchema->GetColumnCount(); ++i) {
                    const auto& joinerType = *MakeOptionalIfNot(joinerKeySchema->Columns()[i].LogicalType());
                    const auto& targetType = *MakeOptionalIfNot(targetKeySchema->Columns()[i].LogicalType());
                    if (joinerType != targetType) {
                        THROW_ERROR_EXCEPTION(
                            "State joiner %Qv key column %v has type %v but the group-by key of target "
                            "computation %Qv has type %v",
                            name,
                            i,
                            joinerType,
                            joinerSpec->ComputationId,
                            targetType);
                    }
                }
            }
        } catch (const std::exception& ex) {
            THROW_ERROR_EXCEPTION(ex)
                .With("computation_id", computationId);
        }
    }

    THashMap<TStreamId, TComputationId> streamProducers;
    auto publicStreamIds = GetKeys(spec->Streams);
    THashSet<TStreamId> globalStreamIds(publicStreamIds.begin(), publicStreamIds.end());

    // Fill stream producers.
    for (const auto& [computationId, computationSpec] : spec->Computations) {
        THashSet<TStreamId> sourceStreamIds;
        for (const auto& streamId : GetKeys(computationSpec->SourceStreams)) {
            sourceStreamIds.insert(streamId);
        }
        THashSet<TStreamId> timerStreamIds;
        for (const auto& streamId : GetKeys(computationSpec->TimerStreams)) {
            timerStreamIds.insert(streamId);
        }
        THashSet<TStreamId> keyVisitorStreamIds;
        for (const auto& streamId : GetKeys(computationSpec->KeyVisitorStreams)) {
            keyVisitorStreamIds.insert(streamId);
        }
        // Check local uniqueness.
        THashSet<TStreamId> localStreamIds;
        for (const auto& streamId : Concatenate(
            computationSpec->InputStreamIds,
            sourceStreamIds,
            timerStreamIds,
            keyVisitorStreamIds,
            computationSpec->OutputStreamIds))
        {
            if (!localStreamIds.insert(streamId).second) {
                THROW_ERROR_EXCEPTION("Stream %Qv is registered twice in computation %Qv",
                    streamId,
                    computationId);
            }
        }

        for (const auto& streamId : Concatenate(sourceStreamIds, timerStreamIds, keyVisitorStreamIds)) {
            auto globalStreamId = MakeGlobalStreamId(computationId, streamId, computationSpec);
            if (!globalStreamIds.insert(globalStreamId).second) {
                THROW_ERROR_EXCEPTION(
                    "Global stream id %Qv of stream %Qv in computation %Qv is registered twice",
                    globalStreamId,
                    streamId,
                    computationId);
            }
        }

        // Check stream spec existence.
        for (const auto& streamId : Concatenate(computationSpec->InputStreamIds, computationSpec->OutputStreamIds)) {
            if (!spec->Streams.contains(streamId)) {
                THROW_ERROR_EXCEPTION("Stream %Qv in computation %Qv is not registered in \"streams\"",
                    streamId,
                    computationId);
            }
        }
        for (const auto& [sinkId, sinkSpec] : computationSpec->Sinks) {
            for (const auto& streamId : sinkSpec->InputStreamIds) {
                if (!computationSpec->OutputStreamIds.contains(streamId)) {
                    THROW_ERROR_EXCEPTION("Input stream %Qv of sink %Qv in computation %Qv is not an output stream of this computation",
                        streamId,
                        sinkId,
                        computationId);
                }
            }
        }
        for (const auto& streamId : timerStreamIds) {
            if (spec->Streams.contains(streamId)) {
                THROW_ERROR_EXCEPTION("Timer stream %Qv of computation %Qv should not be registered in \"streams\"",
                    streamId,
                    computationId);
            }
        }
        for (const auto& streamId : keyVisitorStreamIds) {
            if (spec->Streams.contains(streamId)) {
                THROW_ERROR_EXCEPTION("Stream %Qv is a key_visitor_streams entry of computation %Qv and must not be registered in \"streams\"",
                    streamId,
                    computationId);
            }
        }

        // Check global uniqueness.
        for (const auto& streamId : computationSpec->OutputStreamIds) {
            if (!streamProducers.emplace(streamId, computationId).second) {
                THROW_ERROR_EXCEPTION("Stream %Qv is registered both in computation %Qv and %Qv",
                    streamId,
                    computationId,
                    streamProducers[streamId]);
            }
        }

        // Check grouping.
        for (const auto& streamId : computationSpec->InputStreamIds) {
            auto streamSpec = GetOrCrash(spec->Streams, streamId);
            try {
                ValidateIsGroupable(*streamSpec->Schema, *computationSpec->GroupBySchema);
            } catch (const std::exception& ex) {
                THROW_ERROR_EXCEPTION(ex)
                    .With("computation_id", computationId)
                    .With("stream_id", streamId);
            }
        }

        // Check joiner stream filters (shared by external and internal-state joiners).
        THashSet<TStreamId> inputStreamSet(
            computationSpec->InputStreamIds.begin(),
            computationSpec->InputStreamIds.end());
        auto validateJoinerStreams = [&] (TStringBuf kind, const TStateName& joinerName, const TStateJoinSpecPtr& joinOn) {
            if (joinOn->KeySchemaOverride) {
                for (const auto& streamId : GetKeys(computationSpec->KeyVisitorStreams)) {
                    if (joinOn->KeyProviderStreams && !joinOn->KeyProviderStreams->contains(streamId)) {
                        continue;
                    }
                    THROW_ERROR_EXCEPTION(
                        "%v %Qv of computation %Qv sets \"key_schema_override\", but key visitor "
                        "stream %Qv would feed it group-by keys; exclude the stream via "
                        "\"key_provider_streams\"",
                        kind,
                        joinerName,
                        computationId,
                        streamId);
                }
            }
            if (!joinOn->KeyProviderStreams) {
                return;
            }
            for (const auto& streamId : *joinOn->KeyProviderStreams) {
                if (computationSpec->OutputStreamIds.contains(streamId)) {
                    THROW_ERROR_EXCEPTION(
                        "%v %Qv references output stream %Qv "
                        "of computation %Qv in \"key_provider_streams\"",
                        kind,
                        joinerName,
                        streamId,
                        computationId);
                }
                if (!localStreamIds.contains(streamId)) {
                    THROW_ERROR_EXCEPTION(
                        "%v %Qv references unknown stream %Qv "
                        "in \"key_provider_streams\" (must be an input, source or "
                        "timer stream of computation %Qv)",
                        kind,
                        joinerName,
                        streamId,
                        computationId);
                }
                if (!joinOn->KeySchemaOverride) {
                    continue;
                }
                if (inputStreamSet.contains(streamId)) {
                    auto streamSpec = GetOrCrash(spec->Streams, streamId);
                    try {
                        ValidateIsGroupable(*streamSpec->Schema, *joinOn->KeySchemaOverride);
                    } catch (const std::exception& ex) {
                        THROW_ERROR_EXCEPTION(
                            "%v %Qv: input stream %Qv is not "
                            "groupable into key_schema_override",
                            kind,
                            joinerName,
                            streamId)
                            .With("computation_id", computationId)
                            .With(ex);
                    }
                } else if (timerStreamIds.contains(streamId)) {
                    try {
                        ValidateIsGroupable(*computationSpec->GroupBySchema, *joinOn->KeySchemaOverride);
                    } catch (const std::exception& ex) {
                        THROW_ERROR_EXCEPTION(
                            "%v %Qv: timer stream %Qv key (= group-by) "
                            "is not groupable into key_schema_override",
                            kind,
                            joinerName,
                            streamId)
                            .With("computation_id", computationId)
                            .With(ex);
                    }
                }
                // source_stream: silently allowed — the source schema is not materialized
                // at validation time; #ConvertPayloadToNewSchema() will surface a runtime
                // error if the actual payload schema lacks the override columns.
            }
        };
        for (const auto& [joinerName, joinerSpec] : computationSpec->ExternalStateJoiners) {
            validateJoinerStreams("External state joiner", joinerName, joinerSpec->JoinOn);
        }
        for (const auto& [joinerName, joinerSpec] : computationSpec->StateJoiners) {
            validateJoinerStreams("State joiner", joinerName, joinerSpec->JoinOn);
        }

        // Check stream dependency.
        for (const auto& streamId : Concatenate(computationSpec->InputStreamIds, sourceStreamIds)) {
            if (computationSpec->StreamsDependency.contains(streamId)) {
                THROW_ERROR_EXCEPTION("Stream %Qv in computation %Qv could not be registered in \"streams_dependency\" as a key",
                    streamId,
                    computationId);
            }
        }
        for (const auto& streamId : Concatenate(timerStreamIds, computationSpec->OutputStreamIds)) {
            if (!computationSpec->StreamsDependency.contains(streamId)) {
                THROW_ERROR_EXCEPTION("Stream %Qv in computation %Qv should be registered in \"streams_dependency\" as a key",
                    streamId,
                    computationId);
            }
        }

        for (const auto& [streamId, parentStreamIds] : computationSpec->StreamsDependency) {
            if (!timerStreamIds.contains(streamId) &&
                !keyVisitorStreamIds.contains(streamId) &&
                !computationSpec->OutputStreamIds.contains(streamId))
            {
                THROW_ERROR_EXCEPTION("Unknown stream %Qv in computation %Qv in \"streams_dependency\"",
                    streamId,
                    computationId);
            }
            for (const auto& parentStreamId : parentStreamIds) {
                if (!localStreamIds.contains(parentStreamId)) {
                    THROW_ERROR_EXCEPTION("Unknown stream %Qv in computation %Qv in \"streams_dependency\"",
                        parentStreamId,
                        computationId);
                }
                if (computationSpec->OutputStreamIds.contains(parentStreamId) && timerStreamIds.contains(streamId)) {
                    THROW_ERROR_EXCEPTION("Timer stream %Qv in computation %Qv could not depend on output stream %Qv",
                        streamId,
                        computationId,
                        parentStreamId);
                }
            }
        }

        // Check read delays.
        if (computationSpec->WatermarkStrategy &&
            computationSpec->WatermarkStrategy->WatermarkAlignment &&
            computationSpec->WatermarkStrategy->WatermarkAlignment->ReadDelays &&
            !computationSpec->WatermarkStrategy->WatermarkAlignment->ReadDelays->empty() &&
            computationSpec->SourceStreams.empty())
        {
            THROW_ERROR_EXCEPTION("Computation %Qv has non-empty \"read_delays\" but no source streams",
                computationId);
        }

        // Validate resource.
        for (const auto& resourceId : GetKeys(computationSpec->RequiredResourceIds)) {
            if (!spec->Resources.contains(resourceId)) {
                THROW_ERROR_EXCEPTION("Unknown resource %Qv required in computation %Qv",
                    resourceId,
                    computationId);
            }
        }
    }

    // Check input streams.
    for (const auto& [computationId, computationSpec] : spec->Computations) {
        for (const auto& streamId : computationSpec->InputStreamIds) {
            if (!streamProducers.contains(streamId)) {
                THROW_ERROR_EXCEPTION("Stream %Qv does not have producer in computation %Qv",
                    streamId,
                    computationId);
            }
            // Large local messages are never serialized for transfer to another computation.
            THROW_ERROR_EXCEPTION_IF(GetOrCrash(spec->Computations, GetOrCrash(streamProducers, streamId))->MaxLocalMessageByteSize,
                "Stream %Qv with large local messages cannot be consumed by computation %Qv",
                streamId,
                computationId);
        }
    }

    for (const auto& [resourceId, resourceSpec] : spec->Resources) {
        try {
            for (const auto& [fileProviderId, _] : resourceSpec->FileProviders) {
                ValidateFileProviderName(fileProviderId.Underlying());
            }
            TRegistry::Get()->ValidateResourceSpec(resourceSpec, context);
        } catch (const std::exception& ex) {
            THROW_ERROR_EXCEPTION(ex)
                .With("resource_id", resourceId);
        }
    }

    CollectAndValidateYTPaths(spec, context.PipelineCluster);

    ValidateIsDirectedAcyclicGraph(BuildStreamGraph(spec, /*addReadDelayEdges*/ true));
}

////////////////////////////////////////////////////////////////////////////////

void ValidateQuotaClassName(TStringBuf className)
{
    THROW_ERROR_EXCEPTION_IF(
        className.empty(),
        "Throttler class id must not be empty");
    THROW_ERROR_EXCEPTION_IF(
        className == DefaultQuotaClassName,
        "Throttler class id %Qv is reserved",
        DefaultQuotaClassName);
}

void ValidateQuotaClassWeight(double weight)
{
    THROW_ERROR_EXCEPTION_IF(
        !std::isfinite(weight) || weight <= 0,
        "Throttler class weight must be finite and positive, got %v",
        weight);
    // The scheduler advances virtual time by amount/weight, so a denormal
    // weight overflows it to infinity and the subsequent renormalization
    // turns every class's virtual time into NaN, silently disabling weighted
    // scheduling for the rest of the process's life.
    THROW_ERROR_EXCEPTION_IF(
        weight < MinQuotaClassWeight || weight > MaxQuotaClassWeight,
        "Throttler class weight must be within [%v, %v], got %v",
        MinQuotaClassWeight,
        MaxQuotaClassWeight,
        weight);
}

void ValidateDynamicPipelineSpec(const TDynamicPipelineSpecPtr& dynamicSpec)
{
    ValidateDynamicPipelineDeclarationIds(dynamicSpec.Get());

    for (const auto& [resourceId, resourceSpec] : dynamicSpec->Resources) {
        try {
            for (const auto& [fileProviderId, _] : resourceSpec->FileProviders) {
                ValidateFileProviderName(fileProviderId.Underlying());
            }
        } catch (const std::exception& ex) {
            THROW_ERROR_EXCEPTION(ex)
                .With("resource_id", resourceId);
        }
    }

    for (const auto& [computationId, computationSpec] : dynamicSpec->Computations) {
        auto checkThrottlerId = [&] (
            const std::optional<TThrottlerId>& throttlerId,
            const std::optional<TQuotaClassId>& classId,
            TStringBuf field,
            TStringBuf classField) {
            if (!throttlerId) {
                THROW_ERROR_EXCEPTION_IF(
                    classId.has_value(),
                    "%v is set but %v is not",
                    classField,
                    field);
                return;
            }
            if (!dynamicSpec->Throttlers.contains(*throttlerId)) {
                THROW_ERROR_EXCEPTION("Throttler %Qv referenced in %v is not declared in dynamic_spec/throttlers",
                    *throttlerId,
                    field)
                    .With("computation_id", computationId);
            }
            if (!classId || classId->Underlying() == DefaultQuotaClassName) {
                return;
            }
            const auto& throttlerSpec = GetOrCrash(dynamicSpec->Throttlers, *throttlerId);
            if (!throttlerSpec->Classes.contains(*classId)) {
                THROW_ERROR_EXCEPTION(
                    "Throttler class %Qv referenced in %v is not declared for throttler %Qv",
                    *classId,
                    classField,
                    *throttlerId)
                    .With("computation_id", computationId)
                    .With("throttler_field", field);
            }
        };
        checkThrottlerId(
            computationSpec->InputRowsThrottlerId,
            computationSpec->InputRowsThrottlerClassId,
            "input_rows_throttler_id",
            "input_rows_throttler_class_id");
        checkThrottlerId(
            computationSpec->InputBytesThrottlerId,
            computationSpec->InputBytesThrottlerClassId,
            "input_bytes_throttler_id",
            "input_bytes_throttler_class_id");

        // The two fields meter different things: one charges a message count,
        // the other a byte size. Pointing them at one throttler sums counts and
        // bytes in a single token bucket, so its limit stops meaning anything —
        // and since byte sizes dwarf counts, the row limit silently stops
        // applying. Always a configuration error.
        if (computationSpec->InputRowsThrottlerId &&
            computationSpec->InputRowsThrottlerId == computationSpec->InputBytesThrottlerId)
        {
            THROW_ERROR_EXCEPTION(
                "Throttler %Qv is referenced by both input_rows_throttler_id and "
                "input_bytes_throttler_id; a throttler meters either message count "
                "or byte size, not both",
                *computationSpec->InputRowsThrottlerId)
                .With("computation_id", computationId);
        }

        auto validateStateKey = [&] (TStringBuf field, const TStateName& name) {
            try {
                ValidateStateName(name);
            } catch (const std::exception& ex) {
                THROW_ERROR_EXCEPTION("Invalid %v key %Qv: state names must start with \"/\"",
                    field,
                    name)
                    .With("computation_id", computationId)
                    .With(ex);
            }
        };

        for (const auto& name : GetKeys(computationSpec->ExternalStateManagers)) {
            validateStateKey("external_state_managers", name);
        }
        for (const auto& name : GetKeys(computationSpec->ExternalStateJoiners)) {
            validateStateKey("external_state_joiners", name);
        }
        for (const auto& name : GetKeys(computationSpec->StateJoiners)) {
            validateStateKey("state_joiners", name);
        }

        if (computationSpec->StateManager) {
            for (const auto& name : GetKeys(computationSpec->StateManager->FormatOverrides)) {
                validateStateKey("state_manager/format_overrides", name);
            }
        }
    }

    // The ResourceQueue balancer asks for more workers below (1 - deviation) of the consumption, so
    // a deviation of one or more silently stops provisioning; the other balancers use the field as
    // a score threshold where any value is meaningful. Checked on set, not in the postprocessor: a
    // stored spec of an older release must still load on recovery.
    auto validateRebalanceTargetDeviation = [] (const TDynamicJobBalancerSpecPtr& balancerSpec, TStringBuf path) {
        if (balancerSpec->BalancerType != EJobBalancerType::ResourceQueue) {
            return;
        }
        double deviation = balancerSpec->RebalanceTargetDeviation;
        if (deviation < 0.0 || deviation >= 1.0) {
            THROW_ERROR_EXCEPTION(
                "Rebalance target deviation %v of the ResourceQueue balancer at %v must be in [0, 1)",
                deviation,
                path);
        }
    };
    if (const auto& jobManager = dynamicSpec->JobManager) {
        validateRebalanceTargetDeviation(jobManager, "job_manager");
        for (const auto& [workerGroup, groupSpec] : jobManager->WorkerGroupOverride) {
            validateRebalanceTargetDeviation(groupSpec, Format("job_manager/worker_group_override/%v", workerGroup));
        }
    }
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow
