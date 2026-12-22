#include "job_status.h"

#include "computation.h"
#include "flow_view.h"
#include "private.h"

#include <yt/yt/client/table_client/unversioned_row.h>

#include <yt/yt/core/misc/collection_helpers.h>

#include <yt/yt/core/yson/protobuf_helpers.h>
#include <yt/yt/core/yson/protobuf_interop.h>

#include <yt/yt/core/ytree/convert.h>
#include <yt/yt/core/ytree/fluent.h>
#include <yt/yt/core/ytree/ypath_client.h>

#include <library/cpp/iterator/zip.h>

#include <library/cpp/yt/coding/varint.h>

#include <google/protobuf/arena.h>

#include <algorithm>
#include <cstring>
#include <limits>
#include <utility>

namespace NYT::NFlow {

using namespace NYson;
using namespace NYTree;
using NYT::FromProto;
using NYT::ToProto;
using NYTree::Serialize;

////////////////////////////////////////////////////////////////////////////////

using TWire = NProto::TJobStatus;
using TStreamLimitMap = THashMap<TStreamId, TJobEntityLimitStatus>;
using TObservedKeyMap = THashMap<TKey, TInstant>;

static const auto& Logger = FlowStateLogger;

void ToProto(TWire::TInflightMetrics* proto, const TInflightMetrics& value)
{
    proto->set_count(value.Count);

    if (value.ByteSize) {
        proto->set_byte_size(*value.ByteSize);
    }

    if (value.LastIdleTimestamp) {
        proto->set_last_idle_timestamp(value.LastIdleTimestamp->Underlying());
    }

    if (value.IdleDuration) {
        proto->set_idle_duration(value.IdleDuration->MicroSeconds());
    }

    if (value.UnavailableTimestamp) {
        proto->set_unavailable_timestamp(value.UnavailableTimestamp->Underlying());
    }

    if (value.NewCountPerSec) {
        proto->set_new_count_per_sec(*value.NewCountPerSec);
    }

    if (value.NewBytesPerSec) {
        proto->set_new_bytes_per_sec(*value.NewBytesPerSec);
    }

    if (value.ReadyCount) {
        proto->set_ready_count(*value.ReadyCount);
    }

    if (value.ReadyByteSize) {
        proto->set_ready_byte_size(*value.ReadyByteSize);
    }

    if (value.OfferedCountPerSec) {
        proto->set_offered_count_per_sec(*value.OfferedCountPerSec);
    }

    if (value.OfferedBytesPerSec) {
        proto->set_offered_bytes_per_sec(*value.OfferedBytesPerSec);
    }

    if (value.ReadRateLimit) {
        proto->set_read_rate_limit(*value.ReadRateLimit);
    }

    if (value.ProcessedCountPerSec) {
        proto->set_processed_count_per_sec(*value.ProcessedCountPerSec);
    }

    if (value.ProcessedBytesPerSec) {
        proto->set_processed_bytes_per_sec(*value.ProcessedBytesPerSec);
    }
}

void FromProto(TInflightMetrics* value, const TWire::TInflightMetrics& proto)
{
    value->Count = proto.count();
    value->ByteSize = YT_OPTIONAL_FROM_PROTO(proto, byte_size);
    value->LastIdleTimestamp = YT_APPLY_PROTO_OPTIONAL(proto, last_idle_timestamp, TSystemTimestamp);
    value->IdleDuration = YT_APPLY_PROTO_OPTIONAL(proto, idle_duration, TDuration::MicroSeconds);
    value->UnavailableTimestamp = YT_APPLY_PROTO_OPTIONAL(proto, unavailable_timestamp, TSystemTimestamp);
    value->NewCountPerSec = YT_OPTIONAL_FROM_PROTO(proto, new_count_per_sec);
    value->NewBytesPerSec = YT_OPTIONAL_FROM_PROTO(proto, new_bytes_per_sec);
    value->ReadyCount = YT_OPTIONAL_FROM_PROTO(proto, ready_count);
    value->ReadyByteSize = YT_OPTIONAL_FROM_PROTO(proto, ready_byte_size);
    value->OfferedCountPerSec = YT_OPTIONAL_FROM_PROTO(proto, offered_count_per_sec);
    value->OfferedBytesPerSec = YT_OPTIONAL_FROM_PROTO(proto, offered_bytes_per_sec);
    value->ReadRateLimit = YT_OPTIONAL_FROM_PROTO(proto, read_rate_limit);
    value->ProcessedCountPerSec = YT_OPTIONAL_FROM_PROTO(proto, processed_count_per_sec);
    value->ProcessedBytesPerSec = YT_OPTIONAL_FROM_PROTO(proto, processed_bytes_per_sec);
}

void ToProto(TWire::TNodePerformanceMetrics* proto, const TNodePerformanceMetrics& value)
{
    if (value.CpuUsageCurrent) {
        proto->set_cpu_usage_current(*value.CpuUsageCurrent);
    }

    if (value.CpuUsage30s) {
        proto->set_cpu_usage_30s(*value.CpuUsage30s);
    }

    if (value.CpuUsage10m) {
        proto->set_cpu_usage_10m(*value.CpuUsage10m);
    }

    if (value.MemoryUsageCurrent) {
        proto->set_memory_usage_current(*value.MemoryUsageCurrent);
    }

    if (value.MemoryUsage30s) {
        proto->set_memory_usage_30s(*value.MemoryUsage30s);
    }

    if (value.MemoryUsage10m) {
        proto->set_memory_usage_10m(*value.MemoryUsage10m);
    }

    if (value.MessagesPerSecond30s) {
        proto->set_messages_per_second_30s(*value.MessagesPerSecond30s);
    }

    if (value.MessagesPerSecond10m) {
        proto->set_messages_per_second_10m(*value.MessagesPerSecond10m);
    }

    if (value.MetricsStartTime) {
        proto->set_metrics_start_time(value.MetricsStartTime->MicroSeconds());
    }

    if (value.MetricsSteadyPending) {
        proto->set_metrics_steady_pending(*value.MetricsSteadyPending);
    }

    if (value.FlowCoreVersion) {
        proto->set_flow_core_version(*value.FlowCoreVersion);
    }

    if (value.PipelineSpecVersion) {
        proto->set_pipeline_spec_version(value.PipelineSpecVersion->Underlying());
    }
}

void ToProto(TWire::TProcessingObservation* proto, const TProcessingObservation& value)
{
    proto->set_sequence(value.Sequence);
    proto->set_spec_generation(value.SpecGeneration);
    proto->set_captured_at(value.CapturedAt.MicroSeconds());
    proto->set_observation_duration(value.ObservationDuration.MicroSeconds());

    if (value.NonemptyEpochCount) {
        proto->set_nonempty_epoch_count(*value.NonemptyEpochCount);
    }

    if (value.NonemptyEpochDuration) {
        proto->set_nonempty_epoch_duration(value.NonemptyEpochDuration->MicroSeconds());
    }

    proto->set_processed_count(value.ProcessedCount);
    proto->set_processed_byte_size(value.ProcessedByteSize);
    proto->set_processing_time(value.ProcessingTime.MicroSeconds());
    proto->set_input_waiting_time(value.InputWaitingTime.MicroSeconds());
    proto->set_output_waiting_time(value.OutputWaitingTime.MicroSeconds());
    proto->set_other_waiting_time(value.OtherWaitingTime.MicroSeconds());
}

void FromProto(TProcessingObservation* value, const TWire::TProcessingObservation& proto)
{
    value->Sequence = proto.sequence();
    value->SpecGeneration = proto.spec_generation();
    value->CapturedAt = TInstant::MicroSeconds(proto.captured_at());
    value->ObservationDuration = TDuration::MicroSeconds(proto.observation_duration());
    value->NonemptyEpochCount = YT_OPTIONAL_FROM_PROTO(proto, nonempty_epoch_count);
    value->NonemptyEpochDuration = YT_APPLY_PROTO_OPTIONAL(proto, nonempty_epoch_duration, TDuration::MicroSeconds);
    value->ProcessedCount = proto.processed_count();
    value->ProcessedByteSize = proto.processed_byte_size();
    value->ProcessingTime = TDuration::MicroSeconds(proto.processing_time());
    value->InputWaitingTime = TDuration::MicroSeconds(proto.input_waiting_time());
    value->OutputWaitingTime = TDuration::MicroSeconds(proto.output_waiting_time());
    value->OtherWaitingTime = TDuration::MicroSeconds(proto.other_waiting_time());
}

void ToProto(TWire::TJobEntityLimitStatus* proto, const TJobEntityLimitStatus& value)
{
    proto->set_limit(value.Limit);
    proto->set_used(value.Used);

    if (value.Pending) {
        proto->set_pending(*value.Pending);
    }

    if (value.Demand) {
        proto->set_demand(*value.Demand);
    }

    proto->set_blocked_time_share(value.BlockedTimeShare);
}

void FromProto(TJobEntityLimitStatus* value, const TWire::TJobEntityLimitStatus& proto)
{
    value->Limit = proto.limit();
    value->Used = proto.used();
    value->Pending = YT_OPTIONAL_FROM_PROTO(proto, pending);
    value->Demand = YT_OPTIONAL_FROM_PROTO(proto, demand);
    value->BlockedTimeShare = proto.blocked_time_share();
}

template <class TStream>
void ToProto(TWire::TStream* proto, const TStream& stream)
{
    proto->set_state(static_cast<TWire::TStream::EState>(stream.State));
    proto->set_system_watermark(stream.SystemWatermark.Underlying());
    proto->set_event_watermark(stream.EventWatermark.Underlying());

    if (stream.InflightMetrics) {
        ToProto(proto->mutable_inflight_metrics(), *stream.InflightMetrics);
    }

    if (stream.MinTriggerTimestamp) {
        proto->set_min_trigger_timestamp(stream.MinTriggerTimestamp->Underlying());
    }

    if constexpr (std::is_same_v<TStream, TStreamTraverseData>) {
        proto->set_epoch(stream.Epoch);
        if (stream.ReadyWatermark) {
            proto->set_ready_watermark(stream.ReadyWatermark->Underlying());
        }
        if (stream.ReadyWatermarkUnknown) {
            proto->set_ready_watermark_unknown(true);
        }
    }
}

void FromProto(TStreamTraverseData* stream, const TWire::TStream& proto)
{
    stream->State = CheckedEnumCast<EStreamState>(static_cast<int>(proto.state()));
    stream->SystemWatermark = TSystemTimestamp(proto.system_watermark());
    stream->EventWatermark = TSystemTimestamp(proto.event_watermark());

    if (proto.has_inflight_metrics()) {
        if (!stream->InflightMetrics) {
            stream->InflightMetrics = New<TInflightMetrics>();
        }
        FromProto(stream->InflightMetrics.Get(), proto.inflight_metrics());
    } else {
        stream->InflightMetrics.Reset();
    }

    stream->MinTriggerTimestamp = YT_APPLY_PROTO_OPTIONAL(proto, min_trigger_timestamp, TSystemTimestamp);
    stream->Epoch = proto.epoch();
    stream->ReadyWatermark = YT_APPLY_PROTO_OPTIONAL(proto, ready_watermark, TSystemTimestamp);
    stream->ReadyWatermarkUnknown = proto.ready_watermark_unknown();
}

void ToProto(TWire::TInputStreamMetrics* proto, const TNodeInputStreamMetrics& value)
{
    proto->set_messages_per_second(value.MessagesPerSecond);
    proto->set_bytes_per_second(value.BytesPerSecond);

    for (const auto& [frequency, key] : value.HeavyHitters) {
        auto* entry = proto->add_heavy_hitters();
        entry->set_frequency(frequency);
        ToProto(entry->mutable_key(), key.Underlying());
    }

    for (const auto& pivot : value.Pivots) {
        ToProto(proto->add_pivots(), pivot.Underlying());
    }
}

// The table client decodes trusted rows without checking the buffer end.
TKey DecodeJobStatusKey(const TProtobufString& data)
{
    using NTableClient::EValueType;

    auto* current = data.data();
    const auto* end = current + data.size();
    auto readUint32 = [&] {
        ui32 value;
        current += ReadVarUint32(current, end, &value);
        return value;
    };
    auto readBytes = [&] (ui32 size) {
        THROW_ERROR_EXCEPTION_UNLESS(size <= static_cast<size_t>(end - current), "Truncated key in job status");

        const auto* bytes = current;
        current += size;
        return bytes;
    };

    THROW_ERROR_EXCEPTION_UNLESS(readUint32() == 0, "Invalid key version in job status");

    const auto count = CheckedIntegralCast<int>(readUint32());

    // Each column needs a distinct 16-bit ID and at least one byte each for the ID and type.
    THROW_ERROR_EXCEPTION_UNLESS(count <= std::numeric_limits<ui16>::max() + 1 && count <= (end - current) / 2,
        "Invalid column count in job status key (Count: %v)",
        count);

    NTableClient::TUnversionedRowBuilder builder(count);

    for (int index = 0; index < count; ++index) {
        NTableClient::TUnversionedValue value{};
        value.Id = CheckedIntegralCast<ui16>(readUint32());
        value.Type = CheckedEnumCast<EValueType>(readUint32());

        switch (value.Type) {
            case EValueType::Int64:
                current += ReadVarInt64(current, end, &value.Data.Int64);
                break;

            case EValueType::Uint64:
                current += ReadVarUint64(current, end, &value.Data.Uint64);
                break;

            case EValueType::Double:
                std::memcpy(&value.Data.Double, readBytes(sizeof(double)), sizeof(double));
                break;

            case EValueType::Boolean: {
                const auto byte = *readBytes(1);

                THROW_ERROR_EXCEPTION_UNLESS(byte == 0 || byte == 1, "Invalid boolean in job status key");

                value.Data.Boolean = byte != 0;
                break;
            }

            case EValueType::String:
            case EValueType::Any:
            case EValueType::Composite:
                value.Length = readUint32();
                value.Data.String = readBytes(value.Length);
                if (value.Type == EValueType::Composite) {
                    NTableClient::ValidateAnyValue(value.AsStringBuf());
                }
                break;

            case EValueType::Null:
            case EValueType::Min:
            case EValueType::Max:
                break;

            default:
                THROW_ERROR_EXCEPTION("Invalid key value type %Qlv in job status",
                    value.Type);
        }

        ValidateKeyValue(value);
        builder.AddValue(value);
    }

    THROW_ERROR_EXCEPTION_UNLESS(current == end, "Trailing data in job status key");

    return TKey(TCompactUnversionedOwningRow(builder.GetRow()));
}

void FromProto(TNodeInputStreamMetrics* value, const TWire::TInputStreamMetrics& proto)
{
    value->MessagesPerSecond = proto.messages_per_second();
    value->BytesPerSecond = proto.bytes_per_second();

    for (const auto& entry : proto.heavy_hitters()) {
        value->HeavyHitters.emplace_back(entry.frequency(), DecodeJobStatusKey(entry.key()));
    }

    for (const auto& pivot : proto.pivots()) {
        value->Pivots.push_back(DecodeJobStatusKey(pivot));
    }
}

void ToProto(TWire::TPartitionStatus* proto, const TComputationPartitionStatus& value)
{
    if (value.ComputationStatus) {
        ToProto(proto->mutable_computation_status(), ConvertToYsonString(value.ComputationStatus));
    }

    if (value.ActiveSourceStatus) {
        ToProto(proto->mutable_active_source_status(), ConvertToYsonString(*value.ActiveSourceStatus));
    }

    for (const auto& [sinkId, status] : value.SinkStatuses) {
        ToProto(&(*proto->mutable_sink_statuses())[std::string(sinkId.Underlying())], ConvertToYsonString(status));
    }
}

IMapNodePtr TryParsePartitionStatus(TStringBuf data, TStringBuf field, const TPartitionId& partitionId)
{
    try {
        THROW_ERROR_EXCEPTION_UNLESS(!data.empty(), "Empty partition status");

        return ConvertToNode(TYsonStringBuf(data))->AsMap();
    } catch (const std::exception& ex) {
        YT_TLOG_WARNING("Ignoring invalid partition status")
            .With("PartitionId", partitionId)
            .With("Field", field)
            .With(ex);
        return nullptr;
    }
}

void ToProto(TWire::TInputMetrics* proto, const TNodeInputMetrics& metrics)
{
    ToProto(proto->mutable_global(), metrics.Global);
    for (const auto& [streamId, stream] : metrics.Streams) {
        ToProto(&(*proto->mutable_streams())[std::string(streamId.Underlying())], stream);
    }
}

void FromProto(TNodeInputMetrics* metrics, const TWire::TInputMetrics& proto)
{
    FromProto(&metrics->Global, proto.global());
    for (const auto& [streamId, stream] : proto.streams()) {
        FromProto(&metrics->Streams[TStreamId(streamId)], stream);
    }
}

void ToProto(TWire::TObservedKeys* proto, const TObservedKeyMap& keys)
{
    for (const auto& [key, time] : keys) {
        auto* entry = proto->add_entries();
        ToProto(entry->mutable_key(), key.Underlying());
        entry->set_time(time.MicroSeconds());
    }
}

void FromProto(TObservedKeyMap* keys, const TWire::TObservedKeys& proto)
{
    for (const auto& entry : proto.entries()) {
        auto inserted = keys->emplace(DecodeJobStatusKey(entry.key()), TInstant::MicroSeconds(entry.time())).second;

        THROW_ERROR_EXCEPTION_UNLESS(inserted, "Duplicate observed key in job status");
    }
}

////////////////////////////////////////////////////////////////////////////////

namespace {

////////////////////////////////////////////////////////////////////////////////

int LowerBoundStream(const TWire::TStreams& streams, std::string_view streamId)
{
    const auto& ids = streams.ids();
    return std::lower_bound(ids.begin(), ids.end(), streamId) - ids.begin();
}

const auto& GetInflightStreamIds(const TWire& job)
{
    return job.stream_ids().empty() ? job.stream_reports().ids() : job.stream_ids();
}

TStreamInflightBounds GetInflightBounds(const TWire::TInflightPoint::TBounds& group)
{
    TStreamInflightBounds bounds;
    bounds.Empty = group.empty();
    bounds.Suspended = group.suspended();
    if (group.has_min_system_timestamp()) {
        bounds.MinSystemTimestamp = TSystemTimestamp(group.min_system_timestamp());
    }
    if (group.has_min_event_timestamp()) {
        bounds.MinEventTimestamp = TSystemTimestamp(group.min_event_timestamp());
    }
    return bounds;
}

template <class TIds, class TVisitor>
bool VisitInflightBoundsImpl(const TWire::TInflightPoint& point, const TIds& ids, TVisitor visit)
{
    auto indexes = std::span(point.stream_indexes().data(), point.stream_indexes_size());
    for (const auto& group : point.bounds()) {
        auto count = group.stream_count();
        if (count == 0 || count > indexes.size()) {
            return false;
        }
        auto bounds = GetInflightBounds(group);
        for (auto index : indexes.first(count)) {
            if (index >= static_cast<size_t>(ids.size()) || !visit(ids[index], bounds)) {
                return false;
            }
        }
        indexes = indexes.subspan(count);
    }
    return indexes.empty();
}

TInflightPointPtr DecodeInflightPoint(std::span<const TStreamId> ids, const TWire::TInflightPoint& sample)
{
    THROW_ERROR_EXCEPTION_UNLESS(sample.has_commit_timestamp(), "Missing commit timestamp in inflight history");

    auto point = New<TInflightPoint>();
    point->Epoch = sample.epoch();
    point->CommitTimestamp = NTransactionClient::TTimestamp(sample.commit_timestamp());
    if (sample.has_idle_timestamp()) {
        point->IdleTimestamp = TSystemTimestamp(sample.idle_timestamp());
    }
    if (sample.has_unavailable_timestamp()) {
        point->UnavailableTimestamp = TSystemTimestamp(sample.unavailable_timestamp());
    }

    point->Bounds.reserve(std::min(ids.size(), static_cast<size_t>(sample.stream_indexes_size())));
    bool valid = VisitInflightBoundsImpl(sample, ids, [&] (const TStreamId& streamId, const TStreamInflightBounds& bounds) {
        THROW_ERROR_EXCEPTION_UNLESS(point->Bounds.emplace(streamId, bounds).second, "Duplicate bounds for stream %Qv in job status", streamId);

        return true;
    });

    THROW_ERROR_EXCEPTION_UNLESS(valid, "Invalid stream index or bounds group size in job status (Epoch: %v)", point->Epoch);

    return point;
}

std::vector<TStreamId> DecodeStreamIds(const TWire& job)
{
    const auto& ids = GetInflightStreamIds(job);
    std::vector<TStreamId> result;
    result.reserve(ids.size());
    for (const auto& streamId : ids) {
        result.emplace_back(streamId);
    }
    return result;
}

////////////////////////////////////////////////////////////////////////////////

} // namespace

////////////////////////////////////////////////////////////////////////////////

const TWire::TStream* FindJobStream(const TWire::TStreams& streams, std::string_view streamId)
{
    int index = LowerBoundStream(streams, streamId);
    return index < streams.ids_size() && streams.ids(index) == streamId ? &streams.values(index) : nullptr;
}

TWire::TStream& GetOrCreateJobStream(TWire::TStreams* streams, std::string_view streamId)
{
    int index = LowerBoundStream(*streams, streamId);
    if (index == streams->ids_size() || streams->ids(index) != streamId) {
        streams->add_ids(std::string(streamId));
        streams->add_values();
        for (int streamIndex = streams->ids_size() - 1; streamIndex > index; --streamIndex) {
            streams->mutable_ids()->SwapElements(streamIndex, streamIndex - 1);
            streams->mutable_values()->SwapElements(streamIndex, streamIndex - 1);
        }
    }
    return *streams->mutable_values(index);
}

template <class TMap>
void FillStreams(TWire::TStreams* result, const TMap& streams)
{
    result->Clear();
    result->mutable_ids()->Reserve(streams.size());
    result->mutable_values()->Reserve(streams.size());
    for (auto it : GetSortedIterators(streams)) {
        result->add_ids(std::string(it->first.Underlying()));
        ToProto(result->add_values(), *it->second);
    }
}

void ToProto(TWire::TTraverse* proto, const TNodeTraverseData& node)
{
    proto->set_report_time(node.ReportTime.Underlying());
    if (node.IterationCycle) {
        proto->set_iteration_cycle(*node.IterationCycle);
    }
    FillStreams(proto->mutable_streams(), node.Streams);
}

void ToProto(TWire::TLimitGroup* group, const TStreamLimitMap& limits)
{
    for (const auto& [streamId, limit] : limits) {
        ToProto(&(*group->mutable_streams())[std::string(streamId.Underlying())], limit);
    }
}

void FromProto(TStreamLimitMap* limits, const TWire::TLimitGroup& group)
{
    for (const auto& [streamId, limit] : group.streams()) {
        FromProto(&(*limits)[TStreamId(streamId)], limit);
    }
}

////////////////////////////////////////////////////////////////////////////////

void SetInflightHistory(TWire* job, std::span<const TInflightPointPtr> history)
{
    job->clear_inflight_history();
    job->clear_stream_ids();

    // A partition normally reports the same ordered set of streams at every commit.
    const auto& ids = job->stream_reports().ids();
    const bool useReportIds = std::ranges::all_of(history, [&] (const auto& point) {
        return std::ssize(point->Bounds) == ids.size() &&
            std::equal(point->Bounds.begin(), point->Bounds.end(), ids.begin(), [] (const auto& bound, const auto& streamId) {
                return bound.first.Underlying() == streamId;
            });
    });
    THashMap<TStreamId, ui32> indexByStream;
    auto indexOf = [&] (const TStreamId& streamId) {
        auto [it, inserted] = indexByStream.emplace(streamId, job->stream_ids_size());

        if (inserted) {
            job->add_stream_ids(std::string(streamId.Underlying()));
        }

        return it->second;
    };

    for (const auto& point : history) {
        auto* sample = job->add_inflight_history();
        sample->set_epoch(point->Epoch);
        sample->set_commit_timestamp(point->CommitTimestamp.Underlying());

        if (point->IdleTimestamp) {
            sample->set_idle_timestamp(point->IdleTimestamp->Underlying());
        }

        if (point->UnavailableTimestamp) {
            sample->set_unavailable_timestamp(point->UnavailableTimestamp->Underlying());
        }

        auto* indexes = sample->mutable_stream_indexes();
        indexes->Reserve(point->Bounds.size());
        const TStreamInflightBounds* previous = nullptr;
        TWire::TInflightPoint::TBounds* group = nullptr;
        for (const auto& [streamId, bounds] : point->Bounds) {
            indexes->Add(useReportIds ? static_cast<ui32>(indexes->size()) : indexOf(streamId));
            if (previous && *previous == bounds) {
                group->set_stream_count(group->stream_count() + 1);
                continue;
            }

            previous = &bounds;
            group = sample->add_bounds();
            group->set_empty(bounds.Empty);
            group->set_suspended(bounds.Suspended);
            if (bounds.MinSystemTimestamp) {
                group->set_min_system_timestamp(bounds.MinSystemTimestamp->Underlying());
            }
            if (bounds.MinEventTimestamp) {
                group->set_min_event_timestamp(bounds.MinEventTimestamp->Underlying());
            }
        }
    }
}

const TWire::TInflightPoint* GetLatestInflightPoint(const TWire& job)
{
    return job.inflight_history().empty() ? nullptr : &job.inflight_history(job.inflight_history_size() - 1);
}

bool VisitInflightBounds(
    const TWire& job,
    const TWire::TInflightPoint& point,
    TFunctionRef<bool(std::string_view, const TStreamInflightBounds&)> visit)
{
    return VisitInflightBoundsImpl(point, GetInflightStreamIds(job), visit);
}

TInflightPointPtr DecodeInflightPoint(const TWire& job, const TWire::TInflightPoint& sample)
{
    return DecodeInflightPoint(DecodeStreamIds(job), sample);
}

std::vector<TInflightPointPtr> ExtractInflightHistory(TWire* job)
{
    if (job->inflight_history().empty()) {
        return {};
    }
    auto ids = DecodeStreamIds(*job);
    std::vector<TInflightPointPtr> points;
    points.reserve(job->inflight_history_size());
    for (const auto& sample : job->inflight_history()) {
        points.push_back(DecodeInflightPoint(ids, sample));
    }
    // Only the archive needs the earlier points. The report keeps the last commit for live progress.
    if (job->inflight_history_size() > 1) {
        job->mutable_inflight_history()->DeleteSubrange(0, job->inflight_history_size() - 1);
    }
    return points;
}

TWorkerJobStatusPtr CreateWorkerJobStatus(const TProtobufArenaPtr& arena)
{
    if (!arena) {
        return std::make_shared<TWire>();
    }
    return TWorkerJobStatusPtr(arena, google::protobuf::Arena::CreateMessage<TWire>(arena.get()));
}

void FillJobStatus(TWire* job, const TComputationStatus& computation, EProgressMode mode)
{
    if (mode == EProgressMode::InflightWindows && !job->has_error()) {
        if (!computation.StreamReports.empty()) {
            FillStreams(job->mutable_stream_reports(), computation.StreamReports);
        }
        SetInflightHistory(job, computation.InflightHistory);
    }
    if (computation.NodeTraverse && job->stream_reports().ids().empty()) {
        ToProto(job->mutable_traverse(), *computation.NodeTraverse);
    }
    if (computation.ObservedKeys) {
        ToProto(job->mutable_observed_keys(), *computation.ObservedKeys);
    }
    if (computation.ProcessingObservation) {
        ToProto(job->mutable_processing_observation(), *computation.ProcessingObservation);
    }
    if (computation.PartitionStatus) {
        ToProto(job->mutable_partition_status(), *computation.PartitionStatus);
    }
    for (const auto& [name, time] : computation.EpochPartTimes) {
        (*job->mutable_epoch_part_times())[name] = time;
    }
    for (const auto& [name, limits] : computation.InputLimits) {
        ToProto(&(*job->mutable_input_limits())[name], limits);
    }
    for (const auto& [name, limits] : computation.OutputLimits) {
        ToProto(&(*job->mutable_output_limits())[name], limits);
    }
}

void ValidateJobStatus(const TWire& job)
{
    THROW_ERROR_EXCEPTION_UNLESS(job.has_job_id(), "Missing job ID in job status");

    auto validateStream = [] (const auto& streamId, const TWire::TStream& stream) {
        if (stream.has_state()) {
            return;
        }
        // Proto2 places an unrecognized enum in the unknown fields and returns the default state.
        const auto& fields = stream.GetReflection()->GetUnknownFields(stream);
        for (int index = 0; index < fields.field_count(); ++index) {
            THROW_ERROR_EXCEPTION_UNLESS(fields.field(index).number() != TWire::TStream::kStateFieldNumber, "Invalid state of stream %Qv", streamId);
        }
    };
    auto validateStreams = [&] (const TWire::TStreams& streams, EProgressMode mode) {
        THROW_ERROR_EXCEPTION_UNLESS(streams.ids_size() == streams.values_size(), "Stream ID and report counts differ in job status");

        for (int index = 0; index < streams.ids_size(); ++index) {
            const auto& streamId = streams.ids(index);
            const auto& stream = streams.values(index);

            THROW_ERROR_EXCEPTION_UNLESS(index == 0 || streams.ids(index - 1) < streamId, "Duplicate or unordered stream %Qv in job status", streamId);

            validateStream(streamId, stream);
            if (mode == EProgressMode::Traverse) {
                THROW_ERROR_EXCEPTION_UNLESS(stream.has_inflight_metrics(), "Missing inflight metrics in Traverse stream %Qv", streamId);
            }
        }
    };
    validateStreams(job.stream_reports(), EProgressMode::InflightWindows);
    validateStreams(job.traverse().streams(), EProgressMode::Traverse);
    if (job.has_observed_keys()) {
        TObservedKeyMap keys;
        FromProto(&keys, job.observed_keys());
    }
    auto validateKeys = [] (const TWire::TInputStreamMetrics& metrics) {
        for (const auto& entry : metrics.heavy_hitters()) {
            DecodeJobStatusKey(entry.key());
        }
        for (const auto& pivot : metrics.pivots()) {
            DecodeJobStatusKey(pivot);
        }
    };
    validateKeys(job.input_metrics().global());
    for (const auto& [streamId, metrics] : job.input_metrics().streams()) {
        validateKeys(metrics);
    }
}

////////////////////////////////////////////////////////////////////////////////

// #FlowView exposes timestamps, durations and keyed maps in the same units as other Flow diagnostics.
namespace {

////////////////////////////////////////////////////////////////////////////////

void SerializeTraverse(const TWire::TTraverse& proto, IYsonConsumer* consumer)
{
    const auto& streams = proto.streams();

    THROW_ERROR_EXCEPTION_UNLESS(streams.ids_size() == streams.values_size(), "Stream ID and report counts differ in Traverse");

    auto stream = New<TStreamTraverseData>();
    // clang-format off
    BuildYsonFluently(consumer)
        .BeginMap()
            .Item("node").BeginMap()
                .Item("report_time").Value(TSystemTimestamp(proto.report_time()))
                .Item("iteration_cycle").Value(YT_OPTIONAL_FROM_PROTO(proto, iteration_cycle))
                .Item("streams").BeginMap()
                    .Do([&] (TFluentMap fluent) {
                        for (const auto& [streamId, entry] : Zip(streams.ids(), streams.values())) {
                            FromProto(stream.Get(), entry);
                            fluent.Item(streamId).Value(stream);
                        }
                    })
                .EndMap()
            .EndMap()
        .EndMap();
    // clang-format on
}

////////////////////////////////////////////////////////////////////////////////

} // namespace

////////////////////////////////////////////////////////////////////////////////

TTraverseSnapshot::TTraverseSnapshot(TJobStatusPtr status)
    : Status_(std::move(status))
{
    YT_VERIFY(Status_ && Status_->has_traverse());
}

TTraverseSnapshot::operator bool() const
{
    return static_cast<bool>(Status_);
}

const TWire::TTraverse& TTraverseSnapshot::operator*() const
{
    return Status_->traverse();
}

const TWire::TTraverse* TTraverseSnapshot::operator->() const
{
    return &Status_->traverse();
}

const TWire::TStream& TTraverseSnapshot::GetStream(const TStreamId& streamId) const
{
    const auto* stream = FindJobStream(Status_->traverse().streams(), streamId.Underlying());

    THROW_ERROR_EXCEPTION_UNLESS(stream, "Node traverse data does not contain stream %Qv", streamId);

    return *stream;
}

TTraverseSnapshot TTraverseSnapshot::FromNode(const TNodeTraverseData& node)
{
    TWire status;
    ToProto(status.mutable_traverse(), node);
    return TTraverseSnapshot(New<TJobStatus>(std::move(status)));
}

void Serialize(const TTraverseSnapshot& snapshot, IYsonConsumer* consumer)
{
    if (snapshot) {
        SerializeTraverse(*snapshot, consumer);
    } else {
        consumer->OnEntity();
    }
}

void Deserialize(TTraverseSnapshot& snapshot, const INodePtr& node)
{
    if (node->GetType() == ENodeType::Entity) {
        snapshot = {};
        return;
    }
    auto data = ConvertTo<TFromPartitionTraverseDataPtr>(node);

    THROW_ERROR_EXCEPTION_UNLESS(data && data->Node, "Missing node in Traverse data");

    snapshot = TTraverseSnapshot::FromNode(*data->Node);
}

void Deserialize(TTraverseSnapshot& snapshot, TYsonPullParserCursor* cursor)
{
    Deserialize(snapshot, ExtractTo<INodePtr>(cursor));
}

////////////////////////////////////////////////////////////////////////////////

void ToProto(TWire::TInputMetrics* proto, const TNodeInputMetricsPtr& data)
{
    ToProto(proto, *data);
}

void FromProto(TNodeInputMetricsPtr* data, const TWire::TInputMetrics& proto)
{
    *data = New<TNodeInputMetrics>();
    FromProto(data->Get(), proto);
}

void ToProto(TWire::TProcessingObservation* proto, const TProcessingObservationPtr& data)
{
    ToProto(proto, *data);
}

void FromProto(TProcessingObservationPtr* data, const TWire::TProcessingObservation& proto)
{
    *data = New<TProcessingObservation>();
    FromProto(data->Get(), proto);
}

REGISTER_INTERMEDIATE_PROTO_INTEROP_REPRESENTATION(TWire::TInputMetrics, TNodeInputMetricsPtr);
REGISTER_INTERMEDIATE_PROTO_INTEROP_REPRESENTATION(TWire::TProcessingObservation, TProcessingObservationPtr);
REGISTER_INTERMEDIATE_PROTO_INTEROP_REPRESENTATION(TWire::TLimitGroup, TStreamLimitMap);
REGISTER_INTERMEDIATE_PROTO_INTEROP_REPRESENTATION(TWire::TObservedKeys, TObservedKeyMap);

YT_STATIC_INITIALIZER({
    NYson::AddProtobufConverterRegisterAction([] {
        TProtobufMessageConverter traverse;
        traverse.Serializer = [] (IYsonConsumer* consumer, const google::protobuf::Message* message, const TProtobufParserOptions& /*options*/) {
            const auto* proto = dynamic_cast<const TWire::TTraverse*>(message);

            YT_VERIFY(proto);

            SerializeTraverse(*proto, consumer);
        };
        traverse.Deserializer = [] (google::protobuf::Message* message, const INodePtr& node) {
            auto* proto = dynamic_cast<TWire::TTraverse*>(message);

            YT_VERIFY(proto);

            auto data = ConvertTo<TFromPartitionTraverseDataPtr>(node);

            THROW_ERROR_EXCEPTION_UNLESS(data && data->Node, "Missing node in Traverse data");

            ToProto(proto, *data->Node);
        };
        RegisterCustomProtobufConverter(TWire::TTraverse::descriptor(), traverse);

        TProtobufMessageConverter reports;
        reports.Serializer = [] (IYsonConsumer* consumer, const google::protobuf::Message* message, const TProtobufParserOptions& /*options*/) {
            const auto* streams = dynamic_cast<const TWire::TStreams*>(message);

            YT_VERIFY(streams);

            consumer->OnBeginMap();
            for (const auto& [streamId, stream] : Zip(streams->ids(), streams->values())) {
                consumer->OnKeyedItem(streamId);
                Serialize(stream, consumer);
            }
            consumer->OnEndMap();
        };
        reports.Deserializer = [] (google::protobuf::Message* message, const INodePtr& node) {
            auto* streams = dynamic_cast<TWire::TStreams*>(message);

            YT_VERIFY(streams);

            auto children = node->AsMap()->GetChildren();
            std::ranges::sort(children, {}, &decltype(children)::value_type::first);
            for (const auto& [streamId, value] : children) {
                NYTree::Deserialize(GetOrCreateJobStream(streams, streamId), value);
            }
        };
        RegisterCustomProtobufConverter(TWire::TStreams::descriptor(), reports);

        NYson::TProtobufUintFieldConverter instant;
        instant.Serializer = [] (IYsonConsumer* consumer, ui64 value) {
            Serialize(TInstant::MicroSeconds(value), consumer);
        };
        for (auto number : {TWire::kStartTimeFieldNumber, TWire::kUpdateTimeFieldNumber, TWire::kFinishTimeFieldNumber, TWire::kInitedTimeFieldNumber}) {
            NYson::RegisterCustomProtobufUIntFieldConverter(TWire::descriptor(), number, instant);
        }
        using TMetrics = TWire::TNodePerformanceMetrics;
        NYson::RegisterCustomProtobufUIntFieldConverter(TMetrics::descriptor(), TMetrics::kMetricsStartTimeFieldNumber, instant);

        NYson::TProtobufUintFieldConverter duration;
        duration.Serializer = [] (IYsonConsumer* consumer, ui64 value) {
            Serialize(TDuration::MicroSeconds(value), consumer);
        };
        NYson::RegisterCustomProtobufUIntFieldConverter(TWire::TInflightMetrics::descriptor(), TWire::TInflightMetrics::kIdleDurationFieldNumber, duration);

        // A malformed extension must not corrupt the entire cached FlowView.
        NYson::TProtobufMessageBytesFieldConverter payload;
        payload.Serializer = [] (IYsonConsumer* consumer, TStringBuf data) {
            try {
                THROW_ERROR_EXCEPTION_UNLESS(!data.empty(), "Empty partition status");

                NYson::ValidateYson(TYsonStringBuf(data), NYson::DefaultYsonParserNestingLevelLimit);
            } catch (const std::exception& ex) {
                YT_TLOG_WARNING("Ignoring invalid partition status in FlowView")
                    .With(ex);
                consumer->OnEntity();
                return;
            }
            consumer->OnRaw(data, EYsonType::Node);
        };
        using TPartition = TWire::TPartitionStatus;
        NYson::RegisterCustomProtobufBytesFieldConverter(TPartition::descriptor(), TPartition::kComputationStatusFieldNumber, payload);
        NYson::RegisterCustomProtobufBytesFieldConverter(TPartition::descriptor(), TPartition::kActiveSourceStatusFieldNumber, payload);
        payload.Deserializer = [] (TString* data, const INodePtr& node) {
            *data = TString(ConvertToYsonString(node).AsStringBuf());
        };
        const auto* entry = TPartition::descriptor()->FindFieldByNumber(TPartition::kSinkStatusesFieldNumber)->message_type();
        NYson::RegisterCustomProtobufBytesFieldConverter(entry, entry->map_value()->number(), payload);
    });
});

////////////////////////////////////////////////////////////////////////////////

namespace NProto {

////////////////////////////////////////////////////////////////////////////////

// The YSON protobuf writer accepts only numbers for uint64 fields, even with a custom serializer.
void Deserialize(NFlow::TJobStatus& status, const INodePtr& node)
{
    auto data = CloneNode(node);
    for (auto path : {"/start_time", "/finish_time", "/update_time", "/inited_time", "/performance_metrics/metrics_start_time"}) {
        if (auto time = FindNodeByYPath(data, path); time && time->GetType() == ENodeType::String) {
            SetNodeByYPath(data, path, ConvertToNode(ConvertTo<TInstant>(time).MicroSeconds()));
        }
    }
    if (auto streams = FindNodeByYPath(data, "/stream_reports")) {
        for (const auto& [streamId, stream] : streams->AsMap()->GetChildren()) {
            if (auto duration = FindNodeByYPath(stream, "/inflight_metrics/idle_duration")) {
                SetNodeByYPath(stream, "/inflight_metrics/idle_duration", ConvertToNode(ConvertTo<TDuration>(duration).MicroSeconds()));
            }
        }
    }
    NYTree::Deserialize(static_cast<TWire&>(status), data);
}

void Deserialize(NFlow::TJobStatus& status, TYsonPullParserCursor* cursor)
{
    Deserialize(status, ExtractTo<INodePtr>(cursor));
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NProto

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow
