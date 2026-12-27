#include <yt/yt/flow/library/cpp/common/checksum.h>
#include <yt/yt/flow/library/cpp/common/computation.h>
#include <yt/yt/flow/library/cpp/common/flow_view.h>
#include <yt/yt/flow/library/cpp/common/job_status.h>
#include <yt/yt/flow/library/cpp/common/key.h>

#include <yt/yt/flow/library/cpp/common/unittests/mock/time_provider.h>

#include <yt/yt/client/table_client/unversioned_row.h>

#include <yt/yt/client/transaction_client/helpers.h>

#include <yt/yt/core/test_framework/framework.h>

#include <yt/yt/core/misc/collection_helpers.h>

#include <yt/yt/core/ytree/fluent.h>
#include <yt/yt/core/ytree/ypath_client.h>
#include <yt/yt/core/ytree/ypath_resolver.h>

#include <limits>
#include <thread>

namespace NYT::NFlow {
namespace {

using namespace NYTree;
using namespace NYson;
using NYT::FromProto;
using NYT::ToProto;

////////////////////////////////////////////////////////////////////////////////

TEST(THeartbeatJobStatusTest, PreservesWindowHistory)
{
    auto status = New<TComputationStatus>();
    const auto jobId = TJobId(TGuid::Create());
    auto& outReport = status->StreamReports["out"] = New<TStreamProgressReport>();
    outReport->InflightMetrics->ReadRateLimit = 0.0;

    for (int index = 0; index < 3; ++index) {
        auto point = New<TInflightPoint>();
        point->Epoch = 3 + index;
        point->CommitTimestamp = NTransactionClient::TTimestamp(100 + index);

        if (index == 0) {
            point->IdleTimestamp = ZeroSystemTimestamp;
            point->UnavailableTimestamp = InfinitySystemTimestamp;
        }

        if (index != 1) {
            for (int lane = 0; lane < 100; ++lane) {
                auto& bounds = point->Bounds[TStreamId(Format("lane%v", lane))];
                bounds.Empty = true;
                bounds.MinSystemTimestamp = ZeroSystemTimestamp;
            }
        }

        if (index != 0) {
            auto& out = point->Bounds["out"];
            out.Suspended = true;
            out.MinEventTimestamp = InfinitySystemTimestamp;
        }

        status->InflightHistory.push_back(std::move(point));
    }

    auto original = ConvertToYsonString(status);
    NProto::TJobStatus job;
    ToProto(job.mutable_job_id(), jobId);
    job.set_epoch(5);
    FillJobStatus(&job, *status, EProgressMode::InflightWindows);
    EXPECT_EQ(status->InflightHistory.size(), 3u);
    EXPECT_EQ(job.stream_ids_size(), 101);
    EXPECT_EQ(job.inflight_history(0).bounds_size(), 1);
    EXPECT_LT(job.ByteSizeLong(), original.AsStringBuf().size());

    NProto::TJobStatus wire;
    ASSERT_TRUE(wire.ParseFromString(job.SerializeAsString()));
    ValidateJobStatus(wire);
    auto decoded = New<TJobStatus>(wire);
    EXPECT_EQ(FromProto<TJobId>(decoded->job_id()), jobId);
    EXPECT_EQ(decoded->epoch(), 5);
    const auto& metrics = FindJobStream(decoded->stream_reports(), "out")->inflight_metrics();
    ASSERT_TRUE(metrics.has_read_rate_limit());
    EXPECT_EQ(metrics.read_rate_limit(), 0.0);
    auto points = ExtractInflightHistory(decoded.Get());
    ASSERT_EQ(points.size(), status->InflightHistory.size());
    ASSERT_EQ(decoded->inflight_history_size(), 1);
    EXPECT_EQ(GetLatestInflightPoint(*decoded)->commit_timestamp(), 102u);

    for (int index = 0; index < std::ssize(status->InflightHistory); ++index) {
        const auto& expected = status->InflightHistory[index];
        const auto& actual = points[index];
        EXPECT_EQ(actual->CommitTimestamp, expected->CommitTimestamp);
        EXPECT_EQ(actual->Epoch, expected->Epoch);
        EXPECT_EQ(actual->IdleTimestamp, expected->IdleTimestamp);
        EXPECT_EQ(actual->UnavailableTimestamp, expected->UnavailableTimestamp);
        EXPECT_EQ(actual->Bounds, expected->Bounds);
    }

    auto* sample = wire.mutable_inflight_history(0);
    ASSERT_EQ(sample->stream_indexes_size(), 100);
    ASSERT_EQ(sample->bounds(0).stream_count(), 100u);
    sample->set_stream_indexes(99, 101);
    EXPECT_THROW(ExtractInflightHistory(&wire), std::exception);
    sample->set_stream_indexes(99, 0);
    EXPECT_THROW(ExtractInflightHistory(&wire), std::exception);
}

TEST(THeartbeatJobStatusTest, ReusesReportIdsWhenTheStreamSetMatches)
{
    auto status = New<TComputationStatus>();
    for (const auto& streamId : {TStreamId("z"), TStreamId("a")}) {
        status->StreamReports[streamId] = New<TStreamProgressReport>();
    }
    for (int index = 0; index < 3; ++index) {
        auto point = New<TInflightPoint>();
        point->CommitTimestamp = NTransactionClient::TTimestamp(100 + index);
        point->Bounds["z"].MinEventTimestamp = TSystemTimestamp(10 + index);
        point->Bounds["a"].MinEventTimestamp = TSystemTimestamp(20 + index);
        status->InflightHistory.push_back(point);
    }

    NProto::TJobStatus job;
    ToProto(job.mutable_job_id(), TJobId(TGuid::Create()));
    FillJobStatus(&job, *status, EProgressMode::InflightWindows);
    ValidateJobStatus(job);
    EXPECT_TRUE(job.stream_ids().empty());
    ASSERT_EQ(job.stream_reports().ids_size(), 2);
    EXPECT_EQ(job.stream_reports().ids(0), "a");
    EXPECT_EQ(job.stream_reports().ids(1), "z");
    EXPECT_FALSE(FindJobStream(job.stream_reports(), "missing"));
    auto restored = ConvertTo<TJobStatusPtr>(ConvertToYsonString(New<TJobStatus>(job)));
    ValidateJobStatus(*restored);
    auto history = ExtractInflightHistory(restored.Get());
    ASSERT_EQ(history.size(), 3u);
    for (int index = 0; index < std::ssize(history); ++index) {
        EXPECT_EQ(history[index]->Bounds, status->InflightHistory[index]->Bounds);
    }

    // A stream may have been replaced without changing the total number of streams.
    status->InflightHistory.front()->Bounds.erase("a");
    status->InflightHistory.front()->Bounds["old"].Empty = true;
    SetInflightHistory(&job, status->InflightHistory);
    EXPECT_EQ(job.stream_ids_size(), 3);
    auto changed = ExtractInflightHistory(&job);
    ASSERT_EQ(changed.size(), 3u);
    for (int index = 0; index < std::ssize(changed); ++index) {
        EXPECT_EQ(changed[index]->Bounds, status->InflightHistory[index]->Bounds);
    }
}

TEST(THeartbeatJobStatusTest, RejectsInconsistentStreamTables)
{
    NProto::TJobStatus job;
    ToProto(job.mutable_job_id(), TJobId(TGuid::Create()));
    auto* streams = job.mutable_stream_reports();
    streams->add_ids("z");
    EXPECT_THROW(ValidateJobStatus(job), std::exception);
    streams->add_values();
    EXPECT_NO_THROW(ValidateJobStatus(job));
    streams->add_ids("z");
    streams->add_values();
    EXPECT_THROW(ValidateJobStatus(job), std::exception);
    streams->set_ids(1, "a");
    EXPECT_THROW(ValidateJobStatus(job), std::exception);
}

TEST(THeartbeatJobStatusTest, RejectsInvalidBoundsGroupSizes)
{
    NProto::TJobStatus job;
    job.add_stream_ids("a");
    job.add_stream_ids("b");
    auto* point = job.add_inflight_history();
    point->set_commit_timestamp(123);
    point->add_stream_indexes(0);
    point->add_stream_indexes(1);
    auto* group = point->add_bounds();
    for (auto count : {0u, 1u, 3u, std::numeric_limits<ui32>::max()}) {
        group->set_stream_count(count);
        EXPECT_THROW(ExtractInflightHistory(&job), std::exception);
    }

    group->set_stream_count(2);
    EXPECT_NO_THROW(ExtractInflightHistory(&job));
}

TEST(THeartbeatJobStatusTest, GroupsBoundsOfWideStreams)
{
    auto status = New<TComputationStatus>();
    auto point = New<TInflightPoint>();
    point->CommitTimestamp = NTransactionClient::TTimestamp(123);

    for (int index = 0; index < 50; ++index) {
        point->Bounds[TStreamId(Format("left%v", index))].Empty = true;
        point->Bounds[TStreamId(Format("right%v", index))].Suspended = true;
    }

    status->InflightHistory.push_back(point);

    NProto::TJobStatus job;
    FillJobStatus(&job, *status, EProgressMode::InflightWindows);
    ASSERT_EQ(job.inflight_history_size(), 1);
    EXPECT_EQ(job.inflight_history(0).bounds_size(), 2);

    auto points = ExtractInflightHistory(&job);
    ASSERT_EQ(points.size(), 1u);
    EXPECT_EQ(points.front()->Bounds, point->Bounds);
    auto restored = ConvertTo<TInflightPointPtr>(ConvertToYsonString(point));
    EXPECT_EQ(restored->Bounds, point->Bounds);
}

TEST(THeartbeatJobStatusTest, RoundTripsTraverseAndJobMetrics)
{
    auto status = New<TComputationStatus>();
    auto& node = status->NodeTraverse = New<TNodeTraverseData>();
    node->ReportTime = TSystemTimestamp(99);
    node->IterationCycle = 0;
    auto& stream = node->Streams["in"] = New<TStreamTraverseData>();
    stream->State = EStreamState::Drained;
    stream->Epoch = 5;
    stream->SystemWatermark = TSystemTimestamp(42);
    stream->EventWatermark = TSystemTimestamp(11);
    stream->ReadyWatermark = ZeroSystemTimestamp;
    stream->MinTriggerTimestamp = InfinitySystemTimestamp;
    auto& out = node->Streams["out"] = New<TStreamTraverseData>();
    out->ReadyWatermarkUnknown = true;
    auto& metrics = stream->InflightMetrics;
    metrics->Count = 50;
    metrics->ByteSize = 100;
    metrics->ReadyCount = 0;
    metrics->ReadyByteSize = 0;
    metrics->LastIdleTimestamp = TSystemTimestamp(12);
    metrics->IdleDuration = TDuration::MicroSeconds(2345);
    metrics->UnavailableTimestamp = ZeroSystemTimestamp;
    metrics->NewCountPerSec = 1.5;
    metrics->NewBytesPerSec = 3.5;
    metrics->OfferedCountPerSec = 4;
    metrics->OfferedBytesPerSec = 9;
    metrics->ReadRateLimit = 12.5;
    metrics->ProcessedCountPerSec = 2;
    metrics->ProcessedBytesPerSec = 8;
    auto& observation = status->ProcessingObservation = New<TProcessingObservation>();
    observation->Sequence = 23;
    observation->SpecGeneration = 5;
    observation->CapturedAt = TInstant::MicroSeconds(234567);
    observation->ObservationDuration = TDuration::Seconds(9);
    observation->NonemptyEpochCount = 0;
    observation->NonemptyEpochDuration = TDuration::Zero();
    observation->ProcessedCount = 87;
    observation->ProcessedByteSize = 91;
    observation->InputWaitingTime = TDuration::MicroSeconds(17);
    observation->ProcessingTime = TDuration::MicroSeconds(37);
    observation->OutputWaitingTime = TDuration::MicroSeconds(57);
    observation->OtherWaitingTime = TDuration::MicroSeconds(77);

    auto performance = New<TNodePerformanceMetrics>();
    performance->CpuUsageCurrent = 2.5;
    performance->MemoryUsage10m = 400;
    performance->MessagesPerSecond30s = 0;
    performance->MetricsSteadyPending = false;
    performance->MetricsStartTime = observation->CapturedAt;
    performance->FlowCoreVersion = "binary";
    performance->PipelineSpecVersion = TVersion(13);
    const auto key = MakeUintKey(99);
    status->ObservedKeys.emplace().emplace(key, TInstant::MicroSeconds(123456));
    auto inputMetrics = New<TNodeInputMetrics>();
    inputMetrics->Global.Pivots = {key};
    auto& inputs = inputMetrics->Streams["in"];
    inputs.HeavyHitters.emplace_back(0.125, key);
    inputs.MessagesPerSecond = 4.5;
    inputs.BytesPerSecond = 9;
    status->EpochPartTimes["read"] = 0.125;
    auto& limit = status->InputLimits["buffer"]["in"];
    limit.Limit = 125;
    limit.Used = 7;
    limit.Pending = 0;
    limit.Demand = 12;
    limit.BlockedTimeShare = 0.5;
    status->OutputLimits["blocked"]["out"].BlockedTimeShare = 0.25;
    auto& partition = status->PartitionStatus = New<TComputationPartitionStatus>();
    partition->ComputationStatus = ConvertTo<IMapNodePtr>(TYsonStringBuf("{value=1;}"));
    partition->ActiveSourceStatus = ConvertTo<IMapNodePtr>(TYsonStringBuf("{key=2;}"));
    partition->SinkStatuses["sink"] = ConvertTo<IMapNodePtr>(TYsonStringBuf("{offset=3;}"));

    NProto::TJobStatus job;
    ToProto(job.mutable_job_id(), TJobId(TGuid::Create()));
    job.set_epoch(5);
    job.set_is_finished(true);
    job.set_start_time(123456);
    job.set_update_time(234567);
    job.set_finish_time(345678);
    job.set_inited_time(0);
    ToProto(job.mutable_input_metrics(), *inputMetrics);
    ToProto(job.mutable_performance_metrics(), *performance);
    FillJobStatus(&job, *status, EProgressMode::Traverse);
    EXPECT_EQ(job.inflight_history_size(), 0);
    EXPECT_EQ(job.traverse().streams().ids_size(), 2);

    NProto::TJobStatus wire;
    ASSERT_TRUE(wire.ParseFromString(job.SerializeAsString()));
    ValidateJobStatus(wire);
    auto feedback = New<TPartitionJobStatus>();
    feedback->CurrentJobStatus = New<TJobStatus>(std::move(wire));
    feedback->LastTraverseData = TTraverseSnapshot(feedback->CurrentJobStatus);
    EXPECT_EQ(&feedback->LastTraverseData.GetStream("in"), FindJobStream(feedback->CurrentJobStatus->traverse().streams(), "in"));

    auto view = ConvertToNode(feedback);
    EXPECT_TRUE(AreNodesEqual(GetNodeByYPath(view, "/last_traverse_data/node"), ConvertToNode(node)));
    EXPECT_TRUE(AreNodesEqual(GetNodeByYPath(view, "/current_job_status/from_partition_traverse_data/node"), ConvertToNode(node)));
    auto value = GetNodeByYPath(view, "/current_job_status");
    EXPECT_TRUE(AreNodesEqual(value, ConvertToNode(job)));
    EXPECT_EQ(ConvertTo<TInstant>(GetNodeByYPath(value, "/start_time")), TInstant::MicroSeconds(123456));
    EXPECT_EQ(ConvertTo<i64>(GetNodeByYPath(value, "/from_partition_traverse_data/node/streams/in/epoch")), 5);
    EXPECT_EQ(ConvertTo<i64>(GetNodeByYPath(value, "/partition_status/computation_status/value")), 1);
    EXPECT_EQ(ConvertTo<i64>(GetNodeByYPath(value, "/partition_status/sink_statuses/sink/offset")), 3);
    EXPECT_EQ(ConvertTo<i64>(GetNodeByYPath(value, "/input_limits/buffer/in/limit")), 125);
    EXPECT_EQ(ConvertTo<double>(GetNodeByYPath(value, "/input_metrics/streams/in/messages_per_second")), 4.5);
    EXPECT_EQ(ConvertTo<double>(GetNodeByYPath(value, "/performance_metrics/cpu_usage_current")), 2.5);
    EXPECT_EQ(ConvertTo<double>(GetNodeByYPath(value, "/epoch_part_times/read")), 0.125);
    const auto& decoded = *feedback->CurrentJobStatus;
    EXPECT_EQ(decoded.finish_time(), 345678u);
    ASSERT_TRUE(decoded.has_processing_observation());
    EXPECT_EQ(decoded.processing_observation().processing_time(), observation->ProcessingTime.MicroSeconds());
    EXPECT_EQ(decoded.processing_observation().input_waiting_time(), observation->InputWaitingTime.MicroSeconds());
    EXPECT_EQ(decoded.processing_observation().output_waiting_time(), observation->OutputWaitingTime.MicroSeconds());
    EXPECT_EQ(decoded.processing_observation().other_waiting_time(), observation->OtherWaitingTime.MicroSeconds());
    EXPECT_EQ(FindJobStream(decoded.traverse().streams(), "in")->inflight_metrics().idle_duration(), metrics->IdleDuration->MicroSeconds());
    EXPECT_EQ(DecodeJobStatusKey(decoded.input_metrics().global().pivots(0)), key);
    auto restored = ConvertTo<TPartitionJobStatusPtr>(view);
    EXPECT_EQ(restored->CurrentJobStatus->start_time(), 123456u);
    EXPECT_EQ(restored->CurrentJobStatus->performance_metrics().metrics_start_time(), 234567u);
    auto saved = ConvertTo<TPartitionJobStatusPtr>(ConvertToYsonString(feedback));
    EXPECT_EQ(saved->CurrentJobStatus->start_time(), 123456u);
    EXPECT_EQ(saved->CurrentJobStatus->partition_status().sink_statuses_size(), 1);
    EXPECT_TRUE(saved->LastTraverseData.GetStream("out").ready_watermark_unknown());
    EXPECT_FALSE(saved->LastTraverseData.GetStream("out").has_ready_watermark());
    EXPECT_EQ(restored->LastTraverseData.GetStream("in").epoch(), 5);
    EXPECT_TRUE(restored->LastTraverseData->has_iteration_cycle());
    EXPECT_EQ(FindJobStream(restored->CurrentJobStatus->traverse().streams(), "in")->epoch(), 5);
}

TEST(THeartbeatJobStatusTest, DistinguishesEmptyObservedKeysFromDisabledObservation)
{
    auto computation = New<TComputationStatus>();
    auto roundTrip = [&] {
        NProto::TJobStatus job;
        ToProto(job.mutable_job_id(), TJobId(TGuid::Create()));
        FillJobStatus(&job, *computation, EProgressMode::InflightWindows);

        NProto::TJobStatus decoded;
        EXPECT_TRUE(decoded.ParseFromString(job.SerializeAsString()));
        ValidateJobStatus(decoded);
        return decoded;
    };

    EXPECT_FALSE(roundTrip().has_observed_keys());

    computation->ObservedKeys.emplace();
    auto decoded = roundTrip();
    ASSERT_TRUE(decoded.has_observed_keys());
    EXPECT_TRUE(decoded.observed_keys().entries().empty());
}

TEST(THeartbeatJobStatusTest, PreservesErrors)
{
    NProto::TJobStatus job;
    ToProto(job.mutable_job_id(), TJobId(TGuid::Create()));
    job.set_epoch(0);
    ToProto(job.mutable_error(), TError("job failure"));
    ToProto(&(*job.mutable_retryable_errors())["sink"], TError("temporary"));

    NProto::TJobStatus decoded;
    ASSERT_TRUE(decoded.ParseFromString(job.SerializeAsString()));
    EXPECT_EQ(ConvertTo<i64>(GetNodeByYPath(ConvertToNode(decoded), "/epoch")), 0);
    EXPECT_EQ(FromProto<TError>(decoded.error()).GetMessage(), "job failure");
    EXPECT_EQ(FromProto<TError>(GetOrCrash(decoded.retryable_errors(), "sink")).GetMessage(), "temporary");
}

TEST(THeartbeatJobStatusTest, DefaultsOmittedFieldsAndRejectsMissingIdentities)
{
    NProto::TJobStatus job;
    EXPECT_TRUE(job.IsInitialized());
    EXPECT_THROW(ValidateJobStatus(job), std::exception);

    auto jobId = TJobId(TGuid::Create());
    ToProto(job.mutable_job_id(), jobId);
    job.add_stream_ids("out");
    GetOrCreateJobStream(job.mutable_stream_reports(), "out");
    auto* point = job.add_inflight_history();
    EXPECT_TRUE(job.IsInitialized());
    EXPECT_THROW(ExtractInflightHistory(&job), std::exception);
    const auto timestamp = NTransactionClient::TimestampFromUnixTime(1'800'000'000);
    point->set_commit_timestamp(timestamp.Underlying());

    NProto::TJobStatus wire;
    ASSERT_TRUE(wire.ParseFromString(job.SerializeAsString()));
    ValidateJobStatus(wire);
    EXPECT_EQ(FromProto<TJobId>(wire.job_id()), jobId);
    EXPECT_FALSE(wire.is_finished());
    EXPECT_EQ(wire.epoch(), 0);
    EXPECT_FALSE(wire.performance_metrics().has_cpu_usage_current());
    EXPECT_EQ(wire.input_metrics().global().messages_per_second(), 0);
    EXPECT_EQ(FindJobStream(wire.stream_reports(), "out")->state(), TJobStatus::TStream::ACTIVE);
    auto points = ExtractInflightHistory(&wire);
    ASSERT_EQ(points.size(), 1u);
    EXPECT_EQ(points.front()->CommitTimestamp, timestamp);
}

TEST(THeartbeatJobStatusTest, RequiresTraverseMetricsAndPreservesMissingEpoch)
{
    NProto::TJobStatus job;
    ToProto(job.mutable_job_id(), TJobId(TGuid::Create()));
    auto* stream = &GetOrCreateJobStream(job.mutable_traverse()->mutable_streams(), "in");
    EXPECT_THROW(ValidateJobStatus(job), std::exception);
    stream->mutable_inflight_metrics();
    auto decodeEpoch = [&] {
        ValidateJobStatus(job);
        auto data = New<TStreamTraverseData>();
        FromProto(data.Get(), *stream);
        return data->Epoch;
    };

    EXPECT_EQ(decodeEpoch(), -1);
    stream->set_epoch(0);
    EXPECT_EQ(decodeEpoch(), 0);
}

TEST(THeartbeatJobStatusTest, RetainsLastTraverseAcrossJobChanges)
{
    auto feedback = New<TPartitionJobStatus>();
    feedback->CurrentJobStatus = New<TJobStatus>();
    feedback->CurrentJobStatus->mutable_traverse()->set_report_time(42);
    feedback->LastTraverseData = TTraverseSnapshot(feedback->CurrentJobStatus);
    auto next = New<TPartitionJobStatus>();
    static_cast<TPartitionJobStatusBase&>(*next) = *feedback;
    feedback.Reset();

    next->CurrentJobStatus.Reset();
    ASSERT_TRUE(next->LastTraverseData);
    EXPECT_EQ(next->LastTraverseData->report_time(), 42u);
    next->CurrentJobStatus = New<TJobStatus>();
    EXPECT_FALSE(next->CurrentJobStatus->has_traverse());
    EXPECT_EQ(next->LastTraverseData->report_time(), 42u);

    next->CurrentJobStatus->mutable_traverse()->set_report_time(43);
    next->LastTraverseData = TTraverseSnapshot(next->CurrentJobStatus);
    EXPECT_EQ(next->LastTraverseData->report_time(), 43u);
    next->LastTraverseData = {};
    EXPECT_FALSE(ConvertTo<TPartitionJobStatusPtr>(ConvertToYsonString(next))->LastTraverseData);
    EXPECT_FALSE(ConvertTo<TPartitionJobStatusPtr>(ConvertToNode(next))->LastTraverseData);
}

TEST(THeartbeatJobStatusTest, PreservesWideGroupingKeys)
{
    for (int width : {256, 257}) {
        NTableClient::TUnversionedRowBuilder builder(width);
        for (int index = 0; index < width; ++index) {
            builder.AddValue(NTableClient::MakeUnversionedUint64Value(index, index));
        }
        const auto key = TKey(TCompactUnversionedOwningRow(builder.GetRow()));
        auto input = New<TNodeInputMetrics>();
        input->Global.Pivots = {key};
        input->Global.HeavyHitters.emplace_back(0.25, key);
        THashMap<TKey, TInstant> keys{{key, TInstant::Seconds(1)}};

        NProto::TJobStatus job;
        ToProto(job.mutable_job_id(), TJobId(TGuid::Create()));
        ToProto(job.mutable_observed_keys(), keys);
        ToProto(job.mutable_input_metrics(), *input);

        NProto::TJobStatus decoded;
        ASSERT_TRUE(decoded.ParseFromString(job.SerializeAsString()));
        ValidateJobStatus(decoded);

        auto metrics = New<TNodeInputMetrics>();
        FromProto(metrics.Get(), decoded.input_metrics());
        EXPECT_EQ(metrics->Global.Pivots, input->Global.Pivots);
        EXPECT_EQ(metrics->Global.HeavyHitters, input->Global.HeavyHitters);

        THashMap<TKey, TInstant> observed;
        FromProto(&observed, decoded.observed_keys());
        EXPECT_EQ(observed, keys);
    }
}

TEST(THeartbeatJobStatusTest, RejectsMalformedKeys)
{
    const auto key = MakeKey(i64(-7), ui64(3), 1.5, true, std::string("value"));
    NProto::TJobStatus job;
    ToProto(job.mutable_job_id(), TJobId(TGuid::Create()));
    ToProto(job.mutable_observed_keys(), THashMap<TKey, TInstant>{{key, TInstant::Zero()}});
    auto input = New<TNodeInputMetrics>();
    input->Global.Pivots = {key};
    input->Global.HeavyHitters.emplace_back(0.25, key);
    ToProto(job.mutable_input_metrics(), *input);
    ValidateJobStatus(job);
    EXPECT_EQ(DecodeJobStatusKey(job.input_metrics().global().pivots(0)), key);

    auto* metrics = job.mutable_input_metrics()->mutable_global();
    auto* observed = job.mutable_observed_keys()->mutable_entries(0)->mutable_key();
    const auto valid = *observed;

    for (auto* bytes : {observed, metrics->mutable_pivots(0), metrics->mutable_heavy_hitters(0)->mutable_key()}) {
        for (ssize_t size = 0; size < std::ssize(valid); ++size) {
            *bytes = valid.substr(0, size);
            EXPECT_THROW(ValidateJobStatus(job), std::exception);
        }

        // A version-zero row declares 2^31 - 1 values but contains none.
        bytes->assign("\x00\xff\xff\xff\xff\x07", 6);
        EXPECT_THROW(ValidateJobStatus(job), std::exception);

        *bytes = valid + "extra";
        EXPECT_THROW(ValidateJobStatus(job), std::exception);
        *bytes = valid;
        (*bytes)[0] = 1;
        EXPECT_THROW(ValidateJobStatus(job), std::exception);
        *bytes = valid;
    }

    EXPECT_NO_THROW(ValidateJobStatus(job));
}

TEST(THeartbeatJobStatusTest, RejectsInvalidStreamReports)
{
    NProto::TJobStatus job;
    ToProto(job.mutable_job_id(), TJobId(TGuid::Create()));
    auto& stream = GetOrCreateJobStream(job.mutable_stream_reports(), "out");
    EXPECT_NO_THROW(ValidateJobStatus(job));
    // The state field contains the unknown enum value 123.
    ASSERT_TRUE(stream.ParseFromString("\x10\x7b"));
    EXPECT_THROW(ValidateJobStatus(job), std::exception);

    job.clear_stream_reports();
    job.add_stream_ids("out");
    auto* sample = job.add_inflight_history();
    sample->set_commit_timestamp(123);
    sample->add_bounds()->set_stream_count(2);
    sample->add_stream_indexes(0);
    sample->add_stream_indexes(1);
    EXPECT_THROW(ExtractInflightHistory(&job), std::exception);
    job.add_stream_ids("out");
    EXPECT_THROW(ExtractInflightHistory(&job), std::exception);
}

TEST(THeartbeatJobStatusTest, WindowReportsAreKeyedByStreamInFlowView)
{
    auto feedback = New<TPartitionJobStatus>();
    auto& job = feedback->CurrentJobStatus = New<TJobStatus>();
    ToProto(job->mutable_job_id(), TJobId(TGuid::Create()));
    job->mutable_input_metrics();
    auto& stream = GetOrCreateJobStream(job->mutable_stream_reports(), "out");
    stream.set_state(TJobStatus::TStream::DRAINED);
    stream.mutable_inflight_metrics()->set_unavailable_timestamp(0);
    stream.mutable_inflight_metrics()->set_idle_duration(123'000);
    auto view = ConvertToNode(feedback);
    EXPECT_TRUE(GetNodeByYPath(view, "/current_job_status/input_metrics/global")->AsMap());
    EXPECT_TRUE(GetNodeByYPath(view, "/current_job_status/input_metrics/streams")->AsMap());
    auto value = GetNodeByYPath(view, "/current_job_status/stream_reports/out");
    EXPECT_EQ(ConvertTo<std::string>(GetNodeByYPath(value, "/state")), "drained");
    EXPECT_EQ(ConvertTo<ui64>(GetNodeByYPath(value, "/inflight_metrics/unavailable_instant")), 0u);
    EXPECT_EQ(ConvertTo<i64>(GetNodeByYPath(value, "/inflight_metrics/idle_duration")), 123);
    auto restored = ConvertTo<TPartitionJobStatusPtr>(ConvertToYsonString(feedback));
    EXPECT_EQ(FindJobStream(restored->CurrentJobStatus->stream_reports(), "out")->inflight_metrics().idle_duration(), 123'000u);
}

TEST(THeartbeatJobStatusTest, InvalidCustomPayloadDoesNotInvalidateHeartbeat)
{
    auto feedback = New<TPartitionJobStatus>();
    auto& job = feedback->CurrentJobStatus = New<TJobStatus>();
    ToProto(job->mutable_job_id(), TJobId(TGuid::Create()));
    auto* partition = job->mutable_partition_status();
    partition->set_computation_status("{broken=");
    partition->set_active_source_status("{key=2;}");
    EXPECT_NO_THROW(ValidateJobStatus(*job));
    EXPECT_FALSE(TryParsePartitionStatus(partition->computation_status(), "computation_status", {}));
    EXPECT_FALSE(TryParsePartitionStatus("[]", "computation_status", {}));
    EXPECT_TRUE(TryParsePartitionStatus(partition->active_source_status(), "active_source_status", {}));
    auto value = ConvertToNode(ConvertToYsonString(feedback));
    EXPECT_EQ(ConvertTo<int>(GetNodeByYPath(value, "/current_job_status/partition_status/active_source_status/key")), 2);
}

////////////////////////////////////////////////////////////////////////////////

//! Fake storage handler. Enough for this test since there's no recovery after restart.
class TStorageHandler : public TPersistedStateStorageHandlerBase<std::string>
{
public:
    using TStorageRow = typename TPersistedStateStorageHandlerBase<std::string>::TStorageRow;

    void Select(TSequenceId, std::vector<TStorageRow>&) override
    { }

    void Execute(std::vector<TStorageRow>&&, const std::vector<TSequenceId>&, bool, const std::vector<TPersistedStateCommitContext*>&) override
    { }
};

////////////////////////////////////////////////////////////////////////////////

TEST(TFlowLayoutMutationTest, CreatePartition)
{
    auto keeper = New<TFlowViewKeeper>();
    keeper->Init(New<TFlowState>(), New<TFlowEphemeralState>(), New<TVersionedPipelineSpec>(), New<TVersionedDynamicPipelineSpec>());
    EXPECT_EQ(keeper->GetFlowView()->State->ExecutionSpec->Layout->Partitions.size(), 0ull);

    auto partition = New<TPartition>();
    partition->PartitionId = TPartitionId(TPartitionId::TUnderlying::Create());
    partition->ComputationId = "abc";
    partition->State = EPartitionState::Executing;
    partition->StateEpoch = 1;
    partition->StateTimestamp = TInstant::Now();
    partition->LowerKey = MakeUintKey(1);
    partition->UpperKey = MakeUintKey(10);
    auto flowState = New<TFlowState>();
    auto storageHandler = New<TStorageHandler>();
    auto persistedControl = New<TPersistedStateControl<std::string>>(storageHandler);
    flowState->AttachToControl(persistedControl);
    persistedControl->Recover();
    flowState->StartMutation();
    flowState->ExecutionSpec->Layout->CreatePartition(partition);
    EXPECT_EQ(flowState->ExecutionSpec->Layout->GetUpdated(), 1);
    flowState->CommitMutation();

    keeper->SetStates(flowState, {});

    EXPECT_EQ(keeper->GetFlowView()->State->ExecutionSpec->Layout->Partitions.size(), 1ull);
}

////////////////////////////////////////////////////////////////////////////////

TEST(TFlowLayoutMutationTest, ResourceInstanceSnapshotsAndDeltas)
{
    auto state = New<TFlowState>();
    auto control = New<TPersistedStateControl<std::string>>(New<TStorageHandler>());
    state->AttachToControl(control);
    control->Recover();
    auto layout = state->ExecutionSpec->Layout;
    auto follower = New<TFlowLayout>();
    state->StartMutation();
    auto instance = New<TResourceInstance>();
    instance->ResourceInstanceId = TResourceInstanceId(TGuid::Create());
    instance->ResourceId = TResourceId("resource");
    instance->WorkerAddress = "worker";
    instance->WorkerIncarnationId = TIncarnationId(TGuid::Create());
    layout->ResourceInstances.emplace(instance->ResourceInstanceId, instance);
    auto snapshot = layout->Clone();
    snapshot->CreateSnapshot(false);
    EXPECT_EQ(snapshot->ResourceInstances.size(), 1u);
    state->CommitMutation();
    follower->Apply(layout->Follow(TSequenceId(0)));
    ASSERT_EQ(follower->ResourceInstances.size(), 1u);
    EXPECT_EQ(follower->ResourceInstances.at(instance->ResourceInstanceId)->ResourceId, instance->ResourceId);
    const auto additionVersion = layout->GetVersion();
    state->StartMutation();
    layout->ResourceInstances.erase(instance->ResourceInstanceId);
    state->CommitMutation();
    EXPECT_GT(layout->GetVersion(), additionVersion);
    follower->Apply(layout->Follow(TSequenceId(additionVersion.Underlying())));
    EXPECT_EQ(follower->ResourceInstances.size(), 0u);
    EXPECT_EQ(snapshot->ResourceInstances.size(), 1u);
}

////////////////////////////////////////////////////////////////////////////////

TEST(TFlowLayoutMutationTest, ExecutionSpecUpdateRejectsSupersededSnapshot)
{
    auto state = New<TFlowState>();
    auto control = New<TPersistedStateControl<std::string>>(New<TStorageHandler>());
    state->AttachToControl(control);
    control->Recover();
    auto layout = state->ExecutionSpec->Layout;
    auto workerSpec = New<TExecutionSpec>();
    auto instance = New<TResourceInstance>();
    instance->ResourceInstanceId = TResourceInstanceId(TGuid::Create());
    instance->ResourceId = TResourceId("resource");
    instance->WorkerAddress = "worker";
    instance->WorkerIncarnationId = TIncarnationId(TGuid::Create());
    state->StartMutation();
    layout->ResourceInstances.emplace(instance->ResourceInstanceId, instance);
    state->CommitMutation();
    auto snapshot = state->ExecutionSpec->Clone();
    snapshot->CreateSnapshot();
    const auto snapshotVersion = snapshot->Layout->GetVersion();

    state->StartMutation();
    layout->ResourceInstances.erase(instance->ResourceInstanceId);
    auto replacement = CloneYsonStruct(instance);
    replacement->ResourceInstanceId = TResourceInstanceId(TGuid::Create());
    layout->ResourceInstances.emplace(replacement->ResourceInstanceId, replacement);
    state->CommitMutation();

    EXPECT_EQ(snapshot->Layout->GetVersion(), snapshotVersion);
    EXPECT_TRUE(snapshot->Layout->ResourceInstances.contains(instance->ResourceInstanceId));
    auto workerVersions = BuildExecutionSpecVersions(workerSpec);
    EXPECT_THROW(PrepareExecutionSpecUpdate(snapshot, workerVersions), std::exception);

    auto freshSnapshot = state->ExecutionSpec->Clone();
    freshSnapshot->CreateSnapshot();
    auto [update, rows] = PrepareExecutionSpecUpdate(freshSnapshot, workerVersions);
    workerSpec = ApplyExecutionSpecUpdate(workerSpec, update, rows);
    EXPECT_EQ(workerSpec->Layout->GetVersion(), freshSnapshot->Layout->GetVersion());
    EXPECT_FALSE(workerSpec->Layout->ResourceInstances.contains(instance->ResourceInstanceId));
    EXPECT_TRUE(workerSpec->Layout->ResourceInstances.contains(replacement->ResourceInstanceId));
}

////////////////////////////////////////////////////////////////////////////////

TEST(TFlowViewSerializeTest, RendersLayoutButKeepsDefaultEmpty)
{
    auto flowState = New<TFlowState>();
    auto storageHandler = New<TStorageHandler>();
    auto persistedControl = New<TPersistedStateControl<std::string>>(storageHandler);
    flowState->AttachToControl(persistedControl);
    persistedControl->Recover();
    flowState->StartMutation();

    auto partition = New<TPartition>();
    partition->PartitionId = TPartitionId(TGuid::Create());
    partition->ComputationId = "comp";
    partition->State = EPartitionState::Executing;
    partition->StateEpoch = 1;
    partition->StateTimestamp = TInstant::Seconds(100);
    flowState->ExecutionSpec->Layout->CreatePartition(partition);

    auto job = New<TJob>();
    job->JobId = TJobId(TGuid::Create());
    job->WorkerAddress = "worker";
    job->PartitionId = partition->PartitionId;
    flowState->ExecutionSpec->Layout->CreateJob(job);
    flowState->CommitMutation();

    auto keeper = New<TFlowViewKeeper>();
    keeper->Init(New<TFlowState>(), New<TFlowEphemeralState>(), New<TVersionedPipelineSpec>(), New<TVersionedDynamicPipelineSpec>());
    keeper->SetStates(flowState, New<TFlowEphemeralState>());
    auto flowView = keeper->GetFlowView();

    // The rendered (UI) form streams the layout as partitions/jobs.
    auto rendered = flowView->SerializeAsYsonString();
    EXPECT_TRUE(TryGetAny(rendered.AsStringBuf(), "/state/execution_spec/layout/partitions/" + ToString(partition->PartitionId)));
    EXPECT_TRUE(TryGetAny(rendered.AsStringBuf(), "/state/execution_spec/layout/jobs/" + ToString(job->JobId)));

    // Invariant: the layout's default (persisted) serialization stays empty — the render above must
    // not leak into how the state struct serializes by default.
    EXPECT_FALSE(TryGetAny(ConvertToYsonString(flowView->State->ExecutionSpec->Layout).AsStringBuf(), "/partitions"));
}

////////////////////////////////////////////////////////////////////////////////

TEST(TFlowLayoutMutationTest, Multithread)
{
    constexpr ssize_t numPartitions = 8;
    constexpr ssize_t numReaders = 10;
    constexpr ssize_t waitTime = 10;

    std::string someWorker = "worker";
    TComputationId someComputation = "computation";
    TIncarnationId someIncarnationId = TIncarnationId(TGuid::Create());
    TPartitionId partitionIds[numPartitions];
    for (auto& partitionId : partitionIds) {
        partitionId = TPartitionId(TGuid::Create());
    }
    TJobId jobIds[numPartitions];
    for (auto& jobId : jobIds) {
        jobId = TJobId(TGuid::Create());
    }

    auto flowState = New<TFlowState>();
    auto storageHandler = New<TStorageHandler>();
    auto persistedControl = New<TPersistedStateControl<std::string>>(storageHandler);
    flowState->AttachToControl(persistedControl);
    persistedControl->Recover();
    auto ephemeralState = New<TFlowEphemeralState>();
    ephemeralState->WorkerIncarnationsJobs[someIncarnationId];
    auto keeper = New<TFlowViewKeeper>();
    keeper->Init(flowState, ephemeralState, New<TVersionedPipelineSpec>(), New<TVersionedDynamicPipelineSpec>());

    std::atomic<bool> done = false;

    auto writerFunc = [&] {
        while (!done) {
            auto currentFlowView = keeper->GetFlowView();

            auto newFlowView = currentFlowView->CopyPtr();
            newFlowView->State = newFlowView->State->Clone();
            newFlowView->EphemeralState = CloneYsonStruct(newFlowView->EphemeralState);
            newFlowView->State->StartMutation();

            const auto& layout = newFlowView->State->ExecutionSpec->Layout;
            int i = RandomNumber<ui64>(numPartitions);
            if (layout->Partitions.contains(partitionIds[i])) {
                layout->RemoveJob(jobIds[i], EJobFinishReason::Unknown);
                layout->RemovePartition(partitionIds[i]);
                EraseOrCrash(newFlowView->EphemeralState->WorkerIncarnationsJobs[someIncarnationId], jobIds[i]);
            } else {
                auto partition = New<TPartition>();
                partition->PartitionId = partitionIds[i];
                partition->ComputationId = someComputation;
                partition->State = EPartitionState::Executing;
                partition->StateEpoch = 1;
                partition->StateTimestamp = TInstant::Now();
                layout->CreatePartition(partition);
                auto job = New<TJob>();
                job->JobId = jobIds[i];
                job->WorkerAddress = someWorker;
                job->WorkerIncarnationId = someIncarnationId;
                job->PartitionId = partitionIds[i];
                layout->CreateJob(job);
                EmplaceOrCrash(newFlowView->EphemeralState->WorkerIncarnationsJobs[someIncarnationId], jobIds[i]);
            }
            newFlowView->State->CommitMutation();
            keeper->SetStates(newFlowView->State, newFlowView->EphemeralState);
        }
    };

    auto readerFunc = [&] {
        while (!done) {
            auto currentFlowView = keeper->GetFlowView();
            for (const auto& id : currentFlowView->EphemeralState->WorkerIncarnationsJobs[someIncarnationId]) {
                GetOrCrash(currentFlowView->State->ExecutionSpec->Layout->Jobs, id);
            }
        }
    };

    std::vector<std::thread> threads;
    threads.push_back(std::thread(writerFunc));
    for (size_t i = 0; i < numReaders; i++) {
        threads.push_back(std::thread(readerFunc));
    }

    sleep(waitTime);
    done = true;
    for (auto& thread : threads) {
        thread.join();
    }
}

////////////////////////////////////////////////////////////////////////////////

TEST(TFlowViewKeeperTest, SetFeedbackFencesOnStaleSpecVersion)
{
    auto keeper = New<TFlowViewKeeper>();
    auto specV0 = New<TVersionedPipelineSpec>();
    keeper->Init(New<TFlowState>(), New<TFlowEphemeralState>(), specV0, New<TVersionedDynamicPipelineSpec>());

    // Reader captures spec version under which CollectFeedback is computed.
    auto snapshot = keeper->GetFlowView();
    auto expectedSpecVersion = snapshot->CurrentSpec->GetVersion();

    // Barrier crossed: a new static spec is installed, dropping the previous feedback.
    auto specV1 = New<TVersionedPipelineSpec>();
    specV1->Bump(TestVersionProvider());
    keeper->SetSpecs(specV1, std::nullopt);
    EXPECT_NE(expectedSpecVersion, keeper->GetFlowView()->CurrentSpec->GetVersion());
    EXPECT_TRUE(keeper->GetFlowView()->Feedback->PartitionJobStatuses.empty());

    // Stale feedback computed before the barrier must not clobber the post-barrier empty feedback.
    auto staleFeedback = New<TFlowFeedback>();
    staleFeedback->PartitionJobStatuses.emplace(TPartitionId(TGuid::Create()), New<TPartitionJobStatus>());
    EXPECT_FALSE(keeper->SetFeedback(staleFeedback, expectedSpecVersion));
    EXPECT_TRUE(keeper->GetFlowView()->Feedback->PartitionJobStatuses.empty());

    // Feedback computed against the current spec version installs cleanly.
    auto freshFeedback = New<TFlowFeedback>();
    freshFeedback->PartitionJobStatuses.emplace(TPartitionId(TGuid::Create()), New<TPartitionJobStatus>());
    EXPECT_TRUE(keeper->SetFeedback(freshFeedback, keeper->GetFlowView()->CurrentSpec->GetVersion()));
    EXPECT_EQ(keeper->GetFlowView()->Feedback->PartitionJobStatuses.size(), 1ull);
}

////////////////////////////////////////////////////////////////////////////////

TEST(TInputMetricsAggregationTest, IgnoresStaleJobStatuses)
{
    const TComputationId computationId("computation");
    const TInstant staleUpdateTime = TInstant::Seconds(50);
    const TInstant minUpdateTime = TInstant::Seconds(100);
    const TInstant freshUpdateTime = TInstant::Seconds(200);

    auto flowState = New<TFlowState>();
    auto storageHandler = New<TStorageHandler>();
    auto persistedControl = New<TPersistedStateControl<std::string>>(storageHandler);
    flowState->AttachToControl(persistedControl);
    persistedControl->Recover();
    flowState->StartMutation();

    auto addPartition = [&] {
        auto partition = New<TPartition>();
        partition->PartitionId = TPartitionId(TGuid::Create());
        partition->ComputationId = computationId;
        partition->State = EPartitionState::Executing;
        partition->StateEpoch = 1;
        partition->StateTimestamp = TInstant::Seconds(1);
        flowState->ExecutionSpec->Layout->CreatePartition(partition);
        return partition->PartitionId;
    };

    auto stalePartitionId = addPartition();
    auto freshPartitionId = addPartition();
    flowState->CommitMutation();

    auto flowView = New<TFlowView>();
    flowView->State = flowState;
    flowView->Feedback = New<TFlowFeedback>();

    auto addStatus = [&] (TPartitionId partitionId, TInstant updateTime, double messagesPerSecond) {
        auto inputMetrics = New<TNodeInputMetrics>();
        inputMetrics->Global.MessagesPerSecond = messagesPerSecond;

        auto jobStatus = New<TJobStatus>();
        ToProto(jobStatus->mutable_input_metrics(), *inputMetrics);

        auto partitionJobStatus = New<TPartitionJobStatus>();
        partitionJobStatus->CurrentJobStatusUpdateTime = updateTime;
        partitionJobStatus->CurrentJobStatus = std::move(jobStatus);
        flowView->Feedback->PartitionJobStatuses.emplace(partitionId, std::move(partitionJobStatus));
    };

    addStatus(stalePartitionId, staleUpdateTime, 100.0);
    addStatus(freshPartitionId, freshUpdateTime, 5.0);

    auto metrics = AggregateInputMetricsByComputation(flowView, minUpdateTime);
    ASSERT_EQ(metrics.size(), 1u);
    const auto& computationMetrics = GetOrCrash(metrics, computationId);
    ASSERT_TRUE(computationMetrics->Global);
    EXPECT_DOUBLE_EQ(computationMetrics->Global->Total.MessagesPerSecond, 5.0);
    EXPECT_DOUBLE_EQ(computationMetrics->Global->Avg.MessagesPerSecond, 5.0);
    EXPECT_DOUBLE_EQ(computationMetrics->Global->Max.MessagesPerSecond, 5.0);

    EXPECT_TRUE(AggregateInputMetricsByComputation(flowView, freshUpdateTime + TDuration::Seconds(1)).empty());
}

////////////////////////////////////////////////////////////////////////////////

TEST(TPerformanceMetricsAggregationTest, RatesAggregateButJobIdentityDoesNot)
{
    auto makeMetrics = [] (double cpu, double messages, TInstant startTime) {
        TJobStatus::TNodePerformanceMetrics metrics;
        metrics.set_cpu_usage_10m(cpu);
        metrics.set_messages_per_second_10m(messages);
        metrics.set_metrics_start_time(startTime.MicroSeconds());
        metrics.set_flow_core_version("v1");
        metrics.set_pipeline_spec_version(7);
        return metrics;
    };

    auto first = makeMetrics(1.0, 100.0, TInstant::Seconds(10));
    auto second = makeMetrics(3.0, 300.0, TInstant::Seconds(20));
    auto aggregated = AggregateNodePerformanceMetrics({&first, &second});

    EXPECT_DOUBLE_EQ(*aggregated->Total->MessagesPerSecond10m, 400.0);
    EXPECT_DOUBLE_EQ(*aggregated->Avg->MessagesPerSecond10m, 200.0);
    EXPECT_DOUBLE_EQ(*aggregated->Max->MessagesPerSecond10m, 300.0);
    EXPECT_DOUBLE_EQ(*aggregated->Total->CpuUsage10m, 4.0);

    for (const auto& metrics : {aggregated->Total, aggregated->Avg, aggregated->Max}) {
        EXPECT_FALSE(metrics->MetricsStartTime.has_value());
        EXPECT_FALSE(metrics->FlowCoreVersion.has_value());
        EXPECT_FALSE(metrics->PipelineSpecVersion.has_value());
    }
}

////////////////////////////////////////////////////////////////////////////////

//! A binary rollback loads persisted state written by a newer binary: fields it does not know
//! must be dropped, not rejected.
TEST(TPersistedStateCompatibilityTest, UnknownFieldsAreDropped)
{
    auto partition = ConvertTo<TPartitionPtr>(TYsonString(TString(
        "{partition_id=\"1-2-3-4\"; computation_id=c; state_epoch=1; state_timestamp=1; future_field=#}")));
    EXPECT_EQ(partition->ComputationId, TComputationId("c"));

    auto flowState = ConvertTo<TFlowStatePtr>(TYsonString(TString(
        "{balancer_state={groups={g={worker_coef_edges={a={b={from=a; to=b; obs=0.1; weight=1.0; updated_at=1; future_field=1}}}}}; "
        "partition_histories={\"1-2-3-4\"={worker_address=w; cpu_usage=1.0; future_field=1}}; future_field=1}; future_field=1}")));
    ASSERT_EQ(flowState->BalancerState->Groups.size(), 1u);
    EXPECT_EQ(flowState->BalancerState->Groups.at(TWorkerGroupId("g"))->WorkerCoefEdges.at("a").size(), 1u);
    ASSERT_EQ(flowState->BalancerState->PartitionHistories.size(), 1u);
    EXPECT_EQ(flowState->BalancerState->PartitionHistories.begin()->second->WorkerAddress, "w");
}

////////////////////////////////////////////////////////////////////////////////

TEST(TExecutionSpecEpochTest, AdvancesForEveryVersionComponent)
{
    auto versions = New<TExecutionSpecVersions>();
    i64 nextClockVersion = static_cast<i64>(
        NTransactionClient::TimestampFromUnixTime(1'784'633'264).Underlying());

    auto updateClockVersion = [&] (TVersion& version) {
        const auto previousEpoch = versions->GetEpoch();
        version = TVersion(++nextClockVersion);
        EXPECT_GT(versions->GetEpoch(), previousEpoch);
    };

    updateClockVersion(versions->PipelineStateVersion);
    updateClockVersion(versions->PipelineSpecVersion);
    updateClockVersion(versions->ExtendedPipelineSpecVersion);
    updateClockVersion(versions->DynamicPipelineSpecVersion);

    const auto previousEpoch = versions->GetEpoch();
    versions->LayoutVersion = TVersion(1);
    EXPECT_GT(versions->GetEpoch(), previousEpoch);
}

TEST(TExecutionSpecEpochTest, RemainsPositivePastTheOld2038OverflowBoundary)
{
    const i64 clockVersion = static_cast<i64>(
        NTransactionClient::TimestampFromUnixTime(1ULL << 31).Underlying());
    auto versions = New<TExecutionSpecVersions>();
    versions->PipelineStateVersion = TVersion(clockVersion + 1);
    versions->PipelineSpecVersion = TVersion(clockVersion + 2);
    versions->ExtendedPipelineSpecVersion = TVersion(clockVersion + 3);
    versions->DynamicPipelineSpecVersion = TVersion(clockVersion + 4);
    versions->LayoutVersion = TVersion(5);

    EXPECT_EQ(versions->GetEpoch(), clockVersion + 9);
    EXPECT_GT(versions->GetEpoch(), 0);
}

////////////////////////////////////////////////////////////////////////////////

//! Must return synced FlowView for testing.
TFlowViewPtr CreateSyncedFlowView()
{
    return New<TFlowView>();
}

TExecutionSpecPtr RunExecutionSpecHeartbeat(const TExecutionSpecPtr& controller, TExecutionSpecPtr* worker)
{
    auto versions = ConvertTo<TExecutionSpecVersionsPtr>(ConvertToYsonString(BuildExecutionSpecVersions(*worker)));
    auto [update, rows] = PrepareExecutionSpecUpdate(controller, versions);
    auto decodedUpdate = ConvertTo<TExecutionSpecPtr>(ConvertToYsonString(update));
    *worker = ApplyExecutionSpecUpdate(*worker, decodedUpdate, rows);
    return decodedUpdate;
}

TEST(TFlowCoreTargetTest, FollowsExecutionSpecUpdates)
{
    auto controllerSpec = New<TExecutionSpec>();
    auto workerSpec = New<TExecutionSpec>();

    for (const auto& target : {"first-core-target", "second-core-target", ""}) {
        controllerSpec->FlowCoreTarget->TrySetValue(TFlowCoreTarget(target), TestVersionProvider());
        RunExecutionSpecHeartbeat(controllerSpec, &workerSpec);
        EXPECT_EQ(workerSpec->FlowCoreTarget->GetValue(), controllerSpec->FlowCoreTarget->GetValue());
        EXPECT_EQ(workerSpec->FlowCoreTarget->GetVersion(), controllerSpec->FlowCoreTarget->GetVersion());

        RunExecutionSpecHeartbeat(controllerSpec, &workerSpec);
        EXPECT_EQ(workerSpec->FlowCoreTarget->GetValue(), controllerSpec->FlowCoreTarget->GetValue());
        EXPECT_EQ(workerSpec->FlowCoreTarget->GetVersion(), controllerSpec->FlowCoreTarget->GetVersion());
    }
}

TEST(TExecutionSpecEpochTest, DynamicSpecUpdateAdvancesEpochPastNewerPipelineState)
{
    auto controller = ConvertTo<TExecutionSpecPtr>(TYsonStringBuf(R"({
        pipeline_state={version=102};
        dynamic_pipeline_spec={version=100};
    })"));
    auto worker = New<TExecutionSpec>();
    auto heartbeat = [&] {
        auto update = RunExecutionSpecHeartbeat(controller, &worker);
        EXPECT_EQ(worker->DynamicPipelineSpec->GetVersion(), controller->DynamicPipelineSpec->GetVersion());
        EXPECT_EQ(worker->PipelineState->GetVersion(), TVersion(102));
        EXPECT_EQ(worker->GetEpoch(), controller->GetEpoch());
        EXPECT_EQ(BuildExecutionSpecVersions(worker)->GetEpoch(), controller->GetEpoch());
        return update->ExecutionConfigVersion;
    };

    EXPECT_EQ(heartbeat(), TVersion(0));
    EXPECT_EQ(worker->GetEpoch(), 102);

    controller->DynamicPipelineSpec = ConvertTo<TVersionedDynamicPipelineSpecPtr>(TYsonStringBuf("{version=101}"));
    controller->ExecutionConfigVersion = TVersion(103);
    EXPECT_EQ(heartbeat(), TVersion(103));
    EXPECT_EQ(heartbeat(), TVersion(0));
    EXPECT_EQ(worker->GetEpoch(), 103);

    worker = New<TExecutionSpec>();
    EXPECT_EQ(heartbeat(), TVersion(103));
    auto versions = BuildExecutionSpecVersions(worker);
    versions->LayoutVersion = TVersion(1);
    EXPECT_EQ(versions->GetEpoch(), 104);
}

TEST(TExecutionSpecEpochTest, InputProgressFollowsHeartbeatsWithoutChangingEpoch)
{
    const TStreamId streamId("input");
    auto controller = New<TExecutionSpec>();
    auto worker = New<TExecutionSpec>();
    controller->ExecutionConfigVersion = TVersion(123);
    const auto epoch = controller->GetEpoch();
    auto heartbeat = [&] {
        auto update = RunExecutionSpecHeartbeat(controller, &worker);
        EXPECT_EQ(controller->GetEpoch(), epoch);
        EXPECT_EQ(worker->GetEpoch(), epoch);
        EXPECT_EQ(BuildExecutionSpecVersions(worker)->GetEpoch(), epoch);
        return update->InputStreamsProgress->GetVersion();
    };

    auto progress = New<TStreamProgress>();
    progress->Epoch = epoch;
    progress->State = EStreamState::Drained;
    progress->SystemWatermark = TSystemTimestamp(10);
    progress->EventWatermark = TSystemTimestamp(7);
    ASSERT_TRUE(controller->InputStreamsProgress->TrySetValue({{streamId, progress}}, TestVersionProvider()));
    EXPECT_EQ(heartbeat(), controller->InputStreamsProgress->GetVersion());
    const auto& received = GetOrCrash(worker->InputStreamsProgress->GetValue(), streamId);
    EXPECT_EQ(received->Epoch, epoch);
    EXPECT_EQ(received->State, EStreamState::Drained);
    EXPECT_EQ(received->SystemWatermark, TSystemTimestamp(10));
    EXPECT_EQ(received->EventWatermark, TSystemTimestamp(7));

    EXPECT_EQ(heartbeat(), TVersion(0));
    EXPECT_TRUE(worker->InputStreamsProgress->GetValue().contains(streamId));

    ASSERT_TRUE(controller->InputStreamsProgress->TrySetValue({}, TestVersionProvider()));
    EXPECT_EQ(heartbeat(), controller->InputStreamsProgress->GetVersion());
    EXPECT_TRUE(worker->InputStreamsProgress->GetValue().empty());
}

TEST(TFlowCoreTargetTest, EmptyTargetPasses)
{
    auto flowView = CreateSyncedFlowView();
    EXPECT_TRUE(flowView->State->ExecutionSpec->FlowCoreTarget->GetValue().Underlying().empty());
    EXPECT_TRUE(CheckFlowCoreTarget(flowView, GetBinaryChecksum()));
}

TEST(TFlowCoreTargetTest, MatchingTargetPasses)
{
    auto flowView = CreateSyncedFlowView();
    flowView->State->ExecutionSpec->FlowCoreTarget->TrySetValue(TFlowCoreTarget(GetBinaryChecksum()), TestVersionProvider());
    EXPECT_TRUE(CheckFlowCoreTarget(flowView, GetBinaryChecksum()));
}

TEST(TFlowCoreTargetTest, MismatchingTargetFails)
{
    auto flowView = CreateSyncedFlowView();
    flowView->State->ExecutionSpec->FlowCoreTarget->TrySetValue(TFlowCoreTarget("mismatch_version"), TestVersionProvider());
    EXPECT_FALSE(CheckFlowCoreTarget(flowView, GetBinaryChecksum()));
}

////////////////////////////////////////////////////////////////////////////////

} // namespace
} // namespace NYT::NFlow
