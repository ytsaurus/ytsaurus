#include <yt/yt/flow/library/cpp/common/persisted_state_control.h>

#include <yt/yt/flow/library/cpp/throughput_autoscaler/processing_meter.h>

#include <yt/yt/core/misc/collection_helpers.h>

#include <library/cpp/testing/gtest/gtest.h>

namespace NYT::NFlow {
namespace {

using NYT::ToProto;

TEST(TProcessingMeterTest, SourceContributionsAreSummedWithoutExtrapolation)
{
    const TComputationId computationId("source");
    const TStreamId first("first");
    const TStreamId second("second");
    auto flowView = New<TFlowView>();
    auto control = New<TPersistedStateControl<std::string>>(New<TNullStorageHandler<std::string>>());
    flowView->State->AttachToControl(control);
    control->Recover();
    flowView->State->StartMutation();
    std::vector<TJobStatusPtr> jobs;
    std::vector<TPartitionId> partitions;
    for (int index = 0; index < 3; ++index) {
        auto partition = New<TPartition>();
        partition->PartitionId = TPartitionId(TGuid::Create());
        partition->ComputationId = computationId;
        partition->State = EPartitionState::Executing;
        partition->CurrentJobId = TJobId(TGuid::Create());
        flowView->State->ExecutionSpec->Layout->Partitions.emplace(partition->PartitionId, partition);
        auto job = New<TJobStatus>();
        ToProto(job->mutable_job_id(), *partition->CurrentJobId);
        job->set_inited_time(TInstant::Seconds(1).MicroSeconds());
        job->set_update_time(TInstant::Seconds(100).MicroSeconds());
        job->mutable_processing_observation();
        job->mutable_processing_observation()->set_sequence(1);
        job->mutable_processing_observation()->set_captured_at(TInstant::Seconds(100).MicroSeconds());
        auto node = New<TNodeTraverseData>();
        for (const auto& streamId : {first, second}) {
            auto stream = New<TStreamTraverseData>();
            stream->InflightMetrics = New<TInflightMetrics>();
            const bool active = (streamId == first) == (index == 0);
            stream->InflightMetrics->ReadyCount = active ? 20 : 0;
            stream->InflightMetrics->OfferedCountPerSec = active ? 10 : 0;
            stream->InflightMetrics->ReadRateLimit = active ? 12 : 0;
            stream->InflightMetrics->ProcessedCountPerSec = active ? 9 : 0;
            node->Streams[streamId] = stream;
        }
        ToProto(job->mutable_traverse(), *node);
        auto status = New<TPartitionJobStatus>();
        status->CurrentJobId = partition->CurrentJobId;
        status->CurrentJobStatus = job;
        flowView->Feedback->PartitionJobStatuses[partition->PartitionId] = status;
        partitions.push_back(partition->PartitionId);
        jobs.push_back(job);
    }
    flowView->State->CommitMutation();
    flowView->Feedback->UpdateTime = TInstant::Seconds(100);
    auto spec = New<TComputationSpec>();
    spec->SourceStreams[first] = New<TSourceSpec>();
    spec->SourceStreams[second] = New<TSourceSpec>();
    TProcessingMeter meter;
    TProcessingMeter::TComputations computations{
        {
            computationId,
            {
                .Spec = spec,
                .Period = TDuration::Minutes(3),
            },
        },
    };
    const auto config = New<TThroughputSpec>();
    auto collect = [&] {
        return GetOrCrash(meter.Collect(flowView->State, flowView, config, computations), computationId);
    };
    auto sample = collect();
    EXPECT_EQ(GetOrCrash(sample.Streams, first).Offered, 10);
    EXPECT_EQ(GetOrCrash(sample.Streams, second).Offered, 20);
    EXPECT_EQ(GetOrCrash(sample.Streams, second).Ready, 40);
    EXPECT_EQ(GetOrCrash(sample.Streams, second).ReadRateLimit, 24);
    EXPECT_EQ(GetOrCrash(sample.Streams, second).Processed, 18);

    auto* metrics = GetOrCreateJobStream(jobs[1]->mutable_traverse()->mutable_streams(), second.Underlying()).mutable_inflight_metrics();
    metrics->clear_read_rate_limit();
    metrics->clear_offered_count_per_sec();
    sample = collect();
    EXPECT_EQ(GetOrCrash(sample.Streams, second).Offered, 10);
    EXPECT_EQ(GetOrCrash(sample.Streams, second).Ready, 40);
    EXPECT_EQ(GetOrCrash(sample.Streams, first).Offered, 10);

    flowView->State->ExecutionSpec->PipelineSpec->GetValue()->ExperimentalProgressMode = EProgressMode::InflightWindows;
    for (const auto& job : jobs) {
        job->mutable_stream_reports()->Swap(job->mutable_traverse()->mutable_streams());
        job->clear_traverse();
    }
    sample = collect();
    EXPECT_TRUE(sample.AllJobsHealthy);
    EXPECT_EQ(GetOrCrash(sample.Streams, first).ReadRateLimit, 12);
    EXPECT_EQ(GetOrCrash(sample.Streams, first).Processed, 9);
    EXPECT_FALSE(GetOrCrash(sample.Streams, second).ReadRateLimit);
    EXPECT_EQ(GetOrCrash(sample.Streams, second).Offered, 10);
    EXPECT_EQ(GetOrCrash(sample.Streams, second).Ready, 40);
    EXPECT_EQ(GetOrCrash(sample.Streams, first).Offered, 10);

    auto* streams = jobs[0]->mutable_stream_reports();
    ASSERT_EQ(streams->ids(0), first.Underlying());
    streams->mutable_ids()->DeleteSubrange(0, 1);
    streams->mutable_values()->DeleteSubrange(0, 1);
    sample = collect();
    EXPECT_FALSE(GetOrCrash(sample.Streams, first).ReadRateLimit);

    flowView->Feedback->PartitionJobStatuses.erase(partitions[0]);
    sample = collect();
    EXPECT_FALSE(sample.AllJobsHealthy);
    EXPECT_FALSE(GetOrCrash(sample.Streams, first).Offered);
    EXPECT_FALSE(GetOrCrash(sample.Streams, second).Ready);
}

} // namespace
} // namespace NYT::NFlow
