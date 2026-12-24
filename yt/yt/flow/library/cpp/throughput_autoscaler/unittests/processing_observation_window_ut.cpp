#include <yt/yt/flow/library/cpp/throughput_autoscaler/processing_observation_window.h>

#include <library/cpp/testing/gtest/gtest.h>

namespace NYT::NFlow {
namespace {

using NYT::ToProto;

////////////////////////////////////////////////////////////////////////////////

const auto StartTime = TInstant::Seconds(1000);
using EAddResult = EProcessingObservationAddResult;

class TProcessingObservationWindowTest
    : public ::testing::Test
{
protected:
    TJobId JobId_ = TJobId(TGuid::Create());
    TProcessingObservationWindow Window_{JobId_};

    TJobStatusPtr MakeStatus(int seconds, i64 sequence, i64 count)
    {
        auto result = New<TJobStatus>();
        ToProto(result->mutable_job_id(), JobId_);
        result->set_epoch(7);
        result->set_inited_time(StartTime.MicroSeconds());
        result->set_update_time((StartTime + TDuration::Seconds(seconds)).MicroSeconds());
        auto* observation = result->mutable_processing_observation();
        observation->set_spec_generation(7);
        observation->set_sequence(sequence);
        observation->set_captured_at(result->update_time());
        observation->set_processed_count(count);
        observation->set_processed_byte_size(count * 10);
        observation->set_processing_time(TDuration::MilliSeconds(count).MicroSeconds());
        observation->set_input_waiting_time(TDuration::MilliSeconds(2 * count).MicroSeconds());
        observation->set_output_waiting_time(TDuration::MilliSeconds(3 * count).MicroSeconds());
        observation->set_other_waiting_time(TDuration::MilliSeconds(4 * count).MicroSeconds());
        return result;
    }

    void Add(int seconds, i64 sequence, i64 count)
    {
        auto status = MakeStatus(seconds, sequence, count);
        ASSERT_EQ(Window_.Add(*status, TInstant::MicroSeconds(status->update_time())), EProcessingObservationAddResult::Accepted);
    }
};

TEST_F(TProcessingObservationWindowTest, RejectsMissingFailedAndFutureObservations)
{
    auto status = MakeStatus(10, 1, 100);
    EXPECT_EQ(Window_.Add(*status, StartTime), EProcessingObservationAddResult::Rejected);
    status->set_update_time(StartTime.MicroSeconds());
    EXPECT_EQ(Window_.Add(*status, StartTime), EProcessingObservationAddResult::Rejected);
    status->mutable_processing_observation()->set_captured_at(StartTime.MicroSeconds());
    ToProto(status->mutable_error(), TError("Failed epoch"));
    EXPECT_EQ(Window_.Add(*status, StartTime), EProcessingObservationAddResult::Rejected);
    status->clear_error();
    status->set_is_finished(true);
    EXPECT_EQ(Window_.Add(*status, StartTime), EProcessingObservationAddResult::Rejected);
    status->set_is_finished(false);
    status->clear_processing_observation();
    EXPECT_EQ(Window_.Add(*status, StartTime), EProcessingObservationAddResult::Rejected);
    EXPECT_FALSE(Window_.GetCoverage());
}

TEST_F(TProcessingObservationWindowTest, AcceptsCommittedObservationDuringRetry)
{
    auto status = MakeStatus(0, 1, 100);
    ToProto(&(*status->mutable_retryable_errors())["source"], TError("Retrying input"));
    EXPECT_EQ(Window_.Add(*status, StartTime), EProcessingObservationAddResult::Accepted);
}

TEST_F(TProcessingObservationWindowTest, DelayedReportDoesNotReplaceNewerCounters)
{
    Add(10, 2, 100);
    auto delayed = MakeStatus(0, 1, 0);
    EXPECT_EQ(Window_.Add(*delayed, StartTime + TDuration::Seconds(20)), EProcessingObservationAddResult::Rejected);
    Add(20, 3, 200);
    ASSERT_FALSE(Window_.GetIntervals().empty());
    EXPECT_EQ(Window_.GetIntervals().back().Statistics.ProcessedCount, 100);
}

TEST_F(TProcessingObservationWindowTest, AccumulatesDistinctPublicationsAtTheSameTimestamp)
{
    Add(0, 1, 0);
    Add(10, 2, 100);
    Add(10, 3, 150);
    Add(20, 4, 250);
    ASSERT_EQ(Window_.GetIntervals().size(), 2u);
    EXPECT_EQ(Window_.GetIntervals().front().Statistics.ProcessedCount, 150);
    ASSERT_FALSE(Window_.GetIntervals().empty());
    EXPECT_EQ(Window_.GetIntervals().back().Statistics.ProcessedCount, 100);
}

TEST_F(TProcessingObservationWindowTest, DuplicateReportsDoNotCreateIntervals)
{
    Add(0, 1, 100);
    EXPECT_TRUE(Window_.GetIntervals().empty());
    auto status = MakeStatus(10, 2, 200);
    ASSERT_EQ(Window_.Add(*status, TInstant::MicroSeconds(status->update_time())), EProcessingObservationAddResult::Accepted);
    ASSERT_EQ(Window_.GetIntervals().size(), 1u);
    EXPECT_EQ(Window_.GetIntervals().front().Statistics.ProcessedCount, 100);
    status->set_update_time(status->update_time() + TDuration::Seconds(30).MicroSeconds());
    EXPECT_EQ(Window_.Add(*status, TInstant::MicroSeconds(status->update_time())), EProcessingObservationAddResult::Repeated);
    EXPECT_EQ(Window_.GetIntervals().size(), 1u);
    EXPECT_EQ(Window_.GetCoverage()->second, StartTime + TDuration::Seconds(10));
}

TEST_F(TProcessingObservationWindowTest, SkippedReportsUseCumulativeDeltasRatherThanLatestEpochDuration)
{
    Add(0, 1, 0);
    auto status = MakeStatus(60, 7, 6000);
    status->mutable_processing_observation()->set_observation_duration(TDuration::Seconds(10).MicroSeconds());
    ASSERT_EQ(Window_.Add(*status, TInstant::MicroSeconds(status->update_time())), EProcessingObservationAddResult::Accepted);
    ASSERT_EQ(Window_.GetIntervals().size(), 1u);
    const auto& interval = Window_.GetIntervals().front();
    EXPECT_EQ(interval.End - interval.Begin, TDuration::Seconds(60));
    EXPECT_EQ(interval.Statistics.ProcessedCount, 6000);
    EXPECT_EQ(interval.Statistics.ProcessingTime, TDuration::Seconds(6));
}

TEST_F(TProcessingObservationWindowTest, RetentionKeepsTheBoundaryIntervalWithoutExponentialWeights)
{
    Add(0, 1, 0);
    Add(10, 2, 100);
    auto status = MakeStatus(70, 3, 700);
    ASSERT_EQ(Window_.Add(*status, TInstant::MicroSeconds(status->update_time()), TDuration::Seconds(60)), EProcessingObservationAddResult::Accepted);
    ASSERT_EQ(Window_.GetIntervals().size(), 1u);
    EXPECT_EQ(Window_.GetCoverage()->first, StartTime + TDuration::Seconds(10));
    const auto& statistics = Window_.GetIntervals().front().Statistics;
    EXPECT_EQ(statistics.ProcessedCount, 600);
    EXPECT_EQ(statistics.ProcessingTime, TDuration::MilliSeconds(600));
    EXPECT_EQ(statistics.InputWaitingTime, TDuration::MilliSeconds(1200));
    EXPECT_EQ(statistics.OutputWaitingTime, TDuration::MilliSeconds(1800));
}

TEST_F(TProcessingObservationWindowTest, LongEpochAfterEmptyEpochPreservesHistoryWithoutHeartbeats)
{
    auto empty = MakeStatus(1, 1, 0);
    empty->mutable_processing_observation()->set_observation_duration(TDuration::MilliSeconds(100).MicroSeconds());
    ASSERT_EQ(Window_.Add(*empty, TInstant::MicroSeconds(empty->update_time())), EProcessingObservationAddResult::Accepted);
    EXPECT_EQ(Window_.Add(*empty, StartTime + TDuration::Minutes(4)), EProcessingObservationAddResult::Repeated);
    auto full = MakeStatus(241, 2, 24'000);
    full->mutable_processing_observation()->set_observation_duration(TDuration::Minutes(4).MicroSeconds());
    ASSERT_EQ(Window_.Add(*full, TInstant::MicroSeconds(full->update_time())), EProcessingObservationAddResult::Accepted);
    ASSERT_EQ(Window_.GetIntervals().size(), 1u);
    EXPECT_EQ(Window_.GetCoverage()->first, TInstant::MicroSeconds(empty->processing_observation().captured_at()));
    EXPECT_EQ(Window_.GetIntervals().front().Statistics.ProcessedCount, 24'000);
}

TEST_F(TProcessingObservationWindowTest, SpecPublicationDoesNotChangeTheCounterSeries)
{
    Add(0, 1, 0);
    Add(60, 2, 600);
    auto status = MakeStatus(60, 2, 600);
    status->set_epoch(8);
    status->set_update_time((StartTime + TDuration::Minutes(5)).MicroSeconds());
    EXPECT_EQ(Window_.Add(*status, TInstant::MicroSeconds(status->update_time())), EProcessingObservationAddResult::Repeated);
    EXPECT_EQ(Window_.GetCoverage()->second, StartTime + TDuration::Seconds(60));
    status = MakeStatus(301, 3, 1000);
    status->set_epoch(8);
    status->mutable_processing_observation()->set_spec_generation(8);
    EXPECT_EQ(Window_.Add(*status, TInstant::MicroSeconds(status->update_time())), EProcessingObservationAddResult::Accepted);
    EXPECT_EQ(Window_.GetIntervals().back().Statistics.ProcessedCount, 400);
    status = MakeStatus(310, 4, 100);
    EXPECT_EQ(Window_.Add(*status, TInstant::MicroSeconds(status->update_time())), EProcessingObservationAddResult::Rejected);
    status = MakeStatus(320, 5, 2000);
    ToProto(status->mutable_job_id(), TJobId(TGuid::Create()));
    EXPECT_EQ(Window_.Add(*status, TInstant::MicroSeconds(status->update_time())), EProcessingObservationAddResult::Rejected);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace
} // namespace NYT::NFlow
