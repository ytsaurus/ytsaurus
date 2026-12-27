#include <yt/yt/flow/library/cpp/controller/computation_duration_metrics.h>

#include <yt/yt/flow/library/cpp/controller/unittests/mock/resource_balancer_helpers.h>

#include <yt/yt/flow/library/cpp/common/computation_statistics.h>
#include <yt/yt/flow/library/cpp/common/flow_view.h>
#include <yt/yt/flow/library/cpp/common/spec.h>
#include <yt/yt/flow/library/cpp/common/traverse.h>

#include <yt/yt/library/profiling/solomon/registry.h>

#include <yt/yt/core/test_framework/framework.h>

#include <yt/yt/core/ytree/convert.h>
#include <yt/yt/core/ytree/fluent.h>

namespace NYT::NFlow::NController {
namespace {

using namespace NYTree;

////////////////////////////////////////////////////////////////////////////////

class TComputationDurationMetricsTest
    : public ::testing::Test
{
protected:
    const TComputationId ComputationId_{"computation"};
    const TFlowViewPtr FlowView_ = NBalancer::NTesting::MakeEmptyFlowView();
    const NProfiling::TSolomonRegistryPtr Registry_ = New<NProfiling::TSolomonRegistry>();
    const NProfiling::TProfiler Profiler_{Registry_, "/controller"};

    THashMap<TComputationId, TComputationDurationMetrics> Metrics_;

    void SetUp() override
    {
        Registry_->SetWindowSize(12);
        FlowView_->State->TraverseData->Computations[ComputationId_] = New<TNodeTraverseData>();
    }

    TJobStatus::TProcessingObservation* AddPartition(
        TDuration duration,
        i64 count,
        TInstant updateTime,
        EPartitionState state = EPartitionState::Executing)
    {
        auto partitionId = TPartitionId(TGuid::Create());
        auto partition = New<TPartition>();
        partition->PartitionId = partitionId;
        partition->ComputationId = ComputationId_;
        partition->State = state;
        partition->StateTimestamp = updateTime;
        auto layout = FlowView_->State->ExecutionSpec->Layout;
        layout->StartMutation();
        layout->CreatePartition(partition);
        layout->CommitMutation();

        auto status = New<TPartitionJobStatus>();
        status->CurrentJobStatusUpdateTime = updateTime;
        status->CurrentJobStatus = New<TJobStatus>();
        auto* observation = status->CurrentJobStatus->mutable_processing_observation();
        observation->set_nonempty_epoch_duration(duration.MicroSeconds());
        observation->set_nonempty_epoch_count(count);
        FlowView_->Feedback->PartitionJobStatuses[partitionId] = status;
        return observation;
    }

    void Update(TInstant minUpdateTime)
    {
        FlowView_->State->ExecutionSpec->Layout->CreateSnapshot();
        UpdateComputationDurationMetrics(&Metrics_, FlowView_, minUpdateTime, Profiler_);
        Registry_->Collect();
    }

    double ReadSensor(TStringBuf name)
    {
        return ConvertTo<double>(BuildYsonStringFluently().Do([&] (TFluentAny fluent) {
            Registry_->ReadRecentSensorValues(
                Format("yt/controller/computations%v", name),
                {{"computation_id", std::string(ComputationId_.Underlying())}},
                /*options*/ {},
                fluent);
        }));
    }
};

TEST_F(TComputationDurationMetricsTest, DefaultSpecAndOverrideRemoval)
{
    auto now = TInstant::Seconds(10);
    auto* observation = AddPartition(TDuration::Seconds(4), 2, now);
    auto& dynamicSpecs = FlowView_->State->ExecutionSpec->DynamicPipelineSpec->GetValue()->Computations;
    ASSERT_TRUE(dynamicSpecs.empty());
    Update(now);
    EXPECT_DOUBLE_EQ(ReadSensor("/batch_duration"), 1.0);
    EXPECT_DOUBLE_EQ(ReadSensor("/partition_epoch_duration.avg"), 2.0);
    EXPECT_DOUBLE_EQ(ReadSensor("/partition_epoch_duration.max"), 2.0);

    auto dynamicSpec = New<TDynamicComputationSpec>();
    dynamicSpec->BatchDuration = TDuration::MilliSeconds(2500);
    dynamicSpecs[ComputationId_] = dynamicSpec;
    Update(now);
    EXPECT_DOUBLE_EQ(ReadSensor("/batch_duration"), 2.5);

    dynamicSpecs.erase(ComputationId_);
    observation->set_nonempty_epoch_duration(TDuration::Seconds(8).MicroSeconds());
    Update(now);
    EXPECT_DOUBLE_EQ(ReadSensor("/batch_duration"), 1.0);
    EXPECT_DOUBLE_EQ(ReadSensor("/partition_epoch_duration.avg"), 4.0);
    EXPECT_DOUBLE_EQ(ReadSensor("/partition_epoch_duration.max"), 4.0);
}

TEST_F(TComputationDurationMetricsTest, AggregationFreshnessAndReset)
{
    auto now = TInstant::Seconds(10);
    AddPartition(TDuration::Seconds(2), 2, now);
    AddPartition(TDuration::Seconds(30), 3, now);
    AddPartition(TDuration::Seconds(100), 1, now - TDuration::Seconds(1));
    AddPartition(TDuration::Seconds(100), 1, now, EPartitionState::Completing);
    AddPartition(TDuration::Seconds(100), 0, now);
    auto* missingDuration = AddPartition(TDuration::Seconds(100), 1, now);
    missingDuration->clear_nonempty_epoch_duration();
    auto* missingCount = AddPartition(TDuration::Seconds(100), 1, now);
    missingCount->clear_nonempty_epoch_count();
    Update(now);
    EXPECT_DOUBLE_EQ(ReadSensor("/partition_epoch_duration.avg"), 5.5);
    EXPECT_DOUBLE_EQ(ReadSensor("/partition_epoch_duration.max"), 10.0);

    Update(now + TDuration::Seconds(1));
    EXPECT_DOUBLE_EQ(ReadSensor("/batch_duration"), 1.0);
    EXPECT_DOUBLE_EQ(ReadSensor("/partition_epoch_duration.avg"), 0.0);
    EXPECT_DOUBLE_EQ(ReadSensor("/partition_epoch_duration.max"), 0.0);
}

TEST_F(TComputationDurationMetricsTest, PerJobIntegerDivision)
{
    auto now = TInstant::Seconds(10);
    AddPartition(TDuration::MicroSeconds(5), 2, now);
    AddPartition(TDuration::MicroSeconds(10), 3, now);
    Update(now);
    EXPECT_DOUBLE_EQ(ReadSensor("/partition_epoch_duration.avg"), 0.0000025);
    EXPECT_DOUBLE_EQ(ReadSensor("/partition_epoch_duration.max"), 0.000003);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace
} // namespace NYT::NFlow::NController
