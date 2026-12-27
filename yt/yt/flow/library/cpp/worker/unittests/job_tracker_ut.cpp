#include <yt/yt/flow/library/cpp/worker/config.h>
#include <yt/yt/flow/library/cpp/worker/job_tracker.h>

#include <yt/yt/flow/library/cpp/common/progress.h>
#include <yt/yt/flow/library/cpp/common/spec.h>

#include <yt/yt/flow/library/cpp/misc/node_info.h>

#include <yt/yt/core/test_framework/framework.h>

#include <yt/yt/core/yson/string.h>

#include <yt/yt/core/ytree/convert.h>

namespace NYT::NFlow::NWorker {
namespace {

////////////////////////////////////////////////////////////////////////////////

TEST(TWorkerStateCacheConfigTest, PreservesDefaultShardCounts)
{
    auto config = New<TWorkerConfig>();

    EXPECT_EQ(config->StateCache->UncompressedCacheShardCount, 16);
    EXPECT_EQ(config->StateCache->CompressedCacheShardCount, 16);
}

TEST(TWorkerStateCacheConfigTest, AcceptsShardCountsForEachLayer)
{
    auto config = NYTree::ConvertTo<TWorkerConfigPtr>(NYson::TYsonStringBuf(
        "{state_cache={uncompressed_cache_shard_count=64;compressed_cache_shard_count=128;};}"));

    EXPECT_EQ(config->StateCache->UncompressedCacheShardCount, 64);
    EXPECT_EQ(config->StateCache->CompressedCacheShardCount, 128);
}

TEST(TWorkerStateCacheConfigTest, RejectsInvalidShardCounts)
{
    for (auto yson : {
            "{state_cache={uncompressed_cache_shard_count=0;};}",
            "{state_cache={compressed_cache_shard_count=3;};}",
            "{state_cache={uncompressed_cache_shard_count=-1;};}",
         }) {
        EXPECT_THROW_WITH_SUBSTRING(NYTree::ConvertTo<TWorkerConfigPtr>(NYson::TYsonStringBuf(yson)), "shard_count");
    }
}

////////////////////////////////////////////////////////////////////////////////

TEST(TJobInputProgressTest, InterruptCompletesEveryInputAtTheCurrentEpoch)
{
    const TStreamId known("known");
    const TStreamId missing("missing");
    auto input = New<TStreamProgress>();
    input->Epoch = 1;
    input->SystemWatermark = TSystemTimestamp(11);
    input->EventWatermark = TSystemTimestamp(7);

    const auto streams = BuildWindowInputProgress({known, missing}, {{known, input}}, EPartitionState::Interrupting, /*epoch*/ 2);
    for (const auto& streamId : {known, missing}) {
        const auto& stream = GetOrCrash(streams, streamId);
        EXPECT_EQ(stream->State, EStreamState::Completed);
        EXPECT_EQ(stream->Epoch, 2);
    }
    const auto& completed = GetOrCrash(streams, known);
    EXPECT_EQ(completed->SystemWatermark, input->SystemWatermark);
    EXPECT_EQ(completed->EventWatermark, input->EventWatermark);
    EXPECT_EQ(input->Epoch, 1);
    EXPECT_EQ(input->State, EStreamState::Active);
}

////////////////////////////////////////////////////////////////////////////////

TEST(TJobThreadPoolSizeTest, ComputesFromVcpu)
{
    auto dynamicSpec = New<TDynamicPipelineSpec>();

    auto nodeInfo = New<TNodeInfo>();
    nodeInfo->VcpuLimit = 30000;
    nodeInfo->VcpuFactor = 1.5;

    // 30000 / 1000.0 / 1.5 == 20.
    EXPECT_EQ(GetJobThreadPoolSize(dynamicSpec, nodeInfo), 20);
}

TEST(TJobThreadPoolSizeTest, ExplicitJobThreadsTakesPrecedence)
{
    auto dynamicSpec = New<TDynamicPipelineSpec>();
    dynamicSpec->JobTracker->JobThreads = 7;

    auto nodeInfo = New<TNodeInfo>();
    nodeInfo->VcpuLimit = 30000;
    nodeInfo->VcpuFactor = 1.5;

    EXPECT_EQ(GetJobThreadPoolSize(dynamicSpec, nodeInfo), 7);
}

TEST(TJobThreadPoolSizeTest, FallsBackToDefaultWithoutVcpuInfo)
{
    auto dynamicSpec = New<TDynamicPipelineSpec>();
    auto nodeInfo = New<TNodeInfo>();

    EXPECT_EQ(GetJobThreadPoolSize(dynamicSpec, nodeInfo), TDynamicJobTrackerSpec::DefaultJobThreads);
}

TEST(TJobThreadPoolSizeTest, UsesResolvedCpuBudget)
{
    auto dynamicSpec = New<TDynamicPipelineSpec>();
    auto nodeInfo = New<TNodeInfo>();
    nodeInfo->VcpuFactor = 1.5;
    nodeInfo->VcpuLimit = 6000;
    EXPECT_EQ(GetJobThreadPoolSize(dynamicSpec, nodeInfo), 4);

    nodeInfo->VcpuLimit = 1500;
    EXPECT_EQ(GetJobThreadPoolSize(dynamicSpec, nodeInfo), 1);
}

////////////////////////////////////////////////////////////////////////////////

TEST(TPerformanceCountersSteadyTest, MarksSteadyAfterTheFirstIterationWithInput)
{
    // The initialization iteration is skipped, the second one is measured.
    EXPECT_FALSE(ShouldMarkPerformanceCountersSteady(/*nonEmptyIterations*/ 0, /*inputMessages*/ 100, TDuration::Seconds(5)));
    EXPECT_TRUE(ShouldMarkPerformanceCountersSteady(/*nonEmptyIterations*/ 1, /*inputMessages*/ 100, TDuration::Seconds(5)));
}

TEST(TPerformanceCountersSteadyTest, MarksAnIdleJobSteadyAfterAMinute)
{
    EXPECT_FALSE(ShouldMarkPerformanceCountersSteady(/*nonEmptyIterations*/ 0, /*inputMessages*/ 0, IdleMetricsSteadyDelay - TDuration::Seconds(1)));
    EXPECT_TRUE(ShouldMarkPerformanceCountersSteady(/*nonEmptyIterations*/ 0, /*inputMessages*/ 0, IdleMetricsSteadyDelay));
}

TEST(TPerformanceCountersSteadyTest, WaitsForALongFirstIterationWithInput)
{
    // A first iteration still consuming its input (an index build) is initialization, not idleness.
    EXPECT_FALSE(ShouldMarkPerformanceCountersSteady(/*nonEmptyIterations*/ 0, /*inputMessages*/ 100, TDuration::Minutes(10)));
}

////////////////////////////////////////////////////////////////////////////////

} // namespace
} // namespace NYT::NFlow::NWorker
