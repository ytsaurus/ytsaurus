#include <yt/yt/flow/library/cpp/misc/hash_range_throttler.h>

#include <yt/yt/library/profiling/solomon/registry.h>

#include <yt/yt/core/test_framework/framework.h>

#include <limits>

namespace NYT::NFlow {
namespace {

////////////////////////////////////////////////////////////////////////////////

constexpr ui64 Block = 1ULL << 20;
constexpr ui64 MaxSpan = std::numeric_limits<ui64>::max();

TEST(THashRangeThrottlerTest, FullRangeCountsBlocks)
{
    auto registry = New<NProfiling::TSolomonRegistry>();
    registry->SetWindowSize(1);
    THashRangeThrottler throttler(
        {.HashCount = MaxSpan, .SweepPeriod = TDuration::MicroSeconds(1)},
        /*logger*/ {},
        NProfiling::TProfiler(registry, "/scan"));
    EXPECT_EQ(throttler.TryAcquireAvailable(MaxSpan), MaxSpan);
    throttler.Reconfigure({});
    EXPECT_EQ(throttler.TryAcquireAvailable(MaxSpan), MaxSpan);

    registry->ProcessRegistrations();
    registry->Collect();
    auto dump = registry->DumpSensors();
    for (const auto& cube : dump.cubes()) {
        if (cube.name() == "yt/scan/value") {
            ASSERT_EQ(cube.projections_size(), 1);
            EXPECT_EQ(cube.projections(0).counter(), 2 * (1LL << 44));
            return;
        }
    }
    GTEST_FAIL() << "Missing scan throughput counter";
}

TEST(THashRangeThrottlerTest, PartialGrantAndShortTail)
{
    THashRangeThrottler throttler(
        {.HashCount = 2 * Block, .SweepPeriod = TDuration::Hours(2)},
        /*logger*/ {},
        /*profiler*/ {});
    EXPECT_EQ(throttler.TryAcquireAvailable(0), 0u);
    EXPECT_EQ(throttler.TryAcquireAvailable(Block + 1), Block);
    EXPECT_EQ(throttler.TryAcquireAvailable(1), 0u);

    THashRangeThrottler tail(
        {.HashCount = 1, .SweepPeriod = TDuration::Hours(12)},
        /*logger*/ {},
        /*profiler*/ {});
    EXPECT_EQ(tail.TryAcquireAvailable(1), 1u);
    EXPECT_EQ(tail.TryAcquireAvailable(1), 0u);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace
} // namespace NYT::NFlow
