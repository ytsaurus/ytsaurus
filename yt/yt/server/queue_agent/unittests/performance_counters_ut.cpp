#include <yt/yt/server/queue_agent/performance_counters.h>

#include <yt/yt/core/test_framework/framework.h>

namespace NYT::NQueueAgent {
namespace {

////////////////////////////////////////////////////////////////////////////////

TEST(TPerformanceCountersTest, MergePreservesSumOfCurrentRates)
{
    auto start = TInstant::Seconds(1000);

    TPerformanceCounters first;

    first.RowCount.Update(0, start);
    first.DataWeight.Update(0, start);

    auto second = first;

    first.RowCount.Update(100, start + TDuration::Seconds(10));
    first.DataWeight.Update(1000, start + TDuration::Seconds(10));

    second.RowCount.Update(400, start + TDuration::Seconds(20));
    second.DataWeight.Update(4000, start + TDuration::Seconds(20));

    auto now = start + TDuration::Seconds(30);

    TPerformanceCounters total;
    total.Merge(first, now);
    total.Merge(second, now);

    EXPECT_DOUBLE_EQ(30, total.GetRowCountRate());
    EXPECT_DOUBLE_EQ(300, total.GetDataWeightRate());
}

TEST(TPerformanceCountersTest, MergeUsesCommonTimeWithMissingDataWeight)
{
    auto start = TInstant::Seconds(1000);
    auto latest = start + TDuration::Seconds(120);

    TPerformanceCounters first;
    first.RowCount.Update(100, start + TDuration::Seconds(30));
    first.DataWeight.Update(200, start + TDuration::Seconds(60));

    TPerformanceCounters second;
    second.RowCount.Update(300, latest);

    auto now = start + TDuration::Seconds(45);

    TPerformanceCounters total;
    total.Merge(first, now);
    total.Merge(second, now);

    EXPECT_EQ(latest, total.RowCount.LastTimestamp);
    EXPECT_EQ(latest, total.DataWeight.LastTimestamp);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace
} // namespace NYT::NQueueAgent
