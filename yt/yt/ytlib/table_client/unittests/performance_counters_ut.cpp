#include <yt/yt/ytlib/table_client/performance_counters.h>

#include <yt/yt/core/test_framework/framework.h>

namespace NYT::NTableClient {
namespace {

////////////////////////////////////////////////////////////////////////////////

TEST(TPerformanceCountersEmaTest, RestoreHistoryDoesNotCreateLiveEvents)
{
    auto now = TInstant::Seconds(1000);

    TPerformanceCountersEma counter;
    counter.UpdateEma(now);
    counter.Counter.store(25);

    TEmaCounter<i64> history(counter.Ema.WindowDurations);
    history.Update(0, now - TDuration::Seconds(10));
    history.Update(1000, now);

    counter.RestoreHistory(history, now);

    EXPECT_EQ(25, counter.Counter.load());
    EXPECT_EQ(1025, counter.Ema.Count);
    EXPECT_DOUBLE_EQ(history.WindowRates[0], counter.Ema.WindowRates[0]);

    counter.Counter.fetch_add(7);

    TEmaCounter<i64> empty(counter.Ema.WindowDurations);
    counter.RestoreHistory(empty, now + TDuration::Seconds(1));
    EXPECT_EQ(1025, counter.Ema.Count);

    counter.UpdateEma(now + TDuration::Seconds(1));
    EXPECT_EQ(1032, counter.Ema.Count);
    EXPECT_DOUBLE_EQ(7, counter.Ema.ImmediateRate);
}

TEST(TPerformanceCountersEmaTest, RestorePreservesSameTimestampLiveIncrements)
{
    auto now = TInstant::Seconds(1000);

    TPerformanceCountersEma counter;
    counter.UpdateEma(now - TDuration::Seconds(10));
    counter.Counter.store(10);

    TEmaCounter<i64> history(counter.Ema.WindowDurations);
    history.Update(1000, now);
    counter.RestoreHistory(history, now);

    counter.Counter.fetch_add(20);
    counter.UpdateEma(now);
    EXPECT_DOUBLE_EQ(3, counter.Ema.ImmediateRate);
}

TEST(TPerformanceCountersEmaTest, RestoreAfterClockRollbackKeepsLiveRate)
{
    auto now = TInstant::Seconds(1000);

    TPerformanceCountersEma counter;
    counter.UpdateEma(now);
    counter.Counter.store(20);

    TEmaCounter<i64> history(counter.Ema.WindowDurations);
    history.Update(1000, now - TDuration::Seconds(10));
    counter.RestoreHistory(history, now - TDuration::Seconds(1));

    counter.Counter.store(30);
    counter.UpdateEma(now + TDuration::Seconds(1));
    EXPECT_EQ(1030, counter.Ema.Count);
    EXPECT_DOUBLE_EQ(10, counter.Ema.ImmediateRate);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace
} // namespace NYT::NTableClient
