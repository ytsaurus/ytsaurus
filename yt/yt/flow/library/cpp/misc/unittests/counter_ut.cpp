#include <yt/yt/flow/library/cpp/misc/counter.h>

#include <yt/yt/core/test_framework/framework.h>

#include <cmath>

namespace NYT::NFlow {
namespace {

////////////////////////////////////////////////////////////////////////////////

TEST(TSimpleEmaCounterTest, KeepsLatestObservedRate)
{
    const auto start = TInstant::Seconds(1000);
    TSimpleEmaCounter counter;
    counter.Update(0, start);
    for (int i = 1; i <= 20; ++i) {
        counter.Update(300000 * 15.0 * i, start + TDuration::Seconds(15 * i));
    }
    ASSERT_TRUE(counter.GetLastRate());
    EXPECT_NEAR(*counter.GetLastRate(), 300000, 1);
    EXPECT_DOUBLE_EQ(counter.GetTotal(), 90000000);
}

TEST(TSimpleEmaCounterTest, ResetRatePreservesTotalAndConfiguredWindow)
{
    auto start = TInstant::Seconds(1000);
    auto window = TDuration::Seconds(90);
    for (bool changeWindow : {false, true}) {
        TSimpleEmaCounter counter(changeWindow ? TDuration::Seconds(10) : window);
        if (changeWindow) {
            counter.SetWindow(window);
        }
        counter.Update(0, start);
        counter.Inc(10000, start + window);
        ASSERT_TRUE(counter.GetLastRate());
        ASSERT_GT(*counter.GetLastRate(), 0);

        auto resetTime = start + window * 2;
        counter.ResetRate(resetTime);
        EXPECT_DOUBLE_EQ(counter.GetTotal(), 10000);
        EXPECT_FALSE(counter.GetLastRate());
        EXPECT_FALSE(counter.GetDecayedRate(resetTime + TDuration::Seconds(30)));

        TSimpleEmaCounter reference(window);
        reference.Update(10000, resetTime);
        for (int seconds : {30, 90}) {
            auto now = resetTime + TDuration::Seconds(seconds);
            counter.Update(10000 + 100 * seconds, now);
            reference.Update(10000 + 100 * seconds, now);
            EXPECT_EQ(counter.GetLastRate(), reference.GetLastRate());
        }
        ASSERT_TRUE(counter.GetLastRate());
        EXPECT_DOUBLE_EQ(*counter.GetLastRate(), 100);
        EXPECT_DOUBLE_EQ(counter.GetTotal(), 19000);
    }
}

TEST(TSimpleEmaCounterTest, ResetRateBeforeFirstUpdate)
{
    auto start = TInstant::Seconds(1000);
    TSimpleEmaCounter counter;
    counter.ResetRate(start);
    EXPECT_DOUBLE_EQ(counter.GetTotal(), 0);
    EXPECT_FALSE(counter.GetLastRate());
    counter.Inc(0, start + TDuration::Seconds(30));
    ASSERT_TRUE(counter.GetLastRate());
    EXPECT_DOUBLE_EQ(*counter.GetLastRate(), 0);
}

TEST(TSimpleEmaCounterTest, ReadingDoesNotProvideObservationHistory)
{
    TSimpleEmaCounter counter;
    EXPECT_FALSE(counter.GetLastRate());
    counter.Update(0, TInstant::Seconds(1000));
    counter.Inc(100, TInstant::Seconds(1001));
    EXPECT_FALSE(counter.GetLastRate());
}

TEST(TSimpleEmaCounterTest, ExplicitZeroObservationReducesRate)
{
    const auto start = TInstant::Seconds(1000);
    TSimpleEmaCounter counter;
    counter.Update(0, start);
    counter.Inc(30000, start + TDuration::Seconds(30));
    ASSERT_TRUE(counter.GetLastRate());
    const auto before = *counter.GetLastRate();
    EXPECT_DOUBLE_EQ(before, 1000);
    const auto now = start + TDuration::Seconds(60);
    const auto decayed = counter.GetDecayedRate(now);
    counter.Inc(0, now);
    ASSERT_TRUE(counter.GetLastRate());
    EXPECT_DOUBLE_EQ(*counter.GetLastRate(), before / (1 + std::exp(2.0)));
    EXPECT_EQ(counter.GetLastRate(), decayed);
    EXPECT_DOUBLE_EQ(counter.GetTotal(), 30000);
}

TEST(TSimpleEmaCounterTest, UnchangedTotalIsAZeroObservation)
{
    const auto start = TInstant::Seconds(1000);
    const auto period = TDuration::Seconds(30);
    TSimpleEmaCounter counter;
    counter.Update(0, start);
    counter.Update(30000, start + period);
    ASSERT_TRUE(counter.GetLastRate());
    const auto before = *counter.GetLastRate();
    counter.Update(30000, start + period * 2);
    ASSERT_TRUE(counter.GetLastRate());
    EXPECT_DOUBLE_EQ(*counter.GetLastRate(), before / (1 + std::exp(2.0)));
    EXPECT_EQ(counter.GetLastRate(), counter.GetDecayedRate(start + period * 2));
    EXPECT_DOUBLE_EQ(counter.GetTotal(), 30000);
}

TEST(TSimpleEmaCounterTest, DecayedReadsDoNotChangeObservedRateOrLaterUpdates)
{
    const auto start = TInstant::Seconds(1000);
    const auto period = TDuration::Seconds(30);
    TSimpleEmaCounter counter;
    counter.Update(0, start);
    counter.Inc(30000, start + period);
    const auto before = *counter.GetLastRate();
    auto unread = counter;
    EXPECT_LT(*counter.GetDecayedRate(start + period * 2), before / 7);
    EXPECT_DOUBLE_EQ(*counter.GetLastRate(), before);
    EXPECT_DOUBLE_EQ(counter.GetTotal(), unread.GetTotal());
    counter.Inc(30000, start + period * 2);
    unread.Inc(30000, start + period * 2);
    EXPECT_DOUBLE_EQ(*counter.GetLastRate(), *unread.GetLastRate());
}

TEST(TSimpleEmaCounterTest, IrregularObservationsUseTheirWholeIntervals)
{
    const auto start = TInstant::Seconds(1000);
    TSimpleEmaCounter counter;
    counter.Update(0, start);
    int elapsed = 0;
    for (int i = 0; i < 100; ++i) {
        elapsed += i % 2 ? 18 : 12;
        counter.Update(300000.0 * elapsed, start + TDuration::Seconds(elapsed));
        if (elapsed < 30) {
            EXPECT_FALSE(counter.GetLastRate());
        } else {
            ASSERT_TRUE(counter.GetLastRate());
            EXPECT_NEAR(*counter.GetLastRate(), 300000, 1e-8);
        }
    }
}

TEST(TSimpleEmaCounterTest, WindowChangePreservesObservedWeights)
{
    const auto start = TInstant::Zero();
    TSimpleEmaCounter counter(TDuration::Seconds(10));
    counter.Update(0, start);
    counter.Inc(1000, start + TDuration::Seconds(10));
    counter.SetWindow(TDuration::Seconds(30));
    EXPECT_FALSE(counter.GetLastRate());

    const auto now = start + TDuration::Seconds(30);
    counter.Inc(1500, now);
    counter.Inc(500, now);
    ASSERT_TRUE(counter.GetLastRate());
    EXPECT_DOUBLE_EQ(*counter.GetLastRate(), 100);
    EXPECT_EQ(counter.GetDecayedRate(start), counter.GetLastRate());
}

TEST(TSimpleEmaCounterTest, RepeatedTimestampAddsToLastIntervalWithoutExtraDecay)
{
    const auto start = TInstant::Zero();
    const auto window = TDuration::Seconds(30);
    TSimpleEmaCounter counter(window);
    counter.Update(0, start);
    counter.Inc(300, start + window);

    auto singleUpdate = counter;
    const auto now = start + 2 * window;
    singleUpdate.Inc(90, now);
    counter.Inc(60, now);
    counter.Inc(30, now);
    ASSERT_TRUE(counter.GetLastRate());
    ASSERT_TRUE(singleUpdate.GetLastRate());
    EXPECT_DOUBLE_EQ(*counter.GetLastRate(), *singleUpdate.GetLastRate());
}

TEST(TSimpleEmaCounterTest, OlderObservationDoesNotChangeRateBaseline)
{
    const auto start = TInstant::Zero();
    const auto window = TDuration::Seconds(30);
    TSimpleEmaCounter counter(window);
    counter.Update(0, start);
    counter.Update(300, start + window);

    auto reference = counter;
    counter.Update(500, start);
    EXPECT_DOUBLE_EQ(counter.GetTotal(), 500);
    EXPECT_EQ(counter.GetDecayedRate(start + 2 * window), reference.GetDecayedRate(start + 2 * window));

    counter.Update(600, start + 2 * window);
    reference.Update(600, start + 2 * window);
    EXPECT_EQ(counter.GetLastRate(), reference.GetLastRate());
}

TEST(TSimpleEmaCounterTest, ResumedWorkDoesNotEraseObservedIdle)
{
    const auto start = TInstant::Seconds(1000);
    TSimpleEmaCounter counter;
    counter.Update(0, start);
    counter.Inc(30000, start + TDuration::Seconds(30));
    counter.Inc(0, start + TDuration::Seconds(60));
    counter.Inc(30000, start + TDuration::Seconds(90));
    ASSERT_TRUE(counter.GetLastRate());
    EXPECT_GT(*counter.GetLastRate(), 870);
    EXPECT_LT(*counter.GetLastRate(), 890);
    EXPECT_DOUBLE_EQ(counter.GetTotal(), 60000);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace
} // namespace NYT::NFlow
