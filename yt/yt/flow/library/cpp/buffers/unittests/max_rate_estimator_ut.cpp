#include <yt/yt/flow/library/cpp/buffers/max_rate_estimator.h>

#include <yt/yt/core/test_framework/framework.h>

namespace NYT::NFlow {
namespace {

////////////////////////////////////////////////////////////////////////////////

TEST(TMaxRateEstimator, EmptyReturnsNothing)
{
    TMaxRateEstimator estimator;
    EXPECT_FALSE(estimator.GetMaxRate().has_value());
    estimator.Update(0, TInstant::Seconds(1), TDuration::Seconds(1));
    EXPECT_FALSE(estimator.GetMaxRate().has_value());
}

TEST(TMaxRateEstimator, SteadyRate)
{
    TMaxRateEstimator estimator;
    for (int i = 0; i <= 20; ++i) {
        estimator.Update(i * 100.0, TInstant::Seconds(i), TDuration::Seconds(1));
    }
    EXPECT_NEAR(*estimator.GetMaxRate(), 100.0, 1e-9);
}

TEST(TMaxRateEstimator, HoldsPeakThroughIdleGap)
{
    TMaxRateEstimator estimator;
    // Burst: 1000 bytes/sec for 3 seconds.
    for (int i = 0; i <= 3; ++i) {
        estimator.Update(i * 1000.0, TInstant::Seconds(i), TDuration::Seconds(1));
    }
    EXPECT_NEAR(*estimator.GetMaxRate(), 1000.0, 1e-9);
    // Idle for a few buckets: the peak must survive within the window.
    for (int i = 4; i <= 8; ++i) {
        estimator.Update(3000.0, TInstant::Seconds(i), TDuration::Seconds(1));
    }
    EXPECT_NEAR(*estimator.GetMaxRate(), 1000.0, 1e-9);
    // After the whole window of idleness the peak falls out.
    for (int i = 9; i <= 12; ++i) {
        estimator.Update(3000.0, TInstant::Seconds(i), TDuration::Seconds(1));
    }
    EXPECT_NEAR(*estimator.GetMaxRate(), 0.0, 1e-9);
}

TEST(TMaxRateEstimator, BucketDurationScalesWithCycle)
{
    TMaxRateEstimator estimator;
    // Step-drain consumer: 12 MB drained instantly every 120 seconds; bucket
    // duration matches the cycle, so the bucket rate equals the mean rate.
    double cumulative = 0;
    for (int cycle = 0; cycle < 3; ++cycle) {
        estimator.Update(cumulative, TInstant::Seconds(cycle * 120), TDuration::Seconds(120));
        cumulative += 12e6;
    }
    EXPECT_NEAR(*estimator.GetMaxRate(), 1e5, 1.0);
}

TEST(TMaxRateEstimator, CleanMeanUsesActualElapsedTimeAndZeroBuckets)
{
    TMaxRateEstimator estimator;
    estimator.SetBucketCount(2);
    estimator.Update(0, TInstant::Seconds(0), TDuration::Seconds(1));
    estimator.Update(300, TInstant::Seconds(3), TDuration::Seconds(1));
    EXPECT_DOUBLE_EQ(*estimator.GetMeanRate(), 100);
    estimator.Update(1300, TInstant::Seconds(8), TDuration::Seconds(1));
    EXPECT_DOUBLE_EQ(*estimator.GetMeanRate(), 162.5);
    EXPECT_DOUBLE_EQ(*estimator.GetMaxRate(), 200);
    EXPECT_DOUBLE_EQ(estimator.GetMaxDelta(), 1000);
    estimator.Update(1300, TInstant::Seconds(13), TDuration::Seconds(1));
    EXPECT_DOUBLE_EQ(*estimator.GetMeanRate(), 100);
    estimator.Update(1300, TInstant::Seconds(18), TDuration::Seconds(1));
    EXPECT_DOUBLE_EQ(*estimator.GetMeanRate(), 0);
    EXPECT_DOUBLE_EQ(estimator.GetMaxDelta(), 0);
}

TEST(TMaxRateEstimator, BaselineDoesNotContributeIntervalFlags)
{
    TMaxRateEstimator estimator;
    for (int buckets : {1, 2}) {
        estimator.SetBucketCount(buckets);
        estimator.Update(1000, TInstant::Seconds(0), TDuration::Seconds(1), /*clean*/ false, /*ownLimitReached*/ true);
        EXPECT_FALSE(estimator.HasRecentOwnLimitReached());
        estimator.Update(1100, TInstant::Seconds(1), TDuration::Seconds(1));
        EXPECT_FALSE(estimator.HasRecentOwnLimitReached());
        EXPECT_EQ(estimator.GetMeanRate(), 100);
    }
}

TEST(TMaxRateEstimator, BindingAnywhereInBucketExcludesWholeIntervalAndExpires)
{
    TMaxRateEstimator estimator;
    estimator.SetBucketCount(2);
    auto update = [&] (int seconds, double cumulative, bool clean = true, bool ownLimit = false) {
        estimator.Update(cumulative, TInstant::Seconds(seconds), TDuration::Seconds(10), clean, ownLimit);
    };
    update(0, 0);
    update(5, 500, /*clean*/ false, /*ownLimit*/ true);
    update(10, 1000);
    EXPECT_FALSE(estimator.GetMeanRate());
    EXPECT_DOUBLE_EQ(*estimator.GetMaxRate(), 100);
    EXPECT_TRUE(estimator.HasRecentOwnLimitReached());
    update(20, 2000, /*clean*/ false);
    EXPECT_FALSE(estimator.GetMeanRate());
    update(30, 2000);
    EXPECT_DOUBLE_EQ(*estimator.GetMeanRate(), 0);
    EXPECT_FALSE(estimator.HasRecentOwnLimitReached());
    estimator.SetBucketCount(3);
    EXPECT_FALSE(estimator.GetMaxRate());
    EXPECT_FALSE(estimator.GetMeanRate());
    EXPECT_FALSE(estimator.HasRecentOwnLimitReached());
}

TEST(TMaxRateEstimator, FineObservationsSurviveStructuralBoundariesAndExpire)
{
    TMaxRateEstimator estimator;
    estimator.SetBucketCount(2);
    auto update = [&] (int seconds, double cumulative) {
        estimator.Update(cumulative, TInstant::Seconds(seconds), TDuration::Seconds(10), /*clean*/ true, /*ownLimitReached*/ false, TDuration::Seconds(3));
    };
    update(0, 0);
    update(4, 400);
    EXPECT_DOUBLE_EQ(*estimator.GetMaxObservedRate(), 100);
    EXPECT_FALSE(estimator.GetMaxRate());
    update(9, 400);
    update(10, 1000);
    EXPECT_DOUBLE_EQ(*estimator.GetMaxRate(), 100);
    EXPECT_DOUBLE_EQ(*estimator.GetMeanRate(), 100);
    update(12, 1000);
    // The 9..12 observation crosses a structural boundary and is assigned once.
    EXPECT_DOUBLE_EQ(*estimator.GetMaxObservedRate(), 200);
    update(20, 1000);
    update(30, 1000);
    EXPECT_DOUBLE_EQ(*estimator.GetMaxObservedRate(), 200);
    update(40, 1000);
    EXPECT_DOUBLE_EQ(*estimator.GetMaxObservedRate(), 0);
    EXPECT_DOUBLE_EQ(*estimator.GetMeanRate(), 0);
    estimator.SetBucketCount(3);
    EXPECT_FALSE(estimator.GetMaxObservedRate());
}

TEST(TMaxRateEstimator, OwnGrantEvidenceSurvivesCutsWithoutLearningTheirLargerPeaks)
{
    TMaxRateEstimator estimator;
    estimator.SetBucketCount(2);
    auto update = [&] (int seconds, double cumulative, bool ownGrant, bool reached = false) {
        estimator.Update(cumulative, TInstant::Seconds(seconds), TDuration::Seconds(10), !reached, reached && ownGrant, TDuration::Seconds(2), ownGrant);
    };
    update(0, 0, /*ownGrant*/ true);
    update(2, 200, /*ownGrant*/ true, /*reached*/ true);
    EXPECT_TRUE(estimator.HasRecentOwnLimitReached());
    EXPECT_DOUBLE_EQ(*estimator.GetMaxOwnGrantRate(/*includeObservations*/ true), 100);
    update(4, 20'200, /*ownGrant*/ false, /*reached*/ true);
    update(10, 80'200, /*ownGrant*/ false, /*reached*/ true);
    EXPECT_TRUE(estimator.HasRecentOwnLimitReached());
    EXPECT_DOUBLE_EQ(*estimator.GetMaxOwnGrantRate(/*includeObservations*/ true), 100);
    EXPECT_FALSE(estimator.GetMaxOwnGrantRate(/*includeObservations*/ false));
    EXPECT_DOUBLE_EQ(*estimator.GetMaxObservedRate(), 10'000);
    EXPECT_DOUBLE_EQ(*estimator.GetMaxRate(), 8020);
    EXPECT_FALSE(estimator.GetMeanRate());
    update(20, 180'200, /*ownGrant*/ false, /*reached*/ true);
    EXPECT_TRUE(estimator.HasRecentOwnLimitReached());
    EXPECT_DOUBLE_EQ(*estimator.GetMaxOwnGrantRate(/*includeObservations*/ true), 100);
    update(30, 280'200, /*ownGrant*/ false, /*reached*/ true);
    EXPECT_FALSE(estimator.HasRecentOwnLimitReached());
    EXPECT_FALSE(estimator.GetMaxOwnGrantRate(/*includeObservations*/ true));
    update(40, 380'200, /*ownGrant*/ false, /*reached*/ true);
    EXPECT_FALSE(estimator.HasRecentOwnLimitReached());
    EXPECT_FALSE(estimator.GetMaxOwnGrantRate(/*includeObservations*/ true));
    estimator.SetBucketCount(3);
    EXPECT_FALSE(estimator.GetMaxOwnGrantRate(/*includeObservations*/ true));
}

TEST(TMaxRateEstimator, CutInsideObservationExcludesWholeIntervalAcrossStructuralBoundary)
{
    TMaxRateEstimator estimator;
    auto update = [&] (int seconds, double cumulative, bool ownGrant) {
        estimator.Update(cumulative, TInstant::Seconds(seconds), TDuration::Seconds(10), /*clean*/ false, /*ownLimitReached*/ false, TDuration::Seconds(6), ownGrant);
    };
    update(0, 0, /*ownGrant*/ true);
    update(6, 600, /*ownGrant*/ true);
    update(9, 30'600, /*ownGrant*/ false);
    update(10, 40'600, /*ownGrant*/ true);
    update(12, 60'600, /*ownGrant*/ true);
    EXPECT_DOUBLE_EQ(*estimator.GetMaxObservedRate(), 10'000);
    EXPECT_DOUBLE_EQ(*estimator.GetMaxOwnGrantRate(/*includeObservations*/ true), 100);
    EXPECT_FALSE(estimator.GetMaxOwnGrantRate(/*includeObservations*/ false));
    update(18, 61'200, /*ownGrant*/ true);
    update(20, 61'400, /*ownGrant*/ true);
    EXPECT_DOUBLE_EQ(*estimator.GetMaxOwnGrantRate(/*includeObservations*/ true), 2080);
    EXPECT_DOUBLE_EQ(*estimator.GetMaxOwnGrantRate(/*includeObservations*/ false), 2080);
    EXPECT_FALSE(estimator.HasRecentOwnLimitReached());
}

TEST(TMaxRateEstimator, FinePeakExceedsStructuralMeanAndExpiresWithItsBucket)
{
    TMaxRateEstimator estimator;
    estimator.SetBucketCount(2);
    constexpr double Drain = 1000;
    auto update = [&] (int seconds, double cumulative) {
        estimator.Update(
            cumulative,
            TInstant::Seconds(seconds),
            TDuration::Seconds(10),
            /*clean*/ true,
            /*ownLimitReached*/ false,
            TDuration::Seconds(2));
    };
    for (int second = 0; second <= 8; second += 2) {
        update(second, 0);
    }
    update(10, Drain);
    EXPECT_DOUBLE_EQ(*estimator.GetMaxObservedRate(), Drain / 2);
    EXPECT_DOUBLE_EQ(*estimator.GetMaxRate(), Drain / 10);
    EXPECT_DOUBLE_EQ(*estimator.GetMeanRate(), Drain / 10);
    update(20, Drain);
    EXPECT_DOUBLE_EQ(*estimator.GetMaxObservedRate(), Drain / 2);
    EXPECT_DOUBLE_EQ(*estimator.GetMaxRate(), Drain / 10);
    update(30, Drain);
    EXPECT_DOUBLE_EQ(*estimator.GetMaxObservedRate(), 0);
    EXPECT_DOUBLE_EQ(*estimator.GetMaxRate(), 0);
    EXPECT_DOUBLE_EQ(*estimator.GetMeanRate(), 0);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace
} // namespace NYT::NFlow
