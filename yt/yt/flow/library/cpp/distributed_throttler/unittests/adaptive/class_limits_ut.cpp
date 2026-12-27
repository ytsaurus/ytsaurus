#include <yt/yt/flow/library/cpp/common/spec.h>
#include <yt/yt/flow/library/cpp/common/timestamp_statistics.h>

#include <yt/yt/flow/library/cpp/distributed_throttler/adaptive/class_limits.h>

#include <yt/yt/core/test_framework/framework.h>

#include <limits>

namespace NYT::NFlow::NDistributedThrottler {
namespace {

////////////////////////////////////////////////////////////////////////////////

class TQuotaClassLimitsTest
    : public ::testing::Test
{
protected:
    const TDynamicThrottlerSpecPtr Spec_ = New<TDynamicThrottlerSpec>();

    TPartitionProgress MakePartition(
        std::string computation,
        TQuotaClassId classId,
        ui64 timestamp,
        i64 cost,
        bool active = true)
    {
        TPartitionProgress progress;
        for (int i = 0; i <= 4; ++i) {
            progress.Update({
                    .ComputationId = computation,
                    .ClassId = classId,
                    .Priority = timestamp + 10 * i,
                    .Admitted = 10 * i * cost,
                    .Active = active,
                            },
                TDuration::Seconds(10 * i));
        }
        return progress;
    }
};

TEST_F(TQuotaClassLimitsTest, RelativeLagBoostStartsAtTheFirstSecond)
{
    Spec_->Limit = 6000;
    auto compare = [&] (ui64 origin, ui64 lag, double boost) {
        auto older = MakePartition("stage", "default", origin, 4);
        auto newer = MakePartition("stage", "default", origin + lag, 1);
        auto rates = AllocatePartitionRates(*Spec_, Spec_->BuildClassWeights(), {&older, &newer});
        EXPECT_NEAR(rates[0] / rates[1], 4 * boost, 0.0001);
        EXPECT_NEAR(rates[0] + rates[1], 6000, 1e-9);
    };
    compare(100, 0, 1);
    compare(100, 20, 1.060083654);
    compare(1'000'000, 20, 1.060083654);
    compare(100, 120, 1.3);
    Spec_->Adaptive->DoublingBoost = 0;
    compare(100, 120, 1);
}

TEST_F(TQuotaClassLimitsTest, LowerStreamPriorityPreservesCatchUpBetweenPeers)
{
    Spec_->Limit = 6000;
    auto partition = [&] (int streamPriority, ui64 timestamp) {
        auto time = TSystemTimestamp(timestamp);
        auto key = MakeOrderingKey(time, time, {.Priority = streamPriority}, ZeroSystemTimestamp);
        return MakePartition("stage", "default", key.Underlying(), 1);
    };
    auto older = partition(1, 1000);
    auto newer = partition(1, 1600);
    auto lower = partition(0, 1600);
    auto otherLower = partition(-1, 1600);
    const auto weights = Spec_->BuildClassWeights();
    auto pair = AllocatePartitionRates(*Spec_, weights, {&older, &newer});
    EXPECT_GT(pair[0], pair[1]);
    EXPECT_NEAR(pair[0] + pair[1], 6000, 1e-9);
    auto three = AllocatePartitionRates(*Spec_, weights, {&older, &newer, &lower});
    EXPECT_NEAR(three[0] / three[1], pair[0] / pair[1], 1e-9);
    EXPECT_NEAR(three[0] + three[1], 5700, 1e-9);
    EXPECT_NEAR(three[2], 300, 1e-9);
    auto four = AllocatePartitionRates(*Spec_, weights, {&older, &newer, &lower, &otherLower});
    EXPECT_NEAR(four[0], three[0], 1e-9);
    EXPECT_NEAR(four[1], three[1], 1e-9);
    EXPECT_NEAR(four[2], 150, 1e-9);
    EXPECT_NEAR(four[3], 150, 1e-9);
}

TEST_F(TQuotaClassLimitsTest, ZeroKeysShareSpareQuotaAndResumeAtTheReportedPriority)
{
    Spec_->Limit = 6000;
    TPartitionProgress starting;
    starting.Update({.ComputationId = "stage", .ClassId = "default", .Active = true}, {});
    auto key = MakeOrderingKey(TSystemTimestamp(100), TSystemTimestamp(100), {}, ZeroSystemTimestamp);
    auto running = MakePartition("stage", "default", key.Underlying(), 1);
    auto returning = running;
    auto update = [&] (ui64 priority, int seconds, bool quotaLimited) {
        returning.Update({
                .ComputationId = "stage",
                .ClassId = "default",
                .Priority = priority,
                .Admitted = 40,
                .Active = true,
                .QuotaLimited = quotaLimited,
                         },
            TDuration::Seconds(seconds));
    };
    auto weights = Spec_->BuildClassWeights();
    update(0, 50, /*quotaLimited*/ false);
    auto rates = AllocatePartitionRates(*Spec_, weights, {&starting, &returning, &running});
    EXPECT_DOUBLE_EQ(rates[0], 150);
    EXPECT_DOUBLE_EQ(rates[1], 150);
    EXPECT_DOUBLE_EQ(rates[2], 5700);

    auto lowerKey = MakeOrderingKey(TSystemTimestamp(100), TSystemTimestamp(100), {.Priority = -1}, ZeroSystemTimestamp);
    auto lower = MakePartition("stage", "default", lowerKey.Underlying(), 1);
    rates = AllocatePartitionRates(*Spec_, weights, {&starting, &returning, &lower, &running});
    EXPECT_DOUBLE_EQ(rates[0], 100);
    EXPECT_DOUBLE_EQ(rates[1], 100);
    EXPECT_DOUBLE_EQ(rates[2], 100);
    EXPECT_DOUBLE_EQ(rates[3], 5700);

    rates = AllocatePartitionRates(*Spec_, weights, {&starting, &returning});
    EXPECT_DOUBLE_EQ(rates[0], 3000);
    EXPECT_DOUBLE_EQ(rates[1], 3000);

    update(key.Underlying() + 40, 60, /*quotaLimited*/ true);
    rates = AllocatePartitionRates(*Spec_, weights, {&starting, &returning, &running});
    EXPECT_DOUBLE_EQ(rates[0], 300);
    EXPECT_DOUBLE_EQ(rates[1], 2850);
    EXPECT_DOUBLE_EQ(rates[2], 2850);
}

TEST_F(TQuotaClassLimitsTest, MissingProgressGetsTheMeanDensityAndNoLagBoost)
{
    Spec_->Limit = 400;
    auto leader = MakePartition("stage", "default", 120, 3);
    auto flat = MakePartition("stage", "default", 120, 9);
    for (int i = 0; i < 5; ++i) {
        flat.Update({.ComputationId = "stage", .Priority = 160, .Admitted = 500 + i, .Active = true},
            TDuration::Seconds(180 + i));
    }
    TPartitionProgress unknown;
    unknown.Update({.ComputationId = "stage", .Priority = 160, .Active = true}, {});
    auto other = MakePartition("stage", "default", 120, 1);
    auto rates = AllocatePartitionRates(*Spec_, Spec_->BuildClassWeights(), {&leader, &flat, &unknown, &other});
    EXPECT_DOUBLE_EQ(rates[0], 150);
    EXPECT_DOUBLE_EQ(rates[1], 100);
    EXPECT_DOUBLE_EQ(rates[2], 100);
    EXPECT_DOUBLE_EQ(rates[3], 50);
}

TEST_F(TQuotaClassLimitsTest, IdleJobsAndOtherComputationsDoNotMoveTheReferenceTimestamp)
{
    Spec_->Limit = 6000;
    auto first = MakePartition("archive", "default", 100, 4);
    auto idle = MakePartition("archive", "default", 2000, 1, false);
    auto live = MakePartition("live", "default", 2000, 1);
    auto rates = AllocatePartitionRates(*Spec_, Spec_->BuildClassWeights(), {&first, &idle, &live});
    EXPECT_DOUBLE_EQ(rates[0], 4800);
    EXPECT_DOUBLE_EQ(rates[1], 0);
    EXPECT_DOUBLE_EQ(rates[2], 1200);
}

TEST_F(TQuotaClassLimitsTest, ClassesKeepTheirBudgetsAndNewJobsGetTheMeanMeasuredDensity)
{
    Spec_->Limit = 6000;
    auto high = New<TDynamicThrottlerClassSpec>();
    high->Weight = 3;
    Spec_->Classes[NFlow::TQuotaClassId("high")] = high;
    auto first = MakePartition("stage", "high", 100, 150);
    auto second = MakePartition("stage", "retired", 100, 50);
    TPartitionProgress fresh;
    fresh.Update({.ComputationId = "stage", .ClassId = "default", .Priority = 140, .Active = true}, {});
    auto rates = AllocatePartitionRates(*Spec_, Spec_->BuildClassWeights(), {&first, &second, &fresh});
    EXPECT_DOUBLE_EQ(rates[0], 4500);
    EXPECT_DOUBLE_EQ(rates[1], 500);
    EXPECT_DOUBLE_EQ(rates[2], 1000);
}

TEST_F(TQuotaClassLimitsTest, SpareCapacityStaysInThePriorityLevelThenInTheQuotaClass)
{
    Spec_->Limit = 6000;
    auto high = New<TDynamicThrottlerClassSpec>();
    high->Weight = 2;
    Spec_->Classes["high"] = high;
    const auto weights = Spec_->BuildClassWeights();
    auto make = [&] (const TQuotaClassId& classId, int priority, bool quotaLimited) {
        TPartitionProgress progress;
        for (int i = 0; i < 4; ++i) {
            auto ts = TSystemTimestamp(100 + i);
            auto key = MakeOrderingKey(ts, ts, {.Priority = priority}, ZeroSystemTimestamp);
            progress.Update({
                    .ComputationId = "stage",
                    .ClassId = classId,
                    .Priority = key.Underlying(),
                    .Admitted = 10 * i,
                    .Active = true,
                    .QuotaLimited = quotaLimited,
                            },
                TDuration::Seconds(10 * i));
        }
        return progress;
    };
    auto sparse = make("high", 1, false);
    auto top = make("high", 1, true);
    auto lower = make("high", 0, true);
    auto other = make("default", 0, true);

    auto rates = AllocatePartitionRates(*Spec_, weights, {&sparse, &top, &lower, &other});
    EXPECT_DOUBLE_EQ(rates[0], 1.25);
    EXPECT_DOUBLE_EQ(rates[1], 3800 - 1.25);
    EXPECT_DOUBLE_EQ(rates[2], 200);
    EXPECT_DOUBLE_EQ(rates[3], 2000);

    rates = AllocatePartitionRates(*Spec_, weights, {&sparse, &lower, &other});
    EXPECT_DOUBLE_EQ(rates[1], 4000 - 1.25);
    EXPECT_DOUBLE_EQ(rates[2], 2000);

    rates = AllocatePartitionRates(*Spec_, weights, {&sparse, &other});
    EXPECT_DOUBLE_EQ(rates[1], 6000 - 1.25);
    EXPECT_DOUBLE_EQ(AllocatePartitionRates(*Spec_, weights, {&sparse}).front(), 6000);
}

TEST(TPartitionProgressTest, ExpiresDemandEstimateAfterLongInactivity)
{
    TPartitionProgress progress;
    auto update = [&] (int now, int admitted, bool active) {
        progress.Update({
                .Admitted = admitted,
                .Active = active,
                .QuotaLimited = false,
                        },
            TDuration::Seconds(now));
    };

    update(10, 10, true);
    update(20, 20, true);
    update(30, 30, true);
    ASSERT_EQ(progress.GetDemandLimit(), 1.25);
    update(40, 30, false);
    update(50, 40, true);
    EXPECT_EQ(progress.GetDemandLimit(), 1.25);
    update(180, 40, false);
    update(190, 50, true);
    EXPECT_FALSE(progress.GetDemandLimit());
}

TEST(TPartitionProgressTest, UsesPairedCountersAtTheFirstMinimumAndLastMaximum)
{
    TPartitionProgress progress;
    auto update = [&] (int now, ui64 priority, i64 admitted) {
        progress.Update({.Priority = priority, .Admitted = admitted}, TDuration::Seconds(now));
    };
    const auto base = std::numeric_limits<ui64>::max() - 100;
    update(0, base + 20, 10);
    update(10, base, 20);
    update(20, base, 40);
    update(30, 0, 90);
    update(40, base + 30, 120);
    update(50, base + 30, 200);
    update(60, base + 10, 250);
    EXPECT_EQ(progress.GetDensity(), 6);
    update(120, 0, 300);
    EXPECT_EQ(progress.GetDensity(), 6);
    update(141, 0, 320);
    EXPECT_FALSE(progress.GetDensity());
    update(145, base + 11, 1);
    EXPECT_FALSE(progress.GetDensity());
}

TEST(TPartitionProgressTest, MeasuresTimeAcrossPriorityLevelsAndKeepsDensityOnRewind)
{
    TPartitionProgress progress;
    for (int i = 0; i < 5; ++i) {
        progress.Update({.Priority = static_cast<ui64>(100 + i), .Admitted = i * 10}, TDuration::Seconds(i));
    }
    EXPECT_EQ(progress.GetDensity(), 10);
    progress.Update({.Priority = (ui64{1} << 56) + 105, .Admitted = 55}, TDuration::Seconds(5));
    EXPECT_EQ(progress.GetDensity(), 11);
    progress.Update({.Priority = 99, .Admitted = 60}, TDuration::Seconds(10));
    EXPECT_EQ(progress.GetDensity(), 11);
    progress.Update({.Priority = ui64{1} << 56, .Admitted = 80}, TDuration::Seconds(20));
    EXPECT_EQ(progress.GetDensity(), 11);
}

TEST(TPartitionProgressTest, ExpiresLastUsableDensityWhenItsMinimumLeavesTheWindow)
{
    TPartitionProgress progress;
    for (int i = 0; i < 5; ++i) {
        progress.Update({.Priority = static_cast<ui64>(100 + i), .Admitted = 10 * i}, TDuration::Seconds(25 * i));
    }
    for (int i = 0; i < 5; ++i) {
        progress.Update({.Priority = static_cast<ui64>(99 - i), .Admitted = 50 + 10 * i}, TDuration::Seconds(115 + i));
    }
    progress.ExpireObservations(TDuration::Seconds(120));
    EXPECT_EQ(progress.GetDensity(), 10);
    progress.ExpireObservations(TDuration::Seconds(121));
    EXPECT_FALSE(progress.GetDensity());
    EXPECT_EQ(progress.GetMaxTimestamp(), 104u);
}

TEST_F(TQuotaClassLimitsTest, NonzeroMaximumSurvivesZeroUntilTheTwoMinuteBoundary)
{
    Spec_->Limit = 6000;
    auto older = MakePartition("stage", "default", 80, 1);
    auto leader = MakePartition("stage", "default", 200, 1);
    auto ratio = [&] {
        auto rates = AllocatePartitionRates(*Spec_, Spec_->BuildClassWeights(), {&older, &leader});
        return rates[0] / rates[1];
    };
    leader.Update({.ComputationId = "stage", .Priority = 190, .Admitted = 50, .Active = true}, TDuration::Seconds(50));
    leader.Update({.ComputationId = "stage", .Priority = 0, .Admitted = 60, .Active = true}, TDuration::Seconds(160));
    older.Update({.ComputationId = "stage", .Priority = 120, .Admitted = 40, .Active = true}, TDuration::Seconds(160));
    EXPECT_EQ(leader.GetMaxTimestamp(), 240u);
    EXPECT_NEAR(ratio(), 19, 1e-9);
    leader.Update({.ComputationId = "stage", .Admitted = 60, .Active = true}, TDuration::Seconds(171));
    EXPECT_FALSE(leader.GetMaxTimestamp());
    EXPECT_NEAR(ratio(), 19, 1e-9);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace
} // namespace NYT::NFlow::NDistributedThrottler
