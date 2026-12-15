#include <yt/yt/flow/library/cpp/distributed_throttler/adaptive/admission_pool.h>

#include <yt/yt/flow/library/cpp/common/spec.h>

#include <yt/yt/core/concurrency/action_queue.h>
#include <yt/yt/core/concurrency/scheduler_api.h>
#include <yt/yt/core/concurrency/suspendable_invoker.h>

#include <yt/yt/core/actions/invoker.h>

#include <yt/yt/core/test_framework/framework.h>

#include <util/datetime/uptime.h>

#include <algorithm>
#include <limits>

namespace NYT::NFlow::NDistributedThrottler {
namespace {

using namespace NConcurrency;

////////////////////////////////////////////////////////////////////////////////

class TInputAdmissionPoolTest
    : public ::testing::Test
{
protected:
    TActionQueuePtr Queue_;
    ISuspendableInvokerPtr Invoker_;
    TInputAdmissionPoolPtr Pool_;
    int FirstDemandCount_ = 0;
    std::shared_ptr<std::string> Order_ = std::make_shared<std::string>();
    std::vector<TFuture<void>> Pending_;

    void SetUp() override
    {
        Queue_ = New<TActionQueue>("AdmissionTest");
        Invoker_ = CreateSuspendableInvoker(Queue_->GetInvoker());
        Pool_ = New<TInputAdmissionPool>(
            Invoker_,
            NLogging::TLogger("Test"),
            BIND([this] {
                ++FirstDemandCount_;
            }));
        Reconfigure(6000);
    }

    void TearDown() override
    {
        WaitFor(BIND([] {
        }).AsyncVia(Invoker_)
                .Run())
            .ThrowOnError();
        Pool_.Reset();
        Queue_->Shutdown();
    }

    void Reconfigure(std::optional<double> limit, TDuration bucketPeriod = TDuration::MilliSeconds(100))
    {
        auto spec = New<TDynamicThrottlerSpec>();
        spec->Limit = limit;
        spec->Adaptive->LocalBucketPeriod = bucketPeriod;
        Pool_->Reconfigure(std::move(spec));
    }

    std::vector<TPartitionSample> Sample()
    {
        return WaitFor(BIND(&TInputAdmissionPool::SampleProgress, Pool_).AsyncVia(Invoker_).Run())
            .ValueOrThrow();
    }

    bool Grant(
        std::optional<double> rate,
        TDuration validity = TDuration::Seconds(30),
        THashMap<TQuotaClassId, double> classWeights = {},
        THashMap<std::string, double> clientWeights = {})
    {
        return WaitFor(BIND(&TInputAdmissionPool::ApplyRate, Pool_, Uptime() + validity, rate, std::move(classWeights), std::move(clientWeights))
                .AsyncVia(Invoker_)
                .Run())
            .ValueOrThrow();
    }

    void Enqueue(const TInputAdmissionPool::TClientStatePtr& client, i64 amount, char label)
    {
        auto future = Pool_->Throttle(client, amount);
        future.Subscribe(BIND([order = Order_, label] (const TError& error) {
            if (error.IsOK()) {
                order->push_back(label);
            }
        }));
        Pending_.push_back(std::move(future));
    }

    std::string DrainAndGetOrder(
        THashMap<TQuotaClassId, double> classWeights = {},
        THashMap<std::string, double> clientWeights = {})
    {
        Reconfigure(1e9);
        EXPECT_TRUE(Grant(1e9, TDuration::Seconds(30), std::move(classWeights), std::move(clientWeights)));
        WaitFor(AllSucceeded(std::exchange(Pending_, {})).WithTimeout(TDuration::Seconds(5)))
            .ThrowOnError();
        return WaitFor(BIND([order = Order_] {
            return std::exchange(*order, {});
        }).AsyncVia(Invoker_)
                .Run())
            .ValueOrThrow();
    }
};

TEST_F(TInputAdmissionPoolTest, UnlimitedLeaseDrainsWaitersAndDoesNotCarryCreditOrDebt)
{
    auto client = Pool_->RegisterClient("partition", {}, {});
    Pool_->Acquire(client, 500);
    auto pending = Pool_->Throttle(client, 1000);
    Reconfigure(std::nullopt);
    EXPECT_FALSE(Grant(std::nullopt, TDuration::Zero()));
    EXPECT_FALSE(pending.IsSet());
    ASSERT_TRUE(Grant(std::nullopt));
    EXPECT_EQ(0, Pool_->GetAllocatedRate());
    EXPECT_TRUE(WaitFor(pending.WithTimeout(TDuration::Seconds(1))).IsOK());
    EXPECT_EQ(0, Pool_->GetQueueTotalAmount(client));
    EXPECT_FALSE(Pool_->IsOverdraft());
    EXPECT_EQ(TDuration::Zero(), Pool_->GetEstimatedOverdraftDuration(client));
    constexpr auto Max = std::numeric_limits<i64>::max();
    EXPECT_EQ(Max, Pool_->GetAvailable());
    EXPECT_TRUE(Pool_->TryAcquire(client, Max));
    EXPECT_EQ(Max, Pool_->TryAcquireAvailable(client, Max));
    Pool_->Acquire(client, Max);
    Pool_->Release(1);
    EXPECT_EQ(Max, Pool_->GetAvailable());

    Reconfigure(0);
    ASSERT_TRUE(Grant(std::nullopt));
    EXPECT_TRUE(Pool_->IsOverdraft());
    EXPECT_EQ(0, Pool_->GetAvailable());
    EXPECT_FALSE(Pool_->TryAcquire(client, 1));
    Reconfigure(10);
    ASSERT_TRUE(Grant(std::nullopt));
    EXPECT_EQ(0, Pool_->GetAllocatedRate());
    EXPECT_FALSE(Pool_->TryAcquire(client, 1));
    EXPECT_TRUE(Grant(100));
    EXPECT_EQ(10, Pool_->GetAllocatedRate());
}

TEST_F(TInputAdmissionPoolTest, UnlimitedLeaseExpiresWithoutAnotherHeartbeat)
{
    auto client = Pool_->RegisterClient("partition", {}, {});
    Reconfigure(std::nullopt);
    ASSERT_TRUE(Grant(std::nullopt, TDuration::MilliSeconds(100)));
    EXPECT_TRUE(Pool_->TryAcquire(client, 10));
    Sleep(TDuration::MilliSeconds(150));
    EXPECT_FALSE(Pool_->TryAcquire(client, 1));
    EXPECT_EQ(0, Pool_->TryAcquireAvailable(client, 1));
    EXPECT_EQ(0, Pool_->GetAvailable());
    EXPECT_TRUE(Pool_->IsOverdraft());
    EXPECT_EQ(TDuration::Max(), Pool_->GetEstimatedOverdraftDuration(client));
}

TEST_F(TInputAdmissionPoolTest, FullyBlockedDemandThenDrain)
{
    auto client = Pool_->RegisterClient("partition", [] {
        return "vip";
    },
        [] {
            return 123;
        });
    EXPECT_FALSE(Sample().front().Active);
    Sleep(TDuration::MilliSeconds(20));
    auto pending = Pool_->Throttle(client, 1);
    auto first = Sample();
    ASSERT_EQ(1u, first.size());
    EXPECT_EQ("vip", first[0].ClassId);
    EXPECT_EQ(123u, first[0].Priority);
    EXPECT_TRUE(first[0].Active);
    EXPECT_EQ(0, first[0].Admitted);
    auto stillBlocked = Sample();
    ASSERT_EQ(1u, stillBlocked.size());
    EXPECT_TRUE(stillBlocked[0].Active);
    ASSERT_TRUE(Grant(100));
    EXPECT_TRUE(WaitFor(pending.WithTimeout(TDuration::Seconds(2))).IsOK());
    EXPECT_EQ(0, Pool_->GetQueueTotalAmount(client));
    EXPECT_EQ(1, Sample().front().Admitted);
    EXPECT_FALSE(Sample().front().Active);
}

TEST_F(TInputAdmissionPoolTest, ReportsQuotaWaitsBetweenHeartbeats)
{
    auto client = Pool_->RegisterClient("job", {}, {});
    auto pending = Pool_->Throttle(client, 1);
    EXPECT_TRUE(Sample().front().QuotaLimited);
    ASSERT_TRUE(Grant(10'000));
    WaitFor(pending).ThrowOnError();
    Sample();
    Sleep(TDuration::MilliSeconds(20));
    WaitFor(Pool_->Throttle(client, 1)).ThrowOnError();
    EXPECT_FALSE(Sample().front().QuotaLimited);

    ASSERT_TRUE(Pool_->TryAcquire(client, 1'000'000));
    EXPECT_FALSE(Pool_->TryAcquire(client, 1));
    auto sample = Sample().front();
    EXPECT_FALSE(sample.QuotaLimited);
    EXPECT_EQ(1, sample.UnmetImmediateDemand);
    EXPECT_EQ(0, Sample().front().UnmetImmediateDemand);
}

TEST_F(TInputAdmissionPoolTest, BriefQuotaWaitDoesNotHideSpareCapacity)
{
    auto client = Pool_->RegisterClient("job", {}, {});
    Sample();
    auto start = Uptime();
    auto pending = Pool_->Throttle(client, 1);
    ASSERT_TRUE(Grant(10'000));
    WaitFor(pending).ThrowOnError();
    Sleep(std::max(TDuration::MilliSeconds(30), (Uptime() - start) * 10));
    ASSERT_TRUE(Pool_->TryAcquire(client, 3));
    auto sample = Sample().front();
    EXPECT_FALSE(sample.QuotaLimited);
    EXPECT_FALSE(sample.NeedsWholeToken);
}

TEST_F(TInputAdmissionPoolTest, ReportsCurrentJobPriorityWhileQueuedAndAfterAdmission)
{
    std::atomic<TPriority> priority = 100;
    auto client = Pool_->RegisterClient("job", {}, [&] {
        return priority.load();
    },
        "stage");
    auto first = Pool_->Throttle(client, 20);
    priority = 150;
    auto second = Pool_->Throttle(client, 30);

    auto waiting = Sample();
    ASSERT_EQ(waiting.size(), 1u);
    EXPECT_EQ(waiting[0].ComputationId, "stage");
    EXPECT_EQ(waiting[0].Priority, 150);
    EXPECT_EQ(waiting[0].Admitted, 0);

    ASSERT_TRUE(Grant(6000));
    WaitFor(AllSucceeded(std::vector{first, second}))
        .ThrowOnError();
    priority = 200;
    auto observed = Sample();
    ASSERT_EQ(observed.size(), 1u);
    EXPECT_TRUE(observed[0].Active);
    EXPECT_EQ(observed[0].Priority, 200);
    EXPECT_EQ(observed[0].Admitted, 50);
    EXPECT_FALSE(Sample()[0].Active);
}

TEST_F(TInputAdmissionPoolTest, ReportsPriorityUpdatesWhileABatchIsBlocked)
{
    std::atomic<TPriority> priority = 100;
    auto client = Pool_->RegisterClient("job", {}, [&] {
        return priority.load();
    });
    auto first = Pool_->Throttle(client, 4000);
    ASSERT_TRUE(Grant(100));
    WaitFor(first.WithTimeout(TDuration::Seconds(2)))
        .ThrowOnError();
    priority = 220;
    auto pending = Pool_->Throttle(client, 1);
    priority = 0;
    auto sample = Sample();
    ASSERT_EQ(sample.size(), 1u);
    EXPECT_EQ(sample[0].Admitted, 4000);
    EXPECT_EQ(sample[0].Priority, 0);
    EXPECT_TRUE(sample[0].Active);
    EXPECT_FALSE(pending.IsSet());
    pending.Cancel(TError("Test finished"));
}

TEST_F(TInputAdmissionPoolTest, EqualWeightsShareRowsAcrossUnequalBatchesWithoutPriority)
{
    auto large = Pool_->RegisterClient("large", {}, {});
    auto small = Pool_->RegisterClient("small", {}, {});
    Enqueue(large, 100, 'L');
    Enqueue(large, 100, 'L');
    for (int index = 0; index < 5; ++index) {
        Enqueue(small, 25, 'S');
    }
    EXPECT_EQ(DrainAndGetOrder(), "LSSSSLS");
}

TEST_F(TInputAdmissionPoolTest, DividesRowsByWeightAcrossDifferentBatchSizes)
{
    auto old = Pool_->RegisterClient("old", {}, {}, "old");
    auto young = Pool_->RegisterClient("young", {}, {}, "young");
    THashMap<std::string, double> weights;
    for (const auto& sample : Sample()) {
        weights[sample.ClientId] = sample.ComputationId == "old" ? 1.3 : 1.0;
    }
    for (int index = 0; index < 530; ++index) {
        Enqueue(old, 100, 'O');
        Enqueue(young, 25, 'Y');
    }
    auto order = DrainAndGetOrder({}, std::move(weights));
    auto oldCount = std::count(order.begin(), order.begin() + 530, 'O');
    EXPECT_NEAR(oldCount * 100, 1.3 * (530 - oldCount) * 25, 100.0);
}

TEST_F(TInputAdmissionPoolTest, IdleClientDoesNotAccumulateCatchUpService)
{
    auto old = Pool_->RegisterClient("old", {}, {});
    auto young = Pool_->RegisterClient("young", {}, {});
    for (int index = 0; index < 100; ++index) {
        Enqueue(old, 100, 'O');
    }
    EXPECT_EQ(DrainAndGetOrder(), std::string(100, 'O'));
    ASSERT_TRUE(Grant(0));
    Enqueue(old, 100, 'O');
    for (int index = 0; index < 5; ++index) {
        Enqueue(young, 25, 'Y');
    }
    EXPECT_EQ(DrainAndGetOrder(), "YYYYOY");
}

TEST_F(TInputAdmissionPoolTest, RefreshPreservesOrderAndReplacementStartsAtCurrentVirtualTime)
{
    auto z = Pool_->RegisterClient("z", {}, {});
    auto b = Pool_->RegisterClient("b", {}, {});
    auto a = Pool_->RegisterClient("a", {}, {});
    Enqueue(z, 1'000'000, 'Z');
    Enqueue(z, 100, 'Z');
    Enqueue(b, 17, 'B');
    Enqueue(a, 100, 'A');
    Sample();
    Sample();
    ASSERT_TRUE(Grant(100));
    WaitFor(Pending_.front().WithTimeout(TDuration::Seconds(2)))
        .ThrowOnError();
    ASSERT_TRUE(Grant(0));
    Pool_->UnregisterClient(b);
    EXPECT_THROW_WITH_SUBSTRING(
        WaitFor(Pending_[2])
            .ThrowOnError(),
        "Admission client destroyed");
    Pending_.erase(Pending_.begin() + 2);
    b = Pool_->RegisterClient("b", {}, {});
    Enqueue(b, 100, 'B');
    EXPECT_EQ(DrainAndGetOrder(), "ZABZ");
}

TEST_F(TInputAdmissionPoolTest, WeightedClassesAreIndependentOfTimestampsAndPartitionCounts)
{
    auto a = Pool_->RegisterClient("a", [] {
        return "a";
    },
        [] {
            return 200;
        });
    std::vector<TInputAdmissionPool::TClientStatePtr> clients;
    for (int index = 0; index < 4; ++index) {
        clients.push_back(Pool_->RegisterClient(std::to_string(index), [] {
            return "b";
        },
            [] {
                return 100;
            }));
    }
    for (int index = 0; index < 400; ++index) {
        Enqueue(a, 100, 'A');
        Enqueue(clients[index % 4], 100, 'B');
    }
    auto order = DrainAndGetOrder({{"a", 3}, {"b", 1}});
    EXPECT_EQ(std::count(order.begin(), order.begin() + 400, 'A'), 300);
}

TEST_F(TInputAdmissionPoolTest, ReconfigurationMovesRetiredAndUnknownClassesToDefault)
{
    std::atomic<bool> moved = false;
    auto retired = Pool_->RegisterClient("retired", [] {
        return "a";
    },
        {});
    auto unknown = Pool_->RegisterClient("unknown", [] {
        return "unknown";
    },
        {});
    auto moving = Pool_->RegisterClient("moving", [&] {
        return moved ? "b" : "a";
    },
        {});
    ASSERT_TRUE(Grant(0, TDuration::Seconds(30), {{"a", 3}}));
    for (int index = 0; index < 4; ++index) {
        Enqueue(retired, 100, 'R');
        Enqueue(unknown, 100, 'U');
        Enqueue(moving, 100, 'M');
    }
    Sample();
    moved = true;
    auto order = DrainAndGetOrder({{"b", 1}});
    EXPECT_EQ(std::count(order.begin(), order.begin() + 8, 'M'), 4);
    EXPECT_EQ(std::count(order.begin(), order.begin() + 8, 'R'), 2);
    EXPECT_EQ(std::count(order.begin(), order.begin() + 8, 'U'), 2);
}

TEST_F(TInputAdmissionPoolTest, IdleJobPreservesClassSharesAndOtherJobsUseAllQuota)
{
    auto a = Pool_->RegisterClient("a", [] {
        return "a";
    },
        {});
    auto idle = Pool_->RegisterClient("idle", [] {
        return "a";
    },
        {});
    auto b = Pool_->RegisterClient("b", [] {
        return "b";
    },
        {});
    for (int index = 0; index < 300; ++index) {
        Enqueue(a, 100, 'A');
        Enqueue(b, 100, 'B');
    }
    auto order = DrainAndGetOrder({{"a", 3}, {"b", 1}});
    EXPECT_EQ(std::count(order.begin(), order.begin() + 400, 'A'), 300);
    EXPECT_EQ(std::count(order.begin() + 400, order.end(), 'B'), 200);
    ASSERT_TRUE(Grant(0));
    for (int index = 0; index < 300; ++index) {
        Enqueue(a, 100, 'A');
        Enqueue(idle, 100, 'I');
        Enqueue(b, 100, 'B');
    }
    order = DrainAndGetOrder({{"a", 3}, {"b", 1}});
    EXPECT_EQ(std::count(order.begin(), order.begin() + 400, 'B'), 100);
    EXPECT_NEAR(std::count(order.begin(), order.begin() + 400, 'A'), 150, 1);
    EXPECT_NEAR(std::count(order.begin(), order.begin() + 400, 'I'), 150, 1);
    EXPECT_EQ(Pool_->GetQueueTotalAmount(a), 0);
    EXPECT_EQ(Pool_->GetQueueTotalAmount(idle), 0);
    EXPECT_EQ(Pool_->GetQueueTotalAmount(b), 0);
}

TEST_F(TInputAdmissionPoolTest, IdleCreditIsCappedWithinOneGrant)
{
    auto bucketPeriod = TDuration::MilliSeconds(125);
    Reconfigure(1024, bucketPeriod);
    ASSERT_TRUE(Grant(1024));

    Sleep(2 * bucketPeriod);
    EXPECT_EQ(128, Pool_->GetAvailable());
}

TEST_F(TInputAdmissionPoolTest, SynchronousDemandStartsHeartbeatsAndReportsProgress)
{
    auto client = Pool_->RegisterClient("polling", {}, {});
    EXPECT_EQ(0, Pool_->GetAvailable());
    EXPECT_TRUE(Pool_->TryAcquire(client, 0));
    EXPECT_FALSE(Sample().front().Active);
    EXPECT_EQ(0, FirstDemandCount_);

    for (int index = 0; index < 2; ++index) {
        EXPECT_FALSE(Pool_->TryAcquire(client, 1));
        auto sample = Sample().front();
        EXPECT_TRUE(sample.Active);
        EXPECT_EQ(0, sample.Admitted);
        EXPECT_EQ(1, FirstDemandCount_);
    }
    EXPECT_FALSE(Sample().front().Active);

    Reconfigure(6000, TDuration::Seconds(1024));
    ASSERT_TRUE(Grant(6000));
    Sleep(TDuration::MilliSeconds(20));
    ASSERT_GT(Pool_->GetAvailable(), 1);
    // A one-token bucket that takes 1024 seconds to refill.
    ASSERT_TRUE(Grant(1.0 / 1024));
    EXPECT_EQ(1, Pool_->GetAvailable());
    EXPECT_TRUE(Pool_->TryAcquire(client, 100));
    EXPECT_LT(Pool_->GetAvailable(), 0);
    EXPECT_TRUE(Pool_->IsOverdraft());
    EXPECT_FALSE(Pool_->TryAcquire(client, 1));
    auto sample = Sample().front();
    EXPECT_EQ(100, sample.Admitted);
    EXPECT_FALSE(sample.NeedsWholeToken);
    EXPECT_TRUE(sample.Active);
    EXPECT_FALSE(Sample().front().Active);
}

TEST_F(TInputAdmissionPoolTest, SynchronousCallsYieldToAnAsyncRequestBeforeEnqueue)
{
    auto polling = Pool_->RegisterClient("polling", {}, {});
    auto queued = Pool_->RegisterClient("queued", {}, {});
    ASSERT_TRUE(Grant(6000));
    Sleep(TDuration::MilliSeconds(20));
    ASSERT_GT(Pool_->GetAvailable(), 1);

    WaitFor(Invoker_->Suspend())
        .ThrowOnError();
    auto pending = Pool_->Throttle(queued, 1);
    EXPECT_GT(Pool_->GetAvailable(), 0);
    EXPECT_FALSE(Pool_->IsOverdraft());
    EXPECT_FALSE(Pool_->TryAcquire(polling, 1));
    EXPECT_EQ(0, Pool_->TryAcquireAvailable(polling, 1));
    Invoker_->Resume();

    WaitFor(pending.WithTimeout(TDuration::Seconds(2)))
        .ThrowOnError();
    EXPECT_GT(Pool_->GetAvailable(), 0);
    EXPECT_TRUE(Pool_->TryAcquire(polling, 1));
}

TEST_F(TInputAdmissionPoolTest, ImmediateCallsDistinguishFractionalCreditFromWholeUnits)
{
    auto client = Pool_->RegisterClient("job", {}, {});
    Reconfigure(5, TDuration::MilliSeconds(100));
    ASSERT_TRUE(Grant(5));
    Sleep(TDuration::MilliSeconds(10));
    EXPECT_EQ(0, Pool_->GetAvailable());
    EXPECT_FALSE(Pool_->IsOverdraft());
    EXPECT_EQ(0, Pool_->TryAcquireAvailable(client, 100));
    EXPECT_TRUE(Pool_->TryAcquire(client, 100));
    EXPECT_TRUE(Pool_->IsOverdraft());
    EXPECT_FALSE(Pool_->TryAcquire(client, 1));
    auto sample = Sample().front();
    EXPECT_EQ(100, sample.Admitted);
    EXPECT_FALSE(sample.QuotaLimited);
    EXPECT_EQ(101, sample.UnmetImmediateDemand);
    EXPECT_TRUE(sample.NeedsWholeToken);
    EXPECT_FALSE(Sample().front().NeedsWholeToken);
}

TEST_F(TInputAdmissionPoolTest, PartialAcquisitionChargesOnlyAvailableWholeUnits)
{
    auto client = Pool_->RegisterClient("job", {}, {});
    Reconfigure(1.0 / 1024, TDuration::Seconds(16 * 1024));
    ASSERT_TRUE(Grant(1.0 / 1024));
    Pool_->Release(1000);
    EXPECT_EQ(4, Pool_->TryAcquireAvailable(client, 4));
    EXPECT_EQ(12, Pool_->TryAcquireAvailable(client, 100));
    auto sample = Sample().front();
    EXPECT_EQ(16, sample.Admitted);
    EXPECT_FALSE(sample.QuotaLimited);
    EXPECT_EQ(88, sample.UnmetImmediateDemand);
    EXPECT_TRUE(sample.NeedsWholeToken);
}

TEST_F(TInputAdmissionPoolTest, UnmetImmediateDemandSaturatesAndResetsBetweenHeartbeats)
{
    auto client = Pool_->RegisterClient("job", {}, {});
    constexpr auto Max = std::numeric_limits<i64>::max();
    EXPECT_FALSE(Pool_->TryAcquire(client, Max - 1));
    EXPECT_EQ(0, Pool_->TryAcquireAvailable(client, 2));
    EXPECT_EQ(Max, Sample().front().UnmetImmediateDemand);
    EXPECT_EQ(0, Sample().front().UnmetImmediateDemand);
}

TEST_F(TInputAdmissionPoolTest, UnconditionalAccountingPreservesDebtWithoutAGrant)
{
    auto client = Pool_->RegisterClient("job", {}, {});
    Pool_->Acquire(client, 0);
    Pool_->Release(1000);
    EXPECT_EQ(0, Pool_->TryAcquireAvailable(client, 0));
    EXPECT_EQ(0, Pool_->GetAvailable());
    EXPECT_TRUE(Pool_->IsOverdraft());
    EXPECT_EQ(TDuration::Max(), Pool_->GetEstimatedOverdraftDuration(client));
    EXPECT_FALSE(Sample().front().Active);
    EXPECT_EQ(0, FirstDemandCount_);

    constexpr auto Max = std::numeric_limits<i64>::max();
    Pool_->Acquire(client, Max);
    Pool_->Acquire(client, Max);
    EXPECT_EQ(std::numeric_limits<i64>::min(), Pool_->GetAvailable());
    Pool_->Release(Max);
    EXPECT_LT(Pool_->GetAvailable(), 0);
    Pool_->Release(Max);
    EXPECT_EQ(0, Pool_->GetAvailable());
    ASSERT_TRUE(Grant(0));
    Pool_->Acquire(client, 7);
    Pool_->Release(2);
    EXPECT_EQ(-5, Pool_->GetAvailable());
    EXPECT_FALSE(Pool_->TryAcquire(client, 1));
    EXPECT_TRUE(Sample().front().Active);
    EXPECT_EQ(1, FirstDemandCount_);
}

TEST_F(TInputAdmissionPoolTest, RefundWakesWaitingJobAndQueueEstimateIsPerJob)
{
    auto first = Pool_->RegisterClient("first", {}, {});
    auto second = Pool_->RegisterClient("second", {}, {});
    ASSERT_TRUE(Grant(2));
    Pool_->Acquire(first, 1000);
    auto pending = Pool_->Throttle(second, 20);
    Sample();
    EXPECT_FALSE(pending.IsSet());
    EXPECT_EQ(0, Pool_->GetQueueTotalAmount(first));
    EXPECT_EQ(TDuration::Zero(), Pool_->GetEstimatedOverdraftDuration(first));
    EXPECT_EQ(TDuration::Seconds(10), Pool_->GetEstimatedOverdraftDuration(second));
    Pool_->Release(1001);
    EXPECT_TRUE(WaitFor(pending.WithTimeout(TDuration::Seconds(2))).IsOK());
    EXPECT_LT(Pool_->GetAvailable(), 0);
}

TEST_F(TInputAdmissionPoolTest, ExpiredGrantCannotSpendRefunds)
{
    auto client = Pool_->RegisterClient("job", {}, {});
    ASSERT_TRUE(Grant(1, TDuration::MilliSeconds(50)));
    Pool_->Acquire(client, 100);
    Sleep(TDuration::MilliSeconds(100));
    Pool_->Release(1000);
    EXPECT_EQ(0, Pool_->GetAvailable());
    EXPECT_TRUE(Pool_->IsOverdraft());
    EXPECT_FALSE(Pool_->TryAcquire(client, 1));
    EXPECT_EQ(0, Pool_->TryAcquireAvailable(client, 1));
    EXPECT_EQ(TDuration::Max(), Pool_->GetEstimatedOverdraftDuration(client));
}

TEST_F(TInputAdmissionPoolTest, FirstJobWithDemandStartsHeartbeatsOnce)
{
    auto first = Pool_->RegisterClient("first", {}, {});
    auto second = Pool_->RegisterClient("second", {}, {});
    EXPECT_FALSE(Sample().front().Active);
    EXPECT_EQ(0, FirstDemandCount_);
    auto pending = Pool_->Throttle(first, 1);
    EXPECT_EQ(2u, Sample().size());
    EXPECT_EQ(1, FirstDemandCount_);
    Pool_->UnregisterClient(first);
    EXPECT_THROW_WITH_SUBSTRING(
        WaitFor(pending)
            .ThrowOnError(),
        "Admission client destroyed");
    auto next = Pool_->Throttle(second, 1);
    ASSERT_EQ(1u, Sample().size());
    EXPECT_EQ(1, FirstDemandCount_);
    ASSERT_TRUE(Grant(100));
    EXPECT_TRUE(WaitFor(next.WithTimeout(TDuration::Seconds(2))).IsOK());
}

TEST_F(TInputAdmissionPoolTest, CancellationBeforeAdmissionRemovesDemand)
{
    auto client = Pool_->RegisterClient("partition", {}, {});
    auto canceled = Pool_->Throttle(client, 500);
    ASSERT_EQ(1u, Sample().size());
    canceled.Cancel(TError("Canceled by test"));
    EXPECT_FALSE(Sample().front().Active);
    auto next = Pool_->Throttle(client, 20);
    ASSERT_TRUE(Grant(100));
    EXPECT_TRUE(WaitFor(next.WithTimeout(TDuration::Seconds(2))).IsOK());
}

TEST_F(TInputAdmissionPoolTest, CanceledRequestCannotConsumeAnEarlierQueuedGrant)
{
    auto client = Pool_->RegisterClient("partition", {}, {});
    auto canceled = Pool_->Throttle(client, 4000);
    Sample();
    WaitFor(Invoker_->Suspend())
        .ThrowOnError();
    auto grant = BIND(&TInputAdmissionPool::ApplyRate, Pool_, Uptime() + TDuration::Seconds(30), 100.0, THashMap<TQuotaClassId, double>{}, THashMap<std::string, double>{})
        .AsyncVia(Invoker_)
        .Run();
    Sleep(TDuration::MilliSeconds(20));
    canceled.Cancel(TError("Canceled by test"));
    auto next = Pool_->Throttle(client, 1);
    Invoker_->Resume();

    EXPECT_TRUE(WaitFor(grant)
            .ValueOrThrow());
    EXPECT_FALSE(WaitFor(canceled).IsOK());
    EXPECT_TRUE(WaitFor(next.WithTimeout(TDuration::Seconds(1))).IsOK());
    EXPECT_EQ(1, Sample().front().Admitted);
    EXPECT_EQ(0, Pool_->GetQueueTotalAmount(client));
}

TEST_F(TInputAdmissionPoolTest, CancellationClaimsRequestBeforeQueuedAdmission)
{
    auto client = Pool_->RegisterClient("partition", {}, {});
    ASSERT_TRUE(Grant(100));
    Sleep(TDuration::MilliSeconds(20));
    ASSERT_GT(Pool_->GetAvailable(), 0);
    WaitFor(Invoker_->Suspend())
        .ThrowOnError();
    auto canceled = Pool_->Throttle(client, 4000);
    canceled.Cancel(TError("Canceled by test"));
    auto next = Pool_->Throttle(client, 1);
    Invoker_->Resume();

    EXPECT_FALSE(WaitFor(canceled).IsOK());
    EXPECT_TRUE(WaitFor(next.WithTimeout(TDuration::Seconds(1))).IsOK());
    EXPECT_EQ(1, Sample().front().Admitted);
    EXPECT_EQ(0, Pool_->GetQueueTotalAmount(client));
}

TEST_F(TInputAdmissionPoolTest, LargeAdmissionsKeepProgressNonNegative)
{
    auto client = Pool_->RegisterClient("partition", {}, {});
    Reconfigure(1e22);
    ASSERT_TRUE(Grant(1e22));
    Sleep(TDuration::MilliSeconds(20));
    EXPECT_EQ(std::numeric_limits<i64>::max(), Pool_->GetAvailable());
    ASSERT_TRUE(Pool_->TryAcquire(client, std::numeric_limits<i64>::max()));
    EXPECT_EQ(std::numeric_limits<i64>::max(), Sample().front().Admitted);
    ASSERT_TRUE(Pool_->TryAcquire(client, std::numeric_limits<i64>::max()));
    auto sample = Sample().front();
    EXPECT_GE(sample.Admitted, 0);
    EXPECT_TRUE(sample.Active);
}

TEST_F(TInputAdmissionPoolTest, ReportsDemandBeforeEnqueueWhenQueueAmountOverflows)
{
    auto client = Pool_->RegisterClient("partition", {}, {});
    Sample();
    WaitFor(Invoker_->Suspend())
        .ThrowOnError();
    auto beforeEnqueue = BIND(&TInputAdmissionPool::SampleProgress, Pool_)
        .AsyncVia(Invoker_)
        .Run();
    auto large = Pool_->Throttle(client, std::numeric_limits<i64>::max());
    auto small = Pool_->Throttle(client, 1);
    EXPECT_EQ(std::numeric_limits<i64>::max(), Pool_->GetQueueTotalAmount(client));
    Invoker_->Resume();

    EXPECT_TRUE(WaitFor(beforeEnqueue)
            .ValueOrThrow()
            .front()
            .Active);
    EXPECT_TRUE(Sample().front().Active);
    Pool_->Acquire(client, 1000);
    ASSERT_TRUE(Grant(0.001));
    EXPECT_EQ(TDuration::Max(), Pool_->GetEstimatedOverdraftDuration(client));
    large.Cancel(TError("Canceled by test"));
    EXPECT_TRUE(Sample().front().Active);
    EXPECT_EQ(1, Pool_->GetQueueTotalAmount(client));
    small.Cancel(TError("Canceled by test"));
    EXPECT_FALSE(Sample().front().Active);
    EXPECT_EQ(0, Pool_->GetQueueTotalAmount(client));
}

TEST_F(TInputAdmissionPoolTest, ZeroGrantPreservesBatchDebt)
{
    auto client = Pool_->RegisterClient("partition", {}, {});
    auto first = Pool_->Throttle(client, 4000);
    ASSERT_TRUE(Grant(100));
    WaitFor(first.WithTimeout(TDuration::Seconds(2)))
        .ThrowOnError();
    ASSERT_TRUE(Grant(0));
    auto next = Pool_->Throttle(client, 1);
    ASSERT_TRUE(Grant(100));

    EXPECT_FALSE(WaitFor(next.WithTimeout(TDuration::MilliSeconds(100))).IsOK());
    EXPECT_EQ(4000, Sample().front().Admitted);
}

TEST_F(TInputAdmissionPoolTest, ReconfigurationPreservesBatchDebt)
{
    auto client = Pool_->RegisterClient("partition", {}, {});
    auto first = Pool_->Throttle(client, 4000);
    ASSERT_TRUE(Grant(100));
    WaitFor(first.WithTimeout(TDuration::Seconds(2)))
        .ThrowOnError();
    Reconfigure(0, TDuration::Seconds(1));
    auto next = Pool_->Throttle(client, 1);
    Reconfigure(100, TDuration::Seconds(2));
    ASSERT_TRUE(Grant(100));

    EXPECT_FALSE(WaitFor(next.WithTimeout(TDuration::MilliSeconds(100))).IsOK());
    EXPECT_EQ(4000, Sample().front().Admitted);
}

TEST_F(TInputAdmissionPoolTest, ExpiredGrantPreservesBatchDebt)
{
    auto client = Pool_->RegisterClient("partition", {}, {});
    auto first = Pool_->Throttle(client, 4000);
    ASSERT_TRUE(Grant(100, TDuration::MilliSeconds(50)));
    WaitFor(first.WithTimeout(TDuration::Seconds(2)))
        .ThrowOnError();
    Sleep(TDuration::MilliSeconds(100));
    auto next = Pool_->Throttle(client, 1);
    ASSERT_TRUE(Grant(100));

    EXPECT_FALSE(WaitFor(next.WithTimeout(TDuration::MilliSeconds(100))).IsOK());
    EXPECT_EQ(4000, Sample().front().Admitted);
}

TEST_F(TInputAdmissionPoolTest, ExpiredGrantDoesNotRepayDebtWhileIdle)
{
    auto client = Pool_->RegisterClient("partition", {}, {});
    auto first = Pool_->Throttle(client, 1000);
    ASSERT_TRUE(Grant(1000, TDuration::MilliSeconds(100)));
    WaitFor(first.WithTimeout(TDuration::Seconds(2)))
        .ThrowOnError();
    Sleep(TDuration::MilliSeconds(1200));
    ASSERT_TRUE(Grant(1000));
    auto next = Pool_->Throttle(client, 1);

    EXPECT_FALSE(WaitFor(next.WithTimeout(TDuration::MilliSeconds(100))).IsOK());
    EXPECT_EQ(1000, Sample().front().Admitted);
}

TEST_F(TInputAdmissionPoolTest, ExpiredGrantTimerDoesNotRepayDebt)
{
    auto client = Pool_->RegisterClient("partition", {}, {});
    auto first = Pool_->Throttle(client, 1000);
    ASSERT_TRUE(Grant(1000, TDuration::MilliSeconds(100)));
    WaitFor(first.WithTimeout(TDuration::Seconds(2)))
        .ThrowOnError();
    auto next = Pool_->Throttle(client, 1);
    Sample();
    Sleep(TDuration::MilliSeconds(1200));
    EXPECT_FALSE(next.IsSet());
    ASSERT_TRUE(Grant(1000));

    EXPECT_FALSE(WaitFor(next.WithTimeout(TDuration::MilliSeconds(100))).IsOK());
    EXPECT_EQ(1000, Sample().front().Admitted);
}

TEST_F(TInputAdmissionPoolTest, FractionalRateAdmitsBatchOnPositiveCredit)
{
    auto client = Pool_->RegisterClient("partition", {}, {});
    auto pending = Pool_->Throttle(client, 1);
    ASSERT_TRUE(Grant(1.0 / 1024));
    EXPECT_TRUE(WaitFor(pending.WithTimeout(TDuration::Seconds(2))).IsOK());
    EXPECT_EQ(1, Sample().front().Admitted);
}

TEST_F(TInputAdmissionPoolTest, PausingBlocksAnOutstandingPositiveReply)
{
    auto client = Pool_->RegisterClient("partition", {}, {});
    ASSERT_TRUE(Grant(100));
    Reconfigure(0);
    ASSERT_TRUE(Grant(100));
    auto pending = Pool_->Throttle(client, 1);
    auto paused = Sample();
    ASSERT_EQ(1u, paused.size());
    EXPECT_TRUE(paused.front().Active);
    EXPECT_EQ(0, paused.front().Admitted);
    EXPECT_FALSE(pending.IsSet());
    Reconfigure(100);
    ASSERT_TRUE(Grant(100));
    EXPECT_TRUE(WaitFor(pending.WithTimeout(TDuration::Seconds(2))).IsOK());
}

TEST_F(TInputAdmissionPoolTest, LowerGrantAppliesBeforeTheNextExchange)
{
    auto client = Pool_->RegisterClient("partition", {}, {});
    ASSERT_TRUE(Grant(100));
    ASSERT_TRUE(Grant(0));
    auto pending = Pool_->Throttle(client, 1);
    WaitFor(BIND([] {
    }).AsyncVia(Invoker_)
            .Run())
        .ThrowOnError();
    EXPECT_FALSE(pending.IsSet());
    ASSERT_TRUE(Grant(100));
    EXPECT_TRUE(WaitFor(pending.WithTimeout(TDuration::Seconds(2))).IsOK());
}

TEST_F(TInputAdmissionPoolTest, PositiveCreditAdmitsAWholeBatchAndTheNextOneWaits)
{
    Reconfigure(100, TDuration::Seconds(20));
    auto client = Pool_->RegisterClient("partition", {}, {});
    auto batch = Pool_->Throttle(client, 4000);
    ASSERT_TRUE(Grant(100));
    ASSERT_TRUE(WaitFor(batch.WithTimeout(TDuration::Seconds(2))).IsOK());
    EXPECT_LT(Pool_->GetAvailable(), 0);
    EXPECT_TRUE(Pool_->IsOverdraft());
    EXPECT_FALSE(Pool_->TryAcquire(client, 1));
    auto next = Pool_->Throttle(client, 1);
    Sample();
    EXPECT_FALSE(next.IsSet());
    next.Cancel(TError("Test finished"));
}

TEST_F(TInputAdmissionPoolTest, ExpiredRateCannotAdmitUntilRenewal)
{
    auto client = Pool_->RegisterClient("partition", {}, {});
    EXPECT_FALSE(Grant(100, TDuration::Zero()));
    ASSERT_TRUE(Grant(100, TDuration::MilliSeconds(50)));
    Sleep(TDuration::MilliSeconds(100));
    EXPECT_EQ(0, Pool_->GetAvailable());
    EXPECT_FALSE(Pool_->TryAcquire(client, 1));
    auto pending = Pool_->Throttle(client, 1);
    Sample();
    EXPECT_FALSE(pending.IsSet());
    ASSERT_TRUE(Grant(100));
    EXPECT_TRUE(WaitFor(pending.WithTimeout(TDuration::Seconds(2))).IsOK());
}

TEST_F(TInputAdmissionPoolTest, TerminalErrorFailsPendingAndFutureCalls)
{
    auto client = Pool_->RegisterClient("partition", {}, {});
    auto pending = Pool_->Throttle(client, 1);
    ASSERT_EQ(1u, Sample().size());
    Pool_->SetError(TError("Controller retries exhausted"));
    EXPECT_THROW_WITH_SUBSTRING(
        WaitFor(pending)
            .ThrowOnError(),
        "Controller retries exhausted");
    EXPECT_FALSE(Grant(100));
    EXPECT_THROW_WITH_SUBSTRING(
        WaitFor(Pool_->Throttle(client, 1))
            .ThrowOnError(),
        "Controller retries exhausted");
    EXPECT_THROW_WITH_SUBSTRING(
        WaitFor(Pool_->GetFailureFuture())
            .ThrowOnError(),
        "Controller retries exhausted");
}

////////////////////////////////////////////////////////////////////////////////

} // namespace
} // namespace NYT::NFlow::NDistributedThrottler
