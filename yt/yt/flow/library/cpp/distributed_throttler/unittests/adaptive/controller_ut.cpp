#include <yt/yt/flow/library/cpp/distributed_throttler/adaptive/controller.h>

#include <yt/yt/flow/library/cpp/common/spec.h>

#include <yt/yt/core/actions/bind.h>
#include <yt/yt/core/actions/invoker.h>

#include <yt/yt/core/concurrency/action_queue.h>
#include <yt/yt/core/concurrency/delayed_executor.h>
#include <yt/yt/core/concurrency/scheduler_api.h>
#include <yt/yt/core/concurrency/suspendable_invoker.h>

#include <yt/yt/core/misc/collection_helpers.h>

#include <yt/yt/core/test_framework/framework.h>

#include <limits>

namespace NYT::NFlow::NDistributedThrottler {

using namespace NConcurrency;

////////////////////////////////////////////////////////////////////////////////

struct TAdaptiveThrottlerControllerTestPeer
{
    static TClosure CaptureLeaseExpiration(
        const TAdaptiveThrottlerControllerPtr& controller,
        const TThrottlerId& throttlerId,
        const std::string& workerId)
    {
        std::lock_guard guard(controller->Mutex_);
        const auto& worker = GetOrCrash(GetOrCrash(controller->Throttlers_, throttlerId).Workers, workerId);
        auto onExpired = BIND_NO_PROPAGATE(
            &TAdaptiveThrottlerController::OnLeaseExpired,
            controller,
            throttlerId,
            workerId,
            worker.SessionId)
            .Via(controller->Invoker_);
        return BIND_NO_PROPAGATE([cookie = worker.ExpirationCookie, onExpired = std::move(onExpired)] {
            TDelayedExecutor::Cancel(cookie);
            onExpired();
        });
    }
};

namespace {

////////////////////////////////////////////////////////////////////////////////

class TAdaptiveThrottlerControllerTest
    : public ::testing::Test
{
protected:
    TDuration Now_ = TDuration::Seconds(100);
    const TActionQueuePtr Queue_ = New<TActionQueue>("AdaptiveControllerTest");
    const ISuspendableInvokerPtr Invoker_ = CreateSuspendableInvoker(Queue_->GetInvoker());
    TAdaptiveThrottlerControllerPtr Controller_;
    THashMap<std::string, std::string> Sessions_;
    const TDynamicThrottlerSpecPtr Spec_ = New<TDynamicThrottlerSpec>();

    void SetUp() override
    {
        WaitFor(Invoker_->Suspend())
            .ThrowOnError();
        Controller_ = New<TAdaptiveThrottlerController>(Invoker_, NProfiling::TProfiler{}, [this] {
            return Now_;
        });
        Spec_->Mode = EThrottlerMode::Adaptive;
        Spec_->Limit = 120;
        Controller_->Reconfigure({{"input", Spec_}});
    }

    void TearDown() override
    {
        Controller_.Reset();
        if (Invoker_->IsSuspended()) {
            Invoker_->Resume();
        }
        Queue_->Shutdown();
    }

    void SetLeaseTimeout(TDuration timeout)
    {
        auto spec = CloneYsonStruct(Spec_);
        spec->Adaptive->HeartbeatPeriod = timeout / 3;
        spec->Adaptive->RateLeaseTimeout = timeout;
        Controller_->Reconfigure({{"input", spec}});
    }

    void ResumeCallbacks()
    {
        Invoker_->Resume();
        WaitFor(BIND([] {
        }).AsyncVia(Invoker_)
                .Run())
            .ThrowOnError();
    }

    static TPartitionSample Sample(ui64 timestamp = 100, i64 admitted = 0)
    {
        return {.ClientId = "partition", .ComputationId = "stage", .ClassId = DefaultQuotaClassId, .Priority = timestamp, .Admitted = admitted, .Active = true};
    }

    std::string Handshake(const std::string& workerId)
    {
        return Sessions_[workerId] = Controller_->Handshake("input", workerId)
            .ValueOrThrow();
    }

    TErrorOr<TRateExchangeResponse> TryRequest(
        const std::string& workerId,
        ui64 sequence,
        std::vector<TPartitionSample> samples)
    {
        if (!Sessions_.contains(workerId) && !workerId.empty()) {
            Handshake(workerId);
        }
        return Controller_->Request({
            .ThrottlerId = "input",
            .WorkerId = workerId,
            .SessionId = Sessions_[workerId],
            .Sequence = sequence,
            .Samples = std::move(samples),
        });
    }

    TRateExchangeResponse Request(const std::string& workerId, ui64 sequence, std::vector<TPartitionSample> samples)
    {
        return TryRequest(workerId, sequence, std::move(samples))
            .ValueOrThrow();
    }

    double RequestRate(const std::string& workerId, ui64 sequence, std::vector<TPartitionSample> samples)
    {
        return Request(workerId, sequence, std::move(samples)).Rate.value();
    }
};

TEST_F(TAdaptiveThrottlerControllerTest, RebalancesOnHeartbeatAndClipsToOutstandingGrants)
{
    Spec_->Limit = 6000;
    Spec_->Adaptive->DoublingBoost = 0;
    Controller_->Reconfigure({{"input", Spec_}});
    for (int i = 0; i < 4; ++i) {
        Request("heavy", i + 1, {Sample(100 + i, 4 * i)});
        Request("light", i + 1, {Sample(100 + i, i)});
        Now_ += TDuration::Seconds(10);
    }
    auto heavy = Sample(104, 16);
    auto light = Sample(104, 4);
    EXPECT_EQ(RequestRate("heavy", 5, {heavy}), 3000);
    EXPECT_EQ(RequestRate("light", 5, {light}), 1200);
    EXPECT_EQ(RequestRate("heavy", 5, {heavy}), 3000);
    EXPECT_EQ(RequestRate("heavy", 6, {heavy}), 4800);
}

TEST_F(TAdaptiveThrottlerControllerTest, SparseWorkerLendsRateAndRecoversOnQuotaPressure)
{
    Spec_->Limit = 6000;
    Controller_->Reconfigure({{"input", Spec_}});
    auto sparse = Sample();
    sparse.ComputationId = "sparse";
    sparse.QuotaLimited = false;
    auto busy = Sample();
    busy.ComputationId = "busy";
    for (int step = 1; step <= 4; ++step) {
        sparse.Admitted += 10;
        busy.Admitted += 30'000;
        Request("sparse", step, {sparse});
        Request("busy", step, {busy});
        Now_ += TDuration::Seconds(10);
    }

    auto sparseRate = RequestRate("sparse", 5, {sparse});
    EXPECT_GE(sparseRate, 1);
    EXPECT_LE(sparseRate, 3);
    EXPECT_NEAR(RequestRate("busy", 5, {busy}), 6000 - sparseRate, 0.001);

    sparse.QuotaLimited = true;
    Request("sparse", 6, {sparse});
    EXPECT_DOUBLE_EQ(RequestRate("busy", 6, {busy}), 3000);
    EXPECT_DOUBLE_EQ(RequestRate("sparse", 7, {sparse}), 3000);
}

TEST_F(TAdaptiveThrottlerControllerTest, SynchronousShortfallRaisesDemandByTheRequestedAmount)
{
    Spec_->Limit = 6000;
    Controller_->Reconfigure({{"input", Spec_}});
    auto sparse = Sample();
    sparse.QuotaLimited = false;
    auto busy = Sample();
    for (int step = 1; step <= 4; ++step) {
        sparse.Admitted += 10;
        Request("sparse", step, {sparse});
        Request("busy", step, {busy});
        Now_ += TDuration::Seconds(10);
    }

    // One large admission followed by ten rejected one-unit calls during repayment.
    sparse.Admitted += 100;
    sparse.UnmetImmediateDemand = 10;
    Request("sparse", 5, {sparse});
    EXPECT_DOUBLE_EQ(RequestRate("busy", 5, {busy}), 6000 - 13.75);
    Now_ += TDuration::Seconds(10);
    sparse.UnmetImmediateDemand = 0;
    sparse.Admitted += 10;
    EXPECT_DOUBLE_EQ(RequestRate("sparse", 6, {sparse}), 13.75);
    Now_ += TDuration::Seconds(10);
    sparse.Admitted += 10;
    EXPECT_DOUBLE_EQ(RequestRate("sparse", 7, {sparse}), 1.25);

    // A genuinely busy polling client can reclaim its full share.
    Now_ += TDuration::Seconds(10);
    sparse.UnmetImmediateDemand = 40'000;
    Request("sparse", 8, {sparse});
    EXPECT_DOUBLE_EQ(RequestRate("busy", 8, {busy}), 3000);
    EXPECT_DOUBLE_EQ(RequestRate("sparse", 9, {sparse}), 3000);
}

TEST_F(TAdaptiveThrottlerControllerTest, RotatingSparseClientsReturnUnusedWorkerRate)
{
    Spec_->Limit = 6000;
    Controller_->Reconfigure({{"input", Spec_}});
    std::vector<TPartitionSample> sparse(3, Sample());
    for (int i = 0; i < std::ssize(sparse); ++i) {
        sparse[i].ClientId = ToString(i);
        sparse[i].QuotaLimited = false;
    }
    for (int step = 1; step <= 20; ++step) {
        for (int i = 0; i < std::ssize(sparse); ++i) {
            sparse[i].Active = (i == step % std::ssize(sparse));
            if (sparse[i].Active) {
                sparse[i].Admitted += 10;
            }
        }
        auto sparseRate = RequestRate("sparse", step, sparse);
        auto busyRate = RequestRate("busy", step, {Sample()});
        if (step > 12) {
            EXPECT_NEAR(sparseRate, 1.25, 0.001);
            EXPECT_NEAR(busyRate, 6000 - sparseRate, 0.001);
        }
        Now_ += TDuration::Seconds(10);
    }
}

TEST_F(TAdaptiveThrottlerControllerTest, WorkerKeepsBorrowedRateWhileItCanUseItWithoutWaiting)
{
    Spec_->Limit = 6000;
    Controller_->Reconfigure({{"input", Spec_}});
    auto sparse = Sample();
    sparse.QuotaLimited = false;
    auto busy = Sample();
    for (int step = 1; step <= 9; ++step) {
        sparse.Admitted += 10;
        // Once the loan covers processing capacity, this worker can keep up without queueing.
        busy.QuotaLimited = step < 5;
        auto consumption = step < 5 ? 3000 : (step < 8 ? 5900 : 4000);
        busy.Admitted += 10 * consumption;
        auto sparseRate = RequestRate("sparse", step, {sparse});
        auto busyRate = RequestRate("busy", step, {busy});
        if (step >= 5) {
            EXPECT_GE(busyRate, consumption);
            EXPECT_LE(busyRate + sparseRate, 6000);
        }
        Now_ += TDuration::Seconds(10);
    }
}

TEST_F(TAdaptiveThrottlerControllerTest, ReclaimedRateAllowsPartialAcquisitionOfAWholeUnit)
{
    auto sparse = Sample();
    sparse.QuotaLimited = false;
    sparse.NeedsWholeToken = true;
    auto busy = Sample();
    for (int step = 1; step <= 4; ++step) {
        sparse.Admitted += 3;
        Request("sparse", step, {sparse});
        Request("busy", step, {busy});
        Now_ += TDuration::Seconds(10);
    }

    auto rate = RequestRate("sparse", 5, {sparse});
    EXPECT_NEAR(rate * Spec_->Adaptive->LocalBucketPeriod.SecondsFloat(), 1.25, 0.001);
    EXPECT_LT(rate, 60);
    EXPECT_NEAR(RequestRate("busy", 5, {busy}), 120 - rate, 0.001);
}

TEST_F(TAdaptiveThrottlerControllerTest, ExpiredRateReturnsToRemainingWorker)
{
    auto timeout = TDuration::MilliSeconds(50);
    SetLeaseTimeout(timeout);
    EXPECT_EQ(RequestRate("old", 1, {Sample()}), 120);
    SetLeaseTimeout(TDuration::Seconds(30));
    EXPECT_EQ(RequestRate("live", 1, {Sample()}), 0);
    WaitFor(TDelayedExecutor::MakeDelayed(timeout * 2))
        .ThrowOnError();
    ResumeCallbacks();
    EXPECT_EQ(RequestRate("live", 2, {Sample()}), 120);
}

TEST_F(TAdaptiveThrottlerControllerTest, FoldsPartitionRatesByWorkerAndClass)
{
    auto high = New<TDynamicThrottlerClassSpec>();
    high->Weight = 3;
    Spec_->Classes.emplace(NFlow::TQuotaClassId("high"), high);
    Controller_->Reconfigure({{"input", Spec_}});
    std::vector<TPartitionSample> mixed{Sample(), Sample()};
    mixed[0].ClassId = "high";
    mixed[1].ClientId = "second";
    mixed[1].ClassId = "unknown";
    const std::vector<TPartitionSample> highDemand{mixed[0]};
    for (int i = 1; i <= 5; ++i) {
        Request("mixed", i, mixed);
        Request("high", i, highDemand);
        if (i < 5) {
            Now_ += TDuration::Seconds(15);
        }
    }
    Request("high", 6, highDemand);
    auto reply = Request("mixed", 6, mixed);
    EXPECT_DOUBLE_EQ(RequestRate("high", 7, highDemand), 45);
    EXPECT_DOUBLE_EQ(reply.Rate.value(), 75);
    EXPECT_DOUBLE_EQ(GetOrCrash(reply.ClassWeights, "high"), 1.5);
    EXPECT_FALSE(reply.ClassWeights.contains("unknown"));
}

TEST_F(TAdaptiveThrottlerControllerTest, LocalWeightsFollowRelativeLagWithinTheWorker)
{
    auto old = Sample(100);
    auto leader = Sample(220);
    leader.ClientId = "leader";
    auto reply = Request("both", 1, {old, leader});
    EXPECT_NEAR(reply.ClientWeights.at("partition") / reply.ClientWeights.at("leader"), 1.3, 1e-9);
    EXPECT_DOUBLE_EQ(reply.Rate.value(), 120);
}

TEST_F(TAdaptiveThrottlerControllerTest, ExpiresOtherWorkersPriorityBeforeAllocating)
{
    SetLeaseTimeout(TDuration::Minutes(5));
    Request("remote", 1, {Sample(2400)});
    Now_ += TDuration::Seconds(121);
    auto leader = Sample(220);
    leader.ClientId = "leader";
    auto reply = Request("local", 1, {Sample(100), leader});
    EXPECT_NEAR(reply.ClientWeights.at("partition") / reply.ClientWeights.at("leader"), 1.3, 1e-9);
}

TEST_F(TAdaptiveThrottlerControllerTest, IdleHeartbeatsDoNotReserveAShare)
{
    const std::vector<TPartitionSample> demand{Sample()};
    EXPECT_DOUBLE_EQ(RequestRate("idle", 1, {}), 0);
    EXPECT_DOUBLE_EQ(RequestRate("active", 1, demand), 120);

    Request("idle", 2, demand);
    Request("active", 2, demand);
    Request("active", 3, demand);
    EXPECT_DOUBLE_EQ(RequestRate("idle", 3, demand), 60);
    auto timeout = TDuration::MilliSeconds(50);
    SetLeaseTimeout(timeout);
    EXPECT_DOUBLE_EQ(RequestRate("idle", 4, {}), 0);
    SetLeaseTimeout(TDuration::Seconds(30));
    EXPECT_DOUBLE_EQ(RequestRate("idle", 5, {}), 0);
    EXPECT_DOUBLE_EQ(RequestRate("active", 4, demand), 120);
    WaitFor(TDelayedExecutor::MakeDelayed(timeout * 2))
        .ThrowOnError();
    ResumeCallbacks();
    EXPECT_DOUBLE_EQ(RequestRate("active", 5, demand), 120);
}

TEST_F(TAdaptiveThrottlerControllerTest, RetriesDoNotRefreshSnapshotLifetime)
{
    const std::vector<TPartitionSample> demand{Sample()};
    auto timeout = TDuration::MilliSeconds(50);
    SetLeaseTimeout(timeout);
    EXPECT_EQ(Request("old", 1, demand).LeaseTimeout, timeout);
    SetLeaseTimeout(TDuration::Seconds(30));
    EXPECT_DOUBLE_EQ(RequestRate("active", 1, demand), 0);
    auto oldSession = GetOrCrash(Sessions_, "old");
    EXPECT_EQ(Handshake("old"), oldSession);
    auto duplicate = Request("old", 1, {});
    EXPECT_EQ(duplicate.LeaseTimeout, timeout);
    EXPECT_DOUBLE_EQ(duplicate.Rate.value(), 120);

    WaitFor(TDelayedExecutor::MakeDelayed(timeout * 2))
        .ThrowOnError();
    ResumeCallbacks();
    auto stale = Request("old", 1, demand);
    EXPECT_TRUE(stale.HandshakeRequired);
    EXPECT_DOUBLE_EQ(stale.Rate.value(), 0);
    auto newSession = Handshake("old");
    EXPECT_NE(newSession, oldSession);
    Sessions_["old"] = oldSession;
    EXPECT_TRUE(Request("old", 2, demand).HandshakeRequired);
    Sessions_["old"] = newSession;
    EXPECT_DOUBLE_EQ(RequestRate("active", 2, demand), 120);
}

TEST_F(TAdaptiveThrottlerControllerTest, ExpiredLeaseCallbackPreservesRejoinedWorker)
{
    const std::vector<TPartitionSample> demand{Sample()};
    auto timeout = TDuration::MilliSeconds(50);
    SetLeaseTimeout(timeout);
    EXPECT_DOUBLE_EQ(RequestRate("worker", 1, demand), 120);
    auto newTimeout = TDuration::Seconds(30);
    SetLeaseTimeout(newTimeout);
    WaitFor(TDelayedExecutor::MakeDelayed(timeout * 2))
        .ThrowOnError();

    // The deadline has passed, but the expiration callback is still queued.
    EXPECT_TRUE(Request("worker", 1, demand).HandshakeRequired);
    EXPECT_TRUE(Request("worker", 2, demand).HandshakeRequired);
    Handshake("worker");
    auto rejoined = Request("worker", 1, demand);
    EXPECT_DOUBLE_EQ(rejoined.Rate.value(), 120);
    EXPECT_EQ(rejoined.LeaseTimeout, newTimeout);
    ResumeCallbacks();
    EXPECT_DOUBLE_EQ(RequestRate("newcomer", 1, demand), 0);
}

TEST_F(TAdaptiveThrottlerControllerTest, StaleExpirationPreservesRenewedGrantAndLease)
{
    const std::vector<TPartitionSample> demand{Sample()};
    auto sessionId = Handshake("worker");
    auto expireOldLease = TAdaptiveThrottlerControllerTestPeer::CaptureLeaseExpiration(
        Controller_,
        "input",
        "worker");

    EXPECT_DOUBLE_EQ(RequestRate("worker", 1, demand), 120);
    EXPECT_DOUBLE_EQ(RequestRate("worker", 1, {}), 120);
    expireOldLease();
    ResumeCallbacks();

    EXPECT_DOUBLE_EQ(RequestRate("newcomer", 1, demand), 0);
    auto renewed = Request("worker", 2, demand);
    EXPECT_FALSE(renewed.HandshakeRequired);
    EXPECT_GT(renewed.Rate.value(), 0);
    EXPECT_EQ(Handshake("worker"), sessionId);
}

TEST_F(TAdaptiveThrottlerControllerTest, EarlyExpirationStillReleasesCapacityAtDeadline)
{
    const std::vector<TPartitionSample> demand{Sample()};
    auto timeout = TDuration::MilliSeconds(200);
    SetLeaseTimeout(timeout);
    ASSERT_DOUBLE_EQ(RequestRate("worker", 1, demand), 120);
    auto expire = TAdaptiveThrottlerControllerTestPeer::CaptureLeaseExpiration(Controller_, "input", "worker");
    expire();
    ResumeCallbacks();
    SetLeaseTimeout(TDuration::Seconds(30));
    EXPECT_DOUBLE_EQ(RequestRate("newcomer", 1, demand), 0);
    WaitFor(TDelayedExecutor::MakeDelayed(timeout * 2))
        .ThrowOnError();
    EXPECT_DOUBLE_EQ(RequestRate("newcomer", 2, demand), 120);
}

TEST_F(TAdaptiveThrottlerControllerTest, RemovedThrottlerCallbackPreservesNewThrottler)
{
    const std::vector<TPartitionSample> demand{Sample()};
    auto timeout = TDuration::MilliSeconds(50);
    SetLeaseTimeout(timeout);
    EXPECT_DOUBLE_EQ(RequestRate("worker", 1, demand), 120);
    WaitFor(TDelayedExecutor::MakeDelayed(timeout * 2))
        .ThrowOnError();
    Controller_->Reconfigure({});
    Controller_->Reconfigure({{"input", Spec_}});
    EXPECT_TRUE(Request("worker", 1, demand).HandshakeRequired);
    Handshake("worker");
    EXPECT_DOUBLE_EQ(RequestRate("worker", 1, demand), 120);
    ResumeCallbacks();
    EXPECT_DOUBLE_EQ(RequestRate("newcomer", 1, demand), 0);
}

TEST_F(TAdaptiveThrottlerControllerTest, InvalidReportsPreserveTheLastObservation)
{
    const std::vector<TPartitionSample> demand{Sample()};
    Request("first", 1, demand);
    EXPECT_FALSE(TryRequest("first", 2, {Sample(), Sample()}).IsOK());
    EXPECT_FALSE(TryRequest("first", 2, {Sample(123, -1)}).IsOK());
    EXPECT_FALSE(TryRequest("", 1, demand).IsOK());
    EXPECT_FALSE(TryRequest("invalid", 0, demand).IsOK());
    EXPECT_DOUBLE_EQ(RequestRate("second", 1, demand), 0);
    EXPECT_DOUBLE_EQ(RequestRate("first", 2, demand), 60);
}

TEST_F(TAdaptiveThrottlerControllerTest, UnlimitedLeaseDoesNotChangeTheRestoredBudget)
{
    auto unlimited = CloneYsonStruct(Spec_);
    unlimited->Limit.reset();
    Controller_->Reconfigure({{"input", unlimited}});
    EXPECT_EQ(Request("old", 1, {Sample()}).Rate, std::nullopt);

    Controller_->Reconfigure({{"input", Spec_}});
    EXPECT_DOUBLE_EQ(RequestRate("active", 1, {Sample()}), 120);
    EXPECT_DOUBLE_EQ(RequestRate("newcomer", 1, {Sample()}), 0);
}

TEST_F(TAdaptiveThrottlerControllerTest, UsesZeroAndFractionalLimitsImmediately)
{
    const std::vector<TPartitionSample> demand{Sample()};
    Request("first", 1, demand);
    auto spec = CloneYsonStruct(Spec_);
    spec->Limit = 0;
    Controller_->Reconfigure({{"input", spec}});
    auto paused = Request("second", 1, demand);
    EXPECT_DOUBLE_EQ(paused.Rate.value(), 0);
    EXPECT_TRUE(paused.ClassWeights.empty());

    spec = CloneYsonStruct(spec);
    spec->Limit = 0.5;
    Controller_->Reconfigure({{"input", spec}});
    EXPECT_DOUBLE_EQ(RequestRate("second", 2, demand), 0);
    auto decrease = Request("first", 2, demand);
    EXPECT_DOUBLE_EQ(decrease.Rate.value(), 0.25);
    EXPECT_DOUBLE_EQ(RequestRate("second", 3, demand), 0.25);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace
} // namespace NYT::NFlow::NDistributedThrottler
