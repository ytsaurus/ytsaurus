#include <yt/yql/providers/dq/task_runner/proportional_runner_pool.h>

#include <yql/essentials/utils/log/log.h>

#include <library/cpp/testing/unittest/registar.h>

#include <util/generic/yexception.h>
#include <util/stream/str.h>

#include <util/system/event.h>

#include <atomic>
#include <future>
#include <memory>
#include <stdexcept>
#include <vector>

namespace NYql::NTaskRunnerProxy {
namespace {

using TLease = std::shared_ptr<const TString>;

struct TProcess {
    TLease Lease;
    bool Warm = false;
    std::atomic<bool> Alive = true;
};

using TOwner = std::unique_ptr<TProcess>;
using TPool = TProportionalRunnerPool<TOwner, TLease>;

TProportionalRunnerKey MakeKey(TString name)
{
    return {.ObjectId = std::move(name)};
}

TOwner MakeProcess(TLease lease, bool warm)
{
    auto process = std::make_unique<TProcess>();
    process->Lease = std::move(lease);
    process->Warm = warm;
    return process;
}

template <class F>
void WaitFor(F&& predicate)
{
    auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(10);
    while (!predicate()) {
        UNIT_ASSERT_C(std::chrono::steady_clock::now() < deadline, "Timed out waiting for the pool");
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
}

struct TFixture {
    NMonitoring::TDynamicCounterPtr Counters = MakeIntrusive<NMonitoring::TDynamicCounters>();
    const std::thread::id Demand = std::this_thread::get_id();
    std::atomic<bool> BlockWarm = false;
    std::atomic<bool> FailWarmA = false;
    std::atomic<bool> CachePresent = true;
    std::atomic<TProcess*> LastWarm = nullptr;
    TManualEvent EnteredLaunch, ResumeLaunch, EnteredStop, ResumeStop;
    std::mutex EventsMutex;
    std::vector<TString> Events;
    std::unique_ptr<TPool> Pool;

    TPool::TCallbacks Callbacks()
    {
        return {
            .Pin = [this] (const TProportionalRunnerKey& key) {
                if (!CachePresent) {
                    throw std::runtime_error("missing file");
                }
                return std::make_shared<const TString>(key.ObjectId);
            },
            .Launch = [this] (const TProportionalRunnerKey& key, const TLease& lease) {
                const bool warm = std::this_thread::get_id() != Demand;
                if (warm && BlockWarm.exchange(false)) {
                    EnteredLaunch.Signal();
                    ResumeLaunch.WaitI();
                }
                if (warm && key.ObjectId == "A" && FailWarmA) {
                    throw std::runtime_error("warm A failed");
                }
                auto process = MakeProcess(lease, warm);
                if (warm) {
                    Record("launch " + key.ObjectId);
                    LastWarm = process.get();
                }
                return process;
            },
            .IsAlive = [] (TOwner& process) { return process->Alive.load(); },
            .Stop = [this] (TOwner& process) {
                const auto& name = *process->Lease;
                Record("stop " + name);
                if (name == "blocked") {
                    EnteredStop.Signal();
                    ResumeStop.WaitI();
                    throw std::runtime_error("failed cleanup");
                }
            },
        };
    }

    void Start(int budget, ui32 window, TMaybe<TProportionalRunnerKey> bootstrap = Nothing())
    {
        Pool = std::make_unique<TPool>(budget, window, std::move(bootstrap), Counters, Callbacks());
    }

    ~TFixture()
    {
        ResumeLaunch.Signal();
        ResumeStop.Signal();
        Pool.reset();
    }

    void Record(TString event)
    {
        std::lock_guard guard(EventsMutex);
        Events.push_back(std::move(event));
    }

    std::vector<TString> ReadEvents()
    {
        std::lock_guard guard(EventsMutex);
        return Events;
    }

    TOwner Get(const TString& name)
    {
        return Pool->Acquire(MakeKey(name));
    }

    i64 Count(const char* name, bool derivative = false)
    {
        return Counters->GetCounter(name, derivative)->Val();
    }

    void WaitForFull(int capacity)
    {
        WaitFor([&] { return Count("ProcessesInPool") == capacity; });
    }
};

Y_UNIT_TEST_SUITE(TProportionalRunnerPoolTest) {
    Y_UNIT_TEST(CountsMissesByTargetBeforeAcquisition) {
        TFixture f;
        f.BlockWarm = true;
        f.Start(1, 3);
        for (int i = 0; i < 3; ++i) {
            UNIT_ASSERT(!f.Get("A")->Warm);
        }
        // The third miss admitted A. The fourth request already has a target.
        UNIT_ASSERT(f.EnteredLaunch.WaitT(TDuration::Seconds(10)));
        UNIT_ASSERT_VALUES_EQUAL(3, f.Count("PoolAcquireMissesWithoutTarget", true));
        UNIT_ASSERT(!f.Get("A")->Warm);
        f.ResumeLaunch.Signal();
        f.WaitForFull(1);
        UNIT_ASSERT(f.Get("A")->Warm);
        UNIT_ASSERT_VALUES_EQUAL(1, f.Count("PoolAcquireHits", true));
        UNIT_ASSERT_VALUES_EQUAL(4, f.Count("PoolAcquireMisses", true));
        UNIT_ASSERT_VALUES_EQUAL(3, f.Count("PoolAcquireMissesWithoutTarget", true));
    }

    Y_UNIT_TEST(AlternatingKeysKeepTheirWarmStock) {
        TFixture f;
        f.Start(3, 6);
        for (int i = 0; i < 6; ++i) {
            f.Get(i % 2 ? "B" : "A");
        }
        f.WaitForFull(3);
        const auto evictions = f.Count("PoolPolicyEvictions", true);
        for (int i = 0; i < 12; ++i) {
            TString key = i % 2 ? "B" : "A";
            auto runner = f.Get(key);
            UNIT_ASSERT(runner->Warm);
            UNIT_ASSERT_VALUES_EQUAL(key, *runner->Lease);
            f.WaitForFull(3);
        }
        UNIT_ASSERT_VALUES_EQUAL(evictions, f.Count("PoolPolicyEvictions", true));
        UNIT_ASSERT_VALUES_EQUAL(0, f.Count("PoolRefillErrors", true));
    }

    Y_UNIT_TEST(MissingExecutableKeepsBootstrapUntilNewVersionIsAvailable) {
        TFixture f;
        f.Start(3, 500, MakeKey("A"));
        f.CachePresent = false;
        for (int i = 0; i < 3; ++i) {
            UNIT_ASSERT_EXCEPTION_CONTAINS(f.Get("X"), std::runtime_error, "missing file");
        }
        UNIT_ASSERT_VALUES_EQUAL(0, f.Count("PoolAcquireMisses", true));
        UNIT_ASSERT_VALUES_EQUAL(0, f.Count("PoolAcquireMissesWithoutTarget", true));
        UNIT_ASSERT_VALUES_EQUAL(3, f.Count("ProcessesInPool"));
        UNIT_ASSERT_VALUES_EQUAL(0, f.Count("PoolPolicyEvictions", true));
        for (int i = 0; i < 3; ++i) {
            UNIT_ASSERT_VALUES_EQUAL("A", *f.Get("A")->Lease);
        }
        UNIT_ASSERT_VALUES_EQUAL(3, f.Count("PoolAcquireHits", true));
        f.WaitForFull(3);

        f.CachePresent = true;
        for (int i = 0; i < 2; ++i) {
            UNIT_ASSERT(!f.Get("X")->Warm);
        }
        UNIT_ASSERT_VALUES_EQUAL(0, f.Count("PoolPolicyEvictions", true));
        f.Get("X");
        f.WaitForFull(3);
        UNIT_ASSERT(f.Get("X")->Warm);
        UNIT_ASSERT_VALUES_EQUAL(0, f.Count("PoolRefillErrors", true));
    }

    Y_UNIT_TEST(LateWarmLaunchUsesCurrentDemand) {
        TFixture f;
        f.BlockWarm = true;
        f.Start(1, 7);
        for (int i = 0; i < 3; ++i) {
            f.Get("A");
        }
        UNIT_ASSERT(f.EnteredLaunch.WaitT(TDuration::Seconds(10)));
        // Window BBAAABB selects B (4:3). Two C requests age out the oldest Bs
        // and reselect A (AAABBCC) without pinning A again.
        for (const auto* name : {"B", "B", "A", "A", "A", "B", "B", "C", "C"}) {
            f.Get(name);
        }
        f.CachePresent = false;
        UNIT_ASSERT_VALUES_EQUAL(0, f.Count("ProcessesInPool"));
        UNIT_ASSERT(f.ReadEvents().empty());
        f.ResumeLaunch.Signal();
        f.WaitForFull(1);
        UNIT_ASSERT_VALUES_EQUAL(1, f.ReadEvents().size());
        UNIT_ASSERT(f.Get("A")->Warm);
        f.WaitForFull(1);
        UNIT_ASSERT(f.Get("A")->Warm);
        UNIT_ASSERT_VALUES_EQUAL(0, f.Count("PoolRefillErrors", true));
    }

    Y_UNIT_TEST(NewCleanupDoesNotStarveReservedLaunch) {
        TFixture f;
        f.BlockWarm = true;
        f.Start(1, 3);
        for (int i = 0; i < 3; ++i) {
            f.Get("A");
        }
        UNIT_ASSERT(f.EnteredLaunch.WaitT(TDuration::Seconds(10)));
        for (int i = 0; i < 3; ++i) {
            f.Get("B");
        }
        auto first = std::make_shared<const TString>("first");
        std::weak_ptr<const TString> released = first;
        f.Pool->Retire(MakeProcess(std::move(first), /*warm*/ false));
        f.Pool->Retire(MakeProcess(std::make_shared<const TString>("blocked"), /*warm*/ false));
        f.ResumeLaunch.Signal();
        UNIT_ASSERT(f.EnteredStop.WaitT(TDuration::Seconds(10)));
        UNIT_ASSERT(released.expired());
        f.Pool->Retire(MakeProcess(std::make_shared<const TString>("new"), /*warm*/ false));
        UNIT_ASSERT(!f.Get("B")->Warm);
        UNIT_ASSERT_VALUES_EQUAL(3, f.Count("ProcessesPendingStop")); // blocked, stale A, new
        f.ResumeStop.Signal();
        WaitFor([&] { return f.Count("ProcessesPendingStop") == 0; });
        const std::vector<TString> expected{"launch A", "stop first", "stop blocked", "stop A", "launch B", "stop new"};
        UNIT_ASSERT(f.ReadEvents() == expected);
        UNIT_ASSERT_VALUES_EQUAL(0, f.Count("PoolPolicyEvictions", true));
        UNIT_ASSERT_VALUES_EQUAL(0, f.Count("PoolRefillErrors", true));
    }

    Y_UNIT_TEST(RetriesWithoutDemandWhileOtherKeyCanRefill) {
        TStringStream log;
        NLog::YqlLoggerScope logger(&log);
        TFixture f;
        f.FailWarmA = true;
        f.Start(2, 6);
        for (int i = 0; i < 6; ++i) {
            f.Get(i % 2 ? "B" : "A");
        }
        WaitFor([&] { return f.Count("ProcessesInPool") == 1 && f.Count("PoolRefillErrors", true) > 0; });
        f.FailWarmA = false;
        f.WaitForFull(2);
        UNIT_ASSERT(f.Get("A")->Warm);
        UNIT_ASSERT(f.Get("B")->Warm);
        f.Pool.reset();
        UNIT_ASSERT_STRING_CONTAINS(log.Str(), "executable=A");
        UNIT_ASSERT_STRING_CONTAINS(log.Str(), "warm A failed");
    }

    Y_UNIT_TEST(LastWarmRunnerCanBeReplenishedAfterCacheEviction) {
        TFixture f;
        f.Start(1, 3);
        for (int i = 0; i < 3; ++i) {
            f.Get("A");
        }
        f.WaitForFull(1);
        f.CachePresent = false;
        auto issued = f.Get("A");
        f.WaitForFull(1);
        UNIT_ASSERT(issued->Warm);
        UNIT_ASSERT(f.Get("A")->Warm);
        f.Pool.reset();
        UNIT_ASSERT_VALUES_EQUAL("A", *issued->Lease);
        UNIT_ASSERT_VALUES_EQUAL(0, f.Count("PoolRefillErrors", true));
    }

    Y_UNIT_TEST(DeadIdleIsCountedOnceAndReplacedWithoutDemand) {
        TFixture f;
        f.Start(1, 3);
        for (int i = 0; i < 3; ++i) {
            f.Get("A");
        }
        f.WaitForFull(1);
        f.LastWarm.load()->Alive = false;
        WaitFor([&] { return f.Count("PoolStopDelayCount", true) > 0; });
        f.WaitForFull(1);
        UNIT_ASSERT(f.Get("A")->Warm);
        UNIT_ASSERT_VALUES_EQUAL(1, f.Count("PoolRefillErrors", true));
        UNIT_ASSERT_VALUES_EQUAL(0, f.Count("PoolPolicyEvictions", true));
    }

    Y_UNIT_TEST(ShutdownDiscardsInflightAndKeepsIssuedProcess) {
        TFixture f;
        f.BlockWarm = true;
        f.Start(1, 3);
        auto issued = f.Get("A");
        f.Get("A");
        f.Get("A");
        UNIT_ASSERT(f.EnteredLaunch.WaitT(TDuration::Seconds(10)));
        f.Pool->BeginShutdown();
        UNIT_ASSERT_EXCEPTION_CONTAINS(f.Get("A"), yexception, "shutting down");
        f.ResumeLaunch.Signal();
        f.Pool.reset();
        UNIT_ASSERT(issued->Alive);
        const std::vector<TString> expected{"launch A", "stop A"};
        UNIT_ASSERT(f.ReadEvents() == expected);
        UNIT_ASSERT_VALUES_EQUAL(0, f.Count("ProcessesInPool"));
        UNIT_ASSERT_VALUES_EQUAL(0, f.Count("ProcessesPendingStop"));
        UNIT_ASSERT_VALUES_EQUAL(0, f.Count("PoolRefillErrors", true));
    }

    Y_UNIT_TEST(ZeroBudgetKeepsDemandAndCleanup) {
        TFixture f;
        f.Start(0, 3, MakeKey("A"));
        for (int i = 0; i < 5; ++i) {
            f.Pool->Retire(f.Get("A"));
        }
        f.Pool.reset();
        UNIT_ASSERT_VALUES_EQUAL(5, f.ReadEvents().size());
        UNIT_ASSERT_VALUES_EQUAL(5, f.Count("PoolAcquireMisses", true));
        UNIT_ASSERT_VALUES_EQUAL(5, f.Count("PoolAcquireMissesWithoutTarget", true));
        UNIT_ASSERT_VALUES_EQUAL(0, f.Count("ProcessesPendingStop"));
        UNIT_ASSERT_VALUES_EQUAL(0, f.Count("ProcessesInPool"));
    }

    Y_UNIT_TEST(SlowDemandCleanupThrottlesAcquisition) {
        TManualEvent enteredPin, resumePin;
        TFixture f;
        auto callbacks = f.Callbacks();
        callbacks.Pin = [&, pin = std::move(callbacks.Pin)] (const TProportionalRunnerKey& key) {
            if (key.ObjectId == "pinning") {
                enteredPin.Signal();
                Y_ENSURE(resumePin.WaitT(TDuration::Seconds(10)), "Timed out waiting to resume pin");
            }
            return pin(key);
        };
        f.Pool = std::make_unique<TPool>(0, 3, Nothing(), f.Counters, std::move(callbacks));

        auto admitted = f.Get("blocked");
        auto pinning = std::async(std::launch::async, [&] { return f.Get("pinning"); });
        UNIT_ASSERT(enteredPin.WaitT(TDuration::Seconds(10)));

        auto first = f.Get("blocked");
        std::weak_ptr<const TString> lease = first->Lease;
        f.Pool->Retire(std::move(first));
        UNIT_ASSERT(f.EnteredStop.WaitT(TDuration::Seconds(10)));
        for (int i = 1; i < 8; ++i) {
            f.Pool->Retire(f.Get("blocked"));
        }
        UNIT_ASSERT_VALUES_EQUAL(8, f.Count("ProcessesPendingStop"));
        resumePin.Signal();
        UNIT_ASSERT_EXCEPTION_CONTAINS(pinning.get(), yexception, "runner cleanup backlog");
        f.CachePresent = false;
        UNIT_ASSERT_EXCEPTION_CONTAINS(f.Get("another"), yexception, "runner cleanup backlog");
        // Eight retired and one already admitted.
        UNIT_ASSERT_VALUES_EQUAL(9, f.Count("PoolAcquireMisses", true));

        f.Pool->Retire(std::move(admitted));
        UNIT_ASSERT(!lease.expired());
        UNIT_ASSERT_VALUES_EQUAL(9, f.Count("ProcessesPendingStop"));
        // Each "blocked" stop throws after release.
        f.ResumeStop.Signal();
        WaitFor([&] { return f.Count("ProcessesPendingStop") == 0; });
        UNIT_ASSERT(lease.expired());
        UNIT_ASSERT_VALUES_EQUAL(9, f.ReadEvents().size());
        f.CachePresent = true;
        UNIT_ASSERT(f.Get("another"));
    }

    Y_UNIT_TEST(WarmEvictionsDoNotThrottleDemand) {
        TFixture f;
        f.Start(9, 3, MakeKey("blocked"));
        for (int i = 0; i < 3; ++i) {
            f.Get("B");
        }
        UNIT_ASSERT(f.EnteredStop.WaitT(TDuration::Seconds(10)));
        UNIT_ASSERT_VALUES_EQUAL(9, f.Count("PoolPolicyEvictions", true));
        for (int i = 0; i < 9; ++i) {
            f.Pool->Retire(f.Get("B"));
        }
        UNIT_ASSERT_EXCEPTION_CONTAINS(f.Get("B"), yexception, "runner cleanup backlog");
    }

    Y_UNIT_TEST(FailedBootstrapRollsBackEarlierChildren) {
        TFixture f;
        auto callbacks = f.Callbacks();
        int starts = 0;
        callbacks.Launch = [&] (const auto&, const TLease& lease) {
            if (++starts == 2) {
                throw std::runtime_error("bootstrap failure");
            }
            return MakeProcess(lease, /*warm*/ true);
        };
        UNIT_ASSERT_EXCEPTION_CONTAINS(
            TPool(3, 3, MakeKey("A"), f.Counters, std::move(callbacks)), std::runtime_error, "bootstrap failure");
        UNIT_ASSERT_VALUES_EQUAL(0, f.Count("ProcessesInPool"));
        UNIT_ASSERT_VALUES_EQUAL(0, f.Count("ProcessesPendingStop"));
        UNIT_ASSERT_VALUES_EQUAL(1, f.ReadEvents().size());
    }

    Y_UNIT_TEST(RetryDeadlinesAreMonotonicAndResetAfterSixtySeconds) {
        using std::chrono::seconds;
        NPrivate::TProportionalRefillRetry retry;
        const auto start = NPrivate::TProportionalRefillRetry::TTime{};
        auto now = start;
        for (const auto expected : {1, 3, 7, 15, 31, 61, 91}) {
            retry.Failed(now);
            UNIT_ASSERT(retry.ReadyAt() == start + seconds(expected));
            now = retry.ReadyAt();
        }
        // 59s since the last failure.
        retry.Failed(start + seconds(120));
        UNIT_ASSERT(retry.ReadyAt() == start + seconds(150));
        retry.Failed(start + seconds(180));
        UNIT_ASSERT(retry.ReadyAt() == start + seconds(181));
    }
}

} // namespace
} // namespace NYql::NTaskRunnerProxy
