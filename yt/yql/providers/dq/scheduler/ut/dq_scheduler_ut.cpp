#include "../dq_scheduler.h"

#include <library/cpp/testing/unittest/registar.h>

#include <yql/essentials/providers/common/metrics/metrics_registry.h>

#include <util/generic/hash_set.h>
#include <util/generic/yexception.h>

#include <limits>

using namespace NYql::NDq;
using ESuspendStatus = IScheduler::ESuspendStatus;

namespace {
NYql::NDqProto::TAllocateWorkersRequest MakeRequest(ui32 count, const TString& user) {
    NYql::NDqProto::TAllocateWorkersRequest request;
    request.SetCount(count);
    request.SetUser(user);
    return request;
}

NYql::NProto::TDqConfig::TScheduler MakeRunningLimiterConfig() {
    NYql::NProto::TDqConfig::TScheduler config;
    config.SetLimitRunningTasksPerUserPercent(50);
    return config;
}

IScheduler::TPtr MakeRunningLimiterScheduler(
    size_t targetCapacity,
    NYql::IMetricsRegistryPtr metricsRegistry = {})
{
    return IScheduler::Make(
        MakeRunningLimiterConfig(),
        std::move(metricsRegistry),
        targetCapacity);
}

NActors::TActorId MakeSender() {
    static ui64 LocalId = 1;
    return NActors::TActorId(1, 0, LocalId++, 0);
}

using TProcessedTasks = std::tuple<size_t, size_t, size_t>;

TProcessedTasks RunHardReserveScenario(
    size_t smallRequests,
    size_t largeRequests,
    ui32 largeRequestSize,
    const IScheduler::TProcessLimits& limits,
    bool keepReserveForLiteralRequests)
{
    NYql::NProto::TDqConfig::TScheduler cfg;
    cfg.SetKeepReserveForLiteralRequests(keepReserveForLiteralRequests);
    const auto scheduler = IScheduler::Make(cfg);
    for (size_t i = 0; i < smallRequests; ++i) {
        scheduler->Suspend({MakeRequest(1U, "small"), {}});
    }
    for (size_t i = 0; i < largeRequests; ++i) {
        scheduler->Suspend({MakeRequest(largeRequestSize, "large"), {}});
    }

    size_t small = 0;
    size_t large = 0;
    scheduler->Process(limits, [&] (const IScheduler::TWaitInfo& wait) {
        (wait.Request.GetCount() == 1 ? small : large) += wait.Request.GetCount();
        return true;
    });
    return {small, large, scheduler->UpdateMetrics()};
}

void CheckGraphLimit(
    const NYql::NProto::TDqConfig::TScheduler& config,
    ui32 targetCapacity,
    size_t expectedLimit,
    const char* expectedSource = nullptr,
    size_t targetReservedSlots = 0)
{
    const auto scheduler = IScheduler::Make(config, /*metricsRegistry*/ {}, targetCapacity, targetReservedSlots);
    UNIT_ASSERT_VALUES_EQUAL(scheduler->GetGraphTaskLimit().Value, expectedLimit);
    if (expectedSource) {
        UNIT_ASSERT_VALUES_EQUAL(TString(scheduler->GetGraphTaskLimit().Source), expectedSource);
    }

    for (ui32 count = 1; count <= targetCapacity + 1; ++count) {
        const auto trial = IScheduler::Make(config, /*metricsRegistry*/ {}, targetCapacity, targetReservedSlots);
        UNIT_ASSERT(trial->Suspend({MakeRequest(count, "user"), {}}).Status == ESuspendStatus::Accepted);
        bool allocated = false;
        const IScheduler::TProcessLimits limits{targetCapacity, targetCapacity, targetCapacity - targetReservedSlots};
        trial->Process(limits, [&] (const IScheduler::TWaitInfo&) {
            allocated = true;
            return true;
        });
        UNIT_ASSERT_VALUES_EQUAL(allocated, count <= expectedLimit);
    }
}

}

Y_UNIT_TEST_SUITE(TSchedulerTest) {
    Y_UNIT_TEST(HardReserveQuotas) {
        struct TCase {
            size_t SmallRequests;
            size_t LargeRequests;
            ui32 LargeRequestSize;
            IScheduler::TProcessLimits Limits;
            bool KeepReserveForLiteralRequests;
            TProcessedTasks Expected;
        };
        const TVector<TCase> cases = {
            {0, 1, 100, {.TotalSlots = 100, .FreeSlots = 100, .LargeSlotsBudget = 100}, false, {0, 100, 0}},
            {0, 1, 100, {.TotalSlots = 100, .FreeSlots = 100, .LargeSlotsBudget = 100}, true, {0, 0, 1}},
            {8, 1, 2, {.TotalSlots = 10, .FreeSlots = 10, .LargeSlotsBudget = 2}, false, {8, 2, 0}},
            {10, 25, 3, {.TotalSlots = 100, .FreeSlots = 100, .LargeSlotsBudget = 90}, true, {10, 75, 0}},
            {4, 1, 2, {.TotalSlots = 4, .FreeSlots = 4, .LargeSlotsBudget = 0}, true, {4, 0, 1}},
        };

        for (const auto& scenario : cases) {
            const auto actual = RunHardReserveScenario(
                scenario.SmallRequests,
                scenario.LargeRequests,
                scenario.LargeRequestSize,
                scenario.Limits,
                scenario.KeepReserveForLiteralRequests);
            UNIT_ASSERT_VALUES_EQUAL(std::get<0>(actual), std::get<0>(scenario.Expected));
            UNIT_ASSERT_VALUES_EQUAL(std::get<1>(actual), std::get<1>(scenario.Expected));
            UNIT_ASSERT_VALUES_EQUAL(std::get<2>(actual), std::get<2>(scenario.Expected));
        }
    }

    Y_UNIT_TEST(UserLimiterDoesNotReleaseReservedSlotsToLargeRequests) {
        NYql::NProto::TDqConfig::TScheduler cfg;
        cfg.SetLimitTasksPerWindow(true);
        const auto scheduler = IScheduler::Make(cfg);

        scheduler->Suspend({MakeRequest(5U, "limited"), {}});
        scheduler->Process(10, 10, [] (const IScheduler::TWaitInfo&) { return true; });

        scheduler->Suspend({MakeRequest(1U, "limited"), {}});
        scheduler->Suspend({MakeRequest(2U, "large"), {}});

        size_t allocatedTasks = 0;
        const auto processor = [&] (const IScheduler::TWaitInfo& wait) {
            allocatedTasks += wait.Request.GetCount();
            return true;
        };
        scheduler->Process(
            {.TotalSlots = 10, .FreeSlots = 4, .LargeSlotsBudget = 0},
            processor);

        UNIT_ASSERT_VALUES_EQUAL(allocatedTasks, 0);
        UNIT_ASSERT_VALUES_EQUAL(scheduler->UpdateMetrics(), 2);
    }

    Y_UNIT_TEST(ZeroLargeBudgetDoesNotRetryRejectedLiteral) {
        const auto scheduler = IScheduler::Make();
        scheduler->Suspend({MakeRequest(1U, "small"), {}});
        scheduler->Suspend({MakeRequest(2U, "large"), {}});

        size_t attempts = 0;
        scheduler->Process(
            {.TotalSlots = 10, .FreeSlots = 10, .LargeSlotsBudget = 0},
            [&] (const IScheduler::TWaitInfo& wait) {
                ++attempts;
                UNIT_ASSERT_VALUES_EQUAL(wait.Request.GetCount(), 1);
                return false;
            });

        UNIT_ASSERT_VALUES_EQUAL(attempts, 1);
        UNIT_ASSERT_VALUES_EQUAL(scheduler->UpdateMetrics(), 2);
    }

    Y_UNIT_TEST(HardReserveKeepsRunningLimitedLargeRequestsFromBlockingLiterals) {
        const auto scheduler = MakeRunningLimiterScheduler(10);
        scheduler->Suspend({MakeRequest(5U, "limited"), {}});
        scheduler->Process(10, 10, [] (const IScheduler::TWaitInfo&) { return true; });

        scheduler->Suspend({MakeRequest(2U, "limited"), {}});
        for (int i = 0; i < 5; ++i) {
            scheduler->Suspend({MakeRequest(1U, "literal"), {}});
        }

        size_t allocated = 0;
        scheduler->Process(
            {.TotalSlots = 10, .FreeSlots = 5, .LargeSlotsBudget = 2},
            [&] (const IScheduler::TWaitInfo& wait) {
                UNIT_ASSERT_VALUES_EQUAL(wait.Request.GetCount(), 1);
                ++allocated;
                return true;
            });

        UNIT_ASSERT_VALUES_EQUAL(allocated, 5);
        UNIT_ASSERT_VALUES_EQUAL(scheduler->UpdateMetrics(), 1);
    }

    Y_UNIT_TEST(HardReserveKeepsRunningLimitedLiteralsFromBlockingLargeRequests) {
        const auto scheduler = MakeRunningLimiterScheduler(10);
        scheduler->Suspend({MakeRequest(5U, "limited"), {}});
        scheduler->Process(20, 20, [] (const IScheduler::TWaitInfo&) { return true; });

        scheduler->Suspend({MakeRequest(1U, "limited"), {}});
        scheduler->Suspend({MakeRequest(4U, "large1"), {}});
        scheduler->Suspend({MakeRequest(4U, "large2"), {}});

        size_t allocated = 0;
        scheduler->Process(
            {.TotalSlots = 20, .FreeSlots = 10, .LargeSlotsBudget = 8},
            [&] (const IScheduler::TWaitInfo& wait) {
                UNIT_ASSERT_VALUES_EQUAL(wait.Request.GetCount(), 4);
                allocated += wait.Request.GetCount();
                return true;
            });

        UNIT_ASSERT_VALUES_EQUAL(allocated, 8);
        UNIT_ASSERT_VALUES_EQUAL(scheduler->UpdateMetrics(), 1);
    }

    Y_UNIT_TEST(GraphLimitMatchesLiteralReserveQuota) {
        const TVector<size_t> reservedLimits = {0, 1, 2, 3, 3, 4, 5, 6, 6};
        for (ui32 targetCapacity = 0; targetCapacity < reservedLimits.size(); ++targetCapacity) {
            for (const bool reserve : {false, true}) {
                NYql::NProto::TDqConfig::TScheduler config;
                config.SetKeepReserveForLiteralRequests(reserve);
                CheckGraphLimit(config, targetCapacity, reserve ? reservedLimits[targetCapacity] : targetCapacity);
            }
        }

        NYql::NProto::TDqConfig::TScheduler config;
        CheckGraphLimit(config, /*targetCapacity*/ 100, /*expectedLimit*/ 75, "KeepReserveForLiteralRequests");
        config.SetKeepReserveForLiteralRequests(false);
        CheckGraphLimit(config, /*targetCapacity*/ 100, /*expectedLimit*/ 100, "target capacity");
    }

    Y_UNIT_TEST(GraphLimitIncludesWindowBudget) {
        NYql::NProto::TDqConfig::TScheduler config;
        config.SetKeepReserveForLiteralRequests(false);
        config.SetLimitTasksPerWindow(true);

        config.SetLimiterNumerator(0);
        config.SetLimiterDenumerator(1);
        CheckGraphLimit(config, /*targetCapacity*/ 10, /*expectedLimit*/ 0, "LimitTasksPerWindow");

        config.SetLimiterNumerator(1);
        config.SetLimiterDenumerator(2);
        CheckGraphLimit(config, /*targetCapacity*/ 1, /*expectedLimit*/ 0);
        CheckGraphLimit(config, /*targetCapacity*/ 10, /*expectedLimit*/ 5, "LimitTasksPerWindow");

        config.SetLimiterDenumerator(1);
        CheckGraphLimit(config, /*targetCapacity*/ 10, /*expectedLimit*/ 10, "target capacity");
        config.SetLimiterNumerator(2);
        CheckGraphLimit(config, /*targetCapacity*/ 10, /*expectedLimit*/ 10, "target capacity");

        config.SetKeepReserveForLiteralRequests(true);
        CheckGraphLimit(config, /*targetCapacity*/ 10, /*expectedLimit*/ 8, "KeepReserveForLiteralRequests");
        config.SetLimiterNumerator(1);
        config.SetLimiterDenumerator(2);
        CheckGraphLimit(config, /*targetCapacity*/ 100, /*expectedLimit*/ 50, "LimitTasksPerWindow");

        config.SetLimiterNumerator(3);
        config.SetLimiterDenumerator(4);
        CheckGraphLimit(config, /*targetCapacity*/ 100, /*expectedLimit*/ 75, "KeepReserveForLiteralRequests");
    }

    Y_UNIT_TEST(GraphLimitIncludesHardReserve) {
        NYql::NProto::TDqConfig::TScheduler config;
        CheckGraphLimit(config, 100, 70, "literal hard reserve", 30);
        CheckGraphLimit(config, 100, 75, "KeepReserveForLiteralRequests", 10);
        CheckGraphLimit(config, 10, 1, "literal hard reserve", 10);

        config.SetLimitTasksPerWindow(true);
        config.SetLimiterNumerator(1);
        config.SetLimiterDenumerator(2);
        CheckGraphLimit(config, 100, 50, "LimitTasksPerWindow", 30);
        config.SetLimiterNumerator(0);
        CheckGraphLimit(config, 10, 0, "LimitTasksPerWindow", 10);
    }

    Y_UNIT_TEST(GraphLimitKeepsPerUserPercentOfRawTarget) {
        auto config = MakeRunningLimiterConfig();
        const auto scheduler = IScheduler::Make(config, /*metricsRegistry*/ {}, /*targetCapacity*/ 100, /*targetReservedSlots*/ 30);
        UNIT_ASSERT_VALUES_EQUAL(scheduler->GetGraphTaskLimit().Value, 70);
        UNIT_ASSERT_VALUES_EQUAL(scheduler->GetRunningTasksPerUserLimit(), 50);
    }

    Y_UNIT_TEST(WindowBudgetCanExceedCurrentCapacity) {
        NYql::NProto::TDqConfig::TScheduler config;
        config.SetKeepReserveForLiteralRequests(false);
        config.SetLimitTasksPerWindow(true);
        config.SetLimiterNumerator(2);
        config.SetLimiterDenumerator(1);
        config.SetHistoryKeepingTime(1);
        const auto scheduler = IScheduler::Make(config, /*metricsRegistry*/ {}, /*targetCapacity*/ 10);
        UNIT_ASSERT_VALUES_EQUAL(scheduler->GetGraphTaskLimit().Value, 10);

        const auto now = TInstant::Now();
        ui32 allocatedCount = 0;
        const auto allocate = [&] (const IScheduler::TWaitInfo& info) {
            allocatedCount += info.Request.GetCount();
            return true;
        };
        for (const ui32 count : {8, 8, 4}) {
            UNIT_ASSERT(scheduler->Suspend({MakeRequest(count, "user"), {}}).Status == ESuspendStatus::Accepted);
            scheduler->Process(/*totalWorkersCount*/ 10, /*freeWorkersCount*/ 10, allocate, now);
            UNIT_ASSERT_VALUES_EQUAL(scheduler->UpdateMetrics(), 0);
            scheduler->ReleaseRunningTasks("user", count);
        }
        UNIT_ASSERT_VALUES_EQUAL(allocatedCount, 20);

        UNIT_ASSERT(scheduler->Suspend({MakeRequest(1, "user"), {}}).Status == ESuspendStatus::Accepted);
        scheduler->Process(/*totalWorkersCount*/ 10, /*freeWorkersCount*/ 10, allocate, now);
        UNIT_ASSERT_VALUES_EQUAL(scheduler->UpdateMetrics(), 1);
        UNIT_ASSERT_VALUES_EQUAL(allocatedCount, 20);

        scheduler->Process(
            /*totalWorkersCount*/ 10,
            /*freeWorkersCount*/ 10,
            allocate,
            now + TDuration::Minutes(1));
        UNIT_ASSERT_VALUES_EQUAL(scheduler->UpdateMetrics(), 0);
        UNIT_ASSERT_VALUES_EQUAL(allocatedCount, 21);
    }

    Y_UNIT_TEST(WindowBudgetValidatesOnlyEnabledDenominator) {
        NYql::NProto::TDqConfig::TScheduler config;
        config.SetLimiterDenumerator(0);
        CheckGraphLimit(config, /*targetCapacity*/ 8, /*expectedLimit*/ 6);

        config.SetLimitTasksPerWindow(true);
        UNIT_ASSERT_EXCEPTION_CONTAINS(
            IScheduler::Make(config),
            yexception,
            "DQ window limiter denominator must be positive");
    }

    Y_UNIT_TEST(WindowBudgetDoesNotOverflow) {
        NYql::NProto::TDqConfig::TScheduler config;
        config.SetKeepReserveForLiteralRequests(false);
        config.SetLimitTasksPerWindow(true);
        config.SetLimiterNumerator(2);
        config.SetLimiterDenumerator(2);
        const auto targetCapacity = std::numeric_limits<size_t>::max() / 2 + 1;
        const auto scheduler = IScheduler::Make(config, /*metricsRegistry*/ {}, targetCapacity);
        UNIT_ASSERT_VALUES_EQUAL(scheduler->GetGraphTaskLimit().Value, targetCapacity);
        UNIT_ASSERT(scheduler->Suspend({MakeRequest(1, "user"), {}}).Status == ESuspendStatus::Accepted);
        bool allocated = false;
        scheduler->Process(targetCapacity, targetCapacity, [&] (const IScheduler::TWaitInfo&) {
            allocated = true;
            return true;
        });
        UNIT_ASSERT(allocated);

        config.SetLimiterNumerator(std::numeric_limits<ui32>::max());
        config.SetLimiterDenumerator(1);
        const auto maximumTarget = std::numeric_limits<size_t>::max();
        const auto saturatedScheduler = IScheduler::Make(config, /*metricsRegistry*/ {}, maximumTarget);
        UNIT_ASSERT_VALUES_EQUAL(saturatedScheduler->GetGraphTaskLimit().Value, maximumTarget);

        config.SetLimiterDenumerator(std::numeric_limits<ui32>::max());
        const auto remainderScheduler = IScheduler::Make(config, /*metricsRegistry*/ {}, maximumTarget - 1);
        UNIT_ASSERT_VALUES_EQUAL(remainderScheduler->GetGraphTaskLimit().Value, maximumTarget - 1);
    }

    Y_UNIT_TEST(SimpleFifo) {
        const auto scheduler = IScheduler::Make();
        UNIT_ASSERT(scheduler);

        scheduler->Suspend({MakeRequest(3U, "user1"), {}});
        scheduler->Suspend({MakeRequest(7U, "user2"), {}});
        scheduler->Suspend({MakeRequest(5U, "user3"), {}});

        size_t workers = 30U;
        std::vector<size_t> counts;
        const auto processor = [&](const IScheduler::TWaitInfo& wait) {
            counts.emplace_back(wait.Request.GetCount());
            return true;
        };

        scheduler->Process(workers, workers, processor);

        const std::vector<size_t> expected = {3U, 7U, 5U};
        UNIT_ASSERT_VALUES_EQUAL(counts, expected);
    }

    Y_UNIT_TEST(ReserveForSmall) {
        const auto scheduler = IScheduler::Make();
        UNIT_ASSERT(scheduler);

        scheduler->Suspend({MakeRequest(3U, "user1"), {}});
        scheduler->Suspend({MakeRequest(7U, "user2"), {}});
        scheduler->Suspend({MakeRequest(5U, "user3"), {}});

        UNIT_ASSERT_VALUES_EQUAL(scheduler->UpdateMetrics(), 3U);

        size_t workers = 5U;
        std::vector<size_t> counts;
        const auto processor = [&](const IScheduler::TWaitInfo& wait) {
            counts.emplace_back(wait.Request.GetCount());
            return true;
        };

        scheduler->Process(15U, workers, processor);

        UNIT_ASSERT_VALUES_EQUAL(scheduler->UpdateMetrics(), 2U);

        scheduler->Process(15U, workers = 8U, processor);

        UNIT_ASSERT_VALUES_EQUAL(scheduler->UpdateMetrics(), 1U);

        scheduler->Process(15U, workers = 8U, processor);

        UNIT_ASSERT_VALUES_EQUAL(scheduler->UpdateMetrics(), 1U);

        const std::vector<size_t> expected = {3U, 5U};
        UNIT_ASSERT_VALUES_EQUAL(counts, expected);
    }

    Y_UNIT_TEST(OneUserForCluster) {
        NYql::NProto::TDqConfig::TScheduler cfg;
        cfg.SetHistoryKeepingTime(1);
        cfg.SetLimitTasksPerWindow(true);

        NYql::TSensorsGroupPtr sensors = MakeIntrusive<NYql::TSensorsGroup>();
        const auto scheduler = IScheduler::Make(cfg, NYql::CreateMetricsRegistry(sensors));
        UNIT_ASSERT(scheduler);
        const auto userLimited = sensors->GetSubgroup("component", "scheduler")
            ->FindCounter("UserLimited");
        UNIT_ASSERT(userLimited);
        UNIT_ASSERT(userLimited->ForDerivative());
        UNIT_ASSERT_VALUES_EQUAL(userLimited->Val(), 0);

        scheduler->Suspend({MakeRequest(3U, "user1"), {}});
        scheduler->Suspend({MakeRequest(3U, "user1"), {}});

        UNIT_ASSERT_VALUES_EQUAL(scheduler->UpdateMetrics(), 2U);

        std::vector<size_t> counts;
        const auto processor = [&](const IScheduler::TWaitInfo& wait) {
            counts.emplace_back(wait.Request.GetCount());
            return true;
        };

        const auto now = TInstant::Now();
        scheduler->Process(11U, 7U, processor, now);

        UNIT_ASSERT_VALUES_EQUAL(scheduler->UpdateMetrics(), 1U);
        UNIT_ASSERT_VALUES_EQUAL(userLimited->Val(), 1);

        scheduler->Process(11U, 7U, processor, now);

        UNIT_ASSERT_VALUES_EQUAL(scheduler->UpdateMetrics(), 1U);
        UNIT_ASSERT_VALUES_EQUAL(userLimited->Val(), 2);

        const std::vector<size_t> expected = {3U};
        UNIT_ASSERT_VALUES_EQUAL(counts, expected);
    }

    Y_UNIT_TEST(DoNotReserveForSmall) {
        NYql::NProto::TDqConfig::TScheduler cfg;
        cfg.SetKeepReserveForLiteralRequests(false);

        const auto scheduler = IScheduler::Make(cfg);
        UNIT_ASSERT(scheduler);

        scheduler->Suspend({MakeRequest(3U, "user1"), {}});
        scheduler->Suspend({MakeRequest(7U, "user2"), {}});
        scheduler->Suspend({MakeRequest(5U, "user3"), {}});

        UNIT_ASSERT_VALUES_EQUAL(scheduler->UpdateMetrics(), 3U);

        size_t workers = 5U;
        std::vector<size_t> counts;
        const auto processor = [&](const IScheduler::TWaitInfo& wait) {
            counts.emplace_back(wait.Request.GetCount());
            return true;
        };

        scheduler->Process(30U, workers, processor);

        UNIT_ASSERT_VALUES_EQUAL(scheduler->UpdateMetrics(), 2U);

        scheduler->Process(30U, workers = 8U, processor);

        UNIT_ASSERT_VALUES_EQUAL(scheduler->UpdateMetrics(), 1U);

        scheduler->Process(30U, workers = 8U, processor);

        UNIT_ASSERT_VALUES_EQUAL(scheduler->UpdateMetrics(), 0U);

        const std::vector<size_t> expected = {3U, 7U, 5U};
        UNIT_ASSERT_VALUES_EQUAL(counts, expected);
    }

    Y_UNIT_TEST(NewbieFirst) {
        const auto scheduler = IScheduler::Make();
        UNIT_ASSERT(scheduler);

        scheduler->Suspend({MakeRequest(3U, "user1"), {}});
        scheduler->Suspend({MakeRequest(7U, "user1"), {}});
        scheduler->Suspend({MakeRequest(5U, "user1"), {}});

        size_t workers = 15U;
        std::vector<size_t> counts;
        const auto processor = [&](const IScheduler::TWaitInfo& wait) {
            counts.emplace_back(wait.Request.GetCount());
            return true;
        };

        scheduler->Process(33U, workers, processor);

        scheduler->Suspend({MakeRequest(3U, "user2"), {}});
        scheduler->Suspend({MakeRequest(7U, "user2"), {}});
        scheduler->Suspend({MakeRequest(5U, "user2"), {}});

        workers += 10U;

        scheduler->Process(33U, workers, processor);
        workers += 10U;

        scheduler->Process(33U, workers, processor);

        const std::vector<size_t> expected = {3U, 7U, 3U, 7U, 5U, 5U};
        UNIT_ASSERT_VALUES_EQUAL(counts, expected);
    }

    Y_UNIT_TEST(FifoAfterOneHour) {
        const auto scheduler = IScheduler::Make();
        UNIT_ASSERT(scheduler);

        scheduler->Suspend({MakeRequest(3U, "user1"), {}});
        scheduler->Suspend({MakeRequest(7U, "user1"), {}});
        scheduler->Suspend({MakeRequest(5U, "user1"), {}});

        size_t workers = 15U;
        std::vector<size_t> counts;
        const auto processor = [&](const IScheduler::TWaitInfo& wait) {
            counts.emplace_back(wait.Request.GetCount());
            return true;
        };

        scheduler->Process(40U, workers, processor);

        scheduler->Suspend({MakeRequest(3U, "user2"), {}});
        scheduler->Suspend({MakeRequest(7U, "user2"), {}});
        scheduler->Suspend({MakeRequest(5U, "user2"), {}});

        workers += 10U;

        const auto skipHour = TInstant::Now() + TDuration::Hours(1U);

        scheduler->Process(40U, workers, processor, skipHour);
        workers += 10U;

        scheduler->Process(40U, workers, processor, skipHour);

        const std::vector<size_t> expected = {3U, 7U, 5U, 3U, 7U, 5U};
        UNIT_ASSERT_VALUES_EQUAL(counts, expected);
    }

    Y_UNIT_TEST(HalfWorkersForSmall) {
        const auto scheduler = IScheduler::Make();
        UNIT_ASSERT(scheduler);

        scheduler->Suspend({MakeRequest(3U, "user1"), {}});
        scheduler->Suspend({MakeRequest(7U, "user1"), {}});
        scheduler->Suspend({MakeRequest(5U, "user1"), {}});
        scheduler->Suspend({MakeRequest(1U, "user1"), {}});
        scheduler->Suspend({MakeRequest(1U, "user1"), {}});
        scheduler->Suspend({MakeRequest(1U, "user1"), {}});
        scheduler->Suspend({MakeRequest(1U, "user1"), {}});

        size_t workers = 6U;
        std::vector<size_t> counts;
        const auto processor = [&](const IScheduler::TWaitInfo& wait) {
            counts.emplace_back(wait.Request.GetCount());
            return true;
        };

        scheduler->Process(30U, workers, processor);

        workers += 15U;

        scheduler->Process(30U, workers, processor);

        const std::vector<size_t> expected = {1U, 1U, 1U, 3U, 1U, 7U, 5U};
        UNIT_ASSERT_VALUES_EQUAL(counts, expected);
    }

    Y_UNIT_TEST(Use75PercentForLargeInNonOverload) {
        const auto scheduler = IScheduler::Make();
        UNIT_ASSERT(scheduler);

        scheduler->Suspend({MakeRequest(3U, "user1"), {}});
        scheduler->Suspend({MakeRequest(3U, "user2"), {}});
        scheduler->Suspend({MakeRequest(3U, "user3"), {}});
        scheduler->Suspend({MakeRequest(3U, "user4"), {}});
        scheduler->Suspend({MakeRequest(3U, "user5"), {}});
        scheduler->Suspend({MakeRequest(3U, "user6"), {}});

        UNIT_ASSERT_VALUES_EQUAL(scheduler->UpdateMetrics(), 6U);

        size_t workers = 4U;
        std::vector<size_t> counts;
        const auto processor = [&](const IScheduler::TWaitInfo& wait) {
            counts.emplace_back(wait.Request.GetCount());
            return true;
        };

        scheduler->Process(16U, workers, processor);

        UNIT_ASSERT_VALUES_EQUAL(scheduler->UpdateMetrics(), 5U);

        scheduler->Process(16U, workers = 4U, processor);

        UNIT_ASSERT_VALUES_EQUAL(scheduler->UpdateMetrics(), 4U);

        scheduler->Process(16U, workers = 4U, processor);

        UNIT_ASSERT_VALUES_EQUAL(scheduler->UpdateMetrics(), 3U);

        scheduler->Process(16U, workers = 4U, processor);

        UNIT_ASSERT_VALUES_EQUAL(scheduler->UpdateMetrics(), 2U);

        scheduler->Process(16U, workers = 4U, processor);

        UNIT_ASSERT_VALUES_EQUAL(scheduler->UpdateMetrics(), 1U);

        scheduler->Process(16U, workers = 4U, processor);

        UNIT_ASSERT_VALUES_EQUAL(scheduler->UpdateMetrics(), 0U);
    }

    Y_UNIT_TEST(ProcessAllFreesPerUserOperationSlot) {
        // Regression test: ProcessAll must decrement AwaitOperations the way Process() does,
        // otherwise per-user limits leak and new requests get OVERLOADED.
        NYql::NProto::TDqConfig::TScheduler cfg;
        cfg.SetMaxOperationsPerUser(5);
        cfg.SetMaxOperations(1000);
        const auto scheduler = IScheduler::Make(cfg);
        UNIT_ASSERT(scheduler);
        const TString user = "user1";
        UNIT_ASSERT(scheduler->Suspend({MakeRequest(3U, user), {}}).Status == ESuspendStatus::Accepted);
        UNIT_ASSERT_VALUES_EQUAL(scheduler->UpdateMetrics(), 1U);
        scheduler->ProcessAll([](const IScheduler::TWaitInfo&) { return true; });
        UNIT_ASSERT_VALUES_EQUAL(scheduler->UpdateMetrics(), 0U);
        for (int i = 0; i < 5; ++i) {
            UNIT_ASSERT_C(
                scheduler->Suspend({MakeRequest(3U, user), {}}).Status == ESuspendStatus::Accepted,
                TStringBuilder() << "Failed on iteration " << i);
        }
        UNIT_ASSERT(scheduler->Suspend({MakeRequest(3U, user), {}}).Status == ESuspendStatus::PerUserLimit);
    }

    Y_UNIT_TEST(SuspendReportsLimitAndCounts) {
        NYql::NProto::TDqConfig::TScheduler cfg;
        cfg.SetMaxOperations(2);
        cfg.SetMaxOperationsPerUser(2);

        NYql::TSensorsGroupPtr sensors = MakeIntrusive<NYql::TSensorsGroup>();
        const auto scheduler = IScheduler::Make(cfg, NYql::CreateMetricsRegistry(sensors));

        UNIT_ASSERT(scheduler->Suspend({MakeRequest(3U, "user1"), {}}).Status == ESuspendStatus::Accepted);
        UNIT_ASSERT(scheduler->Suspend({MakeRequest(3U, "user1"), {}}).Status == ESuspendStatus::Accepted);

        const auto perUserLimit = scheduler->Suspend({MakeRequest(3U, "user1"), {}});
        UNIT_ASSERT(perUserLimit.Status == ESuspendStatus::PerUserLimit);
        UNIT_ASSERT_VALUES_EQUAL(perUserLimit.WaitingOperations, 2);
        UNIT_ASSERT_VALUES_EQUAL(perUserLimit.Limit, 2);

        const auto globalLimit = scheduler->Suspend({MakeRequest(3U, "user2"), {}});
        UNIT_ASSERT(globalLimit.Status == ESuspendStatus::GlobalLimit);
        UNIT_ASSERT_VALUES_EQUAL(globalLimit.WaitingOperations, 2);
        UNIT_ASSERT_VALUES_EQUAL(globalLimit.Limit, 2);

        UNIT_ASSERT(scheduler->Suspend({MakeRequest(1U, "user1"), {}}).Status == ESuspendStatus::Accepted);
        const auto perUserLimitAfterSmall = scheduler->Suspend({MakeRequest(3U, "user1"), {}});
        UNIT_ASSERT(perUserLimitAfterSmall.Status == ESuspendStatus::PerUserLimit);
        UNIT_ASSERT_VALUES_EQUAL(perUserLimitAfterSmall.WaitingOperations, 3);

        const auto counters = sensors->FindSubgroup("component", "scheduler");
        UNIT_ASSERT(counters);
        UNIT_ASSERT_VALUES_EQUAL(counters->FindCounter("PerUserQueueLimitRejections")->Val(), 2);
        UNIT_ASSERT_VALUES_EQUAL(counters->FindCounter("GlobalQueueLimitRejections")->Val(), 1);
    }

    Y_UNIT_TEST(IgnoreMaxOperationsKeepsPerUserLimitAndQueueOrder) {
        NYql::NProto::TDqConfig::TScheduler cfg;
        cfg.SetMaxOperations(1);
        cfg.SetMaxOperationsPerUser(1);
        cfg.AddIgnoreMaxOperationsForUsers("ci");
        cfg.AddIgnoreMaxOperationsForUsers("monitor");
        const auto scheduler = IScheduler::Make(cfg);
        const auto suspend = [&](const TString& user) {
            return scheduler->Suspend({MakeRequest(2U, user), {}});
        };

        UNIT_ASSERT(suspend("user").Status == ESuspendStatus::Accepted);
        UNIT_ASSERT(suspend("ci-other").Status == ESuspendStatus::GlobalLimit);
        UNIT_ASSERT(suspend("ci").Status == ESuspendStatus::Accepted);
        UNIT_ASSERT(suspend("ci").Status == ESuspendStatus::PerUserLimit);
        UNIT_ASSERT(suspend("monitor").Status == ESuspendStatus::Accepted);

        const auto rejected = suspend("ci-other");
        UNIT_ASSERT(rejected.Status == ESuspendStatus::GlobalLimit);
        UNIT_ASSERT_VALUES_EQUAL(rejected.WaitingOperations, 3U);

        std::vector<TString> order;
        scheduler->Process(/*totalWorkersCount*/ 8U, /*freeWorkersCount*/ 8U, [&] (const IScheduler::TWaitInfo& info) {
            order.push_back(info.Request.GetUser());
            return true;
        });
        const std::vector<TString> expected = {"user", "ci", "monitor"};
        UNIT_ASSERT_VALUES_EQUAL(order, expected);
    }

    Y_UNIT_TEST(ZeroPerUserOperationLimitRejectsNewUser) {
        NYql::NProto::TDqConfig::TScheduler cfg;
        cfg.SetMaxOperationsPerUser(0);

        NYql::TSensorsGroupPtr sensors = MakeIntrusive<NYql::TSensorsGroup>();
        const auto scheduler = IScheduler::Make(cfg, NYql::CreateMetricsRegistry(sensors));
        const auto rejectionCounter = sensors->GetSubgroup("component", "scheduler")
            ->GetCounter("PerUserQueueLimitRejections");

        UNIT_ASSERT(scheduler->Suspend({MakeRequest(3U, "user"), {}}).Status == ESuspendStatus::PerUserLimit);
        UNIT_ASSERT_VALUES_EQUAL(scheduler->UpdateMetrics(), 0U);
        UNIT_ASSERT(rejectionCounter->ForDerivative());
        UNIT_ASSERT_VALUES_EQUAL(rejectionCounter->Val(), 1);
        UNIT_ASSERT_VALUES_EQUAL(
            sensors->GetSubgroup("component", "scheduler")->GetCounter("KnownUsers")->Val(),
            0);
    }

    Y_UNIT_TEST(TimeoutScanIsBoundedAndMakesProgress) {
        const auto scheduler = IScheduler::Make();
        THashSet<NActors::TActorId> regularSenders;
        THashSet<NActors::TActorId> timeoutSenders;
        for (size_t index = 0; index < 3; ++index) {
            const auto sender = MakeSender();
            regularSenders.insert(sender);
            UNIT_ASSERT(scheduler->Suspend({MakeRequest(1U, "regular"), sender}).Status == ESuspendStatus::Accepted);
        }
        for (size_t index = 0; index < 5; ++index) {
            auto request = MakeRequest(1U, "timeout");
            request.SetAllocationTimeoutMs(100);
            const auto sender = MakeSender();
            timeoutSenders.insert(sender);
            UNIT_ASSERT(scheduler->Suspend({request, sender}).Status == ESuspendStatus::Accepted);
        }

        THashSet<NActors::TActorId> visited;
        THashSet<NActors::TActorId> removed;
        const auto processBatch = [&] (bool remove) {
            size_t visits = 0;
            scheduler->ProcessAllocationTimeoutRequests(2, [&] (const IScheduler::TWaitInfo& info) {
                UNIT_ASSERT(++visits <= 2);
                UNIT_ASSERT(info.Request.GetAllocationTimeoutMs());
                UNIT_ASSERT(timeoutSenders.contains(info.Sender));
                visited.insert(info.Sender);
                if (remove) {
                    UNIT_ASSERT(removed.insert(info.Sender).second);
                }
                return remove;
            });
        };
        for (size_t pass = 0; pass < timeoutSenders.size(); ++pass) {
            processBatch(false);
        }
        UNIT_ASSERT(visited == timeoutSenders);
        UNIT_ASSERT_VALUES_EQUAL(scheduler->UpdateMetrics(), regularSenders.size() + timeoutSenders.size());

        for (size_t pass = 0; pass < timeoutSenders.size(); ++pass) {
            processBatch(true);
        }
        UNIT_ASSERT(removed == timeoutSenders);
        UNIT_ASSERT_VALUES_EQUAL(scheduler->UpdateMetrics(), regularSenders.size());
        THashSet<NActors::TActorId> remaining;
        scheduler->ForEach([&] (const IScheduler::TWaitInfo& info) {
            remaining.insert(info.Sender);
        });
        UNIT_ASSERT(remaining == regularSenders);

        scheduler->ProcessAll([] (const IScheduler::TWaitInfo&) {
            return true;
        });
        UNIT_ASSERT_VALUES_EQUAL(scheduler->UpdateMetrics(), 0U);
    }

    Y_UNIT_TEST(TimeoutRemovesOnlyTheTimedRequestOfSender) {
        const auto scheduler = IScheduler::Make();
        const auto sender = MakeSender();
        auto regular = MakeRequest(1U, "user");
        regular.SetTraceId("regular");
        auto timed = regular;
        timed.SetTraceId("timed");
        timed.SetAllocationTimeoutMs(100);
        UNIT_ASSERT(scheduler->Suspend({regular, sender}).Status == ESuspendStatus::Accepted);
        UNIT_ASSERT(scheduler->Suspend({timed, sender}).Status == ESuspendStatus::Accepted);

        scheduler->ProcessAllocationTimeoutRequests(1, [] (const IScheduler::TWaitInfo& info) {
            UNIT_ASSERT_VALUES_EQUAL(info.Request.GetTraceId(), "timed");
            return true;
        });
        UNIT_ASSERT(!scheduler->HasAllocationTimeoutRequests());
        UNIT_ASSERT_VALUES_EQUAL(scheduler->UpdateMetrics(), 1U);
        scheduler->Process(1, 1, [] (const IScheduler::TWaitInfo& info) {
            UNIT_ASSERT_VALUES_EQUAL(info.Request.GetTraceId(), "regular");
            return true;
        });
        UNIT_ASSERT_VALUES_EQUAL(scheduler->UpdateMetrics(), 0U);
    }

    Y_UNIT_TEST(TimeoutTrackingEndsWhenRequestLeavesQueue) {
        const auto scheduler = IScheduler::Make();
        auto request = MakeRequest(1U, "user");
        request.SetAllocationTimeoutMs(100);
        for (const auto* trace : {"allocate", "cancel", "cleanup"}) {
            request.SetTraceId(trace);
            UNIT_ASSERT(scheduler->Suspend({request, {}}).Status == ESuspendStatus::Accepted);
        }

        scheduler->Process(3, 3, [] (const IScheduler::TWaitInfo& info) {
            return info.Request.GetTraceId() == "allocate";
        });
        scheduler->ProcessAll([] (const IScheduler::TWaitInfo& info) {
            return info.Request.GetTraceId() == "cancel";
        });

        size_t visits = 0;
        scheduler->ProcessAllocationTimeoutRequests(3, [&] (const IScheduler::TWaitInfo& info) {
            UNIT_ASSERT_VALUES_EQUAL(info.Request.GetTraceId(), "cleanup");
            ++visits;
            return false;
        });
        UNIT_ASSERT_VALUES_EQUAL(visits, 1U);
        UNIT_ASSERT_VALUES_EQUAL(scheduler->Cleanup().size(), 1U);
        UNIT_ASSERT(!scheduler->HasAllocationTimeoutRequests());
    }

    // A large request rejected because LargeWaitList is full must not leave user state behind.
    Y_UNIT_TEST(RejectedLargeRequestDoesNotCreateUserState) {
        // Also pins aggregate metrics across allocation, history expiry and Cleanup().
        NYql::NProto::TDqConfig::TScheduler cfg;
        cfg.SetMaxOperations(1);
        cfg.SetHistoryKeepingTime(1);

        NYql::TSensorsGroupPtr sensorsPtr = MakeIntrusive<NYql::TSensorsGroup>();
        const auto scheduler = IScheduler::Make(cfg, NYql::CreateMetricsRegistry(sensorsPtr));
        UNIT_ASSERT(scheduler);
        const auto rejectionCounter = sensorsPtr->GetSubgroup("component", "scheduler")
            ->GetCounter("GlobalQueueLimitRejections");

        UNIT_ASSERT(scheduler->Suspend({MakeRequest(3U, "user1"), {}}).Status == ESuspendStatus::Accepted);
        UNIT_ASSERT(scheduler->Suspend({MakeRequest(3U, "user2"), {}}).Status == ESuspendStatus::GlobalLimit);
        UNIT_ASSERT(rejectionCounter->ForDerivative());
        UNIT_ASSERT_VALUES_EQUAL(rejectionCounter->Val(), 1);

        scheduler->UpdateMetrics();

        const auto schedulerCounters = sensorsPtr->FindSubgroup("component", "scheduler");
        UNIT_ASSERT(schedulerCounters);
        UNIT_ASSERT(!schedulerCounters->FindSubgroup("user", "user1"));
        UNIT_ASSERT(!schedulerCounters->FindSubgroup("user", "user2"));

        UNIT_ASSERT_VALUES_EQUAL(schedulerCounters->FindCounter("KnownUsers")->Val(), 1);
        UNIT_ASSERT_VALUES_EQUAL(schedulerCounters->FindCounter("AllocatedTotal")->Val(), 0);

        const auto now = TInstant::Now();
        const auto process = [] (const IScheduler::TWaitInfo&) { return true; };
        scheduler->Process(3U, 3U, process, now);
        scheduler->UpdateMetrics();
        UNIT_ASSERT_VALUES_EQUAL(schedulerCounters->FindCounter("AllocatedTotal")->Val(), 3);

        scheduler->ReleaseRunningTasks("user1", 3U);
        // The queue is already drained; this call only runs the history expiry sweep.
        scheduler->Process(3U, 0U, process, now + TDuration::Minutes(1));
        scheduler->UpdateMetrics();
        UNIT_ASSERT_VALUES_EQUAL(schedulerCounters->FindCounter("KnownUsers")->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(schedulerCounters->FindCounter("AllocatedTotal")->Val(), 0);

        UNIT_ASSERT(scheduler->Suspend({MakeRequest(3U, "user1"), {}}).Status == ESuspendStatus::Accepted);
        scheduler->Process(3U, 3U, process, now + TDuration::Minutes(1));
        scheduler->UpdateMetrics();
        UNIT_ASSERT_VALUES_EQUAL(schedulerCounters->FindCounter("AllocatedTotal")->Val(), 3);

        scheduler->Cleanup();
        scheduler->UpdateMetrics();
        UNIT_ASSERT_VALUES_EQUAL(schedulerCounters->FindCounter("KnownUsers")->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(schedulerCounters->FindCounter("AllocatedTotal")->Val(), 0);
    }

    Y_UNIT_TEST(PerUserMetrics) {
        NYql::NProto::TDqConfig::TScheduler cfg;
        cfg.SetHistoryKeepingTime(1);
        cfg.SetMaxOperations(1);
        cfg.SetEnablePerUserMetrics(true);

        NYql::TSensorsGroupPtr sensorsPtr = MakeIntrusive<NYql::TSensorsGroup>();
        const auto scheduler = IScheduler::Make(cfg, NYql::CreateMetricsRegistry(sensorsPtr));
        const auto schedulerCounters = sensorsPtr->FindSubgroup("component", "scheduler");
        UNIT_ASSERT(scheduler);
        UNIT_ASSERT(schedulerCounters);

        UNIT_ASSERT(scheduler->Suspend({MakeRequest(3U, "user1"), {}}).Status == ESuspendStatus::Accepted);
        const auto user1Counters = schedulerCounters->FindSubgroup("user", "user1");
        UNIT_ASSERT(user1Counters);
        UNIT_ASSERT_VALUES_EQUAL(user1Counters->FindCounter("Await")->Val(), 3);
        UNIT_ASSERT_VALUES_EQUAL(user1Counters->FindCounter("AwaitOperations")->Val(), 1);
        UNIT_ASSERT_VALUES_EQUAL(user1Counters->FindCounter("Allocated")->Val(), 0);

        UNIT_ASSERT(scheduler->Suspend({MakeRequest(3U, "user2"), {}}).Status == ESuspendStatus::GlobalLimit);
        const auto user2Counters = schedulerCounters->FindSubgroup("user", "user2");
        UNIT_ASSERT(!user2Counters);

        const auto now = TInstant::Now();
        const auto process = [] (const IScheduler::TWaitInfo&) { return true; };
        scheduler->Process(3U, 3U, process, now);
        UNIT_ASSERT_VALUES_EQUAL(user1Counters->FindCounter("Await")->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(user1Counters->FindCounter("AwaitOperations")->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(user1Counters->FindCounter("Allocated")->Val(), 3);

        UNIT_ASSERT(scheduler->Suspend({MakeRequest(4U, "user1"), {}}).Status == ESuspendStatus::Accepted);
        scheduler->ProcessAll(process);
        UNIT_ASSERT_VALUES_EQUAL(user1Counters->FindCounter("Await")->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(user1Counters->FindCounter("AwaitOperations")->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(user1Counters->FindCounter("Allocated")->Val(), 3);

        scheduler->ReleaseRunningTasks("user1", 3U);
        scheduler->Process(3U, 0U, process, now + TDuration::Minutes(1));
        UNIT_ASSERT_VALUES_EQUAL(user1Counters->FindCounter("Allocated")->Val(), 0);
        scheduler->UpdateMetrics();
        UNIT_ASSERT(!schedulerCounters->FindSubgroup("user", "user1"));
        UNIT_ASSERT_VALUES_EQUAL(schedulerCounters->FindCounter("AllocatedTotal")->Val(), 0);

        UNIT_ASSERT(scheduler->Suspend({MakeRequest(3U, "user1"), {}}).Status == ESuspendStatus::Accepted);
        const auto recreatedUser1Counters = schedulerCounters->FindSubgroup("user", "user1");
        UNIT_ASSERT(recreatedUser1Counters);
        scheduler->Process(3U, 3U, process, now + TDuration::Minutes(1));
        scheduler->UpdateMetrics();
        UNIT_ASSERT_VALUES_EQUAL(recreatedUser1Counters->FindCounter("Allocated")->Val(), 3);
        UNIT_ASSERT_VALUES_EQUAL(schedulerCounters->FindCounter("AllocatedTotal")->Val(), 3);

        scheduler->Cleanup();
        UNIT_ASSERT_VALUES_EQUAL(recreatedUser1Counters->FindCounter("Await")->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(recreatedUser1Counters->FindCounter("AwaitOperations")->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(recreatedUser1Counters->FindCounter("Allocated")->Val(), 0);
        UNIT_ASSERT(!schedulerCounters->FindSubgroup("user", "user1"));
    }

    Y_UNIT_TEST(UseOnlyHalfForLargeInOverload) {
        const auto scheduler = IScheduler::Make();
        UNIT_ASSERT(scheduler);

        scheduler->Suspend({MakeRequest(3U, "user1"), {}});
        scheduler->Suspend({MakeRequest(3U, "user2"), {}});
        scheduler->Suspend({MakeRequest(3U, "user3"), {}});
        scheduler->Suspend({MakeRequest(3U, "user4"), {}});
        scheduler->Suspend({MakeRequest(3U, "user5"), {}});
        scheduler->Suspend({MakeRequest(3U, "user6"), {}});

        UNIT_ASSERT_VALUES_EQUAL(scheduler->UpdateMetrics(), 6U);

        size_t workers = 4U;
        std::vector<size_t> counts;
        const auto processor = [&](const IScheduler::TWaitInfo& wait) {
            counts.emplace_back(wait.Request.GetCount());
            return true;
        };

        scheduler->Process(20U, workers, processor);

        UNIT_ASSERT_VALUES_EQUAL(scheduler->UpdateMetrics(), 6U);

        scheduler->Process(20U, workers = 5U, processor);

        UNIT_ASSERT_VALUES_EQUAL(scheduler->UpdateMetrics(), 5U);

        scheduler->Process(20U, workers = 4U, processor);

        UNIT_ASSERT_VALUES_EQUAL(scheduler->UpdateMetrics(), 5U);

        scheduler->Process(20U, workers = 5U, processor);

        UNIT_ASSERT_VALUES_EQUAL(scheduler->UpdateMetrics(), 4U);
    }

    Y_UNIT_TEST(RunningLimiterDisabledByDefault) {
        const auto scheduler = IScheduler::Make();

        UNIT_ASSERT(scheduler->Suspend({MakeRequest(12U, "user"), {}}).Status == ESuspendStatus::Accepted);

        ui32 allocatedCount = 0;
        scheduler->Process(20U, 20U, [&] (const IScheduler::TWaitInfo& info) {
            allocatedCount += info.Request.GetCount();
            return true;
        });
        UNIT_ASSERT_VALUES_EQUAL(allocatedCount, 12U);
    }

    Y_UNIT_TEST(RunningLimiterDisabledByZeroPercent) {
        NYql::NProto::TDqConfig::TScheduler config;
        config.SetLimitRunningTasksPerUserPercent(0);
        NYql::TSensorsGroupPtr sensors = MakeIntrusive<NYql::TSensorsGroup>();
        const auto scheduler = IScheduler::Make(
            config,
            NYql::CreateMetricsRegistry(sensors),
            /*targetCapacity*/ 42U);
        const auto runningLimitedQueueSize = sensors->GetSubgroup("component", "scheduler")
            ->GetCounter("RunningLimitedQueueSize");

        UNIT_ASSERT(scheduler->Suspend({MakeRequest(43U, "user"), {}}).Status == ESuspendStatus::Accepted);

        ui32 allocatedCount = 0;
        scheduler->Process(100U, 100U, [&] (const IScheduler::TWaitInfo& info) {
            allocatedCount += info.Request.GetCount();
            return true;
        });
        UNIT_ASSERT_VALUES_EQUAL(allocatedCount, 43U);

        *runningLimitedQueueSize = 1;
        scheduler->UpdateMetrics(/*updateRunningLimitedQueueSize*/ false);
        UNIT_ASSERT_VALUES_EQUAL(runningLimitedQueueSize->Val(), 0);
    }

    Y_UNIT_TEST(RunningLimiterRoundsUp) {
        const auto scheduler = MakeRunningLimiterScheduler(21U);
        UNIT_ASSERT(scheduler->Suspend({MakeRequest(11U, "user"), {}}).Status == ESuspendStatus::Accepted);

        ui32 allocatedCount = 0;
        scheduler->Process(21U, 21U, [&] (const IScheduler::TWaitInfo& info) {
            allocatedCount += info.Request.GetCount();
            return true;
        });

        UNIT_ASSERT_VALUES_EQUAL(allocatedCount, 11U);
        UNIT_ASSERT(scheduler->Suspend({MakeRequest(1U, "user"), {}}).Status == ESuspendStatus::Accepted);
        scheduler->Process(21U, 21U, [] (const IScheduler::TWaitInfo&) {
            return true;
        });
        UNIT_ASSERT_VALUES_EQUAL(scheduler->UpdateMetrics(), 1U);
    }

    Y_UNIT_TEST(RunningLimiterRoundsArbitraryPercentUp) {
        auto config = MakeRunningLimiterConfig();
        config.SetLimitRunningTasksPerUserPercent(20);
        const auto scheduler = IScheduler::Make(
            config,
            /*metricsRegistry*/ {},
            /*targetCapacity*/ 7U);

        UNIT_ASSERT(scheduler->Suspend({MakeRequest(2U, "user"), {}}).Status == ESuspendStatus::Accepted);
        scheduler->Process(7U, 7U, [] (const IScheduler::TWaitInfo&) {
            return true;
        });

        UNIT_ASSERT(scheduler->Suspend({MakeRequest(1U, "user"), {}}).Status == ESuspendStatus::Accepted);
        scheduler->Process(7U, 7U, [] (const IScheduler::TWaitInfo&) {
            return true;
        });
        UNIT_ASSERT_VALUES_EQUAL(scheduler->UpdateMetrics(), 1U);
    }

    Y_UNIT_TEST(RunningLimiterAllowsExactLimitAndQueuesAboveIt) {
        const auto scheduler = MakeRunningLimiterScheduler(20U);
        const auto allocate = [] (const IScheduler::TWaitInfo&) {
            return true;
        };

        UNIT_ASSERT(scheduler->Suspend({MakeRequest(6U, "user"), {}}).Status == ESuspendStatus::Accepted);
        scheduler->Process(20U, 20U, allocate);

        UNIT_ASSERT(scheduler->Suspend({MakeRequest(4U, "user"), {}}).Status == ESuspendStatus::Accepted);
        scheduler->Process(20U, 20U, allocate);

        UNIT_ASSERT(scheduler->Suspend({MakeRequest(1U, "user"), {}}).Status == ESuspendStatus::Accepted);
        scheduler->Process(20U, 20U, allocate);
        UNIT_ASSERT_VALUES_EQUAL(scheduler->UpdateMetrics(), 1U);
    }

    Y_UNIT_TEST(RunningLimiterQueuesUserAtLimitAndAllowsAnotherUser) {
        NYql::TSensorsGroupPtr sensors = MakeIntrusive<NYql::TSensorsGroup>();
        const auto scheduler = MakeRunningLimiterScheduler(
            20U,
            NYql::CreateMetricsRegistry(sensors));
        const auto runningLimitedQueueSize = sensors->GetSubgroup("component", "scheduler")
            ->GetCounter("RunningLimitedQueueSize");
        const auto allocate = [] (const IScheduler::TWaitInfo&) {
            return true;
        };

        UNIT_ASSERT(scheduler->Suspend({MakeRequest(10U, "user1"), {}}).Status == ESuspendStatus::Accepted);
        scheduler->Process(20U, 20U, allocate);

        UNIT_ASSERT(scheduler->Suspend({MakeRequest(3U, "user1"), {}}).Status == ESuspendStatus::Accepted);
        UNIT_ASSERT(scheduler->Suspend({MakeRequest(3U, "user2"), {}}).Status == ESuspendStatus::Accepted);

        TVector<TString> allocatedUsers;
        scheduler->Process(20U, 6U, [&] (const IScheduler::TWaitInfo& info) {
            allocatedUsers.push_back(info.Request.GetUser());
            return allocate(info);
        });
        UNIT_ASSERT_VALUES_EQUAL(allocatedUsers, TVector<TString>({"user2"}));

        UNIT_ASSERT_VALUES_EQUAL(
            scheduler->UpdateMetrics(/*updateRunningLimitedQueueSize*/ false),
            1U);
        UNIT_ASSERT_VALUES_EQUAL(runningLimitedQueueSize->Val(), 0);
        scheduler->UpdateMetrics();
        UNIT_ASSERT_VALUES_EQUAL(runningLimitedQueueSize->Val(), 1);

        scheduler->ReleaseRunningTasks("user1", 10U);
        scheduler->Process(20U, 20U, allocate);
        scheduler->UpdateMetrics(/*updateRunningLimitedQueueSize*/ false);
        UNIT_ASSERT_VALUES_EQUAL(runningLimitedQueueSize->Val(), 1);
        scheduler->UpdateMetrics();
        UNIT_ASSERT_VALUES_EQUAL(runningLimitedQueueSize->Val(), 0);
    }

    Y_UNIT_TEST(RunningLimiterReleasesUserQuota) {
        const auto scheduler = MakeRunningLimiterScheduler(20U);

        UNIT_ASSERT(scheduler->Suspend({MakeRequest(10U, "user"), {}}).Status == ESuspendStatus::Accepted);
        scheduler->Process(20U, 20U, [] (const IScheduler::TWaitInfo&) {
            return true;
        });
        UNIT_ASSERT(scheduler->Suspend({MakeRequest(4U, "user"), {}}).Status == ESuspendStatus::Accepted);
        scheduler->Process(20U, 20U, [] (const IScheduler::TWaitInfo&) {
            return true;
        });
        UNIT_ASSERT_VALUES_EQUAL(scheduler->UpdateMetrics(), 1U);

        scheduler->ReleaseRunningTasks("user", 4U);
        scheduler->Process(20U, 20U, [] (const IScheduler::TWaitInfo&) {
            return true;
        });
        UNIT_ASSERT_VALUES_EQUAL(scheduler->UpdateMetrics(), 0U);
    }

    Y_UNIT_TEST(RunningLimiterPreservesRunningAfterHistoryExpires) {
        auto config = MakeRunningLimiterConfig();
        config.SetHistoryKeepingTime(1);
        config.SetEnablePerUserMetrics(true);

        NYql::TSensorsGroupPtr sensors = MakeIntrusive<NYql::TSensorsGroup>();
        const auto scheduler = IScheduler::Make(config, NYql::CreateMetricsRegistry(sensors), /*targetCapacity*/ 20U);
        const auto schedulerCounters = sensors->FindSubgroup("component", "scheduler");
        UNIT_ASSERT(schedulerCounters);

        const auto now = TInstant::Now();
        const auto afterHistoryExpires = now + TDuration::Minutes(1);
        const auto allocate = [] (const IScheduler::TWaitInfo&) { return true; };

        UNIT_ASSERT(scheduler->Suspend({MakeRequest(10U, "user"), {}}).Status == ESuspendStatus::Accepted);
        scheduler->Process(20U, 20U, allocate, now);
        UNIT_ASSERT_VALUES_EQUAL(scheduler->UpdateMetrics(), 0U);
        UNIT_ASSERT_VALUES_EQUAL(schedulerCounters->FindCounter("AllocatedTotal")->Val(), 10);
        UNIT_ASSERT_VALUES_EQUAL(schedulerCounters->FindCounter("RunningTotal")->Val(), 10);

        scheduler->Process(20U, 10U, allocate, afterHistoryExpires);
        UNIT_ASSERT_VALUES_EQUAL(scheduler->UpdateMetrics(), 0U);
        UNIT_ASSERT_VALUES_EQUAL(schedulerCounters->FindCounter("AllocatedTotal")->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(schedulerCounters->FindCounter("RunningTotal")->Val(), 10);
        UNIT_ASSERT_VALUES_EQUAL(schedulerCounters->FindCounter("KnownUsers")->Val(), 1);
        const auto userCounters = schedulerCounters->FindSubgroup("user", "user");
        UNIT_ASSERT(userCounters);
        UNIT_ASSERT_VALUES_EQUAL(userCounters->FindCounter("Allocated")->Val(), 0);

        UNIT_ASSERT(scheduler->Suspend({MakeRequest(1U, "user"), {}}).Status == ESuspendStatus::Accepted);
        scheduler->Process(20U, 10U, allocate, afterHistoryExpires);
        UNIT_ASSERT_VALUES_EQUAL(scheduler->UpdateMetrics(), 1U);
        UNIT_ASSERT_VALUES_EQUAL(schedulerCounters->FindCounter("RunningTotal")->Val(), 10);

        scheduler->ReleaseRunningTasks("user", 10U);
        scheduler->Process(20U, 20U, allocate, afterHistoryExpires);
        UNIT_ASSERT_VALUES_EQUAL(scheduler->UpdateMetrics(), 0U);
        UNIT_ASSERT_VALUES_EQUAL(schedulerCounters->FindCounter("RunningTotal")->Val(), 1);
        UNIT_ASSERT_VALUES_EQUAL(userCounters->FindCounter("Allocated")->Val(), 1);

        scheduler->ReleaseRunningTasks("user", 1U);
        scheduler->Process(20U, 20U, allocate, afterHistoryExpires + TDuration::Minutes(1));
        scheduler->UpdateMetrics();
        UNIT_ASSERT_VALUES_EQUAL(schedulerCounters->FindCounter("AllocatedTotal")->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(schedulerCounters->FindCounter("RunningTotal")->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(schedulerCounters->FindCounter("KnownUsers")->Val(), 0);
        UNIT_ASSERT(!schedulerCounters->FindSubgroup("user", "user"));
    }

    Y_UNIT_TEST(RunningLimiterIgnoresReleaseForUnknownUser) {
        NYql::TSensorsGroupPtr sensors = MakeIntrusive<NYql::TSensorsGroup>();
        const auto scheduler = MakeRunningLimiterScheduler(
            20U,
            NYql::CreateMetricsRegistry(sensors));
        const auto runningTotal = sensors->GetSubgroup("component", "scheduler")
            ->GetCounter("RunningTotal");

        UNIT_ASSERT(scheduler->Suspend({MakeRequest(4U, "user"), {}}).Status == ESuspendStatus::Accepted);
        scheduler->Process(20U, 20U, [] (const IScheduler::TWaitInfo&) {
            return true;
        });

        scheduler->ReleaseRunningTasks("unknown", 2U);
        scheduler->UpdateMetrics();

        UNIT_ASSERT_VALUES_EQUAL(runningTotal->Val(), 4);
        UNIT_ASSERT(scheduler->Suspend({MakeRequest(10U, "other-user"), {}}).Status == ESuspendStatus::Accepted);
    }

    Y_UNIT_TEST(RunningLimiterSaturatesUnaccountedRelease) {
        NYql::TSensorsGroupPtr sensors = MakeIntrusive<NYql::TSensorsGroup>();
        const auto scheduler = MakeRunningLimiterScheduler(
            20U,
            NYql::CreateMetricsRegistry(sensors));
        const auto runningTotal = sensors->GetSubgroup("component", "scheduler")
            ->GetCounter("RunningTotal");

        UNIT_ASSERT(scheduler->Suspend({MakeRequest(10U, "user"), {}}).Status == ESuspendStatus::Accepted);
        scheduler->Process(20U, 20U, [] (const IScheduler::TWaitInfo&) {
            return true;
        });

        scheduler->ReleaseRunningTasks("user", 11U);
        scheduler->UpdateMetrics();

        UNIT_ASSERT_VALUES_EQUAL(runningTotal->Val(), 0);
        UNIT_ASSERT(scheduler->Suspend({MakeRequest(10U, "user"), {}}).Status == ESuspendStatus::Accepted);

        ui32 allocatedCount = 0;
        scheduler->Process(20U, 20U, [&] (const IScheduler::TWaitInfo& info) {
            allocatedCount += info.Request.GetCount();
            return true;
        });
        UNIT_ASSERT_VALUES_EQUAL(allocatedCount, 10U);
        UNIT_ASSERT_VALUES_EQUAL(scheduler->UpdateMetrics(), 0U);
        UNIT_ASSERT_VALUES_EQUAL(runningTotal->Val(), 10);
    }

    Y_UNIT_TEST(RunningLimiterDoesNotReserveQueuedCapacity) {
        const auto scheduler = MakeRunningLimiterScheduler(20U);

        UNIT_ASSERT(scheduler->Suspend({MakeRequest(6U, "user1"), {}}).Status == ESuspendStatus::Accepted);
        UNIT_ASSERT(scheduler->Suspend({MakeRequest(6U, "user1"), {}}).Status == ESuspendStatus::Accepted);
        UNIT_ASSERT_VALUES_EQUAL(scheduler->UpdateMetrics(), 2U);

        ui32 allocatedCount = 0;
        scheduler->Process(20U, 20U, [&] (const IScheduler::TWaitInfo& info) {
            allocatedCount += info.Request.GetCount();
            return true;
        });
        UNIT_ASSERT_VALUES_EQUAL(allocatedCount, 6U);
        UNIT_ASSERT_VALUES_EQUAL(scheduler->UpdateMetrics(), 1U);
    }

    Y_UNIT_TEST(RunningLimiterUsesConfiguredTargetCapacity) {
        const auto scheduler = MakeRunningLimiterScheduler(20U);
        UNIT_ASSERT(scheduler->Suspend({MakeRequest(6U, "user"), {}}).Status == ESuspendStatus::Accepted);

        TVector<ui32> allocatedCounts;
        const auto allocate = [&] (const IScheduler::TWaitInfo& info) {
            allocatedCounts.push_back(info.Request.GetCount());
            return true;
        };

        scheduler->Process(5U, 5U, allocate);
        UNIT_ASSERT_VALUES_EQUAL(scheduler->UpdateMetrics(), 1U);
        UNIT_ASSERT(allocatedCounts.empty());

        scheduler->Process(8U, 8U, allocate);
        UNIT_ASSERT_VALUES_EQUAL(scheduler->UpdateMetrics(), 0U);
        UNIT_ASSERT_VALUES_EQUAL(allocatedCounts, TVector<ui32>({6U}));

        UNIT_ASSERT(scheduler->Suspend({MakeRequest(4U, "user"), {}}).Status == ESuspendStatus::Accepted);
        scheduler->Process(8U, 8U, allocate);
        UNIT_ASSERT_VALUES_EQUAL(allocatedCounts, TVector<ui32>({6U, 4U}));
        UNIT_ASSERT(scheduler->Suspend({MakeRequest(1U, "user"), {}}).Status == ESuspendStatus::Accepted);
        scheduler->Process(8U, 8U, allocate);
        UNIT_ASSERT_VALUES_EQUAL(scheduler->UpdateMetrics(), 1U);
    }

    Y_UNIT_TEST(RunningLimiterQueuesOversizedRequestWithoutBlockingOtherUser) {
        const auto scheduler = MakeRunningLimiterScheduler(20U);
        UNIT_ASSERT(scheduler->Suspend({MakeRequest(11U, "user"), {}}).Status == ESuspendStatus::Accepted);
        UNIT_ASSERT(scheduler->Suspend({MakeRequest(10U, "other-user"), {}}).Status == ESuspendStatus::Accepted);

        TVector<TString> allocatedUsers;
        scheduler->Process(20U, 20U, [&] (const IScheduler::TWaitInfo& info) {
            allocatedUsers.push_back(info.Request.GetUser());
            return true;
        });

        UNIT_ASSERT_VALUES_EQUAL(allocatedUsers, TVector<TString>({"other-user"}));
        UNIT_ASSERT_VALUES_EQUAL(scheduler->UpdateMetrics(), 1U);
    }

    Y_UNIT_TEST(RunningLimitedSmallDoesNotReserveCapacityFromLarge) {
        const auto scheduler = MakeRunningLimiterScheduler(20U);
        UNIT_ASSERT(scheduler->Suspend({MakeRequest(10U, "limited-user"), {}}).Status == ESuspendStatus::Accepted);
        scheduler->Process(20U, 20U, [] (const IScheduler::TWaitInfo&) {
            return true;
        });

        UNIT_ASSERT(scheduler->Suspend({MakeRequest(1U, "limited-user"), {}}).Status == ESuspendStatus::Accepted);
        UNIT_ASSERT(scheduler->Suspend({MakeRequest(8U, "other-user"), {}}).Status == ESuspendStatus::Accepted);

        ui32 limitedUserAllocated = 0;
        ui32 otherUserAllocated = 0;
        const auto allocate = [&] (const IScheduler::TWaitInfo& info) {
            auto& allocated = info.Request.GetUser() == "limited-user"
                ? limitedUserAllocated
                : otherUserAllocated;
            allocated += info.Request.GetCount();
            return true;
        };

        scheduler->Process(20U, 10U, allocate);
        UNIT_ASSERT_VALUES_EQUAL(limitedUserAllocated, 0U);
        UNIT_ASSERT_VALUES_EQUAL(otherUserAllocated, 8U);
        UNIT_ASSERT_VALUES_EQUAL(scheduler->UpdateMetrics(), 1U);

        scheduler->ReleaseRunningTasks("limited-user", 10U);
        scheduler->Process(20U, 12U, allocate);
        UNIT_ASSERT_VALUES_EQUAL(limitedUserAllocated, 1U);
        UNIT_ASSERT_VALUES_EQUAL(scheduler->UpdateMetrics(), 0U);
    }

    Y_UNIT_TEST(RunningLimitedLargeDoesNotReserveCapacityFromSmall) {
        const auto scheduler = MakeRunningLimiterScheduler(20U);
        UNIT_ASSERT(scheduler->Suspend({MakeRequest(10U, "limited-user"), {}}).Status == ESuspendStatus::Accepted);
        scheduler->Process(20U, 20U, [] (const IScheduler::TWaitInfo&) {
            return true;
        });

        UNIT_ASSERT(scheduler->Suspend({MakeRequest(2U, "limited-user"), {}}).Status == ESuspendStatus::Accepted);
        for (int index = 0; index < 3; ++index) {
            UNIT_ASSERT(scheduler->Suspend({MakeRequest(1U, "other-user"), {}}).Status == ESuspendStatus::Accepted);
        }

        ui32 limitedUserAllocated = 0;
        ui32 otherUserAllocated = 0;
        const auto allocate = [&] (const IScheduler::TWaitInfo& info) {
            auto& allocated = info.Request.GetUser() == "limited-user"
                ? limitedUserAllocated
                : otherUserAllocated;
            allocated += info.Request.GetCount();
            return true;
        };

        scheduler->Process(20U, 3U, allocate);
        UNIT_ASSERT_VALUES_EQUAL(limitedUserAllocated, 0U);
        UNIT_ASSERT_VALUES_EQUAL(otherUserAllocated, 3U);
        UNIT_ASSERT_VALUES_EQUAL(scheduler->UpdateMetrics(), 1U);

        scheduler->ReleaseRunningTasks("limited-user", 10U);
        scheduler->Process(20U, 10U, allocate);
        UNIT_ASSERT_VALUES_EQUAL(limitedUserAllocated, 2U);
        UNIT_ASSERT_VALUES_EQUAL(scheduler->UpdateMetrics(), 0U);
    }

    Y_UNIT_TEST(RunningMetricsAndCleanup) {
        NYql::TSensorsGroupPtr sensors = MakeIntrusive<NYql::TSensorsGroup>();
        const auto scheduler = MakeRunningLimiterScheduler(
            20U,
            NYql::CreateMetricsRegistry(sensors));
        const auto schedulerCounters = sensors->GetSubgroup("component", "scheduler");
        const auto runningTotal = schedulerCounters->GetCounter("RunningTotal");
        const auto runningLimitedQueueSize = schedulerCounters->GetCounter("RunningLimitedQueueSize");
        const auto integralQueueSizeForLarge = schedulerCounters->GetCounter("IntegralQueueSizeForLarge");
        UNIT_ASSERT(!schedulerCounters->FindSubgroup("user", "user"));

        UNIT_ASSERT(scheduler->Suspend({MakeRequest(10U, "user"), {}}).Status == ESuspendStatus::Accepted);
        scheduler->Process(20U, 20U, [] (const IScheduler::TWaitInfo&) {
            return true;
        });
        UNIT_ASSERT(scheduler->Suspend({MakeRequest(1U, "user"), {}}).Status == ESuspendStatus::Accepted);
        UNIT_ASSERT(scheduler->Suspend({MakeRequest(2U, "user"), {}}).Status == ESuspendStatus::Accepted);
        scheduler->Process(20U, 20U, [] (const IScheduler::TWaitInfo&) {
            return true;
        });
        scheduler->UpdateMetrics();
        UNIT_ASSERT_VALUES_EQUAL(runningTotal->Val(), 10);
        UNIT_ASSERT_VALUES_EQUAL(runningLimitedQueueSize->Val(), 2);
        UNIT_ASSERT_VALUES_EQUAL(integralQueueSizeForLarge->Val(), 2);

        scheduler->Cleanup();
        UNIT_ASSERT_VALUES_EQUAL(runningLimitedQueueSize->Val(), 0);
        scheduler->UpdateMetrics(/*updateRunningLimitedQueueSize*/ false);
        UNIT_ASSERT_VALUES_EQUAL(runningTotal->Val(), 0);
    }

    Y_UNIT_TEST(RunningLimiterNormalizesInvalidInputs) {
        auto config = MakeRunningLimiterConfig();
        config.SetLimitRunningTasksPerUserPercent(101);
        const auto clampedScheduler = IScheduler::Make(
            config,
            /*metricsRegistry*/ {},
            /*targetCapacity*/ 42U);
        UNIT_ASSERT(clampedScheduler->Suspend({MakeRequest(42U, "user"), {}}).Status == ESuspendStatus::Accepted);
        clampedScheduler->Process(42U, 42U, [] (const IScheduler::TWaitInfo&) {
            return true;
        });
        UNIT_ASSERT(clampedScheduler->Suspend({MakeRequest(1U, "user"), {}}).Status == ESuspendStatus::Accepted);
        clampedScheduler->Process(42U, 42U, [] (const IScheduler::TWaitInfo&) {
            return true;
        });
        UNIT_ASSERT_VALUES_EQUAL(clampedScheduler->UpdateMetrics(), 1U);

        config.SetLimitRunningTasksPerUserPercent(50);
        const auto disabledScheduler = IScheduler::Make(config);
        UNIT_ASSERT(disabledScheduler->Suspend({MakeRequest(1U, "user"), {}}).Status == ESuspendStatus::Accepted);
        ui32 allocatedCount = 0;
        disabledScheduler->Process(1U, 1U, [&] (const IScheduler::TWaitInfo& info) {
            allocatedCount += info.Request.GetCount();
            return true;
        });
        UNIT_ASSERT_VALUES_EQUAL(allocatedCount, 1U);

        config.SetLimitRunningTasksPerUserPercent(100);
        const auto fullCapacityScheduler = IScheduler::Make(
            config,
            /*metricsRegistry*/ {},
            /*targetCapacity*/ 42U);
        UNIT_ASSERT(fullCapacityScheduler->Suspend({MakeRequest(42U, "user"), {}}).Status == ESuspendStatus::Accepted);
        fullCapacityScheduler->Process(42U, 42U, [] (const IScheduler::TWaitInfo&) {
            return true;
        });
        UNIT_ASSERT(fullCapacityScheduler->Suspend({MakeRequest(1U, "user"), {}}).Status == ESuspendStatus::Accepted);
        fullCapacityScheduler->Process(42U, 42U, [] (const IScheduler::TWaitInfo&) {
            return true;
        });
        UNIT_ASSERT_VALUES_EQUAL(fullCapacityScheduler->UpdateMetrics(), 1U);
    }

    Y_UNIT_TEST(OnlyMandatoryClustersConsumeClusterSlots)
    {
        auto request = MakeRequest(6U, "user");
        request.SetAllocationTimeoutMs(100);
        request.AddWorkerFilterPerTask()->SetClusterName("a");
        auto* filter = request.AddWorkerFilterPerTask();
        filter->SetClusterName("a");
        filter->SetClusterNameHint("b");
        filter->AddFile()->SetObjectId("missing");
        request.AddWorkerFilterPerTask()->SetClusterName("b");
        request.AddWorkerFilterPerTask()->SetClusterNameHint("c");
        request.AddWorkerFilterPerTask()->AddAddress("host");
        request.AddWorkerFilterPerTask()->AddNodeId(42);

        const IScheduler::TWaitInfo waitInfo(request, {});
        UNIT_ASSERT_VALUES_EQUAL(waitInfo.RequiredSlotsPerCluster.Value("a", 0), 2);
        UNIT_ASSERT_VALUES_EQUAL(waitInfo.RequiredSlotsPerCluster.Value("b", 0), 1);
        size_t totalRequiredSlots = 0;
        for (const auto& cluster : waitInfo.RequiredSlotsPerCluster) {
            totalRequiredSlots += cluster.second;
        }
        UNIT_ASSERT_VALUES_EQUAL(totalRequiredSlots, 3);
    }

    Y_UNIT_TEST(AllocationTimeoutStartsOnlyWhenClassified)
    {
        auto request = MakeRequest(1U, "user");
        request.SetAllocationTimeoutMs(100);
        IScheduler::TWaitInfo waitInfo(request, {});

        const auto now = TMonotonic::Seconds(1000);
        UNIT_ASSERT(waitInfo.GetAllocationStatus() == EAllocationStatus::NotAllocatedUnclassified);
        UNIT_ASSERT(!waitInfo.IsAllocationTimeoutCountdownStarted());
        UNIT_ASSERT_VALUES_EQUAL(waitInfo.GetAllocationTimeoutElapsed(now), TDuration::Zero());
        UNIT_ASSERT(!waitInfo.IsAllocationTimeoutExpired(now));

        waitInfo.ApplyAllocationStatus(EAllocationStatus::NotAllocatedUnclassified, now);
        UNIT_ASSERT(!waitInfo.IsAllocationTimeoutCountdownStarted());
        UNIT_ASSERT(!waitInfo.IsAllocationTimeoutExpired(now + TDuration::Seconds(1)));
    }

    Y_UNIT_TEST(ShortagePreservesCountdownUntilDeadline)
    {
        auto request = MakeRequest(1U, "user");
        request.SetAllocationTimeoutMs(100);
        for (const auto start : {TMonotonic::Zero(), TMonotonic::Seconds(1000)}) {
            IScheduler::TWaitInfo waitInfo(request, {});
            waitInfo.ApplyAllocationStatus(EAllocationStatus::NotAllocatedNoFreeCapacity, start);
            UNIT_ASSERT_C(waitInfo.GetAllocationStatus() == EAllocationStatus::NotAllocatedNoFreeCapacity, start);
            UNIT_ASSERT_C(waitInfo.IsAllocationTimeoutCountdownStarted(), start);
            UNIT_ASSERT_VALUES_EQUAL_C(waitInfo.GetAllocationTimeoutElapsed(start), TDuration::Zero(), start);
            UNIT_ASSERT_C(!waitInfo.IsAllocationTimeoutExpired(start), start);

            waitInfo.ApplyAllocationStatus(
                EAllocationStatus::NotAllocatedNoFreeCapacity,
                start + TDuration::MilliSeconds(99));
            UNIT_ASSERT_VALUES_EQUAL_C(
                waitInfo.GetAllocationTimeoutElapsed(start + TDuration::MilliSeconds(99)),
                TDuration::MilliSeconds(99), start);
            UNIT_ASSERT_C(!waitInfo.IsAllocationTimeoutExpired(start + TDuration::MilliSeconds(99)), start);
            UNIT_ASSERT_C(waitInfo.IsAllocationTimeoutExpired(start + TDuration::MilliSeconds(100)), start);
        }
    }

    Y_UNIT_TEST(RecoveryResetsCountdown)
    {
        auto request = MakeRequest(1U, "user");
        request.SetAllocationTimeoutMs(100);
        const auto start = TMonotonic::Seconds(1000);

        for (const auto elapsed : {TDuration::MilliSeconds(99), TDuration::MilliSeconds(100)}) {
            IScheduler::TWaitInfo waitInfo(request, {});
            waitInfo.ApplyAllocationStatus(EAllocationStatus::NotAllocatedNoFreeCapacity, start);
            waitInfo.ApplyAllocationStatus(EAllocationStatus::NotAllocatedUnclassified, start + elapsed);

            UNIT_ASSERT_C(waitInfo.GetAllocationStatus() == EAllocationStatus::NotAllocatedUnclassified, elapsed);
            UNIT_ASSERT_C(!waitInfo.IsAllocationTimeoutCountdownStarted(), elapsed);
            UNIT_ASSERT_VALUES_EQUAL_C(
                waitInfo.GetAllocationTimeoutElapsed(start + TDuration::Seconds(1)),
                TDuration::Zero(), elapsed);
            UNIT_ASSERT_C(!waitInfo.IsAllocationTimeoutExpired(start + TDuration::Seconds(1)), elapsed);

            const auto restart = start + elapsed + TDuration::MilliSeconds(1);
            waitInfo.ApplyAllocationStatus(EAllocationStatus::NotAllocatedNoFreeCapacity, restart);
            UNIT_ASSERT_C(waitInfo.IsAllocationTimeoutCountdownStarted(), elapsed);
            UNIT_ASSERT_VALUES_EQUAL_C(waitInfo.GetAllocationTimeoutElapsed(restart), TDuration::Zero(), elapsed);
            UNIT_ASSERT_C(!waitInfo.IsAllocationTimeoutExpired(restart), elapsed);
            UNIT_ASSERT_C(!waitInfo.IsAllocationTimeoutExpired(restart + TDuration::MilliSeconds(99)), elapsed);
            UNIT_ASSERT_C(waitInfo.IsAllocationTimeoutExpired(restart + TDuration::MilliSeconds(100)), elapsed);
        }
    }

    Y_UNIT_TEST(DisabledTimeoutNeverStartsCountdown)
    {
        const auto now = TMonotonic::Seconds(1000);
        for (const bool explicitZero : {false, true}) {
            auto request = MakeRequest(1U, "user");
            if (explicitZero) {
                request.SetAllocationTimeoutMs(0);
            }
            IScheduler::TWaitInfo waitInfo(request, {});

            waitInfo.ApplyAllocationStatus(EAllocationStatus::NotAllocatedNoFreeCapacity, TMonotonic{});
            waitInfo.ApplyAllocationStatus(EAllocationStatus::NotAllocatedNoFreeCapacity, now);
            UNIT_ASSERT(waitInfo.GetAllocationStatus() == EAllocationStatus::NotAllocatedNoFreeCapacity);
            UNIT_ASSERT(!waitInfo.IsAllocationTimeoutCountdownStarted());
            UNIT_ASSERT_VALUES_EQUAL(waitInfo.GetAllocationTimeoutElapsed(now), TDuration::Zero());
            UNIT_ASSERT(!waitInfo.IsAllocationTimeoutExpired(now));

            waitInfo.ApplyAllocationStatus(EAllocationStatus::NotAllocatedUnclassified, now);
            UNIT_ASSERT(waitInfo.GetAllocationStatus() == EAllocationStatus::NotAllocatedUnclassified);
            UNIT_ASSERT(!waitInfo.IsAllocationTimeoutCountdownStarted());
            UNIT_ASSERT(!waitInfo.IsAllocationTimeoutExpired(now));
        }
    }
}
