#include <yt/yql/providers/dq/task_runner/proportional_runner_policy.h>

#include <library/cpp/testing/unittest/registar.h>

#include <util/generic/yexception.h>

#include <util/string/cast.h>

#include <cstddef>
#include <iterator>
#include <limits>

namespace NYql::NTaskRunnerProxy {
namespace {

TProportionalRunnerKey MakeKey(TString id)
{
    return {.ObjectId = std::move(id)};
}

int GetQuota(const TProportionalRunnerPolicy& policy, const TProportionalRunnerKey& key)
{
    const auto& targets = policy.GetTargets();
    const auto it = targets.find(key);
    return it == targets.end() ? 0 : it->second;
}

void Observe(TProportionalRunnerPolicy& policy, const TProportionalRunnerKey& key, int count)
{
    for (int i = 0; i < count; ++i) {
        policy.Observe(key);
    }
}

Y_UNIT_TEST_SUITE(TProportionalRunnerPolicyTest) {
    Y_UNIT_TEST(BootstrapEndsAtFirstRealSelection) {
        const auto builtin = MakeKey("");
        const auto cached = MakeKey("exec");
        TProportionalRunnerPolicy policy(5, 6, builtin);
        UNIT_ASSERT_VALUES_EQUAL(GetQuota(policy, builtin), 5);
        UNIT_ASSERT(!policy.HasRecentDemand(builtin));
        policy.Observe(builtin);
        Observe(policy, cached, 2);
        UNIT_ASSERT_VALUES_EQUAL(GetQuota(policy, builtin), 5);
        policy.Observe(cached);
        UNIT_ASSERT_VALUES_EQUAL(GetQuota(policy, cached), 5);
        UNIT_ASSERT_VALUES_EQUAL(GetQuota(policy, builtin), 0);
    }

    Y_UNIT_TEST(BootstrapExpiresPermanentlyAtEndOfWindow) {
        const auto builtin = MakeKey("");
        TProportionalRunnerPolicy policy(2, 3, builtin);
        policy.Observe(MakeKey("a"));
        policy.Observe(MakeKey("b"));
        UNIT_ASSERT_VALUES_EQUAL(GetQuota(policy, builtin), 2);
        policy.Observe(MakeKey("c"));
        UNIT_ASSERT(policy.GetTargets().empty());
        Observe(policy, MakeKey("a"), 3);
        UNIT_ASSERT_VALUES_EQUAL(GetQuota(policy, MakeKey("a")), 2);
        for (const char* id : {"x", "y", "z"}) {
            policy.Observe(MakeKey(id));
        }
        UNIT_ASSERT(policy.GetTargets().empty());
        UNIT_ASSERT(!policy.HasRecentDemand(MakeKey("a")));
    }

    Y_UNIT_TEST(IncumbentRetainedOnTieButDisplacedByHigherFrequency) {
        TProportionalRunnerPolicy policy(1, 7);
        const auto a = MakeKey("a");
        const auto b = MakeKey("b");
        Observe(policy, a, 3);
        Observe(policy, b, 3);
        UNIT_ASSERT_VALUES_EQUAL(GetQuota(policy, a), 1);
        policy.Observe(b);
        UNIT_ASSERT_VALUES_EQUAL(GetQuota(policy, b), 1);
        UNIT_ASSERT_VALUES_EQUAL(GetQuota(policy, a), 0);
    }

    Y_UNIT_TEST(ProcessingOneWindowSlotPreservesMembership) {
        const auto a = MakeKey("a");
        TProportionalRunnerPolicy policy(1, 3);
        Observe(policy, a, 3);
        policy.Observe(MakeKey("b"));
        policy.Observe(MakeKey("c"));
        UNIT_ASSERT_VALUES_EQUAL(GetQuota(policy, a), 1);
        // Sliding [a,b,c] to [b,c,a] keeps one a in the final window.
        policy.Observe(a);
        UNIT_ASSERT_VALUES_EQUAL(GetQuota(policy, a), 1);
    }

    Y_UNIT_TEST(NewDominantKeyDisplacesTheLessRecentIncumbent) {
        TProportionalRunnerPolicy policy(2, 7);
        const auto a = MakeKey("a");
        const auto b = MakeKey("b");
        const auto c = MakeKey("c");
        Observe(policy, a, 3);
        Observe(policy, b, 3);
        Observe(policy, a, 2);
        Observe(policy, c, 2);
        Observe(policy, b, 2);
        UNIT_ASSERT_VALUES_EQUAL(GetQuota(policy, a), 1);
        UNIT_ASSERT_VALUES_EQUAL(GetQuota(policy, b), 1);
        // The new window is a,a,c,c,b,b,c. Both incumbents have two observations.
        policy.Observe(c);
        UNIT_ASSERT_VALUES_EQUAL(GetQuota(policy, a), 0);
        UNIT_ASSERT_VALUES_EQUAL(GetQuota(policy, b), 1);
        UNIT_ASSERT_VALUES_EQUAL(GetQuota(policy, c), 1);
    }

    Y_UNIT_TEST(RoundingIgnoresRecency) {
        const auto a = MakeKey("a");
        const auto b = MakeKey("b");
        TProportionalRunnerPolicy policy(3, 6);
        for (int i = 0; i < 80; ++i) {
            policy.Observe(i % 2 ? a : b);
            if (i >= 5) {
                UNIT_ASSERT_VALUES_EQUAL(GetQuota(policy, a), 2);
                UNIT_ASSERT_VALUES_EQUAL(GetQuota(policy, b), 1);
            }
        }
    }

    Y_UNIT_TEST(ProportionalSharesAndMandatoryMinima) {
        auto check = [] (int budget, const TVector<int>& counts, const TVector<int>& expected) {
            TProportionalRunnerPolicy policy(budget, 500);
            for (std::ptrdiff_t i = 0; i < std::ssize(counts); ++i) {
                Observe(policy, MakeKey(ToString(i)), counts[i]);
            }
            UNIT_ASSERT_VALUES_EQUAL(policy.GetTargets().size(), expected.size());
            for (std::ptrdiff_t i = 0; i < std::ssize(expected); ++i) {
                UNIT_ASSERT_VALUES_EQUAL(GetQuota(policy, MakeKey(ToString(i))), expected[i]);
            }
        };
        check(30, {90, 10}, {27, 3});
        check(2, {90, 10}, {1, 1});
        check(3, {100, 3, 3}, {1, 1, 1});
        check(5, {3, 3}, {3, 2});
        check(6, {27, 27, 3, 3, 3}, {2, 1, 1, 1, 1});
        check(8, {100, 3, 3, 3, 3, 3}, {3, 1, 1, 1, 1, 1});
        check(std::numeric_limits<int>::max(), {3, 3}, {1073741824, 1073741823});
    }

    Y_UNIT_TEST(KeysKeepPortoSettingsDistinct) {
        const auto builtin = MakeKey("");
        const auto cached = MakeKey("obj");
        const TProportionalRunnerKey enabled{.ObjectId = "obj", .EnablePorto = true};
        const TProportionalRunnerKey zeroLimit{.ObjectId = "obj", .EnablePorto = true, .MemoryLimit = 0};
        const TProportionalRunnerKey layer{
            .ObjectId = "obj",
            .EnablePorto = true,
            .MemoryLimit = 0,
            .Layer = "layer",
        };
        const TVector<TProportionalRunnerKey> keys{builtin, cached, enabled, zeroLimit, layer};
        TProportionalRunnerPolicy policy(6, 15);
        for (const auto& key : keys) {
            Observe(policy, key, 3);
        }
        UNIT_ASSERT_VALUES_EQUAL(policy.GetTargets().size(), keys.size());
        UNIT_ASSERT_VALUES_EQUAL(GetQuota(policy, builtin), 2);
        for (std::ptrdiff_t i = 1; i < std::ssize(keys); ++i) {
            UNIT_ASSERT(keys[i - 1] < keys[i]);
            UNIT_ASSERT_VALUES_EQUAL(GetQuota(policy, keys[i]), 1);
        }
    }

    Y_UNIT_TEST(ZeroBudgetAndWindowLimits) {
        const auto builtin = MakeKey("");
        TProportionalRunnerPolicy disabled(0, 3, builtin);
        Observe(disabled, builtin, 5);
        UNIT_ASSERT(disabled.HasRecentDemand(builtin));
        UNIT_ASSERT(disabled.GetTargets().empty());
        TProportionalRunnerPolicy largeBudget(10, 3);
        Observe(largeBudget, builtin, 3);
        UNIT_ASSERT_VALUES_EQUAL(GetQuota(largeBudget, builtin), 10);
        UNIT_ASSERT_EXCEPTION(TProportionalRunnerPolicy(-1, 3), yexception);
        UNIT_ASSERT_EXCEPTION(TProportionalRunnerPolicy(1, 2), yexception);
        UNIT_ASSERT_EXCEPTION(TProportionalRunnerPolicy(1, 4097), yexception);
    }
}

} // namespace
} // namespace NYql::NTaskRunnerProxy
