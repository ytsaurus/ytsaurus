#include <yt/yt/core/test_framework/framework.h>

#include <yt/yt/core/misc/collection_helpers.h>

#include <yt/yt/server/lib/misc/max_min_balancer.h>

#include <array>

namespace NYT::NServer {
namespace {

////////////////////////////////////////////////////////////////////////////////

class TTestBalancer
    : public TDecayingMaxMinBalancer<int, double>
{
public:
    using TBase = TDecayingMaxMinBalancer<int, double>;

    using TBase::TBase;

    auto PeekContenders() -> decltype(ContenderToWeight_)&
    {
        return ContenderToWeight_;
    }
};

// Adds some weights to the elements of the queue and returns them in the expected order.
template <class TChooseWinner>
std::vector<int> Shuffle(TTestBalancer& balancer, TChooseWinner chooseWinner)
{
    constexpr std::array weights = {100, 80, 90, 60, 70};
    for (int contender = 0; contender < std::ssize(weights); ++contender) {
        auto winner = chooseWinner();
        EXPECT_GE(winner.value_or(-1), contender);
        balancer.AddWeight(contender, weights[contender]);
    }

    // Now the picture should be the following:
    return {3 /*60*/, 4 /*70*/, 1 /*80*/, 2 /*90*/, 0 /*100*/};
}

class TMaxMinBalancerInitializationTest
    : public ::testing::TestWithParam<bool>
{ };

TEST_P(TMaxMinBalancerInitializationTest, Basic)
{
    auto lazyInitialization = GetParam();
    auto decayInterval = TDuration::MilliSeconds(200);
    auto sleepInterval = TDuration::MilliSeconds(300);

    TTestBalancer balancer(0.1, decayInterval);
    std::vector<int> contenderRange = {0, 1, 2, 3, 4};
    if (!lazyInitialization) {
        for (int contender : contenderRange) {
            balancer.AddContender(contender);
        }
    }

    auto chooseWinner = [&] {
        if (lazyInitialization) {
            for (int contender : contenderRange) {
                balancer.TryAddContender(contender);
            }
            return balancer.ChooseRangeWinner(contenderRange);
        }
        return balancer.ChooseWinner();
    };
    auto expected = Shuffle(balancer, chooseWinner);

    for (const auto& e : expected) {
        auto winner = chooseWinner();
        ASSERT_TRUE(winner);
        EXPECT_EQ(e, *winner);
        balancer.AddWeight(*winner, 1000); // Just to shift to the back of the queue.
    }

    Sleep(sleepInterval);

    {
        auto winner = chooseWinner();
        ASSERT_TRUE(winner);
        balancer.AddWeight(*winner, 10);
    }

    auto& contenders = balancer.PeekContenders();
    EXPECT_THAT(GetValues(contenders), testing::UnorderedElementsAre(
        107, // (70 + 1000) * 0.1
        108, // ditto
        109,
        110,
        116)); // (60 + 1000) * 0.1 + 10
}

INSTANTIATE_TEST_SUITE_P(
    InitializationModes,
    TMaxMinBalancerInitializationTest,
    ::testing::Bool(),
    [] (const ::testing::TestParamInfo<bool>& info) {
        return info.param ? "Lazy" : "Eager";
    });

TEST(TMaxMinBalancerTest, ChooseRangeWinner)
{
    TTestBalancer balancer(/*decayFactor*/ 0.1, TDuration::Hours(1));
    balancer.AddContender(/*contender*/ 1, /*initialWeight*/ 20);
    balancer.AddContender(/*contender*/ 2, /*initialWeight*/ 10);
    balancer.AddContender(/*contender*/ 3, /*initialWeight*/ 5);

    EXPECT_FALSE(balancer.TryAddContender(1));
    EXPECT_EQ(balancer.ChooseRangeWinner(std::array{1, 2}), 2);

    ASSERT_TRUE(balancer.TryAddContender(4));
    ASSERT_TRUE(balancer.TryAddContender(5));
    EXPECT_EQ(balancer.ChooseRangeWinner(std::array{1, 4}), 4);
    EXPECT_EQ(balancer.ChooseRangeWinner(std::array{5, 4}), 5);
    EXPECT_EQ(balancer.ChooseRangeWinner(std::array<int, 0>{}), std::nullopt);
    EXPECT_EQ(std::ssize(balancer.PeekContenders()), 5);

    balancer.AddWeight(4, 15);
    EXPECT_EQ(balancer.ChooseRangeWinner(std::array{1, 4}), 4);

    balancer.ResetWeights();
    EXPECT_EQ(balancer.ChooseRangeWinner(std::array{1, 4}), 1);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace
} // namespace NYT::NServer
