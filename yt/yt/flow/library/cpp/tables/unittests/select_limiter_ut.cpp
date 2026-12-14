#include <yt/yt/flow/library/cpp/tables/common.h>

#include <yt/yt/flow/library/cpp/common/spec.h>

#include <yt/yt/core/test_framework/framework.h>

namespace NYT::NFlow::NTables {
namespace {

////////////////////////////////////////////////////////////////////////////////

TEST(TSelectLimiterTest, MaxLimitCapsFirstPage)
{
    auto spec = New<TDynamicTableRequestSpec>();
    spec->SelectMaxLimit = NYTree::TSize(1);
    TSelectLimiter limiter(spec);
    EXPECT_EQ(limiter.Get(), 1);
    EXPECT_EQ(limiter.Get(), 1);
}

TEST(TSelectLimiterTest, HugeMultiplierSaturates)
{
    auto spec = New<TDynamicTableRequestSpec>();
    spec->SelectMinLimit = NYTree::TSize(10);
    spec->SelectLimitMultiplier = 1'000'000'000'000'000'000;
    TSelectLimiter limiter(spec);
    EXPECT_EQ(limiter.Get(), 10);
    EXPECT_EQ(limiter.Get(), static_cast<i64>(spec->SelectMaxLimit));
    EXPECT_EQ(limiter.Get(), static_cast<i64>(spec->SelectMaxLimit));
}

TEST(TSelectLimiterTest, GrowsByMultiplier)
{
    auto spec = New<TDynamicTableRequestSpec>();
    spec->SelectMinLimit = NYTree::TSize(2);
    spec->SelectLimitMultiplier = 2;
    spec->SelectMaxLimit = NYTree::TSize(5);
    TSelectLimiter limiter(spec);
    EXPECT_EQ(limiter.Get(), 2);
    EXPECT_EQ(limiter.Get(), 4);
    EXPECT_EQ(limiter.Get(), 5);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace
} // namespace NYT::NFlow::NTables
