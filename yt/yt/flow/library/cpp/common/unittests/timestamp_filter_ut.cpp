#include <yt/yt/core/test_framework/framework.h>

#include <yt/yt/flow/library/cpp/common/select_literals.h>
#include <yt/yt/flow/library/cpp/common/spec.h>
#include <yt/yt/flow/library/cpp/common/timestamp_filter.h>

#include <yt/yt/client/table_client/schema.h>
#include <yt/yt/client/table_client/unversioned_row.h>

#include <yt/yt/core/ytree/convert.h>

#include <limits>

namespace NYT::NFlow {

////////////////////////////////////////////////////////////////////////////////

namespace {

using namespace NTableClient;

////////////////////////////////////////////////////////////////////////////////

TEST(TTimestampFilterTest, BuildsUpperBoundFromTimestampSpec)
{
    EXPECT_FALSE(BuildTimestampFilter(nullptr, std::nullopt));
    EXPECT_THROW(BuildTimestampFilter(nullptr, ZeroSystemTimestamp), std::exception);
    auto spec = New<TExternalStateTimestampSpec>();
    spec->Column = "updated_at";
    auto filter = BuildTimestampFilter(spec, TSystemTimestamp(10));
    ASSERT_TRUE(filter);
    EXPECT_EQ(filter->Column, "updated_at");
    EXPECT_EQ(filter->UpperBound, 10u);
    EXPECT_FALSE(BuildTimestampFilter(spec, InfinitySystemTimestamp).value().UpperBound);
    spec->Format = ETimestampFormat::MilliSeconds;
    EXPECT_EQ(BuildTimestampFilter(spec, TSystemTimestamp(2)).value().UpperBound, 2000u);
    EXPECT_FALSE(BuildTimestampFilter(spec, TSystemTimestamp(std::numeric_limits<ui64>::max() / 1000 + 1)).value().UpperBound);
}

TEST(TTimestampFilterTest, StrictIntegerComparison)
{
    TTimestampFilter filter{.Column = "timestamp", .UpperBound = 10};
    EXPECT_TRUE(MatchesTimestampFilter(MakeUnversionedInt64Value(-1), filter));
    EXPECT_TRUE(MatchesTimestampFilter(MakeUnversionedInt64Value(9), filter));
    EXPECT_FALSE(MatchesTimestampFilter(MakeUnversionedInt64Value(10), filter));
    EXPECT_TRUE(MatchesTimestampFilter(MakeUnversionedUint64Value(9), filter));
    EXPECT_FALSE(MatchesTimestampFilter(MakeUnversionedUint64Value(10), filter));
    EXPECT_FALSE(MatchesTimestampFilter(MakeUnversionedUint64Value(std::numeric_limits<ui64>::max()), filter));
    EXPECT_TRUE(MatchesTimestampFilter(MakeUnversionedNullValue(), filter));
    EXPECT_THROW(MatchesTimestampFilter(MakeUnversionedStringValue("1"), filter), std::exception);
    EXPECT_THROW(MatchesTimestampFilter(MakeUnversionedDoubleValue(1.0), filter), std::exception);
}

TEST(TTimestampFilterTest, ZeroBound)
{
    TTimestampFilter zero{.Column = "timestamp", .UpperBound = 0};
    EXPECT_TRUE(MatchesTimestampFilter(MakeUnversionedInt64Value(-1), zero));
    EXPECT_TRUE(MatchesTimestampFilter(MakeUnversionedNullValue(), zero));
    EXPECT_FALSE(MatchesTimestampFilter(MakeUnversionedInt64Value(0), zero));
    EXPECT_FALSE(MatchesTimestampFilter(MakeUnversionedUint64Value(0), zero));
}

TEST(TTimestampFilterTest, LargeBoundsDoNotWrap)
{
    TTimestampFilter signedMax{.Column = "timestamp", .UpperBound = std::numeric_limits<i64>::max()};
    EXPECT_FALSE(MatchesTimestampFilter(MakeUnversionedInt64Value(std::numeric_limits<i64>::max()), signedMax));
    TTimestampFilter aboveSigned{.Column = "timestamp", .UpperBound = static_cast<ui64>(std::numeric_limits<i64>::max()) + 1};
    EXPECT_TRUE(MatchesTimestampFilter(MakeUnversionedInt64Value(std::numeric_limits<i64>::max()), aboveSigned));
    TTimestampFilter unbounded{.Column = "timestamp"};
    EXPECT_TRUE(MatchesTimestampFilter(MakeUnversionedUint64Value(std::numeric_limits<ui64>::max()), unbounded));
    EXPECT_TRUE(MatchesTimestampFilter(MakeUnversionedNullValue(), unbounded));
}

TEST(TTimestampFilterTest, PredicateBindsMatchingIntegerTypeAndQuotesColumn)
{
    for (auto type : {EValueType::Int64, EValueType::Uint64}) {
        auto schema = New<TTableSchema>(std::vector<TColumnSchema>{TColumnSchema("event-time", type)});
        TSelectPlaceholders placeholders;
        auto predicate = BuildTimestampFilterPredicate(
            {.Column = "event-time", .UpperBound = 2000},
            *schema,
            &placeholders);
        auto values = NYTree::ConvertTo<NYTree::IMapNodePtr>(placeholders.Build());
        auto bound = values->GetChildOrThrow("time_filter_bound");
        EXPECT_EQ(bound->GetType(), type == EValueType::Int64 ? NYTree::ENodeType::Int64 : NYTree::ENodeType::Uint64);
        EXPECT_EQ(NYTree::ConvertTo<ui64>(bound), 2000u);
        EXPECT_EQ(predicate, "(is_null(`event-time`) or `event-time` < {time_filter_bound})");
    }
}

TEST(TTimestampFilterTest, PredicateValidatesColumnEvenForInfiniteBound)
{
    auto schema = New<TTableSchema>(std::vector<TColumnSchema>{TColumnSchema("timestamp", EValueType::String)});
    TSelectPlaceholders placeholders;
    for (const auto& column : {"timestamp", "missing"}) {
        EXPECT_THROW(BuildTimestampFilterPredicate({.Column = column}, *schema, &placeholders), std::exception);
    }
}

TEST(TTimestampFilterTest, PredicateOmitsUnrepresentableUpperBound)
{
    TSelectPlaceholders placeholders;
    auto signedSchema = New<TTableSchema>(std::vector<TColumnSchema>{TColumnSchema("timestamp", EValueType::Int64)});
    TTimestampFilter beyondSigned{.Column = "timestamp", .UpperBound = static_cast<ui64>(std::numeric_limits<i64>::max()) + 1};
    EXPECT_EQ(BuildTimestampFilterPredicate(beyondSigned, *signedSchema, &placeholders), "true");
    auto unsignedSchema = New<TTableSchema>(std::vector<TColumnSchema>{TColumnSchema("timestamp", EValueType::Uint64)});
    EXPECT_EQ(BuildTimestampFilterPredicate({.Column = "timestamp"}, *unsignedSchema, &placeholders), "true");
}

////////////////////////////////////////////////////////////////////////////////

} // namespace

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow
