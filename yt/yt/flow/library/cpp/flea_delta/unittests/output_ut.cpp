#include <yt/yt/flow/library/cpp/flea_delta/output.h>

#include <library/cpp/testing/gtest/gtest.h>

#include <library/cpp/yt/error/error.h>

namespace NYT::NFleaDelta::NDetail {

////////////////////////////////////////////////////////////////////////////////

namespace {

////////////////////////////////////////////////////////////////////////////////

TEST(TFleaDeltaOutputTest, NestedLengthsAcrossReallocations)
{
    const std::string first(129, 'a');
    const std::string second(16384, 'b');
    const std::string tail(150, 'c');
    const std::string expected = "prefix\x86\x81\x01" + first + "x\x80\x80\x01" + second + "y" + tail;
    TOutput out(expected.size());
    out.Append("prefix");
    auto outer = out.BeginLength();
    out.Append(first);
    out.Append("x");
    auto inner = out.BeginLength();
    out.Append(second);
    out.EndLength(inner);
    out.Append("y");
    out.EndLength(outer);
    out.Append(tail);

    ASSERT_EQ(out.Size(), expected.size());
    EXPECT_THROW(out.Append("!"), TErrorException);
    EXPECT_EQ(std::move(out).Take(), expected);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFleaDelta::NDetail
