#include <yt/yt/core/test_framework/framework.h>

#include <yt/yt/tools/trigrep/lib/matcher/line_matcher.h>

#include <yt/yt/tools/trigrep/lib/query.h>

namespace NYT::NTrigrep::NMatcher {
namespace {

////////////////////////////////////////////////////////////////////////////////

TEST(TLineMatcherTest, RejectsInvalidPatterns)
{
    EXPECT_NO_THROW(TLineMatcher({.IncludePatterns = {"a(b|c)"}}));
    EXPECT_THROW_WITH_SUBSTRING(TLineMatcher({.IncludePatterns = {"("}}), "Invalid pattern");
    EXPECT_THROW_WITH_SUBSTRING(TLineMatcher({.ExcludePatterns = {"("}}), "Invalid pattern");
}

TEST(TLineMatcherTest, RejectsTooManyPatterns)
{
    std::vector<std::string> patterns(MaxPatternCount, "a");
    EXPECT_NO_THROW(TLineMatcher({.IncludePatterns = patterns, .ExcludePatterns = patterns}));

    patterns.push_back("a");
    EXPECT_THROW_WITH_SUBSTRING(TLineMatcher({.IncludePatterns = patterns}), "exceeds the limit");
    EXPECT_THROW_WITH_SUBSTRING(TLineMatcher({.ExcludePatterns = patterns}), "exceeds the limit");
}

TEST(TLineMatcherTest, LimitsPatternMemory)
{
    TLineMatcher fits({.IncludePatterns = {std::string(8192, 'a')}});
    EXPECT_TRUE(fits.Matches(std::string(8192, 'a')));
    EXPECT_FALSE(fits.Matches("b"));

    std::string expensive;
    for (int index = 0; index < 150; ++index) {
        expensive += "a{1000}";
    }
    EXPECT_THROW_WITH_SUBSTRING(TLineMatcher({.IncludePatterns = {expensive}}), "pattern too large");
}

TEST(TLineMatcherTest, MergesOverlappingLiteralMatches)
{
    TLineMatcher matcher({.IncludePatterns = {"aba", "bc"}, .Literal = true});

    auto ranges = matcher.GetMatchRanges("abababc");
    ASSERT_EQ(ranges.size(), 1u);
    EXPECT_EQ(ranges.front().Begin, 0);
    EXPECT_EQ(ranges.front().End, 7);
}

TEST(TLineMatcherTest, MatchesNonUtf8Literals)
{
    TLineMatcher matcher({.IncludePatterns = {"hi\xFF"}, .Literal = true});

    EXPECT_TRUE(matcher.Matches("say hi\xFF"));
    EXPECT_FALSE(matcher.Matches("say hi\xFE"));

    auto ranges = matcher.GetMatchRanges("say hi\xFF");
    ASSERT_EQ(std::ssize(ranges), 1);
    EXPECT_EQ(ranges[0].Begin, 4);
    EXPECT_EQ(ranges[0].End, 7);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace
} // namespace NYT::NTrigrep::NMatcher
