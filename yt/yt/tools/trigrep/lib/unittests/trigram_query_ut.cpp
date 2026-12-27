#include <yt/yt/core/test_framework/framework.h>

#include <yt/yt/tools/trigrep/lib/query.h>

#include <yt/yt/tools/trigrep/lib/index/helpers.h>
#include <yt/yt/tools/trigrep/lib/index/trigram_query.h>

#include <yt/yt/tools/trigrep/lib/matcher/line_matcher.h>
#include <yt/yt/tools/trigrep/lib/matcher/regexp_depth.h>

#include <yt/yt/tools/trigrep/lib/unittests/lib/random_text.h>
#include <yt/yt/tools/trigrep/lib/unittests/lib/trigram_query.h>

#include <library/cpp/yt/string/format.h>

#include <library/cpp/yt/misc/variant.h>

#include <util/generic/size_literals.h>

#include <util/system/thread.h>

#include <optional>
#include <random>
#include <utility>

namespace NYT::NTrigrep::NIndex {

using namespace NTrigrep::NMatcher;
using namespace NTrigrep::NTesting;

////////////////////////////////////////////////////////////////////////////////

void PrintTo(const TTrigramLeaf& leaf, std::ostream* os)
{
    *os << Format("%x", leaf.Trigram);
}

void PrintTo(const TPositionLeaf& leaf, std::ostream* os)
{
    *os << Format("@%v", leaf.Position);
}

template <class TLeaf>
void PrintTo(const TQueryTree<TLeaf>& query, std::ostream* os)
{
    auto printChildren = [&] (TStringBuf name, const std::vector<TQueryTree<TLeaf>>& children) {
        *os << Format("%v(", name);
        for (int index = 0; index < std::ssize(children); ++index) {
            if (index > 0) {
                *os << ", ";
            }
            PrintTo(children[index], os);
        }
        *os << ")";
    };
    Visit(
        query.Node,
        [&] (const TAllQuery&) {
            *os << "all";
        },
        [&] (const TNoneQuery&) {
            *os << "none";
        },
        [&] (const TLeaf& leaf) {
            PrintTo(leaf, os);
        },
        [&] (const TAndQuery<TLeaf>& andQuery) {
            printChildren("and", andQuery.Children);
        },
        [&] (const TOrQuery<TLeaf>& orQuery) {
            printChildren("or", orQuery.Children);
        });
}

////////////////////////////////////////////////////////////////////////////////

namespace {

////////////////////////////////////////////////////////////////////////////////

constexpr int RandomPatternCount = 3000;
constexpr int MaxTrigramCount = 8192;

TTrigramQuery MakeLeaf(TStringBuf trigram)
{
    return {.Node = TTrigramLeaf{.Trigram = PackTrigram(trigram.data())}};
}

TTrigramQuery MakeLiteralQuery(TStringBuf literal)
{
    std::vector<TTrigramQuery> windows;
    for (int index = 0; index + 3 <= std::ssize(literal); ++index) {
        windows.push_back(MakeLeaf(literal.substr(index, 3)));
    }
    return MakeAndQuery(std::move(windows));
}

TTrigramQuery Analyze(const std::string& pattern, bool fixed, bool ignoreCase)
{
    return BuildTrigramQuery(
        TLineMatcher(TQuery{.IncludePatterns = {pattern}, .Literal = fixed, .IgnoreCase = ignoreCase}),
        MaxTrigramCount);
}

TTrigramQuery BuildQuery(const TLineMatcher& matcher)
{
    return BuildTrigramQuery(matcher, MaxTrigramCount);
}

struct TShapeCase
{
    std::string Pattern;
    bool Literal = false;
    bool IgnoreCase = false;
    TTrigramQuery Expected;
};

TEST(TTrigramQueryTest, FindsPatternWithoutTrigram)
{
    auto findPattern = [] (const TQuery& spec, int maxTrigramCount = MaxTrigramCount) {
        return FindUnindexablePattern(TLineMatcher(spec), maxTrigramCount);
    };

    EXPECT_EQ(findPattern({.IncludePatterns = {"ab"}}), "ab");
    EXPECT_EQ(findPattern({.IncludePatterns = {"abc", ".*"}}), ".*");
    EXPECT_EQ(findPattern({.IncludePatterns = {"abcd"}}), std::nullopt);
    EXPECT_EQ(findPattern({}), std::nullopt);
    EXPECT_EQ(findPattern({.IncludePatterns = {"abcde", "ab"}}, /*maxTrigramCount*/ 2), "ab");
    EXPECT_EQ(findPattern({.IncludePatterns = {"abcde"}}, /*maxTrigramCount*/ 2), std::nullopt);
}

TEST(TTrigramQueryTest, BuildsTreeOfPattern)
{
    std::vector<TShapeCase> cases = {
        {.Pattern = "abcd", .Expected = MakeAndQuery({MakeLeaf("abc"), MakeLeaf("bcd")})},
        {.Pattern = "ab", .Expected = TTrigramQuery{}},
        {.Pattern = "abc|def", .Expected = MakeOrQuery({MakeLeaf("abc"), MakeLeaf("def")})},
        {.Pattern = "x.*y", .Expected = TTrigramQuery{}},
        {.Pattern = "abc.*def", .Expected = MakeAndQuery({MakeLeaf("abc"), MakeLeaf("def")})},
        {.Pattern = "[ab]cd", .Expected = MakeOrQuery({MakeLeaf("acd"), MakeLeaf("bcd")})},
        {.Pattern = "a[0-9]bcd", .Expected = MakeLeaf("bcd")},
        {.Pattern = "a.c", .Literal = true, .Expected = MakeLeaf("a.c")},
        {
            .Pattern = "abc",
            .IgnoreCase = true,
            .Expected = MakeOrQuery({
                MakeLeaf("abc"), MakeLeaf("abC"), MakeLeaf("aBc"), MakeLeaf("aBC"),
                MakeLeaf("Abc"), MakeLeaf("AbC"), MakeLeaf("ABc"), MakeLeaf("ABC"),
            }),
        },
        {
            .Pattern = "kat",
            .IgnoreCase = true,
            .Expected = MakeOrQuery({
                MakeLiteralQuery("kat"), MakeLiteralQuery("kaT"), MakeLiteralQuery("kAt"), MakeLiteralQuery("kAT"),
                MakeLiteralQuery("Kat"), MakeLiteralQuery("KaT"), MakeLiteralQuery("KAt"), MakeLiteralQuery("KAT"),
                MakeLiteralQuery("\xE2\x84\xAA" "at"), MakeLiteralQuery("\xE2\x84\xAA" "aT"),
                MakeLiteralQuery("\xE2\x84\xAA" "At"), MakeLiteralQuery("\xE2\x84\xAA" "AT"),
            }),
        },
        {.Pattern = "[Kk]at", .Expected = MakeOrQuery({MakeLiteralQuery("Kat"), MakeLiteralQuery("kat")})},
        {
            .Pattern = "\xE6\x97\xA5\xE6\x9C\xAC",
            .IgnoreCase = true,
            .Expected = MakeLiteralQuery("\xE6\x97\xA5\xE6\x9C\xAC"),
        },
        {.Pattern = "(abc)?def", .Expected = MakeOrQuery({MakeLiteralQuery("abcdef"), MakeLeaf("def")})},
        {.Pattern = "x{0,3}abc", .Expected = MakeLeaf("abc")},
    };
    for (const auto& shapeCase : cases) {
        EXPECT_EQ(shapeCase.Expected, Analyze(shapeCase.Pattern, shapeCase.Literal, shapeCase.IgnoreCase))
            << "Pattern: " << shapeCase.Pattern
            << ", Fixed: " << shapeCase.Literal
            << ", IgnoreCase: " << shapeCase.IgnoreCase;
    }
}

TEST(TTrigramQueryTest, BuildsOrOverMatchPatterns)
{
    EXPECT_EQ(TTrigramQuery{}, BuildQuery(TLineMatcher({.IncludePatterns = {"abc", "x"}})));
    EXPECT_EQ(MakeOrQuery({MakeLeaf("abc"), MakeLeaf("def")}), BuildQuery(TLineMatcher({.IncludePatterns = {"abc", "def"}})));
    EXPECT_EQ(TTrigramQuery{}, BuildQuery(TLineMatcher({})));
}

TEST(TTrigramQueryTest, GivesAllWhenPatternsHaveMoreTrigramsThanLimit)
{
    TLineMatcher matcher({.IncludePatterns = {"abcd", "bcde"}});

    EXPECT_EQ(
        MakeOrQuery({MakeAndQuery({MakeLeaf("abc"), MakeLeaf("bcd")}), MakeAndQuery({MakeLeaf("bcd"), MakeLeaf("cde")})}),
        BuildTrigramQuery(matcher, /*maxTrigramCount*/ 4));
    EXPECT_EQ(TTrigramQuery{}, BuildTrigramQuery(matcher, /*maxTrigramCount*/ 3));

    TLineMatcher caselessMatcher({.IncludePatterns = {"(?i)abcdefgh"}});
    EXPECT_NE(TTrigramQuery{}, BuildTrigramQuery(caselessMatcher, /*maxTrigramCount*/ 640));
    EXPECT_EQ(TTrigramQuery{}, BuildTrigramQuery(caselessMatcher, /*maxTrigramCount*/ 639));
}

TEST(TTrigramQueryTest, DropsLiteralsPastTrigramLimit)
{
    EXPECT_EQ(
        MakeAndQuery({MakeLeaf("abc"), MakeLeaf("bcd"), MakeLeaf("cde")}),
        BuildTrigramQuery(TLineMatcher({.IncludePatterns = {"abcde.*fghij"}}), /*maxTrigramCount*/ 3));
}

TEST(TTrigramQueryTest, CountsOnlyTrigramsOfBuiltQuery)
{
    auto needle = MakeAndQuery({MakeLeaf("nee"), MakeLeaf("eed"), MakeLeaf("edl"), MakeLeaf("dle")});
    for (const auto& pattern : {"(?i:abcdefghijklmnop)?needle", "(?:(?i)abcdefghijklmnop|.)needle"}) {
        EXPECT_EQ(needle, BuildTrigramQuery(TLineMatcher({.IncludePatterns = {pattern}}), /*maxTrigramCount*/ 640)) << pattern;
    }
}

void* ExpectAllQueryOfDeepPattern(void* data)
{
    const auto& pattern = *static_cast<const std::string*>(data);
    EXPECT_EQ(TTrigramQuery{}, BuildQuery(TLineMatcher({.IncludePatterns = {pattern}})));
    return nullptr;
}

TEST(TTrigramQueryTest, DeeplyNestedPatternsGiveAllOnSmallStack)
{
    auto nest = [] (int depth) {
        return Repeat("(", depth) + "abc" + Repeat(")", depth);
    };
    EXPECT_EQ(MakeLeaf("abc"), Analyze(nest(MaxExpansionDepth), /*fixed*/ false, /*ignoreCase*/ false));
    EXPECT_EQ(TTrigramQuery{}, Analyze(nest(MaxExpansionDepth + 1), /*fixed*/ false, /*ignoreCase*/ false));

    std::vector<std::string> patterns = {
        Repeat("(", 2000) + "abc" + Repeat(")", 2000),
        Repeat("x(", 1500) + "zzz" + Repeat("|yyy)", 1500),
        Repeat("x(", 5000) + "zzz" + Repeat("|y)", 5000),
    };
    for (auto& pattern : patterns) {
        TThread thread(TThread::TParams(ExpectAllQueryOfDeepPattern, &pattern).SetStackSize(256_KB));
        thread.Start();
        thread.Join();
    }
}

template <class TLeaf>
class TQueryCompositionTest
    : public ::testing::Test
{ };

using TLeafTypes = ::testing::Types<TTrigramLeaf, TPositionLeaf>;
TYPED_TEST_SUITE(TQueryCompositionTest, TLeafTypes);

TYPED_TEST(TQueryCompositionTest, Normalizes)
{
    using TQuery = TQueryTree<TypeParam>;
    TQuery all;
    TQuery none{.Node = TNoneQuery{}};
    TQuery first{.Node = TypeParam{1}};
    TQuery second{.Node = TypeParam{2}};
    EXPECT_EQ(first, MakeAndQuery<TypeParam>({all, first}));
    EXPECT_EQ(none, MakeAndQuery<TypeParam>({none, first}));
    EXPECT_EQ(all, MakeOrQuery<TypeParam>({all, first}));
    EXPECT_EQ(first, MakeOrQuery<TypeParam>({none, first}));
    EXPECT_EQ(none, MakeOrQuery<TypeParam>({}));
    EXPECT_EQ(all, MakeAndQuery<TypeParam>({}));
    EXPECT_EQ(first, MakeOrQuery<TypeParam>({first, first}));

    TQuery sortedAnd{.Node = TAndQuery<TypeParam>{.Children = {first, second}}};
    EXPECT_EQ(sortedAnd, MakeAndQuery<TypeParam>({second, MakeAndQuery<TypeParam>({first, second})}));
    TQuery nestedOr{.Node = TOrQuery<TypeParam>{.Children = {first, sortedAnd}}};
    EXPECT_EQ(nestedOr, MakeOrQuery<TypeParam>({MakeAndQuery<TypeParam>({second, first}), first}));
}

constexpr int BindIndexedTrigramCount = 3;

TBoundQuery Bind(const TTrigramQuery& query)
{
    std::vector<TTrigram> chunkTrigrams = {
        PackTrigram("aaa"),
        PackTrigram("bbb"),
        PackTrigram("ccc"),
        PackTrigram("ddd"),
    };
    return BindQuery(query, chunkTrigrams, BindIndexedTrigramCount);
}

TBoundQuery MakeBoundLeaf(int position)
{
    return {.Node = TPositionLeaf{.Position = position}};
}

struct TBindCase
{
    std::string Name;
    TTrigramQuery Query;
    TBoundQuery Expected;
};

TEST(TBindQueryTest, BindsQueryToChunk)
{
    auto aaa = MakeLeaf("aaa");
    auto bbb = MakeLeaf("bbb");
    auto ccc = MakeLeaf("ccc");
    auto unindexed = MakeLeaf("ddd");
    auto absent = MakeLeaf("zzz");
    TBoundQuery all;
    TBoundQuery none{.Node = TNoneQuery{}};
    std::vector<TBindCase> cases = {
        {.Name = "absent", .Query = absent, .Expected = none},
        {.Name = "unindexed", .Query = unindexed, .Expected = all},
        {.Name = "present", .Query = bbb, .Expected = MakeBoundLeaf(1)},
        {.Name = "first position", .Query = aaa, .Expected = MakeBoundLeaf(0)},
        {.Name = "last indexed position", .Query = ccc, .Expected = MakeBoundLeaf(BindIndexedTrigramCount - 1)},
        {.Name = "and with absent", .Query = MakeAndQuery({bbb, absent}), .Expected = none},
        {.Name = "or with absent", .Query = MakeOrQuery({bbb, absent}), .Expected = MakeBoundLeaf(1)},
        {.Name = "and with unindexed", .Query = MakeAndQuery({aaa, unindexed}), .Expected = MakeBoundLeaf(0)},
        {.Name = "or with unindexed", .Query = MakeOrQuery({aaa, unindexed}), .Expected = all},
        {
            .Name = "shared trigram",
            .Query = MakeOrQuery({MakeAndQuery({aaa, bbb}), MakeAndQuery({aaa, ccc})}),
            .Expected = MakeOrQuery<TPositionLeaf>({
                MakeAndQuery<TPositionLeaf>({MakeBoundLeaf(0), MakeBoundLeaf(1)}),
                MakeAndQuery<TPositionLeaf>({MakeBoundLeaf(0), MakeBoundLeaf(2)}),
            }),
        },
        {.Name = "shared trigram beside unindexed", .Query = MakeOrQuery({MakeAndQuery({aaa, unindexed}), aaa}), .Expected = MakeBoundLeaf(0)},
        {.Name = "all", .Query = TTrigramQuery{}, .Expected = all},
        {.Name = "none", .Query = TTrigramQuery{.Node = TNoneQuery{}}, .Expected = none},
    };
    for (const auto& bindCase : cases) {
        EXPECT_EQ(bindCase.Expected, Bind(bindCase.Query)) << bindCase.Name;
    }
}

TEST(TTrigramQueryTest, PacksTrigramLikeIndex)
{
    const char* text = "\xFF\x80" "a";
    EXPECT_EQ(0x6180FFu, PackTrigram(text));
    EXPECT_EQ(ReadTrigram(text), PackTrigram(text));
}

TEST(TTrigramQueryTest, AdmitsEveryMatchOfRandomPatterns)
{
    std::mt19937 random(2026);
    TSoundnessStats stats;
    for (int iteration = 0; iteration < RandomPatternCount; ++iteration) {
        auto pattern = MakeRandomRegex(random() % 4, &random);
        for (auto [fixed, ignoreCase] : {std::pair(false, false), std::pair(true, false), std::pair(false, true), std::pair(true, true)}) {
            TQuery spec{.IncludePatterns = {pattern}, .Literal = fixed, .IgnoreCase = ignoreCase};
            std::optional<TLineMatcher> matcher;
            try {
                matcher.emplace(spec);
            } catch (const std::exception&) {
                continue;
            }
            auto query = BuildQuery(*matcher);
            auto unadmitted = FindUnadmittedMatch(*matcher, query, spec, &random, &stats);
            ASSERT_FALSE(unadmitted.has_value())
                << "Pattern: " << pattern
                << ", Fixed: " << fixed
                << ", IgnoreCase: " << ignoreCase
                << ", Line: " << *unadmitted
                << ", Query: " << ::testing::PrintToString(query);
        }
    }
    EXPECT_GT(stats.RestrictedMatchCount, 100'000) << "Matches: " << stats.MatchCount;
}

////////////////////////////////////////////////////////////////////////////////

} // namespace
} // namespace NYT::NTrigrep::NIndex
