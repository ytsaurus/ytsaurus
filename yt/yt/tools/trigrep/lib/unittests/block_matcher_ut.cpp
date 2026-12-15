#include <yt/yt/core/test_framework/framework.h>

#include <yt/yt/tools/trigrep/lib/query.h>

#include <yt/yt/tools/trigrep/lib/matcher/block_matcher.h>
#include <yt/yt/tools/trigrep/lib/matcher/line_matcher.h>

#include <yt/yt/tools/trigrep/lib/unittests/lib/random_text.h>

#include <library/cpp/yt/string/format.h>

#include <util/generic/size_literals.h>

#include <util/system/cpu_id.h>
#include <util/system/thread.h>

#include <algorithm>
#include <random>
#include <thread>
#include <tuple>

namespace NYT::NTrigrep::NMatcher {

using namespace NTrigrep::NTesting;

////////////////////////////////////////////////////////////////////////////////

void PrintTo(const TLineRange& range, std::ostream* os)
{
    *os << "[" << range.Begin << ", " << range.End << ")";
}

////////////////////////////////////////////////////////////////////////////////

namespace {

////////////////////////////////////////////////////////////////////////////////

const std::vector<std::string> Words = {
    "Job", "started", "finished", "JobId:", "OperationId:", "error", "warning", "Timeout", "TIMEOUT",
    "timeout", "Node", "user", "slots", "were", "disabled", "colour", "color", "SchedulerManager",
    "Path:", "//tmp/abc", "123ms", "done", "fail", "kelvin", "KELVIN", "\xE2\x84\xAA" "elvin",
    "\xC5\xBF" "low", "slow", "E", "A", "D", "Operation", "1a2b", "x", "foo", "a.b*c", "ab",
    "\xE2\x84\xAA" "afka", "kafka",
};

const std::vector<std::string> NineFixedWords = {
    "JobId:", "OperationId:", "Path:", "Error", "TxId:", "ChunkId:", "NodeId:", "CellId:", "User:",
};

std::string MakeLogText(int seed, int lineCount)
{
    std::mt19937 random(seed);
    std::string text;
    for (int index = 0; index < lineCount; ++index) {
        text += Format("2026-11-02 19:00:00.%v\t%v\tCategory\t", 100'000 + random() % 900'000, random() % 2 ? "D" : "I");
        int wordCount = random() % 12;
        for (int word = 0; word < wordCount; ++word) {
            if (word > 0) {
                text += ' ';
            }
            text += Words[random() % Words.size()];
        }
        if (random() % 97 == 0) {
            text += std::string(300, 'z');
        }
        text += '\n';
        if (random() % 50 == 0) {
            text += '\n';
        }
    }

    return text;
}

std::vector<TLineRange> MatchLinesOneByOne(
    const TLineMatcher& lineMatcher,
    TStringBuf text)
{
    std::vector<TLineRange> lines;
    i64 begin = 0;
    while (begin < std::ssize(text)) {
        auto newline = text.find('\n', begin);
        i64 end = newline == TStringBuf::npos ? std::ssize(text) : static_cast<i64>(newline);
        if (lineMatcher.Matches(text.SubStr(begin, end - begin))) {
            lines.push_back({static_cast<i32>(begin), static_cast<i32>(end)});
        }
        begin = end + 1;
    }
    return lines;
}

std::vector<TLineRange> MatchLines(
    const IBlockMatcher& matcher,
    TStringBuf text)
{
    std::vector<TLineRange> lines;
    matcher.FindMatchingLines(text, &lines);
    return lines;
}

bool HoldsFoldingRune(TStringBuf text, const TLineRange& line)
{
    auto content = text.SubStr(line.Begin, line.End - line.Begin);
    return content.Contains("\xE2\x84\xAA") || content.Contains("\xC5\xBF");
}

::testing::AssertionResult MatchesLikeOneByOne(const IBlockMatcher& matcher, TStringBuf text)
{
    auto expected = MatchLinesOneByOne(matcher.GetLineMatcher(), text);
    auto actual = MatchLines(matcher, text);
    auto precedes = [] (const TLineRange& left, const TLineRange& right) {
        return std::tie(left.Begin, left.End) < std::tie(right.Begin, right.End);
    };
    bool foundOnlyMatches = std::ranges::includes(expected, actual, precedes);
    bool mayMissRuneLines = matcher.GetMode() == EBlockMatcherMode::Atoms;
    auto withoutRuneLines = [&] (std::vector<TLineRange> lines) {
        if (mayMissRuneLines) {
            std::erase_if(lines, [&] (const TLineRange& line) { return HoldsFoldingRune(text, line); });
        }
        return lines;
    };
    if (foundOnlyMatches && withoutRuneLines(expected) == withoutRuneLines(actual)) {
        return ::testing::AssertionSuccess();
    }
    return ::testing::AssertionFailure()
        << "Expected: " << ::testing::PrintToString(expected)
        << ", Actual: " << ::testing::PrintToString(actual);
}

void ExpectLikeOneByOne(const TQuery& spec, const TBlockMatcherOptions& options, TStringBuf text)
{
    auto matcher = CreateBlockMatcher(spec, options);
    EXPECT_TRUE(MatchesLikeOneByOne(*matcher, text))
        << "Patterns: " << Format("%v", spec.IncludePatterns)
        << ", Fixed: " << spec.Literal
        << ", IgnoreCase: " << spec.IgnoreCase
        << ", Mode: " << Format("%v", matcher->GetMode())
        << ", TextSize: " << text.size();
}

TEST(TBlockMatcherTest, EmptyMatchListAcceptsEveryLine)
{
    auto matcher = CreateBlockMatcher(TQuery{});
    EXPECT_EQ(EBlockMatcherMode::All, matcher->GetMode());
    std::vector<TLineRange> expected = {{0, 1}, {2, 2}, {3, 5}};
    EXPECT_EQ(expected, MatchLines(*matcher, "a\n\nbc"));
    EXPECT_EQ((std::vector<TLineRange>{{0, 1}}), MatchLines(*matcher, "a\n"));
    EXPECT_TRUE(MatchLines(*matcher, "").empty());
}

TEST(TBlockMatcherTest, KeepsLastLineWithoutNewline)
{
    auto matcher = CreateBlockMatcher(TQuery{.IncludePatterns = {"b+"}});
    EXPECT_EQ((std::vector<TLineRange>{{2, 4}}), MatchLines(*matcher, "a\nbb"));
}

TEST(TBlockMatcherTest, FindsMatchingLinesUntilCountReached)
{
    std::string text;
    for (int index = 0; std::ssize(text) < 3_MBs; ++index) {
        text += Format("line %v %v\n", index, index % 10 == 0 ? "alpha" : "beta");
    }
    auto matcher = CreateBlockMatcher(TQuery{.IncludePatterns = {"alpha"}});
    auto allMatches = MatchLines(*matcher, text);

    std::vector<TLineRange> matches;
    EXPECT_EQ(matcher->FindMatchingLinesUntil(text, std::ssize(allMatches) + 1, &matches), std::ssize(text));
    EXPECT_EQ(matches, allMatches);

    matches.clear();
    auto end = matcher->FindMatchingLinesUntil(text, /*minMatchCount*/ 1, &matches);
    ASSERT_GE(end, 1_MBs);
    ASSERT_LT(end, std::ssize(text));
    EXPECT_EQ(text[end - 1], '\n');
    EXPECT_EQ(matches, MatchLines(*matcher, TStringBuf(text).substr(0, end)));

    matches.clear();
    EXPECT_EQ(matcher->FindMatchingLinesUntil("", /*minMatchCount*/ 1, &matches), 0);
    EXPECT_TRUE(matches.empty());
}

struct TModeCase
{
    TQuery Spec;
    EBlockMatcherMode Mode = EBlockMatcherMode::All;
    std::vector<std::string> Needles;
    bool ConfirmsCandidates = false;
};

TEST(TBlockMatcherTest, ChoosesModeAndNeedles)
{
    std::vector<TModeCase> cases = {
        {{.IncludePatterns = {}}, EBlockMatcherMode::All, {}},
        {{.IncludePatterns = {"JobId:", "OperationId:"}, .Literal = true}, EBlockMatcherMode::Literals, {"JobId:", "OperationId:"}},
        {{.IncludePatterns = {"jobid:"}, .Literal = true, .IgnoreCase = true}, EBlockMatcherMode::Atoms, {"jobid:"}},
        {{.IncludePatterns = {"Job (started|finished)"}}, EBlockMatcherMode::Literals, {"Job finished", "Job started"}},
        {{.IncludePatterns = {"colou?r"}}, EBlockMatcherMode::Literals, {"color", "colour"}},
        {{.IncludePatterns = {"ab"}}, EBlockMatcherMode::Literals, {"ab"}},
        {.Spec = {.IncludePatterns = {"Operation [0-9]+"}}, .Mode = EBlockMatcherMode::Atoms, .Needles = {"operation "}, .ConfirmsCandidates = true},
        {{.IncludePatterns = {"(?i)timeout"}}, EBlockMatcherMode::Atoms, {"timeout"}},
        {{.IncludePatterns = {"(?i)job (started|finished)"}}, EBlockMatcherMode::Atoms, {"job finished", "job started"}},
        {{.IncludePatterns = {"(?i)[k]afka|slow"}}, EBlockMatcherMode::Atoms, {"kafka", "slow"}},
        {.Spec = {.IncludePatterns = {"[a-z][a-z]abc"}}, .Mode = EBlockMatcherMode::Atoms, .Needles = {"abc"}, .ConfirmsCandidates = true},
        {{.IncludePatterns = {"\\d+ms"}}, EBlockMatcherMode::Lines, {}},
        {{.IncludePatterns = {".*"}}, EBlockMatcherMode::Lines, {}},
        {.Spec = {.IncludePatterns = {"\\Afoo"}}, .Mode = EBlockMatcherMode::Atoms, .Needles = {"foo"}, .ConfirmsCandidates = true},
        {
            .Spec = {.IncludePatterns = {"(alpha|bravo|charlie|delta|echo|foxtrot|golf|hotel|india).*foo"}},
            .Mode = EBlockMatcherMode::Atoms,
            .Needles = {"foo"},
            .ConfirmsCandidates = true,
        },
        {{.IncludePatterns = {"\xD0\xBE\xD1\x88\xD0\xB8\xD0\xB1\xD0\xBA\xD0\xB0.*foo"}}, EBlockMatcherMode::Lines, {}},
        {{.IncludePatterns = {"[x\\x{451}].*foo"}}, EBlockMatcherMode::Lines, {}},
        {{.IncludePatterns = {"\\x{451}.*foo"}}, EBlockMatcherMode::Lines, {}},
        {{.IncludePatterns = {"a", "b", "c", "d", "e", "f", "g", "h", "i"}, .Literal = true}, EBlockMatcherMode::Lines, {}},
        {
            {.IncludePatterns = NineFixedWords, .Literal = true},
            EBlockMatcherMode::Literals,
            {"CellId:", "ChunkId:", "Error", "JobId:", "NodeId:", "OperationId:", "Path:", "TxId:", "User:"},
        },
        {{.IncludePatterns = {"\xE2\x84\xAA" "afka", "x\ny"}, .Literal = true}, EBlockMatcherMode::Lines, {}},
        {{.IncludePatterns = {"[\\x{212A}x]afka"}}, EBlockMatcherMode::Lines, {}},
        {{.IncludePatterns = {"[abcdefghi\\x{212A}]afka"}}, EBlockMatcherMode::Lines, {}},
        {{.IncludePatterns = {"[Kk\\x{17F}]afka"}}, EBlockMatcherMode::Lines, {}},
        {.Spec = {.IncludePatterns = {"[abcdefghij\\x{212A}]afka"}}, .Mode = EBlockMatcherMode::Atoms, .Needles = {"afka"}, .ConfirmsCandidates = true},
        {.Spec = {.IncludePatterns = {"[^ ]+ kafka"}}, .Mode = EBlockMatcherMode::Atoms, .Needles = {" kafka"}, .ConfirmsCandidates = true},
        {
            {.IncludePatterns = {"\xE2\x84\xAA" "afka", "\xC5\xBF" "low"}, .Literal = true},
            EBlockMatcherMode::Literals,
            {"\xE2\x84\xAA" "afka", "\xC5\xBF" "low"},
        },
        {{.IncludePatterns = {"([Kk]|x)afka"}}, EBlockMatcherMode::Lines, {}},
        {{.IncludePatterns = {"[Kk]afka"}}, EBlockMatcherMode::Literals, {"Kafka", "kafka"}},
    };
    for (const auto& modeCase : cases) {
        auto matcher = CreateBlockMatcher(modeCase.Spec);
        EXPECT_EQ(modeCase.Mode, matcher->GetMode()) << Format("%v", modeCase.Spec.IncludePatterns);
        EXPECT_EQ(modeCase.Needles, matcher->GetNeedles()) << Format("%v", modeCase.Spec.IncludePatterns);
        EXPECT_EQ(modeCase.ConfirmsCandidates, matcher->ConfirmsCandidates()) << Format("%v", modeCase.Spec.IncludePatterns);
    }
}

TEST(TBlockMatcherTest, UsesTeddyForSeveralAtomsWithAvx2)
{
    TQuery spec{.IncludePatterns = {"jobid:", "operationid:"}, .Literal = true, .IgnoreCase = true};
    auto matcher = CreateBlockMatcher(spec);
    EXPECT_EQ(EBlockMatcherMode::Atoms, matcher->GetMode());
    EXPECT_EQ(NX86::HaveAVX2(), matcher->UsesTeddy());
    EXPECT_FALSE(CreateBlockMatcher(spec, TBlockMatcherOptions{.UseAvx2 = false})->UsesTeddy());
    EXPECT_FALSE(CreateBlockMatcher(TQuery{.IncludePatterns = {"jobid:"}, .Literal = true, .IgnoreCase = true})->UsesTeddy());
}

TEST(TBlockMatcherTest, LearnsPlanFromLargeEnoughSample)
{
    TQuery spec{.IncludePatterns = {"JobId:", "OperationId:"}, .Literal = true};

    auto smallSample = CreateBlockMatcher(spec, TBlockMatcherOptions{.MinLearningSampleSize = 100});
    EXPECT_FALSE(smallSample->HasLearnedPlan());
    MatchLines(*smallSample, std::string(40, 'q'));
    EXPECT_FALSE(smallSample->HasLearnedPlan());
    MatchLines(*smallSample, std::string(40, 'q'));
    EXPECT_FALSE(smallSample->HasLearnedPlan());
    MatchLines(*smallSample, std::string(40, 'q'));
    EXPECT_TRUE(smallSample->HasLearnedPlan());

    auto defaultOptions = CreateBlockMatcher(spec);
    MatchLines(*defaultOptions, "\n");
    EXPECT_FALSE(defaultOptions->HasLearnedPlan());
    MatchLines(*defaultOptions, std::string(64_KB, 'q'));
    EXPECT_TRUE(defaultOptions->HasLearnedPlan());

    auto noMinimum = CreateBlockMatcher(spec, TBlockMatcherOptions{.MinLearningSampleSize = 0});
    MatchLines(*noMinimum, "");
    EXPECT_FALSE(noMinimum->HasLearnedPlan());
    MatchLines(*noMinimum, "q");
    EXPECT_TRUE(noMinimum->HasLearnedPlan());

    auto largeMinimum = CreateBlockMatcher(spec, TBlockMatcherOptions{.MinLearningSampleSize = 2_MBs});
    for (int index = 0; index < 3; ++index) {
        MatchLines(*largeMinimum, std::string(512_KB, 'q'));
        EXPECT_FALSE(largeMinimum->HasLearnedPlan());
    }
    MatchLines(*largeMinimum, std::string(512_KB, 'q'));
    EXPECT_TRUE(largeMinimum->HasLearnedPlan());

    for (const auto& specWithoutNeedles : std::vector<TQuery>{
        {.IncludePatterns = {}},
        {.IncludePatterns = {"\\d+ms"}},
    }) {
        auto matcher = CreateBlockMatcher(specWithoutNeedles, TBlockMatcherOptions{.MinLearningSampleSize = 0});
        EXPECT_TRUE(matcher->GetNeedles().empty());
        MatchLines(*matcher, std::string(1_KB, 'q'));
        EXPECT_FALSE(matcher->HasLearnedPlan()) << Format("%v", specWithoutNeedles.IncludePatterns);
    }
}

TEST(TBlockMatcherTest, MatchesTheSameBeforeAndAfterLearning)
{
    auto smallText = "JobId: 1\nOperationId: 2\n" + MakeLogText(/*seed*/ 20, /*lineCount*/ 20);
    auto largeText = "JobId: 3\nOperationId: 4\n" + MakeLogText(/*seed*/ 21, /*lineCount*/ 2000);
    for (bool useAvx2 : {false, true}) {
        for (const auto& spec : std::vector<TQuery>{
            {.IncludePatterns = {"JobId:"}, .Literal = true},
            {.IncludePatterns = {"JobId:", "OperationId:"}, .Literal = true},
            {.IncludePatterns = {"jobid:"}, .Literal = true, .IgnoreCase = true},
            {.IncludePatterns = {"jobid:", "operationid:"}, .Literal = true, .IgnoreCase = true},
        }) {
            auto matcher = CreateBlockMatcher(
                spec,
                TBlockMatcherOptions{.UseAvx2 = useAvx2, .MinLearningSampleSize = std::ssize(smallText) + 1});
            auto context = Format("Patterns: %v, UseAvx2: %v", spec.IncludePatterns, useAvx2);
            EXPECT_TRUE(MatchesLikeOneByOne(*matcher, smallText)) << context;
            EXPECT_FALSE(matcher->HasLearnedPlan()) << context;
            EXPECT_TRUE(MatchesLikeOneByOne(*matcher, largeText)) << context;
            EXPECT_TRUE(matcher->HasLearnedPlan()) << context;
        }
    }
}

TEST(TBlockMatcherTest, RandomPatternsMatchLikeLineByLine)
{
    constexpr int IterationCount = 8000;
    std::mt19937 random(12345);
    for (int iteration = 0; iteration < IterationCount; ++iteration) {
        TQuery spec;
        int patternCount = 1 + random() % 3;
        for (int index = 0; index < patternCount; ++index) {
            spec.IncludePatterns.push_back(MakeRandomRegex(random() % 4, &random));
        }
        spec.IgnoreCase = random() % 4 == 0;
        spec.Literal = random() % 6 == 0;
        auto text = MakeRandomText(random() % 3 == 0 ? 60 : 1500, &random);
        for (bool useAvx2 : {false, true}) {
            for (i64 minLearningSampleSize : {0_MBs, 1_MBs}) {
                auto matcher = CreateBlockMatcher(
                    spec,
                    TBlockMatcherOptions{.UseAvx2 = useAvx2, .MinLearningSampleSize = minLearningSampleSize});
                ASSERT_TRUE(MatchesLikeOneByOne(*matcher, text))
                    << "Patterns: " << Format("%v", spec.IncludePatterns)
                    << ", Fixed: " << spec.Literal
                    << ", IgnoreCase: " << spec.IgnoreCase
                    << ", UseAvx2: " << useAvx2
                    << ", MinLearningSampleSize: " << minLearningSampleSize
                    << ", Mode: " << Format("%v", matcher->GetMode())
                    << ", Needles: " << Format("%v", matcher->GetNeedles())
                    << ", Text: " << text;
            }
        }
    }
}

struct TDeepCase
{
    std::string Pattern;
    std::string Text;
};

void* MatchDeepCase(void* data)
{
    const auto& deepCase = *static_cast<const TDeepCase*>(data);
    auto matcher = CreateBlockMatcher(TQuery{.IncludePatterns = {deepCase.Pattern}});
    EXPECT_EQ(EBlockMatcherMode::Lines, matcher->GetMode());
    EXPECT_TRUE(MatchesLikeOneByOne(*matcher, deepCase.Text));
    return nullptr;
}

TEST(TBlockMatcherTest, DeeplyNestedPatternsMatchOnSmallStack)
{
    std::vector<TDeepCase> cases = {
        {.Pattern = Repeat("(", 2000) + "abc" + Repeat(")", 2000), .Text = MakeLogText(/*seed*/ 5, /*lineCount*/ 200) + "xx abc xx\n"},
        {.Pattern = Repeat("x(", 1500) + "zzz" + Repeat("|yyy)", 1500), .Text = MakeLogText(/*seed*/ 6, /*lineCount*/ 200) + "ab xxyyy cd\nyyy\n"},
        {.Pattern = Repeat("x(", 5000) + "zzz" + Repeat("|y)", 5000), .Text = MakeLogText(/*seed*/ 7, /*lineCount*/ 200) + "xxy\n"},
    };
    for (auto& deepCase : cases) {
        TThread thread(TThread::TParams(MatchDeepCase, &deepCase).SetStackSize(256_KB));
        thread.Start();
        thread.Join();
    }
}

const std::vector<TQuery> MatcherCases = {
    {.IncludePatterns = {}},
    {.IncludePatterns = {"JobId:"}, .Literal = true},
    {.IncludePatterns = {"JobId:", "OperationId:"}, .Literal = true},
    {.IncludePatterns = NineFixedWords, .Literal = true},
    {.IncludePatterns = {"a.b*c"}, .Literal = true},
    {.IncludePatterns = {"ab"}, .Literal = true},
    {.IncludePatterns = {"x"}, .Literal = true},
    {.IncludePatterns = {""}, .Literal = true},
    {.IncludePatterns = {"jobid:"}, .Literal = true, .IgnoreCase = true},
    {.IncludePatterns = {"Node user slots were disabled"}},
    {.IncludePatterns = {"Job (started|finished)"}},
    {.IncludePatterns = {"colou?r"}},
    {.IncludePatterns = {"[[:space:]](E|A)[[:space:]]"}},
    {.IncludePatterns = {"Operation [0-9a-f]+"}},
    {.IncludePatterns = {"error|warning"}},
    {.IncludePatterns = {"(?i)timeout"}},
    {.IncludePatterns = {"timeout"}, .IgnoreCase = true},
    {.IncludePatterns = {"kelvin"}, .IgnoreCase = true},
    {.IncludePatterns = {"slow"}, .IgnoreCase = true},
    {.IncludePatterns = {"(?i)\\x{17F}low"}},
    {.IncludePatterns = {"(?i)job (started|finished)"}},
    {.IncludePatterns = {"(?i)k(afka|elvin)|slow"}},
    {.IncludePatterns = {"(?i)[k]afka", "1A2B"}},
    {.IncludePatterns = {"job[^\\x00-\\x{10FFFF}]"}, .IgnoreCase = true},
    {.IncludePatterns = {"\\d+ms"}},
    {.IncludePatterns = {".*"}},
    {.IncludePatterns = {"^2026-11-02"}},
    {.IncludePatterns = {"done$"}},
    {.IncludePatterns = {"\\Afoo"}},
    {.IncludePatterns = {"x\\z"}},
    {.IncludePatterns = {"(?-i:Job)"}, .IgnoreCase = true},
    {.IncludePatterns = {"[A-Z][a-z]+Manager"}},
    {.IncludePatterns = {"Path: //tmp/[a-z]+"}},
    {.IncludePatterns = {"\\bfail"}},
    {.IncludePatterns = {"Job", "error", "colou?r"}},
    {.IncludePatterns = {"zzzzzzzzzz"}},
    {.IncludePatterns = {"ab"}},
    {.IncludePatterns = {"\xE2\x84\xAA" "afka", "x\ny"}, .Literal = true},
    {.IncludePatterns = {"\xE2\x84\xAA" "afka"}, .Literal = true},
    {.IncludePatterns = {"\xE2\x84\xAA" "afka", "\xC5\xBF" "low"}, .Literal = true},
    {.IncludePatterns = {"(?i)ab"}},
    {.IncludePatterns = {"^Job started"}},
    {.IncludePatterns = {"x\n2026"}, .Literal = true},
    {.IncludePatterns = {"([Kk]|x)afka"}},
    {.IncludePatterns = {"([Ss]|z)low"}},
    {.IncludePatterns = {"\\AJob"}},
    {.IncludePatterns = {"finished\\z"}},
    {.IncludePatterns = {"(?i)job(?-i:Id):"}},
    {.IncludePatterns = {"(?-s:a.b)"}},
    {.IncludePatterns = {"\\\\Afoo"}},
};

TEST(TBlockMatcherTest, MatchesLikeLineByLine)
{
    std::vector<std::string> texts = {
        "Job started\nfoo\n\\Afoo\nNode user slots were disabled\n" + MakeLogText(/*seed*/ 2, /*lineCount*/ 300),
        MakeLogText(/*seed*/ 3, /*lineCount*/ 15'000),
    };
    auto cut = MakeLogText(/*seed*/ 4, /*lineCount*/ 300);
    cut.resize(cut.size() - 7);
    texts.push_back(std::move(cut));
    for (bool useAvx2 : {false, true}) {
        for (const auto& spec : MatcherCases) {
            for (const auto& text : texts) {
                ExpectLikeOneByOne(spec, {.UseAvx2 = useAvx2}, text);
            }
        }
    }
}

TEST(TBlockMatcherTest, FindsMatchesAtBlockEdges)
{
    struct TEdgeCase
    {
        std::string First;
        std::string Second;
        std::vector<TQuery> Cases;
    };
    std::vector<TEdgeCase> edgeCases = {
        {
            .First = "JobId:\nqq\nq",
            .Second = "OperationId:",
            .Cases = {
                {.IncludePatterns = {"JobId:", "OperationId:"}, .Literal = true},
                {.IncludePatterns = {"OperationId:"}, .Literal = true},
                {.IncludePatterns = {"jobid:", "operationid:"}, .Literal = true, .IgnoreCase = true},
                {.IncludePatterns = {"operationid:"}, .Literal = true, .IgnoreCase = true},
            },
        },
        {
            .First = "\xE2\x84\xAA" "afka\nqq kafka\n",
            .Second = "\xC5\xBF" "low",
            .Cases = {
                {.IncludePatterns = {"\xE2\x84\xAA" "afka", "\xC5\xBF" "low"}, .Literal = true},
                {.IncludePatterns = {"\xC5\xBF" "low"}, .Literal = true},
            },
        },
    };
    for (bool useAvx2 : {false, true}) {
        for (const auto& edgeCase : edgeCases) {
            for (int padding = 0; padding < 70; ++padding) {
                auto text = std::string(padding, 'q') + edgeCase.First + std::string(padding, 'q') + edgeCase.Second;
                for (const auto& spec : edgeCase.Cases) {
                    ExpectLikeOneByOne(spec, {.UseAvx2 = useAvx2}, text);
                }
            }
        }
    }
}

TEST(TBlockMatcherTest, CaseInsensitiveKAndSSkipFoldingRunes)
{
    TStringBuf text = "\xE2\x84\xAA" "afka\nkafka\nKAFKA\n\xC5\xBF" "low\nslow\n\xE2\x84\xAA" "afka kafka\n";
    std::vector<TLineRange> expected = {{8, 13}, {14, 19}, {26, 30}, {31, 44}};
    for (bool useAvx2 : {false, true}) {
        for (const auto& spec : std::vector<TQuery>{
            {.IncludePatterns = {"kafka", "slow"}, .IgnoreCase = true},
            {.IncludePatterns = {"(?i)kafka|slow"}},
        }) {
            auto matcher = CreateBlockMatcher(spec, TBlockMatcherOptions{.UseAvx2 = useAvx2});
            EXPECT_EQ(expected, MatchLines(*matcher, text)) << Format("%v", spec.IncludePatterns);
        }
    }
}

TEST(TBlockMatcherTest, FindsSpelledFoldingRunes)
{
    TStringBuf text = "\xE2\x84\xAA" "afka\nkafka\nKafka\nxafka\n\xC5\xBF" "low\nslow\n";
    for (bool useAvx2 : {false, true}) {
        for (const auto& spec : std::vector<TQuery>{
            {.IncludePatterns = {"\xE2\x84\xAA" "afka"}, .Literal = true},
            {.IncludePatterns = {"\xE2\x84\xAA" "afka", "x\ny"}, .Literal = true},
            {.IncludePatterns = {"[\\x{212A}x]afka"}},
            {.IncludePatterns = {"\\x{17F}low|kafka"}},
            {.IncludePatterns = {"([Kk]|x)afka"}},
            {.IncludePatterns = {"[Ss]low"}},
        }) {
            auto matcher = CreateBlockMatcher(spec, TBlockMatcherOptions{.UseAvx2 = useAvx2});
            EXPECT_EQ(MatchLinesOneByOne(matcher->GetLineMatcher(), text), MatchLines(*matcher, text)) << Format("%v", spec.IncludePatterns);
        }
    }
}

TEST(TBlockMatcherTest, TeddyBucketsHoldSeveralNeedles)
{
    std::mt19937 random(9);
    std::vector<std::string> pieces = {"abx", "ABX", "aBx", "Ab", "x", "1", ".", "K", "k", "\n", " "};
    std::string text;
    while (std::ssize(text) < 20'000) {
        text += PickPiece(pieces, &random);
    }
    for (const auto& spec : std::vector<TQuery>{
        {.IncludePatterns = {"(?i)abxabx"}},
        {.IncludePatterns = {"(a|b|x|1)(a|b|x|K)(a|b|1|\\.)"}},
    }) {
        auto matcher = CreateBlockMatcher(spec);
        EXPECT_EQ(EBlockMatcherMode::Literals, matcher->GetMode()) << Format("%v", spec.IncludePatterns);
        EXPECT_GT(std::ssize(matcher->GetNeedles()), 8) << Format("%v", spec.IncludePatterns);
        EXPECT_EQ(NX86::HaveAVX2(), matcher->UsesTeddy()) << Format("%v", spec.IncludePatterns);
        EXPECT_FALSE(CreateBlockMatcher(spec, TBlockMatcherOptions{.UseAvx2 = false})->UsesTeddy()) << Format("%v", spec.IncludePatterns);
        for (bool useAvx2 : {false, true}) {
            ExpectLikeOneByOne(spec, {.UseAvx2 = useAvx2}, text);
        }
    }
}

TEST(TBlockMatcherTest, SearchesConcurrently)
{
    auto matcher = CreateBlockMatcher(TQuery{.IncludePatterns = {"Job (started|finished)", "colou?r"}});
    EXPECT_EQ(EBlockMatcherMode::Literals, matcher->GetMode());
    std::vector<std::string> texts;
    for (int index = 0; index < 4; ++index) {
        texts.push_back(MakeLogText(/*seed*/ 10 + index, /*lineCount*/ 20'000));
    }
    std::vector<std::vector<TLineRange>> results(texts.size());
    std::vector<std::thread> threads;
    for (int index = 0; index < std::ssize(texts); ++index) {
        threads.emplace_back([&, index] {
            results[index] = MatchLines(*matcher, texts[index]);
        });
    }
    for (auto& thread : threads) {
        thread.join();
    }
    for (int index = 0; index < std::ssize(texts); ++index) {
        EXPECT_EQ(MatchLinesOneByOne(matcher->GetLineMatcher(), texts[index]), results[index]);
    }
}

////////////////////////////////////////////////////////////////////////////////

} // namespace
} // namespace NYT::NTrigrep::NMatcher
