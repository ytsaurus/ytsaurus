#include <yt/yt/tools/trigrep/lib/unittests/lib/line_sink.h>
#include <yt/yt/tools/trigrep/lib/unittests/lib/reference_line_filter.h>

#include <yt/yt/tools/trigrep/lib/query.h>

#include <yt/yt/tools/trigrep/lib/matcher/block_matcher.h>
#include <yt/yt/tools/trigrep/lib/matcher/match_writer.h>

#include <yt/yt/core/test_framework/framework.h>

#include <library/cpp/yt/string/format.h>

#include <util/datetime/base.h>

#include <util/generic/size_literals.h>

#include <algorithm>
#include <iterator>
#include <random>
#include <tuple>
#include <utility>

namespace NYT::NTrigrep::NMatcher {
namespace {

using namespace NTrigrep::NTesting;

////////////////////////////////////////////////////////////////////////////////

constexpr int ExpectedMaxContextLineCount = 1000;

struct TSearchSpec
{
    TQuery Query;
    TSearchOptions Options;
};

struct TTimeRange
{
    TInstant From;
    TInstant To;
};

const std::vector<std::string> Words = {"alpha", "beta", "gamma", "delta", "noise"};
const TInstant Base = TInstant::Seconds(1781848800);
const TTimeRange Window{.From = Base + TDuration::Seconds(3), .To = Base + TDuration::Seconds(6)};

bool IsInWindow(TStringBuf line, const TTimeRange& window)
{
    TInstant time;
    return TInstant::TryParseIso8601(line.NextTok('\t'), time) &&
        time >= window.From &&
        time <= window.To;
}

TLineFilter MakeWindowFilter(TTimeRange window)
{
    return [window] (TStringBuf line) {
        return IsInWindow(line, window);
    };
}

struct TTestFile
{
    std::vector<std::string> Lines;
    bool Failed = false;
};

struct TFilterRun
{
    std::vector<TWrite> Writes;
    std::vector<i64> MatchCounts;

    bool operator==(const TFilterRun& other) const = default;
};

std::vector<std::string> MakeLines(int count, int seed)
{
    std::mt19937 random(seed);
    std::vector<std::string> lines;
    for (int index = 0; index < count; ++index) {
        const auto& first = Words[random() % Words.size()];
        const auto& second = Words[random() % Words.size()];
        lines.push_back(Format("L%v %v %v", index, first, second));
    }
    return lines;
}

std::vector<std::string> MakeTimedLines(TInstant base, int count, int seed)
{
    std::mt19937 random(seed);
    std::vector<std::string> lines;
    for (int index = 0; index < count; ++index) {
        const auto& first = Words[random() % Words.size()];
        const auto& second = Words[random() % Words.size()];
        if (random() % 5 == 0) {
            lines.push_back(Format("L%v %v %v", index, first, second));
        } else {
            auto time = base + TDuration::MilliSeconds(random() % 10'000);
            lines.push_back(Format("%v\tD\tCat\tL%v %v %v", time.ToString(), index, first, second));
        }
    }
    return lines;
}

std::vector<TSearchSpec> MakeSpecs()
{
    std::vector<TSearchSpec> matches = {
        {},
        {.Query = {.IncludePatterns = {"alpha"}}},
        {.Query = {.IncludePatterns = {"alpha", "gamma"}}},
        {.Query = {.IncludePatterns = {"L[0-9]*3 beta"}}},
        {.Query = {.IncludePatterns = {"\\d3 "}}},
        {.Query = {.IncludePatterns = {"ALPHA"}, .IgnoreCase = true}},
    };
    std::vector<TSearchSpec> specs;
    for (const auto& match : matches) {
        for (const auto& exclude : std::vector<std::vector<std::string>>{{}, {"noise"}, {"beta"}}) {
            for (int before : {0, 1, 3}) {
                for (int after : {0, 1, 3}) {
                    auto spec = match;
                    spec.Query.ExcludePatterns = exclude;
                    spec.Options.BeforeContextLineCount = before;
                    spec.Options.AfterContextLineCount = after;
                    specs.push_back(spec);
                }
            }
        }
    }
    return specs;
}

std::vector<std::vector<int>> MakeRandomCuts(
    const std::vector<TTestFile>& files,
    int oneIn,
    TNonNullPtr<std::mt19937> random)
{
    std::vector<std::vector<int>> cuts;
    for (const auto& file : files) {
        auto& fileCuts = cuts.emplace_back();
        for (int line = 0; line < std::ssize(file.Lines); ++line) {
            if ((*random)() % oneIn == 0) {
                fileCuts.push_back(line);
            }
        }
    }
    return cuts;
}

TFilterRun RunLineFilter(
    const TSearchSpec& spec,
    const std::vector<TTestFile>& files)
{
    TReferenceLineFilter filter(spec.Query, spec.Options);
    TRecordingSink sink;
    TFilterRun run;
    for (const auto& file : files) {
        for (const auto& line : file.Lines) {
            filter.ProcessLine(line + "\n", &sink);
        }
        if (file.Failed) {
            filter.ClearContext();
        }
        run.MatchCounts.push_back(filter.GetMatchCount());
    }
    run.Writes = std::move(sink.Writes);
    return run;
}

TFilterRun RunMatchWriter(
    const TSearchSpec& spec,
    const std::vector<TTestFile>& files,
    const std::vector<std::vector<int>>& cuts,
    std::optional<TTimeRange> window = {})
{
    auto matcher = CreateBlockMatcher(spec.Query);
    TRecordingSink sink;
    auto options = spec.Options;
    options.LineConsumer = sink.GetLineConsumer();
    if (window) {
        options.LineFilter = MakeWindowFilter(*window);
    }
    TMatchWriter writer(options, matcher);
    TFilterRun run;
    for (int fileIndex = 0; fileIndex < std::ssize(files); ++fileIndex) {
        const auto& lines = files[fileIndex].Lines;
        auto cutIt = cuts[fileIndex].begin();
        std::string block;
        for (int lineIndex = 0; lineIndex < std::ssize(lines); ++lineIndex) {
            if (cutIt != cuts[fileIndex].end() && *cutIt == lineIndex) {
                writer.WriteText(block);
                block.clear();
                ++cutIt;
            }
            block += lines[lineIndex];
            block += '\n';
        }
        writer.WriteText(block);
        if (files[fileIndex].Failed) {
            writer.ClearContext();
        }
        run.MatchCounts.push_back(sink.MatchCount);
    }
    run.Writes = std::move(sink.Writes);
    return run;
}

std::string DescribeSpec(const TSearchSpec& spec)
{
    return Format(
        "Match: %v, Exclude: %v, IgnoreCase: %v, Before: %v, After: %v",
        spec.Query.IncludePatterns,
        spec.Query.ExcludePatterns,
        spec.Query.IgnoreCase,
        spec.Options.BeforeContextLineCount,
        spec.Options.AfterContextLineCount);
}

::testing::AssertionResult MatchesLineFilter(
    const TSearchSpec& spec,
    const std::vector<TTestFile>& files,
    const std::vector<std::vector<int>>& cuts,
    const TFilterRun& expected,
    std::optional<TTimeRange> window = {})
{
    auto actual = RunMatchWriter(spec, files, cuts, window);
    if (actual == expected) {
        return ::testing::AssertionSuccess();
    }
    return ::testing::AssertionFailure()
        << DescribeSpec(spec) << ", Cuts: " << ::testing::PrintToString(cuts)
        << "\nExpected: " << ::testing::PrintToString(expected.Writes) << " " << ::testing::PrintToString(expected.MatchCounts)
        << "\nActual: " << ::testing::PrintToString(actual.Writes) << " " << ::testing::PrintToString(actual.MatchCounts);
}

TEST(TMatchWriterTest, SeparatesGroupsAcrossBlocks)
{
    TSearchSpec spec{
        .Query = {.IncludePatterns = {"L3", "L8"}},
        .Options = {.BeforeContextLineCount = 1, .AfterContextLineCount = 1},
    };
    auto matcher = CreateBlockMatcher(spec.Query);
    TRecordingSink sink;
    spec.Options.LineConsumer = sink.GetLineConsumer();
    TMatchWriter writer(spec.Options, matcher);
    writer.WriteText("L0\nL1\nL2\n");
    writer.WriteText("L3\nL4\nL5\nL6\n");
    writer.WriteText("L7\nL8\nL9\n");

    EXPECT_EQ(sink.Writes, (std::vector<TWrite>{
        {.Line = "L2\n"},
        {.Line = "L3\n"},
        {.Line = "L4\n"},
        {.Line = "L7\n", .Separated = true},
        {.Line = "L8\n"},
        {.Line = "L9\n"},
    }));
    EXPECT_EQ(sink.MatchCount, 2);
}

TEST(TMatchWriterTest, MatchesLineFilterForEveryCut)
{
    constexpr int LineCount = 7;
    for (int seed : {1, 2}) {
        std::vector<TTestFile> files = {{.Lines = MakeLines(LineCount, seed)}};
        for (const auto& spec : MakeSpecs()) {
            auto expected = RunLineFilter(spec, files);
            for (int mask = 0; mask < (1 << LineCount); ++mask) {
                std::vector<int> cuts;
                for (int line = 0; line < LineCount; ++line) {
                    if (mask & (1 << line)) {
                        cuts.push_back(line);
                    }
                }
                ASSERT_TRUE(MatchesLineFilter(spec, files, {cuts}, expected));
            }
        }
    }
}

TEST(TMatchWriterTest, MatchesLineFilterAcrossFiles)
{
    struct TInput
    {
        std::vector<TTestFile> Files;
        int CutOneIn = 2;
        int AttemptCount = 20;
    };

    std::mt19937 random(42);
    std::vector<TInput> inputs = {
        {
            .Files = {
                {.Lines = MakeLines(5, 3)},
                {.Lines = {}},
                {.Lines = MakeLines(6, 4)},
            },
        },
        {
            .Files = {
                {.Lines = MakeLines(5, 5), .Failed = true},
                {.Lines = MakeLines(4, 6)},
                {.Lines = MakeLines(6, 7), .Failed = true},
                {.Lines = MakeLines(3, 8)},
            },
        },
        {
            .Files = {
                {.Lines = MakeLines(1500, 9)},
                {.Lines = MakeLines(1500, 10)},
            },
            .CutOneIn = 100,
            .AttemptCount = 5,
        },
    };
    for (const auto& input : inputs) {
        for (const auto& spec : MakeSpecs()) {
            auto expected = RunLineFilter(spec, input.Files);
            for (int attempt = 0; attempt < input.AttemptCount; ++attempt) {
                auto cuts = MakeRandomCuts(input.Files, input.CutOneIn, &random);
                ASSERT_TRUE(MatchesLineFilter(spec, input.Files, cuts, expected));
            }
        }
    }
}

TEST(TMatchWriterTest, MatchesLineFilterOverLinesInWindow)
{
    std::vector<TTestFile> files = {
        {.Lines = MakeTimedLines(Base, /*count*/ 40, /*seed*/ 12)},
        {.Lines = MakeTimedLines(Base, /*count*/ 30, /*seed*/ 13), .Failed = true},
        {.Lines = MakeTimedLines(Base, /*count*/ 50, /*seed*/ 14)},
    };
    std::vector<TTestFile> qualifying;
    for (const auto& file : files) {
        qualifying.push_back({.Failed = file.Failed});
        auto& lines = qualifying.back().Lines;
        std::ranges::copy_if(file.Lines, std::back_inserter(lines), [] (const std::string& line) {
            return IsInWindow(line, Window);
        });
    }

    std::mt19937 random(15);
    for (const auto& spec : MakeSpecs()) {
        auto expected = RunLineFilter(spec, qualifying);
        for (int attempt = 0; attempt < 10; ++attempt) {
            auto cuts = MakeRandomCuts(files, /*oneIn*/ 3, &random);
            ASSERT_TRUE(MatchesLineFilter(spec, files, cuts, expected, Window));
        }
    }
}

TEST(TMatchWriterTest, PropagatesConsumerError)
{
    TSearchOptions options;
    options.LineConsumer = [] (const TSearchLine&) -> bool {
        THROW_ERROR_EXCEPTION("Output failed");
    };
    TMatchWriter writer(options, CreateBlockMatcher({}));
    EXPECT_THROW_WITH_SUBSTRING(writer.WriteText("line\n"), "Output failed");
}

TEST(TMatchWriterTest, ReportsLineKindsAndGroupStarts)
{
    using enum ESearchLineKind;

    TSearchOptions options;
    options.BeforeContextLineCount = 2;
    options.AfterContextLineCount = 2;
    options.LineFilter = [] (TStringBuf line) {
        return line != "skip";
    };
    std::vector<std::tuple<std::string, ESearchLineKind, bool>> lines;
    options.StopChecker = [] {
        ADD_FAILURE() << "The writer must stop through its consumer";
        return false;
    };
    options.LineConsumer = [&] (const TSearchLine& line) {
        bool continueSearch = lines.empty() || !line.StartsNewGroup;
        lines.emplace_back(line.Text, line.Kind, line.StartsNewGroup);
        return continueSearch;
    };
    TMatchWriter writer(options, CreateBlockMatcher({.IncludePatterns = {"match"}}));

    EXPECT_FALSE(writer.WriteText(
        "before1\nbefore2\nmatch1\nmatch2\nskip\nafter1\nafter2\n"
        "gap\nbefore3\nbefore4\nmatch3\n"));
    const decltype(lines) expected = {
        {"before1\n", Context, true},
        {"before2\n", Context, false},
        {"match1\n", Match, false},
        {"match2\n", Match, false},
        {"after1\n", Context, false},
        {"after2\n", Context, false},
        {"before3\n", Context, true},
    };
    EXPECT_EQ(lines, expected);
}

TEST(TMatchWriterTest, ClearContextDropsPendingContext)
{
    TSearchSpec spec{
        .Query = {.IncludePatterns = {"L1", "L4"}},
        .Options = {.BeforeContextLineCount = 1, .AfterContextLineCount = 1},
    };
    auto matcher = CreateBlockMatcher(spec.Query);
    TRecordingSink sink;
    spec.Options.LineConsumer = sink.GetLineConsumer();
    TMatchWriter writer(spec.Options, matcher);
    writer.WriteText("L0\nL1\n");
    writer.ClearContext();
    writer.WriteText("L3\nL4\n");
    EXPECT_EQ(sink.Writes, (std::vector<TWrite>{
        {.Line = "L0\n"},
        {.Line = "L1\n"},
        {.Line = "L3\n", .Separated = true},
        {.Line = "L4\n"},
    }));

    sink.Writes.clear();
    writer.WriteText("L5\nL6\n");
    writer.ClearContext();
    writer.WriteText("L1\n");
    EXPECT_EQ(sink.Writes, (std::vector<TWrite>{
        {.Line = "L5\n"},
        {.Line = "L1\n", .Separated = true},
    }));
}

TEST(TMatchWriterTest, NeedsFollowingLinesUntilAfterContextAndSeparatorAreKnown)
{
    TSearchSpec spec{
        .Query = {.IncludePatterns = {"match"}, .ExcludePatterns = {"skip"}},
        .Options = {.AfterContextLineCount = 2},
    };
    auto matcher = CreateBlockMatcher(spec.Query);
    TMatchWriter writer(spec.Options, matcher);
    EXPECT_FALSE(writer.NeedsFollowingLines());
    writer.WriteText("line\n");
    EXPECT_FALSE(writer.NeedsFollowingLines());
    writer.WriteText("match\n");
    EXPECT_TRUE(writer.NeedsFollowingLines());
    writer.WriteText("line\nskip\n");
    EXPECT_TRUE(writer.NeedsFollowingLines());
    writer.WriteText("line\n");
    EXPECT_TRUE(writer.NeedsFollowingLines());
    writer.WriteText("skip\n");
    EXPECT_TRUE(writer.NeedsFollowingLines());
    writer.WriteText("line\n");
    EXPECT_FALSE(writer.NeedsFollowingLines());
    writer.WriteText("match\n");
    EXPECT_TRUE(writer.NeedsFollowingLines());
    writer.ClearContext();
    EXPECT_FALSE(writer.NeedsFollowingLines());
}

TEST(TMatchWriterTest, NeedsFollowingLinesUntilBeforeContextHoldsLine)
{
    TSearchSpec spec{
        .Query = {.IncludePatterns = {"match"}, .ExcludePatterns = {"skip"}},
        .Options = {.BeforeContextLineCount = 2},
    };
    auto matcher = CreateBlockMatcher(spec.Query);
    TMatchWriter writer(spec.Options, matcher);
    writer.WriteText("line\nline\nline\n");
    EXPECT_FALSE(writer.NeedsFollowingLines());
    writer.WriteText("match\n");
    EXPECT_TRUE(writer.NeedsFollowingLines());
    writer.WriteText("skip\n");
    EXPECT_TRUE(writer.NeedsFollowingLines());
    writer.WriteText("line\n");
    EXPECT_FALSE(writer.NeedsFollowingLines());
}

TEST(TMatchWriterTest, NeedsNoFollowingLinesWithoutContext)
{
    TMatchWriter writer(/*options*/ {}, CreateBlockMatcher({.IncludePatterns = {"match"}}));
    writer.WriteText("line\nmatch\n");
    EXPECT_FALSE(writer.NeedsFollowingLines());
}

TEST(TMatchWriterTest, ChecksLineEligibility)
{
    TSearchSpec spec{
        .Query = {.IncludePatterns = {"match"}, .ExcludePatterns = {"skip"}},
    };
    spec.Options.LineFilter = MakeWindowFilter({.From = Base, .To = Base + TDuration::Seconds(1)});
    TMatchWriter writer(spec.Options, CreateBlockMatcher(spec.Query));
    auto makeLine = [] (TInstant time, TStringBuf message) {
        return Format("%v\tD\tCat\t%v\n", time.ToString(), message);
    };
    EXPECT_TRUE(writer.IsEligible(makeLine(Base, "line")));
    EXPECT_TRUE(writer.IsEligible(makeLine(Base + TDuration::Seconds(1), "match")));
    EXPECT_FALSE(writer.IsEligible(makeLine(Base, "skip")));
    EXPECT_FALSE(writer.IsEligible(makeLine(Base - TDuration::MilliSeconds(1), "line")));
    EXPECT_FALSE(writer.IsEligible(makeLine(Base + TDuration::Seconds(2), "line")));
    EXPECT_FALSE(writer.IsEligible("line\n"));
}

TEST(TMatchWriterTest, MarksLineTextEqualToSeparatorAsLine)
{
    TSearchSpec spec{
        .Query = {.IncludePatterns = {"^--$"}},
        .Options = {.AfterContextLineCount = 1},
    };
    auto matcher = CreateBlockMatcher(spec.Query);
    TRecordingSink sink;
    spec.Options.LineConsumer = sink.GetLineConsumer();
    TMatchWriter writer(spec.Options, matcher);
    writer.WriteText("a\n--\nb\n");
    EXPECT_EQ(sink.Writes, (std::vector<TWrite>{
        {.Line = "--\n"},
        {.Line = "b\n"},
    }));
}

TEST(TMatchWriterTest, LimitsCarriedContextSize)
{
    constexpr i64 MaxContextSize = 300;
    auto longLine = std::string(MaxContextSize / 3, 'x') + "\n";
    std::string firstBlock = "alpha\n";
    for (int index = 0; index < 5; ++index) {
        firstBlock += longLine;
    }

    TSearchSpec spec{
        .Query = {.IncludePatterns = {"alpha"}},
        .Options = {.BeforeContextLineCount = 5},
    };
    auto matcher = CreateBlockMatcher(spec.Query);
    TRecordingSink sink;
    spec.Options.MaxContextBytes = MaxContextSize;
    spec.Options.LineConsumer = sink.GetLineConsumer();
    TMatchWriter writer(spec.Options, matcher);
    writer.WriteText(firstBlock);
    writer.WriteText("alpha\n");

    EXPECT_EQ(sink.Writes, (std::vector<TWrite>{
        {.Line = "alpha\n"},
        {.Line = longLine, .Separated = true},
        {.Line = longLine},
        {.Line = "alpha\n"},
    }));
    EXPECT_EQ(sink.MatchCount, 2);
}

struct TPieceRun
{
    std::vector<TWrite> Writes;
    i64 MatchCount = 0;

    bool operator==(const TPieceRun& other) const = default;
};

void PrintTo(const TPieceRun& run, std::ostream* stream)
{
    *stream << ::testing::PrintToString(run.Writes) << ", MatchCount " << run.MatchCount;
}

std::string MakePieceLine(TNonNullPtr<std::mt19937> random, int index)
{
    const auto& word = Words[(*random)() % Words.size()];
    switch ((*random)() % 6) {
        case 0:
            return Format("L%v %v untimed", index, word);
        case 1:
            return "";
        default:
            return Format(
                "%v\tD\tCat\tL%v %v",
                (Base + TDuration::MilliSeconds((*random)() % 10'000)).ToString(),
                index,
                word);
    }
}

std::string MakePieceText(int lineCount, int seed, bool finalNewline)
{
    std::mt19937 random(seed);
    std::string text;
    for (int index = 0; index < lineCount; ++index) {
        text += MakePieceLine(&random, index);
        if (index + 1 < lineCount || finalNewline) {
            text += '\n';
        }
    }
    return text;
}

std::vector<std::string> SplitClampedLines(TStringBuf text)
{
    std::vector<std::string> lines;
    for (TStringBuf line; text.NextTok('\n', line);) {
        lines.emplace_back(line.substr(0, MaxLineLength));
    }
    return lines;
}

TPieceRun RunLineFilterOverText(
    const TSearchSpec& spec,
    TStringBuf text)
{
    TReferenceLineFilter filter(spec.Query, spec.Options);
    TRecordingSink sink;
    for (const auto& line : SplitClampedLines(text)) {
        if (IsInWindow(line, Window)) {
            filter.ProcessLine(line + "\n", &sink);
        }
    }
    return {.Writes = std::move(sink.Writes), .MatchCount = filter.GetMatchCount()};
}

TPieceRun RunMatchWriterOverPieces(
    const TSearchSpec& spec,
    const std::vector<TStringBuf>& pieces,
    bool finish = true)
{
    TRecordingSink sink;
    auto options = spec.Options;
    options.LineConsumer = sink.GetLineConsumer();
    options.LineFilter = MakeWindowFilter(Window);
    TMatchWriter writer(options, CreateBlockMatcher(spec.Query));
    for (auto piece : pieces) {
        writer.WriteText(piece);
    }
    if (finish) {
        writer.FinishText();
    }
    return {.Writes = std::move(sink.Writes), .MatchCount = sink.MatchCount};
}

std::vector<TStringBuf> CutRandomly(
    TStringBuf text,
    int maxPieceSize,
    TNonNullPtr<std::mt19937> random)
{
    std::vector<TStringBuf> pieces;
    while (!text.empty()) {
        i64 size = std::min<i64>((*random)() % (maxPieceSize + 1), std::ssize(text));
        pieces.push_back(text.substr(0, size));
        text = text.substr(size);
    }
    return pieces;
}

std::vector<TSearchSpec> MakePieceSpecs()
{
    std::vector<TSearchSpec> specs;
    for (const auto& match : std::vector<std::vector<std::string>>{{}, {"alpha"}, {"L[0-9]*3 "}}) {
        for (const auto& exclude : std::vector<std::vector<std::string>>{{}, {"beta"}}) {
            for (int context : {0, 1, 3}) {
                specs.push_back({
                    .Query = {
                        .IncludePatterns = match,
                        .ExcludePatterns = exclude,
                    },
                    .Options = {
                        .BeforeContextLineCount = context,
                        .AfterContextLineCount = context,
                    },
                });
            }
        }
    }
    return specs;
}

TEST(TMatchWriterTest, MatchesLineFilterForRandomPieces)
{
    std::mt19937 random(21);
    for (int seed : {1, 2, 3}) {
        for (bool finalNewline : {false, true}) {
            auto text = MakePieceText(/*lineCount*/ 300, seed, finalNewline);
            for (const auto& spec : MakePieceSpecs()) {
                auto expected = RunLineFilterOverText(spec, text);
                for (int maxPieceSize : {1, 40, 400, 5000}) {
                    auto pieces = CutRandomly(text, maxPieceSize, &random);
                    ASSERT_EQ(RunMatchWriterOverPieces(spec, pieces), expected)
                        << DescribeSpec(spec) << ", seed " << seed << ", final newline " << finalNewline << ", piece " << maxPieceSize;
                }
            }
        }
    }
}

TEST(TMatchWriterTest, WritesOnlyCompleteLinesOfPieces)
{
    std::mt19937 random(22);
    auto text = MakePieceText(/*lineCount*/ 200, /*seed*/ 4, /*finalNewline*/ true);
    auto prefix = TStringBuf(text).substr(0, text.size() / 2);
    auto completeLines = prefix.substr(0, prefix.rfind('\n') + 1);
    TSearchSpec spec{
        .Query = {.IncludePatterns = {"alpha"}},
        .Options = {.BeforeContextLineCount = 1, .AfterContextLineCount = 1},
    };
    EXPECT_EQ(
        RunMatchWriterOverPieces(spec, CutRandomly(prefix, /*maxPieceSize*/ 300, &random), /*finish*/ false),
        RunLineFilterOverText(spec, completeLines));
}

TEST(TMatchWriterTest, DropsCarriedContextLinesLargerThanLimit)
{
    auto longLine = std::string(100, 'x') + "\n";
    TSearchSpec spec{
        .Query = {.IncludePatterns = {"alpha"}},
        .Options = {.BeforeContextLineCount = 2},
    };
    TRecordingSink sink;
    spec.Options.MaxContextBytes = 10;
    spec.Options.LineConsumer = sink.GetLineConsumer();
    TMatchWriter writer(spec.Options, CreateBlockMatcher(spec.Query));
    writer.WriteText("alpha\n" + std::string(100, 'y') + "\n" + longLine);
    writer.WriteText("alpha\n");

    EXPECT_EQ(
        sink.Writes,
        (std::vector<TWrite>{
            {.Line = "alpha\n"},
            {.Line = "alpha\n", .Separated = true},
        }));
}

TEST(TMatchWriterTest, CutsLinesLongerThanLimit)
{
    auto timed = [] (int second, TStringBuf message) {
        return Format("%v\tD\tCat\t%v", (Base + TDuration::Seconds(second)).ToString(), message);
    };
    std::string text = timed(/*second*/ 4, "before") + "\n" + timed(/*second*/ 4, "long ") + std::string(17_MB, 'x') + "\n" + timed(/*second*/ 5, "after") + "\n";

    std::vector<TStringBuf> pieces;
    TStringBuf rest = text;
    while (!rest.empty()) {
        i64 size = std::min<i64>(std::ssize(pieces) % 2 == 0 ? 5_MBs : 256_KBs, std::ssize(rest));
        pieces.push_back(rest.substr(0, size));
        rest = rest.substr(size);
    }

    for (const auto& spec : std::vector<TSearchSpec>{
        {},
        {
            .Query = {.IncludePatterns = {"after"}},
            .Options = {.BeforeContextLineCount = 1, .MaxContextBytes = MaxLineLength + 1},
        },
    }) {
        auto actual = RunMatchWriterOverPieces(spec, pieces);
        EXPECT_EQ(actual, RunLineFilterOverText(spec, text));
        ASSERT_GE(std::ssize(actual.Writes), 2);
        EXPECT_EQ(std::ssize(actual.Writes[actual.Writes.size() - 2].Line), MaxLineLength + 1);
    }
}

TEST(TMatchWriterTest, FinishTextEndsLastLineWithoutNewline)
{
    TSearchSpec spec;
    TRecordingSink sink;
    spec.Options.LineConsumer = sink.GetLineConsumer();
    TMatchWriter writer(spec.Options, CreateBlockMatcher(spec.Query));
    writer.WriteText("L0\nL");
    writer.WriteText("1");
    EXPECT_EQ(sink.Writes, (std::vector<TWrite>{{.Line = "L0\n"}}));

    writer.FinishText();
    writer.FinishText();
    EXPECT_EQ(sink.Writes, (std::vector<TWrite>{{.Line = "L0\n"}, {.Line = "L1\n"}}));
    EXPECT_EQ(sink.MatchCount, 2);
}

TEST(TMatchWriterTest, ClearContextDropsPendingLine)
{
    TSearchSpec spec;
    TRecordingSink sink;
    spec.Options.LineConsumer = sink.GetLineConsumer();
    TMatchWriter writer(spec.Options, CreateBlockMatcher(spec.Query));
    writer.WriteText("L0\nL1");
    writer.ClearContext();
    writer.WriteText("L2\n");
    writer.FinishText();
    EXPECT_EQ(sink.Writes, (std::vector<TWrite>{{.Line = "L0\n"}, {.Line = "L2\n"}}));
    EXPECT_EQ(sink.MatchCount, 2);
}

TEST(TMatchWriterTest, RejectsContextOutOfRange)
{
    auto makeWriter = [] (const TSearchOptions& options) {
        return TMatchWriter(options, CreateBlockMatcher(/*query*/ {}));
    };
    EXPECT_THROW_WITH_SUBSTRING(
        makeWriter({.BeforeContextLineCount = -1}),
        "must be in range");
    EXPECT_THROW_WITH_SUBSTRING(
        makeWriter({.AfterContextLineCount = ExpectedMaxContextLineCount + 1}),
        "must be in range");
    TSearchOptions options{
        .BeforeContextLineCount = ExpectedMaxContextLineCount,
        .AfterContextLineCount = ExpectedMaxContextLineCount,
    };
    EXPECT_NO_THROW(makeWriter(options));
}

////////////////////////////////////////////////////////////////////////////////

} // namespace
} // namespace NYT::NTrigrep::NMatcher
