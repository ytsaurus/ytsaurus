#include <yt/yt/tools/trigrep/lib/unittests/lib/line_sink.h>
#include <yt/yt/tools/trigrep/lib/unittests/lib/reference_line_filter.h>

#include <yt/yt/tools/trigrep/lib/query.h>

#include <yt/yt/tools/trigrep/lib/matcher/block_matcher.h>
#include <yt/yt/tools/trigrep/lib/matcher/match_writer.h>

#include <yt/yt/core/test_framework/framework.h>

#include <library/cpp/yt/string/format.h>

namespace NYT::NTrigrep::NTesting {
namespace {

using namespace NTrigrep::NMatcher;

////////////////////////////////////////////////////////////////////////////////

constexpr int ExpectedMaxContextLineCount = 1000;

class TCollectingSink
    : public ILineSink
{
public:
    std::string Data;
    int WriteCount = 0;

    void WriteLine(TStringBuf line, bool separated) final
    {
        if (separated) {
            Data += "--\n";
        }
        Data += line;
        ++WriteCount;
    }
};

struct TFilterResult
{
    std::string Output;
    i64 MatchCount = 0;
    int WriteCount = 0;
};

TFilterResult RunLineFilter(
    const TQuery& query,
    const TSearchOptions& options,
    const std::vector<std::string>& lines)
{
    TReferenceLineFilter filter(query, options);
    TCollectingSink sink;
    for (const auto& line : lines) {
        filter.ProcessLine(line + "\n", &sink);
    }
    return {
        .Output = sink.Data,
        .MatchCount = filter.GetMatchCount(),
        .WriteCount = sink.WriteCount,
    };
}

TFilterResult RunMatchWriter(
    const TQuery& query,
    TSearchOptions options,
    const std::vector<std::string>& lines)
{
    auto matcher = CreateBlockMatcher(query);
    TCollectingSink sink;
    i64 matchCount = 0;
    options.LineConsumer = [&] (const TSearchLine& line) {
        sink.WriteLine(line.Text, line.StartsNewGroup && sink.WriteCount > 0);
        matchCount += line.Kind == ESearchLineKind::Match;
        return true;
    };
    TMatchWriter writer(options, matcher);
    std::string block;
    for (const auto& line : lines) {
        block += line;
        block += '\n';
    }
    writer.WriteText(block);
    return {
        .Output = sink.Data,
        .MatchCount = matchCount,
        .WriteCount = sink.WriteCount,
    };
}

std::vector<std::string> MakeNumberedLines(int count)
{
    std::vector<std::string> lines;
    for (int index = 0; index < count; ++index) {
        lines.push_back(Format("L%v", index));
    }
    return lines;
}

TEST(TLineFilterTest, KeepsLastLineWithoutTerminator)
{
    TReferenceLineFilter filter({.IncludePatterns = {"tail$"}}, /*options*/ {});
    TCollectingSink sink;
    filter.ProcessLine("the tail", &sink);
    EXPECT_EQ(sink.Data, "the tail\n");
}

struct TFilterCase
{
    std::string Name;
    TQuery Query;
    TSearchOptions Options;
    std::vector<std::string> Lines;
    std::string ExpectedOutput;
    i64 ExpectedMatchCount = 0;
};

class TFilterCaseTest
    : public ::testing::TestWithParam<TFilterCase>
{ };

TEST_P(TFilterCaseTest, LineFilterFiltersLines)
{
    const auto& testCase = GetParam();
    auto result = RunLineFilter(testCase.Query, testCase.Options, testCase.Lines);
    EXPECT_EQ(result.Output, testCase.ExpectedOutput);
    EXPECT_EQ(result.MatchCount, testCase.ExpectedMatchCount);
}

TEST_P(TFilterCaseTest, MatchWriterFiltersLinesOfOneBlock)
{
    const auto& testCase = GetParam();
    auto result = RunMatchWriter(testCase.Query, testCase.Options, testCase.Lines);
    EXPECT_EQ(result.Output, testCase.ExpectedOutput);
    EXPECT_EQ(result.MatchCount, testCase.ExpectedMatchCount);
}

INSTANTIATE_TEST_SUITE_P(
    Cases,
    TFilterCaseTest,
    ::testing::ValuesIn(std::vector<TFilterCase>{
        {
            .Name = "KeepsEverythingWithoutPatterns",
            .Lines = {"a", "b"},
            .ExpectedOutput = "a\nb\n",
            .ExpectedMatchCount = 2,
        },
        {
            .Name = "MatchesAnyPattern",
            .Query = {.IncludePatterns = {"foo", "bar"}},
            .Lines = {"foo 1", "baz", "a bar"},
            .ExpectedOutput = "foo 1\na bar\n",
            .ExpectedMatchCount = 2,
        },
        {
            .Name = "FixedPattern",
            .Query = {.IncludePatterns = {"a|b"}, .Literal = true},
            .Lines = {"a", "b", "x a|b y"},
            .ExpectedOutput = "x a|b y\n",
            .ExpectedMatchCount = 1,
        },
        {
            .Name = "IgnoreCase",
            .Query = {.IncludePatterns = {"error"}, .IgnoreCase = true},
            .Lines = {"ERROR one", "ok"},
            .ExpectedOutput = "ERROR one\n",
            .ExpectedMatchCount = 1,
        },
        {
            .Name = "ExcludeDropsLines",
            .Query = {.IncludePatterns = {"Error"}, .ExcludePatterns = {"Expected"}},
            .Lines = {"Error real", "Error Expected", "fine"},
            .ExpectedOutput = "Error real\n",
            .ExpectedMatchCount = 1,
        },
        {
            .Name = "EndAnchorMatchesLineEnd",
            .Query = {.IncludePatterns = {"error$"}},
            .Lines = {"foo error", "error foo"},
            .ExpectedOutput = "foo error\n",
            .ExpectedMatchCount = 1,
        },
        {
            .Name = "StartAnchorMatchesLineStart",
            .Query = {.IncludePatterns = {"^foo"}},
            .Lines = {"foo bar", "bar foo"},
            .ExpectedOutput = "foo bar\n",
            .ExpectedMatchCount = 1,
        },
        {
            .Name = "PatternDoesNotSeeLineTerminator",
            .Query = {.IncludePatterns = {R"(error\s)"}},
            .Lines = {"foo error", "foo error "},
            .ExpectedOutput = "foo error \n",
            .ExpectedMatchCount = 1,
        },
        {
            .Name = "ExcludeEndAnchorMatchesLineEnd",
            .Query = {.ExcludePatterns = {"bar$"}},
            .Lines = {"foo bar", "bar foo"},
            .ExpectedOutput = "bar foo\n",
            .ExpectedMatchCount = 1,
        },
        {
            .Name = "ExcludeAppliesToContext",
            .Query = {.IncludePatterns = {"Error"}, .ExcludePatterns = {"Expected"}},
            .Options = {.BeforeContextLineCount = 1, .AfterContextLineCount = 1},
            .Lines = {"a", "Expected b", "Error c", "Error Expected d", "e"},
            .ExpectedOutput = "a\nError c\ne\n",
            .ExpectedMatchCount = 1,
        },
        {
            .Name = "ExcludeWithoutMatchAppliesToContext",
            .Query = {.ExcludePatterns = {"noise"}},
            .Options = {.AfterContextLineCount = 1},
            .Lines = {"a", "noise", "b"},
            .ExpectedOutput = "a\nb\n",
            .ExpectedMatchCount = 2,
        },
        {
            .Name = "ContextGroupsAreSeparated",
            .Query = {.IncludePatterns = {"L3", "L8"}},
            .Options = {.BeforeContextLineCount = 1, .AfterContextLineCount = 1},
            .Lines = MakeNumberedLines(/*count*/ 10),
            .ExpectedOutput = "L2\nL3\nL4\n--\nL7\nL8\nL9\n",
            .ExpectedMatchCount = 2,
        },
        {
            .Name = "AdjacentContextGroupsHaveNoSeparator",
            .Query = {.IncludePatterns = {"L3", "L5"}},
            .Options = {.BeforeContextLineCount = 1, .AfterContextLineCount = 1},
            .Lines = MakeNumberedLines(/*count*/ 10),
            .ExpectedOutput = "L2\nL3\nL4\nL5\nL6\n",
            .ExpectedMatchCount = 2,
        },
    }),
    [] (const auto& info) {
        return info.param.Name;
    });

TEST(TLineFilterTest, CountsOnlyDeliveredMatches)
{
    struct TFailingSink
        : public ILineSink
    {
        void WriteLine(TStringBuf /*line*/, bool /*separated*/) final
        {
            THROW_ERROR_EXCEPTION("Output failed");
        }
    };

    TReferenceLineFilter filter(/*query*/ {}, /*options*/ {});
    TFailingSink sink;
    EXPECT_THROW_WITH_SUBSTRING(filter.ProcessLine("line\n", &sink), "Output failed");
    EXPECT_EQ(filter.GetMatchCount(), 0);
}

TEST(TLineFilterTest, ClearContextDropsPendingContext)
{
    TReferenceLineFilter filter(
        {.IncludePatterns = {"L1", "L4"}},
        {.BeforeContextLineCount = 1, .AfterContextLineCount = 1});
    TCollectingSink sink;
    for (const auto* line : {"L0\n", "L1\n"}) {
        filter.ProcessLine(line, &sink);
    }
    filter.ClearContext();
    for (const auto* line : {"L3\n", "L4\n"}) {
        filter.ProcessLine(line, &sink);
    }
    EXPECT_EQ(sink.Data, "L0\nL1\n--\nL3\nL4\n");

    sink.Data.clear();
    for (const auto* line : {"L5\n", "L6\n"}) {
        filter.ProcessLine(line, &sink);
    }
    filter.ClearContext();
    filter.ProcessLine("L1\n", &sink);
    EXPECT_EQ(sink.Data, "L5\n--\nL1\n");
}

TEST(TLineFilterTest, MarksLineTextEqualToSeparatorAsLine)
{
    auto result = RunLineFilter(
        {.IncludePatterns = {"^--$"}},
        {.AfterContextLineCount = 1},
        {"a", "--", "b"});
    EXPECT_EQ(result.Output, "--\nb\n");
    EXPECT_EQ(result.WriteCount, 2);
}

TEST(TLineFilterTest, RejectsContextOutOfRange)
{
    for (const auto& invalid : std::vector<TSearchOptions>{
        {.BeforeContextLineCount = -1},
        {.AfterContextLineCount = -1},
        {.BeforeContextLineCount = ExpectedMaxContextLineCount + 1},
        {.AfterContextLineCount = ExpectedMaxContextLineCount + 1},
    }) {
        EXPECT_THROW_WITH_SUBSTRING(
            TReferenceLineFilter(/*query*/ {}, invalid),
            "must be in range");
    }
    TSearchOptions options{
        .BeforeContextLineCount = ExpectedMaxContextLineCount,
        .AfterContextLineCount = ExpectedMaxContextLineCount,
    };
    EXPECT_NO_THROW(TReferenceLineFilter(/*query*/ {}, options));
}

////////////////////////////////////////////////////////////////////////////////

} // namespace
} // namespace NYT::NTrigrep::NTesting
