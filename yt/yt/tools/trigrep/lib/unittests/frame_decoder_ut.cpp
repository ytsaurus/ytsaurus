#include <yt/yt/tools/trigrep/lib/unittests/lib/deferring_invoker.h>
#include <yt/yt/tools/trigrep/lib/unittests/lib/line_sink.h>
#include <yt/yt/tools/trigrep/lib/unittests/lib/zstd_log.h>

#include <yt/yt/core/test_framework/framework.h>

#include <yt/yt/tools/trigrep/lib/query.h>
#include <yt/yt/tools/trigrep/lib/search.h>

#include <yt/yt/tools/trigrep/lib/matcher/block_matcher.h>
#include <yt/yt/tools/trigrep/lib/matcher/match_writer.h>

#include <yt/yt/tools/trigrep/lib/search/frame_writer.h>

#include <yt/yt/tools/trigrep/lib/io/frame_decoder.h>

#include <library/cpp/streams/zstd/zstd.h>

#include <library/cpp/yt/string/format.h>

#include <contrib/libs/zstd/include/zstd.h>

#include <util/folder/tempdir.h>

#include <util/generic/size_literals.h>

#include <util/stream/file.h>

#include <algorithm>
#include <limits>
#include <optional>
#include <utility>
#include <vector>

namespace NYT::NTrigrep::NIO {
namespace {

using namespace NTrigrep::NTesting;
using namespace NTrigrep::NMatcher;
using namespace NTrigrep::NSearch;

////////////////////////////////////////////////////////////////////////////////

constexpr i64 MaxFrameMatchCount = 256_KBs;

TFrameDecodeRequest MakeRequest(const TZstdFrame& frame)
{
    return {.FileOffset = frame.Offset, .CompressedSize = frame.Size};
}

std::vector<i64> GetMatchedLines(const TFrameDecodeResult& result)
{
    auto text = result.Text;
    std::vector<i64> lines;
    for (const auto& match : result.Matches) {
        lines.push_back(std::count(text.begin(), text.begin() + match.Begin, '\n'));
    }
    return lines;
}

struct TLineSpanCase
{
    std::string Text;
    i64 FirstLine = 0;
    i64 EndLine = std::numeric_limits<i64>::max();
    std::vector<i64> ExpectedLines;
};

class TFrameDecoderTest
    : public ::testing::Test
{
protected:
    const TTempDir TempDir_;
    const std::string Path_ = TempDir_.Path().Child("node.debug.log.zst").GetPath();
    const IBlockMatcherPtr Matcher_ = CreateBlockMatcher(TQuery{.IncludePatterns = {"line [0-9]*7 "}});

    static std::string MakeText(int lineCount)
    {
        std::string text;
        for (int index = 0; index < lineCount; ++index) {
            text += Format("2026-06-19 10:00:%02d,000000\tD\tCat\tline %v of the frame decoder test\n", index % 60, index);
        }
        return text;
    }

    TFrameDecodeContext MakeContext(
        const IBlockMatcherPtr& matcher,
        bool disableFastDecoder = false,
        i64 maxMatchCount = MaxFrameMatchCount) const
    {
        return {
            .File = OpenLog(),
            .Matcher = matcher,
            .BufferPool = New<TFrameBufferPool>(/*maxBuffersPerThread*/ MaxFramesInFlight),
            .DisableFastDecoder = disableFastDecoder,
            .MaxMatchCount = maxMatchCount,
        };
    }

    TFile OpenLog() const
    {
        return TFile(Path_.c_str(), OpenExisting | RdOnly);
    }
};

TEST_F(TFrameDecoderTest, CancelingQueuedDecodeSkipsRead)
{
    WriteYtZstdLog(Path_, MakeText(1), /*cuts*/ {});
    auto frames = WalkZstdFrames(Path_);
    ASSERT_EQ(std::ssize(frames), 1);

    auto invoker = New<TDeferringInvoker>();
    auto context = MakeContext(Matcher_);
    context.ReadThrottler = [] (EReadSource, TReadCallback readCallback) {
        readCallback();
        ADD_FAILURE() << "Canceled decode read the file";
    };
    auto result = StartFrameDecode(context, MakeRequest(frames[0]), invoker);
    ASSERT_EQ(invoker->GetPendingCount(), 1);

    result.Cancel(TError("Frame is no longer needed"));
    invoker->RunAll();

    EXPECT_FALSE(result.GetOrCrash().IsOK());
}

TEST_F(TFrameDecoderTest, ReadsContentSizeFromFrameHeader)
{
    auto text = MakeText(3000);
    auto cuts = MakeEvenCuts(std::ssize(text), 40_KB);
    WriteYtZstdLog(Path_, text, cuts);
    auto frames = WalkZstdFrames(Path_);
    ASSERT_GE(std::ssize(cuts), 2);
    ASSERT_EQ(std::ssize(frames), std::ssize(cuts) + 1);

    const auto& frame = frames[1];
    for (bool disableFastDecoder : {false, true}) {
        auto context = MakeContext(Matcher_, disableFastDecoder);
        auto decoded = DecodeAndSearchFrame(context, MakeRequest(frame));
        ASSERT_TRUE(decoded);
        EXPECT_EQ(decoded->Text, TStringBuf(text).substr(cuts[0], cuts[1] - cuts[0]));
        EXPECT_FALSE(decoded->Matches.empty());
    }
}

TEST_F(TFrameDecoderTest, LeavesMatchesPastLimitToWriter)
{
    constexpr i64 MaxMatchCount = 100'000;
    std::string text;
    for (int index = 0; index < 3 * MaxMatchCount; ++index) {
        text += index % 3 == 2 ? "beta\n" : "alpha\n";
    }
    text += "alpha";
    WriteYtZstdLog(Path_, text, /*cuts*/ {});
    auto frames = WalkZstdFrames(Path_);
    ASSERT_EQ(std::ssize(frames), 1);
    auto matcher = CreateBlockMatcher(TQuery{.IncludePatterns = {"alpha"}});

    auto lines = TStringBuf(text).substr(0, text.rfind('\n') + 1);
    auto context = MakeContext(matcher, /*disableFastDecoder*/ false, MaxMatchCount);

    std::vector<std::pair<i64, i64>> searchedLines = {
        {0, std::numeric_limits<i64>::max()},
        {2, 3 * MaxMatchCount - 2},
    };
    for (const auto& [firstLine, endLine] : searchedLines) {
        SCOPED_TRACE(Format("Lines [%v, %v)", firstLine, endLine));
        auto read = MakeRequest(frames[0]);
        read.FirstSearchLine = firstLine;
        read.EndSearchLine = endLine;
        auto decoded = DecodeAndSearchFrame(context, read);
        ASSERT_TRUE(decoded);
        EXPECT_GE(std::ssize(decoded->Matches), MaxMatchCount);
        EXPECT_LT(decoded->MatchesEnd, decoded->SearchEnd);
        TRecordingSink sink;
        TSearchOptions options{
            .BeforeContextLineCount = 1,
            .AfterContextLineCount = 1,
            .LineConsumer = sink.GetLineConsumer(),
        };
        TMatchWriter writer(options, matcher);
        WriteFrame(*decoded, &writer);
        writer.FinishText();

        auto findLineOffset = [&] (i64 line) {
            i64 offset = 0;
            for (; line > 0 && offset < std::ssize(lines); --line) {
                offset = lines.find('\n', offset) + 1;
            }

            return offset;
        };
        auto searchBegin = findLineOffset(firstLine);
        auto searchEnd = findLineOffset(endLine);
        EXPECT_EQ(decoded->SearchEnd, searchEnd);
        std::vector<NMatcher::TLineRange> expectedMatches;
        matcher->FindMatchingLines(lines.substr(searchBegin, searchEnd - searchBegin), &expectedMatches);
        for (auto& match : expectedMatches) {
            match.Begin += searchBegin;
            match.End += searchBegin;
        }
        TRecordingSink expectedSink;
        options.LineConsumer = expectedSink.GetLineConsumer();
        TMatchWriter expectedWriter(options, matcher);
        expectedWriter.WriteMatchedText(lines, expectedMatches, TStringBuf(text).substr(lines.size()));
        expectedWriter.FinishText();

        EXPECT_GT(sink.MatchCount, 2 * MaxMatchCount - 4);
        EXPECT_EQ(sink.MatchCount, expectedSink.MatchCount);
        EXPECT_TRUE(sink.Writes == expectedSink.Writes);
    }
}

TEST_F(TFrameDecoderTest, FailsFrameWithoutContentSizeInHeader)
{
    auto text = MakeText(2000);
    {
        TFileOutput output(Path_.c_str());
        TZstdCompress compressor(&output);
        compressor.Write(text);
        compressor.Finish();
        output.Finish();
    }
    auto size = OpenLog().GetLength();

    auto context = MakeContext(Matcher_);
    EXPECT_FALSE(DecodeAndSearchFrame(context, {.FileOffset = 0, .CompressedSize = size}));
}

TEST_F(TFrameDecoderTest, FailsSkippableFrame)
{
    auto text = MakeText(2000);
    WriteYtZstdLog(Path_, text, MakeEvenCuts(std::ssize(text), 40_KB));
    auto frames = WalkZstdFrames(Path_);
    ASSERT_GE(std::ssize(frames), 2);
    auto syncTagOffset = frames[0].Offset + frames[0].Size;
    TFrameDecodeRequest read{.FileOffset = syncTagOffset, .CompressedSize = frames[1].Offset - syncTagOffset};
    ASSERT_GT(read.CompressedSize, 0);
    std::string syncTag(read.CompressedSize, '\0');
    ASSERT_EQ(static_cast<i64>(OpenLog().Pread(syncTag.data(), syncTag.size(), read.FileOffset)), read.CompressedSize);
    ASSERT_EQ(ZSTD_getFrameContentSize(syncTag.data(), syncTag.size()), 0u);

    auto context = MakeContext(Matcher_);
    EXPECT_FALSE(DecodeAndSearchFrame(context, read));
}

TEST_F(TFrameDecoderTest, FailsFrameAboveMaxContentSize)
{
    std::string text(MaxZstdFrameContentSize + 1, 'x');
    std::string compressed(ZSTD_compressBound(text.size()), '\0');
    auto compressedSize = ZSTD_compress(compressed.data(), compressed.size(), text.data(), text.size(), ZSTD_CLEVEL_DEFAULT);
    ASSERT_FALSE(ZSTD_isError(compressedSize));
    compressed.resize(compressedSize);
    ASSERT_EQ(ZSTD_getFrameContentSize(compressed.data(), compressed.size()), text.size());
    {
        TFileOutput output(Path_.c_str());
        output.Write(compressed.data(), compressed.size());
        output.Finish();
    }

    auto context = MakeContext(Matcher_);
    EXPECT_FALSE(DecodeAndSearchFrame(context, {.FileOffset = 0, .CompressedSize = std::ssize(compressed)}));
}

TEST_F(TFrameDecoderTest, FailsReadAboveCompressBoundOfMaxContentSize)
{
    auto text = MakeIncompressibleText(MaxZstdFrameContentSize + 1_MB, 1);
    std::string compressed(ZSTD_compressBound(text.size()), '\0');
    auto compressedSize = ZSTD_compress(compressed.data(), compressed.size(), text.data(), text.size(), 1);
    ASSERT_FALSE(ZSTD_isError(compressedSize));
    compressed.resize(compressedSize);
    ASSERT_GT(std::ssize(compressed), static_cast<i64>(ZSTD_compressBound(MaxZstdFrameContentSize)));
    {
        TFileOutput output(Path_.c_str());
        output.Write(compressed.data(), compressed.size());
        output.Finish();
    }

    auto context = MakeContext(Matcher_);
    context.ReadThrottler = [] (EReadSource, TReadCallback readCallback) {
        ADD_FAILURE() << "Oversized frames must be rejected before reading";
        readCallback();
    };
    EXPECT_FALSE(DecodeAndSearchFrame(context, {.FileOffset = 0, .CompressedSize = std::ssize(compressed)}));
}

TEST_F(TFrameDecoderTest, DecodedFrameSearchesOnlyLineSpan)
{
    auto matcher = CreateBlockMatcher(TQuery{.IncludePatterns = {"match"}});
    const std::string withTail = "l0\nmatch1\nl2\nmatch3\nmatch4\ntail";
    const std::string allMatching = "match0\nmatch1\n";
    std::vector<TLineSpanCase> cases{
        {.Text = withTail, .ExpectedLines = {1, 3, 4}},
        {.Text = withTail, .FirstLine = 2, .EndLine = 4, .ExpectedLines = {3}},
        {.Text = withTail, .FirstLine = 3, .EndLine = 3},
        {.Text = withTail, .FirstLine = 4, .EndLine = 100, .ExpectedLines = {4}},
        {.Text = allMatching, .ExpectedLines = {0, 1}},
        {.Text = allMatching, .FirstLine = 1, .ExpectedLines = {1}},
    };
    for (const auto& testCase : cases) {
        WriteYtZstdLog(Path_, testCase.Text, /*cuts*/ {});
        auto frames = WalkZstdFrames(Path_);
        ASSERT_EQ(std::ssize(frames), 1);
        auto context = MakeContext(matcher);
        auto wholeRead = MakeRequest(frames[0]);
        auto spanRead = wholeRead;
        spanRead.FirstSearchLine = testCase.FirstLine;
        spanRead.EndSearchLine = testCase.EndLine;
        auto whole = DecodeAndSearchFrame(context, wholeRead);
        auto frame = DecodeAndSearchFrame(context, spanRead);
        ASSERT_TRUE(whole);
        ASSERT_TRUE(frame);
        EXPECT_EQ(frame->LinesEnd, whole->LinesEnd);
        EXPECT_EQ(GetMatchedLines(*frame), testCase.ExpectedLines)
            << testCase.Text << " lines [" << testCase.FirstLine << ", " << testCase.EndLine << ")";
    }

    WriteYtZstdLog(Path_, withTail, /*cuts*/ {});
    auto context = MakeContext(matcher);
    auto whole = DecodeAndSearchFrame(context, MakeRequest(WalkZstdFrames(Path_).at(0)));
    ASSERT_TRUE(whole);
    EXPECT_EQ(whole->LinesEnd, 27);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace
} // namespace NYT::NTrigrep::NIO
