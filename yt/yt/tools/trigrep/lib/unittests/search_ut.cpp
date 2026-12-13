#include <yt/yt/tools/trigrep/lib/query.h>

#include <yt/yt/tools/trigrep/lib/index/trindex_reader.h>

#include <yt/yt/tools/trigrep/lib/matcher/match_writer.h>

#include <yt/yt/tools/trigrep/lib/unittests/lib/indexed_log.h>
#include <yt/yt/tools/trigrep/lib/unittests/lib/line_sink.h>
#include <yt/yt/tools/trigrep/lib/unittests/lib/zstd_log.h>

#include <yt/yt/core/actions/invoker_util.h>

#include <yt/yt/core/concurrency/thread_pool.h>

#include <yt/yt/core/test_framework/framework.h>

#include <util/folder/tempdir.h>

#include <util/stream/file.h>
#include <util/stream/zlib.h>

#include <util/system/thread.h>

namespace NYT::NTrigrep {

using namespace NTrigrep::NTesting;

namespace {

////////////////////////////////////////////////////////////////////////////////

class TSearchTest
    : public ::testing::Test
{
protected:
    TTempDir Directory_;

    std::string GetPath(TStringBuf name) const
    {
        return std::string((Directory_.Path() / name).GetPath());
    }

    TFile WriteFile(const std::string& path, TStringBuf text)
    {
        TFile file(path.c_str(), CreateAlways | RdWr);
        file.Write(text.data(), text.size());
        return file;
    }
};

TEST_F(TSearchTest, MatchesRegexInByteAndLineRanges)
{
    auto path = GetPath("input.log");
    auto file = WriteFile(path, "outside\nbefore\nskip alert9\nan alert7\nafter");
    auto startPosition = file.GetPosition();

    std::vector<std::string> lines;
    std::vector<i64> lineIndexes;
    i64 matchCount = 0;
    auto session = CompileQuery({
        .IncludePatterns = {"alert[0-9]"},
        .ExcludePatterns = {"^skip"},
    })->CreateSession({
        .BeforeContextLineCount = 1,
        .AfterContextLineCount = 1,
        .ComputeLineNumbers = true,
        .ComputeMatchRanges = true,
        .LineConsumer = [&] (const TSearchLine& line) {
            lines.emplace_back(line.Text);
            lineIndexes.push_back(line.LineIndex.value_or(-1));
            if (line.Kind == ESearchLineKind::Match) {
                ++matchCount;
                EXPECT_EQ(line.MatchRanges.Size(), 1u);
                if (!line.MatchRanges.Empty()) {
                    EXPECT_EQ(line.MatchRanges[0].Begin, 3);
                    EXPECT_EQ(line.MatchRanges[0].End, 9);
                }
            } else {
                EXPECT_TRUE(line.MatchRanges.Empty());
            }
            return true;
        },
    });
    auto result = session->Search(file, path, {
        .ByteRange = TByteRange{.Begin = 8, .End = file.GetLength()},
        .LineRange = TLineRange{.Begin = 0, .End = 4},
    });

    EXPECT_TRUE(result.Complete) << ToString(result.Warnings);
    EXPECT_EQ(matchCount, 1);
    EXPECT_EQ(lines, (std::vector<std::string>{"before\n", "an alert7\n", "after\n"}));
    EXPECT_EQ(lineIndexes, (std::vector<i64>{1, 3, 4}));
    EXPECT_EQ(file.GetPosition(), startPosition);
}

TEST_F(TSearchTest, RejectsInvalidIndexSeekCost)
{
    auto query = CompileQuery({.IncludePatterns = {"match"}});
    for (auto seekCost : {i64{-1}, MaxIndexSeekCost + 1}) {
        EXPECT_THROW_WITH_SUBSTRING(
            query->CreateSession({.Index = {.SeekCost = seekCost}}),
            "Index seek cost must be in range");
    }
}

TEST_F(TSearchTest, WarnsOncePerFileAboutTruncatedLines)
{
    using namespace NTrigrep::NMatcher;

    auto path = GetPath("long.log");
    auto longLine = std::string(MaxLineLength, 'x') + "match\n";
    auto file = WriteFile(path, longLine);
    file.Write(longLine.data(), longLine.size());

    auto exactPath = GetPath("exact.log");
    auto exactFile = WriteFile(exactPath, std::string(MaxLineLength, 'x') + "\n");
    auto query = CompileQuery({.IncludePatterns = {"match"}});
    for (bool computeLineNumbers : {false, true}) {
        SCOPED_TRACE(computeLineNumbers);
        auto session = query->CreateSession({.ComputeLineNumbers = computeLineNumbers});
        auto result = session->Search(file, path);
        ASSERT_TRUE(result.Complete) << ToString(result.Error);
        ASSERT_EQ(result.Warnings.size(), 1u);
        EXPECT_EQ(result.Warnings[0].GetCode(), EErrorCode::LineTruncated);

        auto exactResult = session->Search(exactFile, exactPath);
        EXPECT_TRUE(exactResult.Complete) << ToString(exactResult.Error);
        EXPECT_TRUE(exactResult.Warnings.empty());
    }
}

TEST_F(TSearchTest, FinishesLineRangeWithoutReadingToEof)
{
    auto path = GetPath("input.log");
    auto file = WriteFile(path, "match\n" + std::string(1_MB, 'x'));
    int readCount = 0;
    i64 matchCount = 0;
    auto session = CompileQuery({.IncludePatterns = {"match"}})->CreateSession({
        .ReadThrottler = [&] (EReadSource, TReadCallback readCallback) {
            readCallback();
            ++readCount;
        },
        .LineConsumer = [&] (const TSearchLine& line) {
            matchCount += line.Kind == ESearchLineKind::Match;
            return true;
        },
    });

    auto result = session->Search(file, path, {.LineRange = TLineRange{.Begin = 0, .End = 1}});

    EXPECT_TRUE(result.Complete);
    EXPECT_EQ(matchCount, 1);
    int readsForLineRange = readCount;
    readCount = 0;
    EXPECT_GT(readsForLineRange, 0);
    EXPECT_TRUE(session->Search(file, path).Complete);
    EXPECT_EQ(matchCount, 2);
    EXPECT_LT(readsForLineRange + 1, readCount);
}

TEST_F(TSearchTest, ContextAndOutputLimitCarryAcrossFiles)
{
    auto firstPath = GetPath("first.log");
    auto secondPath = GetPath("second.log");
    auto first = WriteFile(firstPath, "before\n");
    auto second = WriteFile(secondPath, "match\nmatch\n");
    std::vector<std::string> lines;
    auto session = CompileQuery({.IncludePatterns = {"match"}})->CreateSession({
        .BeforeContextLineCount = 1,
        .LineConsumer = [&] (const TSearchLine& line) {
            if (lines.size() == 2) {
                return false;
            }
            lines.emplace_back(line.Text);
            return true;
        },
    });

    EXPECT_TRUE(session->Search(first, firstPath).Complete);
    auto result = session->Search(second, secondPath);
    EXPECT_FALSE(result.Complete);
    EXPECT_TRUE(result.Error.IsOK()) << ToString(result.Error);
    EXPECT_FALSE(session->Search(second, secondPath).Complete);
    EXPECT_EQ(lines, (std::vector<std::string>{"before\n", "match\n"}));
}

TEST_F(TSearchTest, StopsOnLastLineAfterDroppingOversizedContext)
{
    auto path = GetPath("input.log");
    auto contextPath = GetPath("context.log");
    auto context = WriteFile(contextPath, "oversized context\n");
    auto file = WriteFile(path, "match");
    std::vector<std::string> lines;
    auto session = CompileQuery({.IncludePatterns = {"match"}})->CreateSession({
        .BeforeContextLineCount = 1,
        .MaxContextBytes = 8,
        .LineConsumer = [&] (const TSearchLine& line) {
            lines.emplace_back(line.Text);
            return line.Kind != ESearchLineKind::Match;
        },
    });

    EXPECT_TRUE(session->Search(context, contextPath).Complete);
    auto result = session->Search(file, path);
    EXPECT_FALSE(result.Complete);
    EXPECT_TRUE(result.Error.IsOK()) << ToString(result.Error);
    EXPECT_EQ(lines, (std::vector<std::string>{"match\n"}));
}

TEST_F(TSearchTest, CountsGzipMatchesAndStopsOnRequest)
{
    auto path = GetPath("misnamed.log");
    {
        TFileOutput output(TString(path.c_str()));
        TZLibCompress gzip(&output, ZLib::GZip);
        gzip.Write("miss\nmatch\nmatch");
        gzip.Finish();
        output.Finish();
    }
    TFile file(path.c_str(), OpenExisting | RdOnly);
    auto query = CompileQuery({.IncludePatterns = {"match"}});
    i64 matchCount = 0;
    auto session = query->CreateSession({
        .LineConsumer = [&] (const TSearchLine& line) {
            matchCount += line.Kind == ESearchLineKind::Match;
            return true;
        },
    });
    auto result = session->Search(file, path, {.Codec = EInputCodec::Gzip});
    EXPECT_TRUE(result.Complete) << ToString(result.Warnings);
    EXPECT_EQ(matchCount, 2);

    bool read = false;
    auto stoppableSession = query->CreateSession({
        .ReadThrottler = [&] (EReadSource, TReadCallback readCallback) {
            readCallback();
            read = true;
        },
        .StopChecker = [&] { return read; },
    });
    auto stoppedResult = stoppableSession->Search(file, path, {.Codec = EInputCodec::Gzip});
    EXPECT_FALSE(stoppedResult.Complete);
    EXPECT_TRUE(stoppedResult.Error.IsOK()) << ToString(stoppedResult.Error);
}

TEST_F(TSearchTest, ReportsTruncatedGzipUnlessRecoveryIsEnabled)
{
    auto path = GetPath("input.log.gz");
    {
        TFileOutput output(TString(path.c_str()));
        TZLibCompress gzip(&output, ZLib::GZip);
        gzip.Write("match\n");
        gzip.Finish();
        output.Finish();
    }

    TFile file(path.c_str(), OpenExisting | RdWr);
    file.Resize(file.GetLength() - 1);
    auto query = CompileQuery({.IncludePatterns = {"match"}});
    auto strict = query->CreateSession({})->Search(file, path);
    EXPECT_FALSE(strict.Complete);
    EXPECT_THAT(ToString(strict.Error), ::testing::HasSubstr("unexpected EOF inside compressed stream"));

    std::string output;
    auto session = query->CreateSession({
        .LineConsumer = [&] (const TSearchLine& line) {
            output += line.Text;
            return true;
        },
    });
    auto recovered = session->Search(file, path, {.RecoverTruncatedTail = true});
    EXPECT_TRUE(recovered.Complete) << ToString(recovered.Error);
    EXPECT_EQ(output, "match\n");
}

TEST_F(TSearchTest, SearchesMultipleFramesWithLibzstdOnly)
{
    auto path = GetPath("input.log.zst");
    const std::string text = "skip\nbefore\nmatch0\nafter\nskip\nbefore\nmatch1\nafter\nskip\n";
    WriteIndexedLog(
        path,
        text,
        {
            static_cast<i64>(text.find("match0")),
            static_cast<i64>(text.find("match1")),
        },
        /*options*/ {});
    ASSERT_EQ(WalkZstdFrames(path).size(), 3u);
    TFile file(path.c_str(), OpenExisting | RdOnly);
    auto query = CompileQuery({.IncludePatterns = {"match[0-9]"}});
    auto pool = NConcurrency::CreateThreadPool(/*threadCount*/ 2, "Decode");

    for (bool useIndex : {false, true}) {
        SCOPED_TRACE(useIndex);
        for (bool computeLineNumbers : {false, true}) {
            SCOPED_TRACE(computeLineNumbers);
            for (const auto& invoker : {IInvokerPtr(), pool->GetInvoker()}) {
                SCOPED_TRACE(static_cast<bool>(invoker));
                TRecordingSink sink;
                auto session = query->CreateSession({
                    .BeforeContextLineCount = 1,
                    .AfterContextLineCount = 1,
                    .ComputeLineNumbers = computeLineNumbers,
                    .UseIndex = useIndex,
                    .UseFastZstdDecoder = false,
                    .LineConsumer = sink.GetLineConsumer(),
                    .DecodeInvoker = invoker,
                });
                auto result = session->Search(file, path);

                EXPECT_TRUE(result.Error.IsOK()) << ToString(result.Error);
                EXPECT_TRUE(result.Complete);
                EXPECT_TRUE(result.Warnings.empty()) << ToString(result.Warnings);
                EXPECT_EQ(sink.MatchCount, 2);
                EXPECT_EQ(sink.Writes, (std::vector<TWrite>{
                    {.Line = "before\n"},
                    {.Line = "match0\n"},
                    {.Line = "after\n"},
                    {.Line = "before\n", .Separated = true},
                    {.Line = "match1\n"},
                    {.Line = "after\n"},
                }));
            }
        }
    }
}

TEST_F(TSearchTest, ReportsZstdReadCallbackFailures)
{
    auto path = GetPath("input.log.zst");
    WriteYTZstdLog(path, "match\n", /*cuts*/ {});

    auto pool = NConcurrency::CreateThreadPool(/*threadCount*/ 1, "Decode");
    const auto callerThread = TThread::CurrentThreadId();
    TFile file(path.c_str(), OpenExisting | RdOnly);
    auto query = CompileQuery({.IncludePatterns = {"match"}});
    for (const auto& invoker : {IInvokerPtr(), pool->GetInvoker()}) {
        bool asynchronous = static_cast<bool>(invoker);
        SCOPED_TRACE(asynchronous);
        auto session = query->CreateSession({
            .ReadThrottler = [asynchronous, callerThread] (
                EReadSource,
                TReadCallback readCallback)
            {
                auto bytesRead = readCallback();
                if (bytesRead > 0 && (!asynchronous || TThread::CurrentThreadId() != callerThread)) {
                    THROW_ERROR_EXCEPTION("Input read callback failed");
                }
            },
            .LineConsumer = [] (const TSearchLine&) {
                ADD_FAILURE() << "Search emitted a line after a failed read";
                return true;
            },
            .DecodeInvoker = invoker,
        });

        auto result = session->Search(file, path);
        EXPECT_FALSE(result.Complete);
        EXPECT_TRUE(result.Warnings.empty());
        ASSERT_FALSE(result.Error.IsOK());
        EXPECT_EQ(result.Error.GetMessage(), "Input read callback failed");
    }
}

TEST_F(TSearchTest, UsesCompanionIndexAndFallsBackFromBadIndex)
{
    auto path = GetPath("input.log.zst");
    auto indexPath = path + DefaultIndexExtension;
    WriteIndexedLog(path, "miss\nalert7\n", /*cuts*/ {std::ssize("miss\n"_sb)}, {.ChunkSize = 1});

    TFile file(path.c_str(), OpenExisting | RdOnly);
    auto query = CompileQuery({.IncludePatterns = {"alert[0-9]"}});
    i64 indexBytesRead = 0;
    i64 matchCount = 0;
    auto session = query->CreateSession({
        .UseFastZstdDecoder = false,
        .ReadThrottler = [&] (EReadSource source, TReadCallback readCallback) {
            auto bytesRead = readCallback();
            if (source == EReadSource::Index) {
                indexBytesRead += bytesRead;
            }
        },
        .LineConsumer = [&] (const TSearchLine& line) {
            matchCount += line.Kind == ESearchLineKind::Match;
            return true;
        },
    });
    TSearchResult result;
    GetSyncInvoker()->Invoke(BIND([&] {
        result = session->Search(file, path);
    }));
    EXPECT_TRUE(result.Complete) << ToString(result.Warnings);
    EXPECT_EQ(matchCount, 1);
    EXPECT_TRUE(result.Warnings.empty());
    EXPECT_GT(indexBytesRead, 0);

    NIndex::TTrindexReader index(
        TFile(indexPath.c_str(), OpenExisting | RdOnly),
        file.GetLength(),
        /*maxFrameCount*/ 16);
    ASSERT_GE(index.GetChunkCount(), 2);
    i64 headerBytes = sizeof(NIndex::TIndexFileHeader) + index.GetChunkCount() * sizeof(NIndex::TChunkIndexHeader);
    i64 stoppedIndexBytesRead = 0;
    int readsAfterStop = 0;
    auto stoppableSession = query->CreateSession({
        .ReadThrottler = [&] (EReadSource source, TReadCallback readCallback) {
            auto bytesRead = readCallback();
            if (source == EReadSource::Index && bytesRead > 0) {
                readsAfterStop += stoppedIndexBytesRead > headerBytes;
                stoppedIndexBytesRead += bytesRead;
            }
        },
        .StopChecker = [&] {
            return stoppedIndexBytesRead > headerBytes;
        },
    });
    auto stoppedResult = stoppableSession->Search(file, path);
    EXPECT_FALSE(stoppedResult.Complete);
    EXPECT_TRUE(stoppedResult.Error.IsOK()) << ToString(stoppedResult.Error);
    EXPECT_TRUE(stoppedResult.Warnings.empty());
    EXPECT_EQ(readsAfterStop, 0);

    auto pool = NConcurrency::CreateThreadPool(/*threadCount*/ 2, "IndexSearch");
    const auto callerThread = TThread::CurrentThreadId();
    auto workerRead = NewPromise<void>();
    auto parallelSession = query->CreateSession({
        .ReadThrottler = [callerThread, workerRead] (
            EReadSource source,
            TReadCallback readCallback)
        {
            auto bytesRead = readCallback();
            if (source == EReadSource::Index && bytesRead > 0 && TThread::CurrentThreadId() != callerThread) {
                workerRead.TrySet();
            }
        },
        .StopChecker = [&] {
            EXPECT_EQ(TThread::CurrentThreadId(), callerThread);
            return workerRead.IsSet();
        },
        .DecodeInvoker = pool->GetInvoker(),
        .Index = {.IOPolicy = NIndex::EIndexIOPolicy::Ssd},
    });
    auto parallelResult = parallelSession->Search(file, path);
    pool->Shutdown();
    EXPECT_TRUE(workerRead.IsSet());
    EXPECT_FALSE(parallelResult.Complete);
    EXPECT_TRUE(parallelResult.Error.IsOK()) << ToString(parallelResult.Error);
    EXPECT_TRUE(parallelResult.Warnings.empty());

    for (auto failAfter : {i64(0), headerBytes}) {
        SCOPED_TRACE(failAfter);
        i64 bytesReadFromIndex = 0;
        auto failingSession = query->CreateSession({
            .ReadThrottler = [&] (EReadSource source, TReadCallback readCallback) {
                auto bytesRead = readCallback();
                if (source == EReadSource::Index) {
                    bytesReadFromIndex += bytesRead;
                    if (bytesReadFromIndex > failAfter) {
                        THROW_ERROR_EXCEPTION("Index read callback failed");
                    }
                }
            },
        });
        auto failedResult = failingSession->Search(file, path);
        EXPECT_FALSE(failedResult.Complete);
        EXPECT_TRUE(failedResult.Warnings.empty());
        ASSERT_FALSE(failedResult.Error.IsOK());
        EXPECT_THAT(ToString(failedResult.Error), ::testing::HasSubstr("Index read callback failed"));
    }

    WriteFile(indexPath, "Invalid index data");
    matchCount = 0;
    result = session->Search(file, path);
    EXPECT_TRUE(result.Error.IsOK()) << ToString(result.Error);
    EXPECT_TRUE(result.Complete) << ToString(result.Warnings);
    EXPECT_EQ(matchCount, 1);
    EXPECT_FALSE(result.Warnings.empty());
}

////////////////////////////////////////////////////////////////////////////////

} // namespace
} // namespace NYT::NTrigrep
