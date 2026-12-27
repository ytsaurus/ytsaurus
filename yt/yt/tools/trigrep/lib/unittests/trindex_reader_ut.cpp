#include <yt/yt/tools/trigrep/lib/unittests/lib/indexed_log.h>
#include <yt/yt/tools/trigrep/lib/unittests/lib/zstd_log.h>

#include <yt/yt/core/test_framework/framework.h>

#include <yt/yt/tools/trigrep/lib/search.h>

#include <yt/yt/tools/trigrep/lib/index/format.h>
#include <yt/yt/tools/trigrep/lib/index/helpers.h>
#include <yt/yt/tools/trigrep/lib/index/posting_codec.h>
#include <yt/yt/tools/trigrep/lib/index/trindex_reader.h>

#include <yt/yt/core/compression/zstd.h>

#include <library/cpp/yt/memory/non_null_ptr.h>

#include <util/folder/tempdir.h>

#include <util/generic/hash.h>
#include <util/generic/size_literals.h>

#include <util/stream/file.h>

#include <util/system/file.h>
#include <util/system/unaligned_mem.h>

#include <algorithm>
#include <cstddef>
#include <functional>
#include <numeric>
#include <optional>
#include <random>

namespace NYT::NTrigrep::NIndex {
namespace {

using namespace NTrigrep::NTesting;

////////////////////////////////////////////////////////////////////////////////

constexpr i64 FrameSize = 128_KB;
constexpr i64 TextSize = 3_MB;
constexpr i64 SyncTagSize = NCompression::NDetail::ZstdSyncTagSize;

i64 CountLines(TStringBuf frame)
{
    i64 newlineCount = std::count(frame.begin(), frame.end(), '\n');
    return newlineCount + (frame.empty() || frame.back() == '\n' ? 0 : 1);
}

std::string ReadFileContent(const std::string& path)
{
    TFile file(path.c_str(), OpenExisting | RdOnly);
    std::string data(file.GetLength(), '\0');
    file.Pload(data.data(), data.size(), 0);
    return data;
}

void WriteFileContent(const std::string& path, TStringBuf data)
{
    TFileOutput output(path.c_str());
    output.Write(data.data(), data.size());
    output.Finish();
}

TTrindexReader OpenReader(
    const std::string& indexPath,
    i64 logSize,
    int maxFrameCount = DefaultMaxIndexFrameCount)
{
    return TTrindexReader(TFile(indexPath.c_str(), OpenExisting | RdOnly), logSize, maxFrameCount);
}

void ReadEverything(const std::string& indexPath, i64 logSize)
{
    auto reader = OpenReader(indexPath, logSize);
    i64 outOfBoundCount = 0;
    for (int chunkIndex = 0; chunkIndex < reader.GetChunkCount(); ++chunkIndex) {
        auto chunk = reader.ReadChunk(chunkIndex);
        auto postingUpperBound = TTrindexReader::GetPostingUpperBound(chunk);
        for (int segmentIndex = 0; segmentIndex < std::ssize(chunk.Segments); ++segmentIndex) {
            auto segment = reader.ReadSegment(chunk, segmentIndex);
            for (int listIndex = 0; listIndex < chunk.Segments[segmentIndex].TrigramCount; ++listIndex) {
                for (auto posting : segment.GetList(listIndex)) {
                    outOfBoundCount += posting > postingUpperBound;
                }
            }
        }
    }
    EXPECT_EQ(outOfBoundCount, 0);
}

struct TReadOutcome
{
    std::string Stage;
    std::string Message;

    bool operator==(const TReadOutcome& other) const = default;
};

void PrintTo(const TReadOutcome& outcome, std::ostream* stream)
{
    *stream << outcome.Stage << ": " << outcome.Message;
}

TReadOutcome GetReadOutcome(const std::string& indexPath, i64 logSize)
{
    std::string stage = "open";
    try {
        auto reader = OpenReader(indexPath, logSize);
        for (int chunkIndex = 0; chunkIndex < reader.GetChunkCount(); ++chunkIndex) {
            stage = "chunk";
            auto chunk = reader.ReadChunk(chunkIndex);
            stage = "segment";
            for (int segmentIndex = 0; segmentIndex < std::ssize(chunk.Segments); ++segmentIndex) {
                auto segment = reader.ReadSegment(chunk, segmentIndex);
                for (int listIndex = 0; listIndex < chunk.Segments[segmentIndex].TrigramCount; ++listIndex) {
                    segment.GetList(listIndex);
                }
            }
        }
    } catch (const TErrorException& ex) {
        return {stage, ex.Error().GetMessage()};
    }
    return {"accepted", ""};
}

std::string WriteChunkTables(std::string index, const TTrindexChunk& chunk)
{
    auto offset = chunk.Offset;
    auto write = [&] (const void* data, i64 size) {
        std::copy_n(static_cast<const char*>(data), size, index.data() + offset);
        offset += size;
    };
    write(&chunk.Header, sizeof(chunk.Header));
    offset += std::ssize(chunk.Trigrams) * 3;
    write(chunk.Frames.data(), std::ssize(chunk.Frames) * sizeof(TFrameHeader));
    write(chunk.Blocks.data(), std::ssize(chunk.Blocks) * sizeof(TBlockHeader));
    write(chunk.Segments.data(), std::ssize(chunk.Segments) * sizeof(TIndexSegmentHeader));
    return index;
}

struct TTableCorruption
{
    std::string Name;
    std::function<void(TNonNullPtr<TTrindexChunk>)> Corrupt;
    TReadOutcome Outcome;
    int MinSegmentCount = 1;
};

void ExpectFramesMatch(const std::string& logPath, TStringBuf text, const std::vector<i64>& cuts)
{
    auto reader = OpenLogIndex(logPath);
    auto zstdFrames = WalkZstdFrames(logPath);
    auto frameTexts = SplitFrames(text, cuts);
    ASSERT_EQ(std::ssize(frameTexts), std::ssize(zstdFrames));

    int frameIndex = 0;
    for (int chunkIndex = 0; chunkIndex < reader.GetChunkCount(); ++chunkIndex) {
        auto chunk = reader.ReadChunk(chunkIndex);
        for (const auto& frame : chunk.Frames) {
            ASSERT_LT(frameIndex, std::ssize(zstdFrames));
            EXPECT_EQ(frame.InputStartOffset, zstdFrames[frameIndex].Offset) << frameIndex;
            EXPECT_EQ(frame.InputSize, zstdFrames[frameIndex].Size) << frameIndex;
            EXPECT_EQ(frame.LineCount, CountLines(frameTexts[frameIndex])) << frameIndex;
            ++frameIndex;
        }
    }
    EXPECT_EQ(frameIndex, std::ssize(zstdFrames));
}

void ExpectPostingsMatch(const std::string& logPath, TStringBuf text, const std::vector<i64>& cuts)
{
    auto reader = OpenLogIndex(logPath);
    auto frameTexts = SplitFrames(text, cuts);

    int frameIndex = 0;
    for (int chunkIndex = 0; chunkIndex < reader.GetChunkCount(); ++chunkIndex) {
        auto chunk = reader.ReadChunk(chunkIndex);

        THashMap<TTrigram, std::vector<TPosting>> expectedLists;
        int blockIndex = 0;
        i64 blockLinesLeft = chunk.Blocks.empty() ? 0 : chunk.Blocks[0].LineCount;
        for (int index = 0; index < chunk.Header.FrameCount; ++index) {
            ASSERT_LT(frameIndex, std::ssize(frameTexts));
            for (auto line : SplitLines(frameTexts[frameIndex])) {
                while (blockLinesLeft == 0) {
                    ++blockIndex;
                    ASSERT_LT(blockIndex, std::ssize(chunk.Blocks));
                    blockLinesLeft = chunk.Blocks[blockIndex].LineCount;
                }
                --blockLinesLeft;
                auto posting = MakePosting(blockIndex, GetLineFingerprint(line));
                for (int position = 0; position + 3 <= std::ssize(line); ++position) {
                    expectedLists[PackTrigram(line.data() + position)].push_back(posting);
                }
            }
            ++frameIndex;
        }

        std::vector<TTrigram> expectedTrigrams;
        for (auto& [trigram, list] : expectedLists) {
            std::sort(list.begin(), list.end());
            list.erase(std::unique(list.begin(), list.end()), list.end());
            expectedTrigrams.push_back(trigram);
        }
        std::sort(expectedTrigrams.begin(), expectedTrigrams.end());
        auto trigrams = chunk.Trigrams;
        std::sort(trigrams.begin(), trigrams.end());
        ASSERT_EQ(trigrams, expectedTrigrams) << chunkIndex;

        std::vector<std::optional<TPostingSegment>> segments(chunk.Segments.size());
        for (int position = 0; position < chunk.Header.IndexedTrigramCount; ++position) {
            auto segmentIndex = TTrindexReader::FindSegment(chunk, position);
            ASSERT_GE(segmentIndex, 0);
            ASSERT_LT(segmentIndex, std::ssize(segments));
            auto& segment = segments[segmentIndex];
            if (!segment) {
                segment.emplace(reader.ReadSegment(chunk, segmentIndex));
            }
            auto list = segment->GetList(position - chunk.SegmentFirstTrigram[segmentIndex]);
            ASSERT_EQ(std::vector<TPosting>(list.begin(), list.end()), expectedLists[chunk.Trigrams[position]])
                << chunkIndex << " " << position;
        }
    }
    EXPECT_EQ(frameIndex, std::ssize(frameTexts));
}

////////////////////////////////////////////////////////////////////////////////

class TTrindexReaderTest
    : public ::testing::TestWithParam<TIndexParams>
{
protected:
    const TTempDir TempDir_;

    std::string GetPath(const std::string& name) const
    {
        return TempDir_.Path().Child(TString(name)).GetPath();
    }

    std::vector<i64> WriteLog(const std::string& path, TStringBuf text) const
    {
        auto cuts = MakeYtWriterCuts(text, FrameSize);
        WriteIndexedLog(path, text, cuts, MakeSmallIndexOptions(GetParam().Format, GetParam().IndexSizeFactor));
        return cuts;
    }
};

TEST_P(TTrindexReaderTest, FramesMatchZstdFrames)
{
    auto path = GetPath("node.debug.log.zst");
    auto text = MakeTimedTextOfSize(TextSize, /*seed*/ 1);
    auto cuts = WriteLog(path, text);
    ExpectFramesMatch(path, text, cuts);

    auto reader = OpenLogIndex(path);
    EXPECT_EQ(reader.GetFormat(), GetParam().Format);
    EXPECT_GT(reader.GetChunkCount(), 1);
    int maxFrameBlockCount = 0;
    for (int chunkIndex = 0; chunkIndex < reader.GetChunkCount(); ++chunkIndex) {
        auto chunk = reader.ReadChunk(chunkIndex);
        for (const auto& frame : chunk.Frames) {
            maxFrameBlockCount = std::max(maxFrameBlockCount, frame.BlockCount);
        }
    }
    EXPECT_GT(maxFrameBlockCount, 1);
}

TEST_P(TTrindexReaderTest, ReportsReadsAndPrefetchToThrottler)
{
    auto path = GetPath("node.debug.log.zst");
    WriteLog(path, "one line\n");
    auto indexPath = path + DefaultIndexExtension;

    i64 totalBytesRead = 0;
    int callCount = 0;
    TTrindexReader reader(
        TFile(indexPath.c_str(), OpenExisting | RdOnly),
        TFile(path.c_str(), OpenExisting | RdOnly).GetLength(),
        DefaultMaxIndexFrameCount,
        /*readAdvisor*/ {},
        [&] (EReadSource source, TReadCallback readCallback) {
            auto bytesRead = readCallback();
            EXPECT_EQ(source, EReadSource::Index);
            totalBytesRead += bytesRead;
            ++callCount;
        });

    ASSERT_GT(reader.GetChunkCount(), 0);
    EXPECT_GT(totalBytesRead, 0);
    auto bytesReadBeforePrefetch = totalBytesRead;
    auto callCountBeforePrefetch = callCount;
    reader.AdviseTables(/*chunkIndex*/ 0);
    EXPECT_EQ(callCount, callCountBeforePrefetch + 1);
    EXPECT_EQ(totalBytesRead, bytesReadBeforePrefetch);
}

TEST_P(TTrindexReaderTest, PostingsMatchText)
{
    auto path = GetPath("node.debug.log.zst");
    auto text = MakeTimedTextOfSize(TextSize, /*seed*/ 1);
    auto cuts = WriteLog(path, text);
    ExpectPostingsMatch(path, text, cuts);

    auto reader = OpenLogIndex(path);
    int partialChunkCount = 0;
    int maxSegmentCount = 0;
    for (int chunkIndex = 0; chunkIndex < reader.GetChunkCount(); ++chunkIndex) {
        const auto& header = reader.GetChunkHeader(chunkIndex);
        partialChunkCount += header.IndexedTrigramCount < header.TrigramCount;
        maxSegmentCount = std::max(maxSegmentCount, header.SegmentCount);
    }
    if (GetParam().IndexSizeFactor > 1) {
        EXPECT_EQ(partialChunkCount, 0);
        EXPECT_GT(maxSegmentCount, 1);
    } else {
        EXPECT_GT(partialChunkCount, 0);
    }
}

TEST_P(TTrindexReaderTest, ListsMatchCodec)
{
    auto path = GetPath("node.debug.log.zst");
    auto text = MakeTimedTextOfSize(TextSize, /*seed*/ 1);
    WriteLog(path, text);

    auto reader = OpenLogIndex(path);
    TFile index((path + ".trindex").c_str(), OpenExisting | RdOnly);
    std::mt19937 random(1);
    for (int chunkIndex = 0; chunkIndex < reader.GetChunkCount(); ++chunkIndex) {
        auto chunk = reader.ReadChunk(chunkIndex);
        for (int segmentIndex = 0; segmentIndex < std::ssize(chunk.Segments); ++segmentIndex) {
            const auto& header = chunk.Segments[segmentIndex];
            std::string data(header.ByteSize + 16, '\0');
            index.Pload(data.data(), header.ByteSize, chunk.SegmentOffsets[segmentIndex]);
            std::vector<TPosting> postings(header.PostingCount);
            std::vector<TPosting*> listStarts(header.TrigramCount + 1);
            GetPostingCodec(GetParam().Format)->Decode(
                TRef(data.data(), header.ByteSize),
                header.TrigramCount,
                header.PostingCount,
                TTrindexReader::GetPostingUpperBound(chunk),
                postings.data(),
                listStarts.data());

            std::vector<int> order(header.TrigramCount);
            std::iota(order.begin(), order.end(), 0);
            std::shuffle(order.begin(), order.end(), random);
            auto segment = reader.ReadSegment(chunk, segmentIndex);
            for (auto listIndex : order) {
                auto list = segment.GetList(listIndex);
                ASSERT_EQ(
                    std::vector<TPosting>(list.begin(), list.end()),
                    std::vector<TPosting>(listStarts[listIndex], listStarts[listIndex + 1]))
                    << chunkIndex << " " << segmentIndex << " " << listIndex;
            }
            if (!order.empty()) {
                auto list = segment.GetList(order[0]);
                EXPECT_EQ(
                    std::vector<TPosting>(list.begin(), list.end()),
                    std::vector<TPosting>(listStarts[order[0]], listStarts[order[0] + 1]));
            }
        }
    }
}

TEST_P(TTrindexReaderTest, LongLineFrames)
{
    auto path = GetPath("node.debug.log.zst");
    auto text = MakeLongLineText(300_KB, 1);
    auto cuts = WriteLog(path, text);
    ASSERT_GT(std::ssize(cuts), 1);
    ExpectFramesMatch(path, text, cuts);
    ExpectPostingsMatch(path, text, cuts);

    auto reader = OpenLogIndex(path);
    int frameCount = 0;
    for (int chunkIndex = 0; chunkIndex < reader.GetChunkCount(); ++chunkIndex) {
        auto chunk = reader.ReadChunk(chunkIndex);
        for (const auto& frame : chunk.Frames) {
            EXPECT_EQ(frame.LineCount, 1);
            ++frameCount;
        }
    }
    EXPECT_EQ(frameCount, std::ssize(cuts) + 1);
}

TEST_P(TTrindexReaderTest, EmptyLog)
{
    auto path = GetPath("node.debug.log.zst");
    WriteLog(path, "");
    EXPECT_EQ(GetFileSize(path), 0);

    auto reader = OpenLogIndex(path);
    EXPECT_EQ(reader.GetFormat(), GetParam().Format);
    EXPECT_EQ(reader.GetChunkCount(), 0);
}

TEST_P(TTrindexReaderTest, RejectsTruncatedIndex)
{
    auto path = GetPath("node.debug.log.zst");
    WriteLog(path, MakeTimedTextOfSize(TextSize, /*seed*/ 1));
    auto logSize = GetFileSize(path);
    auto index = ReadFileContent(path + ".trindex");

    std::vector<i64> sizes = {0, 4, 8, 30, 64, 1000, std::ssize(index) - 1};
    for (int part = 1; part <= 10; ++part) {
        sizes.push_back(std::ssize(index) * part / 11);
    }
    auto brokenPath = GetPath("broken.trindex");
    for (auto size : sizes) {
        ASSERT_LT(size, std::ssize(index));
        WriteFileContent(brokenPath, TStringBuf(index).SubStr(0, size));
        EXPECT_THROW(ReadEverything(brokenPath, logSize), TErrorException) << size;
    }
}

TEST_P(TTrindexReaderTest, RejectsWrongLogSize)
{
    auto path = GetPath("node.debug.log.zst");
    WriteLog(path, MakeTimedTextOfSize(TextSize, /*seed*/ 1));
    auto logSize = GetFileSize(path);

    EXPECT_NO_THROW(ReadEverything(path + ".trindex", logSize));
    EXPECT_THROW(ReadEverything(path + ".trindex", logSize + 100), TErrorException);
    EXPECT_THROW(ReadEverything(path + ".trindex", logSize - 100), TErrorException);
}

TEST_P(TTrindexReaderTest, RejectsUnknownSignature)
{
    auto path = GetPath("node.debug.log.zst");
    WriteLog(path, MakeTimedTextOfSize(TextSize, /*seed*/ 1));
    auto index = ReadFileContent(path + ".trindex");
    index.replace(0, sizeof(TIndexFileHeader), "TRI00009");

    auto brokenPath = GetPath("broken.trindex");
    WriteFileContent(brokenPath, index);
    EXPECT_THROW(ReadEverything(brokenPath, GetFileSize(path)), TErrorException);
}

TEST_P(TTrindexReaderTest, RejectsShiftedFrameOffset)
{
    auto path = GetPath("node.debug.log.zst");
    WriteLog(path, MakeTimedTextOfSize(TextSize, /*seed*/ 1));
    auto logSize = GetFileSize(path);
    auto index = ReadFileContent(path + ".trindex");
    auto reader = OpenLogIndex(path);

    auto brokenPath = GetPath("broken.trindex");
    for (int chunkIndex = 0; chunkIndex < reader.GetChunkCount(); ++chunkIndex) {
        auto chunk = reader.ReadChunk(chunkIndex);
        for (int frameIndex = 0; frameIndex < std::ssize(chunk.Frames); ++frameIndex) {
            auto offset = chunk.Offset +
                sizeof(TChunkIndexHeader) +
                chunk.Header.TrigramCount * 3 +
                frameIndex * sizeof(TFrameHeader) +
                offsetof(TFrameHeader, InputStartOffset);
            auto broken = index;
            WriteUnaligned<i64>(broken.data() + offset, ReadUnaligned<i64>(broken.data() + offset) + 1);
            WriteFileContent(brokenPath, broken);
            EXPECT_THROW(ReadEverything(brokenPath, logSize), TErrorException) << chunkIndex << " " << frameIndex;
        }
    }
}

TEST_P(TTrindexReaderTest, SurvivesRandomSegmentBytes)
{
    auto path = GetPath("node.debug.log.zst");
    WriteLog(path, MakeTimedTextOfSize(TextSize, /*seed*/ 1));
    auto logSize = GetFileSize(path);
    auto index = ReadFileContent(path + ".trindex");
    auto reader = OpenLogIndex(path);

    auto brokenPath = GetPath("broken.trindex");
    std::mt19937 random(1);
    for (int chunkIndex = 0; chunkIndex < reader.GetChunkCount(); ++chunkIndex) {
        auto chunk = reader.ReadChunk(chunkIndex);
        i64 segmentCount = std::ssize(chunk.Segments);
        for (auto segmentIndex : std::vector<i64>{0, segmentCount / 2, segmentCount - 1}) {
            if (segmentIndex < 0 || segmentIndex >= segmentCount || chunk.Segments[segmentIndex].ByteSize == 0) {
                continue;
            }
            auto begin = chunk.SegmentOffsets[segmentIndex];
            auto size = chunk.Segments[segmentIndex].ByteSize;
            for (int attempt = 0; attempt < 4; ++attempt) {
                auto broken = index;
                if (attempt == 0) {
                    for (i64 position = begin; position < begin + size; ++position) {
                        broken[position] = static_cast<char>(random());
                    }
                } else {
                    broken[begin + random() % size] ^= static_cast<char>(1 + random() % 255);
                }
                WriteFileContent(brokenPath, broken);
                try {
                    ReadEverything(brokenPath, logSize);
                } catch (const TErrorException&) {
                }
            }
        }
    }
}

TEST_P(TTrindexReaderTest, LastChunkEndsAtLastFrame)
{
    auto path = GetPath("node.debug.log.zst");
    auto text = MakeTimedTextOfSize(/*size*/ 380_KB, /*seed*/ 3);
    auto cuts = WriteLog(path, text);
    ExpectFramesMatch(path, text, cuts);
    ExpectPostingsMatch(path, text, cuts);

    auto reader = OpenLogIndex(path);
    ASSERT_EQ(reader.GetChunkCount(), 1);
    const auto& header = reader.GetChunkHeader(0);
    EXPECT_EQ(header.InputStartOffset + header.InputSize, GetFileSize(path) - SyncTagSize);
}

TEST_P(TTrindexReaderTest, AcceptsBothChunkEnds)
{
    auto path = GetPath("node.debug.log.zst");
    WriteLog(path, MakeTimedTextOfSize(TextSize, /*seed*/ 1));

    auto reader = OpenLogIndex(path);
    int endsAtLastFrameCount = 0;
    int endsAfterSyncTagCount = 0;
    for (int chunkIndex = 0; chunkIndex < reader.GetChunkCount(); ++chunkIndex) {
        auto chunk = reader.ReadChunk(chunkIndex);
        ASSERT_FALSE(chunk.Frames.empty());
        auto chunkEnd = chunk.Header.InputStartOffset + chunk.Header.InputSize;
        auto frameEnd = chunk.Frames.back().InputStartOffset + chunk.Frames.back().InputSize;
        endsAtLastFrameCount += chunkEnd == frameEnd;
        endsAfterSyncTagCount += chunkEnd == frameEnd + SyncTagSize;
    }
    EXPECT_GT(endsAtLastFrameCount, 0);
    EXPECT_GT(endsAfterSyncTagCount, 0);
    EXPECT_EQ(endsAtLastFrameCount + endsAfterSyncTagCount, reader.GetChunkCount());
    EXPECT_EQ(GetReadOutcome(path + ".trindex", GetFileSize(path)), (TReadOutcome{"accepted", ""}));
}

TEST_P(TTrindexReaderTest, AcceptsEmptyFrameAtLogEnd)
{
    auto path = GetPath("node.debug.log.zst");
    WriteLog(path, MakeTimedTextOfSize(TextSize, /*seed*/ 1));
    auto lastChunkIndex = OpenLogIndex(path).GetChunkCount() - 1;
    auto lastChunk = OpenLogIndex(path).ReadChunk(lastChunkIndex);
    AppendEmptyFrameAtLogEnd(path);

    EXPECT_EQ(GetReadOutcome(path + ".trindex", GetFileSize(path)), (TReadOutcome{"accepted", ""}));
    auto chunk = OpenLogIndex(path).ReadChunk(lastChunkIndex);
    ASSERT_EQ(std::ssize(chunk.Frames), std::ssize(lastChunk.Frames) + 1);
    auto emptyFrame = chunk.Frames.back();
    EXPECT_EQ(emptyFrame.InputStartOffset, GetFileSize(path));
    EXPECT_EQ(emptyFrame.InputSize, 0);
    EXPECT_EQ(emptyFrame.LineCount, 0);
    EXPECT_EQ(emptyFrame.BlockCount, 0);
    EXPECT_EQ(chunk.Header.LineCount, lastChunk.Header.LineCount);
    EXPECT_EQ(chunk.Header.BlockCount, lastChunk.Header.BlockCount);
}

TEST_P(TTrindexReaderTest, RejectsCorruptedTables)
{
    auto path = GetPath("node.debug.log.zst");
    WriteLog(path, MakeTimedTextOfSize(TextSize, /*seed*/ 1));
    auto logSize = GetFileSize(path);
    auto index = ReadFileContent(path + ".trindex");
    auto original = OpenLogIndex(path).ReadChunk(1);
    ASSERT_GE(original.Header.FrameCount, 3);
    ASSERT_GE(original.Frames[0].BlockCount, 2);
    ASSERT_GE(original.Frames.back().BlockCount, 2);
    auto firstBlockCount = original.Frames[0].BlockCount;
    ASSERT_GT(original.Blocks[firstBlockCount].LineCount, 0);

    const TReadOutcome badHeader{"open", "Log index chunk 1 is inconsistent"};
    const TReadOutcome notCovering{"open", "Log index does not cover the log"};
    const TReadOutcome badTables{"chunk", "Log index chunk 1 is inconsistent"};

    std::vector<TTableCorruption> corruptions = {
        {"negative InputSize", [] (TNonNullPtr<TTrindexChunk> chunk) {
            chunk->Header.InputSize = -1;
        }, badHeader},
        {"negative SegmentsSize", [] (TNonNullPtr<TTrindexChunk> chunk) {
            chunk->Header.SegmentsSize = -1;
        }, badHeader},
        {"negative TrigramCount", [] (TNonNullPtr<TTrindexChunk> chunk) {
            chunk->Header.TrigramCount = -1;
        }, badHeader},
        {"negative IndexedTrigramCount", [] (TNonNullPtr<TTrindexChunk> chunk) {
            chunk->Header.IndexedTrigramCount = -1;
        }, badHeader},
        {"negative LineCount", [] (TNonNullPtr<TTrindexChunk> chunk) {
            chunk->Header.LineCount = -1;
        }, badHeader},
        {"negative FrameCount", [] (TNonNullPtr<TTrindexChunk> chunk) {
            chunk->Header.FrameCount = -1;
        }, badHeader},
        {"negative BlockCount", [] (TNonNullPtr<TTrindexChunk> chunk) {
            chunk->Header.BlockCount = -1;
            chunk->Header.IndexedTrigramCount = 0;
        }, badHeader},
        {"negative SegmentCount", [] (TNonNullPtr<TTrindexChunk> chunk) {
            chunk->Header.SegmentCount = -1;
        }, badHeader},
        {"IndexedTrigramCount above TrigramCount", [] (TNonNullPtr<TTrindexChunk> chunk) {
            chunk->Header.IndexedTrigramCount = chunk->Header.TrigramCount + 1;
        }, badHeader},
        {"BlockCount above MaxBlocksPerChunk", [] (TNonNullPtr<TTrindexChunk> chunk) {
            chunk->Header.BlockCount = static_cast<i32>(MaxBlocksPerChunk) + 1;
        }, badHeader},
        {"TrigramCount above TotalTrigramCount", [] (TNonNullPtr<TTrindexChunk> chunk) {
            chunk->Header.TrigramCount = static_cast<i32>(TotalTrigramCount) + 1;
        }, badHeader},
        {"indexed trigrams without blocks", [] (TNonNullPtr<TTrindexChunk> chunk) {
            chunk->Header.BlockCount = 0;
        }, badHeader},
        {"chunk start after the previous chunk end", [] (TNonNullPtr<TTrindexChunk> chunk) {
            chunk->Header.InputStartOffset += 1;
        }, notCovering},
        {"chunk end past the log end", [&] (TNonNullPtr<TTrindexChunk> chunk) {
            chunk->Header.InputSize = logSize;
        }, notCovering},
        {"chunk LineCount off by one", [] (TNonNullPtr<TTrindexChunk> chunk) {
            chunk->Header.LineCount += 1;
        }, badTables},
        {"frame of zero size", [] (TNonNullPtr<TTrindexChunk> chunk) {
            auto& nextFrame = chunk->Frames[1];
            auto nextFrameEnd = nextFrame.InputStartOffset + nextFrame.InputSize;
            chunk->Frames[0].InputSize = 0;
            nextFrame.InputStartOffset = chunk->Frames[0].InputStartOffset + SyncTagSize;
            nextFrame.InputSize = nextFrameEnd - nextFrame.InputStartOffset;
        }, badTables},
        {"frame past the chunk end", [] (TNonNullPtr<TTrindexChunk> chunk) {
            chunk->Frames.back().InputSize += 1;
        }, badTables},
        {"frames stop short of the chunk end", [] (TNonNullPtr<TTrindexChunk> chunk) {
            chunk->Frames.back().InputSize -= 1;
        }, badTables},
        {"negative frame BlockCount", [] (TNonNullPtr<TTrindexChunk> chunk) {
            auto lastBlockOfFirstFrame = chunk->Frames[0].BlockCount - 1;
            chunk->Blocks[0].LineCount += chunk->Blocks[lastBlockOfFirstFrame].LineCount;
            chunk->Blocks[lastBlockOfFirstFrame].LineCount = 0;
            chunk->Frames[2].BlockCount += chunk->Frames[1].BlockCount + 1;
            chunk->Frames[2].LineCount += chunk->Frames[1].LineCount;
            chunk->Frames[1].BlockCount = -1;
            chunk->Frames[1].LineCount = 0;
        }, badTables},
        {"negative block LineCount", [] (TNonNullPtr<TTrindexChunk> chunk) {
            chunk->Blocks[1].LineCount += chunk->Blocks[0].LineCount + 1;
            chunk->Blocks[0].LineCount = -1;
        }, badTables},
        {"frame LineCount moved to the next frame", [] (TNonNullPtr<TTrindexChunk> chunk) {
            chunk->Frames[0].LineCount += 1;
            chunk->Frames[1].LineCount -= 1;
        }, badTables},
        {"block LineCount moved to the next frame", [&] (TNonNullPtr<TTrindexChunk> chunk) {
            chunk->Blocks[0].LineCount += 1;
            chunk->Blocks[firstBlockCount].LineCount -= 1;
        }, badTables},
        {"block moved to the next frame", [] (TNonNullPtr<TTrindexChunk> chunk) {
            chunk->Frames[0].BlockCount += 1;
            chunk->Frames[1].BlockCount -= 1;
        }, badTables},
        {"last block outside every frame", [] (TNonNullPtr<TTrindexChunk> chunk) {
            auto& lastFrame = chunk->Frames.back();
            auto lastBlock = chunk->Header.BlockCount - 1;
            chunk->Blocks[lastBlock - lastFrame.BlockCount + 1].LineCount += chunk->Blocks[lastBlock].LineCount;
            chunk->Blocks[lastBlock].LineCount = 0;
            lastFrame.BlockCount -= 1;
        }, badTables},
        {"negative segment PostingCount", [] (TNonNullPtr<TTrindexChunk> chunk) {
            chunk->Segments[0].PostingCount = -1;
        }, badTables},
        {"negative segment TrigramCount", [] (TNonNullPtr<TTrindexChunk> chunk) {
            chunk->Segments[1].TrigramCount += chunk->Segments[0].TrigramCount + 1;
            chunk->Segments[0].TrigramCount = -1;
        }, badTables, 2},
        {"segment TrigramCounts above IndexedTrigramCount", [] (TNonNullPtr<TTrindexChunk> chunk) {
            chunk->Segments.back().TrigramCount += 1;
        }, badTables},
        {"segment ByteSizes below SegmentsSize", [] (TNonNullPtr<TTrindexChunk> chunk) {
            chunk->Segments.back().ByteSize -= 1;
        }, badTables},
        {"frame BlockCount past the block table", [] (TNonNullPtr<TTrindexChunk> chunk) {
            chunk->Frames.back().BlockCount += 1;
        }, badTables},
        {"negative segment ByteSize", [] (TNonNullPtr<TTrindexChunk> chunk) {
            chunk->Segments[1].ByteSize += chunk->Segments[0].ByteSize + 1;
            chunk->Segments[0].ByteSize = -1;
        }, badTables, 2},
    };

    auto brokenPath = GetPath("broken.trindex");
    for (const auto& corruption : corruptions) {
        if (std::ssize(original.Segments) < corruption.MinSegmentCount) {
            continue;
        }
        auto chunk = original;
        corruption.Corrupt(GetPtr(chunk));
        WriteFileContent(brokenPath, WriteChunkTables(index, chunk));
        EXPECT_EQ(GetReadOutcome(brokenPath, logSize), corruption.Outcome) << corruption.Name;
    }
}

TEST_P(TTrindexReaderTest, RejectsChunkWithoutFrames)
{
    auto path = GetPath("node.debug.log.zst");
    WriteLog(path, MakeTimedTextOfSize(TextSize, /*seed*/ 1));
    auto index = ReadFileContent(path + ".trindex");
    auto reader = OpenLogIndex(path);
    ASSERT_GE(reader.GetChunkCount(), 3);
    auto chunk = reader.ReadChunk(1);
    auto nextChunkOffset = reader.ReadChunk(2).Offset;

    auto header = chunk.Header;
    header.SegmentsSize = 0;
    header.TrigramCount = 0;
    header.IndexedTrigramCount = 0;
    header.LineCount = 0;
    header.FrameCount = 0;
    header.BlockCount = 0;
    header.SegmentCount = 0;
    auto broken = index.substr(0, chunk.Offset) +
        std::string(reinterpret_cast<const char*>(&header), sizeof(header)) +
        index.substr(nextChunkOffset);

    auto brokenPath = GetPath("broken.trindex");
    WriteFileContent(brokenPath, broken);
    EXPECT_EQ(GetReadOutcome(brokenPath, GetFileSize(path)), (TReadOutcome{"open", "Log index chunk 1 is inconsistent"}));
}

TEST_P(TTrindexReaderTest, RejectsIndexWithMoreFramesThanLimit)
{
    auto path = GetPath("node.debug.log.zst");
    WriteLog(path, MakeTimedTextOfSize(TextSize, /*seed*/ 1));
    auto reader = OpenLogIndex(path);
    ASSERT_GE(reader.GetChunkCount(), 2);
    int frameCount = 0;
    for (int chunkIndex = 0; chunkIndex < reader.GetChunkCount(); ++chunkIndex) {
        frameCount += reader.GetChunkHeader(chunkIndex).FrameCount;
    }

    EXPECT_EQ(OpenReader(path + ".trindex", GetFileSize(path), frameCount).GetChunkCount(), reader.GetChunkCount());
    EXPECT_THROW_WITH_SUBSTRING(
        OpenReader(path + ".trindex", GetFileSize(path), frameCount - 1),
        Format("Log index has more than %v frames", frameCount - 1));
}

TEST(TPostingSegmentTest, RejectsUnsortedV2Lists)
{
    auto decode = [] (const std::string& bytes) {
        TIndexSegmentHeader header{
            .TrigramCount = 1,
            .PostingCount = 0,
            .ByteSize = static_cast<i32>(bytes.size()),
        };
        TPostingSegment segment(TSharedRef::FromString(bytes), header, 511, EIndexFormat::V2);
        auto list = segment.GetList(0);
        return std::vector<TPosting>(list.begin(), list.end());
    };
    EXPECT_EQ(decode(std::string("\x3e\x00\x01\x02\x3f", 5)), (std::vector<TPosting>{1, 2}));
    EXPECT_EQ(decode(std::string("\x3d\x00\x03\x7d\x00\x00\x3f", 7)), (std::vector<TPosting>{3, 256}));
    EXPECT_THROW(decode(std::string("\x3e\x00\x02\x01\x3f", 5)), TErrorException);
    EXPECT_THROW(decode(std::string("\x3e\x00\x05\x05\x3f", 5)), TErrorException);
    EXPECT_THROW(decode(std::string("\x3d\x00\x07\x3d\x00\x03\x3f", 7)), TErrorException);
    EXPECT_THROW(decode(std::string("\x7d\x00\x00\x3d\x00\x09\x3f", 7)), TErrorException);
    EXPECT_THROW(decode(std::string("\x07\x00\xfa\x0a\x00\x3f", 6)), TErrorException);
}

TEST(TPostingSegmentTest, RejectsBrokenV3Lists)
{
    auto decode = [] (const std::string& bytes, int postingCount) {
        TIndexSegmentHeader header{
            .TrigramCount = 1,
            .PostingCount = postingCount,
            .ByteSize = static_cast<i32>(bytes.size()),
        };
        TPostingSegment(TSharedRef::FromString(bytes), header, 511, EIndexFormat::V3);
    };
    EXPECT_THROW(decode(std::string("\x00", 1), 1), TErrorException);
    EXPECT_THROW(decode(std::string("\x05", 1), 1), TErrorException);
    EXPECT_THROW(decode(std::string("\x81\x04", 2), 600), TErrorException);
    EXPECT_THROW(decode(std::string("\x01", 1), 1), TErrorException);
}

INSTANTIATE_TEST_SUITE_P(
    ,
    TTrindexReaderTest,
    ::testing::Values(
        TIndexParams{EIndexFormat::V2, 100.0},
        TIndexParams{EIndexFormat::V2, 0.001},
        TIndexParams{EIndexFormat::V3, 100.0},
        TIndexParams{EIndexFormat::V3, 0.001}));

////////////////////////////////////////////////////////////////////////////////

} // namespace
} // namespace NYT::NTrigrep::NIndex
