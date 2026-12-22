#include "indexed_log.h"

#include "zstd_log.h"

#include <yt/yt/tools/trigrep/lib/public.h>
#include <yt/yt/tools/trigrep/lib/search.h>

#include <yt/yt/tools/trigrep/lib/io/zstd_reader.h>

#include <library/cpp/yt/string/format.h>

#include <util/generic/size_literals.h>

#include <util/stream/file.h>

#include <util/system/file.h>

#include <cstddef>
#include <random>

namespace NYT::NTrigrep::NTesting {

using namespace NTrigrep::NIndex;

////////////////////////////////////////////////////////////////////////////////

namespace {

class TNullIndexBuilderCallbacks
    : public IIndexBuilderCallbacks
{
public:
    void OnProgress(i64, i64) final
    { }
};

} // namespace

////////////////////////////////////////////////////////////////////////////////

std::string MakeTimedTextOfSize(i64 size, int seed)
{
    const std::vector<std::string> words = {"alpha", "beta", "gamma", "noise"};
    std::mt19937 random(seed);
    std::string text;
    for (int index = 0; std::ssize(text) < size; ++index) {
        text += Format(
            "2026-06-19 10:%02d:%02d,%06d\tD\tCat\tline %v %v\n",
            index / 60 % 60,
            index % 60,
            index % 1'000'000,
            index,
            words[random() % words.size()]);
    }
    return text;
}

std::string MakeLongLineText(i64 lineSize, int seed)
{
    const std::vector<std::string> words = {"alpha", "beta", "gamma", "noise"};
    std::mt19937 random(seed);
    std::string text = "2026-06-19 10:00:00,000000\tD\tCat\tline";
    while (std::ssize(text) < lineSize) {
        text += Format(" %v%v", words[random() % words.size()], random() % 1000);
    }
    text += '\n';
    return text;
}

std::vector<TStringBuf> SplitFrames(TStringBuf text, const std::vector<i64>& cuts)
{
    std::vector<TStringBuf> frames;
    i64 begin = 0;
    for (auto cut : cuts) {
        frames.push_back(text.SubStr(begin, cut - begin));
        begin = cut;
    }
    if (begin < std::ssize(text)) {
        frames.push_back(text.SubStr(begin));
    }
    return frames;
}

std::vector<TStringBuf> SplitLines(TStringBuf frame)
{
    std::vector<TStringBuf> lines;
    while (!frame.empty()) {
        lines.push_back(frame.NextTok('\n'));
    }
    return lines;
}

i64 GetFileSize(
    const std::string& path)
{
    return TFile(path.c_str(), OpenExisting | RdOnly).GetLength();
}

TTrindexReader OpenLogIndex(
    const std::string& logPath,
    NIO::TReadAdvisor readAdvisor)
{
    return TTrindexReader(
        TFile((logPath + DefaultIndexExtension).c_str(), OpenExisting | RdOnly),
        GetFileSize(logPath),
        DefaultMaxIndexFrameCount,
        std::move(readAdvisor));
}

std::vector<i64> MakeYtWriterCuts(TStringBuf text, i64 maxFrameSize)
{
    std::vector<i64> cuts;
    i64 begin = 0;
    while (begin < std::ssize(text)) {
        auto window = text.SubStr(begin, maxFrameSize);
        auto newline = window.rfind('\n');
        begin += newline == TStringBuf::npos ? std::ssize(window) : static_cast<i64>(newline) + 1;
        if (begin < std::ssize(text)) {
            cuts.push_back(begin);
        }
    }
    return cuts;
}

void WriteIndexedLog(
    const std::string& path,
    TStringBuf text,
    const std::vector<i64>& cuts,
    const TBuildIndexOptions& options)
{
    WriteYTZstdLog(path, text, cuts);
    auto reader = NIO::CreateSequentialZstdReader(path);
    TFileOutput output((path + DefaultIndexExtension).c_str());
    TNullIndexBuilderCallbacks callbacks;
    BuildIndex(reader.get(), &output, options, &callbacks);
    output.Finish();
}

TBuildIndexOptions MakeSmallIndexOptions(
    EIndexFormat format,
    double indexSizeFactor)
{
    return {
        .ChunkSize = 256_KB,
        .BlockSize = 16_KB,
        .IndexSegmentSize = 4_KB,
        .IndexSizeFactor = indexSizeFactor,
        .Format = format,
    };
}

void BreakFirstFrameLineCount(const std::string& logPath, int chunkIndex)
{
    auto chunk = OpenLogIndex(logPath).ReadChunk(chunkIndex);
    i32 lineCount = chunk.Frames[0].LineCount + 1;
    auto offset = chunk.Offset +
        sizeof(TChunkIndexHeader) +
        chunk.Header.TrigramCount * 3 +
        offsetof(TFrameHeader, LineCount);
    TFile((logPath + DefaultIndexExtension).c_str(), OpenExisting | RdWr).Pwrite(&lineCount, sizeof(lineCount), offset);
}

void AppendEmptyFrameAtLogEnd(const std::string& logPath)
{
    auto reader = OpenLogIndex(logPath);
    auto chunk = reader.ReadChunk(reader.GetChunkCount() - 1);
    auto logSize = GetFileSize(logPath);

    auto header = chunk.Header;
    header.InputSize = logSize - header.InputStartOffset;
    ++header.FrameCount;

    TFrameHeader frame;
    frame.InputStartOffset = logSize;

    TFile file((logPath + DefaultIndexExtension).c_str(), OpenExisting | RdWr);
    std::string index(file.GetLength(), '\0');
    file.Pload(index.data(), index.size(), 0);
    auto framesEnd = chunk.Offset +
        sizeof(TChunkIndexHeader) +
        chunk.Header.TrigramCount * 3 +
        std::ssize(chunk.Frames) * sizeof(TFrameHeader);
    index.replace(chunk.Offset, sizeof(header), reinterpret_cast<const char*>(&header), sizeof(header));
    index.insert(framesEnd, reinterpret_cast<const char*>(&frame), sizeof(frame));
    file.Pwrite(index.data(), index.size(), 0);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NTrigrep::NTesting
