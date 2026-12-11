#pragma once

#include <yt/yt/tools/trigrep/lib/index/index_builder.h>
#include <yt/yt/tools/trigrep/lib/index/trindex_reader.h>

#include <yt/yt/tools/trigrep/lib/io/public.h>

#include <util/generic/strbuf.h>

#include <string>
#include <vector>

namespace NYT::NTrigrep::NTesting {

////////////////////////////////////////////////////////////////////////////////

struct TIndexParams
{
    NIndex::EIndexFormat Format = NIndex::EIndexFormat::V2;
    double IndexSizeFactor = 0;
};

std::string MakeTimedTextOfSize(i64 size, int seed);
std::string MakeLongLineText(i64 lineSize, int seed);

std::vector<TStringBuf> SplitFrames(TStringBuf text, const std::vector<i64>& cuts);
std::vector<TStringBuf> SplitLines(TStringBuf frame);

i64 GetFileSize(
    const std::string& path);
NIndex::TTrindexReader OpenLogIndex(
    const std::string& logPath,
    NIO::TReadAdvisor readAdvisor = {});

std::vector<i64> MakeYtWriterCuts(TStringBuf text, i64 maxFrameSize);

void WriteIndexedLog(
    const std::string& path,
    TStringBuf text,
    const std::vector<i64>& cuts,
    const NIndex::TBuildIndexOptions& options);

NIndex::TBuildIndexOptions MakeSmallIndexOptions(
    NIndex::EIndexFormat format,
    double indexSizeFactor);

void BreakFirstFrameLineCount(const std::string& logPath, int chunkIndex);
void AppendEmptyFrameAtLogEnd(const std::string& logPath);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NTrigrep::NTesting
