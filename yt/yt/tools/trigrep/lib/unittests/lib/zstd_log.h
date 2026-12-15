#pragma once

#include <yt/yt/tools/trigrep/lib/io/zstd_frame_walker.h>

#include <util/generic/strbuf.h>

#include <string>
#include <vector>

namespace NYT::NTrigrep::NTesting {

////////////////////////////////////////////////////////////////////////////////

void WriteYTZstdLog(const std::string& path, TStringBuf text, const std::vector<i64>& cuts);
std::vector<i64> MakeEvenCuts(i64 textSize, i64 frameSize);
std::vector<NIO::TZstdFrame> WalkZstdFrames(const std::string& path);
std::string MakeIncompressibleText(i64 size, int seed);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NTrigrep::NTesting
