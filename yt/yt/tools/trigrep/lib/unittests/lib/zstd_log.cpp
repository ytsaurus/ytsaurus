#include "zstd_log.h"

#include <yt/yt/core/logging/log_codec.h>
#include <yt/yt/core/logging/zstd_log_codec.h>

#include <util/generic/buffer.h>

#include <util/stream/file.h>

#include <util/system/file.h>

#include <random>

namespace NYT::NTrigrep::NTesting {

using namespace NTrigrep::NIO;

////////////////////////////////////////////////////////////////////////////////

void WriteYtZstdLog(const std::string& path, TStringBuf text, const std::vector<i64>& cuts)
{
    auto codec = NLogging::CreateZstdLogCodec();
    TBuffer output;
    i64 begin = 0;
    auto addFrame = [&] (i64 end) {
        TBuffer input(text.data() + begin, end - begin);
        codec->Compress(input, &output);
        codec->AddSyncTag(output.Size(), &output);
        begin = end;
    };
    for (auto cut : cuts) {
        addFrame(cut);
    }
    if (begin < std::ssize(text)) {
        addFrame(std::ssize(text));
    }
    TFileOutput file(path.c_str());
    file.Write(output.Data(), output.Size());
    file.Finish();
}

std::vector<i64> MakeEvenCuts(i64 textSize, i64 frameSize)
{
    std::vector<i64> cuts;
    for (i64 cut = frameSize; cut < textSize; cut += frameSize) {
        cuts.push_back(cut);
    }
    return cuts;
}

std::vector<TZstdFrame> WalkZstdFrames(const std::string& path)
{
    TFile file(path.c_str(), OpenExisting | RdOnly);
    TZstdFrameWalker walker(file, /*start*/ 0, file.GetLength());
    std::vector<TZstdFrame> frames;
    while (auto frame = walker.Next()) {
        frames.push_back(*frame);
    }
    return frames;
}

std::string MakeIncompressibleText(i64 size, int seed)
{
    std::mt19937 random(seed);
    std::uniform_int_distribution<int> distribution(0, 254);
    std::string text(size, '\0');
    for (auto& byte : text) {
        auto value = distribution(random);
        byte = static_cast<char>(value < '\n' ? value : value + 1);
    }
    return text;
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NTrigrep::NTesting
