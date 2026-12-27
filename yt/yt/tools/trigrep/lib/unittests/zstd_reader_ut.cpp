#include <yt/yt/tools/trigrep/lib/io/zstd_reader.h>

#include <yt/yt/core/test_framework/framework.h>

#include <yt/yt/core/actions/invoker_util.h>

#include <yt/yt/core/logging/appendable_compressed_file.h>
#include <yt/yt/core/logging/log_codec.h>
#include <yt/yt/core/logging/stream_output.h>
#include <yt/yt/core/logging/zstd_log_codec.h>

#include <library/cpp/streams/zstd/zstd.h>

#include <util/generic/buffer.h>

#include <util/stream/file.h>
#include <util/stream/str.h>

namespace NYT::NTrigrep::NIO {
namespace {

using namespace NLogging;

////////////////////////////////////////////////////////////////////////////////

std::string GenerateRandomLogFileName()
{
    return GenerateRandomFileName("log");
}

void WriteZstdLog(
    const std::string& fileName,
    TStringBuf payload,
    const TAppendableCompressedFileOptions& options)
{
    auto codec = CreateZstdLogCodec();
    // TODO(babenko): migrate to std::string
    TFile file(TString(fileName), CreateAlways);
    auto output = CreateAppendableCompressedFile(
        std::move(file),
        std::move(codec),
        GetSyncInvoker(),
        options);
    output->Write(payload);
    output->Flush();
}

std::vector<std::string> ReadZstdLogFrames(const std::string& fileName)
{
    std::vector<std::string> frames;
    auto reader = CreateSequentialZstdReader(fileName);
    while (auto frameReader = reader->TryBeginNextFrame()) {
        auto frame = frameReader->ReadAll();
        if (frame.empty()) {
            break;
        }
        frames.push_back(frame);
    }
    return frames;
}

////////////////////////////////////////////////////////////////////////////////

TEST(TZstdReaderTest, EmptyFile)
{
    auto fileName = GenerateRandomLogFileName();
    {
        TFileOutput output{TString(fileName)};
    }

    auto reader = CreateSequentialZstdReader(fileName);
    EXPECT_EQ(reader->GetTotalInputSize(), 0);
    EXPECT_EQ(reader->TryBeginNextFrame(), nullptr);
    EXPECT_EQ(reader->TryBeginNextFrame(), nullptr);
}

TEST(TZstdReaderTest, RejectsTruncatedFrameBeforeSyncTag)
{
    TStringStream compressed;
    TZstdCompress compressor(&compressed);
    compressor.Write("one log line\n");
    compressor.Finish();
    auto frame = compressed.Str();
    i64 damageOffset = std::ssize(frame) - 1;

    TBuffer syncTag;
    CreateZstdLogCodec()->AddSyncTag(damageOffset, &syncTag);

    auto fileName = GenerateRandomLogFileName();
    {
        TFileOutput output{TString(fileName)};
        output.Write(frame.data(), damageOffset);
        output.Write(syncTag.Data(), syncTag.Size());
        output.Write(frame);
        output.Finish();
    }

    auto reader = CreateSequentialZstdReader(fileName);
    auto firstFrame = reader->TryBeginNextFrame();
    ASSERT_TRUE(firstFrame);
    EXPECT_THROW_WITH_SUBSTRING(firstFrame->ReadAll(), "Incomplete block");
}

TEST(TZstdReaderTest, AllowBreakLines)
{
    auto fileName = GenerateRandomLogFileName();
    auto payload = std::string("first\nsecond");
    WriteZstdLog(fileName, payload, {.TryNotBreakLines = false});
    auto frames = ReadZstdLogFrames(fileName);
    auto expectedFrames = std::vector{payload};
    EXPECT_EQ(frames, expectedFrames);
}

TEST(TZstdReaderTest, TryNotBreakLines)
{
    auto fileName = GenerateRandomLogFileName();
    auto payload = std::string("first\nsecond\nthird");
    WriteZstdLog(fileName, payload, {.TryNotBreakLines = true});
    auto frames = ReadZstdLogFrames(fileName);
    auto expectedFrames = std::vector{std::string("first\nsecond\n"), std::string("third")};
    EXPECT_EQ(frames, expectedFrames);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace
} // namespace NYT::NTrigrep::NIO
