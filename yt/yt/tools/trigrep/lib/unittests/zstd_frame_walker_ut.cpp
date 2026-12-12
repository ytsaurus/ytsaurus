#include <yt/yt/tools/trigrep/lib/unittests/lib/zstd_log.h>

#include <yt/yt/core/test_framework/framework.h>

#include <yt/yt/tools/trigrep/lib/io/zstd_frame_walker.h>

#include <library/cpp/streams/zstd/zstd.h>

#include <contrib/libs/zstd/include/zstd.h>

#include <library/cpp/yt/memory/non_null_ptr.h>

#include <library/cpp/yt/string/format.h>

#include <util/folder/tempdir.h>

#include <util/generic/size_literals.h>

#include <util/stream/file.h>

namespace NYT::NTrigrep::NIO {
namespace {

using namespace NTrigrep::NTesting;

////////////////////////////////////////////////////////////////////////////////

class TZstdFrameWalkerTest
    : public ::testing::Test
{
protected:
    const TTempDir TempDir_;

    std::string GetPath(const std::string& name) const
    {
        return TempDir_.Path().Child(TString(name)).GetPath();
    }

    static std::string MakeText(int lineCount)
    {
        std::string text;
        for (int index = 0; index < lineCount; ++index) {
            text += Format("2026-06-19 10:00:%02d,%06d\tD\tCat\tline %v of the frame walk test\n", index / 1000 % 60, index % 1000, index);
        }
        return text;
    }

    static std::vector<TZstdFrame> WalkAll(TNonNullPtr<TZstdFrameWalker> walker)
    {
        std::vector<TZstdFrame> frames;
        while (auto frame = walker->Next()) {
            frames.push_back(*frame);
        }
        return frames;
    }

    static std::string DecodeFrames(const std::string& path, const std::vector<TZstdFrame>& frames)
    {
        TFile file(path.c_str(), OpenExisting | RdOnly);
        std::string text;
        for (const auto& frame : frames) {
            std::string compressed(frame.Size, '\0');
            EXPECT_EQ(static_cast<i64>(file.Pread(compressed.data(), compressed.size(), frame.Offset)), frame.Size);
            std::string decoded(frame.ContentSize, '\0');
            auto size = ZSTD_decompress(decoded.data(), decoded.size(), compressed.data(), compressed.size());
            EXPECT_FALSE(ZSTD_isError(size));
            text += decoded.substr(0, size);
        }
        return text;
    }

    static i64 GetFileSize(const std::string& path)
    {
        return TFile(path.c_str(), OpenExisting | RdOnly).GetLength();
    }
};

TEST_F(TZstdFrameWalkerTest, WalksFramesOfYtLog)
{
    auto path = GetPath("node.debug.log.zst");
    auto text = MakeText(/*lineCount*/ 5000);
    auto cuts = MakeEvenCuts(std::ssize(text), /*frameSize*/ 40_KB);
    WriteYTZstdLog(path, text, cuts);

    for (i64 windowSize : std::vector<i64>{ZstdFrameWalkWindowSize, 2_KB}) {
        TZstdFrameWalker walker(TFile(path.c_str(), OpenExisting | RdOnly), /*start*/ 0, GetFileSize(path), windowSize);
        auto frames = WalkAll(&walker);
        EXPECT_EQ(std::ssize(frames), std::ssize(cuts) + 1);
        EXPECT_EQ(DecodeFrames(path, frames), text);
        EXPECT_EQ(walker.GetOffset(), GetFileSize(path));
    }
}

TEST_F(TZstdFrameWalkerTest, WalksPartOfFile)
{
    auto path = GetPath("node.debug.log.zst");
    auto text = MakeText(/*lineCount*/ 3000);
    WriteYTZstdLog(path, text, MakeEvenCuts(std::ssize(text), /*frameSize*/ 30_KB));
    auto frames = WalkZstdFrames(path);
    ASSERT_GE(std::ssize(frames), 5);

    for (i64 windowSize : std::vector<i64>{ZstdFrameWalkWindowSize, 2_KB}) {
        TZstdFrameWalker walker(TFile(path.c_str(), OpenExisting | RdOnly), frames[1].Offset, frames[4].Offset, windowSize);
        EXPECT_EQ(WalkAll(&walker), (std::vector<TZstdFrame>{frames[1], frames[2], frames[3]}));
        EXPECT_EQ(walker.GetOffset(), frames[4].Offset);
    }
}

TEST_F(TZstdFrameWalkerTest, StopsAtOversizedFrame)
{
    auto path = GetPath("node.debug.log.zst");
    for (const auto& [lineCount, windowSize] : std::vector<std::pair<int, i64>>{{3000, 1_KB}, {150'000, ZstdFrameWalkWindowSize}}) {
        auto text = MakeText(lineCount);
        if (windowSize == ZstdFrameWalkWindowSize) {
            ASSERT_GT(std::ssize(text), MaxZstdFrameContentSize);
        }
        WriteYTZstdLog(path, text, /*cuts*/ {});
        TZstdFrameWalker walker(TFile(path.c_str(), OpenExisting | RdOnly), /*start*/ 0, GetFileSize(path), windowSize);
        EXPECT_FALSE(walker.Next());
        EXPECT_EQ(walker.GetOffset(), 0);
    }
}

TEST_F(TZstdFrameWalkerTest, StopsAtFrameWithoutContentSize)
{
    auto path = GetPath("node.info.log.zst");
    {
        TFileOutput output(path.c_str());
        TZstdCompress compressor(&output);
        compressor.Write(MakeText(/*lineCount*/ 2000));
        compressor.Finish();
        output.Finish();
    }
    {
        TFile file(path.c_str(), OpenExisting | RdOnly);
        std::string head(64, '\0');
        head.resize(file.Pread(head.data(), head.size(), /*offset*/ 0));
        ASSERT_EQ(ZSTD_getFrameContentSize(head.data(), head.size()), ZSTD_CONTENTSIZE_UNKNOWN);
    }
    TZstdFrameWalker walker(TFile(path.c_str(), OpenExisting | RdOnly), /*start*/ 0, GetFileSize(path));
    EXPECT_FALSE(walker.Next());
    EXPECT_EQ(walker.GetOffset(), 0);
}

TEST_F(TZstdFrameWalkerTest, StopsAtCutOffFrame)
{
    auto path = GetPath("node.debug.log.zst");
    auto text = MakeText(/*lineCount*/ 3000);
    WriteYTZstdLog(path, text, MakeEvenCuts(std::ssize(text), /*frameSize*/ 50_KB));
    auto frames = WalkZstdFrames(path);
    auto last = frames.back();
    TFile(path.c_str(), OpenExisting | RdWr).Resize(last.Offset + last.Size / 2);

    TZstdFrameWalker walker(TFile(path.c_str(), OpenExisting | RdOnly), /*start*/ 0, GetFileSize(path));
    frames.pop_back();
    EXPECT_EQ(WalkAll(&walker), frames);
    EXPECT_EQ(walker.GetOffset(), last.Offset);
}

TEST_F(TZstdFrameWalkerTest, StopsAtGarbage)
{
    auto path = GetPath("node.debug.log.zst");
    auto text = MakeText(/*lineCount*/ 3000);
    WriteYTZstdLog(path, text, MakeEvenCuts(std::ssize(text), /*frameSize*/ 50_KB));
    auto frames = WalkZstdFrames(path);
    ASSERT_GE(std::ssize(frames), 4);

    std::string bytes(GetFileSize(path), '\0');
    ASSERT_EQ(static_cast<i64>(TFile(path.c_str(), OpenExisting | RdOnly).Pread(bytes.data(), bytes.size(), /*offset*/ 0)), std::ssize(bytes));
    auto garbageOffset = frames[3].Offset;
    bytes.insert(garbageOffset, std::string(100, 'g'));
    {
        TFileOutput output(path.c_str());
        output.Write(bytes.data(), bytes.size());
        output.Finish();
    }

    TZstdFrameWalker walker(TFile(path.c_str(), OpenExisting | RdOnly), /*start*/ 0, GetFileSize(path));
    EXPECT_EQ(WalkAll(&walker), (std::vector<TZstdFrame>{frames[0], frames[1], frames[2]}));
    EXPECT_EQ(walker.GetOffset(), garbageOffset);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace
} // namespace NYT::NTrigrep::NIO
