#include "decoder_test_base.h"

#include <yt/yt/library/fast_zstd/fse_counts.h>

#include <contrib/libs/zstd/include/zstd.h>

#include <util/generic/size_literals.h>

#include <algorithm>
#include <array>
#include <memory>
#include <random>
#include <set>
#include <tuple>
#include <vector>

namespace NYT::NFastZstd {

using namespace NDetail;

namespace {

////////////////////////////////////////////////////////////////////////////////

std::string MakeSingleStreamHuffmanLiterals(TStringBuf tree, TStringBuf stream, i64 regeneratedSize)
{
    auto header = MakeCompressedLiteralsHeader(ELiteralsType::Compressed, /*fourStreams*/ false, regeneratedSize, tree.size() + stream.size());
    return header + std::string(tree) + std::string(stream);
}

TStringBuf GetSingleStreamTree(TStringBuf section)
{
    auto header = static_cast<ui8>(section[3]);
    return section.substr(3, header >= 128 ? 1 + (header - 127 + 1) / 2 : 1 + header);
}

std::string WrapFourStreamHuffmanLiterals(TStringBuf body, i64 regeneratedSize)
{
    auto header = MakeCompressedLiteralsHeader(ELiteralsType::Compressed, /*fourStreams*/ true, regeneratedSize, body.size());
    return header + std::string(body);
}

std::string MakeFourStreamHuffmanLiterals(TStringBuf tree, const std::array<size_t, 3>& jumpTable, TStringBuf streams, i64 regeneratedSize)
{
    std::string body(tree);
    for (auto size : jumpTable) {
        body.push_back(static_cast<char>(size));
        body.push_back(static_cast<char>(size >> 8));
    }
    return WrapFourStreamHuffmanLiterals(body + std::string(streams), regeneratedSize);
}

struct TFourStreamLiterals
{
    std::string Tree;
    std::array<std::string, 4> Streams;
};

TFourStreamLiterals SplitFourStreamLiterals(TStringBuf section)
{
    EXPECT_EQ((static_cast<ui8>(section[0]) >> 2) & 3, 1);
    TFourStreamLiterals literals;
    literals.Tree = std::string(GetSingleStreamTree(section));
    auto jumpTable = section.substr(3 + literals.Tree.size());
    auto streams = jumpTable.substr(6);
    size_t offset = 0;
    for (int index = 0; index < 4; ++index) {
        size_t size = index < 3
            ? static_cast<ui8>(jumpTable[2 * index]) | static_cast<ui8>(jumpTable[2 * index + 1]) << 8
            : streams.size() - offset;
        literals.Streams[index] = std::string(streams.substr(offset, size));
        offset += size;
    }
    return literals;
}

std::string JoinFourStreamLiterals(const TFourStreamLiterals& literals, i64 regeneratedSize)
{
    const auto& streams = literals.Streams;
    return MakeFourStreamHuffmanLiterals(
        literals.Tree,
        {streams[0].size(), streams[1].size(), streams[2].size()},
        streams[0] + streams[1] + streams[2] + streams[3],
        regeneratedSize);
}

TFourStreamLiterals EncodeFourStreamsBySegment(THuffmanLiterals* encoder, TStringBuf data)
{
    TFourStreamLiterals literals;
    literals.Tree = std::string(GetSingleStreamTree(encoder->Encode(data, /*fourStreams*/ false)));
    size_t segment = (data.size() + 3) / 4;
    for (int index = 0; index < 4; ++index) {
        auto part = data.substr(std::min(data.size(), index * segment), index < 3 ? segment : TStringBuf::npos);
        literals.Streams[index] = part.empty() ? std::string("\x01") : encoder->EncodeTreeless(part, /*fourStreams*/ false).substr(3);
    }
    return literals;
}

std::string MakeTwoSymbolText(i64 size)
{
    std::string data;
    for (i64 index = 0; index < size; ++index) {
        data.push_back(index % 3 == 0 ? 'x' : 'y');
    }
    return data;
}

std::string MakeTextWithUniformSegment(int uniformSegment)
{
    std::string data;
    for (int index = 0; index < 96; ++index) {
        data.push_back(index / 24 == uniformSegment ? 'a' : static_cast<char>('b' + index * 7 % 16));
    }
    return data;
}

std::string MakeEveryByteSkewedText(int seed)
{
    std::string text;
    for (int symbol = 0; symbol < 256; ++symbol) {
        text.push_back(static_cast<char>(symbol));
    }
    return text + MakeSkewedBytes(500, seed) + std::string(200, '\x7F');
}

////////////////////////////////////////////////////////////////////////////////

TEST_F(TFastZstdDecoderTest, DecodesRawAndRleBlocks)
{
    auto big = MakeRandomBytes(128_KB, /*seed*/ 1);
    auto frame = MakeFrameHeader(5 + 1000 + big.size())
        + MakeRawBlock("hello", /*last*/ false)
        + MakeRleBlock('x', 1000, /*last*/ false)
        + MakeRawBlock(big, /*last*/ true);
    ExpectDecodes(frame, "hello" + std::string(1000, 'x') + big);
}

TEST_F(TFastZstdDecoderTest, DecodesIncompressibleLibzstdFrames)
{
    for (bool checksum : {false, true}) {
        auto data = MakeRandomBytes(1_MB + 17, /*seed*/ 2);
        auto frame = CompressWithLibzstd(data, /*level*/ 1, checksum);
        ExpectDecodes(frame, data);
    }
}

TEST_F(TFastZstdDecoderTest, DecodesEmptyFrame)
{
    ExpectDecodes(MakeFrameHeader(0) + MakeRawBlock("", /*last*/ true), "");
}

TEST_F(TFastZstdDecoderTest, DecodesConcatenatedFrames)
{
    auto data = MakeRandomBytes(1000, /*seed*/ 7);
    auto input = MakeFrameHeader(5) + MakeRawBlock("hello", /*last*/ true)
        + MakeSingleSegmentFrameHeader(1000) + MakeRleBlock('x', 1000, /*last*/ true)
        + CompressWithLibzstd(data, /*level*/ 1, /*checksum*/ true);
    ExpectDecodes(input, "hello" + std::string(1000, 'x') + data);
}

TEST_F(TFastZstdDecoderTest, SkipsSkippableFrames)
{
    auto input = MakeSkippableFrame("metadata", /*magicVariant*/ 0)
        + MakeFrameHeader(5) + MakeRawBlock("hello", /*last*/ true)
        + MakeSkippableFrame("", /*magicVariant*/ 15)
        + MakeSkippableFrame(MakeRandomBytes(100, /*seed*/ 8), /*magicVariant*/ 3)
        + MakeSingleSegmentFrameHeader(1000) + MakeRleBlock('x', 1000, /*last*/ true);
    ExpectDecodes(input, "hello" + std::string(1000, 'x'));
}

TEST_F(TFastZstdDecoderTest, ReportsContentSize)
{
    auto frame = MakeFrameHeader(1000) + MakeRleBlock('a', 1000, /*last*/ true);
    EXPECT_EQ(TryGetContentSize({frame.data(), frame.size()}), 1000);
    EXPECT_EQ(TryGetContentSize({frame.data(), frame.size() - 1}), std::nullopt);
    auto windowed = MakeFrameHeaderWithoutContentSize(/*windowLog*/ 20) + MakeRleBlock('a', 1000, /*last*/ true);
    EXPECT_EQ(TryGetContentSize({windowed.data(), windowed.size()}), std::nullopt);
    auto data = MakeRandomBytes(100, /*seed*/ 3);
    auto withChecksum = CompressWithLibzstd(data, /*level*/ 1, /*checksum*/ true);
    EXPECT_EQ(TryGetContentSize({withChecksum.data(), withChecksum.size()}), 100);
    EXPECT_EQ(TryGetContentSize({withChecksum.data(), withChecksum.size() - 2}), std::nullopt);
    auto hugeWindow = MakeWindowedFrameHeader(1000, /*windowLog*/ 32) + MakeRleBlock('a', 1000, /*last*/ true);
    EXPECT_EQ(TryGetContentSize({hugeWindow.data(), hugeWindow.size()}), std::nullopt);
}

TEST_F(TFastZstdDecoderTest, RejectsUnsupportedFrames)
{
    std::string output(4096, '\0');
    auto withDictionary = MakeFrameHeader(10, /*dictionaryIdFlag*/ 1) + MakeRleBlock('a', 10, /*last*/ true);
    EXPECT_THROW(Decoder_->Decode({withDictionary.data(), withDictionary.size()}, {output.data(), output.size()}), TFastZstdUnsupported);
    auto windowed = MakeFrameHeaderWithoutContentSize(/*windowLog*/ 20) + MakeRleBlock('a', 10, /*last*/ true);
    EXPECT_THROW(Decoder_->Decode({windowed.data(), windowed.size()}, {output.data(), output.size()}), TFastZstdUnsupported);
    auto large = CompressWithLibzstd(MakeRandomBytes(5_MB, /*seed*/ 4), /*level*/ 1);
    ASSERT_GT(std::ssize(large), 4_MBs);
    std::string largeOutput(5_MB + OutputPadding, '\0');
    EXPECT_THROW(Decoder_->Decode({large.data(), large.size()}, {largeOutput.data(), largeOutput.size()}), TFastZstdUnsupported);
}

TEST_F(TFastZstdDecoderTest, RejectsFramesWithoutContentSizeFromLibzstd)
{
    auto data = MakeYtLikeText(200'000, /*seed*/ 700);
    std::unique_ptr<ZSTD_CCtx, decltype(&ZSTD_freeCCtx)> context(ZSTD_createCCtx(), &ZSTD_freeCCtx);
    ASSERT_FALSE(ZSTD_isError(ZSTD_CCtx_setParameter(context.get(), ZSTD_c_contentSizeFlag, 0)));
    std::vector<char> compressed(ZSTD_compressBound(data.size()));
    auto compressedSize = ZSTD_compress2(context.get(), compressed.data(), compressed.size(), data.data(), data.size());
    ASSERT_FALSE(ZSTD_isError(compressedSize));
    std::vector<char> frame(compressed.begin(), compressed.begin() + compressedSize);
    ASSERT_EQ(ZSTD_getFrameContentSize(frame.data(), frame.size()), ZSTD_CONTENTSIZE_UNKNOWN);
    std::vector<char> output(data.size() + OutputPadding);
    EXPECT_EQ(TryGetContentSize({frame.data(), frame.size()}), std::nullopt);
    EXPECT_THROW(Decoder_->Decode({frame.data(), frame.size()}, {output.data(), output.size()}), TFastZstdUnsupported);
}

TEST_F(TFastZstdDecoderTest, ChecksCompressedInputLimitExactly)
{
    constexpr TStringBuf Content = "hello";
    auto frame = MakeFrameHeader(Content.size()) + MakeRawBlock(Content, /*last*/ true);
    auto makeInput = [&] (i64 size) {
        auto padding = MakeSkippableFrame(std::string(size - std::ssize(frame) - 8, 'p'), /*magicVariant*/ 0);
        return MakeExactBuffer(padding + frame);
    };
    std::vector<char> output(Content.size() + OutputPadding);

    auto atLimit = makeInput(4_MBs);
    ASSERT_EQ(std::ssize(atLimit), 4_MBs);
    auto size = Decoder_->Decode({atLimit.data(), atLimit.size()}, {output.data(), output.size()});
    ASSERT_EQ(size, std::ssize(Content));
    EXPECT_EQ(TStringBuf(output.data(), size), Content);

    auto overLimit = makeInput(4_MBs + 1);
    ASSERT_EQ(std::ssize(overLimit), 4_MBs + 1);
    EXPECT_THROW(Decoder_->Decode({overLimit.data(), overLimit.size()}, {output.data(), output.size()}), TFastZstdUnsupported);
}

TEST_F(TFastZstdDecoderTest, RejectsCorruptFrames)
{
    auto truncated = MakeFrameHeader(1000) + MakeRawBlock(std::string(1000, 'a'), /*last*/ true);
    truncated.resize(truncated.size() - 10);
    ExpectCorrupt(truncated, /*contentSize*/ 1000);
    auto tooLong = MakeFrameHeader(10) + MakeRleBlock('a', 20, /*last*/ true);
    ExpectCorrupt(tooLong, /*contentSize*/ 10);
    auto frame = MakeFrameHeader(1000) + MakeRleBlock('a', 1000, /*last*/ true);
    ExpectCorrupt(frame, /*contentSize*/ 1000, /*padding*/ OutputPadding - 1);
}

TEST_F(TFastZstdDecoderTest, RejectsReservedFields)
{
    auto reservedBlockType = MakeFrameHeader(10) + MakeRawBlock("0123456789", /*last*/ true);
    reservedBlockType[MakeFrameHeader(10).size()] |= 0x6;
    auto reservedDescriptorBit = MakeFrameHeader(10) + MakeRleBlock('a', 10, /*last*/ true);
    reservedDescriptorBit[4] |= 0x8;
    for (const auto& frame : {reservedBlockType, reservedDescriptorBit}) {
        EXPECT_FALSE(DecompressesWithLibzstd(frame, 10));
        ExpectCorrupt(frame, 10);
    }
}

TEST_F(TFastZstdDecoderTest, RejectsTruncatedChecksum)
{
    auto data = MakeRandomBytes(1000, /*seed*/ 9);
    auto frame = CompressWithLibzstd(data, /*level*/ 1, /*checksum*/ true);
    frame.resize(frame.size() - 2);
    EXPECT_FALSE(DecompressesWithLibzstd(frame, data.size()));
    ExpectCorrupt(frame, data.size());
}

TEST_F(TFastZstdDecoderTest, RejectsBlocksLargerThanWindow)
{
    auto data = MakeRandomBytes(2048, /*seed*/ 5);
    std::vector<std::pair<std::string, i64>> rejectedByLibzstd = {
        {MakeSingleSegmentFrameHeader(100) + MakeLiteralOnlyBlock(MakeRawLiterals(data.substr(0, 100)), /*last*/ true), 100},
        {MakeSingleSegmentFrameHeader(100) + MakeRawBlock(data.substr(0, 101), /*last*/ true), 100},
        {MakeWindowedFrameHeader(2048, /*windowLog*/ 10) + MakeLiteralOnlyBlock(MakeRawLiterals(data), /*last*/ true), 2048},
        {MakeWindowedFrameHeader(2048, /*windowLog*/ 10) + MakeLiteralOnlyBlock(MakeRleLiterals('w', 2048), /*last*/ true), 2048},
        {MakeWindowedFrameHeader(100, /*windowLog*/ 32) + MakeRawBlock(data.substr(0, 100), /*last*/ true), 100},
    };
    for (const auto& [frame, contentSize] : rejectedByLibzstd) {
        EXPECT_FALSE(DecompressesWithLibzstd(frame, contentSize));
        EXPECT_FALSE(DecompressesWithLibzstdStreaming(frame, contentSize));
        ExpectCorrupt(frame, contentSize);
    }

    std::vector<std::pair<std::string, i64>> rejectedByLibzstdStreaming = {
        {MakeWindowedFrameHeader(2048, /*windowLog*/ 10) + MakeRawBlock(data, /*last*/ true), 2048},
        {MakeWindowedFrameHeader(2048, /*windowLog*/ 10) + MakeRleBlock('w', 2048, /*last*/ true), 2048},
    };
    for (const auto& [frame, contentSize] : rejectedByLibzstdStreaming) {
        EXPECT_FALSE(DecompressesWithLibzstdStreaming(frame, contentSize));
        ExpectCorrupt(frame, contentSize);
    }
}

TEST_F(TFastZstdDecoderTest, DecodesBlocksAsLargeAsWindow)
{
    auto data = MakeRandomBytes(2048, /*seed*/ 6);
    auto literals = data.substr(0, 1021);
    std::vector<std::pair<std::string, std::string>> frames = {
        {MakeWindowedFrameHeader(literals.size(), /*windowLog*/ 10) + MakeLiteralOnlyBlock(MakeRawLiterals(literals), /*last*/ true), literals},
        {
            MakeWindowedFrameHeader(2048, /*windowLog*/ 10) + MakeRawBlock(data.substr(0, 1024), /*last*/ false) + MakeRleBlock('w', 1024, /*last*/ true),
            data.substr(0, 1024) + std::string(1024, 'w'),
        },
        {MakeSingleSegmentFrameHeader(100) + MakeRawBlock(data.substr(0, 100), /*last*/ true), data.substr(0, 100)},
        {MakeWindowedFrameHeader(1024, /*windowLog*/ 10) + MakeLiteralOnlyBlock(MakeRleLiterals('w', 1024), /*last*/ true), std::string(1024, 'w')},
    };
    for (const auto& [frame, expected] : frames) {
        ExpectDecodes(frame, expected);
        EXPECT_TRUE(DecompressesWithLibzstdStreaming(frame, expected.size()));
    }
}

TEST_F(TFastZstdDecoderTest, DecodesRawAndRleLiteralSections)
{
    for (int size : {0, 1, 31, 32, 4095, 4096, 131'000}) {
        auto data = MakeRandomBytes(size, /*seed*/ size);
        ExpectDecodes(MakeFrameHeader(size) + MakeLiteralOnlyBlock(MakeRawLiterals(data), /*last*/ true), data);
        ExpectDecodes(MakeFrameHeader(size) + MakeLiteralOnlyBlock(MakeRleLiterals('q', size), /*last*/ true), std::string(size, 'q'));
    }
}

class TFastZstdHuffmanLiteralsTest
    : public TFastZstdDecoderTest
    , public ::testing::WithParamInterface<bool>
{ };

TEST_P(TFastZstdHuffmanLiteralsTest, DecodesHuffmanLiterals)
{
    bool fourStreams = GetParam();
    auto sizes = fourStreams
        ? std::vector<int>{256, 1023, 1024, 1025, 16383, 16384, static_cast<int>(64_KB), static_cast<int>(128_KB)}
        : std::vector<int>{2, 3, 17, 255, 1000, 1023};
    THuffmanLiterals encoder;
    for (int size : sizes) {
        for (const auto& data : {MakeYtLikeText(size, /*seed*/ size), MakeSkewedBytes(size, /*seed*/ size)}) {
            if (std::set<char>(data.begin(), data.end()).size() < 2) {
                continue;
            }
            auto frame = MakeFrameHeader(data.size()) + MakeLiteralOnlyBlock(encoder.Encode(data, fourStreams), /*last*/ true);
            ExpectDecodes(frame, data);
        }
    }
}

INSTANTIATE_TEST_SUITE_P(
    Streams,
    TFastZstdHuffmanLiteralsTest,
    ::testing::Bool());

TEST_F(TFastZstdDecoderTest, DecodesMixedBlocks)
{
    THuffmanLiterals encoder;
    auto text = MakeYtLikeText(900, /*seed*/ 5);
    auto raw = MakeRandomBytes(300, /*seed*/ 6);
    auto frame = MakeFrameHeader(text.size() + raw.size() + 50 + 7)
        + MakeLiteralOnlyBlock(encoder.Encode(text, /*fourStreams*/ false), /*last*/ false)
        + MakeLiteralOnlyBlock(MakeRawLiterals(raw), /*last*/ false)
        + MakeRleBlock('z', 50, /*last*/ false)
        + MakeLiteralOnlyBlock(MakeRleLiterals('y', 7), /*last*/ true);
    ExpectDecodes(frame, text + raw + std::string(50, 'z') + std::string(7, 'y'));
}

TEST_F(TFastZstdDecoderTest, RejectsTablesDeeperThanEleven)
{
    std::string data;
    i64 previous = 1;
    i64 current = 1;
    for (int symbol = 0; symbol < 20; ++symbol) {
        data += std::string(current, static_cast<char>('a' + symbol));
        std::tie(previous, current) = std::pair(current, previous + current);
    }
    THuffmanLiterals encoder;
    auto section = encoder.Encode(data, /*fourStreams*/ true, /*maxTableLog*/ 12);
    ASSERT_EQ(encoder.GetTableLog(), 12);
    auto frame = MakeFrameHeader(data.size()) + MakeLiteralOnlyBlock(section, /*last*/ true);
    std::string output(data.size() + OutputPadding, '\0');
    EXPECT_THROW(Decoder_->Decode({frame.data(), frame.size()}, {output.data(), output.size()}), TFastZstdUnsupported);
}

TEST_F(TFastZstdDecoderTest, RejectsHuffmanTreesLibzstdRejects)
{
    std::vector<std::pair<std::string, i64>> sections = {
        {MakeSingleStreamHuffmanLiterals("\x80\x20", "\x05", /*regeneratedSize*/ 2), 2},
        {MakeSingleStreamHuffmanLiterals("\x04\x10\xF8\x01\x01", "\x31", /*regeneratedSize*/ 3), 3},
        {MakeSingleStreamHuffmanLiterals("\x06\x11\xE0\xEF\x07\x41\x10", "\x07", /*regeneratedSize*/ 2), 2},
    };
    for (const auto& [section, contentSize] : sections) {
        auto frame = MakeFrameHeader(contentSize) + MakeLiteralOnlyBlock(section, /*last*/ true);
        EXPECT_FALSE(DecompressesWithLibzstd(frame, contentSize));
        ExpectCorrupt(frame, contentSize);
    }
}

TEST_F(TFastZstdDecoderTest, DecodesWeightTableAtLibzstdSymbolLimit)
{
    auto frame = MakeFrameHeader(2) + MakeLiteralOnlyBlock(MakeSingleStreamHuffmanLiterals("\x06\x11\xE0\xEF\x05\x41\x10", "\x07", /*regeneratedSize*/ 2), /*last*/ true);
    auto expected = DecompressWithLibzstd(frame, 2);
    ASSERT_TRUE(expected.has_value());
    ExpectDecodes(frame, *expected);
}

TEST_F(TFastZstdDecoderTest, ReportsWeightTablesWithManySymbolsAsUnsupported)
{
    std::string data;
    for (int index = 0; index < 200; ++index) {
        data.push_back(static_cast<char>(index % 13 == 0 ? 4 : index % 11 == 0 ? 3 : index % 7 == 0 ? 2 : index % 3 == 0 ? 1 : 0));
    }
    THuffmanLiterals encoder;
    auto section = encoder.Encode(data, /*fourStreams*/ false);
    auto tree = GetSingleStreamTree(section);
    ASSERT_GE(static_cast<ui8>(tree[0]), 128);
    std::string weights;
    for (int index = 0; index < static_cast<ui8>(tree[0]) - 127; ++index) {
        auto byte = static_cast<ui8>(tree[1 + index / 2]);
        weights.push_back(static_cast<char>(index % 2 == 0 ? byte >> 4 : byte & 15));
    }
    auto wideTree = MakeHuffmanTreeWithWideWeightTable(weights, /*symbolCount*/ 17);
    auto wideSection = MakeSingleStreamHuffmanLiterals(wideTree, section.substr(3 + tree.size()), data.size());
    auto frame = MakeFrameHeader(data.size()) + MakeLiteralOnlyBlock(wideSection, /*last*/ true);
    ASSERT_TRUE(DecompressesWithLibzstd(frame, data.size()));
    std::string output(data.size() + OutputPadding, '\0');
    EXPECT_THROW(Decoder_->Decode({frame.data(), frame.size()}, {output.data(), output.size()}), TFastZstdUnsupported);
}

TEST_F(TFastZstdDecoderTest, ReusesHuffmanTablesWithinFrameOnly)
{
    auto first = MakeYtLikeText(1000, /*seed*/ 11);
    auto second = MakeSkewedBytes(800, /*seed*/ 12);
    auto third = first.substr(100, 500);
    auto fourth = first.substr(300, 600);
    THuffmanLiterals firstEncoder;
    THuffmanLiterals secondEncoder;
    auto firstSection = firstEncoder.Encode(first, /*fourStreams*/ false);
    auto secondSection = secondEncoder.Encode(second, /*fourStreams*/ false);
    ASSERT_NE(GetSingleStreamTree(firstSection), GetSingleStreamTree(secondSection));
    auto firstTreeAgain = MakeLiteralOnlyBlock(
        MakeSingleStreamHuffmanLiterals(GetSingleStreamTree(firstSection), firstEncoder.EncodeTreeless(third, /*fourStreams*/ false).substr(3), third.size()),
        /*last*/ false);
    auto treeless = MakeLiteralOnlyBlock(firstEncoder.EncodeTreeless(fourth, /*fourStreams*/ false), /*last*/ true);

    auto frame = MakeFrameHeader(first.size() + second.size() + third.size() + fourth.size())
        + MakeLiteralOnlyBlock(firstSection, /*last*/ false)
        + MakeLiteralOnlyBlock(secondSection, /*last*/ false)
        + firstTreeAgain
        + treeless;
    auto expected = first + second + third + fourth;
    ExpectDecodes(frame, expected);

    auto repeatedFrame = MakeFrameHeader(third.size() + fourth.size()) + firstTreeAgain + treeless;
    ExpectDecodes(frame + repeatedFrame, expected + third + fourth);

    auto treelessFrame = MakeFrameHeader(fourth.size()) + treeless;
    EXPECT_FALSE(DecompressesWithLibzstd(frame + treelessFrame, expected.size() + fourth.size()));
    ExpectCorrupt(frame + treelessFrame, expected.size() + fourth.size());

    ExpectDecodes(frame, expected);
    EXPECT_FALSE(DecompressesWithLibzstd(treelessFrame, fourth.size()));
    ExpectCorrupt(treelessFrame, fourth.size());
}

TEST_F(TFastZstdDecoderTest, ForgetsHuffmanTableOfFrameThatThrew)
{
    THuffmanLiterals encoder;
    auto first = MakeYtLikeText(3000, /*seed*/ 21);
    auto second = first.substr(100, 2000);
    auto firstSection = encoder.Encode(first, /*fourStreams*/ true);
    auto probe = MakeFrameHeader(second.size()) + MakeLiteralOnlyBlock(encoder.EncodeTreeless(second, /*fourStreams*/ true), /*last*/ true);

    ExpectDecodes(
        MakeFrameHeader(first.size() + second.size())
            + MakeLiteralOnlyBlock(firstSection, /*last*/ false)
            + MakeLiteralOnlyBlock(encoder.EncodeTreeless(second, /*fourStreams*/ true), /*last*/ true),
        first + second);
    EXPECT_FALSE(DecompressesWithLibzstd(probe, second.size()));
    ExpectCorrupt(probe, second.size());

    std::vector<std::pair<std::string, i64>> throwingFrames = {
        {
            MakeFrameHeader(first.size() + 1000)
                + MakeLiteralOnlyBlock(firstSection, /*last*/ false)
                + MakeLiteralOnlyBlock(std::string(10, '\xFF'), /*last*/ true),
            first.size() + 1000,
        },
        {
            MakeFrameHeader(first.size() - 1) + MakeLiteralOnlyBlock(firstSection, /*last*/ true),
            first.size() - 1,
        },
    };
    for (const auto& [frame, contentSize] : throwingFrames) {
        EXPECT_FALSE(DecompressesWithLibzstd(frame, contentSize));
        ExpectCorrupt(frame, contentSize);
        ExpectCorrupt(probe, second.size());
    }
}

TEST_F(TFastZstdDecoderTest, DecodesStreamsNearInputStart)
{
    std::string data;
    for (int index = 0; index < 200; ++index) {
        data.push_back(static_cast<char>(index % 7 == 0 ? 2 : index % 3 == 0 ? 1 : 0));
    }
    THuffmanLiterals encoder;
    auto section = encoder.Encode(data, /*fourStreams*/ false);
    auto tree = GetSingleStreamTree(section);
    auto stream = section.substr(3 + tree.size());
    ASSERT_GE(static_cast<ui8>(tree[0]), 128);
    ASSERT_GE(stream.size(), 8u);
    auto header = MakeOneByteContentSizeFrameHeader(data.size());
    ASSERT_LT(header.size() + 3 + 3 + tree.size(), 16u);
    ExpectDecodes(header + MakeLiteralOnlyBlock(section, /*last*/ true), data);

    auto overrun = MakeOneByteContentSizeFrameHeader(255) + MakeLiteralOnlyBlock(MakeSingleStreamHuffmanLiterals(tree, stream, /*regeneratedSize*/ 255), /*last*/ true);
    EXPECT_FALSE(DecompressesWithLibzstd(overrun, 255));
    ExpectCorrupt(overrun, 255);
}

TEST_F(TFastZstdDecoderTest, DecodesFourStreamLiteralsWithShortStreams)
{
    for (int shortStream = 0; shortStream < 4; ++shortStream) {
        auto data = MakeTextWithUniformSegment(shortStream);
        THuffmanLiterals encoder;
        auto section = encoder.Encode(data, /*fourStreams*/ true);
        auto literals = SplitFourStreamLiterals(section);
        for (int index = 0; index < 4; ++index) {
            ASSERT_EQ(literals.Streams[index].size() < 8, index == shortStream);
        }
        ExpectDecodes(MakeFrameHeader(data.size()) + MakeLiteralOnlyBlock(section, /*last*/ true), data);
    }
}

TEST_F(TFastZstdDecoderTest, DecodesFourStreamEdgeSizes)
{
    std::vector<std::pair<std::string, std::string>> cases;
    for (int size : {6, 9}) {
        auto data = MakeTwoSymbolText(size);
        THuffmanLiterals encoder;
        auto literals = EncodeFourStreamsBySegment(&encoder, data);
        ASSERT_EQ(literals.Streams[3], "\x01");
        cases.emplace_back(data, JoinFourStreamLiterals(literals, size));
    }
    {
        auto data = MakeYtLikeText(1022, /*seed*/ 13);
        THuffmanLiterals encoder;
        cases.emplace_back(data, encoder.Encode(data, /*fourStreams*/ true));
    }
    std::vector<std::pair<int, std::array<size_t, 4>>> streamSizes = {
        {240, {8, 8, 8, 8}},
        {225, {8, 8, 8, 7}},
        {12, {1, 1, 1, 1}},
    };
    for (const auto& [size, expectedSizes] : streamSizes) {
        auto data = MakeTwoSymbolText(size);
        THuffmanLiterals encoder;
        auto section = encoder.Encode(data, /*fourStreams*/ true);
        auto literals = SplitFourStreamLiterals(section);
        for (int index = 0; index < 4; ++index) {
            ASSERT_EQ(literals.Streams[index].size(), expectedSizes[index]);
        }
        cases.emplace_back(data, section);
    }
    for (const auto& [data, section] : cases) {
        auto frame = MakeFrameHeader(data.size()) + MakeLiteralOnlyBlock(section, /*last*/ true);
        ASSERT_TRUE(DecompressesWithLibzstd(frame, data.size()));
        ExpectDecodes(frame, data);
    }
}

TEST_F(TFastZstdDecoderTest, RejectsMalformedFourStreamLiterals)
{
    for (bool shortSecondStream : {false, true}) {
        auto data = shortSecondStream ? MakeTextWithUniformSegment(/*uniformSegment*/ 1) : MakeYtLikeText(600, /*seed*/ 14);
        THuffmanLiterals encoder;
        auto literals = SplitFourStreamLiterals(encoder.Encode(data, /*fourStreams*/ true));
        for (int index = 0; index < 4; ++index) {
            ASSERT_EQ(literals.Streams[index].size() < 8, shortSecondStream && index == 1);
        }
        const auto& streams = literals.Streams;
        auto payload = streams[0] + streams[1] + streams[2] + streams[3];
        auto expectRejected = [&] (const std::string& name, const std::string& section, bool rejectedByLibzstd) {
            SCOPED_TRACE(name + (shortSecondStream ? ", short second stream" : ", long streams"));
            auto frame = MakeFrameHeader(data.size()) + MakeLiteralOnlyBlock(section, /*last*/ true);
            if (rejectedByLibzstd) {
                EXPECT_FALSE(DecompressesWithLibzstd(frame, data.size()));
            }
            ExpectCorrupt(frame, data.size());
        };

        expectRejected("jump table beyond the section", MakeFourStreamHuffmanLiterals(literals.Tree, {0xFFFF, streams[1].size(), streams[2].size()}, payload, data.size()), /*rejectedByLibzstd*/ true);
        expectRejected("empty fourth stream", MakeFourStreamHuffmanLiterals(literals.Tree, {streams[0].size(), streams[1].size(), streams[2].size() + streams[3].size()}, payload, data.size()), /*rejectedByLibzstd*/ true);
        auto body = JoinFourStreamLiterals(literals, data.size()).substr(3);
        for (int kept : {9, 5}) {
            expectRejected("truncated to " + std::to_string(kept) + " bytes", WrapFourStreamHuffmanLiterals(TStringBuf(body).substr(0, literals.Tree.size() + kept), data.size()), /*rejectedByLibzstd*/ true);
        }

        auto zeroEndMark = literals;
        zeroEndMark.Streams[1].back() = '\0';
        expectRejected("zero end mark", JoinFourStreamLiterals(zeroEndMark, data.size()), shortSecondStream);

        auto shiftedBoundary = literals;
        shiftedBoundary.Streams[0] += shiftedBoundary.Streams[1].front();
        shiftedBoundary.Streams[1].erase(0, 1);
        expectRejected("shifted stream boundary", JoinFourStreamLiterals(shiftedBoundary, data.size()), shortSecondStream);
    }

    std::vector<std::pair<i64, std::string>> fewLiterals;
    for (int size : {4, 5}) {
        THuffmanLiterals encoder;
        fewLiterals.emplace_back(size, JoinFourStreamLiterals(EncodeFourStreamsBySegment(&encoder, MakeTwoSymbolText(size)), size));
    }
    THuffmanLiterals encoder;
    auto tree = std::string(GetSingleStreamTree(encoder.Encode(MakeTwoSymbolText(12), /*fourStreams*/ false)));
    fewLiterals.emplace_back(0, MakeFourStreamHuffmanLiterals(tree, {1, 1, 1}, "\x01\x01\x01\x01", /*regeneratedSize*/ 0));
    for (const auto& [size, section] : fewLiterals) {
        SCOPED_TRACE(std::to_string(size) + " literals in four streams");
        auto frame = MakeFrameHeader(size) + MakeLiteralOnlyBlock(section, /*last*/ true);
        EXPECT_FALSE(DecompressesWithLibzstd(frame, size));
        ExpectCorrupt(frame, size);
    }
}

TEST_F(TFastZstdDecoderTest, DecodesTreelessSections)
{
    THuffmanLiterals encoder;
    auto first = MakeYtLikeText(100'000, /*seed*/ 7);
    auto second = first.substr(5000, 60'000);
    auto third = first.substr(300, 700);
    auto other = MakeSkewedBytes(20'000, /*seed*/ 8);
    auto otherTreeless = other.substr(100, 9000);

    THuffmanLiterals otherEncoder;
    auto frame = MakeFrameHeader(first.size() + second.size() + third.size() + other.size() + otherTreeless.size())
        + MakeLiteralOnlyBlock(encoder.Encode(first, /*fourStreams*/ true), /*last*/ false)
        + MakeLiteralOnlyBlock(encoder.EncodeTreeless(second, /*fourStreams*/ true), /*last*/ false)
        + MakeLiteralOnlyBlock(encoder.EncodeTreeless(third, /*fourStreams*/ false), /*last*/ false)
        + MakeLiteralOnlyBlock(otherEncoder.Encode(other, /*fourStreams*/ true), /*last*/ false)
        + MakeLiteralOnlyBlock(otherEncoder.EncodeTreeless(otherTreeless, /*fourStreams*/ true), /*last*/ true);
    ExpectDecodes(frame, first + second + third + other + otherTreeless);
}

TEST_F(TFastZstdDecoderTest, RejectsTreelessSectionWithoutTable)
{
    THuffmanLiterals encoder;
    auto data = MakeYtLikeText(5000, /*seed*/ 9);
    encoder.Encode(data, /*fourStreams*/ true);
    auto treeless = MakeFrameHeader(data.size()) + MakeLiteralOnlyBlock(encoder.EncodeTreeless(data, /*fourStreams*/ true), /*last*/ true);
    EXPECT_FALSE(DecompressesWithLibzstd(treeless, data.size()));
    ExpectCorrupt(treeless, data.size());

    auto withTable = MakeFrameHeader(data.size()) + MakeLiteralOnlyBlock(encoder.Encode(data, /*fourStreams*/ true), /*last*/ true);
    ExpectDecodes(withTable, data);
    ExpectCorrupt(treeless, data.size());
}

TEST_F(TFastZstdDecoderTest, MutatedFramesFailOrMatchLibzstd)
{
    THuffmanLiterals encoder;
    auto text = MakeYtLikeText(40'000, /*seed*/ 10);
    auto skewed = MakeSkewedBytes(700, /*seed*/ 11);
    std::vector<std::string> frames = {
        MakeFrameHeader(text.size() + 5000)
            + MakeLiteralOnlyBlock(encoder.Encode(text, /*fourStreams*/ true), /*last*/ false)
            + MakeLiteralOnlyBlock(encoder.EncodeTreeless(text.substr(0, 5000), /*fourStreams*/ true), /*last*/ true),
        MakeFrameHeader(skewed.size() + 100)
            + MakeLiteralOnlyBlock(encoder.Encode(skewed, /*fourStreams*/ false), /*last*/ false)
            + MakeRleBlock('r', 100, /*last*/ true),
    };
    std::vector<std::string> contents = {
        text + text.substr(0, 5000),
        skewed + std::string(100, 'r'),
    };
    std::mt19937 random(/*seed*/ 12);
    for (int frameIndex = 0; frameIndex < std::ssize(frames); ++frameIndex) {
        const auto& frame = frames[frameIndex];
        ExpectDecodes(frame, contents[frameIndex]);
        auto contentSize = TryGetContentSize({frame.data(), frame.size()});
        ASSERT_TRUE(contentSize.has_value());
        int accepted = 0;
        for (int trial = 0; trial < 3000; ++trial) {
            auto mutated = frame;
            int flipCount = 1 + static_cast<int>(random() % 4);
            for (int flip = 0; flip < flipCount; ++flip) {
                mutated[random() % mutated.size()] ^= static_cast<char>(1 << (random() % 8));
            }
            std::vector<char> input(mutated.begin(), mutated.end());
            std::vector<char> expected(*contentSize + 64);
            auto expectedSize = ZSTD_decompress(expected.data(), expected.size(), input.data(), input.size());
            std::vector<char> actual(*contentSize + OutputPadding);
            bool decoded = false;
            i64 size = 0;
            try {
                size = Decoder_->Decode({input.data(), input.size()}, {actual.data(), actual.size()});
                decoded = true;
            } catch (const std::runtime_error&) {
            }
            if (!decoded) {
                continue;
            }
            ++accepted;
            ASSERT_FALSE(ZSTD_isError(expectedSize)) << "frame " << frameIndex << " trial " << trial;
            ASSERT_EQ(size, static_cast<i64>(expectedSize)) << "frame " << frameIndex << " trial " << trial;
            ASSERT_TRUE(TStringBuf(actual.data(), size) == TStringBuf(expected.data(), size)) << "frame " << frameIndex << " trial " << trial;
        }
        EXPECT_GT(accepted, 1000) << "frame " << frameIndex;
    }
}

TEST_F(TFastZstdDecoderTest, DecodesFramesOfManyCompressedBlocks)
{
    for (int level : {1, 3, 7, 12}) {
        auto text = MakeYtLikeText(3_MBs + 12345, /*seed*/ level + 500);
        ExpectDecodes(CompressWithLibzstd(text, level), text);
    }
}

TEST_F(TFastZstdDecoderTest, DecodesLiteralPairsWithDifferentTables)
{
    auto flipHighBit = [] (std::string data) {
        for (auto& byte : data) {
            byte = static_cast<char>(byte ^ 0x80);
        }
        return data;
    };
    auto first = MakeYtLikeText(120'000, /*seed*/ 600);
    auto second = MakeSkewedBytes(90'001, /*seed*/ 601);
    auto third = flipHighBit(MakeYtLikeText(110'005, /*seed*/ 602));
    auto fifth = first.substr(1000, 70'003);
    auto sixth = flipHighBit(MakeSkewedBytes(100'007, /*seed*/ 603));
    THuffmanLiterals firstEncoder;
    THuffmanLiterals secondEncoder;
    THuffmanLiterals thirdEncoder;
    THuffmanLiterals sixthEncoder;
    auto firstSection = firstEncoder.Encode(first, /*fourStreams*/ true);
    auto frame = MakeFrameHeader(2 * first.size() + second.size() + third.size() + fifth.size() + sixth.size())
        + MakeLiteralOnlyBlock(firstSection, /*last*/ false)
        + MakeLiteralOnlyBlock(secondEncoder.Encode(second, /*fourStreams*/ true), /*last*/ false)
        + MakeLiteralOnlyBlock(thirdEncoder.Encode(third, /*fourStreams*/ true), /*last*/ false)
        + MakeLiteralOnlyBlock(firstSection, /*last*/ false)
        + MakeLiteralOnlyBlock(firstEncoder.EncodeTreeless(fifth, /*fourStreams*/ true), /*last*/ false)
        + MakeLiteralOnlyBlock(sixthEncoder.Encode(sixth, /*fourStreams*/ true), /*last*/ true);
    ExpectDecodes(frame, first + second + third + first + fifth + sixth);
}

TEST_F(TFastZstdDecoderTest, DecodesHuffmanWeightStreamsEndingNearInputEnd)
{
    constexpr size_t WeightStreamReach = NormalizedCountsReach + 8;
    auto source = MakeSkewedBytes(1000, /*seed*/ 44);
    THuffmanLiterals encoder;
    auto tree = MakeFseHuffmanTree(ReadHuffmanTreeWeights(GetSingleStreamTree(encoder.Encode(source, /*fourStreams*/ false))), /*tableLog*/ 6, /*lowProbabilityCounts*/ false);
    auto data = source.substr(0, 12);
    auto literals = MakeSingleStreamHuffmanLiterals(tree, encoder.EncodeTreeless(data, /*fourStreams*/ false).substr(3), data.size());
    size_t blockBytesAfterTree = literals.size() - 3 - 1 + 1 + 3;
    for (size_t bytesAfterTree = WeightStreamReach - 2; bytesAfterTree <= WeightStreamReach + 1; ++bytesAfterTree) {
        ASSERT_LE(blockBytesAfterTree, bytesAfterTree);
        auto raw = MakeRandomBytes(bytesAfterTree - blockBytesAfterTree, /*seed*/ bytesAfterTree);
        auto frame = MakeFrameHeader(data.size() + raw.size()) + MakeLiteralOnlyBlock(literals, /*last*/ false) + MakeRawBlock(raw, /*last*/ true);
        ExpectDecodes(frame, data + raw);
    }
}

TEST_F(TFastZstdDecoderTest, RejectsLongHuffmanWeightStreamsEndingNearInputEnd)
{
    constexpr TStringBuf SingleWeightCounts = "\xF1\x07";
    auto description = std::string(SingleWeightCounts) + std::string(127 - SingleWeightCounts.size(), '\xFF');
    auto tree = std::string(1, static_cast<char>(description.size())) + description;
    for (int streamSize = 1; streamSize <= 5; ++streamSize) {
        for (int rawSize = -1; rawSize <= (streamSize == 1 ? 5 : -1); ++rawSize) {
            auto literals = MakeSingleStreamHuffmanLiterals(tree, std::string(streamSize, '\x81'), /*regeneratedSize*/ 4);
            auto frame = MakeFrameHeader(4 + std::max(rawSize, 0)) + MakeLiteralOnlyBlock(literals, /*last*/ rawSize < 0);
            if (rawSize >= 0) {
                frame += MakeRawBlock(std::string(rawSize, 'r'), /*last*/ true);
            }
            EXPECT_FALSE(DecompressesWithLibzstd(frame, 4 + std::max(rawSize, 0)));
            ExpectCorrupt(frame, 4 + std::max(rawSize, 0));
        }
    }
}

TEST_F(TFastZstdDecoderTest, DecodesHuffmanTreesOf255WeightsAndRejects256)
{
    auto source = MakeEveryByteSkewedText(/*seed*/ 45);
    THuffmanLiterals encoder;
    auto section = encoder.Encode(source, /*fourStreams*/ false);
    auto tree = GetSingleStreamTree(section);
    auto stream = section.substr(3 + tree.size());
    auto weights = ReadHuffmanTreeWeights(tree);
    ASSERT_EQ(weights.size(), 255u);
    ExpectDecodes(MakeFrameHeader(source.size()) + MakeLiteralOnlyBlock(section, /*last*/ true), source);

    auto rebuilt = MakeFseHuffmanTree(weights, /*tableLog*/ 6, /*lowProbabilityCounts*/ false);
    ASSERT_EQ(ReadHuffmanTreeWeights(rebuilt), weights);
    ExpectDecodes(MakeFrameHeader(source.size()) + MakeLiteralOnlyBlock(MakeSingleStreamHuffmanLiterals(rebuilt, stream, source.size()), /*last*/ true), source);

    auto splitIt = std::find(weights.begin(), weights.end(), 2);
    ASSERT_NE(splitIt, weights.end());
    *splitIt = 1;
    weights.push_back(1);
    auto tooMany = MakeFseHuffmanTree(weights, /*tableLog*/ 6, /*lowProbabilityCounts*/ false);
    auto frame = MakeFrameHeader(source.size()) + MakeLiteralOnlyBlock(MakeSingleStreamHuffmanLiterals(tooMany, stream, source.size()), /*last*/ true);
    EXPECT_FALSE(DecompressesWithLibzstd(frame, source.size()));
    ExpectCorrupt(frame, source.size());
    try {
        DecodeNextToGuardPages(frame, source.size());
        ADD_FAILURE() << "A Huffman tree of 256 weights was accepted";
    } catch (const std::exception& error) {
        EXPECT_NE(std::string(error.what()).find("too many Huffman weights"), std::string::npos) << error.what();
    }
}

TEST_F(TFastZstdDecoderTest, DecodesHuffmanWeightTablesWithLowProbabilityCells)
{
    for (int seed : {46, 47, 48}) {
        auto source = MakeEveryByteSkewedText(seed);
        THuffmanLiterals encoder;
        auto section = encoder.Encode(source, /*fourStreams*/ false);
        auto tree = GetSingleStreamTree(section);
        auto stream = section.substr(3 + tree.size());
        auto weights = ReadHuffmanTreeWeights(tree);
        for (int tableLog : {5, 6}) {
            auto rebuilt = MakeFseHuffmanTree(weights, tableLog, /*lowProbabilityCounts*/ true);
            ASSERT_GT(CountLowProbabilityWeights(rebuilt), 0);
            ASSERT_EQ(ReadHuffmanTreeWeights(rebuilt), weights);
            ExpectDecodes(MakeFrameHeader(source.size()) + MakeLiteralOnlyBlock(MakeSingleStreamHuffmanLiterals(rebuilt, stream, source.size()), /*last*/ true), source);
        }
    }
}

////////////////////////////////////////////////////////////////////////////////

} // namespace
} // namespace NYT::NFastZstd
