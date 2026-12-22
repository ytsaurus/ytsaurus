#include "decoder_test_base.h"

#include <yt/yt/library/fast_zstd/literals.h>

#include <algorithm>
#include <array>
#include <string>

namespace NYT::NFastZstd {

using namespace NDetail;

namespace {

////////////////////////////////////////////////////////////////////////////////

constexpr char LongestCodeSymbol = 10;
constexpr int LongestCodeBits = 11;

std::string MakeLongestCodeTree()
{
    constexpr std::array<int, 11> Weights = {11, 10, 9, 8, 7, 6, 5, 4, 3, 2, 1};
    std::string tree(1, static_cast<char>(127 + Weights.size()));
    for (size_t index = 0; index < Weights.size(); index += 2) {
        int low = index + 1 < Weights.size() ? Weights[index + 1] : 0;
        tree.push_back(static_cast<char>((Weights[index] << 4) | low));
    }
    return tree;
}

std::string MakeLongestCodeStream(size_t symbolCount)
{
    return MakeZeroBitstream(LongestCodeBits * symbolCount);
}

std::string MakeTreeSection(size_t regeneratedSize)
{
    auto tree = MakeLongestCodeTree();
    auto stream = MakeLongestCodeStream(regeneratedSize);
    return MakeCompressedLiteralsHeader(ELiteralsType::Compressed, /*fourStreams*/ false, regeneratedSize, tree.size() + stream.size()) + tree + stream;
}

std::string MakeTreelessFourStreamSection(size_t regeneratedSize, const std::array<std::string, 4>& streams)
{
    std::string jumpTable;
    size_t compressedSize = 6;
    for (int index = 0; index < 4; ++index) {
        if (index < 3) {
            jumpTable.push_back(static_cast<char>(streams[index].size()));
            jumpTable.push_back(static_cast<char>(streams[index].size() >> 8));
        }
        compressedSize += streams[index].size();
    }
    return MakeCompressedLiteralsHeader(ELiteralsType::Treeless, /*fourStreams*/ true, regeneratedSize, compressedSize) + jumpTable + streams[0] + streams[1] + streams[2] + streams[3];
}

std::array<size_t, 4> GetStreamLengths(size_t regeneratedSize)
{
    size_t segment = (regeneratedSize + 3) / 4;
    return {segment, segment, segment, regeneratedSize - 3 * segment};
}

////////////////////////////////////////////////////////////////////////////////

class TLiteralsDecoderTest
    : public ::testing::Test
{
protected:
    void SetUp() override
    {
        if (!IsSupported()) {
            GTEST_SKIP() << "CPU lacks the features of the fast decoder";
        }
    }

    std::string DecodeTreelessSectionAtInputStart(TStringBuf treeSection, TStringBuf section)
    {
        TLiteralsDecoder decoder;
        TLiteralSection treeLiterals;
        decoder.Parse(treeSection.data(), treeSection.size(), treeSection.data() + treeSection.size(), &treeLiterals);
        char* input = Guarded_.PlaceAfterGuard(section.size());
        std::copy(section.begin(), section.end(), input);
        TLiteralSection literals;
        decoder.Parse(input, section.size(), input + section.size(), &literals);
        std::string decoded(decoder.Decode(literals, /*bufferIndex*/ 0, input, input + section.size()));
        TStringBuf first;
        TStringBuf second;
        if (decoder.DecodePair(literals, literals, input, &first, &second)) {
            EXPECT_EQ(first, decoded);
            EXPECT_EQ(second, decoded);
        }
        return decoded;
    }

private:
    TGuardedBuffer Guarded_;
};

std::string MakeTwoBlockFrame(TStringBuf treeSection, size_t treeRegeneratedSize, TStringBuf section, size_t regeneratedSize)
{
    return MakeFrameHeader(treeRegeneratedSize + regeneratedSize)
        + MakeLiteralOnlyBlock(treeSection, /*last*/ false)
        + MakeLiteralOnlyBlock(section, /*last*/ true);
}

TEST_F(TLiteralsDecoderTest, DecodesLongestCodeFourStreamSectionsAtInputStart)
{
    constexpr size_t TreeRegeneratedSize = 8;
    auto treeSection = MakeTreeSection(TreeRegeneratedSize);
    for (size_t regeneratedSize = 6; regeneratedSize <= 300; regeneratedSize += regeneratedSize < 48 ? 1 : 23) {
        std::array<std::string, 4> streams;
        auto lengths = GetStreamLengths(regeneratedSize);
        for (int index = 0; index < 4; ++index) {
            streams[index] = MakeLongestCodeStream(lengths[index]);
        }
        auto section = MakeTreelessFourStreamSection(regeneratedSize, streams);
        std::string expected(TreeRegeneratedSize + regeneratedSize, LongestCodeSymbol);
        ASSERT_EQ(DecompressWithLibzstd(MakeTwoBlockFrame(treeSection, TreeRegeneratedSize, section, regeneratedSize), expected.size()), expected);
        EXPECT_EQ(DecodeTreelessSectionAtInputStart(treeSection, section), std::string(regeneratedSize, LongestCodeSymbol));
    }
}

TEST_F(TLiteralsDecoderTest, RejectsShortLongestCodeStreamsAtInputStart)
{
    constexpr size_t TreeRegeneratedSize = 8;
    auto treeSection = MakeTreeSection(TreeRegeneratedSize);
    for (size_t regeneratedSize : {181, 200, 240}) {
        auto lengths = GetStreamLengths(regeneratedSize);
        std::array<std::string, 4> streams;
        for (int index = 1; index < 4; ++index) {
            streams[index] = MakeLongestCodeStream(lengths[index]);
        }
        auto fullSize = MakeLongestCodeStream(lengths[0]).size();
        for (size_t size = 8; size < fullSize; ++size) {
            for (char endMark : {'\x01', '\x80'}) {
                streams[0] = std::string(size - 1, '\0') + endMark;
                auto section = MakeTreelessFourStreamSection(regeneratedSize, streams);
                EXPECT_THROW(DecodeTreelessSectionAtInputStart(treeSection, section), std::runtime_error);
            }
        }
    }
}

TEST_F(TLiteralsDecoderTest, DecodesFourStreamSectionsAsPair)
{
    auto firstText = MakeYtLikeText(20'000, /*seed*/ 1401);
    auto secondText = MakeYtLikeText(30'000, /*seed*/ 1402);
    THuffmanLiterals encoder;
    auto firstSection = encoder.Encode(firstText, /*fourStreams*/ true);
    auto secondSection = encoder.Encode(secondText, /*fourStreams*/ true);
    auto input = firstSection + secondSection;
    const char* inputEnd = input.data() + input.size();
    TLiteralsDecoder decoder;
    TLiteralSection first;
    TLiteralSection second;
    ASSERT_EQ(decoder.Parse(input.data(), firstSection.size(), inputEnd, &first), firstSection.size());
    ASSERT_EQ(decoder.Parse(input.data() + firstSection.size(), secondSection.size(), inputEnd, &second), secondSection.size());
    TStringBuf firstLiterals;
    TStringBuf secondLiterals;
    ASSERT_TRUE(decoder.DecodePair(first, second, input.data(), &firstLiterals, &secondLiterals));
    EXPECT_EQ(firstLiterals, firstText);
    EXPECT_EQ(secondLiterals, secondText);
    EXPECT_EQ(decoder.Decode(first, /*bufferIndex*/ 0, input.data(), inputEnd), firstText);
    EXPECT_EQ(decoder.Decode(second, /*bufferIndex*/ 1, input.data(), inputEnd), secondText);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace
} // namespace NYT::NFastZstd
