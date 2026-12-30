#define ZSTD_STATIC_LINKING_ONLY

#include "decoder_test_base.h"

#include <library/cpp/yt/assert/assert.h>

#include <contrib/libs/zstd/include/zstd.h>

#include <util/generic/size_literals.h>

#include <algorithm>
#include <bit>
#include <random>
#include <string>
#include <utility>
#include <vector>

namespace NYT::NFastZstd {

using namespace NDetail;

namespace {

////////////////////////////////////////////////////////////////////////////////

bool TryRewriteContentSize(std::string* frame, i64 contentSize)
{
    constexpr int DictionaryIdSizes[] = {0, 1, 2, 4};
    constexpr int ContentSizeSizes[] = {0, 2, 4, 8};
    auto descriptor = static_cast<ui8>((*frame)[4]);
    int contentSizeFlag = descriptor >> 6;
    bool singleSegment = (descriptor >> 5) & 1;
    int position = 5 + (singleSegment ? 0 : 1) + DictionaryIdSizes[descriptor & 3];
    int width = contentSizeFlag == 0 && singleSegment ? 1 : ContentSizeSizes[contentSizeFlag];
    auto value = static_cast<ui64>(contentSize);
    if (width == 0 || contentSize < 0) {
        return false;
    }
    if (width == 2) {
        if (contentSize < 256 || contentSize > 0xFFFF + 256) {
            return false;
        }
        value -= 256;
    } else if (width < 8 && value >> (8 * width) != 0) {
        return false;
    }
    for (int index = 0; index < width; ++index) {
        (*frame)[position + index] = static_cast<char>(value >> (8 * index));
    }
    return true;
}

std::vector<size_t> GetBlockOffsets(const std::string& frame)
{
    auto headerSize = ZSTD_frameHeaderSize(frame.data(), frame.size());
    EXPECT_FALSE(ZSTD_isError(headerSize));
    std::vector<size_t> offsets;
    size_t position = headerSize;
    for (bool last = false; !last; ) {
        offsets.push_back(position);
        ui32 header = static_cast<ui8>(frame[position]) | (static_cast<ui8>(frame[position + 1]) << 8) | (static_cast<ui8>(frame[position + 2]) << 16);
        last = header & 1;
        auto type = static_cast<EBlockType>((header >> 1) & 3);
        position += 3 + (type == EBlockType::Rle ? 1 : header >> 3);
    }
    return offsets;
}

TStringBuf GetCompressedBlockContent(TStringBuf frame, size_t blockOffset)
{
    ui32 header = static_cast<ui8>(frame[blockOffset]) | (static_cast<ui8>(frame[blockOffset + 1]) << 8) | (static_cast<ui8>(frame[blockOffset + 2]) << 16);
    EXPECT_EQ(static_cast<EBlockType>((header >> 1) & 3), EBlockType::Compressed);
    return frame.substr(blockOffset + 3, header >> 3);
}

size_t GetLiteralsSectionSize(TStringBuf block)
{
    ui64 header = 0;
    for (int index = 0; index < std::min<int>(5, block.size()); ++index) {
        header |= static_cast<ui64>(static_cast<ui8>(block[index])) << (8 * index);
    }
    auto type = static_cast<ELiteralsType>(header & 3);
    int format = (header >> 2) & 3;
    if (type == ELiteralsType::Raw || type == ELiteralsType::Rle) {
        int headerSize = format == 1 ? 2 : format == 3 ? 3 : 1;
        size_t size = headerSize == 1 ? (header & 0xFF) >> 3 : (header & ((1ull << (8 * headerSize)) - 1)) >> 4;
        return headerSize + (type == ELiteralsType::Raw ? size : 1);
    }
    int headerSize = format <= 1 ? 3 : format + 2;
    int sizeBits = headerSize == 3 ? 10 : headerSize == 4 ? 14 : 18;
    return headerSize + ((header >> (4 + sizeBits)) & ((1ull << sizeBits) - 1));
}

int GetSequenceCount(TStringBuf block)
{
    auto sequences = block.substr(GetLiteralsSectionSize(block));
    int first = static_cast<ui8>(sequences[0]);
    if (first < 128) {
        return first;
    }
    if (first < 255) {
        return ((first - 128) << 8) + static_cast<ui8>(sequences[1]);
    }
    return static_cast<ui8>(sequences[1]) + (static_cast<ui8>(sequences[2]) << 8) + 0x7F00;
}

struct TTestSequence
{
    ui32 LitLength = 0;
    ui32 MatchLength = 0;
    ui32 Offset = 0;
};

struct TTestBlock
{
    std::vector<TTestSequence> Sequences;
    std::string Literals;
};

void AppendSequencesOutput(std::string* output, const std::vector<TTestSequence>& sequences, TStringBuf literals)
{
    i64 literalPosition = 0;
    for (const auto& sequence : sequences) {
        YT_VERIFY(literalPosition + sequence.LitLength <= std::ssize(literals));
        output->append(literals.data() + literalPosition, sequence.LitLength);
        literalPosition += sequence.LitLength;
        YT_VERIFY(sequence.Offset > 0 && sequence.Offset <= output->size());
        for (ui32 index = 0; index < sequence.MatchLength; ++index) {
            output->push_back((*output)[output->size() - sequence.Offset]);
        }
    }
    output->append(literals.data() + literalPosition, std::ssize(literals) - literalPosition);
}

std::string MakeContent(const std::vector<TTestBlock>& blocks)
{
    std::string content;
    for (const auto& block : blocks) {
        AppendSequencesOutput(&content, block.Sequences, block.Literals);
    }
    return content;
}

std::string CompressSequencesWithLibzstd(const std::vector<TTestBlock>& blocks, TStringBuf content, bool resolveRepcodes = false)
{
    std::vector<ZSTD_Sequence> sequences;
    for (const auto& block : blocks) {
        ui32 literalCount = 0;
        for (const auto& sequence : block.Sequences) {
            sequences.push_back({.offset = sequence.Offset, .litLength = sequence.LitLength, .matchLength = sequence.MatchLength, .rep = 0});
            literalCount += sequence.LitLength;
        }
        sequences.push_back({.offset = 0, .litLength = static_cast<ui32>(block.Literals.size()) - literalCount, .matchLength = 0, .rep = 0});
    }
    std::unique_ptr<ZSTD_CCtx, decltype(&ZSTD_freeCCtx)> context(ZSTD_createCCtx(), &ZSTD_freeCCtx);
    YT_VERIFY(!ZSTD_isError(ZSTD_CCtx_setParameter(context.get(), ZSTD_c_blockDelimiters, ZSTD_sf_explicitBlockDelimiters)));
    YT_VERIFY(!ZSTD_isError(ZSTD_CCtx_setParameter(context.get(), ZSTD_c_validateSequences, 1)));
    YT_VERIFY(!ZSTD_isError(ZSTD_CCtx_setParameter(context.get(), ZSTD_c_minMatch, 3)));
    if (resolveRepcodes) {
        YT_VERIFY(!ZSTD_isError(ZSTD_CCtx_setParameter(context.get(), ZSTD_c_repcodeResolution, ZSTD_ps_enable)));
    }
    std::string frame(ZSTD_compressBound(content.size()), '\0');
    auto size = ZSTD_compressSequences(context.get(), frame.data(), frame.size(), sequences.data(), sequences.size(), content.data(), content.size());
    YT_VERIFY(!ZSTD_isError(size));
    frame.resize(size);
    return frame;
}

struct TRleCode
{
    int Symbol = 0;
    ui32 Base = 0;
    int ExtraBitCount = 0;
};

struct TRleSequencesSection
{
    std::string Header;
    std::string Bitstream;
};

std::string MakeSequenceCountHeader(int count)
{
    std::string header;
    if (count < 128) {
        header.push_back(static_cast<char>(count));
    } else if (count < 0x7F00) {
        header.push_back(static_cast<char>((count >> 8) + 128));
        header.push_back(static_cast<char>(count));
    } else {
        header.push_back('\xFF');
        header.push_back(static_cast<char>(count - 0x7F00));
        header.push_back(static_cast<char>((count - 0x7F00) >> 8));
    }
    return header;
}

std::string MakeBackwardBitstream(const std::vector<std::pair<ui32, int>>& fieldsInReadOrder)
{
    std::string stream;
    ui64 accumulator = 0;
    int accumulatedBits = 0;
    auto append = [&] (ui64 value, int bitCount) {
        accumulator |= value << accumulatedBits;
        for (accumulatedBits += bitCount; accumulatedBits >= 8; accumulatedBits -= 8) {
            stream.push_back(static_cast<char>(accumulator));
            accumulator >>= 8;
        }
    };
    for (auto it = fieldsInReadOrder.rbegin(); it != fieldsInReadOrder.rend(); ++it) {
        append(it->first, it->second);
    }
    append(1, 1);
    if (accumulatedBits > 0) {
        stream.push_back(static_cast<char>(accumulator));
    }
    return stream;
}

TRleSequencesSection MakeRleSequencesSection(TRleCode literalLength, TRleCode matchLength, TRleCode offset, const std::vector<TTestSequence>& sequences)
{
    std::vector<std::pair<ui32, int>> fields;
    auto addField = [&] (ui32 value, TRleCode code) {
        YT_VERIFY(value >= code.Base && value - code.Base < (1u << code.ExtraBitCount));
        fields.emplace_back(value - code.Base, code.ExtraBitCount);
    };
    for (const auto& sequence : sequences) {
        addField(sequence.Offset + 3, offset);
        addField(sequence.MatchLength, matchLength);
        addField(sequence.LitLength, literalLength);
    }
    return {
        .Header = MakeSequenceCountHeader(sequences.size()) + "\x54" + static_cast<char>(literalLength.Symbol) + static_cast<char>(offset.Symbol) + static_cast<char>(matchLength.Symbol),
        .Bitstream = MakeBackwardBitstream(fields),
    };
}

std::string MakeRleSequencesBlock(TStringBuf literals, const TRleSequencesSection& section, bool last)
{
    return MakeCompressedBlock(MakeRawLiterals(literals) + section.Header + section.Bitstream, last);
}

////////////////////////////////////////////////////////////////////////////////

class TFastZstdRoundTripTest
    : public TFastZstdDecoderTest
    , public ::testing::WithParamInterface<bool>
{
protected:
    std::string Compress(TStringBuf data, int level, bool checksum = false)
    {
        return CompressWithLibzstd(data, level, checksum, /*rawLiterals*/ GetParam());
    }

    void ExpectAgreesWithLibzstd(TStringBuf frame, int* acceptedCount, int* rejectedCount)
    {
        auto contentSize = TryGetContentSize({frame.data(), frame.size()});
        if (!contentSize || *contentSize > 1_MBs) {
            return;
        }
        TStringBuf output;
        try {
            output = DecodeNextToGuardPages(frame, *contentSize);
        } catch (const std::exception&) {
            ++*rejectedCount;
            return;
        }
        ++*acceptedCount;
        std::vector<char> expected(*contentSize);
        auto expectedSize = ZSTD_decompress(expected.data(), expected.size(), frame.data(), frame.size());
        ASSERT_FALSE(ZSTD_isError(expectedSize)) << "libzstd rejected a frame the fast decoder accepted: " << ZSTD_getErrorName(expectedSize);
        ASSERT_EQ(output.size(), expectedSize);
        EXPECT_TRUE(std::equal(output.begin(), output.end(), expected.begin()));
    }
};

TEST_P(TFastZstdRoundTripTest, RoundTripsLibzstdFramesAtEveryLevel)
{
    for (int level = -5; level <= 19; ++level) {
        if (level == 0) {
            continue;
        }
        for (const auto& data : {MakeYtLikeText(300'000, /*seed*/ level + 100), MakeShortPeriodData(200'000, /*seed*/ level + 200), MakeSkewedBytes(150'000, /*seed*/ level + 300)}) {
            ExpectDecodes(Compress(data, level), data);
        }
    }
}

TEST_P(TFastZstdRoundTripTest, RoundTripsLibzstdFramesOfEverySize)
{
    for (i64 size : std::initializer_list<i64>{1, 2, 100, 128_KBs - 1, 128_KBs, 128_KBs + 1, 1_MBs, 5_MBs}) {
        for (int level : {1, 3, 9}) {
            auto text = MakeYtLikeText(size, /*seed*/ size + level);
            ExpectDecodes(Compress(text, level, /*checksum*/ level == 3), text);
            auto periodic = MakeShortPeriodData(size, /*seed*/ size + level);
            ExpectDecodes(Compress(periodic, level), periodic);
        }
    }
}

TEST_P(TFastZstdRoundTripTest, RoundTripsTinyFramesWithStreamsNearInputStart)
{
    std::mt19937_64 random(11);
    for (int trial = 0; trial < 300; ++trial) {
        std::string data;
        int pieceCount = 3 + random() % 6;
        for (int piece = 0; piece < pieceCount; ++piece) {
            data += std::string(4 + random() % 24, 'a');
            data.push_back(static_cast<char>('b' + random() % 2));
        }
        for (int level : {1, 3, 19}) {
            ExpectDecodes(Compress(data, level), data);
        }
    }
}

TEST_P(TFastZstdRoundTripTest, RoundTripsLibzstdFramesOfUnevenBlocks)
{
    std::mt19937_64 random(7);
    for (int level : {1, 3, 9}) {
        std::string data;
        for (int segment = 0; segment < 40; ++segment) {
            i64 size = 1000 + random() % 300'000;
            switch (random() % 5) {
                case 0:
                    data += MakeRandomBytes(size, /*seed*/ segment);
                    break;
                case 1:
                    data += std::string(size, static_cast<char>('a' + segment % 26));
                    break;
                case 2:
                    data += MakeShortPeriodData(size, /*seed*/ segment + level);
                    break;
                default:
                    data += MakeYtLikeText(size, /*seed*/ segment + level);
                    break;
            }
        }
        ExpectDecodes(Compress(data, level), data);
    }
}

TEST_P(TFastZstdRoundTripTest, ReusesDecoderAcrossFrames)
{
    std::vector<std::string> inputs;
    for (int index = 0; index < 20; ++index) {
        inputs.push_back(MakeYtLikeText(50'000 + index * 1000, /*seed*/ index + 400));
    }
    for (int round = 0; round < 2; ++round) {
        for (const auto& data : inputs) {
            ExpectDecodes(Compress(data, /*level*/ 1 + round * 8), data);
        }
    }
}

TEST_P(TFastZstdRoundTripTest, DecodesConcatenatedFramesWithSequences)
{
    auto first = MakeYtLikeText(200'000, /*seed*/ 700);
    auto second = MakeShortPeriodData(150'000, /*seed*/ 701);
    ExpectDecodes(Compress(first, /*level*/ 3) + Compress(second, /*level*/ 9), first + second);
}

TEST_P(TFastZstdRoundTripTest, AgreesWithLibzstdOnMutatedFrames)
{
    std::mt19937_64 random(42);
    int acceptedCount = 0;
    int rejectedCount = 0;
    for (int level : {1, 3, 9}) {
        for (const auto& data : {MakeYtLikeText(200'000, /*seed*/ level + 800), MakeShortPeriodData(200'000, /*seed*/ level + 900)}) {
            auto frame = Compress(data, level);
            for (int trial = 0; trial < 2000; ++trial) {
                auto mutated = frame;
                int flipCount = 1 + random() % 4;
                for (int flip = 0; flip < flipCount; ++flip) {
                    mutated[random() % mutated.size()] ^= static_cast<char>(1 << (random() % 8));
                }
                ExpectAgreesWithLibzstd(mutated, &acceptedCount, &rejectedCount);
                if (HasFatalFailure()) {
                    return;
                }
            }
        }
    }
    EXPECT_GT(acceptedCount, 0);
    EXPECT_GT(rejectedCount, 0);
}

TEST_P(TFastZstdRoundTripTest, RejectsFramesLongerThanTheirContentSize)
{
    for (int level : {1, 3}) {
        auto data = MakeYtLikeText(300'000, /*seed*/ level + 1000);
        auto frame = Compress(data, level);
        int rewrittenCount = 0;
        for (i64 shortfall = 1; shortfall <= 400; ++shortfall) {
            auto truncated = frame;
            i64 declaredSize = std::ssize(data) - shortfall;
            if (!TryRewriteContentSize(&truncated, declaredSize)) {
                continue;
            }
            ++rewrittenCount;
            ASSERT_EQ(TryGetContentSize({truncated.data(), truncated.size()}), declaredSize);
            std::vector<char> expected(declaredSize + OutputPadding);
            auto expectedSize = ZSTD_decompress(expected.data(), expected.size(), truncated.data(), truncated.size());
            EXPECT_TRUE(ZSTD_isError(expectedSize)) << "libzstd decoded a frame declared " << shortfall << " bytes short";
            std::vector<char> output(declaredSize + OutputPadding);
            EXPECT_THROW(Decoder_->Decode({truncated.data(), truncated.size()}, {output.data(), output.size()}), std::runtime_error)
                << "the frame is declared " << shortfall << " bytes short";
        }
        EXPECT_GT(rewrittenCount, 0);
    }
}

TEST_P(TFastZstdRoundTripTest, DecodesNextFrameAfterFrameThrewMidDecode)
{
    constexpr i64 BlockSize = 128_KBs;
    auto data = MakeYtLikeText(4 * BlockSize + 5000, /*seed*/ 1100);
    auto frame = Compress(data, /*level*/ 3);
    auto blockOffsets = GetBlockOffsets(frame);
    ASSERT_EQ(blockOffsets.size(), 5u);
    auto lastBlockOffset = blockOffsets.back();
    ASSERT_EQ(static_cast<EBlockType>((static_cast<ui8>(frame[lastBlockOffset]) >> 1) & 3), EBlockType::Compressed);

    auto garbageLastBlock = frame;
    std::fill(garbageLastBlock.begin() + lastBlockOffset + 3, garbageLastBlock.end(), static_cast<char>(0xFF));
    auto shortContentSize = frame;
    ASSERT_TRUE(TryRewriteContentSize(&shortContentSize, std::ssize(data) - 100));

    auto intact = MakeExactBuffer(frame);
    const std::vector<std::pair<std::string, i64>> corruptFrames = {
        {garbageLastBlock, 0},
        {shortContentSize, 4 * BlockSize},
    };
    for (const auto& [corruptFrame, executedPrefixSize] : corruptFrames) {
        auto contentSize = TryGetContentSize({corruptFrame.data(), corruptFrame.size()});
        ASSERT_TRUE(contentSize.has_value());
        EXPECT_FALSE(DecompressesWithLibzstd(corruptFrame, *contentSize));

        std::vector<char> corruptOutput(*contentSize + OutputPadding);
        ExpectCorrupt(MakeExactBuffer(corruptFrame), &corruptOutput);
        EXPECT_TRUE(std::equal(corruptOutput.begin(), corruptOutput.begin() + executedPrefixSize, data.begin()))
            << "the frame was rejected before its earlier blocks were executed";

        std::vector<char> output(data.size() + OutputPadding);
        auto size = Decoder_->Decode({intact.data(), intact.size()}, {output.data(), output.size()});
        ASSERT_EQ(size, std::ssize(data));
        EXPECT_TRUE(std::equal(output.begin(), output.begin() + size, data.begin()));
    }
}

TEST_P(TFastZstdRoundTripTest, AgreesWithLibzstdOnMutatedMultiBlockFrames)
{
    auto data = MakeYtLikeText(900'000, /*seed*/ 1200);
    std::mt19937_64 random(43);
    int acceptedCount = 0;
    int rejectedCount = 0;
    for (int level : {1, 5}) {
        auto frame = Compress(data, level);
        auto blockOffsets = GetBlockOffsets(frame);
        ASSERT_GE(blockOffsets.size(), 7u);
        blockOffsets.push_back(frame.size());
        auto pickPosition = [&] () -> size_t {
            auto block = 2 + random() % (blockOffsets.size() - 3);
            auto blockStart = blockOffsets[block];
            auto blockSize = blockOffsets[block + 1] - blockStart;
            auto sequencesStart = 3 + GetLiteralsSectionSize(GetCompressedBlockContent(frame, blockStart));
            switch (random() % 4) {
                case 0:
                    return blockStart + random() % 8;
                case 1:
                    return blockStart + sequencesStart + random() % std::min<size_t>(48, blockSize - sequencesStart);
                case 2:
                    return blockStart + blockSize - 1 - random() % 4;
                default:
                    return blockStart + random() % blockSize;
            }
        };
        for (int trial = 0; trial < 600; ++trial) {
            auto mutated = frame;
            int mutationCount = 1 + random() % 3;
            for (int mutation = 0; mutation < mutationCount; ++mutation) {
                auto& byte = mutated[pickPosition()];
                byte = random() % 2 == 0 ? static_cast<char>(byte ^ (1 << (random() % 8))) : static_cast<char>(random());
            }
            ExpectAgreesWithLibzstd(mutated, &acceptedCount, &rejectedCount);
            if (HasFatalFailure()) {
                return;
            }
        }
    }
    EXPECT_GT(acceptedCount, 0);
    EXPECT_GT(rejectedCount, 0);
}

TEST_P(TFastZstdRoundTripTest, DecodesLiteralOnlyBlocksBetweenCompressedBlocks)
{
    constexpr i64 BlockSize = 128_KBs;
    auto data = MakeYtLikeText(6 * BlockSize, /*seed*/ 1300);
    auto frame = Compress(data, /*level*/ 3);
    auto blockOffsets = GetBlockOffsets(frame);
    ASSERT_EQ(blockOffsets.size(), 6u);

    THuffmanLiterals encoder;
    const std::vector<std::pair<std::string, i64>> literalOnlyBlocks = {
        {MakeLiteralOnlyBlock(MakeRawLiterals(MakeRandomBytes(3000, /*seed*/ 1301)), /*last*/ false), 3000},
        {MakeLiteralOnlyBlock(MakeRleLiterals('r', 5000), /*last*/ false), 5000},
        {MakeLiteralOnlyBlock(encoder.Encode(MakeYtLikeText(20'000, /*seed*/ 1302), /*fourStreams*/ true), /*last*/ false), 20'000},
    };
    auto getLiteralsType = [&] (size_t block) {
        auto blockType = static_cast<EBlockType>((static_cast<ui8>(frame[blockOffsets[block]]) >> 1) & 3);
        return blockType == EBlockType::Compressed
            ? static_cast<ELiteralsType>(static_cast<ui8>(frame[blockOffsets[block] + 3]) & 3)
            : ELiteralsType::Raw;
    };
    auto isNextHuffmanSectionTreeless = [&] (size_t block) {
        for (; block < blockOffsets.size(); ++block) {
            auto literalsType = getLiteralsType(block);
            if (literalsType == ELiteralsType::Compressed || literalsType == ELiteralsType::Treeless) {
                return literalsType == ELiteralsType::Treeless;
            }
        }
        return false;
    };

    std::string spliced = frame.substr(0, blockOffsets[0]);
    i64 contentSize = data.size();
    std::vector<int> insertedCounts(literalOnlyBlocks.size());
    for (size_t block = 0; block < blockOffsets.size(); ++block) {
        auto blockEnd = block + 1 < blockOffsets.size() ? blockOffsets[block + 1] : frame.size();
        for (size_t repeat = 0; block > 0 && repeat < (block == 3 ? 2u : 1u); ++repeat) {
            auto variant = (block + repeat) % literalOnlyBlocks.size();
            if (variant == 2 && isNextHuffmanSectionTreeless(block)) {
                variant = 0;
            }
            spliced += literalOnlyBlocks[variant].first;
            contentSize += literalOnlyBlocks[variant].second;
            ++insertedCounts[variant];
        }
        spliced += frame.substr(blockOffsets[block], blockEnd - blockOffsets[block]);
    }
    for (int insertedCount : insertedCounts) {
        ASSERT_GT(insertedCount, 0);
    }
    ASSERT_TRUE(TryRewriteContentSize(&spliced, contentSize));
    auto expected = DecompressWithLibzstd(spliced, contentSize);
    ASSERT_TRUE(expected.has_value());
    ExpectDecodes(spliced, *expected);
}

INSTANTIATE_TEST_SUITE_P(
    Literals,
    TFastZstdRoundTripTest,
    ::testing::Bool());

////////////////////////////////////////////////////////////////////////////////

TEST_F(TFastZstdDecoderTest, DecodesTwoByteEmptySequencesSections)
{
    auto data = MakeRandomBytes(100, /*seed*/ 10);
    auto literals = MakeRawLiterals(data);
    auto empty = MakeFrameHeader(data.size()) + MakeCompressedBlock(literals + std::string("\x80\x00", 2), /*last*/ true);
    ExpectDecodes(empty, data);
    for (const auto& trailer : {std::string("\x80\x00\x00", 3), std::string("\x80\x00\x00\x01", 4)}) {
        auto extra = MakeFrameHeader(data.size()) + MakeCompressedBlock(literals + trailer, /*last*/ true);
        EXPECT_FALSE(DecompressesWithLibzstd(extra, data.size()));
        ExpectCorrupt(extra, data.size());
    }
}

TEST_F(TFastZstdDecoderTest, RejectsCompressedBlocksDecodingBeyondWindow)
{
    constexpr size_t DataSize = 4000;
    constexpr size_t SmallWindowSize = 1_KB;
    constexpr size_t CoveringWindowSize = std::bit_ceil(DataSize);
    static_assert(SmallWindowSize < DataSize);
    auto data = MakeShortPeriodData(DataSize, /*seed*/ 11);
    auto frame = CompressWithLibzstd(data, /*level*/ 3, /*checksum*/ false, /*rawLiterals*/ true);
    auto headerSize = ZSTD_frameHeaderSize(frame.data(), frame.size());
    ASSERT_FALSE(ZSTD_isError(headerSize));
    auto blocks = frame.substr(headerSize);
    ASSERT_GE(blocks.size(), 3u);
    ui32 blockHeader = static_cast<ui8>(blocks[0]) | (static_cast<ui8>(blocks[1]) << 8) | (static_cast<ui8>(blocks[2]) << 16);
    ASSERT_EQ(blockHeader & 1, 1u);
    ASSERT_EQ((blockHeader >> 1) & 3, 2u);
    ASSERT_LE(blockHeader >> 3, SmallWindowSize);
    // The same block is valid in a frame whose window covers it, so the rejections below are due to the window alone.
    auto covered = MakeWindowedFrameHeader(data.size(), /*windowLog*/ std::countr_zero(CoveringWindowSize)) + blocks;
    EXPECT_TRUE(DecompressesWithLibzstd(covered, data.size()));
    EXPECT_TRUE(DecompressesWithLibzstdStreaming(covered, data.size()));
    ExpectDecodes(covered, data);

    auto windowed = MakeWindowedFrameHeader(data.size(), /*windowLog*/ std::countr_zero(SmallWindowSize)) + blocks;
    EXPECT_FALSE(DecompressesWithLibzstd(windowed, data.size()));
    EXPECT_FALSE(DecompressesWithLibzstdStreaming(windowed, data.size()));
    ExpectCorrupt(windowed, data.size());
}

TEST_F(TFastZstdDecoderTest, RejectsSequenceBitstreamsWithCorruptTails)
{
    constexpr TRleCode LiteralLength{.Symbol = 20, .Base = 24, .ExtraBitCount = 2};
    constexpr TRleCode MatchLength{.Symbol = 40, .Base = 67, .ExtraBitCount = 4};
    constexpr TRleCode Offset{.Symbol = 7, .Base = 128, .ExtraBitCount = 7};
    std::mt19937 random(31);
    auto prefix = MakeRandomBytes(256, /*seed*/ 32);
    auto content = prefix;
    std::vector<std::string> literals;
    std::vector<TRleSequencesSection> sections;
    for (int count : {600, 350, 520, 410}) {
        std::vector<TTestSequence> sequences(count);
        size_t literalCount = 0;
        for (auto& sequence : sequences) {
            sequence = {
                .LitLength = static_cast<ui32>(24 + random() % 4),
                .MatchLength = static_cast<ui32>(67 + random() % 16),
                .Offset = static_cast<ui32>(125 + random() % 128),
            };
            literalCount += sequence.LitLength;
        }
        literals.push_back(MakeYtLikeText(literalCount, /*seed*/ count));
        AppendSequencesOutput(&content, sequences, literals.back());
        sections.push_back(MakeRleSequencesSection(LiteralLength, MatchLength, Offset, sequences));
    }
    auto makeFrame = [&] (int corruptBlock, auto corrupt) {
        auto frame = MakeFrameHeader(content.size()) + MakeRawBlock(prefix, /*last*/ false);
        for (int block = 0; block < std::ssize(sections); ++block) {
            auto bitstream = sections[block].Bitstream;
            if (block == corruptBlock) {
                corrupt(&bitstream);
            }
            frame += MakeCompressedBlock(MakeRawLiterals(literals[block]) + sections[block].Header + bitstream, block + 1 == std::ssize(sections));
        }
        return frame;
    };

    ExpectDecodes(makeFrame(-1, [] (std::string*) { }), content);
    for (int corruptBlock = 0; corruptBlock < std::ssize(sections); ++corruptBlock) {
        for (int byteCount : {1, 2}) {
            auto extended = makeFrame(corruptBlock, [&] (std::string* bitstream) {
                bitstream->insert(bitstream->begin(), byteCount, '\x5A');
            });
            auto truncated = makeFrame(corruptBlock, [&] (std::string* bitstream) {
                bitstream->erase(0, byteCount);
            });
            for (const auto& frame : {extended, truncated}) {
                EXPECT_FALSE(DecompressesWithLibzstd(frame, content.size()));
                ExpectCorrupt(frame, content.size());
            }
        }
    }
}

TEST_F(TFastZstdDecoderTest, RejectsPredefinedSequenceStreamsRunningOutOfBitsNearInputStart)
{
    constexpr i64 ContentSize = 255;
    constexpr int InitialStateBits = 6 + 5 + 6;
    constexpr int StateUpdateBits = 4 + 6 + 5;
    auto header = MakeOneByteContentSizeFrameHeader(ContentSize);
    for (int literalCount = 0; literalCount <= 8; ++literalCount) {
        auto literals = MakeRawLiterals(MakeRandomBytes(literalCount, /*seed*/ literalCount));
        ASSERT_EQ(header.size() + 3 + literals.size() + 2, 12u + literalCount);
        for (int count : {3, 4, 9}) {
            for (int deficit = 1; deficit <= 24; ++deficit) {
                auto content = literals + MakeSequenceCountHeader(count) + std::string(1, '\0')
                    + MakeZeroBitstream(InitialStateBits + StateUpdateBits * (count - 1) - deficit);
                for (int blockCount : {1, 2}) {
                    auto frame = header;
                    for (int block = 0; block < blockCount; ++block) {
                        frame += MakeCompressedBlock(content, block + 1 == blockCount);
                    }
                    EXPECT_FALSE(DecompressesWithLibzstd(frame, ContentSize));
                    ExpectCorrupt(frame, ContentSize);
                }
            }
        }
    }
}

TEST_F(TFastZstdDecoderTest, DecodesPredefinedSequenceStreamsTooShortForFastReadsNearInputStart)
{
    constexpr size_t StreamStart = 13;
    constexpr i64 InitialStateBits = 6 + 5 + 6;
    constexpr i64 FastReadBitsAtStreamStart = 8 * (16 - 1 - StreamStart);
    for (ui32 firstMatch = 3; firstMatch <= 10; ++firstMatch) {
        for (ui32 secondMatch : {20, 34}) {
            std::vector<TTestBlock> blocks = {{
                .Sequences = {
                    {.LitLength = 1, .MatchLength = firstMatch, .Offset = 1},
                    {.LitLength = 0, .MatchLength = secondMatch, .Offset = 4},
                },
                .Literals = "a",
            }};
            for (bool nextBlock : {false, true}) {
                if (nextBlock) {
                    blocks.push_back({
                        .Sequences = {
                            {.LitLength = 2, .MatchLength = secondMatch, .Offset = 2},
                            {.LitLength = 0, .MatchLength = 4, .Offset = 5},
                        },
                        .Literals = "bc",
                    });
                }
                auto content = MakeContent(blocks);
                auto frame = CompressSequencesWithLibzstd(blocks, content, /*resolveRepcodes*/ true);
                auto blockOffsets = GetBlockOffsets(frame);
                ASSERT_EQ(blockOffsets.size(), blocks.size());
                ASSERT_EQ(GetSequenceCount(GetCompressedBlockContent(frame, blockOffsets.back())), 2);
                auto block = GetCompressedBlockContent(frame, blockOffsets[0]);
                auto literalsSize = GetLiteralsSectionSize(block);
                ASSERT_EQ(blockOffsets[0] + 3 + literalsSize + 2, StreamStart);
                auto sequences = block.substr(literalsSize);
                ASSERT_EQ(sequences.substr(0, 2), TStringBuf("\x02\x00", 2));
                auto stream = sequences.substr(2);
                ASSERT_FALSE(stream.empty());
                i64 streamBits = 8 * std::ssize(stream) - 9 + std::bit_width(static_cast<ui8>(stream.back()));
                ASSERT_LT(streamBits - InitialStateBits, FastReadBitsAtStreamStart);
                ExpectDecodes(frame, content);
            }
        }
    }
}

TEST_F(TFastZstdDecoderTest, DecodesPredefinedSequenceStreamsCrossingTheFastLimitNearInputStart)
{
    constexpr size_t StreamStart = 13;
    for (int sequenceCount : {20, 25, 31}) {
        for (ui32 otherOffset : {2, 3, 5}) {
            std::vector<TTestBlock> blocks(2);
            blocks[0].Literals = "a";
            blocks[0].Sequences.push_back({.LitLength = 1, .MatchLength = 5, .Offset = 1});
            for (int index = 1; index < sequenceCount; ++index) {
                blocks[0].Sequences.push_back({.LitLength = 0, .MatchLength = 4, .Offset = index % 2 == 1 ? otherOffset : 1});
            }
            blocks[1].Literals = "fghij";
            blocks[1].Sequences.push_back({.LitLength = 5, .MatchLength = 4, .Offset = 7});
            for (int index = 1; index < sequenceCount; ++index) {
                ui32 offset = index % 3 == 0 ? 1 + index % 9 : (index % 2 == 0 ? 1 : otherOffset);
                blocks[1].Sequences.push_back({.LitLength = 0, .MatchLength = 3 + static_cast<ui32>(index % 2), .Offset = offset});
            }
            auto content = MakeContent(blocks);
            auto frame = CompressSequencesWithLibzstd(blocks, content, /*resolveRepcodes*/ true);
            auto blockOffsets = GetBlockOffsets(frame);
            ASSERT_EQ(blockOffsets.size(), blocks.size());
            ASSERT_EQ(GetSequenceCount(GetCompressedBlockContent(frame, blockOffsets[1])), sequenceCount);
            auto block = GetCompressedBlockContent(frame, blockOffsets[0]);
            auto literalsSize = GetLiteralsSectionSize(block);
            ASSERT_EQ(static_cast<ui8>(block[literalsSize]), sequenceCount);
            ASSERT_EQ(block[literalsSize + 1], '\0');
            ASSERT_EQ(blockOffsets[0] + 3 + literalsSize + 2, StreamStart);
            ExpectDecodes(frame, content);
        }
    }
}

TEST_F(TFastZstdDecoderTest, ChecksSequenceCountLimit)
{
    constexpr int MaxSequenceCount = 128_KBs / 3;
    constexpr TRleCode LiteralLength{.Symbol = 0, .Base = 0, .ExtraBitCount = 0};
    constexpr TRleCode MatchLength{.Symbol = 0, .Base = 3, .ExtraBitCount = 0};
    constexpr TRleCode Offset{.Symbol = 2, .Base = 4, .ExtraBitCount = 2};
    auto prefix = MakeYtLikeText(300, /*seed*/ 33);
    std::string literalOnlyBlocks;
    for (int block = 0; block < 3; ++block) {
        literalOnlyBlocks += MakeLiteralOnlyBlock(MakeRawLiterals(prefix.substr(100 * block, 100)), /*last*/ false);
    }
    auto makeFrame = [&] (int count, std::string* content) {
        std::vector<TTestSequence> sequences(count, {.LitLength = 0, .MatchLength = 3, .Offset = 1});
        *content = prefix;
        AppendSequencesOutput(content, sequences, "xy");
        return MakeFrameHeader(content->size())
            + literalOnlyBlocks
            + MakeRleSequencesBlock("xy", MakeRleSequencesSection(LiteralLength, MatchLength, Offset, sequences), /*last*/ true);
    };

    std::string content;
    auto largest = makeFrame(MaxSequenceCount, &content);
    ASSERT_EQ(std::ssize(content), std::ssize(prefix) + 128_KBs);
    ExpectDecodes(largest, content);
    for (int count : {MaxSequenceCount + 1, 0x7F00 + 0xFFFF}) {
        auto frame = makeFrame(count, &content);
        EXPECT_FALSE(DecompressesWithLibzstdStreaming(frame, content.size()));
        ExpectCorrupt(frame, content.size());
    }
}

TEST_F(TFastZstdDecoderTest, DecodesRawLiteralsEndingNearGuardPage)
{
    constexpr TRleCode LiteralLength{.Symbol = 4, .Base = 4, .ExtraBitCount = 0};
    constexpr TRleCode MatchLength{.Symbol = 5, .Base = 8, .ExtraBitCount = 0};
    constexpr TRleCode Offset{.Symbol = 6, .Base = 64, .ExtraBitCount = 6};
    auto prefix = MakeRandomBytes(64, /*seed*/ 34);
    for (int count : {1, 2, 4, 8, 16, 40}) {
        for (int restCount : {0, 1, 7, 31, 32}) {
            std::vector<TTestSequence> sequences(count, {.LitLength = 4, .MatchLength = 8, .Offset = 64});
            auto literals = MakeRandomBytes(4 * count + restCount, /*seed*/ count + restCount);
            auto content = prefix;
            AppendSequencesOutput(&content, sequences, literals);
            auto frame = MakeFrameHeader(content.size())
                + MakeRawBlock(prefix, /*last*/ false)
                + MakeRleSequencesBlock(literals, MakeRleSequencesSection(LiteralLength, MatchLength, Offset, sequences), /*last*/ true);
            ExpectDecodes(frame, content);
        }
    }
}

TEST_F(TFastZstdDecoderTest, RejectsLiteralLengthsOverrunningLiterals)
{
    constexpr TRleCode LiteralLength{.Symbol = 15, .Base = 15, .ExtraBitCount = 0};
    constexpr TRleCode MatchLength{.Symbol = 13, .Base = 16, .ExtraBitCount = 0};
    constexpr TRleCode Offset{.Symbol = 6, .Base = 64, .ExtraBitCount = 6};
    auto prefix = MakeRandomBytes(64, /*seed*/ 35);
    std::vector<TTestSequence> sequences(100, {.LitLength = 15, .MatchLength = 16, .Offset = 64});
    auto section = MakeRleSequencesSection(LiteralLength, MatchLength, Offset, sequences);
    auto literals = MakeYtLikeText(1500, /*seed*/ 36);
    auto content = prefix;
    AppendSequencesOutput(&content, sequences, literals);
    auto makeFrame = [&] (TStringBuf blockLiterals) {
        return MakeFrameHeader(content.size()) + MakeRawBlock(prefix, /*last*/ false) + MakeRleSequencesBlock(blockLiterals, section, /*last*/ true);
    };

    ExpectDecodes(makeFrame(literals), content);
    for (size_t literalCount : {literals.size() - 1, size_t{64}}) {
        auto frame = makeFrame(TStringBuf(literals).substr(0, literalCount));
        EXPECT_FALSE(DecompressesWithLibzstd(frame, content.size()));
        ExpectCorrupt(frame, content.size());
    }
}

TEST_F(TFastZstdDecoderTest, DecodesSequencesAsLongAsTheirBlock)
{
    constexpr ui32 LongMatchLimit = 128_KB;
    TTestBlock prefixBlock{.Literals = MakeRandomBytes(64, /*seed*/ 37)};
    for (int tailCount : {0, 999, 1000}) {
        TTestBlock block{.Literals = MakeRandomBytes(32, /*seed*/ 38 + tailCount)};
        block.Sequences.push_back({.LitLength = 32, .MatchLength = (tailCount == 0 ? LongMatchLimit : 128'072) - 32, .Offset = 64});
        block.Sequences.resize(1 + tailCount, {.LitLength = 0, .MatchLength = 3, .Offset = 64});
        auto content = MakeContent({prefixBlock, block});
        ASSERT_EQ(content.size(), prefixBlock.Literals.size() + LongMatchLimit - (tailCount == 999 ? 3 : 0));
        auto frame = CompressSequencesWithLibzstd({prefixBlock, block}, content);
        auto blockOffsets = GetBlockOffsets(frame);
        ASSERT_EQ(blockOffsets.size(), 2u);
        ASSERT_EQ(GetSequenceCount(GetCompressedBlockContent(frame, blockOffsets[1])), 1 + tailCount);
        ExpectDecodes(frame, content);
    }

    constexpr TRleCode LiteralLength{.Symbol = 0, .Base = 0, .ExtraBitCount = 0};
    constexpr TRleCode MatchLength{.Symbol = 52, .Base = 65539, .ExtraBitCount = 16};
    constexpr TRleCode Offset{.Symbol = 6, .Base = 64, .ExtraBitCount = 6};
    std::vector<TTestSequence> tooLong = {{.LitLength = 0, .MatchLength = LongMatchLimit + 1, .Offset = 64}};
    auto content = prefixBlock.Literals;
    AppendSequencesOutput(&content, tooLong, "");
    auto frame = MakeFrameHeader(content.size())
        + MakeRawBlock(prefixBlock.Literals, /*last*/ false)
        + MakeRleSequencesBlock("", MakeRleSequencesSection(LiteralLength, MatchLength, Offset, tooLong), /*last*/ true);
    EXPECT_FALSE(DecompressesWithLibzstdStreaming(frame, content.size()));
    ExpectCorrupt(frame, content.size());
}

////////////////////////////////////////////////////////////////////////////////

} // namespace
} // namespace NYT::NFastZstd
