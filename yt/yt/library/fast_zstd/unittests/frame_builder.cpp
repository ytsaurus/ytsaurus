#define ZSTD_STATIC_LINKING_ONLY

#include "frame_builder.h"

#include <library/cpp/yt/assert/assert.h>

#include <contrib/libs/zstd/include/zstd.h>

extern "C" {
#include <contrib/libs/zstd/lib/common/huf.h>

#include <contrib/libs/zstd/lib/compress/hist.h>
}

#include <algorithm>
#include <memory>
#include <optional>
#include <random>

namespace NYT::NFastZstd {

using namespace NDetail;

////////////////////////////////////////////////////////////////////////////////

namespace {

void AppendLittleEndian(std::string* output, ui64 value, int byteCount)
{
    for (int index = 0; index < byteCount; ++index) {
        output->push_back(static_cast<char>(value >> (8 * index)));
    }
}

std::string MakeBlockHeader(EBlockType type, i64 size, bool last)
{
    std::string header;
    AppendLittleEndian(&header, (last ? 1 : 0) | (static_cast<int>(type) << 1) | (static_cast<ui64>(size) << 3), /*byteCount*/ 3);
    return header;
}

std::string MakeRawLikeLiteralsHeader(ELiteralsType type, i64 size)
{
    auto typeBits = static_cast<int>(type);
    std::string header;
    if (size < 32) {
        AppendLittleEndian(&header, typeBits | (static_cast<ui64>(size) << 3), /*byteCount*/ 1);
    } else if (size < 4096) {
        AppendLittleEndian(&header, typeBits | (1 << 2) | (static_cast<ui64>(size) << 4), /*byteCount*/ 2);
    } else {
        AppendLittleEndian(&header, typeBits | (3 << 2) | (static_cast<ui64>(size) << 4), /*byteCount*/ 3);
    }
    return header;
}

std::string MakeFrameHeaderWithContentSize(i64 contentSize, int dictionaryIdFlag, std::optional<int> windowLog)
{
    constexpr int DictionaryIdSizes[] = {0, 1, 2, 4};
    std::string header;
    AppendLittleEndian(&header, FrameMagic, /*byteCount*/ 4);
    header.push_back(static_cast<char>((windowLog ? 0xC0 : 0xE0) | dictionaryIdFlag));
    if (windowLog) {
        header.push_back(static_cast<char>((*windowLog - 10) << 3));
    }
    AppendLittleEndian(&header, /*value*/ 7, DictionaryIdSizes[dictionaryIdFlag]);
    AppendLittleEndian(&header, contentSize, /*byteCount*/ 8);
    return header;
}

} // namespace

////////////////////////////////////////////////////////////////////////////////

std::string MakeFrameHeader(i64 contentSize, int dictionaryIdFlag)
{
    return MakeFrameHeaderWithContentSize(contentSize, dictionaryIdFlag, /*windowLog*/ 17);
}

std::string MakeSingleSegmentFrameHeader(i64 contentSize)
{
    return MakeFrameHeaderWithContentSize(contentSize, /*dictionaryIdFlag*/ 0, /*windowLog*/ std::nullopt);
}

std::string MakeWindowedFrameHeader(i64 contentSize, int windowLog)
{
    return MakeFrameHeaderWithContentSize(contentSize, /*dictionaryIdFlag*/ 0, windowLog);
}

std::string MakeFrameHeaderWithoutContentSize(int windowLog)
{
    std::string header;
    AppendLittleEndian(&header, FrameMagic, /*byteCount*/ 4);
    header.push_back('\0');
    header.push_back(static_cast<char>((windowLog - 10) << 3));
    return header;
}

std::string MakeOneByteContentSizeFrameHeader(i64 contentSize)
{
    std::string header;
    AppendLittleEndian(&header, FrameMagic, /*byteCount*/ 4);
    header.push_back('\x20');
    AppendLittleEndian(&header, contentSize, /*byteCount*/ 1);
    return header;
}

std::string MakeSkippableFrame(TStringBuf payload, int magicVariant)
{
    std::string frame;
    AppendLittleEndian(&frame, SkippableMagic | magicVariant, /*byteCount*/ 4);
    AppendLittleEndian(&frame, payload.size(), /*byteCount*/ 4);
    return frame + std::string(payload);
}

std::string MakeRawBlock(TStringBuf data, bool last)
{
    return MakeBlockHeader(EBlockType::Raw, data.size(), last) + std::string(data);
}

std::string MakeRleBlock(char byte, i64 size, bool last)
{
    return MakeBlockHeader(EBlockType::Rle, size, last) + std::string(1, byte);
}

std::string MakeCompressedBlock(TStringBuf content, bool last)
{
    return MakeBlockHeader(EBlockType::Compressed, content.size(), last) + std::string(content);
}

std::string MakeLiteralOnlyBlock(TStringBuf literalsSection, bool last)
{
    return MakeCompressedBlock(std::string(literalsSection) + '\0', last);
}

std::vector<char> MakeExactBuffer(TStringBuf data)
{
    return std::vector<char>(data.begin(), data.end());
}

std::string MakeRawLiterals(TStringBuf data)
{
    return MakeRawLikeLiteralsHeader(ELiteralsType::Raw, data.size()) + std::string(data);
}

std::string MakeRleLiterals(char byte, i64 size)
{
    return MakeRawLikeLiteralsHeader(ELiteralsType::Rle, size) + std::string(1, byte);
}

std::string MakeHuffmanTreeWithWideWeightTable(TStringBuf weights, int symbolCount)
{
    constexpr int TableLog = 5;
    std::vector<short> counts(symbolCount, 1);
    counts[static_cast<ui8>(weights[0])] += (1 << TableLog) - symbolCount;
    unsigned maxSymbol = symbolCount - 1;

    std::string description(FSE_NCOUNTBOUND, '\0');
    auto descriptionSize = FSE_writeNCount(description.data(), description.size(), counts.data(), maxSymbol, TableLog);
    YT_VERIFY(!FSE_isError(descriptionSize));
    description.resize(descriptionSize);

    std::vector<FSE_CTable> table(FSE_CTABLE_SIZE_U32(TableLog, maxSymbol));
    std::vector<unsigned> workspace(FSE_BUILD_CTABLE_WORKSPACE_SIZE_U32(maxSymbol, TableLog));
    auto buildResult = FSE_buildCTable_wksp(table.data(), counts.data(), maxSymbol, TableLog, workspace.data(), workspace.size() * sizeof(unsigned));
    YT_VERIFY(!FSE_isError(buildResult));

    std::string stream(FSE_compressBound(weights.size()), '\0');
    auto streamSize = FSE_compress_usingCTable(stream.data(), stream.size(), weights.data(), weights.size(), table.data());
    YT_VERIFY(!FSE_isError(streamSize) && streamSize > 0);
    stream.resize(streamSize);

    auto body = description + stream;
    YT_VERIFY(body.size() < 128);
    return std::string(1, static_cast<char>(body.size())) + body;
}

std::string MakeCompressedLiteralsHeader(ELiteralsType type, bool fourStreams, i64 regeneratedSize, i64 compressedSize)
{
    auto largest = std::max(regeneratedSize, compressedSize);
    int sizeFormat = 0;
    int sizeBits = 10;
    int byteCount = 3;
    if (!fourStreams) {
        YT_VERIFY(largest < 1024);
    } else if (largest < 1024) {
        sizeFormat = 1;
    } else if (largest < 16384) {
        sizeFormat = 2;
        sizeBits = 14;
        byteCount = 4;
    } else {
        sizeFormat = 3;
        sizeBits = 18;
        byteCount = 5;
    }
    std::string header;
    AppendLittleEndian(
        &header,
        static_cast<int>(type) | (sizeFormat << 2) | (static_cast<ui64>(regeneratedSize) << 4) | (static_cast<ui64>(compressedSize) << (4 + sizeBits)),
        byteCount);
    return header;
}

std::string MakeZeroBitstream(i64 bitCount)
{
    std::string stream(bitCount / 8, '\0');
    stream.push_back(static_cast<char>(1 << (bitCount % 8)));
    return stream;
}

std::string MakeFseHuffmanTree(const std::vector<ui8>& weights, int tableLog, bool lowProbabilityCounts)
{
    unsigned maxSymbol = *std::max_element(weights.begin(), weights.end());
    std::vector<unsigned> counts(maxSymbol + 1);
    for (auto weight : weights) {
        ++counts[weight];
    }
    std::vector<short> normalized(maxSymbol + 1);
    YT_VERIFY(!FSE_isError(FSE_normalizeCount(normalized.data(), tableLog, counts.data(), weights.size(), maxSymbol, lowProbabilityCounts)));
    std::string description(512, '\0');
    auto headerSize = FSE_writeNCount(description.data(), description.size(), normalized.data(), maxSymbol, tableLog);
    YT_VERIFY(!FSE_isError(headerSize));
    std::vector<FSE_CTable> table(FSE_CTABLE_SIZE_U32(tableLog, maxSymbol));
    std::vector<unsigned> workspace(FSE_BUILD_CTABLE_WORKSPACE_SIZE_U32(FSE_MAX_SYMBOL_VALUE, FSE_MAX_TABLELOG));
    YT_VERIFY(!FSE_isError(FSE_buildCTable_wksp(table.data(), normalized.data(), maxSymbol, tableLog, workspace.data(), workspace.size() * sizeof(unsigned))));
    auto streamSize = FSE_compress_usingCTable(description.data() + headerSize, description.size() - headerSize, weights.data(), weights.size(), table.data());
    YT_VERIFY(!FSE_isError(streamSize) && streamSize > 0);
    description.resize(headerSize + streamSize);
    YT_VERIFY(description.size() < 128);
    return std::string(1, static_cast<char>(description.size())) + description;
}

std::vector<ui8> ReadHuffmanTreeWeights(TStringBuf tree)
{
    std::vector<ui8> weights(HUF_SYMBOLVALUE_MAX + 1);
    std::vector<unsigned> rankStats(HUF_TABLELOG_MAX + 1);
    unsigned symbolCount = 0;
    unsigned tableLog = 0;
    auto size = HUF_readStats(weights.data(), weights.size(), rankStats.data(), &symbolCount, &tableLog, tree.data(), tree.size());
    YT_VERIFY(!HUF_isError(size) && size == tree.size());
    weights.resize(symbolCount - 1);
    return weights;
}

int CountLowProbabilityWeights(TStringBuf tree)
{
    YT_VERIFY(!tree.empty() && static_cast<ui8>(tree[0]) < 128);
    std::vector<short> counts(HUF_TABLELOG_MAX + 1);
    unsigned maxSymbol = HUF_TABLELOG_MAX;
    unsigned tableLog = 0;
    YT_VERIFY(!FSE_isError(FSE_readNCount(counts.data(), &maxSymbol, &tableLog, tree.data() + 1, tree.size() - 1)));
    return std::count(counts.begin(), counts.begin() + maxSymbol + 1, -1);
}

std::string THuffmanLiterals::Encode(TStringBuf data, bool fourStreams, int maxTableLog)
{
    std::vector<unsigned> count(256);
    unsigned maxSymbol = 255;
    HIST_count_simple(count.data(), &maxSymbol, data.data(), data.size());
    std::vector<unsigned> workspace(HUF_WORKSPACE_SIZE / sizeof(unsigned));
    Table_.assign(HUF_CTABLE_SIZE_ST(255), 0);
    auto tableLog = HUF_buildCTable_wksp(Table_.data(), count.data(), maxSymbol, maxTableLog, workspace.data(), workspace.size() * sizeof(unsigned));
    YT_VERIFY(!HUF_isError(tableLog));
    TableLog_ = static_cast<int>(tableLog);
    std::string tree(512, '\0');
    auto treeSize = HUF_writeCTable_wksp(tree.data(), tree.size(), Table_.data(), maxSymbol, tableLog, workspace.data(), workspace.size() * sizeof(unsigned));
    YT_VERIFY(!HUF_isError(treeSize));
    tree.resize(treeSize);
    auto streams = CompressStreams(data, fourStreams);
    return MakeCompressedLiteralsHeader(ELiteralsType::Compressed, fourStreams, data.size(), tree.size() + streams.size()) + tree + streams;
}

std::string THuffmanLiterals::EncodeTreeless(TStringBuf data, bool fourStreams) const
{
    auto streams = CompressStreams(data, fourStreams);
    return MakeCompressedLiteralsHeader(ELiteralsType::Treeless, fourStreams, data.size(), streams.size()) + streams;
}

int THuffmanLiterals::GetTableLog() const
{
    return TableLog_;
}

std::string THuffmanLiterals::CompressStreams(TStringBuf data, bool fourStreams) const
{
    std::string streams(HUF_compressBound(data.size()) + 64, '\0');
    auto size = fourStreams
        ? HUF_compress4X_usingCTable(streams.data(), streams.size(), data.data(), data.size(), Table_.data(), /*flags*/ 0)
        : HUF_compress1X_usingCTable(streams.data(), streams.size(), data.data(), data.size(), Table_.data(), /*flags*/ 0);
    YT_VERIFY(!HUF_isError(size) && size > 0);
    streams.resize(size);
    return streams;
}

std::string MakeYtLikeText(i64 size, int seed)
{
    const std::vector<std::string> words = {"Job", "started", "finished", "JobId:", "OperationId:", "error", "Node", "slots", "chunk", "replica", "//tmp/table", "123ms"};
    std::mt19937 random(seed);
    std::string text;
    while (std::ssize(text) < size) {
        text += "2026-11-02 19:" + std::to_string(10 + random() % 50) + ":" + std::to_string(10 + random() % 50) + "," + std::to_string(100'000 + random() % 900'000) + "\tD\tCategory\t";
        int wordCount = 5 + static_cast<int>(random() % 20);
        for (int index = 0; index < wordCount; ++index) {
            text += words[random() % words.size()];
            text += ' ';
        }
        text += '\n';
    }
    text.resize(size);
    return text;
}

std::string MakeSkewedBytes(i64 size, int seed)
{
    std::mt19937 random(seed);
    std::geometric_distribution<int> distribution(/*p*/ 0.08);
    std::string bytes(size, '\0');
    for (auto& byte : bytes) {
        byte = static_cast<char>(std::min(distribution(random), 255));
    }
    return bytes;
}

std::string MakeRandomBytes(i64 size, int seed)
{
    std::mt19937 random(seed);
    std::string bytes(size, '\0');
    for (auto& byte : bytes) {
        byte = static_cast<char>(random());
    }
    return bytes;
}

std::string MakeShortPeriodData(i64 size, int seed)
{
    std::mt19937 random(seed);
    std::string data;
    while (std::ssize(data) < size) {
        auto pattern = MakeRandomBytes(1 + random() % 40, /*seed*/ random());
        int repeatCount = 1 + static_cast<int>(random() % 50);
        for (int repeat = 0; repeat < repeatCount; ++repeat) {
            data += pattern;
        }
        data += MakeRandomBytes(random() % 8, /*seed*/ random());
    }
    data.resize(size);
    return data;
}

std::string CompressWithLibzstd(TStringBuf data, int level, bool checksum, bool rawLiterals)
{
    std::unique_ptr<ZSTD_CCtx, decltype(&ZSTD_freeCCtx)> context(ZSTD_createCCtx(), &ZSTD_freeCCtx);
    ZSTD_CCtx_setParameter(context.get(), ZSTD_c_compressionLevel, level);
    ZSTD_CCtx_setParameter(context.get(), ZSTD_c_checksumFlag, checksum ? 1 : 0);
    if (rawLiterals) {
        ZSTD_CCtx_setParameter(context.get(), ZSTD_c_literalCompressionMode, ZSTD_ps_disable);
    }
    std::string frame(ZSTD_compressBound(data.size()), '\0');
    auto size = ZSTD_compress2(context.get(), frame.data(), frame.size(), data.data(), data.size());
    YT_VERIFY(!ZSTD_isError(size));
    frame.resize(size);
    return frame;
}

std::optional<std::string> DecompressWithLibzstd(TStringBuf frame, i64 contentSize)
{
    std::string output(contentSize + 1, '\0');
    auto size = ZSTD_decompress(output.data(), output.size(), frame.data(), frame.size());
    if (ZSTD_isError(size) || static_cast<i64>(size) != contentSize) {
        return std::nullopt;
    }
    output.resize(size);
    return output;
}

bool DecompressesWithLibzstd(TStringBuf frame, i64 contentSize)
{
    return DecompressWithLibzstd(frame, contentSize).has_value();
}

bool DecompressesWithLibzstdStreaming(TStringBuf frame, i64 contentSize)
{
    std::unique_ptr<ZSTD_DCtx, decltype(&ZSTD_freeDCtx)> context(ZSTD_createDCtx(), &ZSTD_freeDCtx);
    std::string output(contentSize + 1, '\0');
    ZSTD_inBuffer input{.src = frame.data(), .size = 0, .pos = 0};
    ZSTD_outBuffer outputBuffer{.dst = output.data(), .size = output.size(), .pos = 0};
    while (input.pos < frame.size()) {
        auto inputPosition = input.pos;
        input.size = input.pos + 1;
        auto result = ZSTD_decompressStream(context.get(), &outputBuffer, &input);
        if (ZSTD_isError(result)) {
            return false;
        }
        if (result == 0) {
            return input.pos == frame.size() && static_cast<i64>(outputBuffer.pos) == contentSize;
        }
        if (input.pos == inputPosition) {
            return false;
        }
    }
    return false;
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFastZstd
