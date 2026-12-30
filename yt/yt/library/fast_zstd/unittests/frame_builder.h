#pragma once

#include <yt/yt/library/fast_zstd/private.h>

#include <util/generic/strbuf.h>

#include <util/system/types.h>

#include <optional>
#include <string>
#include <vector>

namespace NYT::NFastZstd {

////////////////////////////////////////////////////////////////////////////////

std::string MakeFrameHeader(i64 contentSize, int dictionaryIdFlag = 0);
std::string MakeSingleSegmentFrameHeader(i64 contentSize);
std::string MakeOneByteContentSizeFrameHeader(i64 contentSize);
std::string MakeWindowedFrameHeader(i64 contentSize, int windowLog);
std::string MakeFrameHeaderWithoutContentSize(int windowLog);
std::string MakeSkippableFrame(TStringBuf payload, int magicVariant);
std::string MakeRawBlock(TStringBuf data, bool last);
std::string MakeRleBlock(char byte, i64 size, bool last);
std::string MakeCompressedBlock(TStringBuf content, bool last);
std::string MakeLiteralOnlyBlock(TStringBuf literalsSection, bool last);

std::vector<char> MakeExactBuffer(TStringBuf data);

std::string MakeRawLiterals(
    TStringBuf data);
std::string MakeRleLiterals(
    char byte,
    i64 size);
std::string MakeHuffmanTreeWithWideWeightTable(
    TStringBuf weights,
    int symbolCount);
std::string MakeCompressedLiteralsHeader(
    NDetail::ELiteralsType type,
    bool fourStreams,
    i64 regeneratedSize,
    i64 compressedSize);
std::string MakeZeroBitstream(
    i64 bitCount);

std::string MakeFseHuffmanTree(const std::vector<ui8>& weights, int tableLog, bool lowProbabilityCounts);
std::vector<ui8> ReadHuffmanTreeWeights(TStringBuf tree);
int CountLowProbabilityWeights(TStringBuf tree);

class THuffmanLiterals
{
public:
    std::string Encode(TStringBuf data, bool fourStreams, int maxTableLog = NDetail::MaxHuffmanBits);
    std::string EncodeTreeless(TStringBuf data, bool fourStreams) const;
    int GetTableLog() const;

private:
    std::vector<size_t> Table_;
    int TableLog_ = 0;

    std::string CompressStreams(TStringBuf data, bool fourStreams) const;
};

std::string MakeYtLikeText(i64 size, int seed);
std::string MakeSkewedBytes(i64 size, int seed);
std::string MakeRandomBytes(i64 size, int seed);
std::string MakeShortPeriodData(i64 size, int seed);
std::string CompressWithLibzstd(TStringBuf data, int level, bool checksum = false, bool rawLiterals = false);
std::optional<std::string> DecompressWithLibzstd(TStringBuf frame, i64 contentSize);
bool DecompressesWithLibzstd(TStringBuf frame, i64 contentSize);
bool DecompressesWithLibzstdStreaming(TStringBuf frame, i64 contentSize);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFastZstd
