#pragma once

#include "private.h"

#include <util/generic/strbuf.h>

#include <array>

namespace NYT::NFastZstd::NDetail {

////////////////////////////////////////////////////////////////////////////////

constexpr int HuffmanSlotCount = 3;
constexpr i64 LiteralBufferDistance = 128_KBs + 2_KBs;

struct THuffmanTable
{
    std::array<ui16, 1 << MaxHuffmanBits> Entries{};
};

struct TLiteralSection
{
    ELiteralsType LiteralType = ELiteralsType::Raw;
    size_t LiteralSize = 0;
    const ui8* LiteralData = nullptr;
    size_t LiteralDataSize = 0;
    bool FourStreams = false;
    const THuffmanTable* Huffman = nullptr;
};

////////////////////////////////////////////////////////////////////////////////

class TLiteralsDecoder
{
public:
    TLiteralsDecoder();
    TLiteralsDecoder(const TLiteralsDecoder&) = delete;
    TLiteralsDecoder& operator=(const TLiteralsDecoder&) = delete;
    ~TLiteralsDecoder();

    void Reset();
    size_t Parse(const char* data, size_t size, const char* inputEnd, TLiteralSection* section);
    TStringBuf Decode(const TLiteralSection& section, int bufferIndex, const char* inputBase, const char* inputEnd);
    bool DecodePair(const TLiteralSection& first, const TLiteralSection& second, const char* inputBase, TStringBuf* firstLiterals, TStringBuf* secondLiterals);

private:
    alignas(64) std::array<char, LiteralBufferDistance + MaxBlockSize + LiteralPadding> LiteralStorage_{};

    std::array<THuffmanTable, HuffmanSlotCount> HuffmanSlots_;
    int NextHuffmanSlot_ = 0;
    int CurrentHuffman_ = -1;

    char* GetLiteralBuffer(int index);
};

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFastZstd::NDetail
