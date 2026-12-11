#pragma once

#include "private.h"

#include <util/generic/strbuf.h>

#include <array>

namespace NYT::NFastZstd::NDetail {

////////////////////////////////////////////////////////////////////////////////

constexpr int MaxSequenceCount = static_cast<int>(MaxBlockSize / 3);
constexpr int SequenceSlotCount = 3;
constexpr int SequenceBufferCount = 4;
constexpr int SequenceBufferPadding = 1;

constexpr int MaxTableLog[3] = {9, 8, 9};
constexpr int TableCapacity[3] = {1 << MaxTableLog[0], 1 << MaxTableLog[1], 1 << MaxTableLog[2]};
constexpr int ArenaSize = (SequenceSlotCount + 1) * (TableCapacity[0] + TableCapacity[1] + TableCapacity[2]);

////////////////////////////////////////////////////////////////////////////////

struct TSeqEntry
{
    ui16 NextState = 0;
    ui8 ExtraBits = 0;
    ui8 NbBits = 0;
    ui32 Base = 0;
};

struct TSeq
{
    ui32 LitLength = 0;
    ui32 MatchLength = 0;
    ui32 OffsetValue = 0;
};

struct TSequenceCursor
{
    const ui8* Start = nullptr;
    size_t Size = 0;
    i64 BitsLeft = 0;
    std::array<ui32, 3> States{};
    ui64 FastLimit = 0;
};

struct TSequenceSection
{
    int SequenceCount = 0;
    int DecodedCount = 0;
    std::array<int, 3> TableSlots{};
    std::array<int, 3> TableLogs{};
    TSequenceCursor Cursor;
};

////////////////////////////////////////////////////////////////////////////////

class TSequencesDecoder
{
public:
    TSequencesDecoder();

    void Reset();
    void Parse(const char* data, size_t size, const char* inputBase, const TSequenceSection* busySection, TSequenceSection* section);
    void DecodeSingle(TSequenceSection* section, int bufferIndex);
    void DecodePair(TSequenceSection* first, int firstBufferIndex, TSequenceSection* second, int secondBufferIndex);
    char* Execute(const TSequenceSection& section, int bufferIndex, TStringBuf literals, char* output, char* frameStart, char* frameEnd, size_t blockSizeLimit);

private:
    alignas(64) std::array<TSeqEntry, ArenaSize> Arena_{};
    alignas(64) std::array<TSeq, SequenceBufferCount * MaxSequenceCount + SequenceBufferPadding> SequenceBuffer_{};

    std::array<int, 3> NextSlot_{};
    std::array<int, 3> CurrentTable_ = {-1, -1, -1};
    std::array<int, 3> CurrentTableLog_{};
    std::array<int, 3> PredefinedLog_{};
    std::array<ui32, 3> Repeats_ = {1, 4, 8};

    void BuildPredefined(int kind, const short* counts, int symbolCount, int tableLog);
    void BuildSequenceTable(int kind, int slot, const short* counts, int symbolCount, int tableLog);
    TSeq* GetSequences(int bufferIndex);
};

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFastZstd::NDetail
