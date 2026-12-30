#include "sequences.h"

#include "asm.h"
#include "decoder.h"
#include "fse_counts.h"
#include "helpers.h"
#include "reverse_bit_reader.h"

#include <util/system/compiler.h>
#include <util/system/sanitizers.h>
#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <iterator>
#include <utility>

#if FAST_ZSTD_ENABLED

#include <immintrin.h>

namespace NYT::NFastZstd::NDetail {

////////////////////////////////////////////////////////////////////////////////

namespace {

constexpr int PredefinedSlot = SequenceSlotCount;

enum ETableKind
{
    LiteralLength = 0,
    Offset = 1,
    MatchLength = 2,
};

constexpr int MaxSymbolCount[3] = {36, 32, 53};
constexpr int KindBase[3] = {0, (SequenceSlotCount + 1) * TableCapacity[0], (SequenceSlotCount + 1) * (TableCapacity[0] + TableCapacity[1])};

constexpr int GetSlotBase(int kind, int slot)
{
    return KindBase[kind] + slot * TableCapacity[kind];
}

constexpr ui32 LiteralLengthBase[36] = {
    0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15,
    16, 18, 20, 22, 24, 28, 32, 40, 48, 64, 128, 256, 512, 1024, 2048, 4096,
    8192, 16384, 32768, 65536,
};
constexpr ui8 LiteralLengthBits[36] = {
    0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
    1, 1, 1, 1, 2, 2, 3, 3, 4, 6, 7, 8, 9, 10, 11, 12,
    13, 14, 15, 16,
};
constexpr ui32 MatchLengthBase[53] = {
    3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18,
    19, 20, 21, 22, 23, 24, 25, 26, 27, 28, 29, 30, 31, 32, 33, 34,
    35, 37, 39, 41, 43, 47, 51, 59, 67, 83, 99, 131, 259, 515, 1027, 2051,
    4099, 8195, 16387, 32771, 65539,
};
constexpr ui8 MatchLengthBits[53] = {
    0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
    0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
    1, 1, 1, 1, 2, 2, 3, 3, 4, 4, 5, 7, 8, 9, 10, 11,
    12, 13, 14, 15, 16,
};
constexpr std::array<ui32, 32> OffsetBase = [] {
    std::array<ui32, 32> result{};
    for (int code = 0; code < 32; ++code) {
        result[code] = 1u << code;
    }
    return result;
}();
constexpr std::array<ui8, 32> OffsetBits = [] {
    std::array<ui8, 32> result{};
    for (int code = 0; code < 32; ++code) {
        result[code] = code;
    }
    return result;
}();

constexpr short PredefinedLiteralLength[36] = {
    4, 3, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 1, 1, 1,
    2, 2, 2, 2, 2, 2, 2, 2, 2, 3, 2, 1, 1, 1, 1, 1,
    -1, -1, -1, -1,
};
constexpr short PredefinedOffset[29] = {
    1, 1, 1, 1, 1, 1, 2, 2, 2, 1, 1, 1, 1, 1, 1, 1,
    1, 1, 1, 1, 1, 1, 1, 1, -1, -1, -1, -1, -1,
};
constexpr short PredefinedMatchLength[53] = {
    1, 4, 3, 2, 2, 2, 2, 2, 2, 1, 1, 1, 1, 1, 1, 1,
    1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1,
    1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, -1, -1,
    -1, -1, -1, -1, -1,
};

template <size_t N>
constexpr int SumCounts(const short (&counts)[N])
{
    int sum = 0;
    for (short count : counts) {
        sum += count < 0 ? -count : count;
    }
    return sum;
}

static_assert(SumCounts(PredefinedLiteralLength) == 64);
static_assert(SumCounts(PredefinedOffset) == 32);
static_assert(SumCounts(PredefinedMatchLength) == 64);

const ui32* const SymbolBase[3] = {LiteralLengthBase, OffsetBase.data(), MatchLengthBase};
const ui8* const SymbolBits[3] = {LiteralLengthBits, OffsetBits.data(), MatchLengthBits};

constexpr std::array<std::array<ui8, 16>, 16> PatternShuffle = [] {
    std::array<std::array<ui8, 16>, 16> result{};
    for (int offset = 1; offset < 16; ++offset) {
        for (int index = 0; index < 16; ++index) {
            result[offset][index] = index % offset;
        }
    }
    return result;
}();

constexpr std::array<ui8, 16> PatternDistance = [] {
    std::array<ui8, 16> result{};
    for (int offset = 1; offset < 16; ++offset) {
        result[offset] = offset * ((16 + offset - 1) / offset);
    }
    return result;
}();

////////////////////////////////////////////////////////////////////////////////

constexpr int MinFseTableLog = 5;
constexpr int FseTableLogCount = MaxFseTableLog - MinFseTableLog + 1;
constexpr int MaxFseTableSize = 1 << MaxFseTableLog;

constexpr int GetSpreadStep(int tableSize)
{
    return (tableSize >> 1) + (tableSize >> 3) + 3;
}

constexpr ui64 PartOnes = 0x0001000100010001ull;

struct TSpreadTables
{
    std::array<int, FseTableLogCount> StepInverse{};
    std::array<std::array<ui64, MaxFseTableSize + 1>, FseTableLogCount> QuarterPrefix{};
    std::array<std::array<ui32, 2 * MaxFseTableSize>, FseTableLogCount> StateValues{};
};

constexpr TSpreadTables SpreadTables = [] {
    TSpreadTables result;
    for (int tableLog = MinFseTableLog; tableLog <= MaxFseTableLog; ++tableLog) {
        int index = tableLog - MinFseTableLog;
        int tableSize = 1 << tableLog;
        int mask = tableSize - 1;
        ui32 step = GetSpreadStep(tableSize);
        ui32 inverse = step;
        for (int iteration = 0; iteration < 3; ++iteration) {
            inverse *= 2 - step * inverse;
        }
        result.StepInverse[index] = inverse & mask;
        std::array<ui64, 3> running{};
        for (int order = 0; order <= tableSize; ++order) {
            result.QuarterPrefix[index][order] = running[0] | ((running[0] + running[1]) << 16) | ((running[0] + running[1] + running[2]) << 32);
            int quarter = ((order * step) & mask) >> (tableLog - 2);
            if (order < tableSize && quarter < 3) {
                ++running[quarter];
            }
        }
        for (ui32 next = 1; next < 2u * tableSize; ++next) {
            int nbBits = tableLog;
            while ((next << nbBits) >= 2u * tableSize) {
                --nbBits;
            }
            result.StateValues[index][next] = (static_cast<ui32>(nbBits) << 24) + (next << nbBits) - tableSize;
        }
    }
    return result;
}();

Y_NO_INLINE FAST_ZSTD_TARGET int SpreadFseSymbols(const short* counts, int symbolCount, int tableLog, ui8* cellSymbols, ui16* gaps)
{
    int tableSize = 1 << tableLog;
    int mask = tableSize - 1;
    int step = GetSpreadStep(tableSize);
    alignas(32) std::array<ui8, MaxFseTableSize + 64> linear;
    alignas(16) std::array<ui8, MaxFseTableSize + 16> spread;
    std::array<ui16, MaxFseTableSymbols> lowCells;
    int position = 0;
    int lowCount = 0;
    auto pattern = _mm256_setzero_si256();
    for (int symbol = 0; symbol < symbolCount; ++symbol) {
        int count = counts[symbol];
        _mm256_storeu_si256(reinterpret_cast<__m256i*>(linear.data() + position), pattern);
        if (count > 32) [[unlikely]] {
            for (int index = 32; index < count; index += 32) {
                _mm256_storeu_si256(reinterpret_cast<__m256i*>(linear.data() + position + index), pattern);
            }
        }
        int isLow = count >> 31;
        position += count - isLow;
        lowCells[lowCount] = symbol;
        lowCount -= isLow;
        pattern = _mm256_sub_epi8(pattern, _mm256_set1_epi8(-1));
    }
    if (position + lowCount != tableSize) {
        ThrowFailureException("malformed FSE table");
    }
    const ui8* source = linear.data();
    if (lowCount > 0) {
        int inverse = SpreadTables.StepInverse[tableLog - MinFseTableLog];
        for (int index = 0; index < lowCount; ++index) {
            ui16 item = ((((tableSize - 1 - index) * inverse) & mask) << 6) | lowCells[index];
            int target = index;
            for (; target > 0 && lowCells[target - 1] > item; --target) {
                lowCells[target] = lowCells[target - 1];
            }
            lowCells[target] = item;
        }
        int read = 0;
        int write = 0;
        for (int index = 0; index <= lowCount; ++index) {
            int order = index < lowCount ? lowCells[index] >> 6 : tableSize;
            for (int offset = 0; offset < order - write; offset += 16) {
                std::memcpy(spread.data() + write + offset, linear.data() + read + offset, 16);
            }
            read += order - write;
            if (index < lowCount) {
                spread[order] = lowCells[index] & 63;
                gaps[index] = order - index;
            }
            write = order + 1;
        }
        source = spread.data();
    }
    gaps[lowCount] = 2 * MaxFseTableSize;
    int cell = 0;
    for (int index = 0; index < tableSize; index += 4) {
        cellSymbols[cell] = source[index];
        cellSymbols[(cell + step) & mask] = source[index + 1];
        cellSymbols[(cell + 2 * step) & mask] = source[index + 2];
        cellSymbols[(cell + 3 * step) & mask] = source[index + 3];
        cell = (cell + 4 * step) & mask;
    }
    return lowCount;
}

FAST_ZSTD_TARGET void BuildSeqTable(const short* counts, int symbolCount, int tableLog, const ui32* symbolBase, const ui8* symbolBits, ui32 slotBase, TSeqEntry* table)
{
    int tableSize = 1 << tableLog;
    alignas(16) std::array<ui8, MaxFseTableSize> cellSymbols;
    std::array<ui16, MaxFseTableSymbols + 1> gaps;
    int lowCount = SpreadFseSymbols(counts, symbolCount, tableLog, cellSymbols.data(), gaps.data());
    std::array<ui64, MaxFseTableSymbols> prototypes;
    for (int symbol = 0; symbol < symbolCount; ++symbol) {
        prototypes[symbol] = (static_cast<ui64>(symbolBase[symbol]) << 32) | (static_cast<ui64>(symbolBits[symbol]) << 16) | slotBase;
    }
    const ui32* values = SpreadTables.StateValues[tableLog - MinFseTableLog].data();
    auto store = [&] (int cell, ui64 entry) {
        std::memcpy(table + cell, &entry, sizeof(entry));
    };
    if (lowCount > tableSize / 4) {
        std::array<ui32, MaxFseTableSymbols> next;
        for (int symbol = 0; symbol < symbolCount; ++symbol) {
            next[symbol] = counts[symbol] == -1 ? 1 : counts[symbol];
        }
        for (int cell = 0; cell < tableSize; cell += 8) {
            ui64 group = Load64(cellSymbols.data() + cell);
            for (int lane = 0; lane < 8; ++lane) {
                ui32 symbol = (group >> (8 * lane)) & 0xFF;
                store(cell + lane, prototypes[symbol] + values[next[symbol]++]);
            }
        }
        return;
    }
    const auto* prefix = SpreadTables.QuarterPrefix[tableLog - MinFseTableLog].data();
    std::array<std::array<ui16, 4>, MaxFseTableSymbols> next;
    auto setNext = [&] (int symbol, ui64 parts) {
        std::memcpy(next[symbol].data(), &parts, sizeof(parts));
    };
    if (lowCount == 0) {
        int position = 0;
        for (int symbol = 0; symbol < symbolCount; ++symbol) {
            int count = counts[symbol];
            setNext(symbol, count * PartOnes + ((prefix[position + count] - prefix[position]) << 16));
            position += count;
        }
    } else {
        int position = 0;
        int gap = 0;
        for (int symbol = 0; symbol < symbolCount; ++symbol) {
            int count = counts[symbol];
            if (count <= 0) {
                setNext(symbol, PartOnes);
                continue;
            }
            int first = position;
            int last = first + count - 1;
            position += count;
            while (gaps[gap] <= first) {
                ++gap;
            }
            int begin = first + gap;
            while (gaps[gap] <= last) {
                ++gap;
            }
            int end = last + gap + 1;
            setNext(symbol, count * PartOnes + ((prefix[end] - prefix[begin]) << 16));
        }
    }
    int quarter = tableSize >> 2;
    for (int cell = 0; cell < quarter; cell += 8) {
        std::array<ui64, 4> groups;
        for (int part = 0; part < 4; ++part) {
            groups[part] = Load64(cellSymbols.data() + cell + part * quarter);
        }
        for (int lane = 0; lane < 8; ++lane) {
            for (int part = 0; part < 4; ++part) {
                ui32 symbol = (groups[part] >> (8 * lane)) & 0xFF;
                store(cell + part * quarter + lane, prototypes[symbol] + values[next[symbol][part]++]);
            }
        }
    }
}

////////////////////////////////////////////////////////////////////////////////

Y_FORCE_INLINE void Copy16(char* destination, const char* source)
{
    _mm_storeu_si128(reinterpret_cast<__m128i*>(destination), _mm_loadu_si128(reinterpret_cast<const __m128i*>(source)));
}

Y_FORCE_INLINE FAST_ZSTD_TARGET void Copy32(char* destination, const char* source)
{
    _mm256_storeu_si256(reinterpret_cast<__m256i*>(destination), _mm256_loadu_si256(reinterpret_cast<const __m256i*>(source)));
}

Y_FORCE_INLINE FAST_ZSTD_TARGET void WildCopy32(char* destination, const char* source, size_t size)
{
    char* end = destination + size;
    do {
        Copy32(destination, source);
        destination += 32;
        source += 32;
    } while (destination < end);
}

////////////////////////////////////////////////////////////////////////////////

Y_FORCE_INLINE FAST_ZSTD_TARGET void DecodeSequenceAbsolute(const TSeqEntry* arena, ui64* position, ui64* literalState, ui64* offsetState, ui64* matchState, TSeq* output)
{
    const TSeqEntry* literal = arena + *literalState;
    const TSeqEntry* offset = arena + *offsetState;
    const TSeqEntry* match = arena + *matchState;
    ui64 byte = *position >> 3;
    ui64 shift = *position | ~7ull;
    ui64 high = Load64(reinterpret_cast<const ui8*>(byte - 7));
    ui64 low = Load64(reinterpret_cast<const ui8*>(byte - 15));
    shift -= offset->ExtraBits;
    output->OffsetValue = offset->Base + _bzhi_u64(high >> (shift & 63), offset->ExtraBits);
    shift -= match->ExtraBits;
    output->MatchLength = match->Base + _bzhi_u64(high >> (shift & 63), match->ExtraBits);
    ui64 middle = byte * 8 + 8 + shift;
    ui64 window = (high << (-shift & 63)) | (low >> (shift & 63));
    ui64 next = 0;
    next -= literal->ExtraBits;
    output->LitLength = literal->Base + _bzhi_u64(window >> (next & 63), literal->ExtraBits);
    next -= literal->NbBits;
    *literalState = literal->NextState + _bzhi_u64(window >> (next & 63), literal->NbBits);
    next -= match->NbBits;
    *matchState = match->NextState + _bzhi_u64(window >> (next & 63), match->NbBits);
    next -= offset->NbBits;
    *offsetState = offset->NextState + _bzhi_u64(window >> (next & 63), offset->NbBits);
    *position = middle + next;
}

constexpr size_t FastSequenceWindow = 16;

static_assert(FastSequenceWindow >= 2 * sizeof(ui64));

ui64 GetFastLimit(const ui8* start, const ui8* base)
{
    return (std::max(reinterpret_cast<uintptr_t>(start), reinterpret_cast<uintptr_t>(base) + FastSequenceWindow) - 1) * 8;
}

ui64 GetAbsolutePosition(const TSequenceCursor& cursor)
{
    return reinterpret_cast<ui64>(cursor.Start) * 8 + cursor.BitsLeft;
}

FAST_ZSTD_TARGET void FinishSequences(const TSeqEntry* arena, TSequenceCursor* cursor, TSeq* output, int from, int count)
{
    int index = from;
    ui64 position = GetAbsolutePosition(*cursor);
    ui64 limit = cursor->FastLimit;
    ui64 literalState = cursor->States[LiteralLength];
    ui64 offsetState = cursor->States[Offset];
    ui64 matchState = cursor->States[MatchLength];
    while (index + 1 < count && position >= limit) {
        DecodeSequenceAbsolute(arena, &position, &literalState, &offsetState, &matchState, output + index);
        ++index;
    }
    cursor->States[LiteralLength] = literalState;
    cursor->States[Offset] = offsetState;
    cursor->States[MatchLength] = matchState;
    cursor->BitsLeft = position - reinterpret_cast<ui64>(cursor->Start) * 8;
    TReverseBitReader safe(cursor->Start, cursor->Size, cursor->BitsLeft);
    for (; index < count; ++index) {
        auto literal = arena[cursor->States[LiteralLength]];
        auto offset = arena[cursor->States[Offset]];
        auto match = arena[cursor->States[MatchLength]];
        ui32 offsetValue = offset.Base + safe.Read(offset.ExtraBits);
        ui32 matchLength = match.Base + safe.Read(match.ExtraBits);
        ui32 litLength = literal.Base + safe.Read(literal.ExtraBits);
        output[index] = {litLength, matchLength, offsetValue};
        if (index + 1 < count) {
            cursor->States[LiteralLength] = literal.NextState + safe.Read(literal.NbBits);
            cursor->States[MatchLength] = match.NextState + safe.Read(match.NbBits);
            cursor->States[Offset] = offset.NextState + safe.Read(offset.NbBits);
        }
    }
    if (safe.GetBitsLeft() != 0) {
        ThrowFailureException("sequence bitstream is not fully consumed");
    }
}

bool IsSequenceLaneBlocked(const TSequenceSection& section)
{
    return section.DecodedCount + 1 >= section.SequenceCount || GetAbsolutePosition(section.Cursor) < section.Cursor.FastLimit;
}

void FinishSection(const TSeqEntry* arena, TSequenceSection* section, TSeq* output)
{
    FinishSequences(arena, &section->Cursor, output, section->DecodedCount, section->SequenceCount);
    section->DecodedCount = section->SequenceCount;
}

TSequenceLaneState MakeSequenceLaneState(const TSequenceCursor& cursor)
{
    return {
        .Position = GetAbsolutePosition(cursor),
        .LiteralState = cursor.States[LiteralLength],
        .OffsetState = cursor.States[Offset],
        .MatchState = cursor.States[MatchLength],
    };
}

void StoreSequenceLaneState(const TSequenceLaneState& lane, TSequenceCursor* cursor)
{
    cursor->BitsLeft = lane.Position - reinterpret_cast<ui64>(cursor->Start) * 8;
    cursor->States[LiteralLength] = lane.LiteralState;
    cursor->States[Offset] = lane.OffsetState;
    cursor->States[MatchLength] = lane.MatchState;
}

void DecodeSequencePair(
    const TSeqEntry* arena,
    TSequenceSection* firstSection,
    TSequenceSection* secondSection,
    TSeq* firstBuffer,
    TSeq* secondBuffer)
{
    auto* first = &firstSection->Cursor;
    auto* second = &secondSection->Cursor;
    int pairCount = std::min(
        firstSection->SequenceCount - 1 - firstSection->DecodedCount,
        secondSection->SequenceCount - 1 - secondSection->DecodedCount);
    TSeq* firstOutput = firstBuffer + firstSection->DecodedCount;
    i64 secondDistance = (secondBuffer + secondSection->DecodedCount) - firstOutput;
    TSequencePairState state{
        .Arena = arena,
        .Output = firstOutput,
        .End = firstOutput + std::max(pairCount, 0),
        .SecondDistance = secondDistance * static_cast<i64>(sizeof(TSeq)),
        .FirstLimit = first->FastLimit,
        .SecondLimit = second->FastLimit,
        .First = MakeSequenceLaneState(*first),
        .Second = MakeSequenceLaneState(*second),
    };
    if (state.Output < state.End) {
        FastZstdDecodeSequencePairs(&state);
    }
    StoreSequenceLaneState(state.First, first);
    StoreSequenceLaneState(state.Second, second);
    int decoded = state.Output - firstOutput;
    NSan::Unpoison(firstOutput, decoded * sizeof(TSeq));
    NSan::Unpoison(firstOutput + secondDistance, decoded * sizeof(TSeq));
    firstSection->DecodedCount += decoded;
    secondSection->DecodedCount += decoded;
    if (IsSequenceLaneBlocked(*firstSection)) {
        FinishSection(arena, firstSection, firstBuffer);
    }
    if (IsSequenceLaneBlocked(*secondSection)) {
        FinishSection(arena, secondSection, secondBuffer);
    }
}

////////////////////////////////////////////////////////////////////////////////

Y_FORCE_INLINE FAST_ZSTD_TARGET void CopyShortOffsetMatch(char* output, size_t offset, size_t length)
{
    const char* match = output - offset;
    char* end = output + length;
    if (offset >= 32) {
        Copy32(output, match);
        Copy32(output + 32, match + 32);
        Copy32(output + 64, match + 64);
        Copy32(output + 96, match + 96);
        if (length > 128) [[unlikely]] {
            WildCopy32(output + 128, match + 128, length - 128);
        }
        return;
    }
    if (offset >= 16) {
        do {
            Copy16(output, match);
            output += 16;
            match += 16;
        } while (output < end);
        return;
    }
    auto pattern = _mm_shuffle_epi8(
        _mm_loadu_si128(reinterpret_cast<const __m128i*>(match)),
        _mm_loadu_si128(reinterpret_cast<const __m128i*>(PatternShuffle[offset].data())));
    _mm_storeu_si128(reinterpret_cast<__m128i*>(output), pattern);
    output += 16;
    match = output - PatternDistance[offset];
    while (output < end) {
        Copy16(output, match);
        output += 16;
        match += 16;
    }
}

static_assert(LiteralPadding >= 32);

constexpr ui64 RepeatBias = 32;

Y_FORCE_INLINE void UpdateBiasedRepeats(ui32 litLength, ui32 offsetValue, ui64* repeat0, ui64* repeat1, ui64* repeat2)
{
    ui32 repeatIndex = offsetValue - (litLength != 0);
    if (repeatIndex != 0) {
        std::swap(*repeat0, *repeat1);
    }
    if (repeatIndex > 2) {
        *repeat2 = *repeat0;
        *repeat0 = static_cast<ui64>(offsetValue) - 3 - RepeatBias;
    }
}

Y_NO_INLINE FAST_ZSTD_TARGET char* ExecuteBiasedSlowSequence(
    const TSeq& sequence, const char** literals, const char* literalEnd, char* output, char* frameStart, char* frameEnd,
    ui64* repeat0, ui64* repeat1, ui64* repeat2)
{
    size_t litLength = sequence.LitLength;
    size_t matchLength = sequence.MatchLength;
    ui32 offsetValue = sequence.OffsetValue;
    ui32 repeatIndex = offsetValue - (litLength != 0);
    if (repeatIndex == 2) {
        std::swap(*repeat0, *repeat2);
    } else if (offsetValue <= 3 && repeatIndex > 2) {
        *repeat0 = *repeat1 - 1;
    }
    size_t offset = *repeat0 + RepeatBias;
    if (*literals > literalEnd || output > frameEnd ||
        litLength > static_cast<size_t>(literalEnd - *literals) || litLength + matchLength > static_cast<size_t>(frameEnd - output))
    {
        ThrowFailureException("sequence overflows the block");
    }
    WildCopy32(output, *literals, litLength);
    output += litLength;
    *literals += litLength;
    if (offset - 1 >= static_cast<size_t>(output - frameStart)) {
        ThrowFailureException("match offset is out of the frame");
    }
    CopyShortOffsetMatch(output, offset, matchLength);
    return output + matchLength;
}

constexpr size_t FastSequenceSpan = 128;
constexpr size_t MediumSequenceSpan = 256;
constexpr size_t LongLiteralSpan = 288;
constexpr size_t LongMatchLimit = MaxBlockSize;

static_assert(FastSequenceSpan <= OutputPadding);
static_assert(MediumSequenceSpan <= 2 * FastSequenceSpan && LongLiteralSpan <= 3 * FastSequenceSpan);
static_assert(FastSequenceSpan == 128 && MediumSequenceSpan == 256 && LongLiteralSpan == 288);
static_assert(FastSequenceSpan == FAST_ZSTD_FAST_SEQUENCE_SPAN && MediumSequenceSpan == FAST_ZSTD_MEDIUM_SEQUENCE_SPAN);
static_assert(LongLiteralSpan == FAST_ZSTD_LONG_LITERAL_SPAN && LongMatchLimit == FAST_ZSTD_LONG_MATCH_LIMIT);

constexpr size_t ExecuteReadAhead = sizeof(TSeq);

static_assert(ExecuteReadAhead == FAST_ZSTD_EXECUTE_READ_AHEAD);
static_assert(SequenceBufferPadding * sizeof(TSeq) >= ExecuteReadAhead);
static_assert(RepeatBias == 32);

Y_NO_INLINE char* ExecuteBiasedBlendedSequences(const TSeq* sequence, int count, const char* literals, size_t literalSize, char* output, char* frameStart, char* frameEnd, ui32* repeats)
{
    const char* literalEnd = literals + literalSize;
    size_t produceLimit = static_cast<size_t>(frameEnd - frameStart) + OutputPadding - FastSequenceSpan;
    const TSeq* sequenceEnd = sequence + count;
    TFastSequencesState state{
        .LiteralEnd = literalEnd,
        .FrameStart = frameStart,
        .Repeats = {repeats[0] - RepeatBias, repeats[1] - RepeatBias, repeats[2] - RepeatBias},
    };
    auto& [repeat0, repeat1, repeat2] = state.Repeats;
    while (sequence < sequenceEnd) {
        size_t produced = output - frameStart;
        if (produced >= RepeatBias && produced <= produceLimit) [[likely]] {
            size_t room = (produceLimit - produced) / FastSequenceSpan + 1;
            state.End = sequence + std::min<size_t>(room, sequenceEnd - sequence);
            state.Index = reinterpret_cast<const char*>(sequence) - reinterpret_cast<const char*>(state.End);
            state.LiteralIndex = literals - literalEnd;
            state.Position = produced - RepeatBias;
            auto exit = FastZstdExecuteFastSequences(&state);
            sequence = reinterpret_cast<const TSeq*>(reinterpret_cast<const char*>(state.End) + state.Index);
            literals = literalEnd + state.LiteralIndex;
            if (exit == EFastSequenceExit::LiteralOverflow) [[unlikely]] {
                ThrowFailureException("sequences overflow the literals");
            }
            char* fastOutputEnd = frameStart + state.Position + RepeatBias;
            NSan::Unpoison(output, fastOutputEnd - output);
            output = fastOutputEnd;
            if (exit == EFastSequenceExit::End) {
                continue;
            }
        } else {
            UpdateBiasedRepeats(sequence->LitLength, sequence->OffsetValue, &repeat0, &repeat1, &repeat2);
        }
        output = ExecuteBiasedSlowSequence(*sequence, &literals, literalEnd, output, frameStart, frameEnd, &repeat0, &repeat1, &repeat2);
        ++sequence;
    }
    if (literals > literalEnd || output > frameEnd) {
        ThrowFailureException("sequences overflow the block");
    }
    size_t rest = literalEnd - literals;
    if (rest > static_cast<size_t>(frameEnd - output)) {
        ThrowFailureException("literals overflow the frame");
    }
    std::memcpy(output, literals, rest);
    repeats[0] = repeat0 + RepeatBias;
    repeats[1] = repeat1 + RepeatBias;
    repeats[2] = repeat2 + RepeatBias;
    return output + rest;
}

int ChooseSlot(int current, int busy, int* next)
{
    int slot = *next;
    while (slot == current || slot == busy) {
        slot = (slot + 1) % SequenceSlotCount;
    }
    *next = (slot + 1) % SequenceSlotCount;
    return slot;
}

} // namespace

////////////////////////////////////////////////////////////////////////////////

TSequencesDecoder::TSequencesDecoder()
{
    BuildPredefined(LiteralLength, PredefinedLiteralLength, std::size(PredefinedLiteralLength), /*tableLog*/ 6);
    BuildPredefined(Offset, PredefinedOffset, std::size(PredefinedOffset), /*tableLog*/ 5);
    BuildPredefined(MatchLength, PredefinedMatchLength, std::size(PredefinedMatchLength), /*tableLog*/ 6);
}

void TSequencesDecoder::Reset()
{
    CurrentTable_ = {-1, -1, -1};
    Repeats_ = {1, 4, 8};
}

void TSequencesDecoder::Parse(const char* input, size_t size, const char* inputBase, const TSequenceSection* busySection, TSequenceSection* section)
{
    const auto* data = reinterpret_cast<const ui8*>(input);
    if (size < 1) {
        ThrowFailureException("sequences section is truncated");
    }
    ui8 first = data[0];
    size_t position;
    int count;
    if (first < 128) {
        count = first;
        position = 1;
    } else if (first < 255) {
        if (size < 2) {
            ThrowFailureException("sequences section is truncated");
        }
        count = ((first - 128) << 8) + data[1];
        position = 2;
    } else {
        if (size < 3) {
            ThrowFailureException("sequences section is truncated");
        }
        count = data[1] + (data[2] << 8) + 0x7F00;
        position = 3;
    }
    if (count > MaxSequenceCount) {
        ThrowFailureException("too many sequences for a block");
    }
    if (count == 0) {
        if (position != size) {
            ThrowFailureException("extra bytes after an empty sequences section");
        }
        section->SequenceCount = 0;
        return;
    }
    if (position >= size) {
        ThrowFailureException("sequences section is truncated");
    }
    ui8 modes = data[position++];
    if (modes & 3) {
        ThrowFailureException("reserved sequence mode bits are set");
    }
    const int modeByKind[3] = {(modes >> 6) & 3, (modes >> 4) & 3, (modes >> 2) & 3};
    for (int kind : {LiteralLength, Offset, MatchLength}) {
        int mode = modeByKind[kind];
        int busySlot = busySection ? busySection->TableSlots[kind] : -1;
        if (mode == 0) {
            CurrentTable_[kind] = PredefinedSlot;
            CurrentTableLog_[kind] = PredefinedLog_[kind];
        } else if (mode == 1) {
            if (position >= size) {
                ThrowFailureException("sequences section is truncated");
            }
            int symbol = data[position++];
            if (symbol >= MaxSymbolCount[kind]) {
                ThrowFailureException("RLE sequence symbol is out of range");
            }
            int slot = ChooseSlot(CurrentTable_[kind], busySlot, &NextSlot_[kind]);
            int slotBase = GetSlotBase(kind, slot);
            Arena_[slotBase] = {.NextState = static_cast<ui16>(slotBase), .ExtraBits = SymbolBits[kind][symbol], .NbBits = 0, .Base = SymbolBase[kind][symbol]};
            CurrentTable_[kind] = slot;
            CurrentTableLog_[kind] = 0;
        } else if (mode == 2) {
            TNormalizedCounts counts;
            int symbolCount = 0;
            int tableLog = 0;
            position += ReadNormalizedCounts(data + position, size - position, MaxTableLog[kind], MaxSymbolCount[kind], &counts, &symbolCount, &tableLog);
            int slot = ChooseSlot(CurrentTable_[kind], busySlot, &NextSlot_[kind]);
            BuildSequenceTable(kind, slot, counts.data(), symbolCount, tableLog);
            CurrentTable_[kind] = slot;
            CurrentTableLog_[kind] = tableLog;
        } else if (CurrentTable_[kind] < 0) {
            ThrowFailureException("repeat sequence mode without a previous table");
        }
        section->TableSlots[kind] = CurrentTable_[kind];
        section->TableLogs[kind] = CurrentTableLog_[kind];
    }
    section->SequenceCount = count;
    auto& cursor = section->Cursor;
    cursor.Start = data + position;
    cursor.Size = size - position;
    cursor.FastLimit = GetFastLimit(cursor.Start, reinterpret_cast<const ui8*>(inputBase));
    if (cursor.Size == 0 || cursor.Start[cursor.Size - 1] == 0) {
        ThrowFailureException("sequence bitstream has no end mark");
    }
    auto safe = TReverseBitReader::FromStream(cursor.Start, cursor.Size);
    for (int kind : {LiteralLength, Offset, MatchLength}) {
        cursor.States[kind] = GetSlotBase(kind, section->TableSlots[kind]) + safe.Read(section->TableLogs[kind]);
    }
    cursor.BitsLeft = safe.GetBitsLeft();
}

TSeq* TSequencesDecoder::GetSequences(int bufferIndex)
{
    return SequenceBuffer_.data() + bufferIndex * static_cast<size_t>(MaxSequenceCount);
}

void TSequencesDecoder::DecodeSingle(TSequenceSection* section, int bufferIndex)
{
    if (section->DecodedCount < section->SequenceCount) {
        FinishSection(Arena_.data(), section, GetSequences(bufferIndex));
    }
}

void TSequencesDecoder::DecodePair(TSequenceSection* first, int firstBufferIndex, TSequenceSection* second, int secondBufferIndex)
{
    if (first->DecodedCount < first->SequenceCount && second->DecodedCount < second->SequenceCount) {
        DecodeSequencePair(
            Arena_.data(),
            first,
            second,
            GetSequences(firstBufferIndex),
            GetSequences(secondBufferIndex));
        return;
    }
    DecodeSingle(first, firstBufferIndex);
    DecodeSingle(second, secondBufferIndex);
}

char* TSequencesDecoder::Execute(const TSequenceSection& section, int bufferIndex, TStringBuf literals, char* output, char* frameStart, char* frameEnd, size_t blockSizeLimit)
{
    char* end = ExecuteBiasedBlendedSequences(
        GetSequences(bufferIndex),
        section.SequenceCount,
        literals.data(),
        literals.size(),
        output,
        frameStart,
        frameEnd,
        Repeats_.data());
    if (static_cast<size_t>(end - output) > blockSizeLimit) {
        ThrowFailureException("decoded block is larger than the block size limit");
    }
    return end;
}

void TSequencesDecoder::BuildPredefined(int kind, const short* counts, int symbolCount, int tableLog)
{
    BuildSequenceTable(kind, PredefinedSlot, counts, symbolCount, tableLog);
    PredefinedLog_[kind] = tableLog;
}

void TSequencesDecoder::BuildSequenceTable(int kind, int slot, const short* counts, int symbolCount, int tableLog)
{
    int slotBase = GetSlotBase(kind, slot);
    BuildSeqTable(counts, symbolCount, tableLog, SymbolBase[kind], SymbolBits[kind], slotBase, Arena_.data() + slotBase);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFastZstd::NDetail

#endif
