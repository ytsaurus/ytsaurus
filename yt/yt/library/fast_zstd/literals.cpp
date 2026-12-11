#include "literals.h"

#include "asm.h"
#include "fse_counts.h"
#include "helpers.h"
#include "reverse_bit_reader.h"

#include <library/cpp/yt/assert/assert.h>

#include <util/system/compiler.h>
#include <util/system/sanitizers.h>
#include <algorithm>
#include <bit>
#include <cstddef>
#include <cstring>
#include <limits>

#if defined(_asan_enabled_)
#include <sanitizer/asan_interface.h>
#endif

#if FAST_ZSTD_ENABLED

#include <immintrin.h>

namespace NYT::NFastZstd::NDetail {

////////////////////////////////////////////////////////////////////////////////

namespace {

constexpr int HuffmanWeightCapacity = 288;
constexpr size_t HuffmanTailReach = 16;

static_assert(LiteralBufferDistance >= MaxBlockSize + LiteralPadding);
static_assert(LiteralBufferDistance == FAST_ZSTD_LITERAL_BUFFER_DISTANCE);
static_assert(64 - MaxHuffmanBits == FAST_ZSTD_HUFFMAN_SHIFT);

Y_FORCE_INLINE ui8 GetHuffmanSymbol(ui16 entry)
{
    return entry >> 8;
}

Y_FORCE_INLINE int GetHuffmanBits(ui16 entry)
{
    return entry & 0xFF;
}

constexpr int MaxHuffmanWeightLog = 6;
constexpr int MaxHuffmanWeightSymbols = 16;
constexpr int MaxLog6HuffmanWeightSymbols = 12;
constexpr int WeightRoundBits = 4 * MaxHuffmanWeightLog;
constexpr size_t WeightStreamFrontPad = 8;
constexpr size_t WeightStreamReach = NormalizedCountsReach + 8;

struct TWeightEntry
{
    ui8 Symbol = 0;
    ui8 Shift = 0;
    ui16 Base = 0;
};

static_assert(sizeof(TWeightEntry) == 4 && offsetof(TWeightEntry, Shift) == 1 && offsetof(TWeightEntry, Base) == 2);

constexpr int MinHuffmanWeightLog = 5;

constexpr auto WeightStates = [] {
    std::array<std::array<ui32, 2 << MaxHuffmanWeightLog>, MaxHuffmanWeightLog - MinHuffmanWeightLog + 1> result{};
    for (int tableLog = MinHuffmanWeightLog; tableLog <= MaxHuffmanWeightLog; ++tableLog) {
        for (ui32 next = 1; next < 2u << tableLog; ++next) {
            int nbBits = tableLog;
            while ((next << nbBits) >= 2u << tableLog) {
                --nbBits;
            }
            result[tableLog - MinHuffmanWeightLog][next] = ((MaxHuffmanWeightLog - nbBits) << 8) | (((next << nbBits) - (1u << tableLog)) << 16);
        }
    }
    return result;
}();

FAST_ZSTD_TARGET void BuildWeightTable(const short* counts, int symbolCount, int tableLog, TWeightEntry* table)
{
    int tableSize = 1 << tableLog;
    int mask = tableSize - 1;
    int step = (tableSize >> 1) + (tableSize >> 3) + 3;
    alignas(32) std::array<ui8, (1 << MaxHuffmanWeightLog) + 32> linear;
    std::array<ui8, MaxHuffmanWeightSymbols> lowSymbols;
    int position = 0;
    int lowCount = 0;
    for (int symbol = 0; symbol < symbolCount; ++symbol) {
        int count = counts[symbol];
        auto pattern = _mm256_set1_epi8(symbol);
        _mm256_storeu_si256(reinterpret_cast<__m256i*>(linear.data() + position), pattern);
        if (count > 32) {
            _mm256_storeu_si256(reinterpret_cast<__m256i*>(linear.data() + position + 32), pattern);
        }
        position += std::max(count, 0);
        lowSymbols[lowCount] = symbol;
        lowCount += count == -1;
    }
    if (position + lowCount != tableSize) {
        ThrowFailureException("malformed FSE table");
    }
    int highThreshold = tableSize - 1 - lowCount;
    alignas(32) std::array<ui8, 1 << MaxHuffmanWeightLog> cells{};
    int read = 0;
    int cell = 0;
    for (int index = 0; index < tableSize; ++index) {
        cells[cell] = linear[read];
        read += cell <= highThreshold;
        cell = (cell + step) & mask;
    }
    for (int index = 0; index < lowCount; ++index) {
        cells[tableSize - 1 - index] = lowSymbols[index];
    }
    auto lowCells = _mm256_load_si256(reinterpret_cast<const __m256i*>(cells.data()));
    auto highCells = _mm256_load_si256(reinterpret_cast<const __m256i*>(cells.data() + 32));
    ui64 highMask = tableSize > 32 ? ~0ull : 0;
    const auto& states = WeightStates[tableLog - MinHuffmanWeightLog];
    for (int symbol = 0; symbol < symbolCount; ++symbol) {
        auto pattern = _mm256_set1_epi8(symbol);
        ui64 cellMask = static_cast<ui32>(_mm256_movemask_epi8(_mm256_cmpeq_epi8(lowCells, pattern)));
        cellMask |= (static_cast<ui64>(static_cast<ui32>(_mm256_movemask_epi8(_mm256_cmpeq_epi8(highCells, pattern)))) << 32) & highMask;
        ui32 next = counts[symbol] == -1 ? 1 : counts[symbol];
        for (; cellMask; cellMask &= cellMask - 1) {
            ui32 entry = states[next++] | symbol;
            std::memcpy(table + __builtin_ctzll(cellMask), &entry, sizeof(entry));
        }
    }
}

FAST_ZSTD_TARGET int DecodeHuffmanWeights(const ui8* data, size_t size, const ui8* inputEnd, ui8* weights)
{
    YT_VERIFY(size < NormalizedCountsReach);
    alignas(32) std::array<ui8, WeightStreamFrontPad + WeightStreamReach> buffer;
    const ui8* copy = data;
    if (static_cast<size_t>(inputEnd - data) < WeightStreamReach) {
        buffer = {};
        std::memcpy(buffer.data() + WeightStreamFrontPad, data, size);
        copy = buffer.data() + WeightStreamFrontPad;
    }
    TNormalizedCounts counts;
    int symbolCount = 0;
    int tableLog = 0;
    size_t header = ReadPaddedNormalizedCounts(copy, size, MaxHuffmanWeightLog, MaxFseTableSymbols, &counts, &symbolCount, &tableLog);
    if (tableLog == MaxHuffmanWeightLog && symbolCount > MaxLog6HuffmanWeightSymbols) {
        ThrowFailureException("Huffman weight table has too many symbols for its log");
    }
    if (symbolCount > MaxHuffmanWeightSymbols) {
        ThrowUnsupportedException("Huffman weight table has too many symbols");
    }
    std::array<TWeightEntry, 1 << MaxHuffmanWeightLog> table;
    BuildWeightTable(counts.data(), symbolCount, tableLog, table.data());
    const ui8* stream = copy + header;
    size_t streamSize = size - header;
    if (streamSize == 0 || stream[streamSize - 1] == 0) {
        ThrowFailureException("bitstream has no end mark");
    }
    int endMarkBit = std::bit_width(stream[streamSize - 1]) - 1;
    i64 bitsLeft = static_cast<i64>(streamSize) * 8 - 8 + endMarkBit;
    auto read = [&] (int count) FAST_ZSTD_TARGET {
        bitsLeft -= count;
        return static_cast<ui32>(_bzhi_u64(Load64(stream + (bitsLeft >> 3)) >> (bitsLeft & 7), count));
    };
    ui32 state1 = read(tableLog);
    ui32 state2 = read(tableLog);
    if (bitsLeft < 0) {
        ThrowFailureException("Huffman weights are truncated");
    }
    int count = 0;
    if (bitsLeft >= WeightRoundBits) {
        i64 windowStart = (bitsLeft - WeightRoundBits) & ~7ll;
        ui64 window = Load64(stream + (windowStart >> 3));
        i64 offset = bitsLeft - windowStart;
        auto step = [&] (ui32* state) FAST_ZSTD_TARGET {
            const auto& entry = table[*state];
            weights[count++] = entry.Symbol;
            ui32 lookahead = _bzhi_u64(window >> (offset - MaxHuffmanWeightLog), MaxHuffmanWeightLog);
            *state = entry.Base + (lookahead >> entry.Shift);
            offset += entry.Shift - MaxHuffmanWeightLog;
        };
        for (;;) {
            step(&state1);
            step(&state2);
            i64 nextStart = std::max<i64>((windowStart + offset - WeightRoundBits - 2 * MaxHuffmanWeightLog) & ~7ll, 0);
            ui64 nextWindow = Load64(stream + (nextStart >> 3));
            step(&state1);
            step(&state2);
            bitsLeft = windowStart + offset;
            if (bitsLeft < WeightRoundBits || count > 250) {
                break;
            }
            windowStart = nextStart;
            window = nextWindow;
            offset = bitsLeft - windowStart;
        }
    }
    i64 tailStart = bitsLeft >= WeightRoundBits + MaxHuffmanWeightLog ? (bitsLeft - WeightRoundBits - MaxHuffmanWeightLog) & ~7ll : -8;
    ui64 tailWindow = Load64(stream + (tailStart >> 3));
    auto tailStep = [&] (ui32* state) FAST_ZSTD_TARGET {
        const auto& entry = table[*state];
        weights[count++] = entry.Symbol;
        ui32 lookahead = _bzhi_u64(tailWindow >> (bitsLeft - MaxHuffmanWeightLog - tailStart), MaxHuffmanWeightLog);
        *state = entry.Base + (lookahead >> entry.Shift);
        bitsLeft += entry.Shift - MaxHuffmanWeightLog;
    };
    for (;;) {
        if (count >= 255) {
            ThrowFailureException("too many Huffman weights");
        }
        tailStep(&state1);
        if (bitsLeft < 0) {
            weights[count++] = table[state2].Symbol;
            break;
        }
        if (count >= 255) {
            ThrowFailureException("too many Huffman weights");
        }
        tailStep(&state2);
        if (bitsLeft < 0) {
            weights[count++] = table[state1].Symbol;
            break;
        }
    }
    if (count > 255) {
        ThrowFailureException("too many Huffman weights");
    }
    return count;
}

FAST_ZSTD_TARGET void BuildHuffmanTable(ui8* weights, int count, THuffmanTable* table)
{
    int pairCount = (count + 1 + 63) / 64;
    std::array<__m256i, 2 * HuffmanWeightCapacity / 64> chunks;
    const auto zero = _mm256_setzero_si256();
    const auto lowPowers = _mm256_setr_epi8(
        0, 1, 2, 4, 8, 16, 32, 64, -128, 0, 0, 0, 0, 0, 0, 0,
        0, 1, 2, 4, 8, 16, 32, 64, -128, 0, 0, 0, 0, 0, 0, 0);
    const auto highPowers = _mm256_setr_epi8(
        0, 0, 0, 0, 0, 0, 0, 0, 0, 1, 2, 4, 0, 0, 0, 0,
        0, 0, 0, 0, 0, 0, 0, 0, 0, 1, 2, 4, 0, 0, 0, 0);
    auto tooLarge = zero;
    auto lowSum = zero;
    auto highSum = zero;
    int shortest = 0;
    for (int chunk = 0; chunk < 2 * pairCount; ++chunk) {
        auto weightChunk = _mm256_load_si256(reinterpret_cast<const __m256i*>(weights + 32 * chunk));
        chunks[chunk] = weightChunk;
        tooLarge = _mm256_or_si256(tooLarge, _mm256_cmpgt_epi8(weightChunk, _mm256_set1_epi8(MaxHuffmanBits)));
        lowSum = _mm256_add_epi64(lowSum, _mm256_sad_epu8(_mm256_shuffle_epi8(lowPowers, weightChunk), zero));
        highSum = _mm256_add_epi64(highSum, _mm256_sad_epu8(_mm256_shuffle_epi8(highPowers, weightChunk), zero));
        shortest += __builtin_popcount(_mm256_movemask_epi8(_mm256_cmpeq_epi8(weightChunk, _mm256_set1_epi8(1))));
    }
    if (!_mm256_testz_si256(tooLarge, tooLarge)) {
        ThrowUnsupportedException("Huffman weight is too large");
    }
    auto sums = _mm256_add_epi64(lowSum, _mm256_slli_epi64(highSum, 8));
    auto halves = _mm_add_epi64(_mm256_castsi256_si128(sums), _mm256_extracti128_si256(sums, 1));
    ui32 total = _mm_cvtsi128_si64(_mm_add_epi64(halves, _mm_unpackhi_epi64(halves, halves)));
    if (total == 0) {
        ThrowFailureException("empty Huffman table");
    }
    int maxBits = std::bit_width(total);
    if (maxBits > MaxHuffmanBits) {
        ThrowUnsupportedException("Huffman table is too deep");
    }
    ui32 rest = (1u << maxBits) - total;
    if (rest & (rest - 1)) {
        ThrowFailureException("Huffman weights do not complete a tree");
    }
    int lastWeight = std::bit_width(rest);
    if (shortest + (lastWeight == 1 ? 1 : 0) < 2) {
        ThrowFailureException("Huffman tree has fewer than two longest codes");
    }
    weights[count] = lastWeight;
    chunks[count / 32] = _mm256_load_si256(reinterpret_cast<const __m256i*>(weights + 32 * (count / 32)));
    int scale = MaxHuffmanBits - maxBits;
    auto* output = table->Entries.data();
    auto fill = [&] (int weight, const auto& writeRun) FAST_ZSTD_TARGET {
        ui32 entryBits = maxBits + 1 - weight;
        auto pattern = _mm256_set1_epi8(weight);
        for (int pair = 0; pair < pairCount; ++pair) {
            ui64 mask = static_cast<ui32>(_mm256_movemask_epi8(_mm256_cmpeq_epi8(chunks[2 * pair], pattern))) |
                (static_cast<ui64>(static_cast<ui32>(_mm256_movemask_epi8(_mm256_cmpeq_epi8(chunks[2 * pair + 1], pattern)))) << 32);
            for (; mask; mask &= mask - 1) {
                ui32 symbol = 64 * pair + __builtin_ctzll(mask);
                writeRun(static_cast<ui16>((symbol << 8) | entryBits));
            }
        }
    };
    for (int weight = 1; weight <= maxBits; ++weight) {
        ui32 length = 1u << (weight - 1 + scale);
        if (length == 1) {
            fill(weight, [&] (ui16 entry) FAST_ZSTD_TARGET {
                *output++ = entry;
            });
        } else if (length == 2) {
            fill(weight, [&] (ui16 entry) FAST_ZSTD_TARGET {
                ui32 pattern = entry * 0x00010001u;
                std::memcpy(output, &pattern, 4);
                output += 2;
            });
        } else if (length == 4) {
            fill(weight, [&] (ui16 entry) FAST_ZSTD_TARGET {
                ui64 pattern = entry * 0x0001000100010001ull;
                std::memcpy(output, &pattern, 8);
                output += 4;
            });
        } else if (length == 8) {
            fill(weight, [&] (ui16 entry) FAST_ZSTD_TARGET {
                _mm_storeu_si128(reinterpret_cast<__m128i*>(output), _mm_set1_epi16(entry));
                output += 8;
            });
        } else if (length == 16) {
            fill(weight, [&] (ui16 entry) FAST_ZSTD_TARGET {
                _mm256_storeu_si256(reinterpret_cast<__m256i*>(output), _mm256_set1_epi16(entry));
                output += 16;
            });
        } else if (length == 32) {
            fill(weight, [&] (ui16 entry) FAST_ZSTD_TARGET {
                auto run = _mm256_set1_epi16(entry);
                _mm256_storeu_si256(reinterpret_cast<__m256i*>(output), run);
                _mm256_storeu_si256(reinterpret_cast<__m256i*>(output + 16), run);
                output += 32;
            });
        } else {
            fill(weight, [&] (ui16 entry) FAST_ZSTD_TARGET {
                auto run = _mm256_set1_epi16(entry);
                for (ui32 offset = 0; offset < length; offset += 64) {
                    _mm256_storeu_si256(reinterpret_cast<__m256i*>(output + offset), run);
                    _mm256_storeu_si256(reinterpret_cast<__m256i*>(output + offset + 16), run);
                    _mm256_storeu_si256(reinterpret_cast<__m256i*>(output + offset + 32), run);
                    _mm256_storeu_si256(reinterpret_cast<__m256i*>(output + offset + 48), run);
                }
                output += length;
            });
        }
    }
}

size_t GetHuffmanTreeSize(const ui8* data, size_t size)
{
    if (size < 1) {
        ThrowFailureException("Huffman tree is truncated");
    }
    ui8 header = data[0];
    size_t treeSize = header >= 128 ? 1 + (header - 127 + 1) / 2 : 1 + static_cast<size_t>(header);
    if (treeSize > size) {
        ThrowFailureException("Huffman tree is truncated");
    }
    return treeSize;
}

FAST_ZSTD_TARGET void ReadHuffmanTree(const ui8* data, size_t size, const ui8* inputEnd, THuffmanTable* table)
{
    alignas(32) std::array<ui8, HuffmanWeightCapacity> weights{};
    int count;
    ui8 header = data[0];
    if (header >= 128) {
        count = header - 127;
        for (int index = 0; index < count; ++index) {
            ui8 byte = data[1 + index / 2];
            weights[index] = index % 2 == 0 ? byte >> 4 : byte & 15;
        }
    } else {
        count = DecodeHuffmanWeights(data + 1, size - 1, inputEnd, weights.data());
    }
    BuildHuffmanTable(weights.data(), count, table);
}

struct THuffmanStream
{
    const ui8* Start = nullptr;
    size_t Size = 0;
    const ui8* Pointer = nullptr;
    ui64 Bits = 0;
    const ui8* Floor = nullptr;

    void Init(const ui8* start, size_t size, const ui8* inputBase)
    {
        Start = start;
        Size = size;
        Pointer = start + size - 8;
        Bits = (Load64(Pointer) | 1) << (9 - std::bit_width(start[size - 1]));
        Floor = start - std::min<size_t>(HuffmanTailReach, start - inputBase);
    }

    i64 GetBitsLeft() const
    {
        return (Pointer - Start) * 8 + 64 - __builtin_ctzll(Bits);
    }
};

Y_FORCE_INLINE ui8 DecodeHuffmanFast(const ui16* entries, ui64* bits)
{
    ui32 entry = entries[*bits >> (64 - MaxHuffmanBits)];
    *bits <<= entry & 63;
    return GetHuffmanSymbol(entry);
}

Y_FORCE_INLINE void RefillHuffman(const ui8** pointer, ui64* bits)
{
    int consumed = __builtin_ctzll(*bits);
    *pointer -= consumed >> 3;
    *bits = (Load64(*pointer) | 1) << (consumed & 7);
}

Y_FORCE_INLINE ui8 DecodeHuffmanAndRefill(const ui16* entries, const ui8** pointer, ui64* bits)
{
    int consumed = __builtin_ctzll(*bits);
    *pointer -= consumed >> 3;
    ui64 fresh = Load64(*pointer) | 1;
    ui32 entry = entries[*bits >> (64 - MaxHuffmanBits)];
    *bits = fresh << ((consumed & 7) + (entry & 63));
    return GetHuffmanSymbol(entry);
}

void FinishHuffmanStream(const ui16* entries, const ui8* start, size_t size, i64 bitsLeft, ui8* output, ui8* outputEnd)
{
    TReverseBitReader safe(start, size, bitsLeft);
    while (output < outputEnd) {
        ui16 entry = entries[safe.Peek(MaxHuffmanBits)];
        *output++ = GetHuffmanSymbol(entry);
        safe.Skip(GetHuffmanBits(entry));
    }
    if (safe.GetBitsLeft() != 0) {
        ThrowFailureException("Huffman stream is not fully consumed");
    }
}

FAST_ZSTD_TARGET void DecodeHuffmanStream(const ui16* entries, THuffmanStream* stream, ui8* output, ui8* outputEnd)
{
    const ui8* pointer = stream->Pointer;
    ui64 bits = stream->Bits;
    for (;;) {
        size_t iterations = std::min<size_t>((pointer - stream->Floor) / 7, (outputEnd - output) / 5);
        if (iterations == 0) {
            break;
        }
        ui8* limit = output + 5 * iterations;
        do {
            output[0] = DecodeHuffmanFast(entries, &bits);
            output[1] = DecodeHuffmanFast(entries, &bits);
            output[2] = DecodeHuffmanFast(entries, &bits);
            output[3] = DecodeHuffmanFast(entries, &bits);
            output[4] = DecodeHuffmanFast(entries, &bits);
            output += 5;
            RefillHuffman(&pointer, &bits);
        } while (output < limit);
    }
    stream->Pointer = pointer;
    stream->Bits = bits;
    FinishHuffmanStream(entries, stream->Start, stream->Size, stream->GetBitsLeft(), output, outputEnd);
}

constexpr int ShortTailSymbols = 7;
constexpr int SymbolsPerRefill = 5;

static_assert(SymbolsPerRefill * MaxHuffmanBits <= 64 - 9 && ShortTailSymbols < 8);
static_assert(LiteralPadding >= sizeof(ui64));

constexpr int EarlyRefillSymbols = 4;
constexpr int EarlyRefillOffset = 7 + MaxHuffmanBits;
constexpr i64 EarlyRefillReach = (EarlyRefillOffset + (EarlyRefillSymbols - 1) * MaxHuffmanBits) / 8;
constexpr i64 EarlyRefillReserve = EarlyRefillOffset / 8;

static_assert(EarlyRefillOffset + EarlyRefillSymbols * MaxHuffmanBits <= 63);

FAST_ZSTD_TARGET bool TryFinishShortTails(const ui16* entries, const std::array<THuffmanStream, 4>& streams, const std::array<ui8*, 4>& outputs, const std::array<ui8*, 4>& outputEnds)
{
    for (int index = 0; index < 4; ++index) {
        if (outputEnds[index] - outputs[index] > ShortTailSymbols) {
            return false;
        }
    }
    std::array<ui64, 4> symbols{};
    std::array<i64, 4> consumed{};
    bool clamped = false;
    for (int index = 0; index < 4; ++index) {
        const auto& stream = streams[index];
        int count = static_cast<int>(outputEnds[index] - outputs[index]);
        const ui8* pointer = stream.Pointer;
        ui64 bits = stream.Bits;
        for (int symbol = 0; symbol < ShortTailSymbols; ++symbol) {
            if (symbol == SymbolsPerRefill) {
                int used = __builtin_ctzll(bits);
                i64 back = used >> 3;
                i64 room = pointer - stream.Floor;
                clamped |= back > room;
                pointer -= std::min(back, room);
                bits = (Load64(pointer) | 1) << (used & 7);
            }
            ui32 entry = entries[bits >> (64 - MaxHuffmanBits)];
            bits <<= entry & 63;
            symbols[index] |= static_cast<ui64>(GetHuffmanSymbol(entry)) << (8 * symbol);
            consumed[index] += symbol < count ? GetHuffmanBits(entry) : 0;
        }
    }
    if (clamped) {
        return false;
    }
    for (int index = 0; index < 4; ++index) {
        if (consumed[index] != streams[index].GetBitsLeft()) {
            ThrowFailureException("Huffman stream is not fully consumed");
        }
        int count = static_cast<int>(outputEnds[index] - outputs[index]);
        ui64 mask = (1ull << (8 * count)) - 1;
        ui64 word = (Load64(outputs[index]) & ~mask) | (symbols[index] & mask);
        std::memcpy(outputs[index], &word, sizeof(word));
    }
    return true;
}

FAST_ZSTD_TARGET void DecodeFourHuffmanStreams(const ui16* entries, std::array<THuffmanStream, 4>* streams, ui8* output, size_t segment, const std::array<ui8*, 4>& outputEnds)
{
    auto& stream = *streams;
    for (const auto& item : stream) {
        YT_VERIFY(__builtin_ctzll(item.Bits) <= 8);
    }
    ui8* low = output;
    ui8* high = output + 2 * segment;
    const ui8* pointer0 = stream[0].Pointer;
    const ui8* pointer1 = stream[1].Pointer;
    const ui8* pointer2 = stream[2].Pointer;
    const ui8* pointer3 = stream[3].Pointer;
    ui64 bits0 = stream[0].Bits;
    ui64 bits1 = stream[1].Bits;
    ui64 bits2 = stream[2].Bits;
    ui64 bits3 = stream[3].Bits;
    auto batches = [] (const ui8* pointer, const ui8* floor) {
        return static_cast<size_t>(std::max<i64>(pointer - floor - EarlyRefillReserve, 0)) / EarlyRefillReach;
    };
    for (;;) {
        size_t iterations = std::min({
            batches(pointer0, stream[0].Floor),
            batches(pointer1, stream[1].Floor),
            batches(pointer2, stream[2].Floor),
            batches(pointer3, stream[3].Floor),
            static_cast<size_t>(outputEnds[3] - (high + segment)) / EarlyRefillSymbols,
        });
        if (iterations == 0) {
            break;
        }
        ui8* limit = low + EarlyRefillSymbols * iterations;
        do {
            for (int index = 0; index < EarlyRefillSymbols - 1; ++index) {
                low[index] = DecodeHuffmanFast(entries, &bits0);
                low[segment + index] = DecodeHuffmanFast(entries, &bits1);
                high[index] = DecodeHuffmanFast(entries, &bits2);
                high[segment + index] = DecodeHuffmanFast(entries, &bits3);
            }
            low[EarlyRefillSymbols - 1] = DecodeHuffmanAndRefill(entries, &pointer0, &bits0);
            low[segment + EarlyRefillSymbols - 1] = DecodeHuffmanAndRefill(entries, &pointer1, &bits1);
            high[EarlyRefillSymbols - 1] = DecodeHuffmanAndRefill(entries, &pointer2, &bits2);
            high[segment + EarlyRefillSymbols - 1] = DecodeHuffmanAndRefill(entries, &pointer3, &bits3);
            low += EarlyRefillSymbols;
            high += EarlyRefillSymbols;
        } while (low < limit);
        RefillHuffman(&pointer0, &bits0);
        RefillHuffman(&pointer1, &bits1);
        RefillHuffman(&pointer2, &bits2);
        RefillHuffman(&pointer3, &bits3);
    }
    stream[0].Pointer = pointer0;
    stream[1].Pointer = pointer1;
    stream[2].Pointer = pointer2;
    stream[3].Pointer = pointer3;
    stream[0].Bits = bits0;
    stream[1].Bits = bits1;
    stream[2].Bits = bits2;
    stream[3].Bits = bits3;
    if (TryFinishShortTails(entries, stream, {low, low + segment, high, high + segment}, outputEnds)) {
        return;
    }
    DecodeHuffmanStream(entries, &stream[0], low, outputEnds[0]);
    DecodeHuffmanStream(entries, &stream[1], low + segment, outputEnds[1]);
    DecodeHuffmanStream(entries, &stream[2], high, outputEnds[2]);
    DecodeHuffmanStream(entries, &stream[3], high + segment, outputEnds[3]);
}

struct THuffmanJumpTable
{
    std::array<const ui8*, 4> Starts{};
    std::array<size_t, 4> Sizes{};
    size_t Segment = 0;
};

const char* ParseHuffmanJumpTable(const ui8* data, size_t size, size_t regeneratedSize, THuffmanJumpTable* jumpTable)
{
    if (size < 10) {
        return "Huffman streams are truncated";
    }
    auto& sizes = jumpTable->Sizes;
    sizes = {Load16(data), Load16(data + 2), Load16(data + 4), 0};
    size_t total = size - 6;
    if (sizes[0] + sizes[1] + sizes[2] > total) {
        return "Huffman jump table is malformed";
    }
    sizes[3] = total - sizes[0] - sizes[1] - sizes[2];
    jumpTable->Segment = (regeneratedSize + 3) / 4;
    const ui8* stream = data + 6;
    for (int index = 0; index < 4; ++index) {
        if (sizes[index] == 0 || stream[sizes[index] - 1] == 0) {
            return "Huffman stream has no end mark";
        }
        jumpTable->Starts[index] = stream;
        stream += sizes[index];
    }
    return nullptr;
}

struct TFourHuffmanStreams
{
    const ui16* Entries = nullptr;
    std::array<THuffmanStream, 4> Streams;
    ui8* Output = nullptr;
    size_t Segment = 0;
    size_t RegeneratedSize = 0;
    size_t Stride = 0;
    std::array<ui8*, 4> OutputEnds{};
};

bool PrepareFourHuffmanStreams(const THuffmanTable& table, const ui8* data, size_t size, ui8* output, size_t regeneratedSize, const ui8* inputBase, TFourHuffmanStreams* prepared)
{
    THuffmanJumpTable jumpTable;
    if (ParseHuffmanJumpTable(data, size, regeneratedSize, &jumpTable)) {
        return false;
    }
    for (int index = 0; index < 4; ++index) {
        if (jumpTable.Sizes[index] < 8) {
            return false;
        }
        prepared->Streams[index].Init(jumpTable.Starts[index], jumpTable.Sizes[index], inputBase);
    }
    prepared->Entries = table.Entries.data();
    prepared->Output = output;
    prepared->Segment = jumpTable.Segment;
    prepared->RegeneratedSize = regeneratedSize;
    return true;
}

void SetHuffmanStride(TFourHuffmanStreams* streams, size_t stride)
{
    streams->Stride = stride;
    for (int index = 0; index < 4; ++index) {
        size_t length = index < 3 ? streams->Segment : streams->RegeneratedSize - 3 * streams->Segment;
        streams->OutputEnds[index] = streams->Output + index * stride + length;
    }
}

void CompactHuffmanSegments(const TFourHuffmanStreams& streams)
{
    if (streams.Stride == streams.Segment) {
        return;
    }
    for (int index = 1; index < 4; ++index) {
        size_t length = index < 3 ? streams.Segment : streams.RegeneratedSize - 3 * streams.Segment;
        std::memmove(streams.Output + index * streams.Segment, streams.Output + index * streams.Stride, length);
    }
}

ssize_t DecodeEightHuffmanStreams(TFourHuffmanStreams* first, TFourHuffmanStreams* second)
{
    TEightHuffmanStreamsState state{
        .FirstEntries = first->Entries,
        .SecondEntries = second->Entries,
        .Stride = first->Stride,
    };
    std::array<const ui8*, 8> floors;
    std::array<ui8*, 8> outputs;
    for (int index = 0; index < 4; ++index) {
        state.Pointers[index] = first->Streams[index].Pointer;
        state.Pointers[index + 4] = second->Streams[index].Pointer;
        floors[index] = first->Streams[index].Floor;
        floors[index + 4] = second->Streams[index].Floor;
        state.Bits[index] = first->Streams[index].Bits;
        state.Bits[index + 4] = second->Streams[index].Bits;
        outputs[index] = first->Output + index * first->Stride;
        outputs[index + 4] = second->Output + index * second->Stride;
    }
    std::array<ui8*, 8> ends;
    for (int index = 0; index < 4; ++index) {
        ends[index] = first->OutputEnds[index];
        ends[index + 4] = second->OutputEnds[index];
    }
    YT_VERIFY(second->Output == first->Output + LiteralBufferDistance);
    ssize_t done = 0;
    for (;;) {
        size_t iterations = std::numeric_limits<size_t>::max();
        for (int index = 0; index < 8; ++index) {
            iterations = std::min<size_t>(iterations, static_cast<size_t>(state.Pointers[index] - floors[index]) / 7);
            iterations = std::min<size_t>(iterations, static_cast<size_t>(ends[index] - (outputs[index] + done)) / 5);
        }
        if (iterations == 0) {
            break;
        }
        state.Low = first->Output + done;
        state.Limit = state.Low + 5 * iterations;
        FastZstdDecodeEightHuffmanStreams(&state);
        ssize_t decoded = state.Low - first->Output - done;
        for (auto* output : outputs) {
            NSan::Unpoison(output + done, decoded);
        }
        done += decoded;
    }
    for (int index = 0; index < 4; ++index) {
        first->Streams[index].Pointer = state.Pointers[index];
        second->Streams[index].Pointer = state.Pointers[index + 4];
        first->Streams[index].Bits = state.Bits[index];
        second->Streams[index].Bits = state.Bits[index + 4];
    }
    return done;
}

FAST_ZSTD_TARGET void DecodeHuffmanLiteralPair(TFourHuffmanStreams* first, TFourHuffmanStreams* second)
{
    size_t stride = std::max(first->Segment, second->Segment);
    SetHuffmanStride(first, stride);
    SetHuffmanStride(second, stride);
    ssize_t done = DecodeEightHuffmanStreams(first, second);
    DecodeFourHuffmanStreams(first->Entries, &first->Streams, first->Output + done, stride, first->OutputEnds);
    DecodeFourHuffmanStreams(second->Entries, &second->Streams, second->Output + done, stride, second->OutputEnds);
    CompactHuffmanSegments(*first);
    CompactHuffmanSegments(*second);
}

FAST_ZSTD_TARGET void DecodeHuffmanLiterals(const THuffmanTable& table, const ui8* data, size_t size, bool fourStreams, ui8* output, size_t regeneratedSize, const ui8* inputBase)
{
    const ui16* entries = table.Entries.data();
    if (!fourStreams) {
        if (size == 0 || data[size - 1] == 0) {
            ThrowFailureException("Huffman stream has no end mark");
        }
        if (size >= 8) {
            THuffmanStream stream;
            stream.Init(data, size, inputBase);
            DecodeHuffmanStream(entries, &stream, output, output + regeneratedSize);
        } else {
            FinishHuffmanStream(entries, data, size, TReverseBitReader::FromStream(data, size).GetBitsLeft(), output, output + regeneratedSize);
        }
        return;
    }
    THuffmanJumpTable jumpTable;
    if (const char* error = ParseHuffmanJumpTable(data, size, regeneratedSize, &jumpTable)) {
        ThrowFailureException(error);
    }
    const auto& starts = jumpTable.Starts;
    const auto& sizes = jumpTable.Sizes;
    size_t segment = jumpTable.Segment;
    std::array<ui8*, 4> outputs;
    std::array<ui8*, 4> outputEnds;
    bool allFast = true;
    for (int index = 0; index < 4; ++index) {
        outputs[index] = output + index * segment;
        outputEnds[index] = index < 3 ? outputs[index] + segment : output + regeneratedSize;
        allFast &= sizes[index] >= 8;
    }
    std::array<THuffmanStream, 4> streams;
    for (int index = 0; index < 4; ++index) {
        if (allFast) {
            streams[index].Init(starts[index], sizes[index], inputBase);
        } else if (sizes[index] >= 8) {
            streams[index].Init(starts[index], sizes[index], inputBase);
            DecodeHuffmanStream(entries, &streams[index], outputs[index], outputEnds[index]);
        } else {
            FinishHuffmanStream(entries, starts[index], sizes[index], TReverseBitReader::FromStream(starts[index], sizes[index]).GetBitsLeft(), outputs[index], outputEnds[index]);
        }
    }
    if (!allFast) {
        return;
    }
    DecodeFourHuffmanStreams(entries, &streams, output, segment, outputEnds);
}

int ChooseSlot(int busy, int* next)
{
    int slot = *next;
    if (slot == busy) {
        slot = (slot + 1) % HuffmanSlotCount;
    }
    *next = (slot + 1) % HuffmanSlotCount;
    return slot;
}

} // namespace

////////////////////////////////////////////////////////////////////////////////

TLiteralsDecoder::TLiteralsDecoder()
{
#if defined(_asan_enabled_)
    ASAN_POISON_MEMORY_REGION(LiteralStorage_.data() + MaxBlockSize + LiteralPadding, LiteralBufferDistance - MaxBlockSize - LiteralPadding);
#endif
}

TLiteralsDecoder::~TLiteralsDecoder()
{
#if defined(_asan_enabled_)
    ASAN_UNPOISON_MEMORY_REGION(LiteralStorage_.data() + MaxBlockSize + LiteralPadding, LiteralBufferDistance - MaxBlockSize - LiteralPadding);
#endif
}

char* TLiteralsDecoder::GetLiteralBuffer(int index)
{
    return LiteralStorage_.data() + index * LiteralBufferDistance;
}

void TLiteralsDecoder::Reset()
{
    CurrentHuffman_ = -1;
}

size_t TLiteralsDecoder::Parse(const char* input, size_t size, const char* inputEnd, TLiteralSection* section)
{
    const auto* data = reinterpret_cast<const ui8*>(input);
    if (size < 1) {
        ThrowFailureException("literals section is truncated");
    }
    size_t prefetchSize = std::min<size_t>(2 * size, inputEnd - input);
    for (size_t offset = 64; offset < prefetchSize; offset += 64) {
        __builtin_prefetch(data + offset);
    }
    ui8 first = data[0];
    auto type = static_cast<ELiteralsType>(first & 3);
    int format = (first >> 2) & 3;
    section->LiteralType = type;
    if (type == ELiteralsType::Raw || type == ELiteralsType::Rle) {
        size_t headerSize;
        size_t regeneratedSize;
        if (format == 0 || format == 2) {
            headerSize = 1;
            regeneratedSize = first >> 3;
        } else if (format == 1) {
            if (size < 2) {
                ThrowFailureException("literals section is truncated");
            }
            headerSize = 2;
            regeneratedSize = (first >> 4) + (data[1] << 4);
        } else {
            if (size < 3) {
                ThrowFailureException("literals section is truncated");
            }
            headerSize = 3;
            regeneratedSize = (first >> 4) + (data[1] << 4) + (data[2] << 12);
        }
        if (regeneratedSize > MaxBlockSize) {
            ThrowFailureException("literals are too large");
        }
        section->LiteralSize = regeneratedSize;
        section->LiteralData = data + headerSize;
        size_t dataSize = type == ELiteralsType::Raw ? regeneratedSize : 1;
        if (headerSize + dataSize > size) {
            ThrowFailureException("literals section is truncated");
        }
        return headerSize + dataSize;
    }
    size_t headerSize;
    size_t regeneratedSize;
    size_t compressedSize;
    if (format <= 1) {
        if (size < 3) {
            ThrowFailureException("literals section is truncated");
        }
        headerSize = 3;
        ui32 combined = Load24(data);
        regeneratedSize = (combined >> 4) & 0x3FF;
        compressedSize = (combined >> 14) & 0x3FF;
    } else if (format == 2) {
        if (size < 4) {
            ThrowFailureException("literals section is truncated");
        }
        headerSize = 4;
        ui32 combined = Load32(data);
        regeneratedSize = (combined >> 4) & 0x3FFF;
        compressedSize = combined >> 18;
    } else {
        if (size < 5) {
            ThrowFailureException("literals section is truncated");
        }
        headerSize = 5;
        ui64 combined = Load32(data) | (static_cast<ui64>(data[4]) << 32);
        regeneratedSize = (combined >> 4) & 0x3FFFF;
        compressedSize = (combined >> 22) & 0x3FFFF;
    }
    if (regeneratedSize > MaxBlockSize) {
        ThrowFailureException("literals are too large");
    }
    section->LiteralSize = regeneratedSize;
    if (headerSize + compressedSize > size) {
        ThrowFailureException("literals section is truncated");
    }
    const ui8* streams = data + headerSize;
    size_t streamsSize = compressedSize;
    if (type == ELiteralsType::Compressed) {
        size_t treeSize = GetHuffmanTreeSize(streams, streamsSize);
        int slot = ChooseSlot(CurrentHuffman_, &NextHuffmanSlot_);
        ReadHuffmanTree(streams, treeSize, reinterpret_cast<const ui8*>(inputEnd), &HuffmanSlots_[slot]);
        CurrentHuffman_ = slot;
        streams += treeSize;
        streamsSize -= treeSize;
    } else if (CurrentHuffman_ < 0) {
        ThrowFailureException("treeless literals without a previous Huffman table");
    }
    section->Huffman = &HuffmanSlots_[CurrentHuffman_];
    section->LiteralData = streams;
    section->LiteralDataSize = streamsSize;
    section->FourStreams = format != 0;
    if (section->FourStreams && regeneratedSize < 6) {
        ThrowFailureException("too few literals for four Huffman streams");
    }
    return headerSize + compressedSize;
}

TStringBuf TLiteralsDecoder::Decode(const TLiteralSection& section, int bufferIndex, const char* inputBase, const char* inputEnd)
{
    char* buffer = GetLiteralBuffer(bufferIndex);
    const auto* literalData = reinterpret_cast<const char*>(section.LiteralData);
    switch (section.LiteralType) {
        case ELiteralsType::Raw:
            if (static_cast<size_t>(inputEnd - literalData) >= section.LiteralSize + InPlaceLiteralPadding) {
                return TStringBuf(literalData, section.LiteralSize);
            }
            std::memcpy(buffer, literalData, section.LiteralSize);
            return TStringBuf(buffer, section.LiteralSize);
        case ELiteralsType::Rle:
            std::memset(buffer, section.LiteralData[0], section.LiteralSize);
            return TStringBuf(buffer, section.LiteralSize);
        case ELiteralsType::Compressed:
        case ELiteralsType::Treeless:
            DecodeHuffmanLiterals(
                *section.Huffman,
                section.LiteralData,
                section.LiteralDataSize,
                section.FourStreams,
                reinterpret_cast<ui8*>(buffer),
                section.LiteralSize,
                reinterpret_cast<const ui8*>(inputBase));
            return TStringBuf(buffer, section.LiteralSize);
    }
    YT_ABORT();
}

bool TLiteralsDecoder::DecodePair(const TLiteralSection& first, const TLiteralSection& second, const char* inputBase, TStringBuf* firstLiterals, TStringBuf* secondLiterals)
{
    if (first.LiteralType < ELiteralsType::Compressed || second.LiteralType < ELiteralsType::Compressed || !first.FourStreams || !second.FourStreams) {
        return false;
    }
    TFourHuffmanStreams firstStreams;
    TFourHuffmanStreams secondStreams;
    auto* firstOutput = reinterpret_cast<ui8*>(GetLiteralBuffer(0));
    auto* secondOutput = reinterpret_cast<ui8*>(GetLiteralBuffer(1));
    const auto* base = reinterpret_cast<const ui8*>(inputBase);
    if (!PrepareFourHuffmanStreams(*first.Huffman, first.LiteralData, first.LiteralDataSize, firstOutput, first.LiteralSize, base, &firstStreams) ||
        !PrepareFourHuffmanStreams(*second.Huffman, second.LiteralData, second.LiteralDataSize, secondOutput, second.LiteralSize, base, &secondStreams))
    {
        return false;
    }
    DecodeHuffmanLiteralPair(&firstStreams, &secondStreams);
    *firstLiterals = TStringBuf(GetLiteralBuffer(0), first.LiteralSize);
    *secondLiterals = TStringBuf(GetLiteralBuffer(1), second.LiteralSize);
    return true;
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFastZstd::NDetail

#endif
