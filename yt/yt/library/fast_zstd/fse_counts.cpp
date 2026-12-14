#include "fse_counts.h"

#include "helpers.h"

#include <array>
#include <bit>
#include <cstring>

#if FAST_ZSTD_ENABLED

#include <immintrin.h>

namespace NYT::NFastZstd::NDetail {

////////////////////////////////////////////////////////////////////////////////

namespace {

Y_FORCE_INLINE ui64 LoadBitsAt(const ui8* data, ui64 position)
{
    return Load64(data + (position >> 3)) >> (position & 7);
}

constexpr int CountsPerWindow = 5;

static_assert(CountsPerWindow * (MaxFseTableLog + 1) <= 64 - 7);

FAST_ZSTD_TARGET size_t ReadCountsFromPadded(const ui8* data, size_t size, int maxLog, int maxSymbols, TNormalizedCounts* counts, int* symbolCount, int* tableLog)
{
    if (maxLog > MaxFseTableLog || maxSymbols > MaxFseTableSymbols) {
        ThrowFailureException("FSE table limits are out of range");
    }
    int log = (data[0] & 15) + 5;
    if (log > maxLog) {
        ThrowFailureException("FSE table log is too large");
    }
    auto* output = counts->data();
    counts->fill(0);
    int remaining = (1 << log) + 1;
    int symbol = 0;
    ui64 position = 4;
    auto finish = [&] {
        size_t bytes = (position + 7) / 8;
        if (bytes > size) {
            ThrowFailureException("FSE table description is truncated");
        }
        *symbolCount = symbol;
        *tableLog = log;
        return bytes;
    };
    for (;;) {
        ui64 window = LoadBitsAt(data, position);
        for (int index = 0; index < CountsPerWindow; ++index) {
            int highBit = std::bit_width(static_cast<ui32>(remaining)) - 1;
            int threshold = 1 << highBit;
            int low = _bzhi_u32(window, highBit);
            int full = _bzhi_u32(window, highBit + 1);
            int narrowRemaining = low == 0 ? remaining - 1 : remaining + 1 - low;
            int highRemaining = full >= threshold ? 2 * threshold - full : narrowRemaining;
            bool isHigh = low + remaining + 1 >= 2 * threshold;
            int count = (isHigh & (full >= threshold)) ? full + remaining - 2 * threshold : low - 1;
            int bits = highBit + isHigh;
            window >>= bits;
            position += bits;
            remaining = isHigh ? highRemaining : narrowRemaining;
            output[symbol++] = count;
            if (remaining <= 1) {
                if (remaining < 1) {
                    ThrowFailureException("FSE table probabilities overflow");
                }
                return finish();
            }
            if (symbol >= maxSymbols) {
                ThrowFailureException("FSE table has too many symbols");
            }
            if (count == 0) {
                ui64 repeats = LoadBitsAt(data, position);
                int pairs = __builtin_ctzll(~repeats | (1ull << 63)) >> 1;
                symbol += 3 * pairs + static_cast<int>((repeats >> (2 * pairs)) & 3);
                if (symbol >= maxSymbols) {
                    ThrowFailureException("FSE table has too many symbols");
                }
                position += 2 * pairs + 2;
                break;
            }
        }
    }
}

} // namespace

////////////////////////////////////////////////////////////////////////////////

size_t ReadNormalizedCounts(const ui8* data, size_t size, int maxLog, int maxSymbols, TNormalizedCounts* counts, int* symbolCount, int* tableLog)
{
    if (size >= NormalizedCountsReach) {
        return ReadCountsFromPadded(data, size, maxLog, maxSymbols, counts, symbolCount, tableLog);
    }
    if (size == 0) {
        ThrowFailureException("FSE table description is truncated");
    }
    std::array<ui8, NormalizedCountsReach> padded{};
    std::memcpy(padded.data(), data, size);
    return ReadCountsFromPadded(padded.data(), size, maxLog, maxSymbols, counts, symbolCount, tableLog);
}

size_t ReadPaddedNormalizedCounts(const ui8* data, size_t size, int maxLog, int maxSymbols, TNormalizedCounts* counts, int* symbolCount, int* tableLog)
{
    if (size == 0) {
        ThrowFailureException("FSE table description is truncated");
    }
    return ReadCountsFromPadded(data, size, maxLog, maxSymbols, counts, symbolCount, tableLog);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFastZstd::NDetail

#endif
