#include "decoder_test_base.h"

#include <yt/yt/library/fast_zstd/fse_counts.h>

#include <library/cpp/yt/assert/assert.h>

extern "C" {
#include <contrib/libs/zstd/lib/common/fse.h>
}

#include <algorithm>
#include <array>
#include <optional>
#include <random>
#include <string>
#include <utility>
#include <vector>

namespace NYT::NFastZstd {

using namespace NDetail;

namespace {

////////////////////////////////////////////////////////////////////////////////

struct TCountsLimits
{
    int MaxLog = 0;
    int MaxSymbols = 0;
};

constexpr std::array<TCountsLimits, 4> CallerLimits = {{
    {.MaxLog = 6, .MaxSymbols = MaxFseTableSymbols},
    {.MaxLog = 9, .MaxSymbols = 36},
    {.MaxLog = 8, .MaxSymbols = 32},
    {.MaxLog = 9, .MaxSymbols = 53},
}};

struct TReadCounts
{
    size_t Size = 0;
    int TableLog = 0;
    std::vector<short> Counts;

    bool operator==(const TReadCounts& other) const = default;
};

std::string WriteCounts(const std::vector<short>& counts, int tableLog)
{
    std::string description(FSE_NCountWriteBound(counts.size() - 1, tableLog), '\0');
    auto size = FSE_writeNCount(description.data(), description.size(), counts.data(), counts.size() - 1, tableLog);
    YT_VERIFY(!FSE_isError(size));
    description.resize(size);
    return description;
}

std::optional<TReadCounts> ReadCountsWithLibzstd(TStringBuf input, TCountsLimits limits)
{
    std::vector<short> counts(limits.MaxSymbols);
    unsigned maxSymbol = limits.MaxSymbols - 1;
    unsigned tableLog = 0;
    auto size = FSE_readNCount(counts.data(), &maxSymbol, &tableLog, input.data(), input.size());
    if (FSE_isError(size) || static_cast<int>(tableLog) > limits.MaxLog) {
        return std::nullopt;
    }
    counts.resize(maxSymbol + 1);
    return TReadCounts{.Size = size, .TableLog = static_cast<int>(tableLog), .Counts = std::move(counts)};
}

std::vector<short> MakeRandomCounts(std::mt19937_64* random, int tableLog, int symbolCount, int zeroPercent)
{
    std::vector<short> counts(symbolCount);
    int remaining = 1 << tableLog;
    for (int symbol = 0; symbol + 1 < symbolCount && remaining > 1; ++symbol) {
        if (static_cast<int>((*random)() % 100) < zeroPercent) {
            continue;
        }
        if ((*random)() % 4 == 0) {
            counts[symbol] = -1;
            --remaining;
            continue;
        }
        int count = 1 + (*random)() % std::max(1, 2 * remaining / (symbolCount - symbol) - 1);
        counts[symbol] = std::min(count, remaining - 1);
        remaining -= counts[symbol];
    }
    counts.back() = remaining;
    return counts;
}

std::vector<short> MakeLongDescriptionCounts(std::mt19937_64* random, TCountsLimits limits)
{
    std::vector<short> counts(limits.MaxSymbols);
    int remaining = 1 << limits.MaxLog;
    for (int symbol = 0; symbol + 1 < limits.MaxSymbols; ++symbol) {
        counts[symbol] = (*random)() % 2 == 0 ? -1 : 1 + (*random)() % 3;
        remaining -= std::abs(counts[symbol]);
    }
    counts.back() = remaining;
    return counts;
}

std::vector<short> MakeAlternatingCounts(TCountsLimits limits)
{
    std::vector<short> counts(limits.MaxSymbols);
    int remaining = 1 << limits.MaxLog;
    for (int symbol = 0; symbol + 1 < limits.MaxSymbols; ++symbol) {
        counts[symbol] = symbol % 2 == 0 ? -1 : 0;
        remaining -= std::abs(counts[symbol]);
    }
    counts.back() = remaining;
    return counts;
}

std::string MakeSeparateZerosDescription(TCountsLimits limits)
{
    std::string description;
    ui64 pending = limits.MaxLog - 5;
    int pendingBits = 4;
    auto write = [&] (ui64 value, int bits) {
        pending |= value << pendingBits;
        pendingBits += bits;
        for (; pendingBits >= 8; pendingBits -= 8) {
            description.push_back(static_cast<char>(pending));
            pending >>= 8;
        }
    };
    for (int symbol = 0; symbol + 1 < limits.MaxSymbols; ++symbol) {
        write(1, limits.MaxLog);
        write(0, 2);
    }
    write((2u << limits.MaxLog) - 1, limits.MaxLog + 1);
    if (pendingBits > 0) {
        description.push_back(static_cast<char>(pending));
    }
    return description;
}

class TFseCountsTest
    : public ::testing::Test
{
protected:
    void SetUp() override
    {
        if (!IsSupported()) {
            GTEST_SKIP() << "CPU lacks the features of the fast decoder";
        }
    }

    std::optional<TReadCounts> ReadCountsBeforeGuardPage(TStringBuf input, TCountsLimits limits)
    {
        char* data = Guarded_.PlaceBeforeGuard(input.size());
        std::copy(input.begin(), input.end(), data);
        TNormalizedCounts counts;
        int symbolCount = 0;
        int tableLog = 0;
        try {
            auto size = ReadNormalizedCounts(reinterpret_cast<const ui8*>(data), input.size(), limits.MaxLog, limits.MaxSymbols, &counts, &symbolCount, &tableLog);
            EXPECT_TRUE(std::all_of(counts.begin() + symbolCount, counts.end(), [] (short count) { return count == 0; }));
            return TReadCounts{.Size = size, .TableLog = tableLog, .Counts = {counts.begin(), counts.begin() + symbolCount}};
        } catch (const std::runtime_error&) {
            return std::nullopt;
        }
    }

    void ExpectReadsLikeLibzstd(TStringBuf input, TCountsLimits limits)
    {
        auto expected = ReadCountsWithLibzstd(input, limits);
        auto actual = ReadCountsBeforeGuardPage(input, limits);
        ASSERT_TRUE(expected.has_value()) << "libzstd rejected an input of " << input.size() << " bytes";
        ASSERT_TRUE(actual.has_value()) << "an input of " << input.size() << " bytes was rejected";
        EXPECT_TRUE(*actual == *expected) << "input of " << input.size() << " bytes";
    }

    void ExpectRejects(TStringBuf input, TCountsLimits limits)
    {
        EXPECT_FALSE(ReadCountsBeforeGuardPage(input, limits).has_value()) << "an input of " << input.size() << " bytes was accepted";
    }

private:
    TGuardedBuffer Guarded_;
};

////////////////////////////////////////////////////////////////////////////////

TEST_F(TFseCountsTest, AgreesWithLibzstdOnRandomDescriptions)
{
    std::mt19937_64 random(51);
    for (int trial = 0; trial < 4000; ++trial) {
        auto limits = CallerLimits[trial % CallerLimits.size()];
        int tableLog = 5 + random() % (limits.MaxLog - 4);
        int symbolCount = 2 + random() % (limits.MaxSymbols - 1);
        auto counts = MakeRandomCounts(&random, tableLog, symbolCount, random() % 90);
        auto description = WriteCounts(counts, tableLog);
        ExpectReadsLikeLibzstd(description + MakeRandomBytes(random() % 140, /*seed*/ trial), limits);
        if (HasFailure()) {
            return;
        }
    }
}

TEST_F(TFseCountsTest, AgreesWithLibzstdOnZeroRunChains)
{
    for (auto limits : CallerLimits) {
        int tableLog = limits.MaxLog;
        for (int first = 0; first + 2 < limits.MaxSymbols; ++first) {
            for (int run = 1; first + run + 1 < limits.MaxSymbols; ++run) {
                std::vector<short> counts(first + run + 2);
                for (int symbol = 0; symbol < first; ++symbol) {
                    counts[symbol] = symbol % 3 == 0 ? -1 : 1;
                }
                int used = 0;
                for (short count : counts) {
                    used += std::abs(count);
                }
                counts[first] = 1;
                counts[first + run + 1] = (1 << tableLog) - used - 1;
                ASSERT_GT(counts[first + run + 1], 0);
                auto description = WriteCounts(counts, tableLog);
                ExpectReadsLikeLibzstd(description, limits);
                ExpectReadsLikeLibzstd(description + std::string(130, '\xA5'), limits);
            }
        }
    }
}

TEST_F(TFseCountsTest, RejectsTooManySymbolsReachedThroughZeroRuns)
{
    for (auto limits : CallerLimits) {
        int tableLog = limits.MaxLog;
        for (int first = 0; first < limits.MaxSymbols; ++first) {
            for (int last = std::max(first + 1, limits.MaxSymbols); last < limits.MaxSymbols + 8; ++last) {
                std::vector<short> counts(last + 1);
                counts[first] = 1;
                counts[last] = (1 << tableLog) - 1;
                auto description = WriteCounts(counts, tableLog);
                for (const auto& input : {description, description + std::string(130, '\0')}) {
                    EXPECT_FALSE(ReadCountsWithLibzstd(input, limits).has_value());
                    ExpectRejects(input, limits);
                }
            }
        }
    }
}

TEST_F(TFseCountsTest, RejectsLimitsBeyondTheCountTable)
{
    auto description = WriteCounts({1, 31}, /*tableLog*/ 5) + std::string(130, '\0');
    ExpectReadsLikeLibzstd(description, {.MaxLog = MaxFseTableLog, .MaxSymbols = MaxFseTableSymbols});
    ExpectRejects(description, {.MaxLog = MaxFseTableLog, .MaxSymbols = MaxFseTableSymbols + 1});
    ExpectRejects(description, {.MaxLog = MaxFseTableLog + 1, .MaxSymbols = 16});
}

TEST_F(TFseCountsTest, RejectsTruncatedDescriptions)
{
    std::mt19937_64 random(52);
    for (int trial = 0; trial < 400; ++trial) {
        auto limits = CallerLimits[trial % CallerLimits.size()];
        int tableLog = 5 + random() % (limits.MaxLog - 4);
        auto counts = MakeRandomCounts(&random, tableLog, 2 + random() % (limits.MaxSymbols - 1), random() % 60);
        auto description = WriteCounts(counts, tableLog);
        for (size_t size = 1; size < description.size(); ++size) {
            ExpectRejects(TStringBuf(description).substr(0, size), limits);
        }
        if (HasFailure()) {
            return;
        }
    }
}

TEST_F(TFseCountsTest, ReadsLongDescriptionsOnBothSidesOfThePaddedReach)
{
    std::mt19937_64 random(53);
    for (int trial = 0; trial < 43; ++trial) {
        auto limits = CallerLimits[1 + trial % 3];
        auto counts = trial < 3 ? MakeAlternatingCounts(limits) : MakeLongDescriptionCounts(&random, limits);
        auto description = WriteCounts(counts, limits.MaxLog);
        ASSERT_GE(description.size(), static_cast<size_t>(limits.MaxSymbols) * limits.MaxLog / 9);
        auto filler = MakeRandomBytes(NormalizedCountsReach + 16, /*seed*/ trial);
        for (size_t size = description.size(); size <= NormalizedCountsReach + 8; ++size) {
            ExpectReadsLikeLibzstd(description + filler.substr(0, size - description.size()), limits);
        }
    }
    for (auto limits : CallerLimits) {
        auto description = MakeSeparateZerosDescription(limits);
        for (size_t size = description.size(); size <= NormalizedCountsReach + 8; ++size) {
            ExpectReadsLikeLibzstd(description + std::string(size - description.size(), '\xFF'), limits);
        }
    }
}

////////////////////////////////////////////////////////////////////////////////

} // namespace
} // namespace NYT::NFastZstd
