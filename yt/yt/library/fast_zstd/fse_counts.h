#pragma once

#include "private.h"

#include <array>

namespace NYT::NFastZstd::NDetail {

////////////////////////////////////////////////////////////////////////////////

constexpr int MaxFseTableLog = 9;
constexpr int MaxFseTableSymbols = 64;
constexpr size_t NormalizedCountsReach = 128;

using TNormalizedCounts = std::array<short, MaxFseTableSymbols>;

size_t ReadNormalizedCounts(const ui8* data, size_t size, int maxLog, int maxSymbols, TNormalizedCounts* counts, int* symbolCount, int* tableLog);
size_t ReadPaddedNormalizedCounts(const ui8* data, size_t size, int maxLog, int maxSymbols, TNormalizedCounts* counts, int* symbolCount, int* tableLog);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFastZstd::NDetail
