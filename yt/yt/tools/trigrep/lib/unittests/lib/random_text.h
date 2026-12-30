#pragma once

#include <library/cpp/yt/memory/non_null_ptr.h>

#include <random>
#include <string>
#include <string_view>
#include <vector>

namespace NYT::NTrigrep::NTesting {

////////////////////////////////////////////////////////////////////////////////

std::string PickPiece(const std::vector<std::string>& pieces, TNonNullPtr<std::mt19937> random);
std::string MakeRandomRegex(int depth, TNonNullPtr<std::mt19937> random);
std::string MakeRandomText(int size, TNonNullPtr<std::mt19937> random);
std::string Repeat(std::string_view piece, int count);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NTrigrep::NTesting
