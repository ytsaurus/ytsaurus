#pragma once

#include <library/cpp/containers/stack_vector/stack_vec.h>

#include <util/system/byteorder.h>
#include <util/system/compiler.h>

#include <bit>
#include <cstring>
#include <string>
#include <string_view>

namespace NYT::NFleaDelta::NDetail {

////////////////////////////////////////////////////////////////////////////////

inline constexpr ui32 QuickEditBudget = 512;
inline constexpr ui32 MinDenseCopy = 4;
inline constexpr ui32 MaxEdits = 1u << 16;

enum class EMatchMode
{
    Compact,
    Quick,
    BoundedQuick,
};

struct TEdit
{
    ui32 Keep;
    int Drop;
    ui32 Add;
};

using TEdits = TSmallVec<TEdit>;

// Copy Keep bytes, move the base cursor by Drop, insert Add bytes. Copy the final suffix implicitly.
TEdits FindEdits(std::string_view base, std::string_view value, ui32 stride, EMatchMode mode, ui32 maxProbes);

std::string TryEncodeWord(std::string_view base, std::string_view value, const TEdits& edits);

Y_FORCE_INLINE ui32 LoadSmallWord(const char* data, ui32 length)
{
    Y_ASSERT(length <= 4);
    ui32 value = 0;
    std::memcpy(&value, data, length);
    return LittleToHost(value);
}

inline ui32 ByteDelta(char value, char base)
{
    const auto diff = static_cast<i8>(static_cast<ui8>(value) - static_cast<ui8>(base));
    return diff < 0 ? -2 * diff - 1 : 2 * diff;
}

ui32 CommonPrefix(std::string_view base, std::string_view value);
ui32 DeltaCost(std::string_view base, std::string_view value);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFleaDelta::NDetail
