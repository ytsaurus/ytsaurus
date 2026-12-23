#pragma once

#include <util/generic/size_literals.h>

#include <cstddef>
#include <optional>
#include <string>
#include <string_view>

namespace NYT::NFlea {

////////////////////////////////////////////////////////////////////////////////

struct TEncoderOptions
{
    // Maximum hash chain depth (1 to 256). The predicted position is checked separately.
    int MaxMatchProbes = 32;
};

constexpr size_t MaxValueSize = 64_MB;

//! Returns no patch if and only if |base| and |value| are equal.
std::optional<std::string> ComputePatch(
    std::string_view base,
    std::string_view value,
    const TEncoderOptions& options = {});

//! An absent patch returns the base.
//! Throws on an invalid frame, a checksum mismatch or an oversized result.
std::string ApplyPatch(
    std::string_view base,
    std::optional<std::string_view> patch,
    size_t maxDecodedSize);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlea
