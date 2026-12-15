#pragma once

#include <cstddef>

namespace NYT::NFastZstd {

////////////////////////////////////////////////////////////////////////////////

struct IFastZstdDecoder;
class TFastZstdUnsupported;

//! The decoder may overwrite up to this many bytes past the decoded data.
constexpr size_t OutputPadding = 192;

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFastZstd
