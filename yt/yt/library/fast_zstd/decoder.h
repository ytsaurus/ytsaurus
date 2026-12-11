#pragma once

#include "public.h"

#include <library/cpp/yt/memory/ref.h>

#include <memory>
#include <optional>
#include <stdexcept>

namespace NYT::NFastZstd {

////////////////////////////////////////////////////////////////////////////////

//! Thrown for unsupported input.
class TFastZstdUnsupported
    : public std::runtime_error
{
public:
    using std::runtime_error::runtime_error;
};

////////////////////////////////////////////////////////////////////////////////

//! Stateful, single-threaded.
//! Reusable across sequential calls.
struct IFastZstdDecoder
{
    virtual ~IFastZstdDecoder() = default;

    //! Decodes complete frames with declared sizes and no dictionary.
    //! |output| must include #OutputPadding writable bytes beyond the decoded size.
    //! Skips checksum validation. Returns the decoded byte count or throws on failure.
    virtual i64 Decode(TRef input, TMutableRef output) = 0;
};

////////////////////////////////////////////////////////////////////////////////

//! Whether this build and CPU support the fast decoder.
bool IsSupported();

//! Returns the expected decoded byte count, or null if unknown.
//! Add #OutputPadding when allocating the output buffer.
std::optional<i64> TryGetContentSize(TRef input);

//! Requires #IsSupported to return true.
std::unique_ptr<IFastZstdDecoder> CreateFastZstdDecoder();

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFastZstd
