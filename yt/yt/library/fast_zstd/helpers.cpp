#include "helpers.h"

#include "decoder.h"

#include <stdexcept>
#include <string>

namespace NYT::NFastZstd::NDetail {

////////////////////////////////////////////////////////////////////////////////

[[noreturn]] void ThrowFailureException(TStringBuf message)
{
    throw std::runtime_error(std::string("zstd: ").append(message));
}

[[noreturn]] void ThrowUnsupportedException(TStringBuf message)
{
    throw TFastZstdUnsupported(std::string("zstd: ").append(message));
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFastZstd::NDetail
