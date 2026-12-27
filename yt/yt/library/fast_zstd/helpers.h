#pragma once

#include <util/generic/strbuf.h>

#include <util/system/types.h>

namespace NYT::NFastZstd::NDetail {

////////////////////////////////////////////////////////////////////////////////

[[noreturn]] void ThrowFailureException(TStringBuf message);
[[noreturn]] void ThrowUnsupportedException(TStringBuf message);

ui64 Load64(const ui8* data);
ui32 Load32(const ui8* data);
ui32 Load16(const ui8* data);
ui32 Load24(const ui8* data);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFastZstd::NDetail

#define HELPERS_INL_H_
#include "helpers-inl.h"
#undef HELPERS_INL_H_
