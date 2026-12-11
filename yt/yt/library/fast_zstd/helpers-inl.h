#ifndef HELPERS_INL_H_
#error "Direct inclusion of this file is not allowed, include helpers.h"
// For the sake of sane code completion.
#include "helpers.h"
#endif

#include <util/system/byteorder.h>
#include <util/system/compiler.h>
#include <util/system/unaligned_mem.h>

namespace NYT::NFastZstd::NDetail {

////////////////////////////////////////////////////////////////////////////////

Y_FORCE_INLINE ui64 Load64(const ui8* data)
{
    return LittleToHost(ReadUnaligned<ui64>(data));
}

Y_FORCE_INLINE ui32 Load32(const ui8* data)
{
    return LittleToHost(ReadUnaligned<ui32>(data));
}

Y_FORCE_INLINE ui32 Load16(const ui8* data)
{
    return LittleToHost(ReadUnaligned<ui16>(data));
}

Y_FORCE_INLINE ui32 Load24(const ui8* data)
{
    return Load16(data) | (static_cast<ui32>(data[2]) << 16);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFastZstd::NDetail
