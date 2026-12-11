#pragma once

#include "public.h"

#include <util/stream/input.h>

#include <util/system/types.h>

#include <memory>

namespace NYT::NTrigrep::NIO {

////////////////////////////////////////////////////////////////////////////////

struct ISequentialReader
{
    virtual ~ISequentialReader() = default;

    virtual i64 GetTotalInputSize() const = 0;
    virtual i64 GetCurrentFrameStartOffset() const = 0;
    virtual std::unique_ptr<IInputStream> TryBeginNextFrame() = 0;
};

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NTrigrep::NIO
