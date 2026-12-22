#pragma once

#include "reader.h"

#include <util/generic/size_literals.h>

#include <string>

namespace NYT::NTrigrep::NIO {

////////////////////////////////////////////////////////////////////////////////

constexpr i64 DefaultUncompressedFrameSize = 1_MBs;

std::unique_ptr<ISequentialReader> CreateSequentialUncompressedReader(
    const std::string& path,
    i64 maxFrameSize);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NTrigrep::NIO
