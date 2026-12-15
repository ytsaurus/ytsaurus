#pragma once

#include "frame_writer.h"

#include <yt/yt/core/actions/public.h>

#include <functional>
#include <optional>

namespace NYT::NTrigrep::NSearch {

////////////////////////////////////////////////////////////////////////////////

struct TZstdSearchOptions
{
    NIO::TFrameDecodeContext DecodeContext;
    IInvokerPtr DecodeInvoker;
    TStopChecker StopChecker;
};

// Returns the offset for tail decoding, if needed.
std::optional<i64> SearchZstdRange(
    i64 start,
    i64 end,
    TNonNullPtr<NMatcher::TMatchWriter> writer,
    const TZstdSearchOptions& options,
    TNonNullPtr<TError> firstFallbackError);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NTrigrep::NSearch
