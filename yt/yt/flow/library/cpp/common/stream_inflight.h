#pragma once

#include "public.h"

namespace NYT::NFlow {

////////////////////////////////////////////////////////////////////////////////

struct TStreamInflightBounds
{
    bool Suspended{};
    bool Empty{};
    std::optional<TSystemTimestamp> MinSystemTimestamp;
    std::optional<TSystemTimestamp> MinEventTimestamp;
};

struct TFutureStreamInflight
{
    TStreamInflightBounds Bounds;
    //! Sources may omit metrics when they report only bounds.
    TInflightMetricsPtr Metrics;
};

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow
