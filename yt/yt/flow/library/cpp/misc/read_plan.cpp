#include "read_plan.h"

#include <library/cpp/int128/int128.h>

namespace NYT::NFlow {

////////////////////////////////////////////////////////////////////////////////

ui64 ComputePlannedCount(ui64 totalCount, TDuration elapsed, TDuration period)
{
    if (elapsed >= period) {
        return totalCount;
    }

    auto periodUs = period.MicroSeconds();
    return static_cast<ui64>((ui128(totalCount) * elapsed.MicroSeconds() + periodUs - 1) / periodUs);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow
