#pragma once

#include <util/datetime/base.h>

namespace NYT::NFlow {

////////////////////////////////////////////////////////////////////////////////

//! Returns the number of items due under a uniform schedule, rounded up.
//! All items are due once |period| elapses or if it is zero.
ui64 ComputePlannedCount(ui64 totalCount, TDuration elapsed, TDuration period);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow
