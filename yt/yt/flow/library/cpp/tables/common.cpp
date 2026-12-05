#include "common.h"

#include <yt/yt/flow/library/cpp/common/spec.h>

namespace NYT::NFlow::NTables {

////////////////////////////////////////////////////////////////////////////////

TSelectLimiter::TSelectLimiter(TDynamicTableRequestSpecPtr spec)
    : Spec_(spec)
    , Current_(std::min<i64>(Spec_->SelectMinLimit, Spec_->SelectMaxLimit))
{ }

i64 TSelectLimiter::Get()
{
    auto value = Current_;
    const i64 maxLimit = Spec_->SelectMaxLimit;
    // Compare before multiplying: a large multiplier would overflow i64.
    Current_ = Current_ > maxLimit / Spec_->SelectLimitMultiplier
        ? maxLimit
        : std::min(Current_ * Spec_->SelectLimitMultiplier, maxLimit);
    return value;
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow::NTables
