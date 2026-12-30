#ifndef FAIR_SHARE_UPDATE_TEST_INL_H_
#error "Direct inclusion of this file is not allowed, include fair_share_update_test.h"
// For the sake of sane code completion.
#include "fair_share_update_test.h"
#endif

namespace NYT::NVectorHdrf {

////////////////////////////////////////////////////////////////////////////////

MATCHER_P2(ResourceVectorNear, vec, absError, "") {
    return TResourceVector::Near(arg, vec, absError);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NVectorHdrf
