#pragma once

#include "public.h"

#include "controller_base.h"

namespace NYT::NFlow {

////////////////////////////////////////////////////////////////////////////////

class TUniversalComputationController
    : public TComputationControllerBase
{
public:
    TUniversalComputationController(
        TComputationControllerContextPtr context,
        TDynamicComputationControllerContextPtr dynamicContext);
};

DEFINE_REFCOUNTED_TYPE(TUniversalComputationController);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow
