#include "universal_controller.h"

namespace NYT::NFlow {

////////////////////////////////////////////////////////////////////////////////

TUniversalComputationController::TUniversalComputationController(
    TComputationControllerContextPtr context,
    TDynamicComputationControllerContextPtr dynamicContext)
    : TComputationControllerBase(std::move(context), std::move(dynamicContext))
{
    if (GetSpec()->InputStreamIds.size() > 0 && GetSpec()->SourceStreams.size() > 0) {
        THROW_ERROR_EXCEPTION("Computation with inputs and sources is not supported");
    }

    GetSpec()->ValidateRangePartitioning();
}

} // namespace NYT::NFlow
