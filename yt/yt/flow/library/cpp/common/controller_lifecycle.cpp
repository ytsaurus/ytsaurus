#include "controller_lifecycle.h"

#include <yt/yt/core/actions/future.h>

namespace NYT::NFlow {

////////////////////////////////////////////////////////////////////////////////

void IControllerLifecycle::Stop(const TError& error)
{
    GetCancelableContext()->Cancel(error);
}

std::optional<TError> IControllerLifecycle::GetStatus() const
{
    const auto& context = GetCancelableContext();
    if (context->IsCanceled()) {
        return context->GetCancelationError();
    }
    return std::nullopt;
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow
