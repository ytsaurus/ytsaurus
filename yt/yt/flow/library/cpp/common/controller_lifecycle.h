#pragma once

#include "public.h"

#include <yt/yt/core/actions/cancelable_context.h>

namespace NYT::NFlow {

////////////////////////////////////////////////////////////////////////////////

struct IControllerLifecycle
    : public TRefCounted
{
    virtual const TCancelableContextPtr& GetCancelableContext() const = 0;

    void Stop(const TError& error = TError(NYT::EErrorCode::Canceled, "Controller stopped"));
    std::optional<TError> GetStatus() const;
};

DEFINE_REFCOUNTED_TYPE(IControllerLifecycle);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow
