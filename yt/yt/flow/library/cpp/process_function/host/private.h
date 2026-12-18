#pragma once

#include <yt/yt/core/tracing/trace_context.h>

namespace NYT::NFlow::NDetail {

////////////////////////////////////////////////////////////////////////////////

//! Disable user-code tracing without detaching its CPU accounting from the epoch.
NTracing::TTraceContextGuard CreateUserCodeTraceContextGuard();

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow::NDetail
