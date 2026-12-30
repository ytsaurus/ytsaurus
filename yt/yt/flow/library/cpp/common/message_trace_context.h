#pragma once

#include "public.h"

#include <yt/yt/core/tracing/trace_context.h>

#include <optional>

namespace NYT::NFlow {

////////////////////////////////////////////////////////////////////////////////

//! Continues a sampled W3C parent, retaining the current context as a local CPU accounting parent.
//! Force also samples an unsampled parent or creates a root for an empty parent.
//! Returns null for a malformed parent or when sampling is inactive; does not install or finish the context.
[[nodiscard]] NTracing::TTraceContextPtr TryCreateMessageTraceContext(
    TStringBuf name,
    TStringBuf w3cTraceParent,
    EMessageTraceSampling sampling = EMessageTraceSampling::RespectParent);

//! Installs a message context until the returned guard is destroyed, then finishes it and restores the previous context.
//! Returns an empty optional when the context is inactive or malformed, leaving the current context unchanged.
[[nodiscard]] std::optional<NTracing::TTraceContextGuard> TryCreateMessageTraceContextGuard(
    TStringBuf name,
    TStringBuf w3cTraceParent,
    EMessageTraceSampling sampling = EMessageTraceSampling::RespectParent);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow
