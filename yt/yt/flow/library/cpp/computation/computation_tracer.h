#pragma once

#include "public.h"

#include <yt/yt/flow/library/cpp/common/computation_tracer.h>

namespace NYT::NFlow {

////////////////////////////////////////////////////////////////////////////////

IComputationTracerPtr CreateComputationTracer(
    TComputationContextPtr context,
    TComputationSpecPtr spec,
    TDynamicPartitionTracerSpecPtr dynamicSpec);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow
