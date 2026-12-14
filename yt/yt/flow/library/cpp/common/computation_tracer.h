#pragma once

#include "public.h"

#include <yt/yt/flow/library/cpp/misc/reconfigurable.h>

#include <yt/yt/library/profiling/sensor.h>

#include <yt/yt/core/tracing/public.h>

namespace NYT::NFlow {

////////////////////////////////////////////////////////////////////////////////

//! The host owns the tracer lifecycle and reconfiguration. Reconfiguration and metrics reads are thread-safe.
class IComputationTracer
    : public TRefCounted
    , public virtual TReconfigurable<TDynamicPartitionTracerSpec>
{
public:
    struct TPartState
    {
        TDuration TotalDuration = TDuration::Zero();
        TDuration MaxDuration = TDuration::Zero();
        TDuration WallTimeEma = TDuration::Zero();
        TInstant WallTimeUpdateTime = TInstant::Zero();

        NProfiling::TEventTimer Timer = {};
    };

public:
    //! The host creates init and epoch contexts on the computation's serialized invoker.
    virtual NTracing::TTraceContextPtr CreateInitTraceContext() = 0;
    virtual NTracing::TTraceContextPtr StartEpochTraceContext(i64 epochId) = 0;

    //! Creates a part of the active epoch on the computation's serialized invoker.
    //! An unspecified kind inherits from the parent part, or defaults to Processing.
    virtual NTracing::TTraceContextPtr CreateEpochPartTraceContext(
        TStringBuf partName,
        std::optional<EEpochPartKind> kind = std::nullopt) = 0;

    //! Thread-safe.
    virtual THashMap<EEpochPartKind, TPartState> GetPartStatesByKind() = 0;

    //! Thread-safe.
    virtual THashMap<std::string, TPartState> GetPartStates() = 0;
};

DEFINE_REFCOUNTED_TYPE(IComputationTracer);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow
