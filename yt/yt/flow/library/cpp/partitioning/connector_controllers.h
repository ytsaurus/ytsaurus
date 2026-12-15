#pragma once

#include "public.h"

#include <yt/yt/flow/library/cpp/common/sink_controller.h>
#include <yt/yt/flow/library/cpp/common/source_controller.h>
#include <yt/yt/flow/library/cpp/status_profiler/public.h>

namespace NYT::NFlow::NPartitioning {

////////////////////////////////////////////////////////////////////////////////

//! Diagnostics of availability groups within one source.
class TSourceGroupProfilers
    : public TRefCounted
{
public:
    explicit TSourceGroupProfilers(IStatusProfilerPtr root);
    IStatusProfilerPtr Get(const std::string& group);
    void SetSuppressed(const THashSet<std::string>& groups);

private:
    const IStatusProfilerPtr Root_;
    THashMap<std::string, IStatusProfilerPtr> Profilers_;
    THashSet<std::string> Suppressed_;
};

DEFINE_REFCOUNTED_TYPE(TSourceGroupProfilers);

struct TComputationConnectorControllers
{
    THashMap<TStreamId, ISourceControllerPtr> Sources;
    THashMap<TSinkId, ISinkControllerPtr> Sinks;
    THashMap<TStreamId, TSourceGroupProfilersPtr> SourceGroupProfilers;
};

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow::NPartitioning
