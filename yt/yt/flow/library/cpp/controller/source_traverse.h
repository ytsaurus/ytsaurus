#pragma once

#include "watermark.h"

#include <yt/yt/flow/library/cpp/common/job_status.h>
#include <yt/yt/flow/library/cpp/common/spec.h>
#include <yt/yt/flow/library/cpp/common/traverse.h>

#include <yt/yt/flow/library/cpp/status_profiler/status_profiler.h>

#include <yt/yt/library/profiling/sensors_owner/sensors_owner.h>

namespace NYT::NFlow::NController {

////////////////////////////////////////////////////////////////////////////////

using TNodesByAvailabilityGroup = THashMap<std::string, std::vector<TTraverseSnapshot>>;
using TNodesByAvailabilityGroupBySource = THashMap<TStreamId, TNodesByAvailabilityGroup>;

////////////////////////////////////////////////////////////////////////////////

std::vector<TTraverseSnapshot> ApplyEventWatermarkComputeRule(
    const TNodesByAvailabilityGroupBySource& nodesByAvailabilityGroupBySource,
    const TComputationSpecPtr& spec,
    TSourceWatermarkPolicyResult* policy,
    const TUnavailableGroupsBySourceMap& unavailableGroups = {});

struct TSourceWatermarkDiagnostics
{
    NProfiling::TSensorsOwner Sensors;
    NLogging::TLogger Logger;
    IStatusErrorStatePtr IdleStall;

    void Publish(const TSourceWatermarkPolicyResult& result, const TComputationSpecPtr& spec) const;
};

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow::NController
