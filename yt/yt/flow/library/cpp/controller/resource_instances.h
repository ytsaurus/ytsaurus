#pragma once

#include "public.h"

#include <util/generic/hash.h>
#include <util/generic/hash_set.h>

#include <vector>

namespace NYT::NFlow::NController {

////////////////////////////////////////////////////////////////////////////////

class TResourcePreloadDependencies
{
public:
    explicit TResourcePreloadDependencies(const TPipelineSpecPtr& spec);

    THashSet<TResourceId> ComputeUnavailableResources(const THashSet<TResourceId>& desiredPreloads) const;

private:
    std::vector<TResourceId> PreloadRequiredResources_;
    THashMap<TResourceId, std::vector<TResourceId>> Dependents_;
};

THashSet<TResourceId> CollectAutoAssignedResourceRoots(const TPipelineSpecPtr& spec, const NFlow::TWorkerPtr& worker);

////////////////////////////////////////////////////////////////////////////////

void EnsureResourceInstances(const TFlowViewPtr& flowView);
void ProjectResourceInstanceStatuses(const TFlowViewPtr& flowView);

THashSet<std::string> CollectWorkersWaitingForStartupResources(const TFlowViewPtr& flowView);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow::NController
