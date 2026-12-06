#pragma once

#include "public.h"

#include <yt/yt/server/scheduler/strategy/pool_tree_element.h>

#include <yt/yt/ytlib/scheduler/disk_resources.h>
#include <yt/yt/ytlib/scheduler/job_resources_with_quota.h>

namespace NYT::NScheduler::NStrategy::NPolicy {

////////////////////////////////////////////////////////////////////////////////

THashSet<int> GetDiskQuotaMedia(const TDiskQuota& diskQuota);

//! Returns free disk resources with preemption discounts when |considerDiskUsage| is true.
//! Otherwise returns node disk resources with usage cleared.
TDiskResources GetDiskResourcesForAllocation(
    const ISchedulingHeartbeatContextPtr& schedulingHeartbeatContext,
    bool considerDiskUsage);

std::optional<bool> IsAggressivePreemptionAllowed(const TPoolTreeElement* element);

std::optional<bool> IsPrioritySchedulingSegmentModuleAssignmentEnabled(const TPoolTreeElement* element);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NScheduler::NStrategy::NPolicy
