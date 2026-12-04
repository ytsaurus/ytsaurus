#pragma once

#include "public.h"

#include <yt/yt/server/lib/scheduler/public.h>

namespace NYT::NScheduler::NStrategy {

////////////////////////////////////////////////////////////////////////////////

TOperationPoolTreeRuntimeParametersPtr GetSchedulingOptionsPerPoolTree(const IOperationPtr& operation, const std::string& treeId);

////////////////////////////////////////////////////////////////////////////////

class TPoolPermissionValidationFilter
{
public:
    // Filter matches every tree.
    TPoolPermissionValidationFilter() = default;

    explicit TPoolPermissionValidationFilter(const TOperationRuntimeParametersUpdate& update);

    bool Matches(const IPoolTreePtr& tree) const;

private:
    const std::optional<THashSet<std::string>> AllowedTreeIds_;
};

////////////////////////////////////////////////////////////////////////////////

struct TSchedulerTreeAlertDescriptor
{
    ESchedulerAlertType Type;
    std::string Message;
};

const std::vector<TSchedulerTreeAlertDescriptor>& GetSchedulerTreeAlertDescriptors();

bool IsSchedulerTreeAlertType(ESchedulerAlertType alertType);

////////////////////////////////////////////////////////////////////////////////

TJobResources ComputeAvailableResources(
    const TJobResources& resourceLimits,
    const TJobResources& resourceUsage,
    const TJobResources& resourceDiscount);

////////////////////////////////////////////////////////////////////////////////

bool IsGpuPoolTree(const TStrategyTreeConfigPtr& config);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NScheduler::NStrategy
