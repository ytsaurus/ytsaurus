#include "scheduling_segment_manager.h"

#include "public.h"
#include "persistent_state.h"
#include "pool_tree_snapshot_state.h"

#include <yt/yt/server/lib/scheduler/helpers.h>

#include <yt/yt/server/scheduler/strategy/pool_tree_snapshot.h>

#include <yt/yt/core/logging/fluent_log.h>

#include <util/generic/algorithm.h>

namespace NYT::NScheduler::NStrategy::NPolicy {

using namespace NConcurrency;
using namespace NLogging;
using namespace NNodeTrackerClient;
using namespace NProfiling;
using namespace NYTree;
using namespace NYson;

////////////////////////////////////////////////////////////////////////////////

bool TryApplyNodeSchedulingSegmentChange(TNodeState* node, const TSetNodeSchedulingSegmentOptions& options)
{
    if (node->RegistrationId != options.NodeRegistrationId) {
        return false;
    }

    YT_VERIFY(node->SchedulingSegment != options.NewSegment);
    node->SchedulingSegment = options.NewSegment;
    node->ForceRunningAllocationStatisticsUpdate = true;
    return true;
}

////////////////////////////////////////////////////////////////////////////////

namespace {

inline constexpr double ResourceAmountPrecision = 1e-6;

////////////////////////////////////////////////////////////////////////////////

double GetNodeResourceLimit(const TNodeStatePtr& node, EJobResourceType resourceType)
{
    return node->Descriptor->Online
        ? GetResource(node->Descriptor->ResourceLimits, resourceType)
        : 0.0;
}

EJobResourceType GetSegmentBalancingKeyResource(ESegmentedSchedulingMode mode)
{
    switch (mode) {
        case ESegmentedSchedulingMode::LargeGpu:
            return EJobResourceType::Gpu;
        default:
            YT_ABORT();
    }
}

TNodeMovePenalty GetMovePenaltyForNode(
    const TNodeStatePtr& node,
    ESegmentedSchedulingMode mode)
{
    auto keyResource = GetSegmentBalancingKeyResource(mode);
    switch (keyResource) {
        case EJobResourceType::Gpu:
            return TNodeMovePenalty{
                .PriorityPenalty = node->RunningAllocationStatistics.TotalGpuTime -
                    node->RunningAllocationStatistics.PreemptibleGpuTime,
                .RegularPenalty = node->RunningAllocationStatistics.TotalGpuTime
            };
        default:
            return TNodeMovePenalty{
                .PriorityPenalty = node->RunningAllocationStatistics.TotalCpuTime -
                    node->RunningAllocationStatistics.PreemptibleCpuTime,
                .RegularPenalty = node->RunningAllocationStatistics.TotalCpuTime
            };
    }
}

void SortByPenalty(TNodeWithMovePenaltyList& nodeWithPenaltyList)
{
    SortBy(nodeWithPenaltyList, [] (const TNodeWithMovePenalty& node) { return node.MovePenalty; });
}

} // namespace

////////////////////////////////////////////////////////////////////////////////

bool operator<(const TNodeMovePenalty& lhs, const TNodeMovePenalty& rhs)
{
    if (lhs.PriorityPenalty != rhs.PriorityPenalty) {
        return lhs.PriorityPenalty < rhs.PriorityPenalty;
    }
    return lhs.RegularPenalty < rhs.RegularPenalty;
}

TNodeMovePenalty& operator+=(TNodeMovePenalty& lhs, const TNodeMovePenalty& rhs)
{
    lhs.PriorityPenalty += rhs.PriorityPenalty;
    lhs.RegularPenalty += rhs.RegularPenalty;
    return lhs;
}

void FormatValue(TStringBuilderBase* builder, const TNodeMovePenalty& penalty, TStringBuf /*spec*/)
{
    builder->AppendFormat("{PriorityPenalty: %.3f, RegularPenalty: %.3f}",
        penalty.PriorityPenalty,
        penalty.RegularPenalty);
}

////////////////////////////////////////////////////////////////////////////////

const TSchedulingSegmentModule& TSchedulingSegmentManager::GetNodeModule(
    const std::optional<std::string>& nodeDataCenter,
    const std::optional<std::string>& nodeInfinibandCluster,
    ESchedulingSegmentModuleType moduleType)
{
    switch (moduleType) {
        case ESchedulingSegmentModuleType::DataCenter:
            return nodeDataCenter;
        case ESchedulingSegmentModuleType::InfinibandCluster:
            return nodeInfinibandCluster;
        default:
            YT_ABORT();
    }
}

const TSchedulingSegmentModule& TSchedulingSegmentManager::GetNodeModule(
    const TExecNodeDescriptorPtr& nodeDescriptor,
    ESchedulingSegmentModuleType moduleType)
{
    return GetNodeModule(nodeDescriptor->DataCenter, nodeDescriptor->InfinibandCluster, moduleType);
}

std::string TSchedulingSegmentManager::GetNodeTagFromModuleName(
    const std::string& moduleName,
    ESchedulingSegmentModuleType moduleType)
{
    switch (moduleType) {
        case ESchedulingSegmentModuleType::DataCenter:
            return moduleName;
        case ESchedulingSegmentModuleType::InfinibandCluster:
            return Format("%v:%v", InfinibandClusterNameKey, moduleName);
        default:
            YT_ABORT();
    }
}

TSchedulingSegmentManager::TSchedulingSegmentManager(
    std::string treeId,
    TStrategySchedulingSegmentsConfigPtr config,
    NLogging::TLogger logger,
    const NProfiling::TProfiler& profiler)
    : TreeId_(std::move(treeId))
    , Logger(std::move(logger))
    , Config_(std::move(config))
    , SensorProducer_(New<TBufferedProducer>())
{
    profiler.AddProducer("/segments", SensorProducer_);
}

void TSchedulingSegmentManager::UpdateSchedulingSegments(TUpdateSchedulingSegmentsContext* context)
{
    if (Config_->Mode != ESegmentedSchedulingMode::Disabled) {
        DoUpdateSchedulingSegments(context);
    } else if (PreviousMode_ != ESegmentedSchedulingMode::Disabled) {
        Reset(context);
    }

    context->SerializedSchedulingSegmentsInfo = GetSerializedSchedulingSegmentsInfo(context);

    PreviousMode_ = Config_->Mode;

    LogAndProfileSegments(context);
    BuildPersistentState(context);
}

TError TSchedulingSegmentManager::InitOrUpdateOperationSchedulingSegment(
    TOperationId operationId,
    const TOperationStatePtr& operationState,
    int fullHostAllocationGpuDemand) const
{
    TError error;

    if (!operationState->AggregatedInitialMinNeededResources) {
        // May happen if we're updating segments config, and there's an operation that hasn't materialized yet.
        return error;
    }

    auto segment = [&] {
        if (auto specifiedSegment = operationState->Spec->SchedulingSegment) {
            return *specifiedSegment;
        }

        switch (Config_->Mode) {
            case ESegmentedSchedulingMode::LargeGpu: {
                bool meetsGangCriterion = operationState->IsGang || !Config_->AllowOnlyGangOperationsInLargeSegment;
                auto allocationGpuDemand = operationState->AggregatedInitialMinNeededResources->GetGpu();
                bool meetsAllocationGpuDemandCriterion = allocationGpuDemand == fullHostAllocationGpuDemand;
                return (meetsGangCriterion || operationState->SingleAllocationVanillaOperation) && meetsAllocationGpuDemandCriterion
                    ? ESchedulingSegment::LargeGpu
                    : ESchedulingSegment::Default;
            }
            default:
                return ESchedulingSegment::Default;
        }
    }();

    if (operationState->SchedulingSegment != segment) {
        YT_TLOG_INFO("Setting new scheduling segment for operation")
            .With("Segment", segment)
            .With("Mode", Config_->Mode)
            .With("AllowOnlyGangOperationsInLargeSegment", Config_->AllowOnlyGangOperationsInLargeSegment)
            .With("IsGang", operationState->IsGang)
            .With("InitialMinNeededResources", operationState->AggregatedInitialMinNeededResources)
            .With("SpecifiedSegment", operationState->Spec->SchedulingSegment)
            .With("OperationId", operationId);

        operationState->SchedulingSegment = segment;
        operationState->SpecifiedSchedulingSegmentModules = operationState->Spec->SchedulingModules;
        if (IsModuleAwareSchedulingSegment(segment)) {
            if (operationState->SpecifiedSchedulingSegmentModules) {
                bool hasKnownModule = false;
                for (const auto& module : *operationState->SpecifiedSchedulingSegmentModules) {
                    if (Config_->GetModules().contains(module)) {
                        hasKnownModule = true;
                        break;
                    }
                }
                if (!hasKnownModule) {
                    error = TError("Segment modules %v are not found in the tree", *operationState->SpecifiedSchedulingSegmentModules)
                        .With("modules", Config_->GetModules());
                }
            }
        } else {
            operationState->SchedulingSegmentModule.reset();
        }
    }

    return error;
}

void TSchedulingSegmentManager::UpdateConfig(TStrategySchedulingSegmentsConfigPtr config)
{
    Config_ = std::move(config);
}

void TSchedulingSegmentManager::DoUpdateSchedulingSegments(TUpdateSchedulingSegmentsContext* context)
{
    // Process operations.
    CollectCurrentResourceAmountPerSegment(context);
    CollectFairResourceAmountPerSegment(context);
    LogOperationFairShareTransitions(context);
    ResetOperationModuleAssignments(context);
    AssignOperationsToModules(context);

    // Process nodes.
    ValidateInfinibandClusterTags(context);
    ApplySpecifiedSegments(context);
    CheckAndRebalanceSegments(context);
}

void TSchedulingSegmentManager::Reset(TUpdateSchedulingSegmentsContext* context)
{
    PreviousMode_ = ESegmentedSchedulingMode::Disabled;
    ImbalancedSince_.reset();

    for (auto& [_, operation] : context->OperationStates) {
        operation->SchedulingSegmentModule.reset();
        operation->FailingToScheduleAtModuleSince.reset();
    }
    for (auto& [_, node] : context->NodeStates) {
        SetNodeSegment(node, ESchedulingSegment::Default, context);
    }
}

void TSchedulingSegmentManager::ResetOperationModule(const TPoolTreeOperationElement* operationElement, TUpdateSchedulingSegmentsContext* context) const
{
    auto& operation = context->OperationStates[operationElement->GetOperationId()];
    auto& operationModule = operation->SchedulingSegmentModule;
    YT_VERIFY(operationModule);

    const auto& segment = operation->SchedulingSegment;
    YT_VERIFY(segment);

    LogStructuredGpuEventFluently(EGpuSchedulingLogEventType::OperationModuleAssignmentRevoked)
        .Item("operation_id").Value(operationElement->GetOperationId())
        .Item("scheduling_segment_module").Value(operationModule);

    double operationFairResourceAmount = GetElementFairResourceAmount(operationElement, context);

    context->FairResourceAmountPerSegment.At(*segment).MutableAt(operationModule) -= operationFairResourceAmount;
    context->RemainingCapacityPerModule[operationModule] += operationFairResourceAmount;

    // NB: We will abort all allocations that are running in the wrong module.
    operation->SchedulingSegmentModule.reset();
    operation->FailingToScheduleAtModuleSince.reset();
}

void TSchedulingSegmentManager::PreemptNonPriorityOperationsFromModuleForOperation(
    TOperationId priorityOperationId,
    const TNonOwningOperationElementList& operations,
    TUpdateSchedulingSegmentsContext* context) const
{
    for (const auto* operationElement : operations) {
        auto module = context->OperationStates[operationElement->GetOperationId()]->SchedulingSegmentModule;

        ResetOperationModule(operationElement, context);

        YT_TLOG_DEBUG("Operation preempted from module")
            .With("OperationId", operationElement->GetOperationId())
            .With("Module", module)
            .With("RemainingCapacityPerModule", context->RemainingCapacityPerModule)
            .With("PriorityOperationId", priorityOperationId);
    }
}

bool TSchedulingSegmentManager::IsOperationEligibleForPriorityModuleAssignment(
    const TPoolTreeOperationElement* operationElement,
    TUpdateSchedulingSegmentsContext* context) const
{
    const auto& treeSnapshot = context->TreeSnapshot;
    const auto& attributes = GetPoolTreeSnapshotState(treeSnapshot)->StaticAttributesList().AttributesOf(operationElement);
    const auto& operation = context->OperationStates[operationElement->GetOperationId()];
    auto failingToAssignToModuleSince = operation->FailingToAssignToModuleSince;

    return attributes.EffectivePrioritySchedulingSegmentModuleAssignmentEnabled &&
        failingToAssignToModuleSince &&
        context->Now > *failingToAssignToModuleSince + Config_->PriorityModuleAssignmentTimeout;
}

double TSchedulingSegmentManager::GetElementFairResourceAmount(const TPoolTreeOperationElement* element, TUpdateSchedulingSegmentsContext* context) const
{
    auto keyResource = GetSegmentBalancingKeyResource(Config_->Mode);
    auto snapshotTotalKeyResourceLimit = GetResource(context->TreeSnapshot->ResourceLimits(), keyResource);
    return element->Attributes().FairShare.Total[keyResource] * snapshotTotalKeyResourceLimit;
}

THashMap<TSchedulingSegmentModule, TNonOwningOperationElementList> TSchedulingSegmentManager::CollectNonPriorityAssignedOperationsPerModule(
    TUpdateSchedulingSegmentsContext* context) const
{
    THashMap<TSchedulingSegmentModule, TNonOwningOperationElementList> assignedOperationsPerModule;

    const auto& treeSnapshot = context->TreeSnapshot;
    for (const auto& [operationId, operation] : context->OperationStates) {
        auto* element = context->TreeSnapshot->FindEnabledOperationElement(operationId);
        if (!element) {
            continue;
        }

        const auto& segment = operation->SchedulingSegment;
        if (!segment) {
            continue;
        }

        const auto& attributes = GetPoolTreeSnapshotState(treeSnapshot)->StaticAttributesList().AttributesOf(element);
        auto operationHasPriority = attributes.EffectivePrioritySchedulingSegmentModuleAssignmentEnabled;
        if (auto module = operation->SchedulingSegmentModule;
            module && !operationHasPriority)
        {
            assignedOperationsPerModule[module].push_back(element);
        }
    }

    return assignedOperationsPerModule;
}

std::optional<TSchedulingSegmentManager::TOperationsToPreempt> TSchedulingSegmentManager::FindBestOperationsToPreempt(
    TOperationId operationId,
    TUpdateSchedulingSegmentsContext* context) const
{
    auto element = context->TreeSnapshot->FindEnabledOperationElement(operationId);
    if (!element) {
        return {};
    }

    auto keyResource = GetSegmentBalancingKeyResource(Config_->Mode);
    auto operationDemand = GetResource(element->ResourceDemand(), keyResource);

    auto assignedOperationPerModule = CollectNonPriorityAssignedOperationsPerModule(context);

    std::optional<TOperationsToPreempt> bestOperationsToPreempt;
    const auto& specifiedModules = context->OperationStates[operationId]->SpecifiedSchedulingSegmentModules;
    for (const auto& module : Config_->GetModules()) {
        if (specifiedModules && !specifiedModules->contains(module)) {
            continue;
        }

        auto neededDemand = operationDemand - context->RemainingCapacityPerModule[module];
        if (neededDemand <= ResourceAmountPrecision) {
            return TOperationsToPreempt{
                .Module = module,
            };
        }

        auto bestOperationsToPreemptInModule = [&] {
            switch (Config_->ModulePreemptionHeuristic) {
                case ESchedulingSegmentModulePreemptionHeuristic::Greedy:
                    return FindBestOperationsToPreemptInModuleGreedy(module, neededDemand, std::move(assignedOperationPerModule[module]), context);

                default:
                    YT_ABORT();
            }
        }();

        if (!bestOperationsToPreemptInModule) {
            continue;
        }

        if (!bestOperationsToPreempt ||
            bestOperationsToPreemptInModule->TotalPenalty < bestOperationsToPreempt->TotalPenalty)
        {
            bestOperationsToPreempt = std::move(bestOperationsToPreemptInModule);
        }
    }

    if (!bestOperationsToPreempt) {
        YT_TLOG_INFO("Failed to find a suitable operation set in any module to preempt for a priority operation")
            .With("OperationId", operationId);

        return {};
    }

    YT_TLOG_INFO("Found operations to preempt for a priority operation")
        .With("OperationId", operationId)
        .With("BestOperationsToPreemptSize", bestOperationsToPreempt->Operations.size())
        .With("TotalPenalty", bestOperationsToPreempt->TotalPenalty);

    return bestOperationsToPreempt;
}

std::optional<TSchedulingSegmentManager::TOperationsToPreempt> TSchedulingSegmentManager::FindBestOperationsToPreemptInModuleGreedy(
    const TSchedulingSegmentModule& module,
    double neededDemand,
    TNonOwningOperationElementList assignedOperationElements,
    TUpdateSchedulingSegmentsContext* context) const
{
    std::sort(assignedOperationElements.begin(), assignedOperationElements.end(), [&] (const TPoolTreeOperationElement* lhs, const TPoolTreeOperationElement* rhs) {
        return GetElementFairResourceAmount(lhs, context) > GetElementFairResourceAmount(rhs, context);
    });

    TNonOwningOperationElementList bestOperationsToPreempt;
    double fairResourceAmount = 0.0;
    auto currentCandidate = assignedOperationElements.begin();
    while (fairResourceAmount + NVectorHdrf::LargeEpsilon < neededDemand &&
        currentCandidate != assignedOperationElements.end())
    {
        auto nextCandidate = std::next(currentCandidate);

        while (nextCandidate != assignedOperationElements.end()) {
            auto nextCandidateFairResourceAmount = GetElementFairResourceAmount(*nextCandidate, context);
            if (nextCandidateFairResourceAmount + fairResourceAmount + NVectorHdrf::LargeEpsilon < neededDemand)
            {
                break;
            }

            currentCandidate = nextCandidate;
            nextCandidate = std::next(currentCandidate);
        }

        bestOperationsToPreempt.push_back(*currentCandidate);
        fairResourceAmount += GetElementFairResourceAmount(*currentCandidate, context);
        ++currentCandidate;
    }

    if (fairResourceAmount + NVectorHdrf::LargeEpsilon < neededDemand) {
        return {};
    }

    return TOperationsToPreempt{
        .TotalPenalty = fairResourceAmount,
        .Operations = std::move(bestOperationsToPreempt),
        .Module = module,
    };
}

void TSchedulingSegmentManager::CollectCurrentResourceAmountPerSegment(TUpdateSchedulingSegmentsContext* context) const
{
    auto keyResource = GetSegmentBalancingKeyResource(Config_->Mode);
    for (const auto& [_, node] : context->NodeStates) {
        if (!node->Descriptor) {
            continue;
        }

        auto nodeKeyResourceLimit = GetNodeResourceLimit(node, keyResource);
        const auto& nodeModule = GetNodeModule(node);
        auto& currentResourceAmount = IsModuleAwareSchedulingSegment(node->SchedulingSegment)
            ? context->CurrentResourceAmountPerSegment.At(node->SchedulingSegment).MutableAt(nodeModule)
            : context->CurrentResourceAmountPerSegment.At(node->SchedulingSegment).Mutable();
        currentResourceAmount += nodeKeyResourceLimit;
        context->TotalCapacityPerModule[nodeModule] += nodeKeyResourceLimit;
        context->NodesTotalKeyResourceLimit += nodeKeyResourceLimit;
    }

    context->RemainingCapacityPerModule = context->TotalCapacityPerModule;
    auto snapshotTotalKeyResourceLimit = GetResource(context->TreeSnapshot->ResourceLimits(), keyResource);

    YT_TLOG_WARNING_IF(
        context->NodesTotalKeyResourceLimit != snapshotTotalKeyResourceLimit,
        "Total key resource limit from node states differs from the tree snapshot, operation scheduling segments distribution might be unfair")
        .With("NodesTotalKeyResourceLimit", context->NodesTotalKeyResourceLimit)
        .With("SnapshotTotalKeyResourceLimit", snapshotTotalKeyResourceLimit)
        .With("KeyResource", keyResource);
}

void TSchedulingSegmentManager::CollectFairResourceAmountPerSegment(TUpdateSchedulingSegmentsContext* context) const
{
    // First, collect fair share from operations that have been already assigned to modules.
    auto keyResource = GetSegmentBalancingKeyResource(Config_->Mode);
    for (auto& [operationId, operation] : context->OperationStates) {
        auto* element = context->TreeSnapshot->FindEnabledOperationElement(operationId);
        if (!element) {
            continue;
        }

        const auto& segment = operation->SchedulingSegment;
        if (!segment) {
            // Segment may be unset due to a race, and in this case we silently ignore the operation.
            continue;
        }

        auto& fairShareAtSegment = context->FairSharePerSegment.At(*segment);
        if (IsModuleAwareSchedulingSegment(*segment)) {
            fairShareAtSegment.MutableAt(operation->SchedulingSegmentModule) += element->Attributes().FairShare.Total[keyResource];
        } else {
            fairShareAtSegment.Mutable() += element->Attributes().FairShare.Total[keyResource];
        }
    }

    // Second, compute fair resource amounts.
    auto snapshotTotalKeyResourceLimit = GetResource(context->TreeSnapshot->ResourceLimits(), keyResource);
    for (auto segment : TEnumTraits<ESchedulingSegment>::GetDomainValues()) {
        if (IsModuleAwareSchedulingSegment(segment)) {
            for (const auto& schedulingSegmentModule : Config_->GetModules()) {
                auto fairResourceAmount =
                    context->FairSharePerSegment.At(segment).GetOrDefaultAt(schedulingSegmentModule) * snapshotTotalKeyResourceLimit;
                context->FairResourceAmountPerSegment.At(segment).SetAt(schedulingSegmentModule, fairResourceAmount);
                context->RemainingCapacityPerModule[schedulingSegmentModule] -= fairResourceAmount;
            }
        } else {
            auto fairResourceAmount = context->FairSharePerSegment.At(segment).GetOrDefault() * snapshotTotalKeyResourceLimit;
            context->FairResourceAmountPerSegment.At(segment).Set(fairResourceAmount);
        }
    }

    // Third, apply specified reserves.
    for (auto segment : TEnumTraits<ESchedulingSegment>::GetDomainValues()) {
        if (IsModuleAwareSchedulingSegment(segment)) {
            for (const auto& schedulingSegmentModule : Config_->GetModules()) {
                // NB(eshcherbin): Remaining capacity may be negative due to fair resource amount overcommit when nodes go offline.
                auto reserve = std::max(
                    0.0,
                    std::min(
                        Config_->ReserveFairResourceAmount.At(segment).GetOrDefaultAt(schedulingSegmentModule),
                        context->RemainingCapacityPerModule[schedulingSegmentModule]));
                context->FairResourceAmountPerSegment.At(segment).MutableAt(schedulingSegmentModule) += reserve;
                context->RemainingCapacityPerModule[schedulingSegmentModule] -= reserve;
            }
        } else {
            auto reserve = Config_->ReserveFairResourceAmount.At(segment).GetOrDefault();
            context->FairResourceAmountPerSegment.At(segment).Mutable() += reserve;
        }
    }
}

void TSchedulingSegmentManager::LogOperationFairShareTransitions(TUpdateSchedulingSegmentsContext* context) const
{
    for (const auto& [operationId, operation] : context->OperationStates) {
        auto* element = context->TreeSnapshot->FindEnabledOperationElement(operationId);
        if (!element) {
            continue;
        }

        const auto& segment = operation->SchedulingSegment;
        if (!segment || !IsModuleAwareSchedulingSegment(*segment)) {
            // Segment may be unset due to a race, and in this case we silently ignore the operation.
            continue;
        }

        if (!operation->IsGang) {
            continue;
        }

        const auto& fairShare = element->Attributes().FairShare.Total;
        bool isPreemptible = Dominates(TResourceVector::Epsilon(), fairShare);

        if (isPreemptible != operation->PreemptibleAtLastUpdate) {
            LogStructuredGpuEventFluently(
                isPreemptible
                    ? EGpuSchedulingLogEventType::OperationLostFairShare
                    : EGpuSchedulingLogEventType::OperationReceivedFairShare)
                .Item("operation_id").Value(operationId)
                .Item("resource_demand").Value(element->ResourceDemand())
                .Item("fair_resources").Value(element->GetTotalResourceLimits() * fairShare);
        }

        operation->PreemptibleAtLastUpdate = isPreemptible;
    }
}

void TSchedulingSegmentManager::ResetOperationModuleAssignments(TUpdateSchedulingSegmentsContext* context) const
{
    if (context->Now <= InitializationDeadline_) {
        return;
    }

    for (const auto& [operationId, operation] : context->OperationStates) {
        auto* element = context->TreeSnapshot->FindEnabledOperationElement(operationId);
        if (!element) {
            continue;
        }

        const auto& segment = operation->SchedulingSegment;
        if (!segment || !IsModuleAwareSchedulingSegment(*segment)) {
            // Segment may be unset due to a race, and in this case we silently ignore the operation.
            continue;
        }

        auto& schedulingSegmentModule = operation->SchedulingSegmentModule;
        if (!schedulingSegmentModule) {
            continue;
        }

        auto& failingToScheduleAtModuleSince = operation->FailingToScheduleAtModuleSince;
        if (element->ResourceUsageAtUpdate() != element->ResourceDemand()) {
            if (!failingToScheduleAtModuleSince) {
                failingToScheduleAtModuleSince = context->Now;
            }

            if (*failingToScheduleAtModuleSince + Config_->ModuleReconsiderationTimeout < context->Now) {
                YT_TLOG_INFO("Operation has failed to schedule all allocations for too long, revoking its module assignment")
                    .With("OperationId", operationId)
                    .With("SchedulingSegment", segment)
                    .With("PreviousModule", schedulingSegmentModule)
                    .With("ResourceUsage", element->ResourceUsageAtUpdate())
                    .With("ResourceDemand", element->ResourceDemand())
                    .With("Timeout", Config_->ModuleReconsiderationTimeout)
                    .With("InitializationDeadline", InitializationDeadline_);

                ResetOperationModule(element, context);
                continue;
            }
        } else {
            failingToScheduleAtModuleSince.reset();
        }

        bool hasZeroUsageAndFairShare = (element->ResourceUsageAtUpdate() == TJobResources()) &&
            Dominates(TResourceVector::Epsilon(), element->Attributes().FairShare.Total);
        if (hasZeroUsageAndFairShare && Config_->EnableModuleResetOnZeroFairShareAndUsage) {
            YT_TLOG_DEBUG("Revoking operation module assignment because it has zero fair share and usage")
                .With("OperationId", operationId)
                .With("SchedulingSegment", segment)
                .With("PreviousModule", schedulingSegmentModule)
                .With("ResourceUsage", element->ResourceUsageAtUpdate())
                .With("ResourceDemand", element->ResourceDemand())
                .With("InitializationDeadline", InitializationDeadline_);

            ResetOperationModule(element, context);
        }
    }
}

void TSchedulingSegmentManager::AssignOperationsToModules(TUpdateSchedulingSegmentsContext* context) const
{
    auto keyResource = GetSegmentBalancingKeyResource(Config_->Mode);

    struct TOperationStateWithElement
    {
        TOperationId OperationId;
        TOperationState* Operation;
        TPoolTreeOperationElement* Element;
        bool OperationHasPriority;
    };
    std::vector<TOperationStateWithElement> operationsToAssignToModule;
    operationsToAssignToModule.reserve(context->OperationStates.size());
    for (auto& [operationId, operation] : context->OperationStates) {
        auto* element = context->TreeSnapshot->FindEnabledOperationElement(operationId);
        if (!element) {
            continue;
        }

        const auto& segment = operation->SchedulingSegment;
        if (!segment || !IsModuleAwareSchedulingSegment(*segment)) {
            continue;
        }

        // NB(eshcherbin): Demand could be zero, because needed resources update is asynchronous.
        if (element->ResourceDemand() == TJobResources()) {
            continue;
        }

        if (operation->SchedulingSegmentModule || !element->IsDemandFullySatisfied()) {
            continue;
        }

        operationsToAssignToModule.push_back(TOperationStateWithElement{
            .OperationId = operationId,
            .Operation = operation.Get(),
            .Element = element,
            .OperationHasPriority = IsOperationEligibleForPriorityModuleAssignment(element, context),
        });
    }

    std::sort(
        operationsToAssignToModule.begin(),
        operationsToAssignToModule.end(),
        [&] (const TOperationStateWithElement& lhs, const TOperationStateWithElement& rhs) {
            if (lhs.OperationHasPriority != rhs.OperationHasPriority) {
                return lhs.OperationHasPriority;
            }

            auto lhsSpecifiedModuleCount = lhs.Operation->SpecifiedSchedulingSegmentModules
                ? lhs.Operation->SpecifiedSchedulingSegmentModules->size()
                : Config_->GetModules().size();
            auto rhsSpecifiedModuleCount = rhs.Operation->SpecifiedSchedulingSegmentModules
                ? rhs.Operation->SpecifiedSchedulingSegmentModules->size()
                : Config_->GetModules().size();
            if (lhsSpecifiedModuleCount != rhsSpecifiedModuleCount) {
                return lhsSpecifiedModuleCount < rhsSpecifiedModuleCount;
            }

            return GetResource(rhs.Element->ResourceDemand(), keyResource) <
                GetResource(lhs.Element->ResourceDemand(), keyResource);
        });

    for (const auto& [operationId, operation, element, operationHasPriority] : operationsToAssignToModule) {
        const auto& segment = operation->SchedulingSegment;
        auto operationDemand = GetResource(element->ResourceDemand(), keyResource);

        std::function<bool(double, double)> isModuleBetter;
        double initialBestRemainingCapacity;
        switch (Config_->ModuleAssignmentHeuristic) {
            case ESchedulingSegmentModuleAssignmentHeuristic::MaxRemainingCapacity:
                isModuleBetter = [] (double remainingCapacity, double bestRemainingCapacity) {
                    return bestRemainingCapacity < remainingCapacity;
                };
                initialBestRemainingCapacity = std::numeric_limits<double>::lowest();
                break;

            case ESchedulingSegmentModuleAssignmentHeuristic::MinRemainingFeasibleCapacity:
                isModuleBetter = [operationDemand] (double remainingCapacity, double bestRemainingCapacity) {
                    return remainingCapacity + ResourceAmountPrecision >= operationDemand &&
                        bestRemainingCapacity > remainingCapacity;
                };
                initialBestRemainingCapacity = std::numeric_limits<double>::max();
                break;

            default:
                YT_ABORT();
        }

        TSchedulingSegmentModule bestModule;
        auto bestRemainingCapacity = initialBestRemainingCapacity;
        const auto& specifiedModules = operation->SpecifiedSchedulingSegmentModules;
        for (const auto& schedulingSegmentModule : Config_->GetModules()) {
            auto it = context->RemainingCapacityPerModule.find(schedulingSegmentModule);
            auto remainingCapacity = it != context->RemainingCapacityPerModule.end() ? it->second : 0.0;

            if (specifiedModules && !specifiedModules->contains(schedulingSegmentModule)) {
                continue;
            }

            if (isModuleBetter(remainingCapacity, bestRemainingCapacity)) {
                bestModule = schedulingSegmentModule;
                bestRemainingCapacity = remainingCapacity;
            }
        }

        if (!bestModule && operationHasPriority) {
            if (auto operationsToPreempt = FindBestOperationsToPreempt(operationId, context)) {
                PreemptNonPriorityOperationsFromModuleForOperation(operationId, operationsToPreempt->Operations, context);
                bestModule = operationsToPreempt->Module;
            }
        }

        if (!bestModule) {
            LogStructuredGpuEventFluently(EGpuSchedulingLogEventType::FailedToAssignOperation)
                .Item("operation_id").Value(operationId)
                .Item("specified_modules").Value(operation->SpecifiedSchedulingSegmentModules)
                .Item("remaining_capacity_per_module").Value(context->RemainingCapacityPerModule)
                .Item("total_capacity_per_module").Value(context->TotalCapacityPerModule);

            YT_TLOG_INFO("Failed to find a suitable module for operation")
                .With("AvailableModules", Config_->GetModules())
                .With("SpecifiedModules", operation->SpecifiedSchedulingSegmentModules)
                .With("OperationDemand", operationDemand)
                .With("RemainingCapacityPerModule", context->RemainingCapacityPerModule)
                .With("TotalCapacityPerModule", context->TotalCapacityPerModule)
                .With("OperationId", operationId);

            if (!operation->FailingToAssignToModuleSince) {
                operation->FailingToAssignToModuleSince = context->Now;
            }

            continue;
        }

        auto operationFairShare = element->Attributes().FairShare.Total[keyResource];
        context->FairSharePerSegment.At(*segment).MutableAt(operation->SchedulingSegmentModule) -= operationFairShare;
        operation->SchedulingSegmentModule = bestModule;
        operation->NetworkPriority = GetNetworkPriority(operationDemand, context->TotalCapacityPerModule[bestModule]);
        context->FairSharePerSegment.At(*segment).MutableAt(operation->SchedulingSegmentModule) += operationFairShare;

        context->FairResourceAmountPerSegment.At(*segment).MutableAt(operation->SchedulingSegmentModule) += operationDemand;
        context->RemainingCapacityPerModule[operation->SchedulingSegmentModule] -= operationDemand;

        operation->FailingToAssignToModuleSince.reset();

        LogStructuredGpuEventFluently(EGpuSchedulingLogEventType::OperationAssignedToModule)
            .Item("operation_id").Value(operationId)
            .Item("scheduling_segment_module").Value(*operation->SchedulingSegmentModule)
            .Item("remaining_capacity_per_module").Value(context->RemainingCapacityPerModule)
            .Item("total_capacity_per_module").Value(context->TotalCapacityPerModule)
            .Item("network_priority").Value(operation->NetworkPriority);

        YT_TLOG_INFO("Assigned operation to a new scheduling segment module")
            .With("SchedulingSegment", segment)
            .With("Module", operation->SchedulingSegmentModule)
            .With("SpecifiedModules", operation->SpecifiedSchedulingSegmentModules)
            .With("OperationDemand", operationDemand)
            .With("RemainingCapacityPerModule", context->RemainingCapacityPerModule)
            .With("TotalCapacityPerModule", context->TotalCapacityPerModule)
            .With("OperationNetworkPriority", operation->NetworkPriority)
            .With("OperationId", operationId);
    }
}

std::optional<TNetworkPriority> TSchedulingSegmentManager::GetNetworkPriority(double operationDemand, double moduleCapacity) const
{
    if (moduleCapacity < NVectorHdrf::LargeEpsilon) {
        return std::nullopt;
    }

    return ComputeNetworkPriority(operationDemand / moduleCapacity, Config_->ModuleShareToNetworkPriority);
}

void TSchedulingSegmentManager::ValidateInfinibandClusterTags(TUpdateSchedulingSegmentsContext* context) const
{
    static const std::string InfinibandClusterTagPrefix = InfinibandClusterNameKey + ":";

    if (!Config_->EnableInfinibandClusterTagValidation) {
        return;
    }

    auto validateNodeDescriptor = [&] (const TExecNodeDescriptor& node) -> TError {
        if (!node.InfinibandCluster || !Config_->InfinibandClusters.contains(*node.InfinibandCluster)) {
            return TError("Node's infiniband cluster is invalid or missing")
                .With("node_infiniband_cluster", node.InfinibandCluster)
                .With("configured_infiniband_clusters", Config_->InfinibandClusters);
        }

        std::vector<std::string> infinibandClusterTags;
        for (const auto& tag : node.Tags.GetSourceTags()) {
            if (tag.starts_with(InfinibandClusterTagPrefix)) {
                infinibandClusterTags.push_back(tag);
            }
        }

        if (infinibandClusterTags.empty()) {
            return TError("Node has no infiniband cluster tags");
        }

        if (std::ssize(infinibandClusterTags) > 1) {
            return TError("Node has more than one infiniband cluster tags")
                .With("infiniband_cluster_tags", infinibandClusterTags);
        }

        const auto& tag = infinibandClusterTags[0];
        if (tag != TSchedulingSegmentManager::GetNodeTagFromModuleName(*node.InfinibandCluster, ESchedulingSegmentModuleType::InfinibandCluster)) {
            return TError("Node's infiniband cluster tag doesn't match its infiniband cluster from annotations")
                .With("infiniband_cluster", node.InfinibandCluster)
                .With("infiniband_cluster_tag", tag);
        }

        return {};
    };

    for (const auto& [nodeId, node] : context->NodeStates) {
        auto error = validateNodeDescriptor(*node->Descriptor);
        if (!error.IsOK()) {
            error = error.With("node_address", NNodeTrackerClient::GetDefaultAddress(node->Descriptor->Addresses));
            context->Error = TError("Node's infiniband cluster tags validation failed in tree %Qv", TreeId_)
                .With(std::move(error));
            break;
        }
    }
}

void TSchedulingSegmentManager::ApplySpecifiedSegments(TUpdateSchedulingSegmentsContext* context) const
{
    for (auto& [nodeId, node] : context->NodeStates) {
        if (auto segment = node->SpecifiedSchedulingSegment) {
            SetNodeSegment(node, *segment, context);
        }
    }
}

void TSchedulingSegmentManager::CheckAndRebalanceSegments(TUpdateSchedulingSegmentsContext* context)
{
    TSchedulingSegmentMap<bool> segmentUnsatisfied;
    TSchedulingSegmentMap<bool> segmentOversatisfied;
    if (!CheckSegmentBalance(context, &segmentUnsatisfied, &segmentOversatisfied)) {
        if (!ImbalancedSince_) {
            ImbalancedSince_ = context->Now;
        }

        YT_TLOG_DEBUG("Found scheduling segments imbalance in tree")
            .With("SegmentUnsatisfied", segmentUnsatisfied)
            .With("SegmentOversatisfied", segmentOversatisfied)
            .With("ImbalancedFor", context->Now - *ImbalancedSince_)
            .With("Timeout", Config_->UnsatisfiedSegmentsRebalancingTimeout)
            .With("InitializationDeadline", InitializationDeadline_);

        auto deadline = std::max(
            *ImbalancedSince_ + Config_->UnsatisfiedSegmentsRebalancingTimeout,
            InitializationDeadline_);
        if (context->Now > deadline) {
            DoRebalanceSegments(context);
            ImbalancedSince_.reset();
        }
    } else {
        ImbalancedSince_.reset();
    }
}

bool TSchedulingSegmentManager::CheckSegmentBalance(
    const TUpdateSchedulingSegmentsContext* context,
    TSchedulingSegmentMap<bool> *segmentUnsatisfied,
    TSchedulingSegmentMap<bool> *segmentOversatisfied) const
{
    bool balanced = true;
    for (auto segment : TEnumTraits<ESchedulingSegment>::GetDomainValues()) {
        const auto& fairResourceAmount = context->FairResourceAmountPerSegment.At(segment);
        const auto& currentResourceAmount = context->CurrentResourceAmountPerSegment.At(segment);
        if (IsModuleAwareSchedulingSegment(segment)) {
            for (const auto& schedulingSegmentModule : Config_->GetModules()) {
                bool unsatisfied = currentResourceAmount.GetOrDefaultAt(schedulingSegmentModule) + ResourceAmountPrecision <
                    fairResourceAmount.GetOrDefaultAt(schedulingSegmentModule);
                if (unsatisfied) {
                    balanced = false;
                    segmentUnsatisfied->At(segment).SetAt(schedulingSegmentModule, true);
                }

                const auto& threshold = Config_->ModuleOversatisfactionThreshold;
                bool oversatisfied = threshold && (
                    fairResourceAmount.GetOrDefaultAt(schedulingSegmentModule) + *threshold + ResourceAmountPrecision <
                    currentResourceAmount.GetOrDefaultAt(schedulingSegmentModule));
                if (oversatisfied) {
                    balanced = false;
                    segmentOversatisfied->At(segment).SetAt(schedulingSegmentModule, true);
                }
            }
        } else if (currentResourceAmount.GetOrDefault() < fairResourceAmount.GetOrDefault()) {
            balanced = false;
            segmentUnsatisfied->At(segment).Set(true);
        }
    }

    return balanced;
}

void TSchedulingSegmentManager::DoRebalanceSegments(TUpdateSchedulingSegmentsContext* context) const
{
    YT_TLOG_DEBUG("Rebalancing node scheduling segments in tree");

    auto keyResource = GetSegmentBalancingKeyResource(Config_->Mode);

    TSchedulingSegmentMap<int> addedNodeCountPerSegment;
    TSchedulingSegmentMap<int> removedNodeCountPerSegment;
    TNodeMovePenalty totalPenalty;
    std::vector<std::pair<TNodeWithMovePenalty, ESchedulingSegment>> movedNodes;

    auto tryRebalanceSegment = [&] (
        ESchedulingSegment newSegment,
        auto checkBalance,
        TNodeWithMovePenaltyList& availableNodes)
    {
        while (checkBalance()) {
            if (availableNodes.empty()) {
                break;
            }

            // NB(eshcherbin): |availableNodes| is sorted in order of decreasing penalty.
            auto [nextAvailableNode, nextAvailableNodeMovePenalty] = availableNodes.back();
            availableNodes.pop_back();

            auto resourceAmountOnNode = GetNodeResourceLimit(nextAvailableNode, keyResource);
            auto oldSegment = nextAvailableNode->SchedulingSegment;

            YT_TLOG_DEBUG("Moving node to a new scheduling segment")
                .With("Address", NNodeTrackerClient::GetDefaultAddress(nextAvailableNode->Descriptor->Addresses))
                .With("OldSegment", nextAvailableNode->SchedulingSegment)
                .With("NewSegment", newSegment)
                .With("Module", GetNodeModule(nextAvailableNode))
                .With("Penalty", nextAvailableNodeMovePenalty);

            SetNodeSegment(nextAvailableNode, newSegment, context);
            movedNodes.emplace_back(
                TNodeWithMovePenalty{.Node = nextAvailableNode, .MovePenalty = nextAvailableNodeMovePenalty},
                newSegment);
            totalPenalty += nextAvailableNodeMovePenalty;

            const auto& schedulingSegmentModule = GetNodeModule(nextAvailableNode);
            if (IsModuleAwareSchedulingSegment(newSegment)) {
                context->CurrentResourceAmountPerSegment.At(newSegment).MutableAt(schedulingSegmentModule) += resourceAmountOnNode;
                ++addedNodeCountPerSegment.At(newSegment).MutableAt(schedulingSegmentModule);
            } else {
                context->CurrentResourceAmountPerSegment.At(newSegment).Mutable() += resourceAmountOnNode;
                ++addedNodeCountPerSegment.At(newSegment).Mutable();
            }

            if (IsModuleAwareSchedulingSegment(oldSegment)) {
                context->CurrentResourceAmountPerSegment.At(oldSegment).MutableAt(schedulingSegmentModule) -= resourceAmountOnNode;
                ++removedNodeCountPerSegment.At(oldSegment).MutableAt(schedulingSegmentModule);
            } else {
                context->CurrentResourceAmountPerSegment.At(oldSegment).Mutable() -= resourceAmountOnNode;
                ++removedNodeCountPerSegment.At(oldSegment).Mutable();
            }
        }
    };

    // Every node has a penalty for moving it to another segment. We collect a set of movable nodes
    // iteratively by taking the node with the lowest penalty until the remaining nodes can no longer
    // satisfy the fair resource amount determined by the strategy.
    // In addition, the rest of the nodes are called aggressively movable if the current segment is not module-aware.
    // The intuition is that we should be able to compensate for a loss of such a node from one module by moving
    // a node from another module to the segment.
    THashMap<TSchedulingSegmentModule, TNodeWithMovePenaltyList> movableNodesPerModule;
    THashMap<TSchedulingSegmentModule, TNodeWithMovePenaltyList> aggressivelyMovableNodesPerModule;
    GetMovableNodes(
        context,
        &movableNodesPerModule,
        &aggressivelyMovableNodesPerModule);

    // First, we try to satisfy all module-aware segments, one module at a time.
    // During this phase we are allowed to use the nodes from |aggressivelyMovableNodesPerModule|
    // if |movableNodesPerModule| is exhausted.
    for (const auto& schedulingSegmentModule : Config_->GetModules()) {
        for (auto segment : TEnumTraits<ESchedulingSegment>::GetDomainValues()) {
            if (!IsModuleAwareSchedulingSegment(segment)) {
                continue;
            }

            auto& currentResourceAmount = context->CurrentResourceAmountPerSegment.At(segment).MutableAt(schedulingSegmentModule);
            auto fairResourceAmount = context->FairResourceAmountPerSegment.At(segment).GetOrDefaultAt(schedulingSegmentModule);

            // NB(eshcherbin): We heavily rely on the fact that we have two segments, so |movableNodesPerModule| only contains nodes from the oversatisfied segment.
            // Ideally, we should make the logic less generic and more GPU-specific, but this is unnecessary in the light of the upcoming new GPU scheduler.
            if (auto threshold = Config_->ModuleOversatisfactionThreshold;
                threshold && fairResourceAmount + *threshold < currentResourceAmount)
            {
                tryRebalanceSegment(
                    ESchedulingSegment::Default,
                    [&] { return fairResourceAmount + *threshold + ResourceAmountPrecision < currentResourceAmount; },
                    movableNodesPerModule[schedulingSegmentModule]);
            }

            auto isUnsatisfied = [&] { return currentResourceAmount + ResourceAmountPrecision < fairResourceAmount; };
            tryRebalanceSegment(segment, isUnsatisfied, movableNodesPerModule[schedulingSegmentModule]);
            tryRebalanceSegment(segment, isUnsatisfied, aggressivelyMovableNodesPerModule[schedulingSegmentModule]);
        }
    }

    TNodeWithMovePenaltyList movableNodes;
    for (const auto& [_, movableNodesAtModule] : movableNodesPerModule) {
        std::move(movableNodesAtModule.begin(), movableNodesAtModule.end(), std::back_inserter(movableNodes));
    }
    SortByPenalty(movableNodes);
    std::reverse(movableNodes.begin(), movableNodes.end());

    // Second, we try to satisfy all other segments using the remaining movable nodes.
    // Note that some segments might have become unsatisfied during the first phase
    // if we used any nodes from |aggressivelyMovableNodesPerModule|.
    for (auto segment : TEnumTraits<ESchedulingSegment>::GetDomainValues()) {
        if (IsModuleAwareSchedulingSegment(segment)) {
            continue;
        }

        auto& currentResourceAmount = context->CurrentResourceAmountPerSegment.At(segment).Mutable();
        auto fairResourceAmount = context->FairResourceAmountPerSegment.At(segment).GetOrDefault();
        auto isUnsatisfied = [&] { return currentResourceAmount + ResourceAmountPrecision < fairResourceAmount; };

        tryRebalanceSegment(segment, isUnsatisfied, movableNodes);
    }

    LogStructuredGpuEventFluently(EGpuSchedulingLogEventType::MovedNodes)
        .Item("nodes").BeginMap()
            .DoFor(context->MovedNodes, [&] (TFluentMap fluent, const TSetNodeSchedulingSegmentOptions& nodeOptions) {
                fluent
                    .Item("node_id").Value(nodeOptions.NodeId)
                    .Item("node_address").Value(nodeOptions.NodeAddress)
                    .Item("old_segment").Value(nodeOptions.OldSegment)
                    .Item("new_segment").Value(nodeOptions.NewSegment);
            })
        .EndMap();

    TSchedulingSegmentMap<bool> segmentUnsatisfied;
    TSchedulingSegmentMap<bool> segmentOversatisfied;
    bool imbalanced = !CheckSegmentBalance(context, &segmentUnsatisfied, &segmentOversatisfied);
    YT_TLOG_WARNING_IF(imbalanced, "Failed to satisfy all scheduling segments during rebalancing")
        .With("SegmentUnsatisfied", segmentUnsatisfied)
        .With("SegmentOversatisfied", segmentOversatisfied);

    YT_TLOG_DEBUG("Finished node scheduling segments rebalancing")
        .With("TotalMovedNodeCount", movedNodes.size())
        .With("AddedNodeCountPerSegment", addedNodeCountPerSegment)
        .With("RemovedNodeCountPerSegment", removedNodeCountPerSegment)
        .With("NewResourceAmountPerSegment", context->CurrentResourceAmountPerSegment)
        .With("TotalPenalty", totalPenalty);
}

void TSchedulingSegmentManager::GetMovableNodes(
    TUpdateSchedulingSegmentsContext* context,
    THashMap<TSchedulingSegmentModule, TNodeWithMovePenaltyList>* movableNodesPerModule,
    THashMap<TSchedulingSegmentModule, TNodeWithMovePenaltyList>* aggressivelyMovableNodesPerModule) const
{
    auto keyResource = GetSegmentBalancingKeyResource(Config_->Mode);
    TSchedulingSegmentMap<std::vector<TNodeId>> nodeIdsPerSegment;
    for (const auto& [nodeId, node] : context->NodeStates) {
        auto& nodeIds = nodeIdsPerSegment.At(node->SchedulingSegment);
        if (IsModuleAwareSchedulingSegment(node->SchedulingSegment)) {
            nodeIds.MutableAt(GetNodeModule(node)).push_back(nodeId);
        } else {
            nodeIds.Mutable().push_back(nodeId);
        }
    }

    auto collectMovableNodes = [&] (double currentResourceAmount, double fairResourceAmount, const std::vector<TNodeId>& nodeIds) {
        TNodeWithMovePenaltyList segmentNodes;
        segmentNodes.reserve(nodeIds.size());
        for (auto nodeId : nodeIds) {
            auto& node = GetOrCrash(context->NodeStates, nodeId);
            segmentNodes.push_back(TNodeWithMovePenalty{
                .Node = node,
                .MovePenalty = GetMovePenaltyForNode(node, Config_->Mode),
            });
        }

        SortByPenalty(segmentNodes);

        for (const auto& nodeWithMovePenalty : segmentNodes) {
            const auto& node = nodeWithMovePenalty.Node;
            if (node->SpecifiedSchedulingSegment) {
                continue;
            }

            const auto& schedulingSegmentModule = GetNodeModule(node);
            auto resourceAmountOnNode = GetNodeResourceLimit(node, keyResource);
            currentResourceAmount -= resourceAmountOnNode;
            if (currentResourceAmount + ResourceAmountPrecision > fairResourceAmount) {
                (*movableNodesPerModule)[schedulingSegmentModule].push_back(nodeWithMovePenalty);
            } else if (!IsModuleAwareSchedulingSegment(node->SchedulingSegment)) {
                (*aggressivelyMovableNodesPerModule)[schedulingSegmentModule].push_back(nodeWithMovePenalty);
            }
        }
    };

    for (auto segment : TEnumTraits<ESchedulingSegment>::GetDomainValues()) {
        const auto& currentResourceAmount = context->CurrentResourceAmountPerSegment.At(segment);
        const auto& fairResourceAmount = context->FairResourceAmountPerSegment.At(segment);
        const auto& nodeIds = nodeIdsPerSegment.At(segment);
        if (IsModuleAwareSchedulingSegment(segment)) {
            for (const auto& schedulingSegmentModule : Config_->GetModules()) {
                collectMovableNodes(
                    currentResourceAmount.GetOrDefaultAt(schedulingSegmentModule),
                    fairResourceAmount.GetOrDefaultAt(schedulingSegmentModule),
                    nodeIds.GetOrDefaultAt(schedulingSegmentModule));
            }
        } else {
            collectMovableNodes(
                currentResourceAmount.GetOrDefault(),
                fairResourceAmount.GetOrDefault(),
                nodeIds.GetOrDefault());
        }
    }

    auto sortAndReverseMovableNodes = [&] (auto& movableNodes) {
        for (const auto& schedulingSegmentModule : Config_->GetModules()) {
            SortByPenalty(movableNodes[schedulingSegmentModule]);
            std::reverse(movableNodes[schedulingSegmentModule].begin(), movableNodes[schedulingSegmentModule].end());
        }
    };
    sortAndReverseMovableNodes(*movableNodesPerModule);
    sortAndReverseMovableNodes(*aggressivelyMovableNodesPerModule);

    if (Config_->EnableDetailedLogs) {
        auto collectMovableNodeIndices = [&] (const THashMap<TSchedulingSegmentModule, TNodeWithMovePenaltyList>& nodesPerModule) {
            THashMap<TNodeId, int> nodeIdToIndex;
            for (const auto& [module, movableNodes] : nodesPerModule) {
                for (int reverseIndex = 0; reverseIndex < std::ssize(movableNodes); ++reverseIndex) {
                    auto nodeId = movableNodes[reverseIndex].Node->Descriptor->Id;
                    int index = std::ssize(movableNodes) - 1 - reverseIndex;
                    nodeIdToIndex[nodeId] = index;
                }
            }

            return nodeIdToIndex;
        };

        auto movableNodeIdToIndex = collectMovableNodeIndices(*movableNodesPerModule);
        auto getNodeMovableIndex = [&] (TNodeId nodeId) {
            if (auto it = movableNodeIdToIndex.find(nodeId); it != movableNodeIdToIndex.end()) {
                return it->second;
            }
            return -1;
        };

        auto aggressivelyMovableNodeIdToIndex = collectMovableNodeIndices(*aggressivelyMovableNodesPerModule);
        auto getNodeAggressivelyMovableIndex = [&] (TNodeId nodeId) {
            if (auto it = aggressivelyMovableNodeIdToIndex.find(nodeId); it != aggressivelyMovableNodeIdToIndex.end()) {
                return it->second;
            }
            return -1;
        };

        // For better node log order.
        using TNodeLogOrderKey = std::tuple<ESchedulingSegment, TSchedulingSegmentModule, TNodeMovePenalty, int, int>;
        auto getNodeLogOrderKey = [&] (TNodeId nodeId) {
            const auto& node = GetOrCrash(context->NodeStates, nodeId);
            return TNodeLogOrderKey{
                node->SchedulingSegment,
                GetNodeModule(node),
                GetMovePenaltyForNode(node, Config_->Mode),
                getNodeMovableIndex(nodeId),
                getNodeAggressivelyMovableIndex(nodeId),
            };
        };

        auto sortedNodeIds = GetKeys(context->NodeStates);
        SortBy(sortedNodeIds, getNodeLogOrderKey);

        for (auto nodeId : sortedNodeIds) {
            const auto& node = GetOrCrash(context->NodeStates, nodeId);

            YT_TLOG_DEBUG("Considering node for scheduling segment rebalancing")
                .With("NodeId", nodeId)
                .With("Address", NNodeTrackerClient::GetDefaultAddress(node->Descriptor->Addresses))
                .With("Segment", node->SchedulingSegment)
                .With("SpecifiedSegment", node->SpecifiedSchedulingSegment)
                .With("Module", GetNodeModule(node))
                .With("MovePenalty", GetMovePenaltyForNode(node, Config_->Mode))
                .With("RunningAllocationIds", GetKeys(node->RunningAllocations))
                .With("RunningAllocationStatistics", node->RunningAllocationStatistics)
                .With("LastRunningAllocationStatisticsUpdateTime", CpuInstantToInstant(node->LastRunningAllocationStatisticsUpdateTime.value_or(0)))
                .With("MovableNodeIndex", getNodeMovableIndex(nodeId))
                .With("AggressivelyMovableNodeIndex", getNodeAggressivelyMovableIndex(nodeId));
        }
    }
}

const TSchedulingSegmentModule& TSchedulingSegmentManager::GetNodeModule(const TNodeStatePtr& node) const
{
    YT_ASSERT(node->Descriptor);

    return GetNodeModule(node->Descriptor, Config_->ModuleType);
}

void TSchedulingSegmentManager::SetNodeSegment(
    const TNodeStatePtr& node,
    ESchedulingSegment segment,
    TUpdateSchedulingSegmentsContext* context) const
{
    if (node->SchedulingSegment == segment) {
        return;
    }

    context->MovedNodes.push_back(TSetNodeSchedulingSegmentOptions{
        .NodeId = node->Descriptor->Id,
        .NodeAddress = NNodeTrackerClient::GetDefaultAddress(node->Descriptor->Addresses),
        .OldSegment = node->SchedulingSegment,
        .NewSegment = segment,
        .NodeRegistrationId = node->RegistrationId,
    });
    node->SchedulingSegment = segment;
}

void TSchedulingSegmentManager::LogAndProfileSegments(const TUpdateSchedulingSegmentsContext* context) const
{
    auto mode = Config_->Mode;
    bool segmentedSchedulingEnabled = mode != ESegmentedSchedulingMode::Disabled;
    if (segmentedSchedulingEnabled) {
        YT_TLOG_DEBUG("Scheduling segments state in tree")
            .With("Mode", mode)
            .With("Modules", Config_->GetModules())
            .With("KeyResource", GetSegmentBalancingKeyResource(mode))
            .With("FairSharePerSegment", context->FairSharePerSegment)
            .With("TotalKeyResourceLimit", context->NodesTotalKeyResourceLimit)
            .With("TotalCapacityPerModule", context->TotalCapacityPerModule)
            .With("RemainingCapacityPerModule", context->RemainingCapacityPerModule)
            .With("FairResourceAmountPerSegment", context->FairResourceAmountPerSegment)
            .With("CurrentResourceAmountPerSegment", context->CurrentResourceAmountPerSegment);

        YT_VERIFY(context->SerializedSchedulingSegmentsInfo);
        LogStructuredGpuEventFluently(EGpuSchedulingLogEventType::SchedulingSegmentsInfo)
            .Items(context->SerializedSchedulingSegmentsInfo);
    } else {
        YT_TLOG_DEBUG("Segmented scheduling is disabled in tree, skipping");
    }

    TSensorBuffer sensorBuffer;
    if (segmentedSchedulingEnabled) {
        for (auto segment : TEnumTraits<ESchedulingSegment>::GetDomainValues()) {
            auto profileResourceAmountPerSegment = [&] (const std::string& sensorName, const TSegmentToResourceAmount& resourceAmountMap) {
                const auto& valueAtSegment = resourceAmountMap.At(segment);
                if (IsModuleAwareSchedulingSegment(segment)) {
                    for (const auto& schedulingSegmentModule : Config_->GetModules()) {
                        TWithTagGuard guard(&sensorBuffer, "module", ToString(schedulingSegmentModule));
                        sensorBuffer.AddGauge(sensorName, valueAtSegment.GetOrDefaultAt(schedulingSegmentModule));
                    }
                } else {
                    sensorBuffer.AddGauge(sensorName, valueAtSegment.GetOrDefault());
                }
            };

            TWithTagGuard guard(&sensorBuffer, "segment", FormatEnum(segment));
            profileResourceAmountPerSegment("/fair_resource_amount", context->FairResourceAmountPerSegment);
            profileResourceAmountPerSegment("/current_resource_amount", context->CurrentResourceAmountPerSegment);
        }
    } else {
        for (auto segment : TEnumTraits<ESchedulingSegment>::GetDomainValues()) {
            TWithTagGuard guard(&sensorBuffer, "segment", FormatEnum(segment));
            if (IsModuleAwareSchedulingSegment(segment)) {
                guard.AddTag("module", ToString(NullModule));
            }

            sensorBuffer.AddGauge("/fair_resource_amount", 0.0);
            sensorBuffer.AddGauge("/current_resource_amount", 0.0);
        }
    }

    for (const auto& schedulingSegmentModule : Config_->GetModules()) {
        auto it = context->TotalCapacityPerModule.find(schedulingSegmentModule);
        auto moduleCapacity = it != context->TotalCapacityPerModule.end() ? it->second : 0.0;

        TWithTagGuard guard(&sensorBuffer, "module", ToString(schedulingSegmentModule));
        sensorBuffer.AddGauge("/module_capacity", moduleCapacity);
    }

    SensorProducer_->Update(std::move(sensorBuffer));
}

TYsonString TSchedulingSegmentManager::GetSerializedSchedulingSegmentsInfo(const TUpdateSchedulingSegmentsContext* context) const
{
    auto fluent = BuildYsonStringFluently<EYsonType::MapFragment>()
        .Item("mode").Value(Config_->Mode);

    if (Config_->Mode != ESegmentedSchedulingMode::Disabled) {
        fluent
            .Item("operations").DoMapFor(context->OperationStates, [this] (TFluentMap fluent, const auto& item) {
                const auto& [operationId, operationState] = item;
                fluent
                    .Do(std::bind(&TSchedulingSegmentManager::BuildGpuOperationInfo, this, operationId, operationState, std::placeholders::_1));
            })
            .Item("nodes").DoMapFor(context->NodeStates, [this] (TFluentMap fluent, const auto& item) {
                const auto& [_, nodeState] = item;
                fluent
                    .Do(std::bind(&TSchedulingSegmentManager::BuildGpuNodeInfo, this, nodeState, std::placeholders::_1));
            })
            .Item("scheduling_segment_modules").Value(Config_->GetModules())
            .Item("fair_share_per_segment").Value(context->FairSharePerSegment)
            .Item("nodes_total_key_resource_limit").Value(context->NodesTotalKeyResourceLimit)
            .Item("fair_resource_amount_per_segment").Value(context->FairResourceAmountPerSegment)
            .Item("current_resource_amount_per_segment").Value(context->CurrentResourceAmountPerSegment)
            .Item("remaining_capacity_per_module").Value(context->RemainingCapacityPerModule)
            .Item("total_capacity_per_module").Value(context->TotalCapacityPerModule);
    }

    return fluent.Finish();
}

TOneShotFluentLogEvent TSchedulingSegmentManager::LogStructuredGpuEventFluently(EGpuSchedulingLogEventType eventType) const
{
    return NLogging::LogStructuredEventFluently(SchedulerGpuEventLogger(), NLogging::ELogLevel::Info)
        .Item("timestamp").Value(TInstant::Now())
        .Item("event_type").Value(eventType)
        .Item("policy_kind").Value(EPolicyKind::Classic)
        .Item(EventLogPoolTreeKey).Value(TreeId_);
}

void TSchedulingSegmentManager::BuildGpuOperationInfo(
    TOperationId operationId,
    const TOperationStatePtr& operationState,
    TFluentMap fluent) const
{
    fluent
        .Item(ToString(operationId)).BeginMap()
            .Item("scheduling_segment").Value(operationState->SchedulingSegment)
            .Item("scheduling_segment_module").Value(operationState->SchedulingSegmentModule)
            .Item("specified_scheduling_segment_modules").Value(operationState->SpecifiedSchedulingSegmentModules)
            .Item("gang").Value(operationState->IsGang)
            .Item("failing_to_assign_to_module_since").Value(operationState->FailingToAssignToModuleSince)
            .Item("failing_to_schedule_at_module_since").Value(operationState->FailingToScheduleAtModuleSince)
            .Item("aggregated_initial_min_needed_resources").Value(operationState->AggregatedInitialMinNeededResources)
        .EndMap();
}

void TSchedulingSegmentManager::BuildGpuNodeInfo(
    const TNodeStatePtr& nodeState,
    TFluentMap fluent) const
{
    if (!nodeState->Descriptor) {
        return;
    }

    fluent
        .Item(NNodeTrackerClient::GetDefaultAddress(nodeState->Descriptor->Addresses)).BeginMap()
            .Item("id").Value(nodeState->Descriptor->Id)
            .Item("scheduling_segment").Value(nodeState->SchedulingSegment)
            .Item("specified_scheduling_segment").Value(nodeState->SpecifiedSchedulingSegment)
            .Item("scheduling_segment_module").Value(GetNodeModule(nodeState))
            .Item("resource_usage").Value(nodeState->Descriptor->ResourceUsage)
            .Item("resource_limits").Value(nodeState->Descriptor->ResourceLimits)
            .Item("disk_resources").Value(nodeState->Descriptor->DiskResources)
            .Item("online").Value(nodeState->Descriptor->Online)
            .Item("running_allocations").Value(nodeState->RunningAllocations)
            .Item("running_allocation_statistics").Value(nodeState->RunningAllocationStatistics)
        .EndMap();
}

void TSchedulingSegmentManager::BuildPersistentState(TUpdateSchedulingSegmentsContext* context) const
{
    context->PersistentState = New<TPersistentSchedulingSegmentsState>();

    for (auto [nodeId, node] : context->NodeStates) {
        if (node->SchedulingSegment == ESchedulingSegment::Default) {
            continue;
        }

        EmplaceOrCrash(
            context->PersistentState->NodeStates,
            nodeId,
            TPersistentNodeSchedulingSegmentState{
                .Segment = node->SchedulingSegment,
                .Address = NNodeTrackerClient::GetDefaultAddress(node->Descriptor->Addresses),
            });
    }

    for (const auto& [operationId, operationState] : context->OperationStates) {
        if (operationState->SchedulingSegmentModule) {
            EmplaceOrCrash(
                context->PersistentState->OperationStates,
                operationId,
                TPersistentOperationSchedulingSegmentState{
                    .Module = operationState->SchedulingSegmentModule,
                });
            }
        }
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NScheduler::NStrategy::NPolicy
