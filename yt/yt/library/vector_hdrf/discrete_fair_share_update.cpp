#include "discrete_fair_share_update.h"

#include <yt/yt/core/misc/heap.h>

#include <algorithm>
#include <cmath>
#include <functional>
#include <tuple>
#include <utility>

namespace NYT::NVectorHdrf {

////////////////////////////////////////////////////////////////////////////////

TDiscreteFairShareUpdateExecutor::TDiscreteFairShareUpdateExecutor(
    TRootElementPtr rootElement,
    const TResourceVector& adaptiveEpsilon)
    : RootElement_(std::move(rootElement))
    , AdaptiveEpsilon_(adaptiveEpsilon)
{ }

void TDiscreteFairShareUpdateExecutor::Initialize()
{
    InitializeDiscreteFairShare(RootElement_.Get());
    GlobalRemainder_ = RootElement_->Attributes().LimitsShare - RootElement_->CurrentDiscreteFairShare_;
}

void TDiscreteFairShareUpdateExecutor::Run()
{
    RedistributeDiscreteFairShare(RootElement_.Get());
    WriteDiscreteFairShare();
}

void TDiscreteFairShareUpdateExecutor::InitializeDiscreteFairShare(TElement* element)
{
    element->Attributes().ContinuousFairShare = element->Attributes().FairShare.Total;

    if (element->IsOperation()) {
        InitializeDiscreteFairShareAtOperation(element->AsOperation());
    } else {
        InitializeDiscreteFairShareAtCompositeElement(element->AsCompositeElement());
    }
}

void TDiscreteFairShareUpdateExecutor::InitializeDiscreteFairShareAtCompositeElement(TCompositeElement* element)
{
    for (int childIndex = 0; childIndex < element->GetChildCount(); ++childIndex) {
        auto* child = element->GetChild(childIndex);
        InitializeDiscreteFairShare(child);

        element->CurrentDiscreteFairShare_ += child->CurrentDiscreteFairShare_;
        element->MinDiscreteStepShare_ = TResourceVector::Min(
            element->MinDiscreteStepShare_,
            child->MinDiscreteStepShare_);
        element->MaxDiscreteStepShare_ = TResourceVector::Max(
            element->MaxDiscreteStepShare_,
            child->MaxDiscreteStepShare_);
    }
}

void TDiscreteFairShareUpdateExecutor::InitializeDiscreteFairShareAtOperation(TOperationElement* operation)
{
    const auto& attributes = operation->Attributes();
    if (!operation->DiscreteDemand_) {
        operation->CurrentDiscreteFairShare_ = attributes.ContinuousFairShare;
        return;
    }

    auto& discreteDemand = operation->DiscreteDemand_;
    operation->CurrentDiscreteFairShare_ = discreteDemand->ConsumeFittingShare(
        attributes.ContinuousFairShare,
        TResourceVector::Epsilon());
    operation->DiscreteRemainder_ = attributes.ContinuousFairShare - operation->CurrentDiscreteFairShare_;

    UpdateOperationCandidate(operation);
    std::tie(operation->MinDiscreteStepShare_, operation->MaxDiscreteStepShare_) =
        discreteDemand->ComputeStepShareBounds();
}

void TDiscreteFairShareUpdateExecutor::RedistributeDiscreteFairShare(TCompositeElement* element)
{
    const auto roundedShare = element->CurrentDiscreteFairShare_;

    TResourceVector currentFairShare;
    TResourceVector remainder;
    for (int childIndex = 0; childIndex < element->GetChildCount(); ++childIndex) {
        auto* child = element->GetChild(childIndex);
        if (child->IsOperation()) {
            child->LocallyDistributedFairShare_ = child->CurrentDiscreteFairShare_;
        } else {
            RedistributeDiscreteFairShare(child->AsCompositeElement());
        }

        currentFairShare += child->CurrentDiscreteFairShare_;
        remainder += child->DiscreteRemainder_;
    }

    element->CurrentDiscreteFairShare_ = currentFairShare;
    // Only the root can spend capacity left unused by the continuous pass.
    element->DiscreteRemainder_ = element == RootElement_.Get() ? GlobalRemainder_ : remainder;

    BuildDiscreteCandidateHeap(element);
    RunDiscreteRound(element);

    auto localGuaranteeShare = TResourceVector::Min(
        element->CurrentDiscreteFairShare_,
        element->Attributes().GetGuaranteeShare());
    element->LocallyDistributedFairShare_ = TResourceVector::Max(roundedShare, localGuaranteeShare);
}

void TDiscreteFairShareUpdateExecutor::RunDiscreteRound(TCompositeElement* element)
{
    auto& remaining = element->DiscreteRemainder_;
    TRoundContext roundContext{.DistributionRoot = element};
    FilterDiscreteCandidatesForRound(
        element,
        GlobalRemainder_ + AdaptiveEpsilon_,
        remaining + AdaptiveEpsilon_,
        &roundContext);

    while (auto* operation = element->BestDiscreteCandidate_) {
        if (!DominatesIgnoringZeros(remaining + AdaptiveEpsilon_, element->MinDiscreteStepShare_)) {
            break;
        }

        const auto& demand = operation->DiscreteDemand();

        YT_VERIFY(demand);

        const auto& step = demand->GetBestStep();
        if (!step.IsWithinBudget(GlobalRemainder_, AdaptiveEpsilon_) ||
            !IsDiscreteStepWithinPoolLimits(operation, roundContext))
        {
            DiscardDiscreteStep(operation, &roundContext);
            continue;
        }

        if (!step.IsWithinBudget(remaining, AdaptiveEpsilon_)) {
            SkipDiscreteStep(operation, &roundContext);
            continue;
        }

        auto stepShare = ConsumeDiscreteStep(operation, &roundContext);
        remaining -= stepShare;
        GlobalRemainder_ -= stepShare;
    }

    if (element != RootElement_.Get()) {
        RestoreSkippedDiscreteCandidates(element, &roundContext, /*checkGlobalSubtree*/ false);
    }
}

TResourceVector TDiscreteFairShareUpdateExecutor::GetRemainingLimitBudget(const TCompositeElement* element) const
{
    return (element->Attributes().LimitsShare - element->CurrentDiscreteFairShare_) + AdaptiveEpsilon_;
}

bool TDiscreteFairShareUpdateExecutor::FilterDiscreteCandidatesForRound(
    TElement* element,
    const TResourceVector& inheritedLimitBudget,
    const TResourceVector& roundBudget,
    TRoundContext* roundContext)
{
    if (!element->BestDiscreteCandidate_) {
        return false;
    }

    if (element->IsOperation()) {
        return FilterDiscreteStepsByBudget(element->AsOperation(), inheritedLimitBudget);
    }

    auto* composite = element->AsCompositeElement();
    auto limitBudget = TResourceVector::Min(inheritedLimitBudget, GetRemainingLimitBudget(composite));
    if (composite->IsLeaf_ && DominatesIgnoringZeros(limitBudget, element->MaxDiscreteStepShare_)) {
        return false;
    }

    auto* previousCandidate = element->BestDiscreteCandidate_;
    bool previousBestStepChanged = false;

    std::vector<TElement*> changedChildren;
    bool rebuildHeap = false;
    bool checkChildPoolSizes = !composite->IsLeaf_ &&
        DominatesIgnoringZeros(roundBudget, element->MinDiscreteStepShare_) &&
        !DominatesIgnoringZeros(roundBudget, element->MaxDiscreteStepShare_);

    for (int childIndex = 0; childIndex < composite->GetChildCount(); ++childIndex) {
        auto* child = composite->GetChild(childIndex);
        bool changed = FilterDiscreteCandidatesForRound(child, limitBudget, roundBudget, roundContext);

        if (checkChildPoolSizes && !child->IsOperation()) {
            if (child->BestDiscreteCandidate_ &&
                !DominatesIgnoringZeros(roundBudget, child->MinDiscreteStepShare_))
            {
                child->BestDiscreteCandidate_ = nullptr;
                roundContext->Skipped.insert(child);
                roundContext->AffectedChildren[composite].insert(child);
                changed = true;
            } else if (roundContext->AffectedChildren.contains(child)) {
                roundContext->AffectedChildren[composite].insert(child);
            }
        }

        if (!changed) {
            continue;
        }

        if (previousCandidate && child->BestDiscreteCandidate_ == previousCandidate) {
            previousBestStepChanged = true;
        }

        changedChildren.push_back(child);
        rebuildHeap = rebuildHeap || ShouldRebuildDiscreteCandidateHeap(composite, changedChildren);
        if (!rebuildHeap) {
            UpdateDiscreteCandidate(composite, child);
        }
    }

    if (rebuildHeap) {
        RebuildDiscreteCandidateHeap(composite, changedChildren);
    }

    return previousCandidate != element->BestDiscreteCandidate_ || previousBestStepChanged;
}

void TDiscreteFairShareUpdateExecutor::UpdateOperationCandidate(TOperationElement* operation)
{
    const auto& demand = operation->DiscreteDemand();
    operation->BestDiscreteCandidate_ = demand && demand->HasBestStep() ? operation : nullptr;
}

TDiscreteCandidatePriority TDiscreteFairShareUpdateExecutor::ComputeDiscreteCandidatePriority(
    const TOperationElement* operation) const
{
    const auto& demand = operation->DiscreteDemand();

    YT_VERIFY(demand);

    return {
        .UsageShareDeficit = MaxComponent(TResourceVector::Max(
            operation->Attributes().UsageShare - operation->CurrentDiscreteFairShare_,
            TResourceVector::Zero())),
        .DominantStepShare = MaxComponent(demand->GetBestStep().Resources),
    };
}

bool TDiscreteFairShareUpdateExecutor::IsBetterDiscreteCandidateInFairShareLeaf(
    const TOperationElement* lhs,
    const TOperationElement* rhs) const
{
    auto lhsPriority = ComputeDiscreteCandidatePriority(lhs);
    auto rhsPriority = ComputeDiscreteCandidatePriority(rhs);
    if (lhsPriority != rhsPriority) {
        return lhsPriority > rhsPriority;
    }

    auto lhsStartTime = lhs->GetOperationStartTime();
    auto rhsStartTime = rhs->GetOperationStartTime();
    if (lhsStartTime != rhsStartTime) {
        return lhsStartTime < rhsStartTime;
    }

    return lhs->GetId() < rhs->GetId();
}

bool TDiscreteFairShareUpdateExecutor::IsBetterDiscreteCandidateInFifoLeaf(
    const TOperationElement* lhs,
    const TOperationElement* rhs) const
{
    // TODO(yaishenka): Revisit usage priority versus FIFO order. Fluctuating resources
    // may cause fair share to alternate between an earlier waiting gang and a later running gang.
    const auto& lhsFifoIndex = lhs->Attributes().FifoIndex;
    const auto& rhsFifoIndex = rhs->Attributes().FifoIndex;

    YT_VERIFY(lhsFifoIndex && rhsFifoIndex);

    return *lhsFifoIndex < *rhsFifoIndex;
}

double TDiscreteFairShareUpdateExecutor::ComputeDiscreteCandidateGuaranteeDeficit(
    const TOperationElement* operation) const
{
    const auto* parent = operation->GetParentElement();
    if (!parent->IsLeaf_) {
        return 0.0;
    }

    const auto& demand = operation->DiscreteDemand();

    YT_VERIFY(demand);

    const auto& step = demand->GetBestStep();
    auto guarantee = parent->Attributes().GetGuaranteeShare();
    double deficit = 0.0;
    #define XX(name, Name) { \
        double guaranteeShare = guarantee[EJobResourceType::Name]; \
        if (guaranteeShare > 0.0 && step.Resources[EJobResourceType::Name] > 0.0) { \
            deficit = std::max( \
                deficit, \
                (guaranteeShare - parent->CurrentDiscreteFairShare_[EJobResourceType::Name]) / guaranteeShare); \
        } \
    }
    ITERATE_JOB_RESOURCES(XX)
    #undef XX
    // Round each key independently so the heap comparator keeps a strict weak ordering.
    return std::round(deficit / Epsilon) * Epsilon;
}

bool TDiscreteFairShareUpdateExecutor::IsBetterDiscreteCandidateInCompositePool(
    const TOperationElement* lhs,
    const TOperationElement* rhs) const
{
    double lhsDeficit = ComputeDiscreteCandidateGuaranteeDeficit(lhs);
    double rhsDeficit = ComputeDiscreteCandidateGuaranteeDeficit(rhs);
    if (lhsDeficit != rhsDeficit) {
        return lhsDeficit > rhsDeficit;
    }

    return IsBetterDiscreteCandidateInFairShareLeaf(lhs, rhs);
}

bool TDiscreteFairShareUpdateExecutor::IsBetterDiscreteChild(
    const TCompositeElement* parent,
    const TElement* lhs,
    const TElement* rhs) const
{
    const auto* lhsCandidate = lhs->BestDiscreteCandidate_;
    const auto* rhsCandidate = rhs->BestDiscreteCandidate_;
    if (!parent->IsLeaf_) {
        return IsBetterDiscreteCandidateInCompositePool(lhsCandidate, rhsCandidate);
    }

    if (parent->GetMode() == ESchedulingMode::Fifo) {
        return IsBetterDiscreteCandidateInFifoLeaf(lhsCandidate, rhsCandidate);
    }

    return IsBetterDiscreteCandidateInFairShareLeaf(lhsCandidate, rhsCandidate);
}

auto TDiscreteFairShareUpdateExecutor::MakeDiscreteCandidateComparer(
    const TCompositeElement* element) const
{
    return std::bind_front(
        &TDiscreteFairShareUpdateExecutor::IsBetterDiscreteChild,
        this,
        element);
}

auto TDiscreteFairShareUpdateExecutor::MakeDiscreteHeapIndexUpdater(TCompositeElement* element)
{
    return [element] (const int index) {
        element->DiscreteCandidateHeap_[index]->DiscreteHeapIndex_ = index;
    };
}

void TDiscreteFairShareUpdateExecutor::HeapifyDiscreteCandidates(TCompositeElement* element)
{
    auto& heap = element->DiscreteCandidateHeap_;
    auto isBetter = MakeDiscreteCandidateComparer(element);
    auto onAssign = MakeDiscreteHeapIndexUpdater(element);

    MakeHeap(heap.begin(), heap.end(), isBetter, onAssign);

    element->BestDiscreteCandidate_ = heap.empty()
        ? nullptr
        : heap.front()->BestDiscreteCandidate_;
}

void TDiscreteFairShareUpdateExecutor::BuildDiscreteCandidateHeap(TCompositeElement* element)
{
    auto& heap = element->DiscreteCandidateHeap_;
    for (int childIndex = 0; childIndex < element->GetChildCount(); ++childIndex) {
        auto* child = element->GetChild(childIndex);
        if (child->BestDiscreteCandidate_) {
            child->DiscreteHeapIndex_ = std::ssize(heap);
            heap.push_back(child);
        }
    }

    HeapifyDiscreteCandidates(element);
}

void TDiscreteFairShareUpdateExecutor::UpdateDiscreteCandidate(
    TCompositeElement* element,
    TElement* child)
{
    auto& heap = element->DiscreteCandidateHeap_;
    auto isBetter = MakeDiscreteCandidateComparer(element);
    auto onAssign = MakeDiscreteHeapIndexUpdater(element);

    if (child->BestDiscreteCandidate_) {
        if (child->DiscreteHeapIndex_) {
            auto childIt = heap.begin() + *child->DiscreteHeapIndex_;
            AdjustHeapItem(heap.begin(), heap.end(), childIt, isBetter, onAssign);
        } else {
            child->DiscreteHeapIndex_ = std::ssize(heap);
            heap.push_back(child);
            AdjustHeapBack(heap.begin(), heap.end(), isBetter, onAssign);
        }
    } else if (child->DiscreteHeapIndex_) {
        auto childIt = heap.begin() + *child->DiscreteHeapIndex_;
        ExtractHeap(heap.begin(), heap.end(), childIt, isBetter, onAssign);
        heap.pop_back();
        child->DiscreteHeapIndex_.reset();
    }

    element->BestDiscreteCandidate_ = heap.empty()
        ? nullptr
        : heap.front()->BestDiscreteCandidate_;
}

void TDiscreteFairShareUpdateExecutor::UpdateDiscreteCandidatePath(
    TOperationElement* operation,
    TRoundContext* roundContext,
    const std::optional<TResourceVector>& currentShareDelta)
{
    UpdateOperationCandidate(operation);

    TElement* element = operation;
    bool registerPath = roundContext->Skipped.contains(element);
    if (currentShareDelta) {
        element->CurrentDiscreteFairShare_ += *currentShareDelta;
    }

    while (element != roundContext->DistributionRoot) {
        auto* parent = element->GetParentElement();

        YT_VERIFY(parent);

        if (currentShareDelta) {
            parent->CurrentDiscreteFairShare_ += *currentShareDelta;
        }

        if (registerPath) {
            registerPath = roundContext->AffectedChildren[parent].insert(element).second;
        }

        UpdateDiscreteCandidate(parent, element);
        element = parent;
    }
}

bool TDiscreteFairShareUpdateExecutor::IsDiscreteStepWithinPoolLimits(
    const TOperationElement* operation,
    const TRoundContext& roundContext) const
{
    const auto& demand = operation->DiscreteDemand();

    YT_VERIFY(demand);

    const auto& step = demand->GetBestStep();
    const auto* element = operation->GetParentElement();
    while (element != roundContext.DistributionRoot) {
        YT_VERIFY(element);

        if (!DominatesIgnoringZeros(GetRemainingLimitBudget(element), step.Resources)) {
            return false;
        }

        element = element->GetParentElement();
    }

    return DominatesIgnoringZeros(GetRemainingLimitBudget(roundContext.DistributionRoot), step.Resources);
}

TResourceVector TDiscreteFairShareUpdateExecutor::ConsumeDiscreteStep(
    TOperationElement* operation,
    TRoundContext* roundContext)
{
    auto& demand = operation->DiscreteDemand_;

    YT_VERIFY(demand);

    auto stepShare = demand->ConsumeBestStep();
    UpdateDiscreteCandidatePath(operation, roundContext, stepShare);

    return stepShare;
}

void TDiscreteFairShareUpdateExecutor::SkipDiscreteStep(
    TOperationElement* operation,
    TRoundContext* roundContext)
{
    auto& demand = operation->DiscreteDemand_;

    YT_VERIFY(demand);

    roundContext->Skipped.insert(operation);
    demand->SkipBestStep();
    UpdateDiscreteCandidatePath(operation, roundContext);
}

void TDiscreteFairShareUpdateExecutor::DiscardDiscreteStep(
    TOperationElement* operation,
    TRoundContext* roundContext)
{
    auto& demand = operation->DiscreteDemand_;

    YT_VERIFY(demand);

    demand->DiscardBestStep();
    UpdateDiscreteCandidatePath(operation, roundContext);
}

bool TDiscreteFairShareUpdateExecutor::FilterDiscreteStepsByBudget(
    TOperationElement* operation,
    const TResourceVector& budget)
{
    auto& demand = operation->DiscreteDemand_;
    if (!demand) {
        return false;
    }

    bool changed = demand->FilterAndRestoreSteps(budget);
    UpdateOperationCandidate(operation);
    return changed;
}

bool TDiscreteFairShareUpdateExecutor::RestoreSkippedDiscreteCandidatesAtOperation(TOperationElement* operation)
{
    return FilterDiscreteStepsByBudget(operation, GlobalRemainder_ + AdaptiveEpsilon_);
}

bool TDiscreteFairShareUpdateExecutor::RestoreSkippedDiscreteCandidates(
    TElement* element,
    TRoundContext* roundContext,
    bool checkGlobalSubtree)
{
    if (element->IsOperation()) {
        bool changed = RestoreSkippedDiscreteCandidatesAtOperation(element->AsOperation());
        roundContext->Skipped.erase(element);
        return changed;
    }

    auto* composite = element->AsCompositeElement();
    auto* previousCandidate = element->BestDiscreteCandidate_;
    bool previousBestStepChanged = false;

    checkGlobalSubtree = checkGlobalSubtree || roundContext->Skipped.contains(element);
    if (checkGlobalSubtree && DominatesIgnoringZeros(
        GlobalRemainder_ + AdaptiveEpsilon_,
        element->MaxDiscreteStepShare_))
    {
        checkGlobalSubtree = false;
    }

    auto childrenToRestore = CollectDiscreteChildrenToRestore(
        composite,
        *roundContext,
        checkGlobalSubtree);
    bool rebuildHeap = ShouldRebuildDiscreteCandidateHeap(composite, childrenToRestore);

    for (auto* child : childrenToRestore) {
        bool changed = RestoreSkippedDiscreteCandidates(
            child,
            roundContext,
            checkGlobalSubtree);
        if (!changed) {
            continue;
        }

        if (previousCandidate && child->BestDiscreteCandidate_ == previousCandidate) {
            previousBestStepChanged = true;
        }

        if (!rebuildHeap) {
            UpdateDiscreteCandidate(composite, child);
        }
    }

    if (rebuildHeap) {
        RebuildDiscreteCandidateHeap(composite, childrenToRestore);
    }

    const auto& heap = composite->DiscreteCandidateHeap_;
    element->BestDiscreteCandidate_ = heap.empty() ? nullptr : heap.front()->BestDiscreteCandidate_;
    roundContext->Skipped.erase(element);
    roundContext->AffectedChildren.erase(element);

    return previousCandidate != element->BestDiscreteCandidate_ || previousBestStepChanged;
}

std::vector<TElement*> TDiscreteFairShareUpdateExecutor::CollectDiscreteChildrenToRestore(
    TCompositeElement* element,
    const TRoundContext& roundContext,
    const bool includeHeapChildren) const
{
    std::vector<TElement*> children;
    auto it = roundContext.AffectedChildren.find(element);
    bool hasAffectedChildren = it != roundContext.AffectedChildren.end();
    if (hasAffectedChildren) {
        children.assign(it->second.begin(), it->second.end());
    }

    if (includeHeapChildren) {
        for (auto* child : element->DiscreteCandidateHeap_) {
            if (!hasAffectedChildren || !it->second.contains(child)) {
                children.push_back(child);
            }
        }
    }

    return children;
}

// Compare k point updates (~k * (1 + log2(d + 1))) with one linear rebuild (~d).
// k is the number of children to restore; d = current heap size + k is an upper bound
// that avoids another pass over the children.
bool TDiscreteFairShareUpdateExecutor::ShouldRebuildDiscreteCandidateHeap(
    const TCompositeElement* element,
    const std::vector<TElement*>& childrenToRestore) const
{
    int maxHeapSize = std::ssize(element->DiscreteCandidateHeap_) + std::ssize(childrenToRestore);
    double pointUpdateCost = std::ssize(childrenToRestore) * (1.0 + std::log2(maxHeapSize + 1.0));
    return pointUpdateCost > maxHeapSize;
}

void TDiscreteFairShareUpdateExecutor::RebuildDiscreteCandidateHeap(
    TCompositeElement* element,
    const std::vector<TElement*>& childrenToRestore)
{
    auto& heap = element->DiscreteCandidateHeap_;
    int newHeapSize = 0;
    for (auto* child : heap) {
        if (!child->BestDiscreteCandidate_) {
            child->DiscreteHeapIndex_.reset();
            continue;
        }

        heap[newHeapSize] = child;
        child->DiscreteHeapIndex_ = newHeapSize;
        ++newHeapSize;
    }

    heap.resize(newHeapSize);

    for (auto* child : childrenToRestore) {
        if (child->BestDiscreteCandidate_ && !child->DiscreteHeapIndex_) {
            child->DiscreteHeapIndex_ = std::ssize(heap);
            heap.push_back(child);
        }
    }

    HeapifyDiscreteCandidates(element);
}

void TDiscreteFairShareUpdateExecutor::WriteDiscreteFairShare()
{
    TDetailedFairShare rootShare;
    for (int childIndex = 0; childIndex < RootElement_->GetChildCount(); ++childIndex) {
        auto* child = RootElement_->GetChild(childIndex);
        WriteDiscreteFairShare(child);

        const auto& childShare = child->Attributes().FairShare;
        rootShare.StrongGuarantee += childShare.StrongGuarantee;
        rootShare.IntegralGuarantee += childShare.IntegralGuarantee;
        rootShare.WeightProportional += childShare.WeightProportional;
        rootShare.Total += childShare.Total;
        if (childShare.Redistributed) {
            rootShare.Redistributed = rootShare.Redistributed.value_or(TResourceVector::Zero()) +
                *childShare.Redistributed;
        }
    }

    RootElement_->Attributes().FairShare = rootShare;
}

void TDiscreteFairShareUpdateExecutor::WriteDiscreteFairShare(TElement* element)
{
    if (!element->IsOperation()) {
        auto* composite = element->AsCompositeElement();
        for (int childIndex = 0; childIndex < composite->GetChildCount(); ++childIndex) {
            WriteDiscreteFairShare(composite->GetChild(childIndex));
        }
    }

    element->Attributes().SetDiscreteDetailedFairShare(
        element->LocallyDistributedFairShare_,
        element->CurrentDiscreteFairShare_);

    // TODO(yaishenka): Revisit integral charging across the pool hierarchy.
    // Keeping the continuous LastShareRatio can overcharge pools after rounding.
    if (auto* pool = element->AsPool(); pool && pool->GetIntegralGuaranteeType() != EIntegralGuaranteeType::None) {
        double chargedRatio = pool->IntegralResourcesState().LastShareRatio;
        double discreteRatio = MaxComponent(pool->Attributes().FairShare.IntegralGuarantee);

        const auto& Logger = pool->GetLogger();
        YT_TLOG_WARNING_IF(
            chargedRatio > discreteRatio + Epsilon,
            "Continuous integral charge exceeds the discrete integral share")
            .With("LastShareRatio", chargedRatio)
            .With("DiscreteIntegralShareRatio", discreteRatio);
    }
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NVectorHdrf
