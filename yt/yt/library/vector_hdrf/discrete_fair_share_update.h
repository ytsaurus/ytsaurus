#pragma once

#include "fair_share_update.h"

#include <util/generic/hash.h>
#include <util/generic/hash_set.h>

#include <compare>
#include <optional>
#include <vector>

namespace NYT::NVectorHdrf {

////////////////////////////////////////////////////////////////////////////////

struct TDiscreteCandidatePriority
{
    double UsageShareDeficit = 0.0;
    double DominantStepShare = 0.0;

    std::partial_ordering operator<=>(const TDiscreteCandidatePriority& rhs) const = default;
};

////////////////////////////////////////////////////////////////////////////////

// TODO(yaishenka): Extract a generic hierarchical tournament independent of fair share policy.
class TDiscreteFairShareUpdateExecutor
{
public:
    TDiscreteFairShareUpdateExecutor(
        TRootElementPtr rootElement,
        const TResourceVector& adaptiveEpsilon);

    void Initialize();
    void Run();

protected:
    struct TRoundContext
    {
        TCompositeElement* DistributionRoot = nullptr;
        THashSet<TElement*> Skipped;
        THashMap<TElement*, THashSet<TElement*>> AffectedChildren;
    };

    void UpdateOperationCandidate(TOperationElement* operation);
    TDiscreteCandidatePriority ComputeDiscreteCandidatePriority(const TOperationElement* operation) const;
    bool IsBetterDiscreteChild(
        const TCompositeElement* parent,
        const TElement* lhs,
        const TElement* rhs) const;
    auto MakeDiscreteCandidateComparer(const TCompositeElement* element) const;
    void HeapifyDiscreteCandidates(TCompositeElement* element);
    void BuildDiscreteCandidateHeap(TCompositeElement* element);
    void UpdateDiscreteCandidate(TCompositeElement* element, TElement* child);
    void UpdateDiscreteCandidatePath(
        TOperationElement* operation,
        TRoundContext* roundContext,
        const std::optional<TResourceVector>& currentShareDelta = std::nullopt);

    static auto MakeDiscreteHeapIndexUpdater(TCompositeElement* element);

private:
    const TRootElementPtr RootElement_;
    const TResourceVector AdaptiveEpsilon_;

    TResourceVector GlobalRemainder_;

    void InitializeDiscreteFairShare(TElement* element);
    void InitializeDiscreteFairShareAtCompositeElement(TCompositeElement* element);
    void InitializeDiscreteFairShareAtOperation(TOperationElement* operation);

    void RedistributeDiscreteFairShare(TCompositeElement* element);
    void RunDiscreteRound(TCompositeElement* element);

    TResourceVector GetRemainingLimitBudget(const TCompositeElement* element) const;
    bool FilterDiscreteCandidatesForRound(
        TElement* element,
        const TResourceVector& inheritedLimitBudget,
        const TResourceVector& roundBudget,
        TRoundContext* roundContext);

    bool IsBetterDiscreteCandidateInFairShareLeaf(
        const TOperationElement* lhs,
        const TOperationElement* rhs) const;
    bool IsBetterDiscreteCandidateInFifoLeaf(
        const TOperationElement* lhs,
        const TOperationElement* rhs) const;
    double ComputeDiscreteCandidateGuaranteeDeficit(const TOperationElement* operation) const;
    bool IsBetterDiscreteCandidateInCompositePool(
        const TOperationElement* lhs,
        const TOperationElement* rhs) const;

    bool IsDiscreteStepWithinPoolLimits(
        const TOperationElement* operation,
        const TRoundContext& roundContext) const;

    TResourceVector ConsumeDiscreteStep(
        TOperationElement* operation,
        TRoundContext* roundContext);

    void SkipDiscreteStep(
        TOperationElement* operation,
        TRoundContext* roundContext);

    void DiscardDiscreteStep(
        TOperationElement* operation,
        TRoundContext* roundContext);

    bool FilterDiscreteStepsByBudget(
        TOperationElement* operation,
        const TResourceVector& budget);

    bool RestoreSkippedDiscreteCandidatesAtOperation(TOperationElement* operation);

    bool RestoreSkippedDiscreteCandidates(
        TElement* element,
        TRoundContext* roundContext,
        bool checkGlobalSubtree);

    std::vector<TElement*> CollectDiscreteChildrenToRestore(
        TCompositeElement* element,
        const TRoundContext& roundContext,
        bool includeHeapChildren) const;

    bool ShouldRebuildDiscreteCandidateHeap(
        const TCompositeElement* element,
        const std::vector<TElement*>& childrenToRestore) const;

    void RebuildDiscreteCandidateHeap(
        TCompositeElement* element,
        const std::vector<TElement*>& childrenToRestore);

    void WriteDiscreteFairShare();
    void WriteDiscreteFairShare(TElement* element);
};

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NVectorHdrf
