#include "fair_share_update.h"

#include "discrete_fair_share_update.h"
#include "private.h"

#include <yt/yt/core/ytree/fluent.h>

// TODO(ignat): move finally to library
#include <yt/yt/core/misc/finally.h>

#include <yt/yt/library/numeric/binary_search.h>

#include <yt/yt/library/vector_hdrf/piecewise_linear_function_helpers.h>

namespace NYT::NVectorHdrf {

using namespace NProfiling;

////////////////////////////////////////////////////////////////////////////////

void FormatValue(TStringBuilderBase* builder, const TDetailedFairShare& detailedFairShare, TStringBuf /*spec*/)
{
    builder->AppendFormat(
        "{StrongGuarantee: %.6g, IntegralGuarantee: %.6g, WeightProportional: %.6g",
        detailedFairShare.StrongGuarantee,
        detailedFairShare.IntegralGuarantee,
        detailedFairShare.WeightProportional);
    if (detailedFairShare.Redistributed) {
        builder->AppendFormat(", Redistributed: %.6g", *detailedFairShare.Redistributed);
    }
    builder->AppendChar('}');
}

////////////////////////////////////////////////////////////////////////////////

TResourceVector TSchedulableAttributes::GetGuaranteeShare() const
{
    return StrongGuaranteeShare + ProposedIntegralShare;
}

const TDetailedFairShare& TSchedulableAttributes::GetFairShare(EFairShareType type) const
{
    return this->*GetFairShareField(type);
}

TDetailedFairShare& TSchedulableAttributes::GetFairShare(EFairShareType type)
{
    return this->*GetFairShareField(type);
}

void TSchedulableAttributes::SetDetailedFairShare(const TResourceVector& totalFairShare, EFairShareType type)
{
    auto& fairShare = GetFairShare(type);
    // Copy the input first: |totalFairShare| may alias a component updated below.
    fairShare.Total = totalFairShare;
    fairShare.StrongGuarantee = TResourceVector::Min(fairShare.Total, StrongGuaranteeShare);
    fairShare.IntegralGuarantee = TResourceVector::Min(fairShare.Total - fairShare.StrongGuarantee, ProposedIntegralShare);
    fairShare.WeightProportional = fairShare.Total - fairShare.StrongGuarantee - fairShare.IntegralGuarantee;
    fairShare.Redistributed.reset();
}

// Take both shares by value since either may alias a field of FairShare that we overwrite.
void TSchedulableAttributes::SetDiscreteDetailedFairShare(
    const TResourceVector baseFairShare,
    const TResourceVector totalFairShare)
{
    YT_VERIFY(Dominates(baseFairShare, TResourceVector::Zero()));
    YT_VERIFY(Dominates(totalFairShare, baseFairShare));

    SetDetailedFairShare(baseFairShare);
    FairShare.Total = totalFairShare;
    if (totalFairShare != baseFairShare) {
        FairShare.Redistributed = totalFairShare - baseFairShare;
    }
}

TDetailedFairShare TSchedulableAttributes::* TSchedulableAttributes::GetFairShareField(EFairShareType type) const
{
    switch (type) {
        case EFairShareType::Regular:
            return &TSchedulableAttributes::FairShare;
        case EFairShareType::PromisedGuarantee:
            return &TSchedulableAttributes::PromisedGuaranteeFairShare;
        default:
            YT_ABORT();
    }
}

////////////////////////////////////////////////////////////////////////////////

TResourceVector AdjustProposedIntegralShare(
    const TResourceVector& limitsShare,
    const TResourceVector& strongGuaranteeShare,
    TResourceVector proposedIntegralShare)
{
    auto guaranteeShare = strongGuaranteeShare + proposedIntegralShare;
    if (!Dominates(limitsShare, guaranteeShare)) {
        YT_VERIFY(Dominates(limitsShare + TResourceVector::Epsilon(), guaranteeShare));
        YT_VERIFY(Dominates(limitsShare, strongGuaranteeShare));

        proposedIntegralShare = limitsShare - strongGuaranteeShare;
        for (auto resource : TEnumTraits<EJobResourceType>::GetDomainValues()) {
            constexpr int MaxAdjustmentIterationCount = 32;

            // NB(eshcherbin): Always should be no more than a single iteration, but to remove my paranoia I've bounded iteration count.
            int iterationCount = 0;
            while (limitsShare[resource] < strongGuaranteeShare[resource] + proposedIntegralShare[resource] &&
                iterationCount < MaxAdjustmentIterationCount)
            {
                proposedIntegralShare[resource] = std::nextafter(proposedIntegralShare[resource], 0.0);
                ++iterationCount;
            }
        }
    }

    return proposedIntegralShare;
}

////////////////////////////////////////////////////////////////////////////////

void TElement::DetermineInferredStrongGuaranteeResources(TFairShareUpdateContext* /* context */)
{ }

bool TElement::IsOperation() const
{
    return false;
}

bool TElement::IsRoot() const
{
    return false;
}

TCompositeElement* TElement::AsCompositeElement()
{
    return dynamic_cast<TCompositeElement*>(this);
}

TPool* TElement::AsPool()
{
    return dynamic_cast<TPool*>(this);
}

TOperationElement* TElement::AsOperation()
{
    return dynamic_cast<TOperationElement*>(this);
}

void TElement::AdjustStrongGuarantees(const TFairShareUpdateContext* /*context*/)
{ }

void TElement::ComputeEstimatedGuaranteeShare(const TFairShareUpdateContext* /*context*/)
{ }

void TElement::InitIntegralPoolLists(TFairShareUpdateContext* /*context*/)
{ }

void TElement::UpdateAttributes(const TFairShareUpdateContext* context)
{
    Attributes().LimitsShare = ComputeLimitsShare(context);
    YT_VERIFY(Dominates(TResourceVector::Ones(), Attributes().LimitsShare));
    YT_VERIFY(Dominates(Attributes().LimitsShare, TResourceVector::Zero()));

    Attributes().StrongGuaranteeShare = TResourceVector::FromJobResources(Attributes().InferredStrongGuaranteeResources, context->TotalResourceLimits);

    if (GetResourceUsageAtUpdate() == TJobResources()) {
        Attributes().DominantResource = GetDominantResource(GetResourceDemand(), context->TotalResourceLimits);
    } else {
        Attributes().DominantResource = GetDominantResource(GetResourceUsageAtUpdate(), context->TotalResourceLimits);
    }

    Attributes().UsageShare = TResourceVector::FromJobResources(GetResourceUsageAtUpdate(), context->TotalResourceLimits);
    Attributes().DemandShare = TResourceVector::FromJobResources(GetResourceDemand(), context->TotalResourceLimits);
    YT_VERIFY(Dominates(Attributes().DemandShare, Attributes().UsageShare));
}

void TElement::UpdateCumulativeAttributes(TFairShareUpdateContext* context)
{
    UpdateAttributes(context);
}

void TElement::CheckFairShareFeasibility(EFairShareType fairShareType) const
{
    const auto& demandShare = Attributes().DemandShare;
    const auto& fairShare = Attributes().GetFairShare(fairShareType).Total;
    bool isFairShareSignificantlyGreaterThanDemandShare =
        !Dominates(demandShare + TResourceVector::Epsilon(), fairShare);
    if (isFairShareSignificantlyGreaterThanDemandShare) {
        std::vector<EJobResourceType> significantlyGreaterResources;
        for (auto resource : TEnumTraits<EJobResourceType>::GetDomainValues()) {
            if (demandShare[resource] + Epsilon <= fairShare[resource]) {
                significantlyGreaterResources.push_back(resource);
            }
        }

        const auto& Logger = GetLogger();
        YT_TLOG_WARNING("Fair share is significantly greater than demand share")
            .With("FairShareType", fairShareType)
            .With("FairShare", fairShare)
            .With("DemandShare", demandShare)
            .With("SignificantlyGreaterResources", significantlyGreaterResources);
    }
}

TResourceVector TElement::ComputeLimitsShare(const TFairShareUpdateContext* context) const
{
    return TResourceVector::FromJobResources(Min(GetResourceLimits(), context->TotalResourceLimits), context->TotalResourceLimits);
}

void TElement::ResetFairShareFunctions()
{
    AreFairShareFunctionsPrepared_ = false;
}

void TElement::ResetDiscreteDemand()
{
    auto& attributes = Attributes();
    attributes.ContinuousFairShare = TResourceVector::Zero();
    attributes.FairShare.Redistributed.reset();

    LocallyDistributedFairShare_ = TResourceVector::Zero();
    CurrentDiscreteFairShare_ = TResourceVector::Zero();
    DiscreteRemainder_ = TResourceVector::Zero();
    MinDiscreteStepShare_ = TResourceVector::Infinity();
    MaxDiscreteStepShare_ = TResourceVector::Zero();
    BestDiscreteCandidate_ = nullptr;
    DiscreteHeapIndex_.reset();
}

std::optional<TFairShareFunctionsStatistics> TElement::GetFairShareFunctionsStatistics() const
{
    if (!AreFairShareFunctionsPrepared_) {
        return {};
    }

    return TFairShareFunctionsStatistics{
        .FairShareBySuggestionSize = static_cast<int>(std::ssize(FairShareBySuggestion_->Segments())),
        .FairShareByFitFactorSize = static_cast<int>(std::ssize(FairShareByFitFactor_->Segments())),
        .MaxFitFactorBySuggestionSize = static_cast<int>(std::ssize(MaxFitFactorBySuggestion_->Segments())),
    };
}

TResourceVector TElement::ComputeLimitedDemandShare() const
{
    YT_VERIFY(FairShareBySuggestion_);

    return FairShareBySuggestion_->RightFunctionValue();
}

void TElement::PrepareFairShareFunctions(TFairShareUpdateContext* context)
{
    if (AreFairShareFunctionsPrepared_) {
        return;
    }

    {
        TWallTimer timer;
        PrepareFairShareByFitFactor(context);
        context->PrepareFairShareByFitFactorTotalTime += timer.GetElapsedCpuTime();
    }
    YT_VERIFY(FairShareByFitFactor_.has_value());
    NDetail::VerifyNondecreasing(*FairShareByFitFactor_, GetLogger());
    YT_VERIFY(FairShareByFitFactor_->IsTrimmed());

    {
        TWallTimer timer;
        PrepareMaxFitFactorBySuggestion(context);
        context->PrepareMaxFitFactorBySuggestionTotalTime += timer.GetElapsedCpuTime();
    }
    YT_VERIFY(MaxFitFactorBySuggestion_.has_value());
    YT_VERIFY(MaxFitFactorBySuggestion_->LeftFunctionBound() == 0.0);
    YT_VERIFY(MaxFitFactorBySuggestion_->RightFunctionBound() == 1.0);
    NDetail::VerifyNondecreasing(*MaxFitFactorBySuggestion_, GetLogger());
    YT_VERIFY(MaxFitFactorBySuggestion_->IsTrimmed());

    {
        TWallTimer timer;
        FairShareBySuggestion_ = FairShareByFitFactor_->Compose(*MaxFitFactorBySuggestion_);
        context->ComposeTotalTime += timer.GetElapsedCpuTime();
    }
    YT_VERIFY(FairShareBySuggestion_.has_value());
    YT_VERIFY(FairShareBySuggestion_->LeftFunctionBound() == 0.0);
    YT_VERIFY(FairShareBySuggestion_->RightFunctionBound() == 1.0);
    NDetail::VerifyNondecreasing(*FairShareBySuggestion_, GetLogger());
    YT_VERIFY(FairShareBySuggestion_->IsTrimmed());

    {
        TWallTimer timer;
        *FairShareBySuggestion_ = NDetail::CompressFunction(*FairShareBySuggestion_, NDetail::CompressFunctionEpsilon);
        context->CompressFunctionTotalTime += timer.GetElapsedCpuTime();
    }
    NDetail::VerifyNondecreasing(*FairShareBySuggestion_, GetLogger());

    AreFairShareFunctionsPrepared_ = true;
}

void TElement::PrepareMaxFitFactorBySuggestion(TFairShareUpdateContext* context)
{
    YT_VERIFY(FairShareByFitFactor_);

    std::vector<TScalarPiecewiseLinearFunction> mffForComponents;  // Mff stands for "MaxFitFactor".

    for (int r = 0; r < ResourceCount; r++) {
        // Fsbff stands for "FairShareByFitFactor".
        auto fsbffComponent = NDetail::ExtractComponent(r, *FairShareByFitFactor_);
        YT_VERIFY(fsbffComponent.IsTrimmed());

        double limit = Attributes().LimitsShare[r];
        // NB(eshcherbin): We definitely cannot use a precise inequality here. See YT-13864.
        YT_VERIFY(fsbffComponent.LeftFunctionValue() < limit + Epsilon);
        limit = std::min(std::max(limit, fsbffComponent.LeftFunctionValue()), fsbffComponent.RightFunctionValue());

        double guarantee = Attributes().GetGuaranteeShare()[r];
        guarantee = std::min(std::max(guarantee, fsbffComponent.LeftFunctionValue()), limit);

        auto mffForComponent = std::move(fsbffComponent)
            .Transpose()
            .Narrow(guarantee, limit)
            .TrimLeft()
            .Shift(/* deltaArgument */ -guarantee)
            .ExtendRight(/* newRightBound */ 1.0)
            .Trim();
        mffForComponents.push_back(std::move(mffForComponent));
    }

    {
        TWallTimer timer;
        MaxFitFactorBySuggestion_ = PointwiseMin(mffForComponents);
        context->PointwiseMinTotalTime += timer.GetElapsedCpuTime();
    }
}

TResourceVector TElement::GetVectorSuggestion(double suggestion) const
{
    auto vectorSuggestion = TResourceVector::FromDouble(suggestion) + Attributes().StrongGuaranteeShare;
    vectorSuggestion = TResourceVector::Min(vectorSuggestion, Attributes().LimitsShare);
    return vectorSuggestion;
}

void TElement::ValidatePoolConfigs(TFairShareUpdateContext* /*context*/)
{ }

void TElement::DistributeFreeVolume()
{ }

////////////////////////////////////////////////////////////////////////////////

void TCompositeElement::ResetDiscreteDemand()
{
    TElement::ResetDiscreteDemand();
    DiscreteCandidateHeap_.clear();
}

void TCompositeElement::DetermineInferredStrongGuaranteeResources(TFairShareUpdateContext* context)
{
    TJobResources totalExplicitChildrenGuaranteeResources;
    for (int childIndex = 0; childIndex < GetChildCount(); ++childIndex) {
        auto* child = GetChild(childIndex);

        auto& childInferredGuaranteeResources = child->Attributes().InferredStrongGuaranteeResources;
        childInferredGuaranteeResources = ToJobResources(
            *child->GetStrongGuaranteeResourcesConfig(),
            /* defaultValue */ {});
        totalExplicitChildrenGuaranteeResources += childInferredGuaranteeResources;
    }

    const auto& inferredStrongGuaranteeResources = Attributes().InferredStrongGuaranteeResources;
    if (!IsRoot() && !Dominates(inferredStrongGuaranteeResources, totalExplicitChildrenGuaranteeResources)) {
        const auto& Logger = GetLogger();
        // NB: This should never happen because we validate the guarantees at master.
        YT_TLOG_WARNING("Total children's explicit strong guarantees exceeds the effective strong guarantee at pool")
            .With("InferredStrongGuarantees", inferredStrongGuaranteeResources)
            .With("TotalExplicitChildrenGuarantees", totalExplicitChildrenGuaranteeResources);
    }

    DetermineImplicitInferredStrongGuaranteeResources(totalExplicitChildrenGuaranteeResources, context);

    for (int childIndex = 0; childIndex < GetChildCount(); ++childIndex) {
        GetChild(childIndex)->DetermineInferredStrongGuaranteeResources(context);
    }
}

void TCompositeElement::DetermineImplicitInferredStrongGuaranteeResources(
    const TJobResources& totalExplicitChildrenGuaranteeResources,
    TFairShareUpdateContext* context)
{
    const auto& inferredStrongGuaranteeResources = Attributes().InferredStrongGuaranteeResources;
    auto residualGuaranteeResources = Max(inferredStrongGuaranteeResources - totalExplicitChildrenGuaranteeResources, TJobResources{});
    auto mainResourceType = context->Options.MainResource;
    auto parentMainResourceGuarantee = GetResource(inferredStrongGuaranteeResources, mainResourceType);
    auto doDetermineImplicitGuarantees = [&] (const auto TJobResourcesConfig::* resourceDataMember, EJobResourceType resourceType) {
        if (resourceType == mainResourceType) {
            return;
        }

        std::vector<std::optional<double>> implicitGuarantees;
        implicitGuarantees.resize(GetChildCount());

        auto residualGuarantee = GetResource(residualGuaranteeResources, resourceType);
        auto parentResourceGuarantee = GetResource(inferredStrongGuaranteeResources, resourceType);
        double totalImplicitGuarantee = 0.0;
        for (int childIndex = 0; childIndex < GetChildCount(); ++childIndex) {
            auto* child = GetChild(childIndex);
            if (child->GetStrongGuaranteeResourcesConfig()->*resourceDataMember) {
                continue;
            }

            auto childMainResourceGuarantee = GetResource(child->Attributes().InferredStrongGuaranteeResources, mainResourceType);
            double mainResourceRatio = parentMainResourceGuarantee > 0
                ? childMainResourceGuarantee / parentMainResourceGuarantee
                : 0.0;

            auto& childImplicitGuarantee = implicitGuarantees[childIndex];
            childImplicitGuarantee = mainResourceRatio * parentResourceGuarantee;
            totalImplicitGuarantee += *childImplicitGuarantee;
        }

        // NB: It is possible to overcommit guarantees at the first level of the tree, so we don't want to do
        // additional checks and rescaling. Instead, we handle this later when we adjust |StrongGuaranteeShare|.
        if (!IsRoot() && totalImplicitGuarantee > residualGuarantee) {
            auto scalingFactor = residualGuarantee / totalImplicitGuarantee;
            for (auto& childImplicitGuarantee : implicitGuarantees) {
                if (childImplicitGuarantee) {
                    *childImplicitGuarantee *= scalingFactor;
                }
            }
        }

        for (int childIndex = 0; childIndex < GetChildCount(); ++childIndex) {
            auto* child = GetChild(childIndex);
            if (const auto& childImplicitGuarantee = implicitGuarantees[childIndex]) {
                auto& resources = child->Attributes().InferredStrongGuaranteeResources;
                if (resourceType == EJobResourceType::Cpu) {
                    // Round down to avoid overcommitting the parent's CPU guarantee through rounding.
                    // Otherwise, adjusting strong guarantees would also reduce GPU guarantees.
                    resources.SetCpu(TCpuResource::FromDoubleWithFloor(*childImplicitGuarantee));
                } else {
                    SetResource(resources, resourceType, *childImplicitGuarantee);
                }
            }
        }
    };

    TJobResourcesConfig::ForEachResource(doDetermineImplicitGuarantees);
}

void TCompositeElement::InitIntegralPoolLists(TFairShareUpdateContext* context)
{
    for (int childIndex = 0; childIndex < GetChildCount(); ++childIndex) {
        GetChild(childIndex)->InitIntegralPoolLists(context);
    }
}

void TCompositeElement::UpdateCumulativeAttributes(TFairShareUpdateContext* context)
{
    Attributes().BurstRatio = GetSpecifiedBurstRatio();
    Attributes().TotalBurstRatio = Attributes().BurstRatio;
    Attributes().ResourceFlowRatio = GetSpecifiedResourceFlowRatio();
    Attributes().TotalResourceFlowRatio = Attributes().ResourceFlowRatio;

    bool allChildrenAreOperations = true;
    for (int childIndex = 0; childIndex < GetChildCount(); ++childIndex) {
        auto* child = GetChild(childIndex);
        child->UpdateCumulativeAttributes(context);

        Attributes().TotalResourceFlowRatio += child->Attributes().TotalResourceFlowRatio;
        Attributes().TotalBurstRatio += child->Attributes().TotalBurstRatio;

        allChildrenAreOperations &= child->IsOperation();
    }
    IsLeaf_ = !IsRoot() && allChildrenAreOperations;

    TElement::UpdateCumulativeAttributes(context);

    if (GetMode() == ESchedulingMode::Fifo) {
        PrepareFifoPool();
        context->FifoPools.push_back(this);
    }
}

void TCompositeElement::PrepareFifoPool()
{
    for (int childIndex = 0; childIndex < GetChildCount(); ++childIndex) {
        YT_VERIFY(GetChild(childIndex)->IsOperation());
    }

    SortedChildren_.clear();
    for (int childIndex = 0; childIndex < GetChildCount(); ++childIndex) {
        SortedChildren_.push_back(GetChild(childIndex));
    }

    std::sort(
        begin(SortedChildren_),
        end(SortedChildren_),
        std::bind_front(
            &TCompositeElement::HasHigherPriorityInFifoMode,
            this));

    for (int childIndex = 0; childIndex < GetChildCount(); ++childIndex) {
        auto& attributes = SortedChildren_[childIndex]->Attributes();
        attributes.FifoIndex = childIndex;
        // NB: Attributes survive between updates, so the effective order of the previous one must not leak
        // into an update that does not reorder anything.
        attributes.EffectiveFifoIndex.reset();
    }
}

//! Reorders the children of a FIFO pool so that the ones fitting into its strong guarantee are considered
//! first. Without this, a large pending gang at the head pins the pool's fit factor below the point where
//! the children behind it are reached, and the whole guarantee is left unused.
//!
//! Only |SortedChildren_| is affected. |FifoIndex| is left as |PrepareFifoPool| set it, so the externally
//! visible FIFO order does not change; the order this update actually used is reported through
//! |EffectiveFifoIndex|.
void TCompositeElement::ReorderFifoChildrenForGuaranteeUtilization(TFairShareUpdateContext* context)
{
    if (context->Options.EnableDiscreteFairShareRedistribution ||
        !context->Options.EnableStepFunctionForGangOperations ||
        !IsStepFunctionForGangOperationsEnabled() ||
        !context->Options.EnableFifoChildrenReorderingForGuaranteeUtilization ||
        !IsFifoChildrenReorderingForGuaranteeUtilizationEnabled())
    {
        return;
    }

    if (Dominates(TResourceVector::Epsilon(), Attributes().StrongGuaranteeShare)) {
        return;
    }

    auto reorderedChildren = GetReorderedFifoChildrenForGuaranteeUtilization(context);
    if (reorderedChildren == SortedChildren_) {
        return;
    }

    const auto& Logger = GetLogger();

    YT_TLOG_DEBUG("Reordered FIFO pool children to improve guarantee utilization")
        .With("StrongGuaranteeShare", Attributes().StrongGuaranteeShare)
        .With("PreviousHeadChildId", SortedChildren_.front()->GetId())
        .With("HeadChildId", reorderedChildren.front()->GetId());

    SortedChildren_ = std::move(reorderedChildren);

    // NB: |FifoIndex| keeps the canonical order, so the effective one is exposed separately.
    for (int childIndex = 0; childIndex < std::ssize(SortedChildren_); ++childIndex) {
        SortedChildren_[childIndex]->Attributes().EffectiveFifoIndex = childIndex;
    }
}

//! Walks the children in their FIFO order and greedily accepts those fitting into the strong guarantee,
//! deferring operations that do not fit. Only the first non-fitting operation may cross the guarantee
//! boundary if it is running or non-gang; accepting it ends packing. Packing also stops when any present
//! resource guarantee is exhausted. Deferred children retain their FIFO order.
std::vector<TElement*> TCompositeElement::GetReorderedFifoChildrenForGuaranteeUtilization(
    const TFairShareUpdateContext* context) const
{
    YT_VERIFY(GetMode() == ESchedulingMode::Fifo);

    const auto& guaranteeShare = Attributes().StrongGuaranteeShare;

    std::vector<TElement*> reorderedChildren;
    reorderedChildren.reserve(SortedChildren_.size());
    std::vector<TElement*> deferredChildren;

    auto acceptedDemandShare = TResourceVector::Zero();

    // NB: An operation whose demand exceeds its own limits share can never reach full demand, so counting
    // the raw demand share would reserve guarantee that then sits idle.
    auto getLimitedDemandShare = [] (const TOperationElement* operation) {
        const auto& attributes = operation->Attributes();

        // NB: A gang runs either all of its allocations or none of them, so a gang whose limits share does
        // not cover its demand share cannot get any fair share at all: its fair share by fit factor jumps
        // to the full demand, and the limit keeps the fit factor strictly below that jump.
        if (operation->IsGangLike() && !Dominates(attributes.LimitsShare, attributes.DemandShare)) {
            return TResourceVector::Zero();
        }

        return TResourceVector::Min(attributes.DemandShare, attributes.LimitsShare);
    };

    bool encounteredNonFittingOperation = false;

    for (auto* child : SortedChildren_) {
        auto* operation = child->AsOperation();
        YT_VERIFY(operation);

        auto limitedDemandShare = getLimitedDemandShare(operation);

        bool hasRemainingGuarantee = Dominates(
            guaranteeShare - acceptedDemandShare,
            context->AdaptiveEpsilon);
        bool fits = Dominates(
            guaranteeShare + context->AdaptiveEpsilon,
            acceptedDemandShare + limitedDemandShare);
        bool running = child->GetResourceUsageAtUpdate() != TJobResources();
        bool canAcceptNonFittingOperation = !encounteredNonFittingOperation &&
            (running || !operation->IsGangLike());
        bool shouldDefer = !hasRemainingGuarantee || (!fits && !canAcceptNonFittingOperation);
        encounteredNonFittingOperation = encounteredNonFittingOperation || !fits;

        if (shouldDefer) {
            deferredChildren.push_back(child);
            continue;
        }

        reorderedChildren.push_back(child);
        acceptedDemandShare += limitedDemandShare;
    }

    reorderedChildren.insert(reorderedChildren.end(), deferredChildren.begin(), deferredChildren.end());

    return reorderedChildren;
}

//! Element's strong guarantee can be split into several priority tiers which impact the guarantee adjustment process.
//! Currently, there are two tiers: regular pools and priority pools. Operations never receive a strong guarantee.
//!
//! Both tiers are regulated by two pool config options: any pool can be marked as a priority pool and as a donor pool.
//! Semantics are as follows:
//! - Each priority pool's guarantee fully belongs to the priority pools tier.
//! - For each priority pool, we propagate its guarantee to all ancestor up to the nearest donor pool (excluding this donor).
//!   This propagated guarantee is added to the priority tier of these ancestors.
//! - For each pool, its regular tier guarantee is the difference between its total guarantee and priority tier guarantee.
void TCompositeElement::ComputeStrongGuaranteeShareByTier(const TFairShareUpdateContext* context)
{
    TResourceVector childPriorityStrongGuaranteeShare;
    for (int childIndex = 0; childIndex < GetChildCount(); ++childIndex) {
        auto* child = GetChild(childIndex);
        child->ComputeStrongGuaranteeShareByTier(context);

        childPriorityStrongGuaranteeShare += child->Attributes().StrongGuaranteeShareByTier[EStrongGuaranteeTier::PriorityPools];
    }

    // NB(eshcherbin): Pool can be both a priority pool and a donor root for priority subpools.
    bool priorityStrongGuaranteeAdjustmentEnabled = IsPriorityStrongGuaranteeAdjustmentEnabled() &&
        !context->PriorityStrongGuaranteeAdjustmentPoolsWithoutDonor.contains(this);
    if (priorityStrongGuaranteeAdjustmentEnabled) {
        Attributes().StrongGuaranteeShareByTier[EStrongGuaranteeTier::PriorityPools] = Attributes().StrongGuaranteeShare;
        Attributes().StrongGuaranteeShareByTier[EStrongGuaranteeTier::RegularPools] = {};
    } else if (IsPriorityStrongGuaranteeAdjustmentDonorshipEnabled()) {
        Attributes().StrongGuaranteeShareByTier[EStrongGuaranteeTier::PriorityPools] = {};
        Attributes().StrongGuaranteeShareByTier[EStrongGuaranteeTier::RegularPools] = Attributes().StrongGuaranteeShare;
    } else {
        Attributes().StrongGuaranteeShareByTier[EStrongGuaranteeTier::PriorityPools] = childPriorityStrongGuaranteeShare;
        Attributes().StrongGuaranteeShareByTier[EStrongGuaranteeTier::RegularPools] =
            Attributes().StrongGuaranteeShare - childPriorityStrongGuaranteeShare;
    }
}

void TCompositeElement::AdjustStrongGuarantees(const TFairShareUpdateContext* context)
{
    const auto& Logger = GetLogger();

    //! First we adjust pool's strong guarantees so that they do not exceed pool's resource limits.
    // We need to ensure that |FairShareByFitFactor_(0.0)| is less than or equal to |LimitsShare| so that there exists a feasible fit factor and |MaxFitFactorBySuggestion_| is well defined.
    // To achieve this we limit |StrongGuarantee| with |LimitsShare| here, and later adjust the sum of children's |StrongGuarantee| to fit into the parent's |StrongGuarantee|.
    // This way children can't ask more than parent's |LimitsShare| when given a zero suggestion.
    Attributes().StrongGuaranteeShare = TResourceVector::Min(Attributes().StrongGuaranteeShare, Attributes().LimitsShare);

    //! Then we adjust strong guarantees of children, if their sum is greater than the parent's.
    //! This process starts at the root, when total resource limits are not big enough, and proceeds recursively.
    //! In the simple case, adjustment is done by decreasing children's guarantees proportionally until their sum becomes feasible.
    //!
    //! However, strong guarantees can be split into several tiers by priority. In this case, we go iterate through tiers the following way:
    //! - If total guarantees from the tiers up to current are greater than the parent's, we adjust current tier's guarantees proportionally,
    //!   and set guarantees from the tiers above to zero.
    //! - Otherwise, we fix current tier's guarantees so that they would not be changed later.
    //!
    //! Using this mechanism we can prioritize some pools so that their guarantees are decreased in the last place.

    TResourceVector totalFixedChildrenStrongGuaranteeShare;
    int tierIndex = 0;
    while (tierIndex < std::ssize(TEnumTraits<EStrongGuaranteeTier>::GetDomainValues())) {
        auto tier = TEnumTraits<EStrongGuaranteeTier>::GetDomainValues()[tierIndex];

        TResourceVector currentTierTotalChildrenStrongGuaranteeShare;
        for (int childIndex = 0; childIndex < GetChildCount(); ++childIndex) {
            auto* child = GetChild(childIndex);
            currentTierTotalChildrenStrongGuaranteeShare += child->Attributes().StrongGuaranteeShareByTier[tier];
        }

        auto maxAvailableStrongGuaranteeShare = Attributes().StrongGuaranteeShare - totalFixedChildrenStrongGuaranteeShare;
        YT_VERIFY(Dominates(maxAvailableStrongGuaranteeShare + TResourceVector::Epsilon(), TResourceVector::Zero()));
        maxAvailableStrongGuaranteeShare = TResourceVector::Max(maxAvailableStrongGuaranteeShare, TResourceVector::Zero());

        if (!Dominates(maxAvailableStrongGuaranteeShare, currentTierTotalChildrenStrongGuaranteeShare)) {
            YT_TLOG_DEBUG("Adjusting strong guarantee shares")
                .With("StrongGuaranteeShare", Attributes().StrongGuaranteeShare)
                .With("TotalFixedChildrenStrongGuaranteeShare", totalFixedChildrenStrongGuaranteeShare)
                .With("CurrentTierTotalChildrenStrongGuaranteeShare", currentTierTotalChildrenStrongGuaranteeShare)
                .With("StrongGuaranteeTier", tier);

            // Use binary search instead of division to avoid problems with precision.
            ComputeByFitting(
                /*getter*/ [&] (double fitFactor, const TElement* child) -> TResourceVector {
                    return child->Attributes().StrongGuaranteeShareByTier[tier] * fitFactor;
                },
                /*setter*/ [&] (TElement* child, const TResourceVector& value) {
                    YT_TLOG_DEBUG("Adjusting child strong guarantee share")
                        .With("ChildId", child->GetId())
                        .With("OldStrongGuaranteeShare", child->Attributes().StrongGuaranteeShareByTier[tier])
                        .With("NewStrongGuaranteeShare", value)
                        .With("StrongGuaranteeTier", tier);
                    child->Attributes().StrongGuaranteeShareByTier[tier] = value;
                },
                /*maxSum*/ maxAvailableStrongGuaranteeShare);
            break;
        }

        totalFixedChildrenStrongGuaranteeShare += currentTierTotalChildrenStrongGuaranteeShare;
        ++tierIndex;
    }

    ++tierIndex;
    while (tierIndex < std::ssize(TEnumTraits<EStrongGuaranteeTier>::GetDomainValues())) {
        auto tier = TEnumTraits<EStrongGuaranteeTier>::GetDomainValues()[tierIndex];
        for (int childIndex = 0; childIndex < GetChildCount(); ++childIndex) {
            auto* child = GetChild(childIndex);
            child->Attributes().StrongGuaranteeShareByTier[tier] = {};
        }

        ++tierIndex;
    }

    for (int childIndex = 0; childIndex < GetChildCount(); ++childIndex) {
        auto* child = GetChild(childIndex);
        child->Attributes().StrongGuaranteeShare = {};
        for (auto tier : TEnumTraits<EStrongGuaranteeTier>::GetDomainValues()) {
            child->Attributes().StrongGuaranteeShare += child->Attributes().StrongGuaranteeShareByTier[tier];
        }
    }

    for (int childIndex = 0; childIndex < GetChildCount(); ++childIndex) {
        GetChild(childIndex)->AdjustStrongGuarantees(context);
    }
}

void TCompositeElement::ComputeEstimatedGuaranteeShare(const TFairShareUpdateContext* context)
{
    double weightSum = 0.0;
    auto undistributedEstimatedGuaranteeShare = Attributes().EstimatedGuaranteeShare;
    for (int childIndex = 0; childIndex < GetChildCount(); ++childIndex) {
        auto* child = GetChild(childIndex);
        weightSum += child->GetWeight();

        child->Attributes().EstimatedGuaranteeShare = TResourceVector::Min(
            child->Attributes().StrongGuaranteeShare,
            undistributedEstimatedGuaranteeShare);
        undistributedEstimatedGuaranteeShare -= child->Attributes().EstimatedGuaranteeShare;
    }

    for (auto resourceType : TEnumTraits<EJobResourceType>::GetDomainValues()) {
        for (int childIndex = 0; childIndex < GetChildCount(); ++childIndex) {
            auto* child = GetChild(childIndex);
            child->Attributes().EstimatedGuaranteeShare[resourceType] += undistributedEstimatedGuaranteeShare[resourceType] * child->GetWeight() / weightSum;
        }
    }

    for (int childIndex = 0; childIndex < GetChildCount(); ++childIndex) {
        GetChild(childIndex)->ComputeEstimatedGuaranteeShare(context);
    }
}

template <class TValue, class TGetter, class TSetter>
TValue TCompositeElement::ComputeByFitting(
    const TGetter& getter,
    const TSetter& setter,
    TValue maxSum,
    bool strictMode)
{
    auto checkSum = [&] (double fitFactor) -> bool {
        TValue sum = {};
        for (int childIndex = 0; childIndex < GetChildCount(); ++childIndex) {
            const auto* child = GetChild(childIndex);
            sum += getter(fitFactor, child);
        }

        if constexpr (std::is_same_v<TValue, TResourceVector>) {
            return Dominates(maxSum, sum);
        } else {
            return maxSum >= sum;
        }
    };

    double fitFactor;
    if (!strictMode && !checkSum(0.0)) {
        // Even left bound doesn't satisfy predicate.
        fitFactor = 0.0;
    } else {
        // Run binary search to compute fit factor.
        fitFactor = FloatingPointInverseLowerBound(0.0, 1.0, checkSum);
    }

    TValue resultSum = {};

    // Compute actual values from fit factor.
    for (int childIndex = 0; childIndex < GetChildCount(); ++childIndex) {
        auto* child = GetChild(childIndex);
        TValue value = getter(fitFactor, child);
        resultSum += value;
        setter(child, value);
    }

    return resultSum;
}

void TCompositeElement::PrepareFairShareFunctions(TFairShareUpdateContext* context)
{
    for (int childIndex = 0; childIndex < GetChildCount(); ++childIndex) {
        auto* child = GetChild(childIndex);
        child->PrepareFairShareFunctions(context);
    }

    TElement::PrepareFairShareFunctions(context);
}

void TCompositeElement::PrepareFairShareByFitFactor(TFairShareUpdateContext* context)
{
    switch (GetMode()) {
        case ESchedulingMode::Fifo:
            PrepareFairShareByFitFactorFifo(context);
            break;

        case ESchedulingMode::FairShare:
            PrepareFairShareByFitFactorNormal(context);
            break;

        default:
            YT_ABORT();
    }
}

// Fit factor for a FIFO pool is defined as the number of satisfied children plus the suggestion
// of the first child that is not satisfied, if any.
// A child is said to be satisfied when it is suggested the whole cluster (|suggestion == 1.0|).
// Note that this doesn't necessarily mean that the child's demand is satisfied.
// For an empty FIFO pool fit factor is not well defined.
//
// The unambiguity of the definition of the fit factor follows the fact that the suggestion of
// an unsatisfied child is, by definition, less than 1.
//
// Note that we assume all children have no guaranteed resources, so for any child:
// |child->FairShareBySuggestion_(0.0) == TResourceVector::Zero()|, and 0.0 is not a discontinuity
// point of |child->FairShareBySuggestion_|.
void TCompositeElement::PrepareFairShareByFitFactorFifo(TFairShareUpdateContext* context)
{
    TWallTimer timer;
    auto finally = Finally([&] {
        context->PrepareFairShareByFitFactorFifoTotalTime += timer.GetElapsedCpuTime();
    });

    if (GetChildCount() == 0) {
        FairShareByFitFactor_ = TVectorPiecewiseLinearFunction::Constant(0.0, 1.0, TResourceVector::Zero());
        return;
    }

    if (context->Options.EnableFastFifoFairShareByFitFactorComputation) {
        ComputeFastFifoFairShareByFitFactor();
        return;
    }

    double rightFunctionBound = GetChildCount();
    std::vector<TVectorPiecewiseLinearFunction> childrenFunctions;

    double currentRightBound = 0.0;
    for (int childIndex = 0; childIndex < GetChildCount(); ++childIndex) {
        const auto* child = SortedChildren_[childIndex];
        const auto& childFSBS = *child->FairShareBySuggestion_;

        // NB(eshcherbin): Children of FIFO pools don't have guaranteed resources. See the function comment.
        YT_VERIFY(childFSBS.IsTrimmedLeft() && childFSBS.IsTrimmedRight());
        YT_VERIFY(childFSBS.LeftFunctionValue() == TResourceVector::Zero());

        auto childFunction = childFSBS
            .Shift(/*deltaArgument*/ currentRightBound)
            .Extend(/*newLeftBound*/ 0.0, /*newRightBound*/ rightFunctionBound);
        childrenFunctions.push_back(std::move(childFunction));
        currentRightBound += 1.0;
    }

    YT_VERIFY(currentRightBound == rightFunctionBound);

    FairShareByFitFactor_ = TVectorPiecewiseLinearFunction::Sum(childrenFunctions);
}

// The children of a FIFO pool occupy disjoint unit intervals of the fit factor: child |k| ramps
// on |[k, k + 1]| and is constant elsewhere. Hence their sum is the concatenation of the children's
// |FairShareBySuggestion| shifted in argument by |k| and in value by the running prefix sum of the
// full shares of already-satisfied children. This is linear in the total function size, unlike the
// generic |Sum|, which is quadratic in the number of children.
void TCompositeElement::ComputeFastFifoFairShareByFitFactor()
{
    TVectorPiecewiseLinearFunction::TBuilder builder;
    auto prefixSum = TResourceVector::Zero();
    double shift = 0.0;
    for (int childIndex = 0; childIndex < GetChildCount(); ++childIndex) {
        const auto* child = SortedChildren_[childIndex];
        const auto& childFSBS = *child->FairShareBySuggestion_;

        // NB(eshcherbin): Children of FIFO pools don't have guaranteed resources. See the function comment.
        YT_VERIFY(childFSBS.IsTrimmedLeft() && childFSBS.IsTrimmedRight());
        YT_VERIFY(childFSBS.LeftFunctionValue() == TResourceVector::Zero());
        // The concatenation relies on each child's |FairShareBySuggestion| spanning exactly |[0, 1]|
        // so that |shift += 1.0| tiles the fit factor domain contiguously.
        YT_VERIFY(childFSBS.LeftFunctionBound() == 0.0 && childFSBS.RightFunctionBound() == 1.0);

        for (const auto& segment : childFSBS.Segments()) {
            builder.PushSegment(segment.Shift(/*deltaBound*/ shift, /*deltaValue*/ prefixSum));
        }

        prefixSum += childFSBS.RightFunctionValue();
        shift += 1.0;
    }

    FairShareByFitFactor_ = builder.Finish();
}

void TCompositeElement::PrepareFairShareByFitFactorNormal(TFairShareUpdateContext* context)
{
    TWallTimer timer;
    auto finally = Finally([&] {
        context->PrepareFairShareByFitFactorNormalTotalTime += timer.GetElapsedCpuTime();
    });

    if (GetChildCount() == 0) {
        FairShareByFitFactor_ = TVectorPiecewiseLinearFunction::Constant(0.0, 1.0, TResourceVector::Zero());
        return;
    }

    std::vector<TVectorPiecewiseLinearFunction> childrenFunctions;
    double minWeight = GetMinChildWeight();
    for (int childIndex = 0; childIndex < GetChildCount(); ++childIndex) {
        const auto* child = GetChild(childIndex);
        const auto& childFSBS = *child->FairShareBySuggestion_;

        auto childFunction = childFSBS
            .ScaleArgument(child->GetWeight() / minWeight)
            .ExtendRight(/* newRightBound */ 1.0);

        childrenFunctions.push_back(std::move(childFunction));
    }

    if (context->Options.EnableImprovedFairShareByFitFactorComputation) {
        ComputeImprovedFairShareByFitFactor(childrenFunctions);
    } else {
        FairShareByFitFactor_ = TVectorPiecewiseLinearFunction::Sum(childrenFunctions);
    }
}

void TCompositeElement::ComputeImprovedFairShareByFitFactor(const std::vector<TVectorPiecewiseLinearFunction>& childrenFunctions)
{
    struct TChildSuggestion
    {
        double Suggestion = 0.0;
        int Index = -1;
    };

    std::vector<TChildSuggestion> criticalPoints;
    for (int index = 0; index < std::ssize(childrenFunctions); ++index) {
        const auto& func = childrenFunctions[index];
        criticalPoints.push_back(TChildSuggestion{.Suggestion = func.LeftFunctionBound(), .Index = index});

        double lastAdded = func.LeftFunctionBound();
        for (const auto& segment : func.Segments()) {
            if (segment.RightBound() > lastAdded) {
                criticalPoints.push_back(TChildSuggestion{.Suggestion = segment.RightBound(), .Index = index});
                lastAdded = segment.RightBound();
            }
        }
    }

    // XXX(ignat): is it efficient?
    // Original SortOrMerge uses merge pivots optimization.
    std::ranges::sort(
        criticalPoints,
        [] (const auto& lhs, const auto& rhs) {
            if (lhs.Suggestion != rhs.Suggestion) {
                return lhs.Suggestion < rhs.Suggestion;
            }
            return lhs.Index < rhs.Index;
        });

    ChildFairSharesByFitFactor_.emplace();

    std::vector<TPiecewiseLinearFunction<TResourceVector>::TLeftToRightTraverser> traversers;
    for (const auto& child : childrenFunctions) {
        traversers.push_back(child.GetLeftToRightTraverser());
    }

    TVectorPiecewiseLinearFunction::TBuilder builder;
    std::vector<TVectorPiecewiseLinearFunction::TBuilder> childFairShareByFitFactorBuilders(childrenFunctions.size());

    double fitFactor = 0.0;
    for (auto point : criticalPoints) {
        auto leftLimit = TResourceVector::Zero();
        auto rightLimit = TResourceVector::Zero();

        for (int index = 0; index < std::ssize(childrenFunctions); ++index) {
            auto [childLeftLimit, childRightLimit] = traversers[index].LeftRightLimitAt(point.Suggestion);

            if (index < point.Index) {
                // All children before |point.Index| contribute their right limit.
                leftLimit += childRightLimit;
                rightLimit += childRightLimit;
                childFairShareByFitFactorBuilders[index].AddPoint({fitFactor, childRightLimit});
            } else if (index > point.Index) {
                // All children after |point.Index| contribute their left limit.
                leftLimit += childLeftLimit;
                rightLimit += childLeftLimit;
                childFairShareByFitFactorBuilders[index].AddPoint({fitFactor, childLeftLimit});
            } else {
                // Child |point.Index| switches from contributing its left limit to its right limit.
                leftLimit += childLeftLimit;
                rightLimit += childRightLimit;
                childFairShareByFitFactorBuilders[index].AddPoint({fitFactor, childLeftLimit});
                childFairShareByFitFactorBuilders[index].AddPoint({fitFactor, childRightLimit});
            }
        }

        builder.AddPoint({fitFactor, leftLimit});
        builder.AddPoint({fitFactor, rightLimit});

        fitFactor += 1.0;
    }

    for (auto& childBuilder : childFairShareByFitFactorBuilders) {
        ChildFairSharesByFitFactor_->push_back(childBuilder.Finish());
    }

    FairShareByFitFactor_ = builder.Finish();
}

double TCompositeElement::GetMinChildWeight() const
{
    double minWeight = std::numeric_limits<double>::max();
    for (int childIndex = 0; childIndex < GetChildCount(); ++childIndex) {
        const auto* child = GetChild(childIndex);
        if (child->GetWeight() > Epsilon) {
            minWeight = std::min(minWeight, child->GetWeight());
        }
    }
    return minWeight;
}

// Returns a vector of suggestions for children from |SortedEnabledChildren_| based on the given fit factor.
TCompositeElement::TChildSuggestions TCompositeElement::GetChildSuggestionsFifo(double fitFactor)
{
    YT_VERIFY(fitFactor <= SortedChildren_.size());

    int satisfiedChildCount = static_cast<int>(fitFactor);
    double unsatisfiedChildSuggestion = fitFactor - satisfiedChildCount;

    TChildSuggestions childSuggestions(SortedChildren_.size(), 0.0);
    for (int i = 0; i < satisfiedChildCount; i++) {
        childSuggestions[i] = 1.0;
    }

    if (unsatisfiedChildSuggestion != 0.0) {
        childSuggestions[satisfiedChildCount] = unsatisfiedChildSuggestion;
    }

    return childSuggestions;
}

TCompositeElement::TChildSuggestionShares TCompositeElement::GetChildSuggestionSharesFifo(double fitFactor)
{
    YT_VERIFY(fitFactor <= SortedChildren_.size());

    int satisfiedChildCount = static_cast<int>(fitFactor);
    double unsatisfiedChildSuggestion = fitFactor - satisfiedChildCount;

    TChildSuggestionShares childFairShares(SortedChildren_.size(), TResourceVector::Zero());
    for (int index = 0; index < satisfiedChildCount; index++) {
        childFairShares[index] = SortedChildren_[index]->FairShareBySuggestion_->ValueAt(1.0);
    }

    if (unsatisfiedChildSuggestion != 0.0) {
        childFairShares[satisfiedChildCount] = SortedChildren_[satisfiedChildCount]->FairShareBySuggestion_->ValueAt(unsatisfiedChildSuggestion);
    }

    return childFairShares;
}

// Returns a vector of suggestions for children from |EnabledChildren_| based on the given fit factor.
TCompositeElement::TChildSuggestions TCompositeElement::GetChildSuggestionsNormal(double fitFactor)
{
    const double minWeight = GetMinChildWeight();

    TChildSuggestions childSuggestions;
    for (int childIndex = 0; childIndex < GetChildCount(); ++childIndex) {
        const auto* child = GetChild(childIndex);
        childSuggestions.push_back(std::min(1.0, fitFactor * (child->GetWeight() / minWeight)));
    }
    return childSuggestions;
}

TCompositeElement::TChildSuggestionShares TCompositeElement::GetChildSuggestionSharesNormal(double fitFactor)
{
    YT_VERIFY(ChildFairSharesByFitFactor_);

    TChildSuggestionShares childFairShares;
    for (int childIndex = 0; childIndex < GetChildCount(); ++childIndex) {
        childFairShares.push_back((*ChildFairSharesByFitFactor_)[childIndex].ValueAt(fitFactor));
    }
    return childFairShares;
}

void TCompositeElement::ComputeAndSetFairShare(double suggestion, EFairShareType fairShareType, TFairShareUpdateContext* context)
{
    const auto& Logger = GetLogger();

    if (GetChildCount() == 0) {
        Attributes().SetDetailedFairShare(TResourceVector::Zero(), fairShareType);
        return;
    }

    auto suggestedFairShare = FairShareBySuggestion_->ValueAt(suggestion);

    // Find the right fit factor to use when computing suggestions for children.

    // NB(eshcherbin): Vector of suggestions returned by |getEnabledChildSuggestions| must be consistent
    // with |children|, i.e. i-th suggestion is meant to be given to i-th enabled child.
    // This implicit correspondence between children and suggestions is done for optimization purposes.
    std::vector<TElement*> children;
    for (int childIndex = 0; childIndex < GetChildCount(); ++childIndex) {
        children.push_back(
            GetMode() == ESchedulingMode::Fifo
                ? SortedChildren_[childIndex]
                : GetChild(childIndex));
    }

    auto getEnabledChildSuggestions = (GetMode() == ESchedulingMode::Fifo)
        ? std::bind_front(&TCompositeElement::GetChildSuggestionsFifo, this)
        : std::bind_front(&TCompositeElement::GetChildSuggestionsNormal, this);

    auto getChildrenSuggestedFairShare = [&] (double fitFactor) {
        auto childSuggestions = getEnabledChildSuggestions(fitFactor);
        YT_VERIFY(childSuggestions.size() == children.size());

        TResourceVector childrenSuggestedFairShare;
        for (int childIndex = 0; childIndex < std::ssize(children); ++childIndex) {
            const auto& child = children[childIndex];
            auto childSuggestion = childSuggestions[childIndex];
            childrenSuggestedFairShare += child->FairShareBySuggestion_->ValueAt(childSuggestion);
        }

        return childrenSuggestedFairShare;
    };
    auto checkFitFactor = [&] (double fitFactor) {
        // Check that we can safely use the given fit factor to compute suggestions for children.
        return Dominates(suggestedFairShare + TResourceVector::Epsilon(), getChildrenSuggestedFairShare(fitFactor));
    };

    // Usually MFFBS(suggestion) is the right fit factor to use for child suggestions.
    auto fitFactor = MaxFitFactorBySuggestion_->ValueAt(suggestion);
    if (!checkFitFactor(fitFactor)) {
        YT_ASSERT(checkFitFactor(0.0));

        // However, sometimes we need to tweak MFFBS(suggestion) in order not to suggest too much to children.
        // NB(eshcherbin): Possible to optimize this by using galloping, as the target fit factor
        // should be very, very close to our first estimate.
        fitFactor = FloatingPointInverseLowerBound(
            /* lo */ 0.0,
            /* hi */ fitFactor,
            /* predicate */ checkFitFactor);
    }

    // Propagate suggestions to children and collect the total used fair share.
    auto childSuggestions = getEnabledChildSuggestions(fitFactor);
    YT_VERIFY(childSuggestions.size() == children.size());

    TResourceVector childrenUsedFairShare;
    for (int childIndex = 0; childIndex < std::ssize(children); ++childIndex) {
        const auto& child = children[childIndex];
        auto childSuggestion = childSuggestions[childIndex];
        child->ComputeAndSetFairShare(childSuggestion, fairShareType, context);
        childrenUsedFairShare += child->Attributes().GetFairShare(fairShareType).Total;
    }

    // Validate children total fair share.
    bool suggestedShareNearlyDominatesChildrenUsedShare =
        Dominates(suggestedFairShare + TResourceVector::Epsilon(), childrenUsedFairShare);
    bool usedShareNearSuggestedShare =
        TResourceVector::Near(childrenUsedFairShare, suggestedFairShare, 1e-4 * MaxComponent(childrenUsedFairShare));

    YT_TLOG_WARNING_UNLESS(
        usedShareNearSuggestedShare && suggestedShareNearlyDominatesChildrenUsedShare,
        "Fair share significantly differs from predicted in pool")
        .With("FairShareType", fairShareType)
        .With("Mode", GetMode())
        .WithFormat("Suggestion", "%.20v", suggestion)
        .WithFormat("VectorSuggestion", "%.20v", GetVectorSuggestion(suggestion))
        .WithFormat("SuggestedFairShare", "%.20v", suggestedFairShare)
        .WithFormat("ChildrenUsedFairShare", "%.20v", childrenUsedFairShare)
        .WithFormat("Difference", "%.20v", suggestedFairShare - childrenUsedFairShare)
        .WithFormat("FitFactor", "%.20v", fitFactor)
        .WithFormat("FSBFFPredicted", "%.20v", FairShareByFitFactor_->ValueAt(fitFactor))
        .WithFormat("ChildrenSuggestedFairShare", "%.20v", getChildrenSuggestedFairShare(fitFactor))
        .With("ChildrenCount", GetChildCount());

    YT_VERIFY(suggestedShareNearlyDominatesChildrenUsedShare);

    // Set fair share.
    Attributes().SetDetailedFairShare(suggestedFairShare, fairShareType);
    CheckFairShareFeasibility(fairShareType);
}

void TCompositeElement::ComputeAndSetFairShare(TResourceVector suggestedFairShare, EFairShareType fairShareType, TFairShareUpdateContext* context)
{
    const auto& Logger = GetLogger();

    if (GetChildCount() == 0) {
        Attributes().SetDetailedFairShare(TResourceVector::Zero(), fairShareType);
        return;
    }

    // Find the right fit factor to use when computing suggestions for children.

    // NB(eshcherbin): Vector of suggestions returned by |getEnabledChildSuggestedFairShares| must be consistent
    // with |children|, i.e. i-th suggestion is meant to be given to i-th enabled child.
    // This implicit correspondence between children and suggestions is done for optimization purposes.
    std::vector<TElement*> children;
    for (int childIndex = 0; childIndex < GetChildCount(); ++childIndex) {
        children.push_back(
            GetMode() == ESchedulingMode::Fifo
                ? SortedChildren_[childIndex]
                : GetChild(childIndex));
    }

    auto getEnabledChildSuggestedFairShares = (GetMode() == ESchedulingMode::Fifo)
        ? std::bind_front(&TCompositeElement::GetChildSuggestionSharesFifo, this)
        : std::bind_front(&TCompositeElement::GetChildSuggestionSharesNormal, this);

    auto getChildrenSuggestedFairShare = [&] (double fitFactor) {
        auto childSuggestedFairShares = getEnabledChildSuggestedFairShares(fitFactor);
        YT_VERIFY(childSuggestedFairShares.size() == children.size());

        TResourceVector childrenSuggestedFairShare;
        for (int childIndex = 0; childIndex < std::ssize(children); ++childIndex) {
            childrenSuggestedFairShare += childSuggestedFairShares[childIndex];
        }

        return childrenSuggestedFairShare;
    };
    auto checkFitFactor = [&] (double fitFactor) {
        // Check that we can safely use the given fit factor to compute suggestions for children.
        return Dominates(suggestedFairShare, getChildrenSuggestedFairShare(fitFactor));
    };

    YT_ASSERT(checkFitFactor(0.0));

    auto fitFactor = FloatingPointInverseLowerBound(
        /*lo*/ 0.0,
        /*hi*/ FairShareByFitFactor_->RightFunctionBound(),
        /*predicate*/ checkFitFactor);

    if (!Dominates(TResourceVector::Epsilon(), suggestedFairShare - getChildrenSuggestedFairShare(fitFactor))) {
        YT_TLOG_INFO("Children suggested fair share significantly differs from suggested fair share in pool, trying to distribute it with gap")
            .With("SuggestedFairShare", suggestedFairShare)
            .With("ChildrenSuggestedFairShare", getChildrenSuggestedFairShare(fitFactor))
            .With(
                "EnableImprovedFairShareByFitFactorComputationDistributionGap",
                context->Options.EnableImprovedFairShareByFitFactorComputationDistributionGap);

        if (context->Options.EnableImprovedFairShareByFitFactorComputationDistributionGap) {
            auto checkFitFactorWithGap = [&] (double fitFactor) {
                // Check that we can safely use the given fit factor to compute suggestions for children.
                return Dominates(suggestedFairShare + TResourceVector::Epsilon(), getChildrenSuggestedFairShare(fitFactor));
            };

            fitFactor = FloatingPointInverseLowerBound(
                /*lo*/ fitFactor,
                /*hi*/ FairShareByFitFactor_->RightFunctionBound(),
                /*predicate*/ checkFitFactorWithGap);
        }
    }

    // This rounding is necessary to avoid negligibly small fair shares instead of zero fair shares.
    if (fitFactor < Epsilon) {
        fitFactor = 0.0;
    }

    // Propagate suggestions to children and collect the total used fair share.
    auto childSuggestedFairShares = getEnabledChildSuggestedFairShares(fitFactor);
    YT_VERIFY(childSuggestedFairShares.size() == children.size());

    TResourceVector childrenUsedFairShare;
    for (int childIndex = 0; childIndex < std::ssize(children); ++childIndex) {
        const auto& child = children[childIndex];
        childrenUsedFairShare += childSuggestedFairShares[childIndex];
        child->ComputeAndSetFairShare(childSuggestedFairShares[childIndex], fairShareType, context);
    }

    // Validate children total fair share.
    bool suggestedShareNearlyDominatesChildrenUsedShare =
        Dominates(suggestedFairShare + TResourceVector::Epsilon(), childrenUsedFairShare);
    bool usedShareNearSuggestedShare =
        TResourceVector::Near(childrenUsedFairShare, suggestedFairShare, 1e-4 * MaxComponent(childrenUsedFairShare));

    YT_TLOG_WARNING_UNLESS(
        usedShareNearSuggestedShare && suggestedShareNearlyDominatesChildrenUsedShare,
        "Fair share significantly differs from predicted in pool")
        .With("FairShareType", fairShareType)
        .With("Mode", GetMode())
        .WithFormat("SuggestedFairShare", "%.20v", suggestedFairShare)
        .WithFormat("ChildrenUsedFairShare", "%.20v", childrenUsedFairShare)
        .WithFormat("Difference", "%.20v", suggestedFairShare - childrenUsedFairShare)
        .WithFormat("FitFactor", "%.20v", fitFactor)
        .WithFormat("FSBFFPredicted", "%.20v", FairShareByFitFactor_->ValueAt(fitFactor))
        .WithFormat("ChildrenSuggestedFairShare", "%.20v", getEnabledChildSuggestedFairShares(fitFactor))
        .With("ChildrenCount", GetChildCount());

    YT_VERIFY(suggestedShareNearlyDominatesChildrenUsedShare);

    // Set fair share.
    Attributes().SetDetailedFairShare(suggestedFairShare, fairShareType);
    CheckFairShareFeasibility(fairShareType);
}

bool TCompositeElement::ShouldComputePromisedGuaranteeFairShare(const TFairShareUpdateContext* context) const
{
    return IsPromisedGuaranteeFairShareComputationEnabled() ||
        (context->Options.EnablePromisedGuaranteeFairShareForLeafPoolsComputation && IsLeaf_);
}

void TCompositeElement::ComputePromisedGuaranteeFairShare(TFairShareUpdateContext* context)
{
    if (ShouldComputePromisedGuaranteeFairShare(context)) {
        if (context->Options.EnableImprovedFairShareByFitFactorComputation) {
            ComputeAndSetFairShare(FairShareBySuggestion_->ValueAt(0.0), EFairShareType::PromisedGuarantee, context);
        } else {
            ComputeAndSetFairShare(/*suggestion*/ 0.0, EFairShareType::PromisedGuarantee, context);
        }

        return;
    }

    for (int childIndex = 0; childIndex < GetChildCount(); ++childIndex) {
        GetChild(childIndex)->ComputePromisedGuaranteeFairShare(context);
    }
}

void TCompositeElement::ValidatePoolConfigs(TFairShareUpdateContext* context)
{
    bool hasDonorAncestor = context->HasPriorityStrongGuaranteeAdjustmentDonorAncestor;

    if (IsPriorityStrongGuaranteeAdjustmentEnabled() && !hasDonorAncestor)
    {
        context->PriorityStrongGuaranteeAdjustmentPoolsWithoutDonor.insert(this);
    }

    // Compute flag for children.
    context->HasPriorityStrongGuaranteeAdjustmentDonorAncestor = IsPriorityStrongGuaranteeAdjustmentDonorshipEnabled() ||
        (hasDonorAncestor && !IsPriorityStrongGuaranteeAdjustmentEnabled());

    for (int childIndex = 0; childIndex < GetChildCount(); ++childIndex) {
        GetChild(childIndex)->ValidatePoolConfigs(context);
    }

    // Restore flag.
    context->HasPriorityStrongGuaranteeAdjustmentDonorAncestor = hasDonorAncestor;

    if (IsPromisedGuaranteeFairShareComputationEnabled()) {
        TCompositeElement* element = this;
        while (auto* parent = element->GetParentElement()) {
            if (parent->IsPromisedGuaranteeFairShareComputationEnabled()) {
                context->NestedPromisedGuaranteeFairSharePools.push_back(this);
                break;
            }

            element = parent;
        }
    }
}

void TCompositeElement::UpdateOverflowAndAcceptableVolumesRecursively()
{
    const auto& Logger = GetLogger();
    auto& attributes = Attributes();

    auto thisPool = AsPool();
    if (thisPool && thisPool->GetIntegralGuaranteeType() != EIntegralGuaranteeType::None) {
        return;
    }

    TResourceVolume childrenAcceptableVolume;
    for (int childIndex = 0; childIndex < GetChildCount(); ++childIndex) {
        if (auto* childPool = GetChild(childIndex)->AsPool()) {
            childPool->UpdateOverflowAndAcceptableVolumesRecursively();
            attributes.ChildrenVolumeOverflow += childPool->Attributes().VolumeOverflow;
            childrenAcceptableVolume += childPool->Attributes().AcceptableVolume;
        }
    }

    bool canAcceptFreeVolume = CanAcceptFreeVolume();

    TResourceVolume::ForEachResource([&] (EJobResourceType /*resourceType*/, auto TResourceVolume::* resourceDataMember) {
        auto diff = attributes.ChildrenVolumeOverflow.*resourceDataMember - childrenAcceptableVolume.*resourceDataMember;
        if (diff > static_cast<decltype(diff)>(0L)) {
            attributes.VolumeOverflow.*resourceDataMember = diff;
            attributes.AcceptableVolume.*resourceDataMember = static_cast<std::decay_t<decltype(attributes.AcceptableVolume.*resourceDataMember)>>(0L);
        } else {
            attributes.VolumeOverflow.*resourceDataMember = static_cast<std::decay_t<decltype(attributes.VolumeOverflow.*resourceDataMember)>>(0L);
            attributes.AcceptableVolume.*resourceDataMember = canAcceptFreeVolume ? -diff : static_cast<decltype(diff)>(0L);
        }
    });

    if (!attributes.VolumeOverflow.IsZero()) {
        YT_TLOG_DEBUG("Pool has volume overflow")
            .With("Volume", attributes.VolumeOverflow);
    }
}

void TCompositeElement::DistributeFreeVolume()
{
    const auto& Logger = GetLogger();
    auto& attributes = Attributes();

    TResourceVolume freeVolume = attributes.AcceptedFreeVolume;

    auto* thisPool = AsPool();
    if (thisPool && thisPool->GetIntegralGuaranteeType() != EIntegralGuaranteeType::None) {
        if (!freeVolume.IsZero()) {
            thisPool->IntegralResourcesState().AccumulatedVolume += freeVolume;
            YT_TLOG_DEBUG("Pool has accepted free volume")
                .With("FreeVolume", freeVolume);
        }
        return;
    }

    if (ShouldDistributeFreeVolumeAmongChildren() && !(freeVolume.IsZero() && attributes.ChildrenVolumeOverflow.IsZero())) {
        YT_TLOG_DEBUG("Distributing free volume among children")
            .With("FreeVolumeFromParent", freeVolume)
            .With("ChildrenVolumeOverflow", attributes.ChildrenVolumeOverflow);

        freeVolume += attributes.ChildrenVolumeOverflow;

        struct TChildAttributes {
            int Index;
            double Weight;
            TSchedulableAttributes* Attributes;
            double AcceptableVolumeToWeightRatio;
        };

        TResourceVolume::ForEachResource([&] (EJobResourceType /*resourceType*/, auto TResourceVolume::* resourceDataMember) {
            if (freeVolume.*resourceDataMember == static_cast<std::decay_t<decltype(freeVolume.*resourceDataMember)>>(0L)) {
                return;
            }
            std::vector<TChildAttributes> hungryChildren;
            auto weightSum = 0.0;
            for (int childIndex = 0; childIndex < GetChildCount(); ++childIndex) {
                auto& childAttributes = GetChild(childIndex)->Attributes();

                if (static_cast<double>(childAttributes.AcceptableVolume.*resourceDataMember) > Epsilon &&
                    childAttributes.TotalResourceFlowRatio > Epsilon)
                {
                    // Resource flow is taken as weight.
                    auto weight = childAttributes.TotalResourceFlowRatio;
                    hungryChildren.push_back(TChildAttributes{
                        .Index = childIndex,
                        .Weight = weight,
                        .Attributes = &childAttributes,
                        .AcceptableVolumeToWeightRatio = static_cast<double>(childAttributes.AcceptableVolume.*resourceDataMember) / weight,
                    });
                    weightSum += weight;
                }
            }

            // Children will be saturated in ascending order of |AcceptableVolumeToWeightRatio|.
            std::sort(
                hungryChildren.begin(),
                hungryChildren.end(),
                [] (const TChildAttributes& lhs, const TChildAttributes& rhs) {
                    return lhs.AcceptableVolumeToWeightRatio < rhs.AcceptableVolumeToWeightRatio;
                });

            auto it = hungryChildren.begin();
            // First we provide free volume to the pools that cannot fully consume the suggested volume.
            for (; it != hungryChildren.end(); ++it) {
                const auto suggestedFreeVolume = static_cast<double>(freeVolume.*resourceDataMember) * (it->Weight / weightSum);
                const auto acceptableVolume = it->Attributes->AcceptableVolume.*resourceDataMember;
                if (static_cast<decltype(acceptableVolume)>(suggestedFreeVolume) < acceptableVolume) {
                    break;
                }
                it->Attributes->AcceptedFreeVolume.*resourceDataMember = acceptableVolume;
                freeVolume.*resourceDataMember -= acceptableVolume;
                weightSum -= it->Weight;
            }

            // Then we provide free volume to remaining pools that will fully consume the suggested volume.
            for (; it != hungryChildren.end(); ++it) {
                auto suggestedFreeVolume = static_cast<double>(freeVolume.*resourceDataMember) * (it->Weight / weightSum);
                it->Attributes->AcceptedFreeVolume.*resourceDataMember = static_cast<std::remove_reference_t<decltype(freeVolume.*resourceDataMember)>>(suggestedFreeVolume);
            }
        });
    }

    for (int childIndex = 0; childIndex < GetChildCount(); ++childIndex) {
        GetChild(childIndex)->DistributeFreeVolume();
    }
}

////////////////////////////////////////////////////////////////////////////////

void TPool::InitIntegralPoolLists(TFairShareUpdateContext* context)
{
    switch (GetIntegralGuaranteeType()) {
        case EIntegralGuaranteeType::Burst:
            context->BurstPools.push_back(this);
            break;
        case EIntegralGuaranteeType::Relaxed:
            context->RelaxedPools.push_back(this);
            break;
        default:
            break;
    }
    TCompositeElement::InitIntegralPoolLists(context);
}

void TPool::UpdateAccumulatedResourceVolume(TFairShareUpdateContext* context)
{
    const auto& Logger = GetLogger();
    auto& attributes = Attributes();

    if (context->TotalResourceLimits == TJobResources()) {
        return;
    }

    if (!context->PreviousUpdateTime) {
        return;
    }

    auto periodSinceLastUpdate = context->Now - *context->PreviousUpdateTime;
    auto& integralResourcesState = IntegralResourcesState();

    auto oldVolume = integralResourcesState.AccumulatedVolume;
    auto poolCapacity = TResourceVolume(context->TotalResourceLimits * attributes.ResourceFlowRatio, context->Options.IntegralPoolCapacitySaturationPeriod);

    auto zero = TResourceVolume();
    integralResourcesState.AccumulatedVolume +=
        TResourceVolume(context->TotalResourceLimits, periodSinceLastUpdate) * attributes.ResourceFlowRatio;
    integralResourcesState.AccumulatedVolume -=
        TResourceVolume(context->TotalResourceLimits, periodSinceLastUpdate) * integralResourcesState.LastShareRatio;
    integralResourcesState.AccumulatedVolume = Max(integralResourcesState.AccumulatedVolume, zero);

    auto upperLimit = Max(oldVolume, poolCapacity);

    attributes.VolumeOverflow = Max(integralResourcesState.AccumulatedVolume - upperLimit, TResourceVolume());
    if (CanAcceptFreeVolume()) {
        attributes.AcceptableVolume = Max(poolCapacity - integralResourcesState.AccumulatedVolume, zero);
    }

    integralResourcesState.AccumulatedVolume = Min(integralResourcesState.AccumulatedVolume, upperLimit);

    YT_TLOG_DEBUG("Accumulated resource volume updated")
        .With("ResourceFlowRatio", attributes.ResourceFlowRatio)
        .With("PeriodSinceLastUpdateInSeconds", periodSinceLastUpdate.SecondsFloat())
        .With("TotalResourceLimits", context->TotalResourceLimits)
        .With("LastIntegralShareRatio", integralResourcesState.LastShareRatio)
        .With("PoolCapacity", poolCapacity)
        .With("OldVolume", oldVolume)
        .With("UpdatedVolume", integralResourcesState.AccumulatedVolume)
        .With("VolumeOverflow", attributes.VolumeOverflow)
        .With("AcceptableVolume", attributes.AcceptableVolume);
}

////////////////////////////////////////////////////////////////////////////////

void TRootElement::DetermineInferredStrongGuaranteeResources(TFairShareUpdateContext* context)
{
    Attributes().InferredStrongGuaranteeResources = context->TotalResourceLimits;

    TCompositeElement::DetermineInferredStrongGuaranteeResources(context);
}

bool TRootElement::IsRoot() const
{
    return true;
}

void TRootElement::UpdateCumulativeAttributes(TFairShareUpdateContext* context)
{
    TCompositeElement::UpdateCumulativeAttributes(context);

    Attributes().StrongGuaranteeShare = TResourceVector::Zero();
    for (int childIndex = 0; childIndex < GetChildCount(); ++childIndex) {
        const auto* child = GetChild(childIndex);
        Attributes().StrongGuaranteeShare += child->Attributes().StrongGuaranteeShare;
    }
}

void TRootElement::ValidatePoolConfigs(TFairShareUpdateContext* context)
{
    TCompositeElement::ValidatePoolConfigs(context);

    auto collectPoolIds = [] (const auto& poolCollection) {
        std::vector<std::string> poolIds;
        poolIds.reserve(std::ssize(poolCollection));
        for (auto* pool : poolCollection) {
            poolIds.push_back(pool->GetId());
        }
        return poolIds;
    };

    // TODO(eshcherbin): Add validation for integral pools as well?
    if (!context->NestedPromisedGuaranteeFairSharePools.empty()) {
        auto poolIds = collectPoolIds(context->NestedPromisedGuaranteeFairSharePools);
        context->Errors.push_back(
            TError(NVectorHdrf::EErrorCode::NestedPromisedGuaranteeFairSharePools,
                "Found pools with enabled promised guarantee fair share computation which are nested inside other such pools")
            .With("nested_promised_guarantee_fair_share_pools", poolIds));
    }

    if (!context->PriorityStrongGuaranteeAdjustmentPoolsWithoutDonor.empty()) {
        auto poolIds = collectPoolIds(context->PriorityStrongGuaranteeAdjustmentPoolsWithoutDonor);
        context->Errors.push_back(
            TError(NVectorHdrf::EErrorCode::PriorityStrongGuaranteeAdjustmentPoolsWithoutDonor,
                "Found pools with enabled priority strong guarantee adjustment which do not have a donor")
            .With("priority_pools_without_donors", poolIds));
    }
}

void TRootElement::ValidateAndAdjustSpecifiedGuarantees(TFairShareUpdateContext* context)
{
    auto totalResourceFlow = context->TotalResourceLimits * Attributes().TotalResourceFlowRatio;
    auto totalBurstResources = context->TotalResourceLimits * Attributes().TotalBurstRatio;
    TJobResources totalStrongGuaranteeResources;
    for (int childIndex = 0; childIndex < GetChildCount(); ++childIndex) {
        const auto* child = GetChild(childIndex);
        totalStrongGuaranteeResources += child->Attributes().InferredStrongGuaranteeResources;
    }

    if (!Dominates(context->TotalResourceLimits, totalStrongGuaranteeResources + totalResourceFlow)) {
        context->Errors.push_back(TError(NVectorHdrf::EErrorCode::PoolTreeGuaranteesOvercommit, "Strong guarantees and resource flows exceed total cluster resources")
            .With("total_strong_guarantee_resources", totalStrongGuaranteeResources)
            .With("total_resource_flow", totalResourceFlow)
            .With("total_cluster_resources", context->TotalResourceLimits));
    }

    if (!Dominates(context->TotalResourceLimits, totalStrongGuaranteeResources + totalBurstResources)) {
        context->Errors.push_back(TError(NVectorHdrf::EErrorCode::PoolTreeGuaranteesOvercommit, "Strong guarantees and burst guarantees exceed total cluster resources")
            .With("total_strong_guarantee_resources", totalStrongGuaranteeResources)
            .With("total_burst_resources", totalBurstResources)
            .With("total_cluster_resources", context->TotalResourceLimits));

        auto checkSum = [&] (double fitFactor) -> bool {
            auto sum = Attributes().StrongGuaranteeShare * fitFactor;
            for (const auto& pool : context->BurstPools) {
                sum += TResourceVector::FromDouble(pool->Attributes().BurstRatio) * fitFactor;
            }
            return Dominates(TResourceVector::Ones(), sum);
        };

        double fitFactor = FloatingPointInverseLowerBound(0.0, 1.0, checkSum);

        // NB(eshcherbin): Note that we validate the sum of InferredStrongGuaranteeResources but adjust StrongGuaranteeShare.
        // During validation we need to check the absolute values to handle corner cases correctly and always show the alert. See: YT-14758.
        // During adjustment we need to assure the invariants required for vector fair share computation.
        Attributes().StrongGuaranteeShare = Attributes().StrongGuaranteeShare * fitFactor;
        for (const auto& pool : context->BurstPools) {
            pool->Attributes().BurstRatio *= fitFactor;
        }
    }

    ComputeStrongGuaranteeShareByTier(context);
    AdjustStrongGuarantees(context);
    ComputeEstimatedGuaranteeShare(context);
}

void TRootElement::ComputeEstimatedGuaranteeShare(const TFairShareUpdateContext* context)
{
    Attributes().EstimatedGuaranteeShare = Attributes().StrongGuaranteeShare;

    TCompositeElement::ComputeEstimatedGuaranteeShare(context);
}

////////////////////////////////////////////////////////////////////////////////

bool TOperationElement::IsOperation() const
{
    return true;
}

void TOperationElement::ResetDiscreteDemand()
{
    TElement::ResetDiscreteDemand();
    DiscreteDemand_.reset();
}

void TOperationElement::UpdateCumulativeAttributes(TFairShareUpdateContext* context)
{
    TElement::UpdateCumulativeAttributes(context);

    if (!context->Options.EnableDiscreteFairShareRedistribution) {
        return;
    }

    if (const auto& steps = GetDiscreteDemandSteps()) {
        DiscreteDemand_.emplace(*steps, context->TotalResourceLimits);
        DiscreteDemand_->TrimToBudget(Attributes().LimitsShare);
    }
}

void TOperationElement::PrepareFairShareByFitFactor(TFairShareUpdateContext* context)
{
    TWallTimer timer;
    auto finally = Finally([&] {
        context->PrepareFairShareByFitFactorOperationsTotalTime += timer.GetElapsedCpuTime();
    });

    TVectorPiecewiseLinearFunction::TBuilder builder;

    if (!DiscreteDemand_ &&
        context->Options.EnableStepFunctionForGangOperations &&
        GetParentElement()->IsStepFunctionForGangOperationsEnabled() &&
        IsGangLike())
    {
        builder.PushSegment({0.0, TResourceVector::Zero()}, {1.0, TResourceVector::Zero()});
        builder.PushSegment({1.0, TResourceVector::Zero()}, {1.0, Attributes().DemandShare});
        builder.PushSegment({1.0, Attributes().DemandShare}, {2.0, Attributes().DemandShare});
    } else {
        // First we try to satisfy the current usage by giving equal fair share for each resource.
        // More precisely, for fit factor 0 <= f <= 1, fair share for resource r will be equal to min(usage[r], f * maxUsage).
        double maxUsage = MaxComponent(Attributes().UsageShare);
        if (maxUsage == 0.0) {
            builder.PushSegment({0.0, TResourceVector::Zero()}, {1.0, TResourceVector::Zero()});
        } else {
            TCompactVector<double, ResourceCount> sortedUsage(Attributes().UsageShare.begin(), Attributes().UsageShare.end());
            std::sort(sortedUsage.begin(), sortedUsage.end());

            builder.AddPoint({0.0, TResourceVector::Zero()});
            double previousUsageFitFactor = 0.0;
            for (auto usage : sortedUsage) {
                double currentUsageFitFactor = usage / maxUsage;
                if (currentUsageFitFactor > previousUsageFitFactor) {
                    builder.AddPoint({
                        currentUsageFitFactor,
                        TResourceVector::Min(TResourceVector::FromDouble(usage), Attributes().UsageShare)});
                    previousUsageFitFactor = currentUsageFitFactor;
                }
            }
            YT_VERIFY(previousUsageFitFactor == 1.0);
        }

        // After that we just give fair share proportionally to the remaining demand.
        builder.PushSegment({{1.0, Attributes().UsageShare}, {2.0, Attributes().DemandShare}});
    }

    FairShareByFitFactor_ = builder.Finish();
}

void TOperationElement::ComputeAndSetFairShare(double suggestion, EFairShareType fairShareType, TFairShareUpdateContext* /*context*/)
{
    auto fairShare = FairShareBySuggestion_->ValueAt(suggestion);
    Attributes().SetDetailedFairShare(fairShare, fairShareType);
    CheckFairShareFeasibility(fairShareType);

    if (AreDetailedLogsEnabled()) {
        const auto& Logger = GetLogger();

        const auto fsbsSegment = FairShareBySuggestion_->SegmentAt(suggestion);
        const auto fitFactor = MaxFitFactorBySuggestion_->ValueAt(suggestion);
        const auto fsbffSegment = FairShareByFitFactor_->SegmentAt(fitFactor);

        YT_TLOG_DEBUG("Updated operation fair share")
            .With("FairShareType", fairShareType)
            .WithFormat("Suggestion", "%.10g", suggestion)
            .WithFormat("UsedFairShare", "%.10g", fairShare)
            .WithFormat("FSBSSegmentArguments", "{%.10g, %.10g}", fsbsSegment.LeftBound(), fsbsSegment.RightBound())
            .WithFormat("FSBSSegmentValues", "{%.10g, %.10g}", fsbsSegment.LeftValue(), fsbsSegment.RightValue())
            .WithFormat("FitFactor", "%.10g", fitFactor)
            .WithFormat("FSBFFSegmentArguments", "{%.10g, %.10g}", fsbffSegment.LeftBound(), fsbffSegment.RightBound())
            .WithFormat("FSBFFSegmentValues", "{%.10g, %.10g}", fsbffSegment.LeftValue(), fsbffSegment.RightValue());
    }
}

void TOperationElement::ComputeAndSetFairShare(TResourceVector suggestedFairShare, EFairShareType fairShareType, TFairShareUpdateContext* /*context*/)
{
    Attributes().SetDetailedFairShare(suggestedFairShare, fairShareType);
    CheckFairShareFeasibility(fairShareType);

    if (AreDetailedLogsEnabled()) {
        const auto& Logger = GetLogger();

        YT_TLOG_DEBUG("Updated operation fair share")
            .With("FairShareType", fairShareType)
            .With("SuggestedFairShare", suggestedFairShare)
            .With("FairShareBySuggestion", FairShareBySuggestion_)
            .With("MaxFitFactorBySuggestion", MaxFitFactorBySuggestion_)
            .With("FairShareByFitFactor", FairShareByFitFactor_);
    }
}

void TOperationElement::ComputePromisedGuaranteeFairShare(TFairShareUpdateContext* /*context*/)
{ }

TResourceVector TOperationElement::ComputeLimitsShare(const TFairShareUpdateContext* context) const
{
    return TResourceVector::Min(TElement::ComputeLimitsShare(context), GetBestAllocationShare());
}

void TOperationElement::ComputeStrongGuaranteeShareByTier(const TFairShareUpdateContext* /*context*/)
{
    // Operations never receive a strong guarantee, so they don't contribute to any tier.
}

////////////////////////////////////////////////////////////////////////////////

TFairShareUpdateContext::TFairShareUpdateContext(
    const TFairShareUpdateOptions& options,
    const TJobResources totalResourceLimits,
    const TInstant now,
    const std::optional<TInstant> previousUpdateTime)
    : Options(options)
    , TotalResourceLimits(totalResourceLimits)
    , AdaptiveEpsilon(TResourceVector::ComputeAdaptiveEpsilon(TotalResourceLimits))
    , Now(now)
    , PreviousUpdateTime(previousUpdateTime)
{ }

////////////////////////////////////////////////////////////////////////////////

TFairShareUpdateExecutor::TFairShareUpdateExecutor(
    const TRootElementPtr& rootElement,
    TFairShareUpdateContext* context,
    const std::optional<NLogging::TLoggingTagList>& loggingTags)
    : RootElement_(rootElement)
    , Logger(FairShareLogger)
    , Context_(context)
{
    if (loggingTags) {
        Logger.AddTags(*loggingTags);
    }
}

/// Steps of fair share update:
///
/// 1. Initialize burst and relaxed pool lists. This is a single pass through the tree.
///
/// 2. Update attributes needed for calculation of fair share (LimitsShare, DemandShare, UsageShare, StrongGuaranteeShare and others);
///
/// 3. Consume and refill accumulated resource volume of integral pools.
///   The amount of resources consumed by a pool is based on its integral guarantee share since the last fair share update.
///   Refilling is based on the resource flow ratio which was calculated in the previous step.
///
/// 4. Validate that the sum of burst and strong guarantee shares meet the total resources and that the strong guarantee share of every pool meets the limits share of that pool.
///   Shrink the guarantees in case of limits violations.
///
/// 5. Calculate integral shares for burst pools.
///   We temporarily increase the pool's resource guarantees by burst guarantees, and calculate how many resources the pool would consume within these extended guarantees.
///   Then we subtract the pool's strong guarantee share from the consumed resources to estimate the integral shares.
///   Descendants of burst pools have their fair share functions built on this step.
///
/// 6. Estimate the amount of available resources after satisfying strong and burst guarantees of all pools.
///
/// 7. Distribute available resources among the relaxed pools using binary search.
///   We build fair share functions for descendants of relaxed pools in this step.
///
/// 8. Build fair share functions and compute final fair shares of all pools.
///   The weight proportional component emerges here.
///
/// 9. In discrete mode, save continuous shares, round down to whole steps and redistribute remainders bottom-up.
void TFairShareUpdateExecutor::Run()
{
    TWallTimer timer;

    RootElement_->ValidatePoolConfigs(Context_);

    RootElement_->DetermineInferredStrongGuaranteeResources(Context_);
    RootElement_->InitIntegralPoolLists(Context_);
    RootElement_->UpdateCumulativeAttributes(Context_);
    ConsumeAndRefillIntegralPools();
    RootElement_->ValidateAndAdjustSpecifiedGuarantees(Context_);

    // NB: This must happen before the integral passes. They prepare and cache fair share functions for the
    // whole subtree of each integral pool and reset only the integral pool itself, so a FIFO pool nested
    // inside such a subtree would keep a function built from the old order while the top-down pass indexes
    // the new one. Here nothing is prepared yet.
    for (auto* fifoPool : Context_->FifoPools) {
        fifoPool->ReorderFifoChildrenForGuaranteeUtilization(Context_);
    }

    UpdateBurstPoolIntegralShares();
    UpdateRelaxedPoolIntegralShares();

    RootElement_->PrepareFairShareFunctions(Context_);
    {
        TWallTimer timer;
        if (Context_->Options.EnableImprovedFairShareByFitFactorComputation) {
            RootElement_->ComputeAndSetFairShare(RootElement_->FairShareBySuggestion_->ValueAt(1.0), EFairShareType::Regular, Context_);
        } else {
            RootElement_->ComputeAndSetFairShare(/*suggestion*/ 1.0, EFairShareType::Regular, Context_);
        }
        Context_->ComputeAndSetFairShareTotalTime = timer.GetElapsedCpuTime();
    }

    RootElement_->ComputePromisedGuaranteeFairShare(Context_);

    UpdateRootFairShare();

    if (Context_->Options.EnableDiscreteFairShareRedistribution) {
        TWallTimer timer;
        TDiscreteFairShareUpdateExecutor discreteExecutor(RootElement_, Context_->AdaptiveEpsilon);
        discreteExecutor.Initialize();
        discreteExecutor.Run();
        Context_->DiscreteFairShareTotalTime = timer.GetElapsedCpuTime();
    }

    auto totalDuration = timer.GetElapsedCpuTime();

    YT_TLOG_DEBUG("Finished updating fair share")
        .With("TotalTime", CpuDurationToDuration(totalDuration).MicroSeconds())
        .With("PrepareFairShareByFitFactorTotalTime", CpuDurationToDuration(Context_->PrepareFairShareByFitFactorTotalTime).MicroSeconds())
        .With(
            "PrepareFairShareByFitFactorOperationsTotalTime",
            CpuDurationToDuration(Context_->PrepareFairShareByFitFactorOperationsTotalTime).MicroSeconds())
        .With("PrepareFairShareByFitFactorFifoTotalTime", CpuDurationToDuration(Context_->PrepareFairShareByFitFactorFifoTotalTime).MicroSeconds())
        .With(
            "PrepareFairShareByFitFactorNormalTotalTime",
            CpuDurationToDuration(Context_->PrepareFairShareByFitFactorNormalTotalTime).MicroSeconds())
        .With("PrepareMaxFitFactorBySuggestionTotalTime", CpuDurationToDuration(Context_->PrepareMaxFitFactorBySuggestionTotalTime).MicroSeconds())
        .With("PointwiseMinTotalTime", CpuDurationToDuration(Context_->PointwiseMinTotalTime).MicroSeconds())
        .With("ComposeTotalTime", CpuDurationToDuration(Context_->ComposeTotalTime).MicroSeconds())
        .With("CompressFunctionTotalTime", CpuDurationToDuration(Context_->CompressFunctionTotalTime).MicroSeconds())
        .With("ComputeAndSetFairShareTotalTime", CpuDurationToDuration(Context_->ComputeAndSetFairShareTotalTime).MicroSeconds())
        .With("DiscreteFairShareTotalTime", CpuDurationToDuration(Context_->DiscreteFairShareTotalTime).MicroSeconds());
}

void TFairShareUpdateExecutor::UpdateBurstPoolIntegralShares()
{
    for (auto& burstPool : Context_->BurstPools) {
        auto integralRatio = std::min(burstPool->Attributes().BurstRatio, GetIntegralShareRatioByVolume(burstPool));
        auto proposedIntegralShare = TResourceVector::Min(
            TResourceVector::FromDouble(integralRatio),
            GetHierarchicalAvailableLimitsShare(burstPool));
        YT_VERIFY(Dominates(proposedIntegralShare, TResourceVector::Zero()));

        proposedIntegralShare = AdjustProposedIntegralShare(
            burstPool->Attributes().LimitsShare,
            burstPool->Attributes().StrongGuaranteeShare,
            proposedIntegralShare);

        burstPool->Attributes().ProposedIntegralShare = proposedIntegralShare;
        burstPool->PrepareFairShareFunctions(Context_);
        burstPool->Attributes().ProposedIntegralShare = TResourceVector::Zero();

        auto fairShareWithinGuarantees = burstPool->FairShareBySuggestion_->ValueAt(0.0);
        auto integralShare = TResourceVector::Max(fairShareWithinGuarantees - burstPool->Attributes().StrongGuaranteeShare, TResourceVector::Zero());
        IncreaseHierarchicalIntegralShare(burstPool, integralShare);
        burstPool->ResetFairShareFunctions();
        burstPool->IntegralResourcesState().LastShareRatio = MaxComponent(integralShare);

        YT_TLOG_DEBUG("Provided integral share for burst pool")
            .With("Pool", burstPool->GetId())
            .With("ShareRatioByVolume", GetIntegralShareRatioByVolume(burstPool))
            .With("ProposedIntegralShare", proposedIntegralShare)
            .With("FSWithinGuarantees", fairShareWithinGuarantees)
            .With("IntegralShare", integralShare);
    }
}

void TFairShareUpdateExecutor::UpdateRelaxedPoolIntegralShares()
{
    if (Context_->RelaxedPools.empty()) {
        return;
    }

    auto availableShare = TResourceVector::Ones();
    for (int childIndex = 0; childIndex < RootElement_->GetChildCount(); ++childIndex) {
        const auto* child = RootElement_->GetChild(childIndex);
        auto usedShare = TResourceVector::Min(child->Attributes().GetGuaranteeShare(), child->Attributes().DemandShare);
        availableShare -= usedShare;
    }
    // Clamp to zero to handle guarantee overcommitment cases.
    availableShare = TResourceVector::Max(availableShare, TResourceVector::Zero());

    std::vector<TPool*> relaxedPools;
    std::vector<double> weights;
    std::vector<TResourceVector> originalLimits;
    for (auto& relaxedPool : Context_->RelaxedPools) {
        double integralShareRatio = GetIntegralShareRatioByVolume(relaxedPool);
        if (integralShareRatio == 0) {
            continue;
        }
        relaxedPools.push_back(relaxedPool);
        weights.push_back(integralShareRatio);
        originalLimits.push_back(relaxedPool->Attributes().LimitsShare);

        // It is incorporated version of this method below.
        // relaxedPool->ApplyLimitsForRelaxedPool();
        {
            auto relaxedPoolLimit = TResourceVector::Min(
                TResourceVector::FromDouble(integralShareRatio),
                relaxedPool->GetIntegralShareLimitForRelaxedPool());
            relaxedPoolLimit += relaxedPool->Attributes().StrongGuaranteeShare;
            relaxedPool->Attributes().LimitsShare = TResourceVector::Min(relaxedPool->Attributes().LimitsShare, relaxedPoolLimit);
        }

        relaxedPool->PrepareFairShareFunctions(Context_);
    }

    if (relaxedPools.empty()) {
        return;
    }

    double minWeight = *std::min_element(weights.begin(), weights.end());
    YT_VERIFY(minWeight > 0);
    for (auto& weight : weights) {
        weight = weight / minWeight;
    }

    auto checkFitFactor = [&] (double fitFactor) {
        TResourceVector fairShareResult;
        for (int index = 0; index < std::ssize(relaxedPools); ++index) {
            auto suggestion = std::min(1.0, fitFactor * weights[index]);
            auto fairShare = relaxedPools[index]->FairShareBySuggestion_->ValueAt(suggestion);
            fairShareResult += TResourceVector::Max(fairShare - relaxedPools[index]->Attributes().StrongGuaranteeShare, TResourceVector::Zero());
        }

        return Dominates(availableShare, fairShareResult);
    };

    auto fitFactor = FloatingPointInverseLowerBound(
        /* lo */ 0.0,
        /* hi */ 1.0,
        /* predicate */ checkFitFactor);

    for (int index = 0; index < std::ssize(relaxedPools); ++index) {
        auto weight = weights[index];
        const auto& relaxedPool = relaxedPools[index];
        auto suggestion = std::min(1.0, fitFactor * weight);
        auto fairShareWithinGuarantees = relaxedPool->FairShareBySuggestion_->ValueAt(suggestion);

        auto integralShare = TResourceVector::Max(fairShareWithinGuarantees - relaxedPool->Attributes().StrongGuaranteeShare, TResourceVector::Zero());

        relaxedPool->Attributes().LimitsShare = originalLimits[index];

        auto limitedIntegralShare = TResourceVector::Min(
            integralShare,
            GetHierarchicalAvailableLimitsShare(relaxedPool));
        YT_VERIFY(Dominates(limitedIntegralShare, TResourceVector::Zero()));
        IncreaseHierarchicalIntegralShare(relaxedPool, limitedIntegralShare);
        relaxedPool->ResetFairShareFunctions();
        relaxedPool->IntegralResourcesState().LastShareRatio = MaxComponent(limitedIntegralShare);

        YT_TLOG_DEBUG("Provided integral share for relaxed pool")
            .With("Pool", relaxedPool->GetId())
            .With("ShareRatioByVolume", GetIntegralShareRatioByVolume(relaxedPool))
            .With("Suggestion", suggestion)
            .With("FSWithinGuarantees", fairShareWithinGuarantees)
            .With("IntegralShare", integralShare)
            .With("LimitedIntegralShare", limitedIntegralShare);
    }
}

void TFairShareUpdateExecutor::ConsumeAndRefillIntegralPools()
{
    for (auto* pool : Context_->BurstPools) {
        pool->UpdateAccumulatedResourceVolume(Context_);
    }
    for (auto* pool : Context_->RelaxedPools) {
        pool->UpdateAccumulatedResourceVolume(Context_);
    }

    RootElement_->UpdateOverflowAndAcceptableVolumesRecursively();
    RootElement_->DistributeFreeVolume();
}

void TFairShareUpdateExecutor::UpdateRootFairShare()
{
    // Make fair share at root equal to sum of children.
    TResourceVector totalUsedStrongGuaranteeShare;
    TResourceVector totalFairShare;
    for (int childIndex = 0; childIndex < RootElement_->GetChildCount(); ++childIndex) {
        const auto* child = RootElement_->GetChild(childIndex);
        totalUsedStrongGuaranteeShare += child->Attributes().FairShare.StrongGuarantee;
        totalFairShare += child->Attributes().FairShare.Total;
    }

    // NB(eshcherbin): In order to compute the detailed fair share components correctly,
    // we need to set |Attributes_.StrongGuaranteeShare| to the actual used strong guarantee share before calling |SetDetailedFairShare|.
    // However, afterwards it seems more natural to restore the previous value, which shows
    // the total configured strong guarantee shares in the tree.
    {
        auto staticStrongGuaranteeShare = RootElement_->Attributes().StrongGuaranteeShare;
        RootElement_->Attributes().StrongGuaranteeShare = totalUsedStrongGuaranteeShare;
        RootElement_->Attributes().SetDetailedFairShare(totalFairShare);
        RootElement_->Attributes().StrongGuaranteeShare = staticStrongGuaranteeShare;
    }
}

double TFairShareUpdateExecutor::GetIntegralShareRatioByVolume(const TPool* pool) const
{
    const auto& accumulatedVolume = pool->IntegralResourcesState().AccumulatedVolume;
    return accumulatedVolume.GetMinResourceRatio(Context_->TotalResourceLimits) /
        Context_->Options.IntegralSmoothPeriod.SecondsFloat();
}

TResourceVector TFairShareUpdateExecutor::GetHierarchicalAvailableLimitsShare(const TElement* element) const
{
    auto* current = element;
    auto resultLimitsShare = TResourceVector::Ones();
    while (!current->IsRoot()) {
        const auto& limitsShare = current->Attributes().LimitsShare;
        const auto& guaranteeShare = current->Attributes().GetGuaranteeShare();

        resultLimitsShare = TResourceVector::Min(resultLimitsShare, limitsShare - guaranteeShare);
        YT_VERIFY(Dominates(resultLimitsShare, TResourceVector::Zero()));

        current = current->GetParentElement();
    }

    return resultLimitsShare;
}

void TFairShareUpdateExecutor::IncreaseHierarchicalIntegralShare(TElement* element, const TResourceVector& delta)
{
    auto* current = element;
    while (current) {
        // We allow guarantee share overcommit at root, because some part of strong guarantees can be reused as a relaxed integral share.
        auto increasedProposedIntegralShare = current->Attributes().ProposedIntegralShare + delta;
        if (!current->IsRoot()) {
            increasedProposedIntegralShare = AdjustProposedIntegralShare(
                current->Attributes().LimitsShare,
                current->Attributes().StrongGuaranteeShare,
                increasedProposedIntegralShare);
        }

        current->Attributes().ProposedIntegralShare = increasedProposedIntegralShare;
        current = current->GetParentElement();
    }
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NVectorHdrf
