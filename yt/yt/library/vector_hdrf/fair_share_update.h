#pragma once

#include "public.h"

#include "discrete_demand.h"
#include "job_resources.h"
#include "resource_vector.h"
#include "resource_volume.h"

#include <yt/yt/core/logging/log.h>

#include <yt/yt/core/profiling/timing.h>

#include <library/cpp/yt/containers/enum_indexed_array.h>

#include <library/cpp/yt/misc/property.h>

namespace NYT::NVectorHdrf {

////////////////////////////////////////////////////////////////////////////////

class TFairShareUpdateExecutor;
class TDiscreteFairShareUpdateExecutor;
struct TFairShareUpdateContext;

class TElement;
class TCompositeElement;
class TPool;
class TRootElement;
class TOperationElement;

////////////////////////////////////////////////////////////////////////////////

struct TDetailedFairShare
{
    TResourceVector StrongGuarantee = {};
    TResourceVector IntegralGuarantee = {};
    TResourceVector WeightProportional = {};
    TResourceVector Total = {};
    //! Present only when redistribution contributed a nonzero share.
    std::optional<TResourceVector> Redistributed = {};
};

void FormatValue(TStringBuilderBase* builder, const TDetailedFairShare& detailedFairShare, TStringBuf /*spec*/);

////////////////////////////////////////////////////////////////////////////////

struct TIntegralResourcesState
{
    TResourceVolume AccumulatedVolume;
    double LastShareRatio = 0.0;
};

////////////////////////////////////////////////////////////////////////////////

struct TFairShareFunctionsStatistics
{
    const int FairShareBySuggestionSize;
    const int FairShareByFitFactorSize;
    const int MaxFitFactorBySuggestionSize;
};

////////////////////////////////////////////////////////////////////////////////

// TODO(eshcherbin): Sadly, this struct has to become class.
struct TSchedulableAttributes
{
    EJobResourceType DominantResource = EJobResourceType::Cpu;

    TDetailedFairShare FairShare;
    TDetailedFairShare PromisedGuaranteeFairShare;
    //! Regular result before rounding; populated only when discrete mode is enabled.
    TResourceVector ContinuousFairShare;
    TResourceVector UsageShare;
    TResourceVector DemandShare;
    TResourceVector LimitsShare;
    TResourceVector StrongGuaranteeShare;
    TEnumIndexedArray<EStrongGuaranteeTier, TResourceVector> StrongGuaranteeShareByTier;
    TResourceVector ProposedIntegralShare;
    TResourceVector EstimatedGuaranteeShare;

    TResourceVolume VolumeOverflow;
    TResourceVolume AcceptableVolume;
    TResourceVolume AcceptedFreeVolume;
    TResourceVolume ChildrenVolumeOverflow;

    TJobResources InferredStrongGuaranteeResources;

    double BurstRatio = 0.0;
    double TotalBurstRatio = 0.0;
    double ResourceFlowRatio = 0.0;
    double TotalResourceFlowRatio = 0.0;

    std::optional<int> FifoIndex;

    //! Position actually used during this fair share update, set only when the children of a FIFO pool were
    //! reordered to improve guarantee utilization. Empty means the update used |FifoIndex| as is.
    std::optional<int> EffectiveFifoIndex;

    TResourceVector GetGuaranteeShare() const;

    const TDetailedFairShare& GetFairShare(EFairShareType type = EFairShareType::Regular) const;
    TDetailedFairShare& GetFairShare(EFairShareType type = EFairShareType::Regular);
    void SetDetailedFairShare(const TResourceVector& fairShare, EFairShareType type = EFairShareType::Regular);
    void SetDiscreteDetailedFairShare(
        TResourceVector baseFairShare,
        TResourceVector totalFairShare);

private:
    TDetailedFairShare TSchedulableAttributes::* GetFairShareField(EFairShareType type) const;
};

////////////////////////////////////////////////////////////////////////////////

//! Adjusts |proposedIntegralShare| so that the total guarantee share does not exceed limits share.
//! If |strongGuaranteeShare| + |proposedIntegralShare| <= |limitShare|, returns |proposedIntegralShare|.
//! Otherwise (due to a precision error), slightly decreases components of |proposedIntegralShare| until the inequality holds
//! and returns the resulting vector.
TResourceVector AdjustProposedIntegralShare(
    const TResourceVector& limitsShare,
    const TResourceVector& strongGuaranteeShare,
    TResourceVector proposedIntegralShare);

////////////////////////////////////////////////////////////////////////////////

class TElement
    : public virtual TRefCounted
{
public:
    virtual const TJobResources& GetResourceDemand() const = 0;
    virtual const TJobResources& GetResourceUsageAtUpdate() const = 0;
    // New method - should incapsulate ResourceLimits_ calculation logic and BestAllocation logic for operations.
    virtual const TJobResources& GetResourceLimits() const = 0;

    virtual const TJobResourcesConfig* GetStrongGuaranteeResourcesConfig() const = 0;
    virtual double GetWeight() const = 0;

    virtual TSchedulableAttributes& Attributes() = 0;
    virtual const TSchedulableAttributes& Attributes() const = 0;

    virtual TCompositeElement* GetParentElement() const = 0;

    virtual bool IsRoot() const;
    virtual bool IsOperation() const;
    TCompositeElement* AsCompositeElement();
    TPool* AsPool();
    TOperationElement* AsOperation();

    virtual std::string GetId() const = 0;

    virtual const NLogging::TLogger& GetLogger() const = 0;
    virtual bool AreDetailedLogsEnabled() const = 0;

    // These methods are public for testing purposes.
    void ResetFairShareFunctions();
    virtual void ResetDiscreteDemand();

    // Used for diagnostics.
    std::optional<TFairShareFunctionsStatistics> GetFairShareFunctionsStatistics() const;

protected:
    //! These methods are only available after fair share update.
    TResourceVector ComputeLimitedDemandShare() const;

private:
    bool AreFairShareFunctionsPrepared_ = false;
    std::optional<TVectorPiecewiseLinearFunction> FairShareByFitFactor_;
    std::optional<TVectorPiecewiseLinearFunction> FairShareBySuggestion_;
    std::optional<TScalarPiecewiseLinearFunction> MaxFitFactorBySuggestion_;

    // Includes the rounded fair share and locally redistributed steps
    // up to the pool's guarantees. Any excess and all steps funded
    // by ancestors count as Redistributed.
    TResourceVector LocallyDistributedFairShare_;
    TResourceVector CurrentDiscreteFairShare_;
    TResourceVector DiscreteRemainder_;
    TResourceVector MinDiscreteStepShare_ = TResourceVector::Infinity();
    TResourceVector MaxDiscreteStepShare_;

    TOperationElement* BestDiscreteCandidate_ = nullptr;
    std::optional<int> DiscreteHeapIndex_;

    virtual void PrepareFairShareFunctions(TFairShareUpdateContext* context);
    virtual void PrepareFairShareByFitFactor(TFairShareUpdateContext* context) = 0;
    void PrepareMaxFitFactorBySuggestion(TFairShareUpdateContext* context);

    virtual void DetermineInferredStrongGuaranteeResources(TFairShareUpdateContext* context);
    virtual void UpdateCumulativeAttributes(TFairShareUpdateContext* context);

    virtual void ComputeAndSetFairShare(double suggestion, EFairShareType fairShareType, TFairShareUpdateContext* context) = 0;

    virtual void ComputeAndSetFairShare(TResourceVector suggestedFairShare, EFairShareType fairShareType, TFairShareUpdateContext* context) = 0;

    virtual void ComputePromisedGuaranteeFairShare(TFairShareUpdateContext* context) = 0;

    void CheckFairShareFeasibility(EFairShareType fairShareType) const;

    virtual TResourceVector ComputeLimitsShare(const TFairShareUpdateContext* context) const;
    void UpdateAttributes(const TFairShareUpdateContext* context);

    TResourceVector GetVectorSuggestion(double suggestion) const;

    virtual void ValidatePoolConfigs(TFairShareUpdateContext* context);

    virtual void ComputeStrongGuaranteeShareByTier(const TFairShareUpdateContext* context) = 0;
    virtual void AdjustStrongGuarantees(const TFairShareUpdateContext* context);
    virtual void ComputeEstimatedGuaranteeShare(const TFairShareUpdateContext* context);

    virtual void InitIntegralPoolLists(TFairShareUpdateContext* context);
    virtual void DistributeFreeVolume();

    friend class TCompositeElement;
    friend class TPool;
    friend class TRootElement;
    friend class TOperationElement;
    friend class TFairShareUpdateExecutor;
    friend class TDiscreteFairShareUpdateExecutor;
};

DECLARE_REFCOUNTED_CLASS(TElement)
DEFINE_REFCOUNTED_TYPE(TElement)

////////////////////////////////////////////////////////////////////////////////

class TCompositeElement
    : public virtual TElement
{
public:
    virtual TElement* GetChild(int index) = 0;
    virtual const TElement* GetChild(int index) const = 0;
    virtual int GetChildCount() const = 0;

    virtual ESchedulingMode GetMode() const = 0;
    virtual bool HasHigherPriorityInFifoMode(const TElement* lhs, const TElement* rhs) const = 0;

    virtual double GetSpecifiedBurstRatio() const = 0;
    virtual double GetSpecifiedResourceFlowRatio() const = 0;

    virtual bool IsStepFunctionForGangOperationsEnabled() const = 0;

    //! Allows a FIFO pool to reorder its children so that the ones fitting into its strong guarantee
    //! are considered first. Only affects the order used during the fair share update.
    virtual bool IsFifoChildrenReorderingForGuaranteeUtilizationEnabled() const = 0;

    virtual bool CanAcceptFreeVolume() const = 0;
    virtual bool ShouldDistributeFreeVolumeAmongChildren() const = 0;

    virtual bool IsPromisedGuaranteeFairShareComputationEnabled() const = 0;

    virtual bool IsPriorityStrongGuaranteeAdjustmentEnabled() const = 0;
    virtual bool IsPriorityStrongGuaranteeAdjustmentDonorshipEnabled() const = 0;

    void ResetDiscreteDemand() override;

private:
    using TChildSuggestions = std::vector<double>;
    using TChildSuggestionShares = std::vector<TResourceVector>;

    std::vector<TElement*> SortedChildren_;

    std::vector<TElement*> DiscreteCandidateHeap_;

    std::optional<std::vector<TVectorPiecewiseLinearFunction>> ChildFairSharesByFitFactor_;

    bool IsLeaf_ = false;

    void PrepareFairShareFunctions(TFairShareUpdateContext* context) override;
    void PrepareFairShareByFitFactor(TFairShareUpdateContext* context) override;
    void PrepareFairShareByFitFactorFifo(TFairShareUpdateContext* context);
    void PrepareFairShareByFitFactorNormal(TFairShareUpdateContext* context);

    void ValidatePoolConfigs(TFairShareUpdateContext* context) override;

    void ComputeStrongGuaranteeShareByTier(const TFairShareUpdateContext* context) override;
    void AdjustStrongGuarantees(const TFairShareUpdateContext* context) override;
    void ComputeEstimatedGuaranteeShare(const TFairShareUpdateContext* context) override;

    void InitIntegralPoolLists(TFairShareUpdateContext* context) override;
    void DetermineInferredStrongGuaranteeResources(TFairShareUpdateContext* context) override;
    void DetermineImplicitInferredStrongGuaranteeResources(
        const TJobResources& totalExplicitChildrenGuaranteeResources,
        TFairShareUpdateContext* context);
    void UpdateCumulativeAttributes(TFairShareUpdateContext* context) override;
    void UpdateOverflowAndAcceptableVolumesRecursively();
    void DistributeFreeVolume() override;

    void ComputeAndSetFairShare(double suggestion, EFairShareType fairShareType, TFairShareUpdateContext* context) override;
    void ComputeAndSetFairShare(TResourceVector suggestedFairShare, EFairShareType fairShareType, TFairShareUpdateContext* context) override;

    bool ShouldComputePromisedGuaranteeFairShare(const TFairShareUpdateContext* context) const;
    void ComputePromisedGuaranteeFairShare(TFairShareUpdateContext* context) override;

    void PrepareFifoPool();

    void ReorderFifoChildrenForGuaranteeUtilization(TFairShareUpdateContext* context);
    std::vector<TElement*> GetReorderedFifoChildrenForGuaranteeUtilization(
        const TFairShareUpdateContext* context) const;

    double GetMinChildWeight() const;

    /// strict_mode = true means that a caller guarantees that the sum predicate is true at least for fit factor = 0.0.
    /// strict_mode = false means that if the sum predicate is false for any fit factor, we fit children to the least possible sum
    /// (i. e. use fit factor = 0.0)
    template <class TValue, class TGetter, class TSetter>
    TValue ComputeByFitting(
        const TGetter& getter,
        const TSetter& setter,
        TValue maxSum,
        bool strictMode = true);

    TChildSuggestions GetChildSuggestionsFifo(double fitFactor);
    TChildSuggestions GetChildSuggestionsNormal(double fitFactor);

    TChildSuggestionShares GetChildSuggestionSharesFifo(double fitFactor);
    TChildSuggestionShares GetChildSuggestionSharesNormal(double fitFactor);

    void ComputeImprovedFairShareByFitFactor(const std::vector<TVectorPiecewiseLinearFunction>& childrenFunctions);
    void ComputeFastFifoFairShareByFitFactor();

    friend class TPool;
    friend class TRootElement;
    friend class TFairShareUpdateExecutor;
    friend class TDiscreteFairShareUpdateExecutor;
    friend class TFairShareUpdateTest;
};

DECLARE_REFCOUNTED_CLASS(CompositeElement)
DEFINE_REFCOUNTED_TYPE(TCompositeElement)

////////////////////////////////////////////////////////////////////////////////

class TPool
    : public virtual TCompositeElement
{
public:
    // NB: It is combination of options on pool and on tree.
    virtual TResourceVector GetIntegralShareLimitForRelaxedPool() const = 0;

    virtual const TIntegralResourcesState& IntegralResourcesState() const = 0;
    virtual TIntegralResourcesState& IntegralResourcesState() = 0;

    virtual EIntegralGuaranteeType GetIntegralGuaranteeType() const = 0;

private:
    void InitIntegralPoolLists(TFairShareUpdateContext* context) override;

    void UpdateAccumulatedResourceVolume(TFairShareUpdateContext* context);

    friend class TFairShareUpdateExecutor;
};

DECLARE_REFCOUNTED_CLASS(TPool)
DEFINE_REFCOUNTED_TYPE(TPool)

////////////////////////////////////////////////////////////////////////////////

class TRootElement
    : public virtual TCompositeElement
{
public:
    bool IsRoot() const override;

private:
    void DetermineInferredStrongGuaranteeResources(TFairShareUpdateContext* context) override;
    void UpdateCumulativeAttributes(TFairShareUpdateContext* context) override;

    void ValidatePoolConfigs(TFairShareUpdateContext* context) override;

    void ValidateAndAdjustSpecifiedGuarantees(TFairShareUpdateContext* context);
    void ComputeEstimatedGuaranteeShare(const TFairShareUpdateContext* context) override;

    friend class TElement;
    friend class TCompositeElement;
    friend class TFairShareUpdateExecutor;
};

DECLARE_REFCOUNTED_CLASS(TRootElement)
DEFINE_REFCOUNTED_TYPE(TRootElement)

////////////////////////////////////////////////////////////////////////////////

class TOperationElement
    : public virtual TElement
{
public:
    //! Normalized #GetDiscreteDemandSteps(), greedily limited to the operation's effective limits.
    //! Counts track units remaining after discrete allocation.
    //! Only available after fair share update.
    DEFINE_BYREF_RO_PROPERTY(std::optional<TDiscreteDemand>, DiscreteDemand);

public:
    bool IsOperation() const override;
    void ResetDiscreteDemand() override;

    virtual TResourceVector GetBestAllocationShare() const = 0;

    // TODO(yaishenka): Switch to GetStartTime() and remove the YT scheduler wrapper.
    // Update NDistBuild::NScheduler::NEmulator::TBuild::GetStartTime() to return TInstant by value and add override.
    virtual TInstant GetOperationStartTime() const = 0;

    // TODO(eshcherbin): Choose better name.
    virtual bool IsGangLike() const = 0;

    //! Returns std::nullopt if the operation does not use discrete allocation.
    //! Otherwise, the sum of Resources * Count over all steps with positive Count
    //! must equal #GetResourceDemand().
    virtual std::optional<std::vector<TDiscreteDemandStep>> GetDiscreteDemandSteps() const = 0;

private:
    void UpdateCumulativeAttributes(TFairShareUpdateContext* context) override;

    void PrepareFairShareByFitFactor(TFairShareUpdateContext* context) override;

    void ComputeAndSetFairShare(double suggestion, EFairShareType fairShareType, TFairShareUpdateContext* context) override;
    void ComputeAndSetFairShare(TResourceVector suggestedFairShare, EFairShareType fairShareType, TFairShareUpdateContext* context) override;

    void ComputePromisedGuaranteeFairShare(TFairShareUpdateContext* context) override;

    TResourceVector ComputeLimitsShare(const TFairShareUpdateContext* context) const override;

    void ComputeStrongGuaranteeShareByTier(const TFairShareUpdateContext* context) override;

    friend class TFairShareUpdateExecutor;
    friend class TDiscreteFairShareUpdateExecutor;
};

DECLARE_REFCOUNTED_CLASS(TOperationElement)
DEFINE_REFCOUNTED_TYPE(TOperationElement)

////////////////////////////////////////////////////////////////////////////////

struct TFairShareUpdateOptions
{
    EJobResourceType MainResource = EJobResourceType::Cpu;

    TDuration IntegralPoolCapacitySaturationPeriod;
    TDuration IntegralSmoothPeriod;

    bool EnableStepFunctionForGangOperations = false;
    bool EnableDiscreteFairShareRedistribution = false;
    bool EnableFifoChildrenReorderingForGuaranteeUtilization = false;
    bool EnableImprovedFairShareByFitFactorComputation = false;
    bool EnableImprovedFairShareByFitFactorComputationDistributionGap = false;
    bool EnableFastFifoFairShareByFitFactorComputation = false;
    bool EnablePromisedGuaranteeFairShareForLeafPoolsComputation = false;
};

////////////////////////////////////////////////////////////////////////////////

struct TFairShareUpdateContext
{
    TFairShareUpdateContext(
        const TFairShareUpdateOptions& options,
        const TJobResources totalResourceLimits,
        const TInstant now,
        const std::optional<TInstant> previousUpdateTime);

    const TFairShareUpdateOptions Options;

    const TJobResources TotalResourceLimits;
    const TResourceVector AdaptiveEpsilon;

    const TInstant Now;
    const std::optional<TInstant> PreviousUpdateTime;

    // Pool config validation context.
    std::vector<TCompositeElement*> NestedPromisedGuaranteeFairSharePools;
    bool HasPriorityStrongGuaranteeAdjustmentDonorAncestor = false;
    THashSet<TCompositeElement*> PriorityStrongGuaranteeAdjustmentPoolsWithoutDonor;

    std::vector<TError> Errors;

    NProfiling::TCpuDuration PrepareFairShareByFitFactorTotalTime = {};
    NProfiling::TCpuDuration PrepareFairShareByFitFactorOperationsTotalTime = {};
    NProfiling::TCpuDuration PrepareFairShareByFitFactorFifoTotalTime = {};
    NProfiling::TCpuDuration PrepareFairShareByFitFactorNormalTotalTime = {};
    NProfiling::TCpuDuration PrepareMaxFitFactorBySuggestionTotalTime = {};
    NProfiling::TCpuDuration PointwiseMinTotalTime = {};
    NProfiling::TCpuDuration ComposeTotalTime = {};
    NProfiling::TCpuDuration CompressFunctionTotalTime = {};
    NProfiling::TCpuDuration ComputeAndSetFairShareTotalTime = {};
    NProfiling::TCpuDuration DiscreteFairShareTotalTime = {};

    std::vector<TPool*> RelaxedPools;
    std::vector<TPool*> BurstPools;
    std::vector<TCompositeElement*> FifoPools;
};

////////////////////////////////////////////////////////////////////////////////

class TFairShareUpdateExecutor
{
public:
    TFairShareUpdateExecutor(
        const TRootElementPtr& rootElement,
        // TODO(ignat): split context on input and output parts.
        TFairShareUpdateContext* context,
        const std::optional<NLogging::TLoggingTagList>& loggingTags = {});

    void Run();

private:
    const TRootElementPtr RootElement_;

    NLogging::TLogger Logger;

    void ConsumeAndRefillIntegralPools();
    void UpdateBurstPoolIntegralShares();
    void UpdateRelaxedPoolIntegralShares();
    void UpdateRootFairShare();

    double GetIntegralShareRatioByVolume(const TPool* pool) const;
    TResourceVector GetHierarchicalAvailableLimitsShare(const TElement* element) const;
    void IncreaseHierarchicalIntegralShare(TElement* element, const TResourceVector& delta);

    TFairShareUpdateContext* Context_;
};

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NVectorHdrf

