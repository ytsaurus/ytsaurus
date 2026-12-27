#include "fair_share_update_test.h"

namespace NYT::NVectorHdrf {

////////////////////////////////////////////////////////////////////////////////

bool TFairShareUpdateTest::IsLeaf(const TCompositeElement* element) const
{
    return element->IsLeaf_;
}

TRootElementMockPtr TFairShareUpdateTest::CreateRootElement()
{
    return New<TRootElementMock>();
}

TPoolElementMockPtr TFairShareUpdateTest::CreateSimplePool(
    std::string id,
    std::optional<double> strongGuaranteeCpu,
    double weight)
{
    auto strongGuaranteeResourcesConfig = New<TTestJobResourcesConfig>();
    strongGuaranteeResourcesConfig->Cpu = strongGuaranteeCpu;

    auto pool = New<TPoolElementMock>(std::move(id));
    pool->SetStrongGuaranteeResourcesConfig(strongGuaranteeResourcesConfig);
    pool->SetWeight(weight);
    return pool;
}

TPoolElementMockPtr TFairShareUpdateTest::CreateGpuPool(
    std::string id,
    int strongGuaranteeGpu,
    std::optional<double> strongGuaranteeCpu)
{
    auto pool = New<TPoolElementMock>(std::move(id));
    auto config = New<TTestJobResourcesConfig>();
    config->Cpu = strongGuaranteeCpu;
    config->Gpu = strongGuaranteeGpu;
    pool->SetStrongGuaranteeResourcesConfig(config);
    return pool;
}

TPoolElementMockPtr TFairShareUpdateTest::CreateIntegralPool(
    std::string id,
    EIntegralGuaranteeType type,
    double flowCpu,
    std::optional<double> burstCpu,
    std::optional<double> strongGuaranteeCpu,
    double weight)
{
    auto strongGuaranteeResourcesConfig = New<TTestJobResourcesConfig>();
    strongGuaranteeResourcesConfig->Cpu = strongGuaranteeCpu;

    auto integralGuaranteesConfig = New<TPoolIntegralGuaranteesConfig>();
    integralGuaranteesConfig->GuaranteeType = type;
    integralGuaranteesConfig->ResourceFlow->Cpu = flowCpu;
    if (burstCpu) {
        integralGuaranteesConfig->BurstGuaranteeResources->Cpu = *burstCpu;
    }

    auto pool = New<TPoolElementMock>(std::move(id));
    pool->SetStrongGuaranteeResourcesConfig(strongGuaranteeResourcesConfig);
    pool->SetWeight(weight);
    pool->IntegralGuaranteesConfig() = integralGuaranteesConfig;
    return pool;
}

TPoolElementMockPtr TFairShareUpdateTest::CreateBurstPool(
    std::string id,
    double flowCpu,
    double burstCpu,
    std::optional<double> strongGuaranteeCpu,
    double weight)
{
    return CreateIntegralPool(
        std::move(id),
        EIntegralGuaranteeType::Burst,
        flowCpu,
        burstCpu,
        strongGuaranteeCpu,
        weight);
}

TPoolElementMockPtr TFairShareUpdateTest::CreateRelaxedPool(
    std::string id,
    double flowCpu,
    std::optional<double> strongGuaranteeCpu,
    double weight)
{
    return CreateIntegralPool(
        std::move(id),
        EIntegralGuaranteeType::Relaxed,
        flowCpu,
        /*burstCpu*/ std::nullopt,
        strongGuaranteeCpu,
        weight);
}

TOperationElementMockPtr TFairShareUpdateTest::CreateOperation(std::string id)
{
    return New<TOperationElementMock>(std::move(id));
}

TOperationElementMockPtr TFairShareUpdateTest::CreateOperation(
    TCompositeElementMock* parent,
    const TJobResources& resourceDemand,
    const TJobResources& resourceUsage)
{
    auto operation = New<TOperationElementMock>(Format("Operation%v", OperationIndex_++));
    operation->SetResourceDemand(resourceDemand);
    operation->SetResourceUsage(resourceUsage);
    operation->AttachParent(parent);
    return operation;
}

TOperationElementMockPtr TFairShareUpdateTest::CreateGangOperation(
    TCompositeElementMock* parent,
    const TJobResources& resourceDemand,
    const TJobResources& resourceUsage)
{
    auto operation = CreateOperation(parent, resourceDemand, resourceUsage);
    operation->SetGangFlag(true);
    return operation;
}

TJobResources TFairShareUpdateTest::CreateTotalResourceLimitsWith100Cpu()
{
    TJobResources totalResourceLimits;
    totalResourceLimits.SetUserSlots(100);
    totalResourceLimits.SetCpu(100);
    totalResourceLimits.SetMemory(1000_MB);
    return totalResourceLimits;
}

TResourceVolume TFairShareUpdateTest::GetHugeVolume()
{
    TResourceVolume hugeVolume;
    hugeVolume.SetCpu(TCpuResource(10'000'000'000L));
    hugeVolume.SetUserSlots(10'000'000'000);
    hugeVolume.SetMemory(10'000'000'000_MB);
    return hugeVolume;
}

TJobResources TFairShareUpdateTest::GetOnePercentOfCluster()
{
    TJobResources onePercentOfCluster;
    onePercentOfCluster.SetCpu(1);
    onePercentOfCluster.SetUserSlots(1);
    onePercentOfCluster.SetMemory(10_MB);
    return onePercentOfCluster;
}

TTestFairShareUpdateOptions TFairShareUpdateTest::GetOptions()
{
    return TTestFairShareUpdateOptions{};
}

TFairShareUpdateContext TFairShareUpdateTest::DoFairShareUpdate(
    const TJobResources& totalResourceLimits,
    const TRootElementMockPtr& rootElement,
    const TTestFairShareUpdateOptions& testOptions)
{
    ResetFairShareFunctionsRecursively(rootElement.Get());
    ResetDiscreteDemandRecursively(rootElement.Get());

    TFairShareUpdateContext context(
        TFairShareUpdateOptions{
            .MainResource = testOptions.MainResource,
            .IntegralPoolCapacitySaturationPeriod = TDuration::Days(1),
            .IntegralSmoothPeriod = TDuration::Minutes(1),
            .EnableStepFunctionForGangOperations = testOptions.EnableStepFunctionForGangOperations,
            .EnableDiscreteFairShareRedistribution = testOptions.EnableDiscreteFairShareRedistribution,
            .EnableFifoChildrenReorderingForGuaranteeUtilization =
                testOptions.EnableFifoChildrenReorderingForGuaranteeUtilization,
            .EnableImprovedFairShareByFitFactorComputation = testOptions.EnableImprovedFairShareByFitFactorComputation,
            .EnableImprovedFairShareByFitFactorComputationDistributionGap =
                testOptions.EnableImprovedFairShareByFitFactorComputationDistributionGap,
            .EnableFastFifoFairShareByFitFactorComputation =
                testOptions.EnableFastFifoFairShareByFitFactorComputation,
            .EnablePromisedGuaranteeFairShareForLeafPoolsComputation =
                testOptions.EnablePromisedGuaranteeFairShareForLeafPoolsComputation,
        },
        totalResourceLimits,
        testOptions.Now,
        testOptions.PreviousUpdateTime);

    rootElement->PreUpdate(totalResourceLimits);

    TFairShareUpdateExecutor updateExecutor(rootElement, &context);
    updateExecutor.Run();

    return context;
}

TFairShareUpdateContext TFairShareUpdateTest::DoFairShareUpdate(
    const TJobResources& totalResourceLimits,
    const TRootElementMockPtr& rootElement)
{
    return DoFairShareUpdate(totalResourceLimits, rootElement, GetOptions());
}

TFairShareUpdateContext TFairShareUpdateTest::DoFairShareUpdate(
    const TJobResources& totalResourceLimits,
    const TRootElementMockPtr& rootElement,
    TInstant now,
    std::optional<TInstant> previousUpdateTime)
{
    auto options = GetOptions();
    options.Now = now;
    options.PreviousUpdateTime = previousUpdateTime;
    return DoFairShareUpdate(totalResourceLimits, rootElement, options);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NVectorHdrf
