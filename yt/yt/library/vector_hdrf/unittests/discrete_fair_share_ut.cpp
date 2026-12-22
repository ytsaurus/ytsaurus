#include "fair_share_update_test.h"

#include <initializer_list>
#include <tuple>

namespace NYT::NVectorHdrf {

////////////////////////////////////////////////////////////////////////////////

struct TSchedulingModeParameters
{
    ESchedulingMode Mode;
    bool FastFifo = false;
};

class TDiscreteFairShareTest
    : public TFairShareUpdateTest
    , public testing::WithParamInterface<std::tuple<bool, TSchedulingModeParameters>>
{ };

INSTANTIATE_TEST_SUITE_P(
    Modes,
    TDiscreteFairShareTest,
    testing::Combine(
        testing::Bool(),
        testing::Values(
            TSchedulingModeParameters{.Mode = ESchedulingMode::FairShare},
            TSchedulingModeParameters{.Mode = ESchedulingMode::Fifo},
            TSchedulingModeParameters{.Mode = ESchedulingMode::Fifo, .FastFifo = true})),
    ([] (const testing::TestParamInfo<TDiscreteFairShareTest::ParamType>& testInfo) {
        const auto& [improved, mode] = testInfo.param;
        return Format("%v%v_%v",
            mode.FastFifo ? "fast_" : "",
            mode.Mode,
            improved ? "Improved" : "Default");
    }));

////////////////////////////////////////////////////////////////////////////////

class TDiscreteFairShareIntegralTest
    : public TFairShareUpdateTest
    , public testing::WithParamInterface<std::tuple<bool, EIntegralGuaranteeType>>
{ };

INSTANTIATE_TEST_SUITE_P(
    Guarantees,
    TDiscreteFairShareIntegralTest,
    testing::Combine(
        testing::Bool(),
        testing::Values(EIntegralGuaranteeType::Burst, EIntegralGuaranteeType::Relaxed)),
    ([] (const testing::TestParamInfo<TDiscreteFairShareIntegralTest::ParamType>& testInfo) {
        const auto& [improved, type] = testInfo.param;
        return Format("%v_%v",
            type,
            improved ? "Improved" : "Default");
    }));

////////////////////////////////////////////////////////////////////////////////

class TDiscreteFairSharePrecisionTest
    : public TFairShareUpdateTest
    , public testing::WithParamInterface<bool>
{ };

INSTANTIATE_TEST_SUITE_P(
    Computation,
    TDiscreteFairSharePrecisionTest,
    testing::Bool(),
    [] (const testing::TestParamInfo<bool>& testInfo) {
        return testInfo.param ? "Improved" : "Default";
    });

////////////////////////////////////////////////////////////////////////////////

class TDiscreteFairShareRestoreTest
    : public TFairShareUpdateTest
    , public testing::WithParamInterface<bool>
{ };

INSTANTIATE_TEST_SUITE_P(
    Skip,
    TDiscreteFairShareRestoreTest,
    testing::Bool(),
    [] (const testing::TestParamInfo<bool>& testInfo) {
        return testInfo.param ? "WholePool" : "SingleStep";
    });

////////////////////////////////////////////////////////////////////////////////

TEST_F(TFairShareUpdateTest, DiscreteFairShareRedistributesBetweenPools)
{
    // Budgets 35/65 CPU round to 0/60; pooling their remainders yields 40/60.
    // A's 60-CPU tail must be discarded while its first 40-CPU step still fits.
    auto totalResourceLimits = CreateTotalResourceLimitsWith100CPU();
    auto root = CreateRootElement();

    auto poolA = CreateSimplePool("A", /*strongGuaranteeCpu*/ 35.0);
    poolA->AttachParent(root.Get());
    auto operationA = CreateGangOperation(poolA.Get(), totalResourceLimits);
    operationA->SetDiscreteDemandSteps(std::vector<TDiscreteDemandStep>{
        {.Resources = totalResourceLimits * 0.4, .Count = 1},
        {.Resources = totalResourceLimits * 0.6, .Count = 1},
    });

    auto poolB = CreateSimplePool("B", /*strongGuaranteeCpu*/ 65.0);
    poolB->AttachParent(root.Get());
    auto operationB = CreateGangOperation(poolB.Get(), totalResourceLimits * 1.2);
    operationB->SetDiscreteDemandSteps(std::vector<TDiscreteDemandStep>{
        {.Resources = totalResourceLimits * 0.6, .Count = 2},
    });

    auto options = TTestFairShareUpdateOptions{};
    DoFairShareUpdate(totalResourceLimits, root, options);

    EXPECT_RV_NEAR(Unit * 0.35, operationA->Attributes().FairShare.Total);
    EXPECT_RV_NEAR(Unit * 0.65, operationB->Attributes().FairShare.Total);

    options.EnableDiscreteFairShareRedistribution = true;
    DoFairShareUpdate(totalResourceLimits, root, options);

    EXPECT_RV_NEAR(Unit * 0.35, operationA->Attributes().ContinuousFairShare);
    EXPECT_RV_NEAR(Unit * 0.65, operationB->Attributes().ContinuousFairShare);

    EXPECT_RV_NEAR(Unit * 0.4, operationA->Attributes().FairShare.Total);
    EXPECT_RV_NEAR(Unit * 0.6, operationB->Attributes().FairShare.Total);
    EXPECT_RV_NEAR(Unit * 0.4, poolA->Attributes().FairShare.Total);
    EXPECT_RV_NEAR(Unit * 0.6, poolB->Attributes().FairShare.Total);
    EXPECT_RV_NEAR(Unit, root->Attributes().FairShare.Total);
    ASSERT_TRUE(root->Attributes().FairShare.Redistributed);
    EXPECT_RV_NEAR(Unit * 0.4, *root->Attributes().FairShare.Redistributed);

    const auto& discreteDemand = operationA->DiscreteDemand();
    ASSERT_TRUE(discreteDemand);
    ASSERT_EQ(2, discreteDemand->GetStepCount());
    EXPECT_EQ(0, discreteDemand->GetStep(1).Count);
}

TEST_F(TFairShareUpdateTest, DiscreteFairShareUnblocksFifoPool)
{
    // The 60-CPU pool rounds the first gang down from 60 CPU and 6 slots to zero.
    // Only the root can fund the second gang's 30 slots using idle cluster capacity.
    auto totalResourceLimits = CreateTotalResourceLimitsWith100CPU();
    auto root = CreateRootElement();
    auto pool = CreateSimplePool("fifo", /*strongGuaranteeCpu*/ 60.0);
    pool->SetMode(ESchedulingMode::Fifo);
    pool->SetResourceLimits(CreateCpuResourceLimits(60.0));
    pool->AttachParent(root.Get());

    auto blockingDemand = totalResourceLimits * 0.7;
    blockingDemand.SetUserSlots(7);
    auto blockingGang = CreateGangOperation(pool.Get(), blockingDemand);
    blockingGang->SetWeight(2.0);
    blockingGang->SetDiscreteDemandSteps(std::vector<TDiscreteDemandStep>{
        {.Resources = blockingDemand, .Count = 1},
    });

    auto fittingGang = CreateGangOperation(pool.Get(), totalResourceLimits * 0.3);
    fittingGang->SetDiscreteDemandSteps(std::vector<TDiscreteDemandStep>{
        {.Resources = totalResourceLimits * 0.3, .Count = 1},
    });

    auto options = TTestFairShareUpdateOptions{
        .EnableStepFunctionForGangOperations = true,
    };

    DoFairShareUpdate(totalResourceLimits, root, options);

    EXPECT_RV_NEAR(TResourceVector::Zero(), blockingGang->Attributes().FairShare.Total);
    EXPECT_RV_NEAR(TResourceVector::Zero(), fittingGang->Attributes().FairShare.Total);
    EXPECT_RV_NEAR(TResourceVector::Zero(), pool->Attributes().FairShare.Total);

    options.EnableDiscreteFairShareRedistribution = true;
    DoFairShareUpdate(totalResourceLimits, root, options);

    auto expectedContinuousShare = Unit * 0.6;
    expectedContinuousShare[EJobResourceType::UserSlots] = 0.06;
    EXPECT_RV_NEAR(expectedContinuousShare, blockingGang->Attributes().ContinuousFairShare);
    EXPECT_RV_NEAR(TResourceVector::Zero(), blockingGang->Attributes().FairShare.Total);
    EXPECT_RV_NEAR(Unit * 0.3, fittingGang->Attributes().FairShare.Total);
    EXPECT_RV_NEAR(Unit * 0.3, pool->Attributes().FairShare.Total);
    ASSERT_TRUE(pool->Attributes().FairShare.Redistributed);
    EXPECT_RV_NEAR(Unit * 0.3, *pool->Attributes().FairShare.Redistributed);
}

TEST_F(TFairShareUpdateTest, DiscreteFairShareUsesFifoOrder)
{
    // After rounding, both the next 40-CPU step and a running gang's 50-CPU step fit.
    // The operation earlier in FIFO order gets its second step.
    auto totalResourceLimits = CreateTotalResourceLimitsWith100CPU();
    auto root = CreateRootElement();
    auto pool = CreateSimplePool("fifo");
    pool->SetMode(ESchedulingMode::Fifo);
    pool->SetResourceLimits(CreateCpuResourceLimits(80.0));
    pool->AttachParent(root.Get());

    auto donor = CreateGangOperation(pool.Get(), totalResourceLimits * 0.3);
    donor->SetWeight(3.0);
    donor->SetResourceLimits(CreateCpuResourceLimits(20.0));
    donor->SetDiscreteDemandSteps(std::vector<TDiscreteDemandStep>{
        {.Resources = donor->GetResourceDemand(), .Count = 1},
    });

    auto head = CreateGangOperation(pool.Get(), totalResourceLimits * 0.7);
    head->SetWeight(2.0);
    head->SetStartTime(TInstant::Seconds(20));
    head->SetDiscreteDemandSteps(std::vector<TDiscreteDemandStep>{
        {.Resources = totalResourceLimits * 0.3, .Count = 1},
        {.Resources = totalResourceLimits * 0.4, .Count = 1},
    });

    auto running = CreateGangOperation(
        pool.Get(),
        /*resourceDemand*/ totalResourceLimits * 0.5,
        /*resourceUsage*/ totalResourceLimits * 0.3);
    running->SetStartTime(TInstant::Seconds(10));
    running->SetDiscreteDemandSteps(std::vector<TDiscreteDemandStep>{
        {.Resources = totalResourceLimits * 0.5, .Count = 1},
    });

    auto options = TTestFairShareUpdateOptions{};
    DoFairShareUpdate(totalResourceLimits, root, options);
    EXPECT_RV_NEAR(Unit * 0.2, donor->Attributes().FairShare.Total);
    EXPECT_RV_NEAR(Unit * 0.6, head->Attributes().FairShare.Total);
    EXPECT_RV_NEAR(TResourceVector::Zero(), running->Attributes().FairShare.Total);

    options.EnableDiscreteFairShareRedistribution = true;
    DoFairShareUpdate(totalResourceLimits, root, options);
    EXPECT_RV_NEAR(TResourceVector::Zero(), donor->Attributes().FairShare.Total);
    EXPECT_RV_NEAR(Unit * 0.7, head->Attributes().FairShare.Total);
    EXPECT_RV_NEAR(TResourceVector::Zero(), running->Attributes().FairShare.Total);
}

TEST_F(TFairShareUpdateTest, DiscreteFairShareUnblocksSiblingPool)
{
    // Of 100 CPU, running gangs use 60 in A and 20 in B; A has a guarantee of 60.
    // A's pending gang of 25 blocks B's gang of 10, which discrete redistribution then admits.
    auto totalResourceLimits = CreateTotalResourceLimitsWith100CPU();
    auto root = CreateRootElement();

    auto poolA = CreateSimplePool("A", /*strongGuaranteeCpu*/ 60.0);
    poolA->SetMode(ESchedulingMode::Fifo);
    poolA->AttachParent(root.Get());
    auto poolB = CreateSimplePool("B");
    poolB->SetMode(ESchedulingMode::Fifo);
    poolB->AttachParent(root.Get());

    auto runningA = CreateGangOperation(
        poolA.Get(),
        /*resourceDemand*/ totalResourceLimits * 0.6,
        /*resourceUsage*/ totalResourceLimits * 0.6);
    auto largeA = CreateGangOperation(poolA.Get(), totalResourceLimits * 0.25);
    auto runningB = CreateGangOperation(
        poolB.Get(),
        /*resourceDemand*/ totalResourceLimits * 0.2,
        /*resourceUsage*/ totalResourceLimits * 0.2);
    auto smallB = CreateGangOperation(poolB.Get(), totalResourceLimits * 0.1);
    runningA->SetWeight(2.0);
    runningB->SetWeight(2.0);

    for (auto* operation : {runningA.Get(), largeA.Get(), runningB.Get(), smallB.Get()}) {
        operation->SetDiscreteDemandSteps(std::vector<TDiscreteDemandStep>{
            {.Resources = operation->GetResourceDemand(), .Count = 1},
        });
    }

    auto options = TTestFairShareUpdateOptions{
        .EnableStepFunctionForGangOperations = true,
    };

    DoFairShareUpdate(totalResourceLimits, root, options);

    EXPECT_RV_NEAR(Unit * 0.6, runningA->Attributes().FairShare.Total);
    EXPECT_RV_NEAR(Unit * 0.2, runningB->Attributes().FairShare.Total);
    EXPECT_RV_NEAR(TResourceVector::Zero(), largeA->Attributes().FairShare.Total);
    EXPECT_RV_NEAR(TResourceVector::Zero(), smallB->Attributes().FairShare.Total);
    EXPECT_RV_NEAR(Unit * 0.8, root->Attributes().FairShare.Total);

    options.EnableDiscreteFairShareRedistribution = true;
    DoFairShareUpdate(totalResourceLimits, root, options);

    EXPECT_RV_NEAR(Unit * 0.6, runningA->Attributes().FairShare.Total);
    EXPECT_RV_NEAR(Unit * 0.2, runningB->Attributes().FairShare.Total);
    EXPECT_RV_NEAR(TResourceVector::Zero(), largeA->Attributes().FairShare.Total);
    EXPECT_RV_NEAR(Unit * 0.1, smallB->Attributes().FairShare.Total);
    EXPECT_RV_NEAR(Unit * 0.9, root->Attributes().FairShare.Total);
}

TEST_F(TFairShareUpdateTest, DiscreteFairSharePreservesFullySatisfiedDemand)
{
    // Legacy steps grant both gangs 30 CPU; discrete redistribution must preserve this result.
    auto totalResourceLimits = CreateTotalResourceLimitsWith100CPU();
    auto root = CreateRootElement();
    auto pool = CreateSimplePool("pool");
    pool->AttachParent(root.Get());

    auto operationA = CreateGangOperation(pool.Get(), totalResourceLimits * 0.3);
    operationA->SetDiscreteDemandSteps(std::vector<TDiscreteDemandStep>{
        {.Resources = totalResourceLimits * 0.3, .Count = 1},
    });
    auto operationB = CreateGangOperation(pool.Get(), totalResourceLimits * 0.3);
    operationB->SetDiscreteDemandSteps(std::vector<TDiscreteDemandStep>{
        {.Resources = totalResourceLimits * 0.3, .Count = 1},
    });

    auto options = TTestFairShareUpdateOptions{
        .EnableStepFunctionForGangOperations = true,
        .EnableImprovedFairShareByFitFactorComputation = true,
    };
    DoFairShareUpdate(totalResourceLimits, root, options);

    EXPECT_RV_NEAR(Unit * 0.3, operationA->Attributes().FairShare.Total);
    EXPECT_RV_NEAR(Unit * 0.3, operationB->Attributes().FairShare.Total);
    EXPECT_RV_NEAR(Unit * 0.6, root->Attributes().FairShare.Total);

    options.EnableStepFunctionForGangOperations = false;
    options.EnableDiscreteFairShareRedistribution = true;
    DoFairShareUpdate(totalResourceLimits, root, options);

    EXPECT_RV_NEAR(Unit * 0.3, operationA->Attributes().FairShare.Total);
    EXPECT_RV_NEAR(Unit * 0.3, operationB->Attributes().FairShare.Total);
    EXPECT_RV_NEAR(Unit * 0.6, pool->Attributes().FairShare.Total);
    EXPECT_RV_NEAR(Unit * 0.6, root->Attributes().FairShare.Total);
    EXPECT_EQ(std::nullopt, root->Attributes().FairShare.Redistributed);

    for (const auto* operation : {operationA.Get(), operationB.Get()}) {
        const auto& demand = operation->DiscreteDemand();
        ASSERT_TRUE(demand);
        EXPECT_TRUE(demand->IsEmpty());
    }
}

TEST_P(TDiscreteFairShareTest, InitialDiscreteFairShare)
{
    // Round discrete operations under a limited pool while preserving its continuous competitor.
    const auto& [improved, mode] = GetParam();
    auto totalResourceLimits = CreateTotalResourceLimitsWith100CPU();
    auto root = CreateRootElement();
    auto poolA = CreateBurstPool("A", /*flowCpu*/ 10.0, /*burstCpu*/ 10.0, /*strongGuaranteeCpu*/ 50.0);
    poolA->SetResourceLimits(CreateCpuResourceLimits(60.0));
    poolA->InitAccumulatedResourceVolume(TResourceVolume(totalResourceLimits * 0.1, TDuration::Minutes(1)));
    poolA->SetPromisedGuaranteeFairShareComputationEnabled(true);
    poolA->AttachParent(root.Get());
    auto inner = New<TCompositeElementMock>("Inner");
    auto innerGuarantee = New<TTestJobResourcesConfig>();
    innerGuarantee->Cpu = 50.0;
    inner->SetStrongGuaranteeResourcesConfig(innerGuarantee);
    inner->SetMode(mode.Mode);
    inner->SetFifoChildrenReorderingForGuaranteeUtilizationEnabled(true);
    inner->AttachParent(poolA.Get());
    auto head = CreateGangOperation(inner.Get(), totalResourceLimits * 0.7);
    head->SetWeight(2.0);
    auto tail = CreateGangOperation(inner.Get(), totalResourceLimits * 0.3);
    for (auto* operation : {head.Get(), tail.Get()}) {
        operation->SetDiscreteDemandSteps(std::vector<TDiscreteDemandStep>{
            {.Resources = operation->GetResourceDemand() * 0.5, .Count = 2},
        });
    }

    auto poolB = CreateSimplePool("B", /*strongGuaranteeCpu*/ 30.0);
    poolB->AttachParent(root.Get());
    auto competitor = CreateOperation(poolB.Get(), totalResourceLimits);
    auto options = TTestFairShareUpdateOptions{
        .EnableStepFunctionForGangOperations = true,
        .EnableFifoChildrenReorderingForGuaranteeUtilization = true,
        .EnableImprovedFairShareByFitFactorComputation = improved,
        .EnableFastFifoFairShareByFitFactorComputation = mode.FastFifo,
    };
    auto update = [&] {
        root->Attributes().ProposedIntegralShare = TResourceVector::Zero();
        poolA->Attributes().ProposedIntegralShare = TResourceVector::Zero();
        DoFairShareUpdate(totalResourceLimits, root, options);
    };

    bool fifo = mode.Mode == ESchedulingMode::Fifo;

    update();
    EXPECT_RV_NEAR(Unit * 0.3, poolA->Attributes().FairShare.Total);
    EXPECT_RV_NEAR(Unit, root->Attributes().FairShare.Total);

    if (fifo) {
        EXPECT_EQ(0, tail->Attributes().EffectiveFifoIndex);
    }

    options.EnableDiscreteFairShareRedistribution = true;
    update();
    EXPECT_RV_NEAR(Unit * (fifo ? 0.6 : 0.4), head->Attributes().ContinuousFairShare);
    EXPECT_RV_NEAR(Unit * (fifo ? 0.0 : 0.2), tail->Attributes().ContinuousFairShare);
    EXPECT_RV_NEAR(Unit, root->Attributes().ContinuousFairShare);
    EXPECT_RV_NEAR(Unit * 0.35, head->Attributes().FairShare.Total);
    EXPECT_RV_NEAR(Unit * 0.15, tail->Attributes().FairShare.Total);

    for (const auto* element : std::initializer_list<const TElement*>{poolA.Get(), inner.Get()}) {
        EXPECT_RV_NEAR(Unit * 0.5, element->Attributes().FairShare.Total);
    }

    EXPECT_RV_NEAR(Unit * 0.4, competitor->Attributes().FairShare.Total);
    const auto& rootShare = root->Attributes().FairShare;
    EXPECT_RV_NEAR(Unit * 0.9, rootShare.Total);
    EXPECT_RV_NEAR(Unit * 0.8, rootShare.StrongGuarantee);
    EXPECT_RV_NEAR(TResourceVector::Zero(), rootShare.IntegralGuarantee);
    EXPECT_RV_NEAR(Unit * 0.1, rootShare.WeightProportional);
    EXPECT_EQ(std::nullopt, rootShare.Redistributed);
    EXPECT_RV_NEAR(Unit * 0.8, root->Attributes().StrongGuaranteeShare);
    EXPECT_RV_NEAR(Unit * 0.6, poolA->Attributes().PromisedGuaranteeFairShare.Total);

    if (fifo) {
        EXPECT_EQ(0, head->Attributes().FifoIndex);
        EXPECT_EQ(1, tail->Attributes().FifoIndex);
        EXPECT_EQ(std::nullopt, head->Attributes().EffectiveFifoIndex);
        EXPECT_EQ(std::nullopt, tail->Attributes().EffectiveFifoIndex);
    }

    head->SetDiscreteDemandSteps(std::vector<TDiscreteDemandStep>{
        {.Resources = head->GetResourceDemand(), .Count = 1},
    });
    update();
    EXPECT_RV_NEAR(Unit * (fifo ? 0.6 : 0.4), head->Attributes().ContinuousFairShare);
    EXPECT_RV_NEAR(TResourceVector::Zero(), head->Attributes().FairShare.Total);

    options.EnableDiscreteFairShareRedistribution = false;
    update();
    EXPECT_FALSE(head->DiscreteDemand().has_value());
    EXPECT_FALSE(tail->DiscreteDemand().has_value());
    EXPECT_RV_NEAR(Unit * 0.3, poolA->Attributes().FairShare.Total);
    EXPECT_RV_NEAR(Unit, root->Attributes().FairShare.Total);
}

TEST_P(TDiscreteFairShareIntegralTest, DiscreteFairShareIntegralCredit)
{
    // With a 20-CPU limit, the pool gets either zero or 15 CPU in whole steps.
    // Both updates charge the 10 CPU of integral share from the continuous calculation.
    const auto& [improved, type] = GetParam();
    auto totalResourceLimits = CreateTotalResourceLimitsWith100CPU();
    auto root = CreateRootElement();
    auto pool = type == EIntegralGuaranteeType::Burst
        ? CreateBurstPool("Pool", /*flowCpu*/ 10.0, /*burstCpu*/ 10.0, /*strongGuaranteeCpu*/ 10.0)
        : CreateRelaxedPool("Pool", /*flowCpu*/ 10.0, /*strongGuaranteeCpu*/ 10.0);
    pool->IntegralGuaranteesConfig()->RelaxedShareMultiplierLimit = 1.0;
    pool->InitAccumulatedResourceVolume(TResourceVolume(totalResourceLimits * 0.1, TDuration::Minutes(10)));
    pool->AttachParent(root.Get());
    const auto& state = pool->IntegralResourcesState();
    auto operation = CreateGangOperation(pool.Get(), totalResourceLimits * 0.3);
    operation->SetDiscreteDemandSteps(std::vector<TDiscreteDemandStep>{
        {.Resources = totalResourceLimits * 0.3, .Count = 1},
    });
    auto options = TTestFairShareUpdateOptions{
        .Now = TInstant::Seconds(3600),
        .EnableImprovedFairShareByFitFactorComputation = improved,
    };
    auto update = [&] {
        // A new scheduler snapshot starts with empty transient proposals.
        root->Attributes().ProposedIntegralShare = TResourceVector::Zero();
        pool->Attributes().ProposedIntegralShare = TResourceVector::Zero();
        DoFairShareUpdate(totalResourceLimits, root, options);
    };

    update();
    EXPECT_RV_NEAR(Unit * 0.3, pool->Attributes().FairShare.Total);
    EXPECT_RV_NEAR(Unit * 0.1, pool->Attributes().FairShare.WeightProportional);
    EXPECT_NEAR(0.1, state.LastShareRatio, Epsilon);

    pool->SetResourceLimits(CreateCpuResourceLimits(20.0));
    update();
    EXPECT_RV_NEAR(Unit * 0.2, pool->Attributes().FairShare.Total);

    options.EnableDiscreteFairShareRedistribution = true;
    update();
    EXPECT_RV_NEAR(Unit * 0.2, pool->Attributes().ContinuousFairShare);
    EXPECT_RV_NEAR(TResourceVector::Zero(), pool->Attributes().FairShare.Total);
    EXPECT_NEAR(0.1, state.LastShareRatio, Epsilon);

    operation->SetDiscreteDemandSteps(std::vector<TDiscreteDemandStep>{
        {.Resources = totalResourceLimits * 0.15, .Count = 2},
    });
    options.PreviousUpdateTime = options.Now;
    options.Now += TDuration::Minutes(1);
    update();
    EXPECT_NEAR(6000.0, static_cast<double>(state.AccumulatedVolume.GetCpu()), 0.01);
    EXPECT_RV_NEAR(Unit * 0.15, pool->Attributes().FairShare.Total);
    EXPECT_RV_NEAR(Unit * 0.05, pool->Attributes().FairShare.IntegralGuarantee);
    EXPECT_RV_NEAR(Unit * 0.05, root->Attributes().FairShare.IntegralGuarantee);
    EXPECT_EQ(std::nullopt, pool->Attributes().FairShare.Redistributed);
    EXPECT_NEAR(0.1, state.LastShareRatio, Epsilon);

    options.PreviousUpdateTime = options.Now;
    options.Now += TDuration::Minutes(1);
    update();
    EXPECT_NEAR(6000.0, static_cast<double>(state.AccumulatedVolume.GetCpu()), 0.01);
}

TEST_F(TFairShareUpdateTest, DiscreteFairShareKeepsAncestorFundingSeparate)
{
    // The pool funds one 15-CPU gang from its 20 CPU. The root funds the other
    // with the remaining 5 CPU and 10 CPU from the sibling pool.
    auto capacity = CreateTotalResourceLimitsWith100CPU();
    auto root = CreateRootElement();
    auto pool = CreateBurstPool("pool", /*flowCpu*/ 10.0, /*burstCpu*/ 10.0, /*strongGuaranteeCpu*/ 10.0);
    pool->InitAccumulatedResourceVolume(TResourceVolume(capacity * 0.1, TDuration::Minutes(10)));
    pool->AttachParent(root.Get());
    for (int index = 0; index < 2; ++index) {
        auto gang = CreateGangOperation(pool.Get(), capacity * 0.15);
        gang->SetDiscreteDemandSteps(std::vector<TDiscreteDemandStep>{
            {.Resources = gang->GetResourceDemand(), .Count = 1},
        });
    }

    auto sibling = CreateSimplePool("sibling", /*strongGuaranteeCpu*/ 80.0);
    sibling->AttachParent(root.Get());
    auto donor = CreateGangOperation(sibling.Get(), capacity * 1.05);
    donor->SetDiscreteDemandSteps(std::vector<TDiscreteDemandStep>{
        {.Resources = capacity * 0.35, .Count = 3},
    });

    auto options = TTestFairShareUpdateOptions{.Now = TInstant::Seconds(3600)};
    auto update = [&] {
        root->Attributes().ProposedIntegralShare = TResourceVector::Zero();
        pool->Attributes().ProposedIntegralShare = TResourceVector::Zero();
        DoFairShareUpdate(capacity, root, options);
    };

    update();
    const auto& share = pool->Attributes().FairShare;
    EXPECT_RV_NEAR(Unit * 0.2, share.Total);
    EXPECT_RV_NEAR(Unit * 0.1, share.IntegralGuarantee);

    options.EnableDiscreteFairShareRedistribution = true;
    update();
    EXPECT_RV_NEAR(Unit * 0.3, share.Total);
    EXPECT_RV_NEAR(Unit * 0.1, share.StrongGuarantee);
    EXPECT_RV_NEAR(Unit * 0.05, share.IntegralGuarantee);
    ASSERT_TRUE(share.Redistributed);
    EXPECT_RV_NEAR(Unit * 0.15, *share.Redistributed);

    options.PreviousUpdateTime = options.Now;
    options.Now += TDuration::Minutes(1);
    update();
    // The 10-CPU flow offsets the full continuous integral charge.
    EXPECT_NEAR(6000.0, static_cast<double>(pool->IntegralResourcesState().AccumulatedVolume.GetCpu()), 0.01);
}

TEST_P(TDiscreteFairSharePrecisionTest, DiscreteFairShareRoundingUsesSmallEpsilon)
{
    // A gang falls short of one GPU by more than small epsilon but less than adaptive epsilon.
    // Initial rounding leaves the whole step for redistribution, which admits it within the pool limit tolerance.
    bool improved = GetParam();
    auto totalResourceLimits = CreateTotalResourceLimitsWith100CPU();
    totalResourceLimits.SetGpu(100);
    auto poolLimits = totalResourceLimits;
    poolLimits.SetGpu(1);
    TJobResources demand;
    demand.SetGpu(1);
    auto adaptiveEpsilon = TResourceVector::ComputeAdaptiveEpsilon(totalResourceLimits);
    auto rootElement = CreateRootElement();
    auto pool = CreateSimplePool("Pool");
    pool->SetResourceLimits(poolLimits);
    pool->AttachParent(rootElement.Get());
    auto operation = CreateGangOperation(pool.Get(), demand);
    operation->SetWeight(0.9995);
    operation->SetDiscreteDemandSteps(std::vector<TDiscreteDemandStep>{{.Resources = demand, .Count = 1}});
    auto competitor = CreateOperation(pool.Get(), demand);
    competitor->SetWeight(0.0005);
    auto options = TTestFairShareUpdateOptions{
        .EnableImprovedFairShareByFitFactorComputation = improved,
    };
    DoFairShareUpdate(totalResourceLimits, rootElement, options);
    const auto& attributes = operation->Attributes();
    auto continuous = attributes.FairShare.Total;

    options.EnableDiscreteFairShareRedistribution = true;
    DoFairShareUpdate(totalResourceLimits, rootElement, options);
    EXPECT_RV_NEAR(continuous, attributes.ContinuousFairShare);
    double deficit = attributes.DemandShare[EJobResourceType::Gpu] - continuous[EJobResourceType::Gpu];
    EXPECT_GT(deficit, Epsilon);
    EXPECT_LT(deficit, adaptiveEpsilon[EJobResourceType::Gpu]);
    EXPECT_RV_NEAR(attributes.DemandShare, attributes.FairShare.Total);
    ASSERT_TRUE(attributes.FairShare.Redistributed);
    EXPECT_RV_NEAR(attributes.DemandShare, *attributes.FairShare.Redistributed);
}

////////////////////////////////////////////////////////////////////////////////

TEST_F(TFairShareUpdateTest, DiscreteFairShareLeafPriority)
{
    // An 80-CPU budget fits just one of the 50, 50 and 40 CPU gangs.
    // The smaller gang can win only by having a larger usage deficit.
    auto capacity = CreateTotalResourceLimitsWith100CPU();
    auto root = CreateRootElement();
    auto pool = CreateSimplePool("leaf");
    pool->SetResourceLimits(CreateCpuResourceLimits(80.0));
    pool->AttachParent(root.Get());
    auto first = CreateGangOperation(pool.Get(), capacity * 0.5);
    auto second = CreateGangOperation(pool.Get(), capacity * 0.5);
    auto small = CreateGangOperation(pool.Get(), capacity * 0.4);
    for (auto* gang : {first.Get(), second.Get(), small.Get()}) {
        gang->SetDiscreteDemandSteps(std::vector<TDiscreteDemandStep>{
            {.Resources = gang->GetResourceDemand(), .Count = 1},
        });
    }

    first->SetStartTime(TInstant::Seconds(20));
    second->SetStartTime(TInstant::Seconds(10));
    small->SetStartTime(TInstant::Zero());

    auto options = TTestFairShareUpdateOptions{};
    DoFairShareUpdate(capacity, root, options);
    for (auto* gang : {first.Get(), second.Get(), small.Get()}) {
        EXPECT_RV_NEAR(Unit * (0.8 / 3), gang->Attributes().FairShare.Total);
    }

    options.EnableDiscreteFairShareRedistribution = true;
    DoFairShareUpdate(capacity, root, options);
    EXPECT_RV_NEAR(Unit * 0.5, second->Attributes().FairShare.Total);

    first->SetStartTime(second->GetOperationStartTime());
    DoFairShareUpdate(capacity, root, options);
    EXPECT_RV_NEAR(Unit * 0.5, first->Attributes().FairShare.Total);

    auto usage = capacity * 0.25;
    first->SetResourceUsage(usage);
    usage.SetMemory(usage.GetMemory() + 1);
    small->SetResourceUsage(usage);
    DoFairShareUpdate(capacity, root, options);
    EXPECT_RV_NEAR(Unit * 0.4, small->Attributes().FairShare.Total);
    EXPECT_RV_NEAR(Unit * 0.4, root->Attributes().FairShare.Total);
}

TEST_F(TFairShareUpdateTest, DiscreteFairSharePrefersRelativeGuaranteeDeficit)
{
    // A lacks 10 of its 20 guaranteed CPU, B lacks 16 of 40. Only one gang fits.
    // A wins as a leaf and loses its guarantee priority when a subpool is added.
    auto capacity = CreateTotalResourceLimitsWith100CPU();
    auto root = CreateRootElement();
    auto poolA = CreateBurstPool("A", /*flowCpu*/ 20.0, /*burstCpu*/ 20.0);
    poolA->InitAccumulatedResourceVolume(TResourceVolume(capacity * 0.2, TDuration::Minutes(10)));
    poolA->AttachParent(root.Get());
    auto poolB = CreateSimplePool("B", /*strongGuaranteeCpu*/ 40.0);
    poolB->AttachParent(root.Get());
    auto poolC = CreateSimplePool("C", /*strongGuaranteeCpu*/ 40.0);
    poolC->AttachParent(root.Get());
    CreateOperation(poolC.Get(), capacity * 0.4);

    poolB->SetMode(ESchedulingMode::Fifo);
    CreateOperation(poolA.Get(), capacity * 0.1)->SetWeight(2.0);
    CreateOperation(poolB.Get(), capacity * 0.24)->SetWeight(2.0);
    auto gangA = CreateGangOperation(poolA.Get(), capacity * 0.15);
    auto gangB = CreateGangOperation(poolB.Get(), capacity * 0.2);
    for (auto* gang : {gangA.Get(), gangB.Get()}) {
        gang->SetDiscreteDemandSteps(std::vector<TDiscreteDemandStep>{
            {.Resources = gang->GetResourceDemand(), .Count = 1},
        });
    }

    auto options = TTestFairShareUpdateOptions{};
    auto update = [&] {
        root->Attributes().ProposedIntegralShare = TResourceVector::Zero();
        poolA->Attributes().ProposedIntegralShare = TResourceVector::Zero();
        DoFairShareUpdate(capacity, root, options);
    };
    update();
    EXPECT_RV_NEAR(Unit * 0.1, gangA->Attributes().FairShare.Total);
    EXPECT_RV_NEAR(Unit * 0.16, gangB->Attributes().FairShare.Total);

    options.EnableDiscreteFairShareRedistribution = true;
    update();
    EXPECT_RV_NEAR(Unit * 0.15, gangA->Attributes().FairShare.Total);
    EXPECT_RV_NEAR(TResourceVector::Zero(), gangB->Attributes().FairShare.Total);

    auto subpool = CreateSimplePool("subpool");
    subpool->AttachParent(poolA.Get());
    update();
    EXPECT_RV_NEAR(TResourceVector::Zero(), gangA->Attributes().FairShare.Total);
    EXPECT_RV_NEAR(Unit * 0.2, gangB->Attributes().FairShare.Total);
}

TEST_F(TFairShareUpdateTest, DiscreteFairShareIgnoresUnusedResourcesInGuaranteeDeficit)
{
    // A lacks 10 of its 20 guaranteed GPUs, B lacks 16 of 40. Only one pending gang fits.
    // Unused network guarantees must not mask A's larger relative GPU deficit.
    TJobResources gpu;
    gpu.SetGpu(1);
    auto capacity = gpu * 60;
    capacity.SetNetwork(600);

    auto root = CreateRootElement();
    auto poolA = CreateGpuPool("A", /*strongGuaranteeGpu*/ 20);
    poolA->SetMode(ESchedulingMode::Fifo);
    poolA->AttachParent(root.Get());
    auto poolB = CreateGpuPool("B", /*strongGuaranteeGpu*/ 40);
    poolB->SetMode(ESchedulingMode::Fifo);
    poolB->AttachParent(root.Get());

    auto runningA = CreateGangOperation(poolA.Get(), /*resourceDemand*/ gpu * 10, /*resourceUsage*/ gpu * 10);
    auto runningB = CreateGangOperation(poolB.Get(), /*resourceDemand*/ gpu * 24, /*resourceUsage*/ gpu * 24);
    runningA->SetWeight(2.0);
    runningB->SetWeight(2.0);

    auto gangA = CreateGangOperation(poolA.Get(), gpu * 15);
    auto gangB = CreateGangOperation(poolB.Get(), gpu * 20);
    for (auto* gang : {runningA.Get(), runningB.Get(), gangA.Get(), gangB.Get()}) {
        gang->SetDiscreteDemandSteps(std::vector<TDiscreteDemandStep>{
            {.Resources = gang->GetResourceDemand(), .Count = 1},
        });
    }

    auto options = TTestFairShareUpdateOptions{
        .MainResource = EJobResourceType::Gpu,
    };
    DoFairShareUpdate(capacity, root, options);
    EXPECT_NEAR(10.0 / 60, gangA->Attributes().FairShare.Total[EJobResourceType::Gpu], Epsilon);
    EXPECT_NEAR(16.0 / 60, gangB->Attributes().FairShare.Total[EJobResourceType::Gpu], Epsilon);

    options.EnableDiscreteFairShareRedistribution = true;
    DoFairShareUpdate(capacity, root, options);
    EXPECT_RV_NEAR(gangA->Attributes().DemandShare, gangA->Attributes().FairShare.Total);
    EXPECT_RV_NEAR(TResourceVector::Zero(), gangB->Attributes().FairShare.Total);
}

TEST_P(TDiscreteFairShareRestoreTest, DiscreteFairShareRestoresSkippedCandidateAtParent)
{
    // With 22 CPU the subtree skips A's first step (40, 5) or the whole pool (40, 45).
    // B takes 20 CPU. The root adds 38, so A's restored 40 must beat B's next 30.
    auto capacity = CreateTotalResourceLimitsWith100CPU();
    auto root = CreateRootElement();
    auto subtree = CreateSimplePool("subtree");
    subtree->AttachParent(root.Get());
    auto poolA = CreateSimplePool("A", /*strongGuaranteeCpu*/ std::nullopt, /*weight*/ 3.0);
    poolA->AttachParent(subtree.Get());
    auto poolB = CreateSimplePool("B", /*strongGuaranteeCpu*/ std::nullopt, /*weight*/ 19.0);
    poolB->SetMode(ESchedulingMode::Fifo);
    poolB->AttachParent(subtree.Get());

    const bool skipWholePool = GetParam();
    auto firstStep = capacity * 0.4;
    auto secondStep = capacity * (skipWholePool ? 0.45 : 0.05);
    auto gangA = CreateGangOperation(poolA.Get(), firstStep + secondStep);
    gangA->SetDiscreteDemandSteps(std::vector<TDiscreteDemandStep>{
        {.Resources = firstStep, .Count = 1},
        {.Resources = secondStep, .Count = 1},
    });
    auto localDonor = CreateGangOperation(poolB.Get(), capacity * 0.2);
    localDonor->SetWeight(2.0);
    localDonor->SetResourceLimits(CreateCpuResourceLimits(18.0));
    localDonor->SetDiscreteDemandSteps(std::vector<TDiscreteDemandStep>{
        {.Resources = localDonor->GetResourceDemand(), .Count = 1},
    });
    auto gangB = CreateGangOperation(poolB.Get(), capacity * 0.5);
    gangB->SetDiscreteDemandSteps(std::vector<TDiscreteDemandStep>{
        {.Resources = capacity * 0.2, .Count = 1},
        {.Resources = capacity * 0.3, .Count = 1},
    });

    auto donorPool = CreateSimplePool("donor", /*strongGuaranteeCpu*/ 38.0);
    donorPool->AttachParent(root.Get());
    auto donor = CreateGangOperation(donorPool.Get(), capacity * 0.4);
    donor->SetResourceLimits(CreateCpuResourceLimits(38.0));
    donor->SetDiscreteDemandSteps(std::vector<TDiscreteDemandStep>{
        {.Resources = donor->GetResourceDemand(), .Count = 1},
    });
    auto continuousPool = CreateSimplePool("continuous", /*strongGuaranteeCpu*/ 40.0);
    continuousPool->AttachParent(root.Get());
    CreateOperation(continuousPool.Get(), capacity * 0.4);

    auto options = TTestFairShareUpdateOptions{};
    DoFairShareUpdate(capacity, root, options);
    EXPECT_RV_NEAR(Unit * 0.22, subtree->Attributes().FairShare.Total);
    EXPECT_RV_NEAR(Unit * 0.03, gangA->Attributes().FairShare.Total);
    EXPECT_RV_NEAR(Unit * 0.01, gangB->Attributes().FairShare.Total);

    options.EnableDiscreteFairShareRedistribution = true;
    DoFairShareUpdate(capacity, root, options);
    EXPECT_RV_NEAR(Unit * 0.4, gangA->Attributes().FairShare.Total);
    EXPECT_RV_NEAR(Unit * 0.2, gangB->Attributes().FairShare.Total);
    ASSERT_TRUE(subtree->Attributes().FairShare.Redistributed);
    EXPECT_RV_NEAR(Unit * 0.6, *subtree->Attributes().FairShare.Redistributed);
    EXPECT_RV_NEAR(Unit, root->Attributes().FairShare.Total);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NVectorHdrf
