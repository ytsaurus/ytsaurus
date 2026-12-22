#include <yt/yt/library/vector_hdrf/discrete_demand.h>

#include <library/cpp/testing/gtest/gtest.h>

#include <utility>

namespace NYT::NVectorHdrf {

////////////////////////////////////////////////////////////////////////////////

namespace {

TJobResources CreateResources(const double cpu, const i64 memory)
{
    TJobResources resources;
    resources.SetCpu(cpu);
    resources.SetMemory(memory);
    return resources;
}

} // namespace

////////////////////////////////////////////////////////////////////////////////

TEST(TDiscreteDemandTest, PackingAndInventoryLifecycle)
{
    auto capacity = CreateResources(/*cpu*/ 100, /*memory*/ 1_MB);
    auto stepResources = CreateResources(/*cpu*/ 10, /*memory*/ 1_KB);
    auto impossibleStep = stepResources;
    impossibleStep.SetGpu(1);
    TDiscreteDemand demand(
        {
            {.Resources = stepResources, .Count = 0},
            {.Resources = stepResources, .Count = 20},
            {.Resources = impossibleStep, .Count = 1},
            {.Resources = CreateResources(/*cpu*/ 0, /*memory*/ 1_KB), .Count = 1},
        },
        capacity);
    ASSERT_EQ(2, demand.GetStepCount());

    auto budget = TResourceVector::FromJobResources(CreateResources(/*cpu*/ 30, /*memory*/ 5_KB / 2), capacity);
    auto epsilon = TResourceVector::Epsilon();
    // The one-kilobyte tolerance applies to the whole batch.
    epsilon[EJobResourceType::Memory] = 1.0 / 1024;
    auto allocatedShare = demand.ConsumeFittingShare(budget, epsilon);
    EXPECT_NEAR(0.3, allocatedShare[EJobResourceType::Cpu], Epsilon);
    EXPECT_NEAR(3.0 / 1024, allocatedShare[EJobResourceType::Memory], Epsilon);
    EXPECT_EQ(17, demand.GetStep(0).Count);
    EXPECT_EQ(1, demand.GetStep(1).Count);

    // Trimming keeps three 0.1-share units despite rounding.
    // The following memory-only type still fits in the remaining budget.
    budget = TResourceVector::FromJobResources(CreateResources(/*cpu*/ 30, /*memory*/ 4_KB), capacity);
    demand.TrimToBudget(budget);
    ASSERT_EQ(3, demand.GetStep(0).Count);
    EXPECT_EQ(1, demand.GetStep(1).Count);

    auto movedDemand = std::move(demand);
    EXPECT_TRUE(demand.IsEmpty());
    EXPECT_EQ(0, demand.GetStepCount());
    ASSERT_EQ(2, movedDemand.GetStepCount());
    movedDemand.Consume(/*index*/ 0, /*count*/ 3);
    EXPECT_EQ(0, movedDemand.GetStep(0).Count);
    EXPECT_EQ(1, movedDemand.GetStep(1).Count);
    EXPECT_FALSE(movedDemand.IsEmpty());

    TDiscreteDemand assignedDemand({{.Resources = stepResources, .Count = 2}}, capacity);
    assignedDemand = std::move(movedDemand);
    EXPECT_TRUE(movedDemand.IsEmpty());
    EXPECT_EQ(0, movedDemand.GetStepCount());
    ASSERT_EQ(2, assignedDemand.GetStepCount());
    EXPECT_EQ(0, assignedDemand.GetStep(0).Count);
    assignedDemand.Consume(/*index*/ 1, /*count*/ 1);
    EXPECT_TRUE(assignedDemand.IsEmpty());
    EXPECT_EQ(2, assignedDemand.GetStepCount());
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NVectorHdrf
