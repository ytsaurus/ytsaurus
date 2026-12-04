#include "helpers.h"

#include <yt/yt/server/cell_balancer/bundle_scheduler.h>
#include <yt/yt/server/cell_balancer/config.h>
#include <yt/yt/server/cell_balancer/input_state.h>
#include <yt/yt/server/cell_balancer/mutations.h>
#include <yt/yt/server/cell_balancer/orchid_bindings.h>

#include <yt/yt/core/test_framework/framework.h>

#include <yt/yt/core/ytree/yson_struct.h>

namespace NYT::NCellBalancer {
namespace {

////////////////////////////////////////////////////////////////////////////////

class TStuckAllocationsTest
    : public ::testing::TestWithParam<int>
{
protected:
    TSchedulerInputState GenerateInput(int allocationCount)
    {
        auto input = GenerateSimpleInputContext(
            GetParam() == YTRoleTypeTabNode ? allocationCount : 0,
            /*writeThreadCount*/ 0,
            GetParam() == YTRoleTypeRpcProxy ? allocationCount : 0);

        if (GetParam() == YTRoleTypeTabNode) {
            GenerateNodeAllocationsForBundle(input, "bigd", allocationCount);
        } else {
            GenerateProxyAllocationsForBundle(input, "bigd", allocationCount);
        }

        MakeAllocationsStuck(&input);
        return input;
    }

    TIndexedEntries<TAllocationRequestState>& Allocations(const TBundleControllerStatePtr& state)
    {
        return GetParam() == YTRoleTypeTabNode ? state->NodeAllocations : state->ProxyAllocations;
    }

    void MakeAllocationsStuck(TSchedulerInputState* input)
    {
        for (const auto& [_, state] : Allocations(GetOrCrash(input->BundleStates, "bigd"))) {
            state->CreationTime = TInstant::Now() - TDuration::Days(1);
        }
    }

    void CompleteAllocation(TSchedulerInputState* input, const std::string& allocationId)
    {
        auto request = GetOrCrash(input->AllocationRequests, allocationId);
        request->Status->State = "COMPLETED";

        if (GetParam() == YTRoleTypeTabNode) {
            auto names = GenerateNodesForBundle(*input, "bigd", 1);
            const auto& name = *names.begin();
            request->Status->PodId = GetPodIdForInstance(name);
            request->Status->NodeId = GetOrCrash(input->TabletNodes, name)->Host;
            input->TabletNodes[name]->BundleControllerAnnotations = New<TBundleControllerInstanceAnnotations>();
        } else {
            auto names = GenerateProxiesForBundle(*input, "bigd", 1);
            const auto& name = *names.begin();
            request->Status->PodId = GetPodIdForInstance(name);
            input->RpcProxies[name]->BundleControllerAnnotations = New<TBundleControllerInstanceAnnotations>();
        }
    }

    void ApplyMutations(TSchedulerInputState* input, const TSchedulerMutations& mutations)
    {
        ApplyChangedStates(input, mutations);

        for (const auto& [id, allocation] : mutations.NewStuckAllocations) {
            input->StuckAllocations[id] = NYTree::CloneYsonStruct(allocation);
        }

        for (const auto& [id, request] : mutations.NewAllocations) {
            input->AllocationRequests[id] = NYTree::CloneYsonStruct(request);
        }
    }
};

////////////////////////////////////////////////////////////////////////////////

TEST_P(TStuckAllocationsTest, RetriesStuckAllocationAndKeepsAlerting)
{
    auto input = GenerateInput(1);
    auto [allocationId, allocationState] = *Allocations(input.BundleStates["bigd"]).begin();
    auto oldPodIdTemplate = allocationState->PodIdTemplate;

    TSchedulerMutations mutations;
    ScheduleBundles(input, &mutations);

    ASSERT_EQ(1, std::ssize(mutations.NewAllocations));
    const auto& state = GetOrCrash(mutations.ChangedStates, "bigd");
    ASSERT_EQ(1, std::ssize(Allocations(state)));
    EXPECT_FALSE(Allocations(state).contains(allocationId));
    ASSERT_EQ(1, std::ssize(mutations.NewStuckAllocations));
    const auto& stuckAllocation = GetOrCrash(mutations.NewStuckAllocations, allocationId);
    EXPECT_EQ("bigd", stuckAllocation->BundleName);
    EXPECT_EQ(GetParam() == YTRoleTypeTabNode ? "tab" : "rpc", stuckAllocation->InstanceType);
    const auto& stuckState = stuckAllocation->AllocationState;
    EXPECT_EQ(allocationState->CreationTime, stuckState->CreationTime);
    EXPECT_EQ(allocationState->PodIdTemplate, stuckState->PodIdTemplate);

    const auto& [newId, request] = *mutations.NewAllocations.begin();
    EXPECT_TRUE(Allocations(state).contains(newId));
    EXPECT_NE(allocationState->PodIdTemplate, request->Spec->PodIdTemplate);
    auto retryPodIdTemplate = request->Spec->PodIdTemplate;
    ASSERT_EQ(1, std::ssize(mutations.AlertsToFire));
    EXPECT_EQ("stuck_instance_allocation", mutations.AlertsToFire.front().Id);
    EXPECT_EQ("bigd:archived", mutations.AlertsToFire.front().BundleName);
    EXPECT_EQ("default", mutations.AlertsToFire.front().DataCenter);

    ApplyMutations(&input, mutations);
    EraseOrCrash(input.AllocationRequests, allocationId);

    TSchedulerMutations nextMutations;
    ScheduleBundles(input, &nextMutations);

    EXPECT_TRUE(nextMutations.NewAllocations.empty());
    EXPECT_TRUE(nextMutations.ChangedStates.empty());
    ASSERT_EQ(1, std::ssize(nextMutations.AlertsToFire));
    EXPECT_EQ("stuck_instance_allocation", nextMutations.AlertsToFire.front().Id);
    EXPECT_EQ("bigd:archived", nextMutations.AlertsToFire.front().BundleName);

    auto orchidInfo = NOrchid::GetBundlesInfo(input, nextMutations);
    EXPECT_TRUE(GetOrCrash(orchidInfo, "bigd")->Alerts.empty());
    EXPECT_FALSE(orchidInfo.contains("bigd:archived"));

    MakeAllocationsStuck(&input);

    TSchedulerMutations retryMutations;
    ScheduleBundles(input, &retryMutations);

    ASSERT_EQ(1, std::ssize(retryMutations.NewAllocations));
    const auto& nextPodIdTemplate = retryMutations.NewAllocations.begin()->second->Spec->PodIdTemplate;
    EXPECT_NE(oldPodIdTemplate, nextPodIdTemplate);
    EXPECT_NE(retryPodIdTemplate, nextPodIdTemplate);
}

TEST_P(TStuckAllocationsTest, GlobalArchiveLimit)
{
    auto input = GenerateInput(2);
    EXPECT_EQ(10, input.DynamicConfig->MaxStuckAllocationsToRetry);

    auto& allocations = Allocations(input.BundleStates["bigd"]);
    auto allocationId = allocations.begin()->first;
    allocations["bigd-request"] = allocations.begin()->second;
    EraseOrCrash(allocations, allocationId);
    input.AllocationRequests["bigd-request"] = GetOrCrash(input.AllocationRequests, allocationId);
    EraseOrCrash(input.AllocationRequests, allocationId);

    SetBundleInfo(input, "other", /*nodeCount*/ 1, /*writeThreadCount*/ 0, /*proxyCount*/ 1);
    GenerateNodeAllocationsForBundle(input, "other", 1);
    GenerateProxyAllocationsForBundle(input, "other", 1);

    const auto& otherState = input.BundleStates["other"];
    otherState->NodeAllocations.begin()->second->CreationTime = TInstant::Now() - TDuration::Days(1);
    otherState->ProxyAllocations.begin()->second->CreationTime = TInstant::Now() - TDuration::Days(1);

    input.DynamicConfig->MaxStuckAllocationsToRetry = 0;
    TSchedulerMutations disabledMutations;
    ScheduleBundles(input, &disabledMutations);
    EXPECT_TRUE(disabledMutations.NewStuckAllocations.empty());
    EXPECT_TRUE(disabledMutations.NewAllocations.empty());

    input.DynamicConfig->MaxStuckAllocationsToRetry = 2;
    TSchedulerMutations mutations;
    ScheduleBundles(input, &mutations);

    EXPECT_EQ(2, std::ssize(mutations.NewAllocations));
    EXPECT_EQ(2, std::ssize(mutations.NewStuckAllocations));
    EXPECT_FALSE(mutations.ChangedStates.contains("other"));

    ApplyMutations(&input, mutations);
    MakeAllocationsStuck(&input);

    TSchedulerMutations nextMutations;
    ScheduleBundles(input, &nextMutations);

    EXPECT_TRUE(nextMutations.NewAllocations.empty());
    EXPECT_TRUE(nextMutations.NewStuckAllocations.empty());
    EXPECT_EQ(2, std::ssize(input.StuckAllocations));
}

TEST_P(TStuckAllocationsTest, ArchivedAllocationsAreNotProcessed)
{
    auto input = GenerateInput(1);
    input.DynamicConfig->MaxStuckAllocationsToRetry = 1;
    auto allocationId = Allocations(input.BundleStates["bigd"]).begin()->first;

    CompleteAllocation(&input, allocationId);

    TSchedulerMutations mutations;
    ScheduleBundles(input, &mutations);

    EXPECT_EQ(1, std::ssize(mutations.NewStuckAllocations));
    EXPECT_EQ(1, std::ssize(mutations.NewAllocations));
    EXPECT_TRUE(mutations.ChangedNodeAnnotations.empty());
    EXPECT_TRUE(mutations.ChangedProxyAnnotations.empty());

    ApplyMutations(&input, mutations);

    TSchedulerMutations nextMutations;
    ScheduleBundles(input, &nextMutations);

    EXPECT_TRUE(nextMutations.ChangedNodeAnnotations.empty());
    EXPECT_TRUE(nextMutations.ChangedProxyAnnotations.empty());
    EXPECT_TRUE(nextMutations.NewDeallocations.empty());
    EXPECT_TRUE(nextMutations.CompletedAllocations.empty());
    EXPECT_EQ(1, std::ssize(input.StuckAllocations));
    ASSERT_EQ(1, std::ssize(nextMutations.AlertsToFire));
    EXPECT_EQ("stuck_instance_allocation", nextMutations.AlertsToFire.front().Id);

    MakeAllocationsStuck(&input);

    TSchedulerMutations retryMutations;
    ScheduleBundles(input, &retryMutations);

    EXPECT_TRUE(retryMutations.NewAllocations.empty());
    EXPECT_TRUE(retryMutations.NewStuckAllocations.empty());
}

TEST_P(TStuckAllocationsTest, DoesNotRetrySpareAllocations)
{
    auto input = GenerateInput(1);
    input.Config->HasInstanceAllocatorService = false;

    TSchedulerMutations mutations;
    ScheduleBundles(input, &mutations);
    ApplyMutations(&input, mutations);

    EXPECT_TRUE(mutations.NewAllocations.empty());
    EXPECT_TRUE(input.StuckAllocations.empty());
    EXPECT_EQ(1, std::ssize(Allocations(input.BundleStates["bigd"])));
    EXPECT_EQ(1, std::count_if(mutations.AlertsToFire.begin(), mutations.AlertsToFire.end(), [] (const auto& alert) {
        return alert.Id == "stuck_instance_allocation";
    }));
}

INSTANTIATE_TEST_SUITE_P(
    InstanceTypes,
    TStuckAllocationsTest,
    ::testing::Values(YTRoleTypeTabNode, YTRoleTypeRpcProxy));

////////////////////////////////////////////////////////////////////////////////

} // namespace
} // namespace NYT::NCellBalancer
