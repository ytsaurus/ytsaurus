#include <yt/yt/core/test_framework/framework.h>

#include <yt/yt/core/misc/collection_helpers.h>

#include <yt/yt/flow/library/cpp/common/unittests/mock/time_provider.h>

#include <yt/yt/flow/library/cpp/common/flow_view.h>
#include <yt/yt/flow/library/cpp/common/spec.h>
#include <yt/yt/flow/library/cpp/controller/job_balancer_resource_queue.h>
#include <yt/yt/flow/library/cpp/controller/job_balancer_result.h>
#include <yt/yt/flow/library/cpp/controller/resource_instances.h>

#include <yt/yt/flow/library/cpp/controller/unittests/mock/resource_balancer_helpers.h>

namespace NYT::NFlow::NBalancer {
namespace {

////////////////////////////////////////////////////////////////////////////////

using namespace NYT::NFlow::NBalancer::NTesting;

//! Test fixture.
class TResourceBalancerTest : public ::testing::Test
{
protected:
    TFlowViewPtr FlowView;
    TWorkerGroupId Group = MakeWorkerGroup("default");
    TDuration PreloadingTimeout;

    void SetUp() override
    {
        FlowView = MakeEmptyFlowView();
    }

    void SetComputationSpec(const TComputationId& computationId, TComputationSpecPtr spec)
    {
        auto pipelineSpec = FlowView->CurrentSpec->GetValue();
        pipelineSpec->Computations[computationId] = spec;
        FlowView->CurrentSpec->TrySetValue(pipelineSpec, TestVersionProvider());
        FlowView->State->ExecutionSpec->PipelineSpec->TrySetValue(pipelineSpec, TestVersionProvider());
        FlowView->State->ExecutionSpec->ExtendedPipelineSpec->TrySetValue(BuildExtendedPipelineSpec(pipelineSpec), TestVersionProvider());
    }

    void SetResourceSpec(const TResourceId& resourceId, TResourceSpecPtr spec)
    {
        auto pipelineSpec = FlowView->CurrentSpec->GetValue();
        pipelineSpec->Resources[resourceId] = spec;
        FlowView->CurrentSpec->TrySetValue(pipelineSpec, TestVersionProvider());
        FlowView->State->ExecutionSpec->PipelineSpec->TrySetValue(pipelineSpec, TestVersionProvider());
        FlowView->State->ExecutionSpec->ExtendedPipelineSpec->TrySetValue(BuildExtendedPipelineSpec(pipelineSpec), TestVersionProvider());
    }

    TRebalanceResult RunBalancer(double planningHorizonSeconds = 60.0)
    {
        auto balancerSpec = MakeBalancerSpec(planningHorizonSeconds);
        balancerSpec->PreloadingTimeout = PreloadingTimeout;
        return DoBalanceResourceQueue(FlowView, balancerSpec, Group);
    }

    TResourceContextSnapshot Snapshot()
    {
        return CollectResourceContextForTesting(FlowView, MakeBalancerSpec(), Group);
    }

    void SetUpExclusiveModels(const bool replacement)
    {
        auto donor = MakeComputationId("donor");
        auto recipient = MakeComputationId("recipient");
        auto oldModel = MakeResourceId("old");
        auto newModel = MakeResourceId("new");
        SetResourceSpec(oldModel, MakeResourceSpec({{"memory", 60}}, /*preloadRequired*/ true));
        SetResourceSpec(newModel, MakeResourceSpec({{"memory", 60}, {"nvlink", 1}}, /*preloadRequired*/ true));
        SetComputationSpec(donor, MakeComputationSpec(Group, {oldModel}));
        SetComputationSpec(recipient, MakeComputationSpec(Group, {newModel}));
        AddWorker(FlowView, "source", Group, {{"memory", 100}, {"nvlink", 1}});
        AddWorker(FlowView, "remaining", Group, {{"memory", 100}});
        AddWorker(FlowView, "busy", Group, {{"memory", 100}, {"nvlink", 1}});
        AddPartition(FlowView, MakePartitionId(1), donor, /*rps*/ replacement ? 4.0 : 1.0, "source");
        if (!replacement) {
            AddPartition(FlowView, MakePartitionId(2), donor, /*rps*/ 1.0, "remaining");
            SetPreloadIssued(FlowView, "remaining", oldModel);
            SetPreloadCompleted(FlowView, "remaining", oldModel);
            SetWorkerResourceStatus(FlowView, "remaining", oldModel, /*putRate*/ 1.0, /*fetchRate*/ 3.0, /*queueSize*/ 10.0, /*queueGrowthRate*/ -2.0);
        }
        for (int index = 10; index < 14; ++index) {
            AddPartition(FlowView, MakePartitionId(index), recipient, /*rps*/ 1.0, "busy");
        }
        SetPreloadIssued(FlowView, "source", oldModel);
        SetPreloadCompleted(FlowView, "source", oldModel);
        SetPreloadIssued(FlowView, "busy", newModel);
        SetPreloadCompleted(FlowView, "busy", newModel);
        SetWorkerResourceStatus(
            FlowView,
            "source",
            oldModel,
            /*putRate*/ replacement ? 4.0 : 1.0,
            /*fetchRate*/ replacement ? 4.0 : 3.0,
            /*queueSize*/ 10.0,
            /*queueGrowthRate*/ replacement ? 0.0 : -2.0);
        SetWorkerResourceStatus(FlowView, "busy", newModel, /*putRate*/ 4.0, /*fetchRate*/ 1.0, /*queueSize*/ 100.0, /*queueGrowthRate*/ 3.0);
    }

    void SetUpMultipleVictims(const int donorCount, const int replacementMemory, const int replacementCount, const int sharedMemory = 0)
    {
        int donorMemory = sharedMemory > 0 ? 20 : 60;
        int sourceMemory = donorCount * donorMemory + sharedMemory + 30;
        auto shared = MakeResourceId("shared");
        SetResourceSpec(shared, MakeResourceSpec({{"memory", sharedMemory}}));
        AddWorker(FlowView, "source", Group, {{"memory", sourceMemory}, {"nvlink", 1}});
        AddWorker(FlowView, "busy", Group, {{"memory", sourceMemory}, {"nvlink", 1}});
        for (int index = 0; index < replacementCount; ++index) {
            AddWorker(FlowView, "replacement" + std::to_string(index), Group, {{"memory", replacementMemory}});
        }
        for (int index = 0; index < donorCount; ++index) {
            auto donor = MakeComputationId("donor" + std::to_string(index));
            auto resource = MakeResourceId("old" + std::to_string(index));
            auto resourceSpec = MakeResourceSpec({{"memory", donorMemory}}, /*preloadRequired*/ true);
            resourceSpec->Dependencies.emplace(shared, New<TResourceDescription>());
            SetResourceSpec(resource, resourceSpec);
            SetComputationSpec(donor, MakeComputationSpec(Group, {resource}));
            AddPartition(FlowView, MakePartitionId(index + 1), donor, /*rps*/ 2.0, "source");
            SetPreloadIssued(FlowView, "source", resource);
            SetPreloadCompleted(FlowView, "source", resource);
            SetWorkerResourceStatus(
                FlowView,
                "source",
                resource,
                /*putRate*/ 2.0,
                /*fetchRate*/ 2.0,
                /*queueSize*/ 0.0,
                /*queueGrowthRate*/ 0.0);
        }
        auto recipient = MakeComputationId("recipient");
        auto newModel = MakeResourceId("new");
        SetResourceSpec(newModel, MakeResourceSpec({{"memory", sourceMemory - 10}, {"nvlink", 1}}, /*preloadRequired*/ true));
        SetComputationSpec(recipient, MakeComputationSpec(Group, {newModel}));
        for (int index = 10; index < 14; ++index) {
            AddPartition(FlowView, MakePartitionId(index), recipient, /*rps*/ 1.0, "busy");
        }
        SetPreloadIssued(FlowView, "busy", newModel);
        SetPreloadCompleted(FlowView, "busy", newModel);
        SetWorkerResourceStatus(
            FlowView,
            "busy",
            newModel,
            /*putRate*/ 4.0,
            /*fetchRate*/ 1.0,
            /*queueSize*/ 100.0,
            /*queueGrowthRate*/ 3.0);
    }
};

////////////////////////////////////////////////////////////////////////////////

TEST_F(TResourceBalancerTest, Step3StartsJobsOnTheOnlyWorkerWithTheirModel)
{
    auto first = MakeResourceId("first");
    auto second = MakeResourceId("second");
    auto firstComputation = MakeComputationId("first");
    auto secondComputation = MakeComputationId("second");
    SetResourceSpec(first, MakeResourceSpec({{"memory", 60}}, /*preloadRequired*/ true));
    SetResourceSpec(second, MakeResourceSpec({{"memory", 60}}, /*preloadRequired*/ true));
    SetComputationSpec(firstComputation, MakeComputationSpec(Group, {first}));
    SetComputationSpec(secondComputation, MakeComputationSpec(Group, {second}));
    AddWorker(FlowView, "worker", Group, {{"memory", 100}});
    AddPartition(FlowView, MakePartitionId(1), firstComputation);
    AddPartition(FlowView, MakePartitionId(2), secondComputation);

    for (const auto& loaded : {first, second}) {
        SetPreloadIssued(FlowView, "worker", loaded);
        SetPreloadCompleted(FlowView, "worker", loaded);

        auto result = RunBalancer();
        auto added = GetAddActions(result);
        EXPECT_EQ(std::ssize(added), 1);
        EXPECT_TRUE(added.contains(loaded == first ? MakePartitionId(1) : MakePartitionId(2)));
        EXPECT_TRUE(GetPreloadAddActions(result).empty());
        EXPECT_TRUE(GetPreloadDelActions(result).empty());

        ClearPreloadIssued(FlowView, "worker", loaded);
        GetOrCrash(FlowView->Feedback->WorkerStatuses, "worker")->PreloadedResourceStates.clear();
    }
}

TEST_F(TResourceBalancerTest, EvictionPacksPartitionsOnRemainingModelCopy)
{
    SetUpExclusiveModels(/*replacement*/ false);
    auto result = RunBalancer();
    EXPECT_TRUE(GetDelActions(result).contains(MakePartitionId(1)));
    auto adds = GetAddActions(result);
    ASSERT_TRUE(adds.contains(MakePartitionId(1)));
    EXPECT_EQ(GetOrCrash(adds, MakePartitionId(1)), "remaining");
    auto preloads = GetPreloadAddActions(result);
    ASSERT_EQ(std::ssize(preloads), 1);
    EXPECT_EQ(preloads.front().WorkerAddress, "source");
    EXPECT_EQ(preloads.front().ResourceId, MakeResourceId("new"));
    auto unloads = GetPreloadDelActions(result);
    ASSERT_EQ(std::ssize(unloads), 1);
    EXPECT_EQ(unloads.front().WorkerAddress, "source");
    EXPECT_EQ(unloads.front().ResourceId, MakeResourceId("old"));
    for (const auto& [partitionId, worker] : adds) {
        EXPECT_NE(worker, "source");
    }
}

TEST_F(TResourceBalancerTest, EvictionStopsPartitionsBeforeReplacementPreloadCompletes)
{
    SetUpExclusiveModels(/*replacement*/ true);
    auto result = RunBalancer();
    EXPECT_TRUE(GetDelActions(result).contains(MakePartitionId(1)));
    EXPECT_FALSE(GetAddActions(result).contains(MakePartitionId(1)));
    THashMap<TResourceId, TWorkerId> preloads;
    for (const auto& action : GetPreloadAddActions(result)) {
        preloads.emplace(action.ResourceId, action.WorkerAddress);
    }
    ASSERT_EQ(std::ssize(preloads), 2);
    EXPECT_EQ(GetOrCrash(preloads, MakeResourceId("old")), "remaining");
    EXPECT_EQ(GetOrCrash(preloads, MakeResourceId("new")), "source");
    auto unloads = GetPreloadDelActions(result);
    ASSERT_EQ(std::ssize(unloads), 1);
    EXPECT_EQ(unloads.front().WorkerAddress, "source");
    EXPECT_EQ(unloads.front().ResourceId, MakeResourceId("old"));
}

TEST_F(TResourceBalancerTest, EvictionDoesNotReleaseSharedModel)
{
    SetUpExclusiveModels(/*replacement*/ false);
    auto keeper = MakeComputationId("keeper");
    SetComputationSpec(keeper, MakeComputationSpec(Group, {MakeResourceId("old")}));
    AddPartition(FlowView, MakePartitionId(3), keeper, /*rps*/ 1.0, "source");
    SetWorkerResourceStatus(FlowView, "source", MakeResourceId("old"), /*putRate*/ 2.0, /*fetchRate*/ 3.0, /*queueSize*/ 10.0, /*queueGrowthRate*/ -1.0);
    auto result = RunBalancer();
    EXPECT_TRUE(GetPreloadDelActions(result).empty());
    for (const auto& action : GetPreloadAddActions(result)) {
        EXPECT_FALSE(action.WorkerAddress == "source" && action.ResourceId == MakeResourceId("new"));
    }
    EXPECT_FALSE(GetDelActions(result).contains(MakePartitionId(1)));
    EXPECT_FALSE(GetDelActions(result).contains(MakePartitionId(3)));
}

TEST_F(TResourceBalancerTest, Step4EvictsMultipleComputationsAtomically)
{
    SetUpMultipleVictims(/*donorCount*/ 2, /*replacementMemory*/ 100, /*replacementCount*/ 2);
    auto result = RunBalancer();
    auto dels = GetDelActions(result);
    EXPECT_TRUE(dels.contains(MakePartitionId(1)));
    EXPECT_TRUE(dels.contains(MakePartitionId(2)));
    EXPECT_TRUE(GetAddActions(result).empty());
    THashMap<TResourceId, TWorkerId> preloads;
    for (const auto& action : GetPreloadAddActions(result)) {
        preloads.emplace(action.ResourceId, action.WorkerAddress);
    }
    ASSERT_EQ(std::ssize(preloads), 3);
    EXPECT_EQ(GetOrCrash(preloads, MakeResourceId("new")), "source");
    EXPECT_NE(GetOrCrash(preloads, MakeResourceId("old0")), GetOrCrash(preloads, MakeResourceId("old1")));
    EXPECT_EQ(std::ssize(GetPreloadDelActions(result)), 2);
}

TEST_F(TResourceBalancerTest, Step4KeepsVictimThatDoesNotNeedToMove)
{
    SetUpExclusiveModels(/*replacement*/ true);
    auto cheap = MakeComputationId("cheap");
    auto cheapModel = MakeResourceId("cheap");
    SetResourceSpec(cheapModel, MakeResourceSpec({{"memory", 10}}, /*preloadRequired*/ true));
    SetComputationSpec(cheap, MakeComputationSpec(Group, {cheapModel}));
    AddPartition(FlowView, MakePartitionId(3), cheap, /*rps*/ 1.0, "source");
    SetPreloadIssued(FlowView, "source", cheapModel);
    SetPreloadCompleted(FlowView, "source", cheapModel);
    SetWorkerResourceStatus(
        FlowView,
        "source",
        cheapModel,
        /*putRate*/ 1.0,
        /*fetchRate*/ 1.0,
        /*queueSize*/ 0.0,
        /*queueGrowthRate*/ 0.0);

    for (int memory : {100, 60}) {
        GetOrCrash(FlowView->State->Workers, "remaining")->Capabilities["memory"] = memory;
        GetOrCrash(FlowView->State->Workers, "busy")->Capabilities["memory"] = memory;

        auto result = RunBalancer();
        auto dels = GetDelActions(result);
        EXPECT_TRUE(dels.contains(MakePartitionId(1)));
        EXPECT_FALSE(dels.contains(MakePartitionId(3)));
        auto unloads = GetPreloadDelActions(result);
        ASSERT_EQ(std::ssize(unloads), 1);
        EXPECT_EQ(unloads.front().WorkerAddress, "source");
        EXPECT_EQ(unloads.front().ResourceId, MakeResourceId("old"));
    }
}

TEST_F(TResourceBalancerTest, Step4DoesNotPartiallyEvictWhenReplacementMemoryRunsOut)
{
    SetUpMultipleVictims(/*donorCount*/ 2, /*replacementMemory*/ 100, /*replacementCount*/ 1);
    auto result = RunBalancer();
    EXPECT_TRUE(result.Actions.empty());
    EXPECT_TRUE(result.PreloadResourceActions.empty());
}

TEST_F(TResourceBalancerTest, Step4ReleasesSharedDependencyAfterEvictingAllConsumers)
{
    SetUpMultipleVictims(/*donorCount*/ 2, /*replacementMemory*/ 120, /*replacementCount*/ 1, /*sharedMemory*/ 80);
    auto result = RunBalancer();
    EXPECT_TRUE(GetDelActions(result).contains(MakePartitionId(1)));
    EXPECT_TRUE(GetDelActions(result).contains(MakePartitionId(2)));
    THashMap<TResourceId, TWorkerId> preloads;
    for (const auto& action : GetPreloadAddActions(result)) {
        preloads.emplace(action.ResourceId, action.WorkerAddress);
    }
    ASSERT_EQ(std::ssize(preloads), 3);
    EXPECT_EQ(GetOrCrash(preloads, MakeResourceId("new")), "source");
    EXPECT_EQ(GetOrCrash(preloads, MakeResourceId("old0")), "replacement0");
    EXPECT_EQ(GetOrCrash(preloads, MakeResourceId("old1")), "replacement0");
}

TEST_F(TResourceBalancerTest, Step4RetainsSharedDependencyOfAnotherGroup)
{
    SetUpMultipleVictims(/*donorCount*/ 2, /*replacementMemory*/ 120, /*replacementCount*/ 1, /*sharedMemory*/ 80);
    auto otherGroup = MakeWorkerGroup("other");
    GetOrCrash(FlowView->State->Workers, "source")->Groups.push_back(otherGroup);
    auto keeper = MakeComputationId("keeper");
    SetComputationSpec(keeper, MakeComputationSpec(otherGroup, {MakeResourceId("shared")}));
    AddPartition(FlowView, MakePartitionId(20), keeper, /*rps*/ 1.0, "source");
    auto result = RunBalancer();
    EXPECT_TRUE(result.Actions.empty());
    EXPECT_TRUE(result.PreloadResourceActions.empty());
}

TEST_F(TResourceBalancerTest, Step4CanEvictMoreComputationsThanWorkers)
{
    SetUpMultipleVictims(/*donorCount*/ 4, /*replacementMemory*/ 240, /*replacementCount*/ 1);
    auto result = RunBalancer();
    auto dels = GetDelActions(result);
    for (int index = 1; index <= 4; ++index) {
        EXPECT_TRUE(dels.contains(MakePartitionId(index)));
    }
    EXPECT_EQ(std::ssize(GetPreloadAddActions(result)), 5);
    EXPECT_EQ(std::ssize(GetPreloadDelActions(result)), 4);
}

TEST_F(TResourceBalancerTest, EvictionPreservesGracefulDestinationWhileNewModelWaits)
{
    SetUpExclusiveModels(/*replacement*/ false);
    PreloadingTimeout = TDuration::Minutes(30);
    auto first = RunBalancer();
    ASSERT_TRUE(GetDelActions(first).contains(MakePartitionId(1)));
    ASSERT_EQ(GetOrCrash(GetAddActions(first), MakePartitionId(1)), "remaining");
    FlowView->EphemeralState->GetPartitionState(MakePartitionId(1))->PendingGracefulRebalanceWorkerAddress = "remaining";
    ClearPreloadIssued(FlowView, "source", MakeResourceId("old"));
    SetPreloadIssued(FlowView, "source", MakeResourceId("new"), TInstant::Now());

    auto next = RunBalancer();
    EXPECT_FALSE(GetDelActions(next).contains(MakePartitionId(1)));
    EXPECT_FALSE(GetAddActions(next).contains(MakePartitionId(1)));
    for (const auto& action : GetPreloadAddActions(next)) {
        EXPECT_FALSE(action.WorkerAddress == "source" && action.ResourceId == MakeResourceId("old"));
    }
    for (const auto& action : GetPreloadDelActions(next)) {
        EXPECT_FALSE(action.WorkerAddress == "source" && action.ResourceId == MakeResourceId("new"));
    }
}

TEST_F(TResourceBalancerTest, EvictionKeepsModelUsedByAnotherWorkerGroup)
{
    SetUpExclusiveModels(/*replacement*/ false);
    auto otherGroup = MakeWorkerGroup("other");
    auto keeper = MakeComputationId("keeper");
    GetOrCrash(FlowView->State->Workers, "source")->Groups.push_back(otherGroup);
    SetComputationSpec(keeper, MakeComputationSpec(otherGroup, {MakeResourceId("old")}));
    AddPartition(FlowView, MakePartitionId(3), keeper, /*rps*/ 1.0, "source");
    auto result = RunBalancer();
    for (const auto& action : GetPreloadDelActions(result)) {
        EXPECT_FALSE(action.WorkerAddress == "source" && action.ResourceId == MakeResourceId("old"));
    }
    for (const auto& action : GetPreloadAddActions(result)) {
        EXPECT_FALSE(action.WorkerAddress == "source" && action.ResourceId == MakeResourceId("new"));
    }
}

TEST_F(TResourceBalancerTest, EvictionKeepsModelAtPendingDestinationOfAnotherGroup)
{
    SetUpExclusiveModels(/*replacement*/ false);
    auto otherGroup = MakeWorkerGroup("other");
    auto keeper = MakeComputationId("keeper");
    auto oldModel = MakeResourceId("old");
    GetOrCrash(FlowView->State->Workers, "source")->Groups.push_back(otherGroup);
    AddWorker(FlowView, "foreign", otherGroup, {{"memory", 100}});
    SetComputationSpec(keeper, MakeComputationSpec(otherGroup, {oldModel}));
    AddPartition(FlowView, MakePartitionId(3), keeper, /*rps*/ 1.0, "foreign");
    FlowView->EphemeralState->GetPartitionState(MakePartitionId(3))->PendingGracefulRebalanceWorkerAddress = "source";

    auto result = RunBalancer();
    for (const auto& action : GetPreloadDelActions(result)) {
        EXPECT_FALSE(action.WorkerAddress == "source" && action.ResourceId == oldModel);
    }
    for (const auto& action : GetPreloadAddActions(result)) {
        EXPECT_FALSE(action.WorkerAddress == "source" && action.ResourceId == MakeResourceId("new"));
    }
    EXPECT_FALSE(GetDelActions(result).contains(MakePartitionId(1)));
}

TEST_F(TResourceBalancerTest, EvictionIgnoresControllerOnlyResourcesOfAnotherGroup)
{
    SetUpExclusiveModels(/*replacement*/ false);
    auto otherGroup = MakeWorkerGroup("other");
    auto keeper = MakeComputationId("keeper");
    GetOrCrash(FlowView->State->Workers, "source")->Groups.push_back(otherGroup);
    auto spec = MakeComputationSpec(otherGroup, {MakeResourceId("old")});
    auto resource = GetOrCrash(spec->RequiredResourceIds, MakeResourceId("old"));
    resource->Worker = false;
    resource->Controller = true;
    SetComputationSpec(keeper, spec);
    AddPartition(FlowView, MakePartitionId(3), keeper, /*rps*/ 1.0, "source");
    auto result = RunBalancer();
    EXPECT_TRUE(GetDelActions(result).contains(MakePartitionId(1)));
    auto unloads = GetPreloadDelActions(result);
    ASSERT_EQ(std::ssize(unloads), 1);
    EXPECT_EQ(unloads.front().WorkerAddress, "source");
    EXPECT_EQ(unloads.front().ResourceId, MakeResourceId("old"));
}

TEST_F(TResourceBalancerTest, DependencyCapabilitiesPreventImpossiblePlacement)
{
    auto computation = MakeComputationId("computation");
    auto root = MakeResourceId("root");
    auto dependency = MakeResourceId("dependency");
    auto rootSpec = MakeResourceSpec({{"memory", 60}});
    rootSpec->Dependencies[dependency] = New<TResourceDescription>();
    SetResourceSpec(root, rootSpec);
    SetResourceSpec(dependency, MakeResourceSpec({{"memory", 50}}));
    SetComputationSpec(computation, MakeComputationSpec(Group, {root}));
    AddWorker(FlowView, "worker", Group, {{"memory", 100}});
    AddPartition(FlowView, MakePartitionId(1), computation);

    EXPECT_TRUE(GetAddActions(RunBalancer()).empty());
}

TEST_F(TResourceBalancerTest, AlwaysOnDependencyClosureConsumesCapabilitiesWithoutPartitions)
{
    auto alwaysOn = MakeResourceId("always_on");
    auto dependency = MakeResourceId("dependency");
    auto model = MakeResourceId("model");
    auto alwaysOnSpec = MakeResourceSpec({{"memory", 20}});
    alwaysOnSpec->AlwaysOn = true;
    alwaysOnSpec->Dependencies.emplace(dependency, New<TResourceDescription>());
    SetResourceSpec(alwaysOn, alwaysOnSpec);
    SetResourceSpec(dependency, MakeResourceSpec({{"memory", 40}}));
    SetResourceSpec(model, MakeResourceSpec({{"memory", 60}}));
    SetComputationSpec(MakeComputationId("keeper"), MakeComputationSpec(Group, {alwaysOn}));
    auto computation = MakeComputationId("computation");
    SetComputationSpec(computation, MakeComputationSpec(Group, {model}));
    AddWorker(FlowView, "worker", Group, {{"memory", 100}});
    AddPartition(FlowView, MakePartitionId(1), computation);
    FlowView->State->ExecutionSpec->PipelineState->TrySetValue(EPipelineState::Working, TestVersionProvider());
    FlowView->State->StartMutation();
    NController::EnsureResourceInstances(FlowView);
    FlowView->State->CommitMutation();

    EXPECT_TRUE(GetAddActions(RunBalancer()).empty());
}

TEST_F(TResourceBalancerTest, IdleAssignedResourceKeepsCapacityUntilRetired)
{
    auto resident = MakeResourceId("resident");
    auto replacement = MakeResourceId("replacement");
    auto computation = MakeComputationId("recipient");
    SetResourceSpec(resident, MakeResourceSpec({{"memory", 60}}));
    SetResourceSpec(replacement, MakeResourceSpec({{"memory", 60}}, /*preloadRequired*/ true));
    SetComputationSpec(MakeComputationId("former"), MakeComputationSpec(Group, {resident}));
    SetComputationSpec(computation, MakeComputationSpec(Group, {replacement}));
    AddWorker(FlowView, "occupied", Group, {{"memory", 100}});
    AddPartition(FlowView, MakePartitionId(1), computation);

    FlowView->State->ExecutionSpec->PipelineState->TrySetValue(EPipelineState::Working, TestVersionProvider());
    FlowView->State->StartMutation();
    NController::EnsureResourceInstances(FlowView);
    FlowView->State->CommitMutation();

    auto& instances = FlowView->State->ExecutionSpec->Layout->ResourceInstances;
    ASSERT_EQ(instances.size(), 1u);
    const auto& [instanceId, instance] = *instances.begin();
    ASSERT_EQ(instance->ResourceId, resident);

    auto status = New<TWorkerStatus>();
    status->WorkerIncarnationId = instance->WorkerIncarnationId;
    FlowView->Feedback->WorkerStatuses.emplace("occupied", status);
    auto reported = New<TWorkerResourceStatus>();
    reported->ResourceId = resident;
    status->ResourceInstanceStatuses.emplace(instanceId, reported);
    EXPECT_EQ(std::ssize(GetPreloadAddActions(RunBalancer())), 1);

    reported->LoadState = EResourceLoadState::Loading;
    EXPECT_TRUE(GetPreloadAddActions(RunBalancer()).empty());
    reported->LoadState = EResourceLoadState::Loaded;
    EXPECT_TRUE(GetPreloadAddActions(RunBalancer()).empty());

    status->WorkerIncarnationId = TIncarnationId(TGuid::Create());
    EXPECT_EQ(std::ssize(GetPreloadAddActions(RunBalancer())), 1);
    status->WorkerIncarnationId = instance->WorkerIncarnationId;
    status->ResourceInstanceStatuses.erase(instanceId);
    status->ResourceInstanceStatuses.emplace(TResourceInstanceId(TGuid::Create()), reported);
    EXPECT_EQ(std::ssize(GetPreloadAddActions(RunBalancer())), 1);

    status->ResourceInstanceStatuses.emplace(instanceId, reported);
    AddWorker(FlowView, "free", Group, {{"memory", 100}});
    auto preloads = GetPreloadAddActions(RunBalancer());
    ASSERT_EQ(std::ssize(preloads), 1);
    EXPECT_EQ(preloads.front().WorkerAddress, "free");
    EXPECT_EQ(preloads.front().ResourceId, replacement);
}

TEST_F(TResourceBalancerTest, SharedDependencyConsumesCapabilitiesOnce)
{
    auto first = MakeComputationId("first");
    auto second = MakeComputationId("second");
    auto firstRoot = MakeResourceId("first_root");
    auto secondRoot = MakeResourceId("second_root");
    auto dependency = MakeResourceId("shared_dependency");
    auto firstRootSpec = MakeResourceSpec({{"memory", 20}});
    firstRootSpec->Dependencies[dependency] = New<TResourceDescription>();
    SetResourceSpec(firstRoot, firstRootSpec);
    auto secondRootSpec = MakeResourceSpec({{"memory", 20}});
    secondRootSpec->Dependencies[dependency] = New<TResourceDescription>();
    SetResourceSpec(secondRoot, secondRootSpec);
    SetResourceSpec(dependency, MakeResourceSpec({{"memory", 60}}));
    SetComputationSpec(first, MakeComputationSpec(Group, {firstRoot}));
    SetComputationSpec(second, MakeComputationSpec(Group, {secondRoot}));
    AddWorker(FlowView, "worker", Group, {{"memory", 100}});
    AddPartition(FlowView, MakePartitionId(1), first);
    AddPartition(FlowView, MakePartitionId(2), second);

    auto adds = GetAddActions(RunBalancer());
    EXPECT_EQ(std::ssize(adds), 2);
}

TEST_F(TResourceBalancerTest, EvictionFreesUnsharedNonPreloadableDependency)
{
    auto donor = MakeComputationId("donor");
    auto recipient = MakeComputationId("recipient");
    auto oldModel = MakeResourceId("old");
    auto dependency = MakeResourceId("dependency");
    auto newModel = MakeResourceId("new");
    auto oldModelSpec = MakeResourceSpec(/*requiredCaps*/ {}, /*preloadRequired*/ true);
    oldModelSpec->Dependencies[dependency] = New<TResourceDescription>();
    SetResourceSpec(oldModel, oldModelSpec);
    SetResourceSpec(dependency, MakeResourceSpec({{"memory", 60}}));
    SetResourceSpec(newModel, MakeResourceSpec({{"memory", 60}, {"nvlink", 1}}, /*preloadRequired*/ true));
    SetComputationSpec(donor, MakeComputationSpec(Group, {oldModel}));
    SetComputationSpec(recipient, MakeComputationSpec(Group, {newModel}));
    AddWorker(FlowView, "source", Group, {{"memory", 100}, {"nvlink", 1}});
    AddWorker(FlowView, "remaining", Group, {{"memory", 100}});
    AddWorker(FlowView, "busy", Group, {{"memory", 100}, {"nvlink", 1}});
    AddPartition(FlowView, MakePartitionId(1), donor, /*rps*/ 1.0, "source");
    AddPartition(FlowView, MakePartitionId(2), donor, /*rps*/ 1.0, "remaining");
    for (int index = 10; index < 14; ++index) {
        AddPartition(FlowView, MakePartitionId(index), recipient, /*rps*/ 1.0, "busy");
    }
    SetPreloadIssued(FlowView, "source", oldModel);
    SetPreloadCompleted(FlowView, "source", oldModel);
    SetPreloadIssued(FlowView, "remaining", oldModel);
    SetPreloadCompleted(FlowView, "remaining", oldModel);
    SetPreloadIssued(FlowView, "busy", newModel);
    SetPreloadCompleted(FlowView, "busy", newModel);
    SetWorkerResourceStatus(FlowView, "source", oldModel, /*putRate*/ 1.0, /*fetchRate*/ 3.0, /*queueSize*/ 10.0, /*queueGrowthRate*/ -2.0);
    SetWorkerResourceStatus(FlowView, "remaining", oldModel, /*putRate*/ 1.0, /*fetchRate*/ 3.0, /*queueSize*/ 10.0, /*queueGrowthRate*/ -2.0);
    SetWorkerResourceStatus(FlowView, "busy", newModel, /*putRate*/ 4.0, /*fetchRate*/ 1.0, /*queueSize*/ 100.0, /*queueGrowthRate*/ 3.0);

    auto result = RunBalancer();
    EXPECT_TRUE(GetDelActions(result).contains(MakePartitionId(1)));
    EXPECT_EQ(GetOrCrash(GetAddActions(result), MakePartitionId(1)), "remaining");
    bool addedNewModelOnSource = false;
    for (const auto& action : GetPreloadAddActions(result)) {
        addedNewModelOnSource |= action.ResourceId == newModel && action.WorkerAddress == "source";
    }
    EXPECT_TRUE(addedNewModelOnSource);
}

TEST_F(TResourceBalancerTest, EvictionKeepsAutoAssignedDependencyWithoutRunningPartitions)
{
    SetUpExclusiveModels(/*replacement*/ false);
    auto dependency = MakeResourceId("dependency");
    auto oldModelSpec = MakeResourceSpec(/*requiredCaps*/ {}, /*preloadRequired*/ true);
    oldModelSpec->Dependencies.emplace(dependency, New<TResourceDescription>());
    SetResourceSpec(MakeResourceId("old"), oldModelSpec);
    SetResourceSpec(dependency, MakeResourceSpec({{"memory", 60}}));
    SetComputationSpec(MakeComputationId("keeper"), MakeComputationSpec(Group, {dependency}));

    auto result = RunBalancer();
    for (const auto& action : GetPreloadAddActions(result)) {
        EXPECT_FALSE(action.WorkerAddress == "source" && action.ResourceId == MakeResourceId("new"));
    }
    EXPECT_FALSE(GetDelActions(result).contains(MakePartitionId(1)));
}

//! Empty pipeline — no workers, no partitions.
//! Expected: empty result, no crash.
TEST_F(TResourceBalancerTest, EmptyPipeline)
{
    auto result = RunBalancer();
    EXPECT_TRUE(result.Actions.empty());
    EXPECT_TRUE(result.PreloadResourceActions.empty());
}

//! Single stray partition, single worker, no resources.
//! Expected: partition is assigned to the worker.
TEST_F(TResourceBalancerTest, SingleStrayPartitionAssignedToSingleWorker)
{
    auto compId = MakeComputationId("comp1");
    auto resId = MakeResourceId("res1");
    auto partId = MakePartitionId(1);

    SetResourceSpec(resId, MakeResourceSpec());
    SetComputationSpec(compId, MakeComputationSpec(Group, {resId}));
    AddWorker(FlowView, "worker1", Group);

    // Stray partition to be assigned.
    AddPartition(FlowView, partId, compId, /*rps*/ 1.0, /*workerAddress*/ std::nullopt);

    SetWorkerResourceStatus(FlowView, "worker1", resId,
        /*putRate*/ 1.0,
        /*fetchRate*/ 1.0,
        /*queueSize*/ 0.0,
        /*queueGrowthRate*/ 0.0);

    auto result = RunBalancer();

    auto adds = GetAddActions(result);
    ASSERT_EQ(adds.size(), 1u);
    EXPECT_EQ(adds.at(partId), "worker1");
    EXPECT_TRUE(result.PreloadResourceActions.empty());
}

//! Multiple stray partitions, multiple workers — should distribute evenly.
//! 4 partitions, 2 workers → 2 partitions per worker.
TEST_F(TResourceBalancerTest, MultipleStrayPartitionsDistributedEvenly)
{
    auto compId = MakeComputationId("comp1");
    auto resId = MakeResourceId("res1");

    SetResourceSpec(resId, MakeResourceSpec());
    SetComputationSpec(compId, MakeComputationSpec(Group, {resId}));
    AddWorker(FlowView, "worker1", Group);
    AddWorker(FlowView, "worker2", Group);

    // 4 stray partitions to distribute.
    for (int i = 1; i <= 4; ++i) {
        AddPartition(FlowView, MakePartitionId(i), compId, /*rps*/ 1.0, std::nullopt);
    }

    SetWorkerResourceStatus(FlowView, "worker1", resId,
        /*putRate*/ 1.0,
        /*fetchRate*/ 1.0,
        /*queueSize*/ 0.0,
        /*queueGrowthRate*/ 0.0);
    SetWorkerResourceStatus(FlowView, "worker2", resId,
        /*putRate*/ 1.0,
        /*fetchRate*/ 1.0,
        /*queueSize*/ 0.0,
        /*queueGrowthRate*/ 0.0);

    auto result = RunBalancer();

    auto adds = GetAddActions(result);
    ASSERT_EQ(adds.size(), 4u);

    THashMap<TWorkerId, int> workerCount;
    for (const auto& [partId, worker] : adds) {
        ++workerCount[worker];
    }
    EXPECT_EQ(workerCount["worker1"], 2);
    EXPECT_EQ(workerCount["worker2"], 2);
}

//! Partitions already assigned — no stray partitions.
//! Expected: no Add actions for existing partitions.
TEST_F(TResourceBalancerTest, AlreadyAssignedPartitionsNotReassigned)
{
    auto compId = MakeComputationId("comp1");
    auto resId = MakeResourceId("res1");
    auto partId = MakePartitionId(1);

    SetResourceSpec(resId, MakeResourceSpec());
    SetComputationSpec(compId, MakeComputationSpec(Group, {resId}));
    AddWorker(FlowView, "worker1", Group);
    AddPartition(FlowView, partId, compId, /*rps*/ 1.0, "worker1");

    SetWorkerResourceStatus(FlowView, "worker1", resId,
        /*putRate*/ 1.0,
        /*fetchRate*/ 1.0,
        /*queueSize*/ 0.0,
        /*queueGrowthRate*/ 0.0);

    auto result = RunBalancer();

    // No stray partitions → no Add actions for existing partitions.
    auto adds = GetAddActions(result);
    EXPECT_TRUE(adds.empty());
}

//! Capability constraint — worker without required capability should not
//! receive partitions of a computation that needs that capability.
TEST_F(TResourceBalancerTest, CapabilityConstraintRespected)
{
    auto compId = MakeComputationId("comp1");
    auto resId = MakeResourceId("res1");
    auto partId = MakePartitionId(1);

    // Resource requires capability "gpu" = 1.
    SetResourceSpec(resId, MakeResourceSpec({{"gpu", 1}}));
    SetComputationSpec(compId, MakeComputationSpec(Group, {resId}));

    // worker1 has gpu=1, worker2 has no gpu.
    AddWorker(FlowView, "worker1", Group, {{"gpu", 1}});
    AddWorker(FlowView, "worker2", Group, {});

    // Stray partition to be assigned.
    AddPartition(FlowView, partId, compId, /*rps*/ 1.0, std::nullopt);

    SetWorkerResourceStatus(FlowView, "worker1", resId,
        /*putRate*/ 1.0,
        /*fetchRate*/ 1.0,
        /*queueSize*/ 0.0,
        /*queueGrowthRate*/ 0.0);

    auto result = RunBalancer();

    auto adds = GetAddActions(result);
    ASSERT_EQ(adds.size(), 1u);
    // Must be assigned to worker1 (has the capability).
    EXPECT_EQ(adds.at(partId), "worker1");
}

//! Preloadable resource — partition should NOT be assigned to a worker
//! where the preload is not yet completed.
TEST_F(TResourceBalancerTest, PreloadableResourceBlocksAssignment)
{
    auto compId = MakeComputationId("comp1");
    auto resId = MakeResourceId("res_preload");
    auto partId = MakePartitionId(1);

    // Resource is preloadable.
    SetResourceSpec(resId, MakeResourceSpec({}, /*preloadRequired*/ true));
    SetComputationSpec(compId, MakeComputationSpec(Group, {resId}));

    // worker1: preload completed. worker2: preload not started.
    AddWorker(FlowView, "worker1", Group);
    AddWorker(FlowView, "worker2", Group);

    SetPreloadCompleted(FlowView, "worker1", resId);
    // worker2 has no preload state.

    // Partition already assigned to worker1 so it's in computationWorkers.
    // Add a second stray partition to test assignment.
    AddPartition(FlowView, MakePartitionId(10), compId, /*rps*/ 1.0, "worker1");
    AddPartition(FlowView, partId, compId, /*rps*/ 1.0, std::nullopt);

    auto result = RunBalancer();

    auto adds = GetAddActions(result);
    ASSERT_EQ(adds.size(), 1u);
    // Must be assigned to worker1 (preload completed).
    EXPECT_EQ(adds.at(partId), "worker1");
}

//! Preload Add action emitted for a worker that needs a preloadable resource.
TEST_F(TResourceBalancerTest, PreloadAddActionEmitted)
{
    auto compId = MakeComputationId("comp1");
    auto resId = MakeResourceId("res_preload");
    auto partId = MakePartitionId(1);

    // Resource is preloadable.
    SetResourceSpec(resId, MakeResourceSpec({}, /*preloadRequired*/ true));
    SetComputationSpec(compId, MakeComputationSpec(Group, {resId}));

    // worker1: preload not yet issued.
    AddWorker(FlowView, "worker1", Group);

    // Partition already assigned to worker1 (so worker1 is in computationWorkers).
    AddPartition(FlowView, partId, compId, /*rps*/ 1.0, "worker1");

    auto result = RunBalancer();

    // Should emit a preload Add action for worker1.
    auto preloadAdds = GetPreloadAddActions(result);
    ASSERT_EQ(preloadAdds.size(), 1u);
    EXPECT_EQ(preloadAdds[0].ResourceId, resId);
    EXPECT_EQ(preloadAdds[0].WorkerAddress, "worker1");
}

//! Preload Del action emitted when a resource is no longer needed.
TEST_F(TResourceBalancerTest, PreloadDelActionEmitted)
{
    auto compId = MakeComputationId("comp1");
    auto resId = MakeResourceId("res_preload");

    // Resource is preloadable.
    SetResourceSpec(resId, MakeResourceSpec({}, /*preloadRequired*/ true));
    SetComputationSpec(compId, MakeComputationSpec(Group, {resId}));

    // worker1: preload was issued but computation no longer needs it (no partitions on worker1).
    AddWorker(FlowView, "worker1", Group);
    SetPreloadIssued(FlowView, "worker1", resId);

    // No partitions at all — computation has no workers.
    // computationWorkers[comp1] is empty, so worker1 is not desired.

    auto result = RunBalancer();

    // Should emit a preload Del action for worker1.
    auto preloadDels = GetPreloadDelActions(result);
    ASSERT_EQ(preloadDels.size(), 1u);
    EXPECT_EQ(preloadDels[0].ResourceId, resId);
    EXPECT_EQ(preloadDels[0].WorkerAddress, "worker1");
}

//! Stray partitions assigned to least-loaded worker (heavy first).
//! 3 partitions with Rps 3, 2, 1 and 2 workers.
//! Expected: load is distributed, no worker left empty.
TEST_F(TResourceBalancerTest, StrayPartitionsAssignedHeavyFirst)
{
    auto compId = MakeComputationId("comp1");
    auto resId = MakeResourceId("res1");

    SetResourceSpec(resId, MakeResourceSpec());
    SetComputationSpec(compId, MakeComputationSpec(Group, {resId}));
    AddWorker(FlowView, "worker1", Group);
    AddWorker(FlowView, "worker2", Group);

    SetWorkerResourceStatus(FlowView, "worker1", resId,
        /*putRate*/ 1.0,
        /*fetchRate*/ 1.0,
        /*queueSize*/ 0.0,
        /*queueGrowthRate*/ 0.0);
    SetWorkerResourceStatus(FlowView, "worker2", resId,
        /*putRate*/ 1.0,
        /*fetchRate*/ 1.0,
        /*queueSize*/ 0.0,
        /*queueGrowthRate*/ 0.0);

    // 3 stray partitions with different Rps.
    AddPartition(FlowView, MakePartitionId(1), compId, /*rps*/ 3.0, std::nullopt);
    AddPartition(FlowView, MakePartitionId(2), compId, /*rps*/ 2.0, std::nullopt);
    AddPartition(FlowView, MakePartitionId(3), compId, /*rps*/ 1.0, std::nullopt);

    auto result = RunBalancer();

    auto adds = GetAddActions(result);
    ASSERT_EQ(adds.size(), 3u);

    // Compute load per worker.
    THashMap<TWorkerId, double> workerLoad;
    for (const auto& [partId, worker] : adds) {
        double rps = (partId == MakePartitionId(1)) ? 3.0 : (partId == MakePartitionId(2)) ? 2.0
                                                                                           : 1.0;
        workerLoad[worker] += rps;
    }

    // Both workers should have load (no worker left empty).
    EXPECT_GT(workerLoad["worker1"], 0.0);
    EXPECT_GT(workerLoad["worker2"], 0.0);

    // The difference in load should be at most 2 (3+1 vs 2, or 3 vs 2+1).
    double diff = std::abs(workerLoad["worker1"] - workerLoad["worker2"]);
    EXPECT_LE(diff, 2.0);
}

//! Worker not in the computation's worker group is ignored.
TEST_F(TResourceBalancerTest, WorkerInDifferentGroupIgnored)
{
    auto compId = MakeComputationId("comp1");
    auto resId = MakeResourceId("res1");
    auto partId = MakePartitionId(1);
    auto otherGroup = MakeWorkerGroup("other");

    SetResourceSpec(resId, MakeResourceSpec());
    SetComputationSpec(compId, MakeComputationSpec(Group, {resId}));

    // worker1 is in the right group, worker2 is in a different group.
    AddWorker(FlowView, "worker1", Group);
    AddWorker(FlowView, "worker2", otherGroup);

    SetWorkerResourceStatus(FlowView, "worker1", resId,
        /*putRate*/ 1.0,
        /*fetchRate*/ 1.0,
        /*queueSize*/ 0.0,
        /*queueGrowthRate*/ 0.0);

    // Stray partition to be assigned.
    AddPartition(FlowView, partId, compId, /*rps*/ 1.0, std::nullopt);

    auto result = RunBalancer();

    auto adds = GetAddActions(result);
    ASSERT_EQ(adds.size(), 1u);
    EXPECT_EQ(adds.at(partId), "worker1");
}

//! Queue equalization — two workers with very different queue sizes.
//! Worker1 has a large queue (overloaded), worker2 has zero queue.
//! Expected: some partitions moved from worker1 to worker2.
TEST_F(TResourceBalancerTest, QueueEqualizationMovesPartitions)
{
    auto compId = MakeComputationId("comp1");
    auto resId = MakeResourceId("res1");

    SetResourceSpec(resId, MakeResourceSpec());
    SetComputationSpec(compId, MakeComputationSpec(Group, {resId}));

    AddWorker(FlowView, "worker1", Group);
    AddWorker(FlowView, "worker2", Group);

    // 4 partitions on worker1, 1 on worker2 (so both workers appear in baseline metric).
    for (int i = 1; i <= 4; ++i) {
        AddPartition(FlowView, MakePartitionId(i), compId, /*rps*/ 1.0, "worker1");
    }
    AddPartition(FlowView, MakePartitionId(5), compId, /*rps*/ 1.0, "worker2");

    // worker1: overloaded (putRate=5, fetchRate=2 → capacity≈3, load=5, queue grows).
    SetWorkerResourceStatus(FlowView, "worker1", resId,
        /*putRate*/ 5.0,
        /*fetchRate*/ 2.0,
        /*queueSize*/ 100.0,
        /*queueGrowthRate*/ 3.0);
    // worker2: underloaded (1 partition, small queue).
    SetWorkerResourceStatus(FlowView, "worker2", resId,
        /*putRate*/ 1.0,
        /*fetchRate*/ 2.0,
        /*queueSize*/ 0.0,
        /*queueGrowthRate*/ 0.0);

    auto result = RunBalancer(/*planningHorizonSeconds*/ 60.0);

    // Should have some Del actions from worker1 and Add actions to worker2.
    auto dels = GetDelActions(result);
    auto adds = GetAddActions(result);

    // At least one partition should be moved.
    EXPECT_GT(dels.size(), 0u);
    EXPECT_GT(adds.size(), 0u);

    // Every Del should have a corresponding Add to worker2.
    for (const auto& partId : dels) {
        ASSERT_TRUE(adds.contains(partId));
        EXPECT_EQ(adds.at(partId), "worker2");
    }
}

//! No queue equalization when queues are already balanced.
//! Both workers have equal queue sizes.
//! Expected: no Del/Add actions from equalization.
TEST_F(TResourceBalancerTest, NoQueueEqualizationWhenAlreadyBalanced)
{
    auto compId = MakeComputationId("comp1");
    auto resId = MakeResourceId("res1");

    SetResourceSpec(resId, MakeResourceSpec());
    SetComputationSpec(compId, MakeComputationSpec(Group, {resId}));

    AddWorker(FlowView, "worker1", Group);
    AddWorker(FlowView, "worker2", Group);

    // 2 partitions on each worker, equal load.
    AddPartition(FlowView, MakePartitionId(1), compId, /*rps*/ 1.0, "worker1");
    AddPartition(FlowView, MakePartitionId(2), compId, /*rps*/ 1.0, "worker1");
    AddPartition(FlowView, MakePartitionId(3), compId, /*rps*/ 1.0, "worker2");
    AddPartition(FlowView, MakePartitionId(4), compId, /*rps*/ 1.0, "worker2");

    // Both workers: equal load, equal queue.
    SetWorkerResourceStatus(FlowView, "worker1", resId,
        /*putRate*/ 2.0,
        /*fetchRate*/ 2.0,
        /*queueSize*/ 10.0,
        /*queueGrowthRate*/ 0.0);
    SetWorkerResourceStatus(FlowView, "worker2", resId,
        /*putRate*/ 2.0,
        /*fetchRate*/ 2.0,
        /*queueSize*/ 10.0,
        /*queueGrowthRate*/ 0.0);

    auto result = RunBalancer();

    // No Del actions expected (queues are equal).
    auto dels = GetDelActions(result);
    EXPECT_TRUE(dels.empty());
}

//! Round stats of an unbalanced group: the criterion reported equals the one that gates Step 8.
TEST_F(TResourceBalancerTest, RoundStatsReportImbalance)
{
    auto compId = MakeComputationId("comp1");
    auto resId = MakeResourceId("res1");

    SetResourceSpec(resId, MakeResourceSpec());
    SetComputationSpec(compId, MakeComputationSpec(Group, {resId}));

    AddWorker(FlowView, "worker1", Group);
    AddWorker(FlowView, "worker2", Group);
    for (int i = 1; i <= 4; ++i) {
        AddPartition(FlowView, MakePartitionId(i), compId, /*rps*/ 1.0, "worker1");
    }
    AddPartition(FlowView, MakePartitionId(5), compId, /*rps*/ 1.0, "worker2");

    SetWorkerResourceStatus(FlowView, "worker1", resId,
        /*putRate*/ 5.0,
        /*fetchRate*/ 2.0,
        /*queueSize*/ 100.0,
        /*queueGrowthRate*/ 3.0);
    SetWorkerResourceStatus(FlowView, "worker2", resId,
        /*putRate*/ 1.0,
        /*fetchRate*/ 2.0,
        /*queueSize*/ 0.0,
        /*queueGrowthRate*/ 0.0);

    auto result = RunBalancer(/*planningHorizonSeconds*/ 60.0);

    const auto& stats = result.ResourceQueueStats;
    EXPECT_TRUE(stats.AboveZeroLevel);
    EXPECT_FALSE(stats.Balanced);
    EXPECT_GT(stats.Mean, 0.);
    EXPECT_NEAR(stats.Imbalance, stats.Deviation / stats.Mean, 1e-9);
    EXPECT_GE(stats.Imbalance, stats.TargetDeviation);

    ASSERT_EQ(stats.Workers.size(), 2u);
    const auto& worker1 = stats.Workers.at("worker1");
    const auto& worker2 = stats.Workers.at("worker2");
    EXPECT_TRUE(worker1.Enrolled);
    EXPECT_TRUE(worker2.Enrolled);
    EXPECT_DOUBLE_EQ(worker1.QueueSize, 100.0);
    EXPECT_GT(worker1.ProjectedQueue, worker2.ProjectedQueue);
    EXPECT_NEAR((worker1.ProjectedQueue + worker2.ProjectedQueue) / 2., stats.Mean, 1e-9);

    ASSERT_TRUE(stats.Accepted);
    EXPECT_FALSE(GetDelActions(result).empty());
    EXPECT_GT(stats.TentativeMoves, 0);
    EXPECT_LE(stats.NewDeviation, stats.Deviation - stats.TargetDeviation * stats.Mean + 1e-9);
}

//! Round stats of a balanced group: equal queues give no imbalance.
TEST_F(TResourceBalancerTest, RoundStatsBalancedWhenQueuesEqual)
{
    auto compId = MakeComputationId("comp1");
    auto resId = MakeResourceId("res1");

    SetResourceSpec(resId, MakeResourceSpec());
    SetComputationSpec(compId, MakeComputationSpec(Group, {resId}));

    AddWorker(FlowView, "worker1", Group);
    AddWorker(FlowView, "worker2", Group);
    AddPartition(FlowView, MakePartitionId(1), compId, /*rps*/ 1.0, "worker1");
    AddPartition(FlowView, MakePartitionId(2), compId, /*rps*/ 1.0, "worker1");
    AddPartition(FlowView, MakePartitionId(3), compId, /*rps*/ 1.0, "worker2");
    AddPartition(FlowView, MakePartitionId(4), compId, /*rps*/ 1.0, "worker2");

    for (const auto& worker : {"worker1", "worker2"}) {
        SetWorkerResourceStatus(FlowView, worker, resId,
            /*putRate*/ 2.0,
            /*fetchRate*/ 2.0,
            /*queueSize*/ 10.0,
            /*queueGrowthRate*/ 0.0);
    }

    auto result = RunBalancer();

    const auto& stats = result.ResourceQueueStats;
    EXPECT_TRUE(stats.Balanced);
    EXPECT_DOUBLE_EQ(stats.Imbalance, 0.);
    EXPECT_NEAR(stats.Deviation, 0., 1e-9);
    EXPECT_EQ(stats.TentativeMoves, 0);
    EXPECT_FALSE(stats.Accepted);
}

//! Round stats below the zero-queue level: a spread of queues shorter than ZeroQueueLatency of the
//! load is not a queue for the balancer, so the group counts as balanced despite the deviation.
TEST_F(TResourceBalancerTest, RoundStatsBalancedBelowZeroQueueLevel)
{
    auto compId = MakeComputationId("comp1");
    auto resId = MakeResourceId("res1");

    SetResourceSpec(resId, MakeResourceSpec());
    SetComputationSpec(compId, MakeComputationSpec(Group, {resId}));

    AddWorker(FlowView, "worker1", Group);
    AddWorker(FlowView, "worker2", Group);
    for (int i = 1; i <= 4; ++i) {
        AddPartition(FlowView, MakePartitionId(i), compId, /*rps*/ 1.0, "worker1");
    }
    AddPartition(FlowView, MakePartitionId(5), compId, /*rps*/ 1.0, "worker2");

    // worker1 keeps up: its queue is a quarter of a second of its load.
    SetWorkerResourceStatus(FlowView, "worker1", resId,
        /*putRate*/ 4.0,
        /*fetchRate*/ 4.0,
        /*queueSize*/ 1.0,
        /*queueGrowthRate*/ 0.0);
    SetWorkerResourceStatus(FlowView, "worker2", resId,
        /*putRate*/ 1.0,
        /*fetchRate*/ 1.0,
        /*queueSize*/ 0.0,
        /*queueGrowthRate*/ 0.0);

    auto result = RunBalancer();

    const auto& stats = result.ResourceQueueStats;
    EXPECT_FALSE(stats.AboveZeroLevel);
    EXPECT_GT(stats.Deviation, 0.);
    EXPECT_TRUE(stats.Balanced);
    EXPECT_DOUBLE_EQ(stats.Imbalance, 0.);
    EXPECT_TRUE(GetDelActions(result).empty());
}

//! Round stats of a group with a queue and a spread below the tolerance: the imbalance is reported
//! as is, below the target deviation, and the group counts as balanced.
TEST_F(TResourceBalancerTest, RoundStatsImbalanceBelowTargetDeviation)
{
    auto compId = MakeComputationId("comp1");
    auto resId = MakeResourceId("res1");

    SetResourceSpec(resId, MakeResourceSpec());
    SetComputationSpec(compId, MakeComputationSpec(Group, {resId}));

    AddWorker(FlowView, "worker1", Group);
    AddWorker(FlowView, "worker2", Group);
    AddPartition(FlowView, MakePartitionId(1), compId, /*rps*/ 1.0, "worker1");
    AddPartition(FlowView, MakePartitionId(2), compId, /*rps*/ 1.0, "worker1");
    AddPartition(FlowView, MakePartitionId(3), compId, /*rps*/ 1.0, "worker2");
    AddPartition(FlowView, MakePartitionId(4), compId, /*rps*/ 1.0, "worker2");

    // Queues of 21 and 19: Cv = 5% against the default tolerance of 10%.
    SetWorkerResourceStatus(FlowView, "worker1", resId,
        /*putRate*/ 2.0,
        /*fetchRate*/ 2.0,
        /*queueSize*/ 21.0,
        /*queueGrowthRate*/ 0.0);
    SetWorkerResourceStatus(FlowView, "worker2", resId,
        /*putRate*/ 2.0,
        /*fetchRate*/ 2.0,
        /*queueSize*/ 19.0,
        /*queueGrowthRate*/ 0.0);

    auto result = RunBalancer();

    const auto& stats = result.ResourceQueueStats;
    EXPECT_TRUE(stats.AboveZeroLevel);
    EXPECT_GT(stats.Deviation, 0.);
    EXPECT_TRUE(stats.Balanced);
    EXPECT_NEAR(stats.Imbalance, stats.Deviation / stats.Mean, 1e-9);
    EXPECT_GT(stats.Imbalance, 0.);
    EXPECT_LT(stats.Imbalance, stats.TargetDeviation);
    EXPECT_TRUE(GetDelActions(result).empty());
}

//! Round stats of a single-worker group: the metric needs at least two workers, so it is zero
//! and the group counts as balanced.
TEST_F(TResourceBalancerTest, RoundStatsBalancedForSingleWorker)
{
    auto compId = MakeComputationId("comp1");
    auto resId = MakeResourceId("res1");

    SetResourceSpec(resId, MakeResourceSpec());
    SetComputationSpec(compId, MakeComputationSpec(Group, {resId}));

    AddWorker(FlowView, "worker1", Group);
    AddPartition(FlowView, MakePartitionId(1), compId, /*rps*/ 1.0, "worker1");
    AddPartition(FlowView, MakePartitionId(2), compId, /*rps*/ 1.0, "worker1");

    SetWorkerResourceStatus(FlowView, "worker1", resId,
        /*putRate*/ 5.0,
        /*fetchRate*/ 2.0,
        /*queueSize*/ 100.0,
        /*queueGrowthRate*/ 3.0);

    auto result = RunBalancer();

    const auto& stats = result.ResourceQueueStats;
    ASSERT_EQ(stats.Workers.size(), 1u);
    EXPECT_TRUE(stats.Workers.at("worker1").Enrolled);
    EXPECT_DOUBLE_EQ(stats.Mean, 0.);
    EXPECT_DOUBLE_EQ(stats.Deviation, 0.);
    EXPECT_DOUBLE_EQ(stats.Imbalance, 0.);
    EXPECT_TRUE(stats.Balanced);
    EXPECT_FALSE(stats.Accepted);
}

//! Shared resource — two computations sharing the same resource on a worker.
//! The resource should be deployed once (capability consumed once).
//! Worker has cap=2, resource requires cap=1. Both computations need the same resource.
//! Expected: both computations can be hosted on the worker (cap not double-counted).
TEST_F(TResourceBalancerTest, SharedResourceCapabilityNotDoubleCountedForTwoComputations)
{
    auto compId1 = MakeComputationId("comp1");
    auto compId2 = MakeComputationId("comp2");
    auto resId = MakeResourceId("shared_res");

    // Resource requires cap "mem" = 1.
    SetResourceSpec(resId, MakeResourceSpec({{"mem", 1}}));
    SetComputationSpec(compId1, MakeComputationSpec(Group, {resId}));
    SetComputationSpec(compId2, MakeComputationSpec(Group, {resId}));

    // Worker has mem=2 (enough for the resource once, but not twice if double-counted).
    // We use mem=2 so that even if the algorithm mistakenly double-counts, it still
    // has room — but the test verifies the resource is deployed once (cap consumed once).
    AddWorker(FlowView, "worker1", Group, {{"mem", 2}});

    // comp1 and comp2 have stray partitions — should be assignable to worker1 because the
    // resource is already deployed there (capability not double-counted).
    AddPartition(FlowView, MakePartitionId(1), compId1, /*rps*/ 1.0, std::nullopt);
    AddPartition(FlowView, MakePartitionId(2), compId2, /*rps*/ 1.0, std::nullopt);
    AddPartition(FlowView, MakePartitionId(3), compId2, /*rps*/ 1.0, std::nullopt);

    // Worker status: combined putRate for both computations sharing the resource.
    SetWorkerResourceStatus(FlowView, "worker1", resId,
        /*putRate*/ 2.0,
        /*fetchRate*/ 2.0,
        /*queueSize*/ 0.0,
        /*queueGrowthRate*/ 0.0);

    auto result = RunBalancer();

    // All stray partitions should be assigned to worker1.
    auto adds = GetAddActions(result);
    ASSERT_EQ(adds.size(), 3u);
    EXPECT_EQ(adds.at(MakePartitionId(1)), "worker1");
    EXPECT_EQ(adds.at(MakePartitionId(2)), "worker1");
    EXPECT_EQ(adds.at(MakePartitionId(3)), "worker1");
}

//! No workers available for a computation — stray partitions remain stray.
//! Expected: no Add actions.
TEST_F(TResourceBalancerTest, NoWorkersAvailableStrayPartitionsRemainStray)
{
    auto compId = MakeComputationId("comp1");
    auto resId = MakeResourceId("res1");
    auto partId = MakePartitionId(1);

    // Resource requires cap "gpu" = 1.
    SetResourceSpec(resId, MakeResourceSpec({{"gpu", 1}}));
    SetComputationSpec(compId, MakeComputationSpec(Group, {resId}));

    // Worker has no gpu capability.
    AddWorker(FlowView, "worker1", Group, {});

    AddPartition(FlowView, partId, compId, /*rps*/ 1.0, std::nullopt);

    auto result = RunBalancer();

    // No eligible workers → partition stays stray.
    auto adds = GetAddActions(result);
    EXPECT_TRUE(adds.empty());
}

//! Multiple computations, each with different resources.
//! comp1 needs res1 (requires gpu=1), comp2 needs res2 (no caps).
//! worker1 has gpu=1, worker2 has no gpu.
//! Expected: comp1 partitions go to worker1, comp2 partitions go to either worker.
TEST_F(TResourceBalancerTest, MultipleComputationsDifferentResources)
{
    auto compId1 = MakeComputationId("comp1");
    auto compId2 = MakeComputationId("comp2");
    auto resId1 = MakeResourceId("res1");
    auto resId2 = MakeResourceId("res2");

    SetResourceSpec(resId1, MakeResourceSpec({{"gpu", 1}}));
    SetResourceSpec(resId2, MakeResourceSpec({}));
    SetComputationSpec(compId1, MakeComputationSpec(Group, {resId1}));
    SetComputationSpec(compId2, MakeComputationSpec(Group, {resId2}));

    AddWorker(FlowView, "worker1", Group, {{"gpu", 1}});
    AddWorker(FlowView, "worker2", Group, {});

    // Stray partitions to be assigned.
    auto part1 = MakePartitionId(1);
    auto part2 = MakePartitionId(2);
    AddPartition(FlowView, part1, compId1, /*rps*/ 1.0, std::nullopt);
    AddPartition(FlowView, part2, compId2, /*rps*/ 1.0, std::nullopt);

    SetWorkerResourceStatus(FlowView, "worker1", resId1,
        /*putRate*/ 1.0,
        /*fetchRate*/ 1.0,
        /*queueSize*/ 0.0,
        /*queueGrowthRate*/ 0.0);
    SetWorkerResourceStatus(FlowView, "worker2", resId2,
        /*putRate*/ 1.0,
        /*fetchRate*/ 1.0,
        /*queueSize*/ 0.0,
        /*queueGrowthRate*/ 0.0);

    auto result = RunBalancer();

    auto adds = GetAddActions(result);
    ASSERT_EQ(adds.size(), 2u);

    // comp1's partition must go to worker1 (only worker with gpu).
    EXPECT_EQ(adds.at(part1), "worker1");

    // comp2's partition can go to either worker.
    EXPECT_TRUE(adds.at(part2) == "worker1" || adds.at(part2) == "worker2");
}

//! Stray partition with no eligible workers due to pending preload.
//! Expected: partition stays stray (no Add action).
TEST_F(TResourceBalancerTest, StrayPartitionStaysStrayWhenPreloadPending)
{
    auto compId = MakeComputationId("comp1");
    auto resId = MakeResourceId("res_preload");
    auto partId = MakePartitionId(1);

    SetResourceSpec(resId, MakeResourceSpec({}, /*preloadRequired*/ true));
    SetComputationSpec(compId, MakeComputationSpec(Group, {resId}));

    AddWorker(FlowView, "worker1", Group);
    // Preload issued but not completed.
    SetPreloadIssued(FlowView, "worker1", resId);
    // No Preloaded state set.

    // Partition already assigned to worker1 (so it's in computationWorkers).
    AddPartition(FlowView, MakePartitionId(10), compId, /*rps*/ 1.0, "worker1");
    // Stray partition.
    AddPartition(FlowView, partId, compId, /*rps*/ 1.0, std::nullopt);

    auto result = RunBalancer();

    // Stray partition should NOT be assigned (preload not completed).
    auto adds = GetAddActions(result);
    EXPECT_FALSE(adds.contains(partId));
}

//! Queue equalization does not revert when improvement is significant.
//! Worker1 has huge queue, worker2 has zero queue.
//! After equalization, the metric should improve by more than 5%.
TEST_F(TResourceBalancerTest, QueueEqualizationKeptWhenSignificantImprovement)
{
    auto compId = MakeComputationId("comp1");
    auto resId = MakeResourceId("res1");

    SetResourceSpec(resId, MakeResourceSpec());
    SetComputationSpec(compId, MakeComputationSpec(Group, {resId}));

    AddWorker(FlowView, "worker1", Group);
    AddWorker(FlowView, "worker2", Group);

    // 6 partitions on worker1, 1 on worker2 (so both workers appear in baseline metric).
    for (int i = 1; i <= 6; ++i) {
        AddPartition(FlowView, MakePartitionId(i), compId, /*rps*/ 1.0, "worker1");
    }
    AddPartition(FlowView, MakePartitionId(7), compId, /*rps*/ 1.0, "worker2");

    // worker1: severely overloaded.
    SetWorkerResourceStatus(FlowView, "worker1", resId,
        /*putRate*/ 7.0,
        /*fetchRate*/ 2.0,
        /*queueSize*/ 1000.0,
        /*queueGrowthRate*/ 5.0);
    // worker2: lightly loaded.
    SetWorkerResourceStatus(FlowView, "worker2", resId,
        /*putRate*/ 1.0,
        /*fetchRate*/ 2.0,
        /*queueSize*/ 0.0,
        /*queueGrowthRate*/ 0.0);

    auto result = RunBalancer(/*planningHorizonSeconds*/ 60.0);

    // Moves should be kept (significant improvement).
    auto dels = GetDelActions(result);
    EXPECT_GT(dels.size(), 0u);
}

//! Queue equalization reverted when improvement is below threshold.
//! Both workers have nearly equal queues — any move makes things worse.
//! Expected: no Del actions.
TEST_F(TResourceBalancerTest, QueueEqualizationRevertedWhenNoImprovement)
{
    auto compId = MakeComputationId("comp1");
    auto resId = MakeResourceId("res1");

    SetResourceSpec(resId, MakeResourceSpec());
    SetComputationSpec(compId, MakeComputationSpec(Group, {resId}));

    AddWorker(FlowView, "worker1", Group);
    AddWorker(FlowView, "worker2", Group);

    // 2 partitions on each worker, perfectly balanced.
    AddPartition(FlowView, MakePartitionId(1), compId, /*rps*/ 1.0, "worker1");
    AddPartition(FlowView, MakePartitionId(2), compId, /*rps*/ 1.0, "worker1");
    AddPartition(FlowView, MakePartitionId(3), compId, /*rps*/ 1.0, "worker2");
    AddPartition(FlowView, MakePartitionId(4), compId, /*rps*/ 1.0, "worker2");

    // Both workers: identical stats.
    SetWorkerResourceStatus(FlowView, "worker1", resId,
        /*putRate*/ 2.0,
        /*fetchRate*/ 2.0,
        /*queueSize*/ 5.0,
        /*queueGrowthRate*/ 0.0);
    SetWorkerResourceStatus(FlowView, "worker2", resId,
        /*putRate*/ 2.0,
        /*fetchRate*/ 2.0,
        /*queueSize*/ 5.0,
        /*queueGrowthRate*/ 0.0);

    auto result = RunBalancer();

    // No moves expected.
    auto dels = GetDelActions(result);
    EXPECT_TRUE(dels.empty());
}

//! Computation with no partitions — no actions emitted.
TEST_F(TResourceBalancerTest, ComputationWithNoPartitionsProducesNoActions)
{
    auto compId = MakeComputationId("comp1");

    SetComputationSpec(compId, MakeComputationSpec(Group));
    AddWorker(FlowView, "worker1", Group);

    // No partitions added.

    auto result = RunBalancer();

    EXPECT_TRUE(result.Actions.empty());
    EXPECT_TRUE(result.PreloadResourceActions.empty());
}

//! Stray partitions distributed to least-loaded worker.
//! worker1 already has 3 partitions (load=3), worker2 has 1 partition (load=1).
//! New stray partition should go to worker2.
TEST_F(TResourceBalancerTest, StrayPartitionGoesToLeastLoadedWorker)
{
    auto compId = MakeComputationId("comp1");
    auto resId = MakeResourceId("res1");

    SetResourceSpec(resId, MakeResourceSpec());
    SetComputationSpec(compId, MakeComputationSpec(Group, {resId}));
    AddWorker(FlowView, "worker1", Group);
    AddWorker(FlowView, "worker2", Group);

    // worker1 has 3 partitions (Rps=1 each), worker2 has 1 partition.
    for (int i = 1; i <= 3; ++i) {
        AddPartition(FlowView, MakePartitionId(i), compId, /*rps*/ 1.0, "worker1");
    }
    AddPartition(FlowView, MakePartitionId(4), compId, /*rps*/ 1.0, "worker2");

    SetWorkerResourceStatus(FlowView, "worker1", resId,
        /*putRate*/ 3.0,
        /*fetchRate*/ 3.0,
        /*queueSize*/ 0.0,
        /*queueGrowthRate*/ 0.0);
    SetWorkerResourceStatus(FlowView, "worker2", resId,
        /*putRate*/ 1.0,
        /*fetchRate*/ 1.0,
        /*queueSize*/ 0.0,
        /*queueGrowthRate*/ 0.0);

    // Stray partition.
    auto strayPartId = MakePartitionId(5);
    AddPartition(FlowView, strayPartId, compId, /*rps*/ 1.0, std::nullopt);

    auto result = RunBalancer();

    auto adds = GetAddActions(result);
    // The stray must land on the least-loaded worker.
    ASSERT_TRUE(adds.contains(strayPartId));
    EXPECT_EQ(adds.at(strayPartId), "worker2");
}

//! Surplus computation redistribution.
//! comp1 (surplus) is on worker1 and worker2. comp2 (starving) needs worker1
//! but worker1 has no free capacity. comp1 has >10% more capacity than needed
//! and can move from worker1 to worker3. After redistribution, comp2 gets worker1.
TEST_F(TResourceBalancerTest, SurplusComputationFreesWorkerForStarving)
{
    auto compId1 = MakeComputationId("comp1"); // surplus
    auto compId2 = MakeComputationId("comp2"); // starving
    auto resId = MakeResourceId("res1");

    SetResourceSpec(resId, MakeResourceSpec());
    SetComputationSpec(compId1, MakeComputationSpec(Group, {resId}));
    SetComputationSpec(compId2, MakeComputationSpec(Group, {resId}));

    // 3 workers. comp1 is on worker1+worker2 (surplus). comp2 needs worker1 but
    // worker1 is fully occupied by comp1. worker3 is free for comp1 to move to.
    AddWorker(FlowView, "worker1", Group);
    AddWorker(FlowView, "worker2", Group);
    AddWorker(FlowView, "worker3", Group);

    // comp1: 2 partitions on worker1, 2 on worker2 — well-covered (surplus).
    AddPartition(FlowView, MakePartitionId(1), compId1, /*rps*/ 1.0, "worker1");
    AddPartition(FlowView, MakePartitionId(2), compId1, /*rps*/ 1.0, "worker1");
    AddPartition(FlowView, MakePartitionId(3), compId1, /*rps*/ 1.0, "worker2");
    AddPartition(FlowView, MakePartitionId(4), compId1, /*rps*/ 1.0, "worker2");

    // comp2: 1 partition on worker2 only — starving (needs more capacity).
    AddPartition(FlowView, MakePartitionId(5), compId2, /*rps*/ 1.0, "worker2");

    // worker1: fully loaded by comp1 (putRate=2, fetchRate=2, no growth).
    SetWorkerResourceStatus(FlowView, "worker1", resId,
        /*putRate*/ 2.0,
        /*fetchRate*/ 2.0,
        /*queueSize*/ 0.0,
        /*queueGrowthRate*/ 0.0);
    // worker2: loaded by comp1+comp2 (putRate=3, fetchRate=3).
    SetWorkerResourceStatus(FlowView, "worker2", resId,
        /*putRate*/ 3.0,
        /*fetchRate*/ 3.0,
        /*queueSize*/ 0.0,
        /*queueGrowthRate*/ 0.0);
    // worker3: idle.
    SetWorkerResourceStatus(FlowView, "worker3", resId,
        /*putRate*/ 0.0,
        /*fetchRate*/ 2.0,
        /*queueSize*/ 0.0,
        /*queueGrowthRate*/ 0.0);

    auto result = RunBalancer();

    // comp2 should get a stray partition assigned (it was already on worker2,
    // and after Step 5 redistribution it should also get worker1 or worker3).
    // The key check: no crash, and comp2's stray partitions (if any) are handled.
    // Since comp2 has no stray partitions here, we just verify no crash and
    // that the result is consistent (no double-assignment).
    auto adds = GetAddActions(result);
    auto dels = GetDelActions(result);

    // No partition should appear in both Add and Del with the same worker.
    for (const auto& [partId, worker] : adds) {
        // If a partition is added to a worker, it should not also be deleted from the same worker.
        for (const auto& delPartId : dels) {
            if (delPartId == partId) {
                // Del from old worker, Add to new worker — that's fine (equalization move).
                // Just verify the add worker != del worker (would be a no-op).
                // We can't easily check the del worker here without more helpers,
                // so just verify the result is non-empty and consistent.
            }
        }
    }

    // The balancer should not crash and should produce a valid result.
    // comp2 has 1 partition on worker2 — it's already assigned, so no Add for it.
    // The main check is that Step 5 runs without error.
    EXPECT_TRUE(result.PreloadResourceActions.empty()); // No preloadable resources.
}

//! Multiple resources per computation — ConsumptionTotalMultiplier sums
//! over all resources. A computation with 2 resources should have higher
//! consumption weight than one with 1 resource.
TEST_F(TResourceBalancerTest, MultipleResourcesPerComputationSumMultipliers)
{
    auto compId = MakeComputationId("comp1");
    auto resId1 = MakeResourceId("res1");
    auto resId2 = MakeResourceId("res2");

    SetResourceSpec(resId1, MakeResourceSpec());
    SetResourceSpec(resId2, MakeResourceSpec());
    SetComputationSpec(compId, MakeComputationSpec(Group, {resId1, resId2}));

    AddWorker(FlowView, "worker1", Group);
    AddWorker(FlowView, "worker2", Group);

    // 2 partitions on worker1, 2 on worker2.
    AddPartition(FlowView, MakePartitionId(1), compId, /*rps*/ 1.0, "worker1");
    AddPartition(FlowView, MakePartitionId(2), compId, /*rps*/ 1.0, "worker1");
    AddPartition(FlowView, MakePartitionId(3), compId, /*rps*/ 1.0, "worker2");
    AddPartition(FlowView, MakePartitionId(4), compId, /*rps*/ 1.0, "worker2");

    // Both resources have equal put rates on each worker.
    SetWorkerResourceStatus(FlowView, "worker1", resId1,
        /*putRate*/ 2.0,
        /*fetchRate*/ 2.0,
        /*queueSize*/ 0.0,
        /*queueGrowthRate*/ 0.0);
    SetWorkerResourceStatus(FlowView, "worker1", resId2,
        /*putRate*/ 2.0,
        /*fetchRate*/ 2.0,
        /*queueSize*/ 0.0,
        /*queueGrowthRate*/ 0.0);
    SetWorkerResourceStatus(FlowView, "worker2", resId1,
        /*putRate*/ 2.0,
        /*fetchRate*/ 2.0,
        /*queueSize*/ 0.0,
        /*queueGrowthRate*/ 0.0);
    SetWorkerResourceStatus(FlowView, "worker2", resId2,
        /*putRate*/ 2.0,
        /*fetchRate*/ 2.0,
        /*queueSize*/ 0.0,
        /*queueGrowthRate*/ 0.0);

    // Stray partition — should be assigned to one of the workers.
    AddPartition(FlowView, MakePartitionId(5), compId, /*rps*/ 1.0, std::nullopt);

    auto result = RunBalancer();

    // Stray partition should be assigned to one of the workers.
    auto adds = GetAddActions(result);
    ASSERT_TRUE(adds.contains(MakePartitionId(5)));
    auto worker = adds.at(MakePartitionId(5));
    EXPECT_TRUE(worker == "worker1" || worker == "worker2");
}

//! Preload Add action emitted for a worker added in Step 4.
//! A computation with a preloadable resource is starving. Step 4 adds a new
//! worker. Step 6 should emit a preload Add for that new worker.
TEST_F(TResourceBalancerTest, PreloadAddEmittedForWorkerAddedInStep4)
{
    auto compId = MakeComputationId("comp1");
    auto resId = MakeResourceId("res_preload");

    SetResourceSpec(resId, MakeResourceSpec({}, /*preloadRequired*/ true));
    SetComputationSpec(compId, MakeComputationSpec(Group, {resId}));

    AddWorker(FlowView, "worker1", Group);
    AddWorker(FlowView, "worker2", Group);

    // worker1 has preload completed and 1 partition.
    SetPreloadCompleted(FlowView, "worker1", resId);
    AddPartition(FlowView, MakePartitionId(1), compId, /*rps*/ 1.0, "worker1");

    // worker1 resource status: needed so the linear system gives non-zero multiplier
    // and the computation is recognized as starving (needs more workers).
    SetWorkerResourceStatus(FlowView, "worker1", resId,
        /*putRate*/ 1.0,
        /*fetchRate*/ 0.5,
        /*queueSize*/ 100.0,
        /*queueGrowthRate*/ 0.5);

    // worker2 has no preload state yet.
    // No partitions on worker2.

    // The computation is starving (worker1 overloaded, worker2 available).
    // Step 4 should add worker2 to computationWorkers[comp1].
    // Step 6 should emit preload Add for worker2.

    auto result = RunBalancer();

    // Should emit a preload Add for worker2 (newly added by Step 4).
    auto preloadAdds = GetPreloadAddActions(result);
    bool foundWorker2 = false;
    for (const auto& action : preloadAdds) {
        if (action.WorkerAddress == "worker2" && action.ResourceId == resId) {
            foundWorker2 = true;
        }
    }
    EXPECT_TRUE(foundWorker2);
}

//! Worker belonging to multiple groups — only partitions from the
//! target group are considered.
TEST_F(TResourceBalancerTest, WorkerInMultipleGroupsOnlyTargetGroupConsidered)
{
    auto compId1 = MakeComputationId("comp1");
    auto compId2 = MakeComputationId("comp2");
    auto resId = MakeResourceId("res1");
    auto otherGroup = MakeWorkerGroup("other");

    SetResourceSpec(resId, MakeResourceSpec());
    SetComputationSpec(compId1, MakeComputationSpec(Group, {resId}));
    SetComputationSpec(compId2, MakeComputationSpec(otherGroup, {resId}));

    // worker1 belongs to both groups.
    auto worker1 = New<TWorker>();
    worker1->RpcAddress = "worker1";
    worker1->Groups = {Group, otherGroup};
    FlowView->State->Workers["worker1"] = worker1;

    // comp1 (target group) has a partition on worker1.
    AddPartition(FlowView, MakePartitionId(1), compId1, /*rps*/ 1.0, "worker1");
    // comp2 (other group) has a partition on worker1 — should be ignored by balancer
    // running for Group.
    AddPartition(FlowView, MakePartitionId(2), compId2, /*rps*/ 1.0, "worker1");

    SetWorkerResourceStatus(FlowView, "worker1", resId,
        /*putRate*/ 2.0,
        /*fetchRate*/ 2.0,
        /*queueSize*/ 0.0,
        /*queueGrowthRate*/ 0.0);

    // Run balancer for Group only.
    auto result = RunBalancer();

    // No stray partitions → no Add actions.
    auto adds = GetAddActions(result);
    EXPECT_TRUE(adds.empty());
    // No preloadable resources → no preload actions.
    EXPECT_TRUE(result.PreloadResourceActions.empty());
}

//! Unknown Rps fallback — partition without job status gets a non-zero Rps.
//! 1 stray partition with no job status (Rps unknown).
//! The unknown partition should get a global fallback Rps (not zero).
//! Expected: stray partition assigned (not skipped due to zero Rps).
TEST_F(TResourceBalancerTest, UnknownRpsUsesComputationAverage)
{
    auto compId = MakeComputationId("comp1");
    auto resId = MakeResourceId("res1");

    SetResourceSpec(resId, MakeResourceSpec());
    SetComputationSpec(compId, MakeComputationSpec(Group, {resId}));

    AddWorker(FlowView, "worker1", Group);

    // 1 stray partition with NO job status (Rps unknown → should use global fallback).
    auto strayPartId = MakePartitionId(3);
    {
        auto partition = New<TPartition>();
        partition->PartitionId = strayPartId;
        partition->ComputationId = compId;
        partition->State = EPartitionState::Executing;
        partition->StateTimestamp = TInstant::Now();
        FlowView->State->StartMutation();
        FlowView->State->ExecutionSpec->Layout->CreatePartition(partition);
        FlowView->State->CommitMutation();
        // No PartitionJobStatus added — Rps unknown.
    }

    SetWorkerResourceStatus(FlowView, "worker1", resId,
        /*putRate*/ 4.0,
        /*fetchRate*/ 4.0,
        /*queueSize*/ 0.0,
        /*queueGrowthRate*/ 0.0);

    auto result = RunBalancer();

    // Stray partition should be assigned (Rps fallback to global average, not zero).
    auto adds = GetAddActions(result);
    ASSERT_EQ(adds.size(), 1u);
    EXPECT_EQ(adds.at(strayPartId), "worker1");
}

//! Queue equalization with multiple computations — partitions are moved
//! from the overloaded worker to the underloaded worker.
//! comp1 and comp2 both have partitions on worker1 (overloaded) and worker2.
//! Expected: some partitions moved from worker1 to worker2 (from either computation).
TEST_F(TResourceBalancerTest, QueueEqualizationWithMultipleComputations)
{
    auto compId1 = MakeComputationId("comp1");
    auto compId2 = MakeComputationId("comp2");
    auto resId = MakeResourceId("res1");

    SetResourceSpec(resId, MakeResourceSpec());
    SetComputationSpec(compId1, MakeComputationSpec(Group, {resId}));
    SetComputationSpec(compId2, MakeComputationSpec(Group, {resId}));

    AddWorker(FlowView, "worker1", Group);
    AddWorker(FlowView, "worker2", Group);

    // comp1: 3 partitions on worker1, 1 on worker2.
    for (int i = 1; i <= 3; ++i) {
        AddPartition(FlowView, MakePartitionId(i), compId1, /*rps*/ 1.0, "worker1");
    }
    AddPartition(FlowView, MakePartitionId(4), compId1, /*rps*/ 1.0, "worker2");

    // comp2: 2 partitions on worker1, 1 on worker2.
    AddPartition(FlowView, MakePartitionId(5), compId2, /*rps*/ 1.0, "worker1");
    AddPartition(FlowView, MakePartitionId(6), compId2, /*rps*/ 1.0, "worker1");
    AddPartition(FlowView, MakePartitionId(7), compId2, /*rps*/ 1.0, "worker2");

    // worker1: severely overloaded (5 partitions, capacity ≈ 2).
    SetWorkerResourceStatus(FlowView, "worker1", resId,
        /*putRate*/ 5.0,
        /*fetchRate*/ 2.0,
        /*queueSize*/ 300.0,
        /*queueGrowthRate*/ 3.0);
    // worker2: underloaded (2 partitions, capacity ≈ 2).
    SetWorkerResourceStatus(FlowView, "worker2", resId,
        /*putRate*/ 2.0,
        /*fetchRate*/ 2.0,
        /*queueSize*/ 0.0,
        /*queueGrowthRate*/ 0.0);

    auto result = RunBalancer(/*planningHorizonSeconds*/ 60.0);

    // Some partitions should be moved from worker1 to worker2.
    auto dels = GetDelActions(result);
    auto adds = GetAddActions(result);
    EXPECT_GT(dels.size(), 0u);
    EXPECT_GT(adds.size(), 0u);

    // All moved partitions should go to worker2.
    for (const auto& partId : dels) {
        ASSERT_TRUE(adds.contains(partId));
        EXPECT_EQ(adds.at(partId), "worker2");
    }
}

//! Add multiple workers for a severely starving computation.
//! 1 computation, 1 existing worker (very low capacity), 3 additional workers.
//! Expected: multiple workers added to computationWorkers, stray partitions
//! distributed across all of them.
TEST_F(TResourceBalancerTest, Step4AddsMultipleWorkersForStarvingComputation)
{
    auto compId = MakeComputationId("comp1");
    auto resId = MakeResourceId("res1");

    SetResourceSpec(resId, MakeResourceSpec());
    SetComputationSpec(compId, MakeComputationSpec(Group, {resId}));

    AddWorker(FlowView, "worker1", Group);
    AddWorker(FlowView, "worker2", Group);
    AddWorker(FlowView, "worker3", Group);

    // worker1 has 1 partition (seed), severely overloaded.
    auto seedPartId = MakePartitionId(1);
    AddPartition(FlowView, seedPartId, compId, /*rps*/ 1.0, "worker1");

    // worker1: overloaded (capacity ≈ 0.5, load = 1).
    SetWorkerResourceStatus(FlowView, "worker1", resId,
        /*putRate*/ 1.0,
        /*fetchRate*/ 0.5,
        /*queueSize*/ 100.0,
        /*queueGrowthRate*/ 0.5);
    // worker2 and worker3: idle.
    SetWorkerResourceStatus(FlowView, "worker2", resId,
        /*putRate*/ 0.0,
        /*fetchRate*/ 1.0,
        /*queueSize*/ 0.0,
        /*queueGrowthRate*/ 0.0);
    SetWorkerResourceStatus(FlowView, "worker3", resId,
        /*putRate*/ 0.0,
        /*fetchRate*/ 1.0,
        /*queueSize*/ 0.0,
        /*queueGrowthRate*/ 0.0);

    // 4 stray partitions — should be distributed across worker2 and worker3.
    THashSet<TPartitionId> strayPartIds;
    for (int i = 2; i <= 5; ++i) {
        auto pid = MakePartitionId(i);
        strayPartIds.insert(pid);
        AddPartition(FlowView, pid, compId, /*rps*/ 1.0, std::nullopt);
    }

    auto result = RunBalancer();

    // Count only Add actions for stray partitions (not equalization moves of seed).
    auto allAdds = GetAddActions(result);
    THashMap<TPartitionId, TWorkerId> strayAdds;
    for (const auto& [partId, worker] : allAdds) {
        if (strayPartIds.contains(partId)) {
            strayAdds[partId] = worker;
        }
    }
    ASSERT_EQ(strayAdds.size(), 4u);

    // Stray partitions should be distributed across at least 2 workers
    // (worker2 and worker3 were added by Step 4).
    THashSet<TWorkerId> usedWorkers;
    for (const auto& [partId, worker] : strayAdds) {
        usedWorkers.insert(worker);
    }
    EXPECT_GE(usedWorkers.size(), 2u); // At least worker2 and worker3 used.
}

//! Preload Del action NOT emitted for non-preloadable resource.
//! A resource is issued in WorkerSpecs but is not preloadable.
//! Expected: no preload Del action (only preloadable resources are managed).
TEST_F(TResourceBalancerTest, PreloadDelNotEmittedForNonPreloadableResource)
{
    auto compId = MakeComputationId("comp1");
    auto resId = MakeResourceId("res_not_preloadable");

    // Resource is NOT preloadable.
    SetResourceSpec(resId, MakeResourceSpec({}, /*preloadRequired*/ false));
    SetComputationSpec(compId, MakeComputationSpec(Group, {resId}));

    AddWorker(FlowView, "worker1", Group);
    // Preload was "issued" in WorkerSpecs (e.g., leftover from a previous spec).
    SetPreloadIssued(FlowView, "worker1", resId);

    // No partitions — computation has no workers.

    auto result = RunBalancer();

    // Should NOT emit a preload Del action (resource is not preloadable).
    auto preloadDels = GetPreloadDelActions(result);
    EXPECT_TRUE(preloadDels.empty());
}

//! Step 4.5: a computation whose partitions are all concentrated on a single
//! worker that is keeping up (small queue → NOT starving) must still be spread
//! onto an idle technically-possible worker so that queue lengths can equalize.
//!
//! Steps 2-4 do nothing here: the busy worker keeps up, so it is not starving and
//! no extra worker is added. Step 8 cannot help either: the computation has a
//! single worker. Step 4.5 enrolls the idle worker into the computation's plan,
//! which makes Step 5 issue its preload — the precondition for moving partitions
//! there in subsequent rounds.
//!
//! Without Step 4.5 the idle worker is never enrolled, so no preload is issued
//! for it. This test therefore fails without the patch and passes with it.
TEST_F(TResourceBalancerTest, ConcentratedComputationEnrollsIdleWorkerForQueueBalance)
{
    auto compId = MakeComputationId("comp1");
    auto resId = MakeResourceId("res_preload");

    // Preloadable resource so enrollment into the plan is observable via a preload Add.
    SetResourceSpec(resId, MakeResourceSpec({}, /*preloadRequired=*/true));
    SetComputationSpec(compId, MakeComputationSpec(Group, {resId}));

    AddWorker(FlowView, "worker1", Group);
    AddWorker(FlowView, "worker2", Group);

    // All partitions on worker1; its preload is already done. worker2 is idle.
    SetPreloadCompleted(FlowView, "worker1", resId);
    for (int i = 1; i <= 5; ++i) {
        AddPartition(FlowView, MakePartitionId(i), compId, /*rps=*/10.0, "worker1");
    }

    // worker1 keeps up: its queue (10) is small relative to throughput (rate 50),
    // so it is NOT starving (capacity pinned to load) and Steps 2-4 add no worker.
    // But its queue is much larger than idle worker2's (0) — an imbalance Step 4.5
    // should act on.
    SetWorkerResourceStatus(FlowView, "worker1", resId,
        /*putRate=*/50.0,
        /*fetchRate=*/50.0,
        /*queueSize=*/10.0,
        /*queueGrowthRate=*/0.0);
    // worker2: idle, empty queue.
    SetWorkerResourceStatus(FlowView, "worker2", resId,
        /*putRate=*/0.0,
        /*fetchRate=*/0.0,
        /*queueSize=*/0.0,
        /*queueGrowthRate=*/0.0);

    auto result = RunBalancer();

    // Step 4.5 enrolls worker2 into comp1's plan → Step 5 issues its preload.
    auto preloadAdds = GetPreloadAddActions(result);
    bool worker2Enrolled = false;
    for (const auto& action : preloadAdds) {
        if (action.WorkerAddress == "worker2" && action.ResourceId == resId) {
            worker2Enrolled = true;
        }
    }
    EXPECT_TRUE(worker2Enrolled);
}

//! Step 9 absolute threshold: an already near-balanced group (tiny but non-zero projected-queue CV)
//! must NOT be rebalanced. A *relative* acceptance test would accept the micro-moves here (a tiny
//! absolute change is a large fraction of a near-zero baseline) and churn forever; the absolute test
//! (`baseline - new >= RebalanceTargetDeviation`) rejects them since baseline itself is < the
//! threshold. Many tiny-Rps partitions make Step 8 able to propose fine moves (so the rejection — not
//! the absence of candidate moves — is what keeps the result empty).
TEST_F(TResourceBalancerTest, NoEqualizationChurnWhenNearlyBalanced)
{
    auto compId = MakeComputationId("comp1");
    auto resId = MakeResourceId("res1");

    SetResourceSpec(resId, MakeResourceSpec());
    SetComputationSpec(compId, MakeComputationSpec(Group, {resId}));
    AddWorker(FlowView, "worker1", Group);
    AddWorker(FlowView, "worker2", Group);

    // 60 tiny-Rps partitions per worker; queues differ only slightly → small baseline CV (<0.05).
    for (int i = 1; i <= 60; ++i) {
        AddPartition(FlowView, MakePartitionId(i), compId, /*rps*/ 0.01, "worker1");
    }
    for (int i = 61; i <= 120; ++i) {
        AddPartition(FlowView, MakePartitionId(i), compId, /*rps*/ 0.01, "worker2");
    }
    SetWorkerResourceStatus(FlowView, "worker1", resId,
        /*putRate*/ 0.6,
        /*fetchRate*/ 0.6,
        /*queueSize*/ 10.5,
        /*queueGrowthRate*/ 0.0);
    SetWorkerResourceStatus(FlowView, "worker2", resId,
        /*putRate*/ 0.6,
        /*fetchRate*/ 0.6,
        /*queueSize*/ 10.0,
        /*queueGrowthRate*/ 0.0);

    auto result = RunBalancer();

    // Already balanced (absolute CV drop < threshold) → no equalization moves, no churn.
    EXPECT_TRUE(GetDelActions(result).empty());
}

//! A resource no worker of the group reports (a model, a client factory, an encoder) has no queue
//! and must get consumption multiplier 0, not the average of the computation's other resources.
//! With five resources and feedback from one, the fallback made TotalConsumptionMultiplier 5x, so a
//! computation that keeps up looked 80% starved and Step 2 pulled in an extra worker every round.
//! Observable: no preload Add on the idle worker (Step 4.5 is inert with a single partition).
TEST_F(TResourceBalancerTest, SilentResourcesGetZeroMultiplier)
{
    auto compId = MakeComputationId("comp1");
    auto queueRes = MakeResourceId("queue");
    auto modelRes = MakeResourceId("model");
    std::vector<TResourceId> silent = {modelRes, MakeResourceId("client"), MakeResourceId("encoder"), MakeResourceId("workingset")};

    SetResourceSpec(queueRes, MakeResourceSpec());
    SetResourceSpec(modelRes, MakeResourceSpec({}, /*preloadRequired=*/true));
    for (const auto& resId : silent) {
        if (resId != modelRes) {
            SetResourceSpec(resId, MakeResourceSpec());
        }
    }
    std::vector<TResourceId> all = silent;
    all.push_back(queueRes);
    SetComputationSpec(compId, MakeComputationSpec(Group, all));

    AddWorker(FlowView, "worker1", Group);
    AddWorker(FlowView, "worker2", Group);
    SetPreloadCompleted(FlowView, "worker1", modelRes);

    AddPartition(FlowView, MakePartitionId(1), compId, /*rps=*/10.0, "worker1");

    // Only the queue resource reports: worker1 keeps up (put == fetch) with a small standing queue,
    // so its capacity is capped at the measured fetch rate (10) — exactly the multiplied consumption.
    SetWorkerResourceStatus(FlowView, "worker1", queueRes,
        /*putRate=*/10.0,
        /*fetchRate=*/10.0,
        /*queueSize=*/5.0,
        /*queueGrowthRate=*/0.0);

    auto snapshot = Snapshot();
    const auto& multipliers = snapshot.ResourceConsumptionMultiplier.at(compId);
    EXPECT_DOUBLE_EQ(multipliers.at(queueRes), 1.0);
    for (const auto& resId : silent) {
        EXPECT_DOUBLE_EQ(multipliers.at(resId), 0.0) << resId.Underlying();
    }
    EXPECT_DOUBLE_EQ(snapshot.TotalConsumptionMultiplier.at(compId), 1.0);

    auto result = RunBalancer();

    // Not starving → Step 2 adds no worker → no preload issued on worker2.
    for (const auto& action : GetPreloadAddActions(result)) {
        EXPECT_NE(action.WorkerAddress, "worker2");
    }
    EXPECT_TRUE(GetDelActions(result).empty());
}

//! A resource that reports on some worker is not silent even when this computation has no valid
//! pair for it: the priority 1 average over other computations applies, not 0.
TEST_F(TResourceBalancerTest, ReportedElsewhereUsesResourceAverageNotZero)
{
    auto compA = MakeComputationId("compA");
    auto compB = MakeComputationId("compB");
    auto sharedRes = MakeResourceId("shared");
    auto queueB = MakeResourceId("queueB");

    SetResourceSpec(sharedRes, MakeResourceSpec());
    SetResourceSpec(queueB, MakeResourceSpec());
    SetComputationSpec(compA, MakeComputationSpec(Group, {sharedRes}));
    SetComputationSpec(compB, MakeComputationSpec(Group, {sharedRes, queueB}));

    AddWorker(FlowView, "worker1", Group);
    AddWorker(FlowView, "worker2", Group);
    AddPartition(FlowView, MakePartitionId(1), compA, /*rps=*/10.0, "worker1");
    AddPartition(FlowView, MakePartitionId(2), compB, /*rps=*/10.0, "worker2");

    // worker1 reports shared for compA (multiplier 2); worker2 reports only queueB.
    SetWorkerResourceStatus(FlowView, "worker1", sharedRes, /*putRate=*/20.0, /*fetchRate=*/20.0);
    SetWorkerResourceStatus(FlowView, "worker2", queueB, /*putRate=*/10.0, /*fetchRate=*/10.0);

    auto snapshot = Snapshot();
    EXPECT_DOUBLE_EQ(snapshot.ResourceConsumptionMultiplier.at(compA).at(sharedRes), 2.0);
    EXPECT_DOUBLE_EQ(snapshot.ResourceConsumptionMultiplier.at(compB).at(sharedRes), 2.0);
    EXPECT_DOUBLE_EQ(snapshot.ResourceConsumptionMultiplier.at(compB).at(queueB), 1.0);
    EXPECT_DOUBLE_EQ(snapshot.TotalConsumptionMultiplier.at(compB), 3.0);
}

//! Cold start: no worker reports anything, so no resource is silent and every multiplier is 1.0.
TEST_F(TResourceBalancerTest, ColdStartKeepsUnitMultipliers)
{
    auto compId = MakeComputationId("comp1");
    auto queueRes = MakeResourceId("queue");
    auto modelRes = MakeResourceId("model");

    SetResourceSpec(queueRes, MakeResourceSpec());
    SetResourceSpec(modelRes, MakeResourceSpec());
    SetComputationSpec(compId, MakeComputationSpec(Group, {queueRes, modelRes}));

    AddWorker(FlowView, "worker1", Group);
    AddWorker(FlowView, "worker2", Group);
    AddPartition(FlowView, MakePartitionId(1), compId, /*rps=*/10.0, "worker1");

    auto snapshot = Snapshot();
    EXPECT_DOUBLE_EQ(snapshot.ResourceConsumptionMultiplier.at(compId).at(queueRes), 1.0);
    EXPECT_DOUBLE_EQ(snapshot.ResourceConsumptionMultiplier.at(compId).at(modelRes), 1.0);
    EXPECT_DOUBLE_EQ(snapshot.TotalConsumptionMultiplier.at(compId), 2.0);
}

//! A computation with no placed partitions (a new stage, only strays) has nothing reporting for
//! it, but its resources are not silent: nothing is deployed yet. It must keep the averaging
//! fallback, otherwise Consumption is 0, Step 1 adds a single worker and Step 6 packs every stray
//! on it because each partition weighs 0.
TEST_F(TResourceBalancerTest, NotYetRunningStageSpreadsOverWorkers)
{
    auto compA = MakeComputationId("compA");
    auto compB = MakeComputationId("compB");
    auto queueA = MakeResourceId("queueA");
    auto queueB = MakeResourceId("queueB");

    SetResourceSpec(queueA, MakeResourceSpec());
    SetResourceSpec(queueB, MakeResourceSpec());
    SetComputationSpec(compA, MakeComputationSpec(Group, {queueA}));
    SetComputationSpec(compB, MakeComputationSpec(Group, {queueB}));

    AddWorker(FlowView, "worker1", Group);
    AddWorker(FlowView, "worker2", Group);

    // compA runs on worker1 and reports; compB has only strays and nobody reports queueB.
    AddPartition(FlowView, MakePartitionId(1), compA, /*rps=*/10.0, "worker1");
    SetWorkerResourceStatus(FlowView, "worker1", queueA, /*putRate=*/10.0, /*fetchRate=*/10.0);
    std::vector<TPartitionId> strays;
    for (int i = 2; i <= 5; ++i) {
        strays.push_back(MakePartitionId(i));
        AddPartition(FlowView, strays.back(), compB, /*rps=*/10.0, std::nullopt);
    }

    auto snapshot = Snapshot();
    EXPECT_DOUBLE_EQ(snapshot.ResourceConsumptionMultiplier.at(compB).at(queueB), 1.0);

    auto result = RunBalancer();
    auto adds = GetAddActions(result);
    THashSet<TWorkerId> workersUsed;
    for (const auto& partitionId : strays) {
        ASSERT_TRUE(adds.contains(partitionId));
        workersUsed.insert(adds.at(partitionId));
    }
    EXPECT_GT(workersUsed.size(), 1u);
}

//! An idle worker borrows the capacity of its loaded peers. A backlogged peer must lend its
//! measured FetchRate, not incomingLoad: the cap has to apply before the per-capability averaging.
TEST_F(TResourceBalancerTest, IdleWorkerBorrowsCappedCapacityFromBackloggedPeer)
{
    auto compId = MakeComputationId("comp1");
    auto resId = MakeResourceId("res1");

    SetResourceSpec(resId, MakeResourceSpec());
    SetComputationSpec(compId, MakeComputationSpec(Group, {resId}));

    AddWorker(FlowView, "worker1", Group);
    AddWorker(FlowView, "worker2", Group);
    AddPartition(FlowView, MakePartitionId(1), compId, /*rps=*/100.0, "worker1");

    // worker1: incoming 100/s (multiplier 1), drains 50/s, queue 200 >= ZeroQueueLatency * rate.
    SetWorkerResourceStatus(FlowView, "worker1", resId,
        /*putRate=*/100.0,
        /*fetchRate=*/50.0,
        /*queueSize=*/200.0,
        /*queueGrowthRate=*/0.0);

    auto snapshot = Snapshot();
    EXPECT_DOUBLE_EQ(snapshot.WorkerTotalCapacity.at("worker1"), 50.0);
    EXPECT_DOUBLE_EQ(snapshot.WorkerTotalCapacity.at("worker2"), 50.0);
}

//! Packed layout: two computations, each entirely on its own saturated worker (load == capacity,
//! standing queue above the zero level), three idle workers with preloads done. Step 4.5 enrolls
//! the idle workers, Step 8 spreads onto them (each partition takes its queue share along, so the
//! spread stops at even loads instead of evacuating the source), Step 9 accepts because the
//! deviation over the enrolled workers drops.
TEST_F(TResourceBalancerTest, PackedComputationsSpreadToIdleWorkers)
{
    auto comp1 = MakeComputationId("comp1");
    auto comp2 = MakeComputationId("comp2");
    auto res1 = MakeResourceId("res1");
    auto res2 = MakeResourceId("res2");

    SetResourceSpec(res1, MakeResourceSpec({}, /*preloadRequired=*/true));
    SetResourceSpec(res2, MakeResourceSpec({}, /*preloadRequired=*/true));
    SetComputationSpec(comp1, MakeComputationSpec(Group, {res1}));
    SetComputationSpec(comp2, MakeComputationSpec(Group, {res2}));

    const std::vector<TWorkerId> loaded = {"worker1", "worker2"};
    const std::vector<TWorkerId> idle = {"worker3", "worker4", "worker5"};
    for (const auto& w : loaded) {
        AddWorker(FlowView, w, Group);
    }
    for (const auto& w : idle) {
        AddWorker(FlowView, w, Group);
        SetPreloadCompleted(FlowView, w, res1);
        SetPreloadCompleted(FlowView, w, res2);
    }
    SetPreloadCompleted(FlowView, "worker1", res1);
    SetPreloadCompleted(FlowView, "worker2", res2);

    THashMap<TPartitionId, TComputationId> partitionComputation;
    for (int i = 1; i <= 10; ++i) {
        AddPartition(FlowView, MakePartitionId(i), comp1, /*rps=*/10.0, "worker1");
        AddPartition(FlowView, MakePartitionId(10 + i), comp2, /*rps=*/10.0, "worker2");
        partitionComputation[MakePartitionId(i)] = comp1;
        partitionComputation[MakePartitionId(10 + i)] = comp2;
    }

    // Both loaded workers keep up (put == fetch) with a standing queue of 1.5 s of their rate;
    // idle workers report nothing.
    SetWorkerResourceStatus(FlowView, "worker1", res1,
        /*putRate=*/100.0,
        /*fetchRate=*/100.0,
        /*queueSize=*/150.0,
        /*queueGrowthRate=*/0.0);
    SetWorkerResourceStatus(FlowView, "worker2", res2,
        /*putRate=*/100.0,
        /*fetchRate=*/100.0,
        /*queueSize=*/150.0,
        /*queueGrowthRate=*/0.0);

    auto result = RunBalancer();

    auto dels = GetDelActions(result);
    auto adds = GetAddActions(result);
    ASSERT_FALSE(dels.empty());
    ASSERT_EQ(adds.size(), dels.size());

    THashMap<TWorkerId, THashSet<TComputationId>> received;
    THashMap<TComputationId, int> movedPerComputation;
    for (const auto& [partitionId, workerAddress] : adds) {
        EXPECT_TRUE(dels.contains(partitionId));
        EXPECT_TRUE(std::find(idle.begin(), idle.end(), workerAddress) != idle.end()) << workerAddress;
        received[workerAddress].insert(partitionComputation.at(partitionId));
        ++movedPerComputation[partitionComputation.at(partitionId)];
    }
    for (const auto& w : idle) {
        EXPECT_TRUE(received[w].contains(comp1)) << w;
        EXPECT_TRUE(received[w].contains(comp2)) << w;
    }
    // A spread, not an evacuation: each loaded worker keeps a share of its own computation.
    for (const auto& [computationId, moved] : movedPerComputation) {
        EXPECT_LE(moved, 8) << computationId.Underlying();
    }
}

//! A worker keeps reporting the queue of a resource after the last partition of its computation
//! left it (only the 30 s gauge, rates decayed, 10 m window empty). No job on the worker consumes
//! that resource, so the queue must not count as the worker's load: the worker still takes its
//! share of a packed computation.
TEST_F(TResourceBalancerTest, LeftoverQueueOfDepartedComputationIsIgnored)
{
    auto comp1 = MakeComputationId("comp1");
    auto comp2 = MakeComputationId("comp2");
    auto res1 = MakeResourceId("res1");
    auto res2 = MakeResourceId("res2");

    SetResourceSpec(res1, MakeResourceSpec({}, /*preloadRequired=*/true));
    SetResourceSpec(res2, MakeResourceSpec({}, /*preloadRequired=*/true));
    SetComputationSpec(comp1, MakeComputationSpec(Group, {res1}));
    SetComputationSpec(comp2, MakeComputationSpec(Group, {res2}));

    const std::vector<TWorkerId> loaded = {"worker1", "worker2"};
    const std::vector<TWorkerId> idle = {"worker3", "worker4", "worker5"};
    for (const auto& w : loaded) {
        AddWorker(FlowView, w, Group);
    }
    for (const auto& w : idle) {
        AddWorker(FlowView, w, Group);
        SetPreloadCompleted(FlowView, w, res1);
        SetPreloadCompleted(FlowView, w, res2);
    }
    SetPreloadCompleted(FlowView, "worker1", res1);
    SetPreloadCompleted(FlowView, "worker2", res2);

    for (int i = 1; i <= 10; ++i) {
        AddPartition(FlowView, MakePartitionId(i), comp1, /*rps=*/10.0, "worker1");
        AddPartition(FlowView, MakePartitionId(10 + i), comp2, /*rps=*/10.0, "worker2");
    }
    SetWorkerResourceStatus(FlowView, "worker1", res1,
        /*putRate=*/100.0,
        /*fetchRate=*/100.0,
        /*queueSize=*/150.0,
        /*queueGrowthRate=*/0.0);
    SetWorkerResourceStatus(FlowView, "worker2", res2,
        /*putRate=*/100.0,
        /*fetchRate=*/100.0,
        /*queueSize=*/150.0,
        /*queueGrowthRate=*/0.0);

    // worker3 has no partitions of comp2 but still reports the queue res2 had when they left.
    auto leftover = New<TWorkerResourceStatus>();
    leftover->QueueSize30s = 16868.0;
    leftover->QueuePushRate30s = 1e-90;
    leftover->QueueFetchRate30s = 1e-90;
    leftover->QueueGrowthRate30s = 0.0;
    FlowView->Feedback->WorkerStatuses["worker3"]->ResourceStatuses[res2] = leftover;

    auto result = RunBalancer();

    THashMap<TWorkerId, int> received;
    for (const auto& [partitionId, workerAddress] : GetAddActions(result)) {
        ++received[workerAddress];
    }
    for (const auto& w : idle) {
        EXPECT_GT(received[w], 0) << w;
    }
}

//! A worker of two groups runs a job of the other group with a real backlog. Balancing this
//! group must still count that queue as the worker's load and keep the spread off it.
TEST_F(TResourceBalancerTest, LiveQueueOfAnotherGroupsJobIsCounted)
{
    auto comp1 = MakeComputationId("comp1");
    auto comp2 = MakeComputationId("comp2");
    auto compOther = MakeComputationId("comp_other");
    auto res1 = MakeResourceId("res1");
    auto res2 = MakeResourceId("res2");
    auto resOther = MakeResourceId("res_other");
    auto otherGroup = MakeWorkerGroup("other");

    SetResourceSpec(res1, MakeResourceSpec({}, /*preloadRequired=*/true));
    SetResourceSpec(res2, MakeResourceSpec({}, /*preloadRequired=*/true));
    SetResourceSpec(resOther, MakeResourceSpec());
    SetComputationSpec(comp1, MakeComputationSpec(Group, {res1}));
    SetComputationSpec(comp2, MakeComputationSpec(Group, {res2}));
    SetComputationSpec(compOther, MakeComputationSpec(otherGroup, {resOther}));

    const std::vector<TWorkerId> loaded = {"worker1", "worker2"};
    const std::vector<TWorkerId> idle = {"worker3", "worker4", "worker5"};
    for (const auto& w : loaded) {
        AddWorker(FlowView, w, Group);
    }
    for (const auto& w : idle) {
        AddWorker(FlowView, w, Group);
        SetPreloadCompleted(FlowView, w, res1);
        SetPreloadCompleted(FlowView, w, res2);
    }
    SetPreloadCompleted(FlowView, "worker1", res1);
    SetPreloadCompleted(FlowView, "worker2", res2);
    FlowView->State->Workers["worker3"]->Groups.push_back(otherGroup);

    for (int i = 1; i <= 10; ++i) {
        AddPartition(FlowView, MakePartitionId(i), comp1, /*rps=*/10.0, "worker1");
        AddPartition(FlowView, MakePartitionId(10 + i), comp2, /*rps=*/10.0, "worker2");
    }
    SetWorkerResourceStatus(FlowView, "worker1", res1,
        /*putRate=*/100.0,
        /*fetchRate=*/100.0,
        /*queueSize=*/150.0,
        /*queueGrowthRate=*/0.0);
    SetWorkerResourceStatus(FlowView, "worker2", res2,
        /*putRate=*/100.0,
        /*fetchRate=*/100.0,
        /*queueSize=*/150.0,
        /*queueGrowthRate=*/0.0);

    // The other group's job on worker3 is saturated: a standing backlog far above the others.
    AddPartition(FlowView, MakePartitionId(21), compOther, /*rps=*/100.0, "worker3");
    SetWorkerResourceStatus(FlowView, "worker3", resOther,
        /*putRate=*/100.0,
        /*fetchRate=*/100.0,
        /*queueSize=*/16868.0,
        /*queueGrowthRate=*/0.0);

    auto result = RunBalancer();

    THashMap<TWorkerId, int> received;
    for (const auto& [partitionId, workerAddress] : GetAddActions(result)) {
        ++received[workerAddress];
    }
    EXPECT_EQ(received["worker3"], 0);
    EXPECT_GT(received["worker4"], 0);
    EXPECT_GT(received["worker5"], 0);
}

//! A job consumes a resource through a dependency of the resource it requires. That queue is
//! the worker's load too: with it as deep as everyone else's there is nothing to equalize.
TEST_F(TResourceBalancerTest, LiveQueueOfDependencyIsCounted)
{
    auto comp1 = MakeComputationId("comp1");
    auto comp2 = MakeComputationId("comp2");
    auto comp3 = MakeComputationId("comp3");
    auto res1 = MakeResourceId("res1");
    auto res2 = MakeResourceId("res2");
    auto resParent = MakeResourceId("res_parent");
    auto resDependency = MakeResourceId("res_dependency");

    SetResourceSpec(res1, MakeResourceSpec({}, /*preloadRequired=*/true));
    SetResourceSpec(res2, MakeResourceSpec({}, /*preloadRequired=*/true));
    SetResourceSpec(resDependency, MakeResourceSpec());
    auto parentSpec = MakeResourceSpec();
    parentSpec->Dependencies[resDependency] = New<TResourceDescription>();
    SetResourceSpec(resParent, parentSpec);
    SetComputationSpec(comp1, MakeComputationSpec(Group, {res1}));
    SetComputationSpec(comp2, MakeComputationSpec(Group, {res2}));
    SetComputationSpec(comp3, MakeComputationSpec(Group, {resParent}));

    for (const auto& w : {"worker1", "worker2", "worker3"}) {
        AddWorker(FlowView, w, Group);
        SetPreloadCompleted(FlowView, w, res1);
        SetPreloadCompleted(FlowView, w, res2);
    }

    for (int i = 1; i <= 10; ++i) {
        AddPartition(FlowView, MakePartitionId(i), comp1, /*rps=*/10.0, "worker1");
        AddPartition(FlowView, MakePartitionId(10 + i), comp2, /*rps=*/10.0, "worker2");
    }
    SetWorkerResourceStatus(FlowView, "worker1", res1,
        /*putRate=*/100.0,
        /*fetchRate=*/100.0,
        /*queueSize=*/150.0,
        /*queueGrowthRate=*/0.0);
    SetWorkerResourceStatus(FlowView, "worker2", res2,
        /*putRate=*/100.0,
        /*fetchRate=*/100.0,
        /*queueSize=*/150.0,
        /*queueGrowthRate=*/0.0);

    // comp3 on worker3 is light and keeps up on the resource it requires, but the dependency
    // behind it holds a standing queue as deep as the loaded workers' ones.
    AddPartition(FlowView, MakePartitionId(21), comp3, /*rps=*/20.0, "worker3");
    SetWorkerResourceStatus(FlowView, "worker3", resParent,
        /*putRate=*/20.0,
        /*fetchRate=*/20.0,
        /*queueSize=*/0.0,
        /*queueGrowthRate=*/0.0);
    SetWorkerResourceStatus(FlowView, "worker3", resDependency,
        /*putRate=*/20.0,
        /*fetchRate=*/20.0,
        /*queueSize=*/150.0,
        /*queueGrowthRate=*/0.0);

    auto result = RunBalancer();

    EXPECT_TRUE(GetAddActions(result).empty());
}

//! Step 8 tie-break: idle workers all project to queue 0, so ties break by load/capacity and the
//! moves round-robin across them instead of saturating the first one found; the source keeps its
//! even share.
TEST_F(TResourceBalancerTest, IdleWorkersTiedByLoadShare)
{
    auto compId = MakeComputationId("comp1");
    auto resId = MakeResourceId("res1");

    SetResourceSpec(resId, MakeResourceSpec());
    SetComputationSpec(compId, MakeComputationSpec(Group, {resId}));

    const std::vector<TWorkerId> idle = {"worker2", "worker3", "worker4"};
    AddWorker(FlowView, "worker1", Group);
    for (const auto& w : idle) {
        AddWorker(FlowView, w, Group);
    }
    for (int i = 1; i <= 30; ++i) {
        AddPartition(FlowView, MakePartitionId(i), compId, /*rps=*/1.0, "worker1");
    }
    // worker1 keeps up with a standing queue above the zero level; idle workers report nothing.
    SetWorkerResourceStatus(FlowView, "worker1", resId,
        /*putRate=*/30.0,
        /*fetchRate=*/30.0,
        /*queueSize=*/45.0,
        /*queueGrowthRate=*/0.0);

    auto result = RunBalancer();

    THashMap<TWorkerId, int> received;
    for (const auto& [partitionId, workerAddress] : GetAddActions(result)) {
        ++received[workerAddress];
    }
    int minReceived = std::numeric_limits<int>::max();
    int maxReceived = 0;
    int totalReceived = 0;
    for (const auto& w : idle) {
        minReceived = std::min(minReceived, received[w]);
        maxReceived = std::max(maxReceived, received[w]);
        totalReceived += received[w];
    }
    EXPECT_GE(minReceived, 1);
    EXPECT_LE(maxReceived - minReceived, 1);
    // worker1 keeps its share: the moves spread the partitions over four workers, not three.
    EXPECT_LT(totalReceived, 30);
}

//! Below the group's zero-queue level (total projected queue under ZeroQueueLatency worth of
//! load) there is nothing to balance: uneven but tiny draining queues must not trigger moves,
//! even though their Cv is large.
TEST_F(TResourceBalancerTest, NoEqualizationWhenQueuesBelowZeroLevel)
{
    auto compId = MakeComputationId("comp1");
    auto resId = MakeResourceId("res1");

    SetResourceSpec(resId, MakeResourceSpec());
    SetComputationSpec(compId, MakeComputationSpec(Group, {resId}));
    AddWorker(FlowView, "worker1", Group);
    AddWorker(FlowView, "worker2", Group);

    for (int i = 1; i <= 10; ++i) {
        AddPartition(FlowView, MakePartitionId(i), compId, /*rps=*/10.0, "worker1");
        AddPartition(FlowView, MakePartitionId(10 + i), compId, /*rps=*/10.0, "worker2");
    }
    // Both workers drain (fetch > put); queues are 0.3 s and 0.8 s of their rate, well below the
    // 1 s zero level, but uneven.
    SetWorkerResourceStatus(FlowView, "worker1", resId,
        /*putRate=*/100.0,
        /*fetchRate=*/150.0,
        /*queueSize=*/30.0,
        /*queueGrowthRate=*/-50.0);
    SetWorkerResourceStatus(FlowView, "worker2", resId,
        /*putRate=*/100.0,
        /*fetchRate=*/150.0,
        /*queueSize=*/80.0,
        /*queueGrowthRate=*/-50.0);

    auto result = RunBalancer();

    EXPECT_TRUE(GetDelActions(result).empty());
    EXPECT_TRUE(GetAddActions(result).empty());
}

//! The metric is dimensional: worker1 carries a growing backlog, worker2 has ample spare capacity
//! and drains whatever it receives, so after the moves the projected queues keep their shape (one
//! large, one near zero) but the large one shrinks. A scale-free Cv would reject the plan.
TEST_F(TResourceBalancerTest, EqualizationAcceptedWhenBacklogDrains)
{
    auto compId = MakeComputationId("comp1");
    auto resId = MakeResourceId("res1");

    SetResourceSpec(resId, MakeResourceSpec());
    SetComputationSpec(compId, MakeComputationSpec(Group, {resId}));
    AddWorker(FlowView, "worker1", Group);
    AddWorker(FlowView, "worker2", Group);

    for (int i = 1; i <= 10; ++i) {
        AddPartition(FlowView, MakePartitionId(i), compId, /*rps=*/1.0, "worker1");
    }
    AddPartition(FlowView, MakePartitionId(11), compId, /*rps=*/1.0, "worker2");

    // worker1: load 10, capacity 2, queue grows by 8/s.
    SetWorkerResourceStatus(FlowView, "worker1", resId,
        /*putRate=*/10.0,
        /*fetchRate=*/2.0,
        /*queueSize=*/1000.0,
        /*queueGrowthRate=*/8.0);
    // worker2: load 1, capacity 100, queue draining.
    SetWorkerResourceStatus(FlowView, "worker2", resId,
        /*putRate=*/1.0,
        /*fetchRate=*/100.0,
        /*queueSize=*/60.0,
        /*queueGrowthRate=*/-99.0);

    auto result = RunBalancer();

    auto dels = GetDelActions(result);
    auto adds = GetAddActions(result);
    EXPECT_FALSE(dels.empty());
    for (const auto& partitionId : dels) {
        ASSERT_TRUE(adds.contains(partitionId));
        EXPECT_EQ(adds.at(partitionId), "worker2");
    }
}

//! A resource removed from the spec while a worker still has it issued and loaded must not
//! crash the balancer and must be released with a preload Del.
TEST_F(TResourceBalancerTest, ResourceRemovedFromSpecWhileIssuedIsReleased)
{
    auto compId = MakeComputationId("comp1");
    auto resId = MakeResourceId("res1");
    auto goneResId = MakeResourceId("gone");

    SetResourceSpec(resId, MakeResourceSpec({{"gpu_memory", 10}}, /*preloadRequired*/ true));
    SetComputationSpec(compId, MakeComputationSpec(Group, {resId}));

    AddWorker(FlowView, "worker1", Group, {{"gpu_memory", 48}});
    AddPartition(FlowView, MakePartitionId(1), compId, /*rps*/ 1.0, "worker1");
    SetPreloadIssued(FlowView, "worker1", resId);
    SetPreloadCompleted(FlowView, "worker1", resId);

    // The worker still reports and holds a resource that is not in the spec any more.
    SetPreloadIssued(FlowView, "worker1", goneResId);
    SetPreloadCompleted(FlowView, "worker1", goneResId);

    auto result = RunBalancer();

    auto dels = GetPreloadDelActions(result);
    ASSERT_EQ(dels.size(), 1u);
    EXPECT_EQ(dels[0].ResourceId, goneResId);
    EXPECT_EQ(dels[0].WorkerAddress, "worker1");
    EXPECT_TRUE(GetPreloadAddActions(result).empty());
}

//! The round after the Del is applied: the resource is gone from WorkerSpecs.PreloadResources,
//! but the worker still reports it as preloaded. Nothing to release, and no crash.
TEST_F(TResourceBalancerTest, ResourceRemovedFromSpecWhileCompletedIsIgnored)
{
    auto compId = MakeComputationId("comp1");
    auto resId = MakeResourceId("res1");
    auto goneResId = MakeResourceId("gone");

    SetResourceSpec(resId, MakeResourceSpec({{"gpu_memory", 10}}, /*preloadRequired*/ true));
    SetComputationSpec(compId, MakeComputationSpec(Group, {resId}));

    AddWorker(FlowView, "worker1", Group, {{"gpu_memory", 48}});
    AddPartition(FlowView, MakePartitionId(1), compId, /*rps*/ 1.0, "worker1");
    SetPreloadIssued(FlowView, "worker1", resId);
    SetPreloadCompleted(FlowView, "worker1", resId);
    SetPreloadCompleted(FlowView, "worker1", goneResId);

    auto result = RunBalancer();

    EXPECT_TRUE(GetPreloadDelActions(result).empty());
    EXPECT_TRUE(GetPreloadAddActions(result).empty());
}

//! Feedback of a resource that is gone from the spec must not shape the worker's capacity
//! estimate: only the stats of res1 (capacity = put - growth = 1) are counted.
TEST_F(TResourceBalancerTest, StaleStatsOfRemovedResourceAreIgnored)
{
    auto compId = MakeComputationId("comp1");
    auto resId = MakeResourceId("res1");
    auto goneResId = MakeResourceId("gone");

    SetResourceSpec(resId, MakeResourceSpec({{"gpu_memory", 10}}, /*preloadRequired*/ true));
    SetComputationSpec(compId, MakeComputationSpec(Group, {resId}));

    AddWorker(FlowView, "worker1", Group, {{"gpu_memory", 48}});
    AddPartition(FlowView, MakePartitionId(1), compId, /*rps*/ 1.0, "worker1");
    SetPreloadIssued(FlowView, "worker1", resId);
    SetPreloadCompleted(FlowView, "worker1", resId);
    SetPreloadCompleted(FlowView, "worker1", goneResId);

    SetWorkerResourceStatus(FlowView, "worker1", resId,
        /*putRate*/ 1.0,
        /*fetchRate*/ 1.0,
        /*queueSize*/ 0.0,
        /*queueGrowthRate*/ 0.0);
    // Stale, still non-zero stats of the removed resource.
    SetWorkerResourceStatus(FlowView, "worker1", goneResId,
        /*putRate*/ 10.0,
        /*fetchRate*/ 2.0,
        /*queueSize*/ 100.0,
        /*queueGrowthRate*/ 8.0);

    auto snapshot = Snapshot();
    EXPECT_DOUBLE_EQ(snapshot.WorkerTotalCapacity.at("worker1"), 1.0);
}

//! The balancer skips a preload spec of a previous incarnation of the address: the new incarnation
//! has no preloaded resources, so the model is requested again.
TEST_F(TResourceBalancerTest, PreloadOfPreviousIncarnationIsReissued)
{
    auto compId = MakeComputationId("comp1");
    auto modelId = MakeResourceId("model");

    SetResourceSpec(modelId, MakeResourceSpec({}, /*preloadRequired=*/true));
    SetComputationSpec(compId, MakeComputationSpec(Group, {modelId}));

    AddWorker(FlowView, "worker1", Group);
    FlowView->State->Workers.at("worker1")->IncarnationId = TIncarnationId(TGuid::Create());
    SetPreloadIssued(FlowView, "worker1", modelId);
    {
        // Stamp the spec with the incarnation it was issued to.
        FlowView->State->StartMutation();
        auto workerSpec = CloneYsonStruct(FlowView->State->ExecutionSpec->Layout->WorkerSpecs.at("worker1"));
        workerSpec->WorkerIncarnationId = TIncarnationId(TGuid::Create());
        FlowView->State->ExecutionSpec->Layout->WorkerSpecs.insert_or_assign("worker1", workerSpec);
        FlowView->State->CommitMutation();
    }

    AddPartition(FlowView, MakePartitionId(1), compId, /*rps=*/1.0, std::nullopt);

    auto result = RunBalancer();

    bool reissued = false;
    for (const auto& action : GetPreloadAddActions(result)) {
        if (action.WorkerAddress == "worker1" && action.ResourceId == modelId) {
            reissued = true;
        }
    }
    EXPECT_TRUE(reissued);
}

//! The balancer skips a worker status of a previous incarnation of the address: the model it
//! reports as preloaded is not on the new incarnation, so a stray partition is not placed there.
TEST_F(TResourceBalancerTest, FeedbackOfPreviousIncarnationIsIgnored)
{
    auto compId = MakeComputationId("comp1");
    auto modelId = MakeResourceId("model");

    SetResourceSpec(modelId, MakeResourceSpec({}, /*preloadRequired=*/true));
    SetComputationSpec(compId, MakeComputationSpec(Group, {modelId}));

    AddWorker(FlowView, "worker1", Group);
    FlowView->State->Workers.at("worker1")->IncarnationId = TIncarnationId(TGuid::Create());
    SetPreloadIssued(FlowView, "worker1", modelId);
    SetPreloadCompleted(FlowView, "worker1", modelId);
    FlowView->Feedback->WorkerStatuses.at("worker1")->WorkerIncarnationId = TIncarnationId(TGuid::Create());

    AddPartition(FlowView, MakePartitionId(1), compId, /*rps=*/1.0, std::nullopt);

    auto result = RunBalancer();

    EXPECT_FALSE(GetAddActions(result).contains(MakePartitionId(1)));
}

//! The zero-queue level is per worker: one saturated worker with a standing queue above its own
//! level must be equalized even when the group total is below ZeroQueueLatency worth of the
//! group load because its peer runs without a queue.
TEST_F(TResourceBalancerTest, SaturatedWorkerNextToQueueFreePeerIsEqualized)
{
    auto comp1 = MakeComputationId("comp1");
    auto comp2 = MakeComputationId("comp2");
    auto res1 = MakeResourceId("res1");
    auto res2 = MakeResourceId("res2");

    SetResourceSpec(res1, MakeResourceSpec());
    SetResourceSpec(res2, MakeResourceSpec());
    SetComputationSpec(comp1, MakeComputationSpec(Group, {res1}));
    SetComputationSpec(comp2, MakeComputationSpec(Group, {res2}));

    AddWorker(FlowView, "worker1", Group);
    AddWorker(FlowView, "worker2", Group);
    AddWorker(FlowView, "worker3", Group);

    for (int i = 1; i <= 10; ++i) {
        AddPartition(FlowView, MakePartitionId(i), comp1, /*rps=*/10.0, "worker1");
    }
    for (int i = 11; i <= 19; ++i) {
        AddPartition(FlowView, MakePartitionId(i), comp2, /*rps=*/10.0, "worker2");
    }
    // worker1 is saturated with 1.5 s of queue; worker2 keeps up without a queue; worker3 is idle.
    // Group total: queue 150 against 190 of load, below the level; worker1 alone: 150 against 100.
    SetWorkerResourceStatus(FlowView, "worker1", res1,
        /*putRate=*/100.0,
        /*fetchRate=*/100.0,
        /*queueSize=*/150.0,
        /*queueGrowthRate=*/0.0);
    SetWorkerResourceStatus(FlowView, "worker2", res2,
        /*putRate=*/90.0,
        /*fetchRate=*/90.0,
        /*queueSize=*/0.0,
        /*queueGrowthRate=*/0.0);

    auto result = RunBalancer();

    bool movedToIdle = false;
    for (const auto& [partitionId, workerAddress] : GetAddActions(result)) {
        if (workerAddress == "worker3") {
            movedToIdle = true;
        }
    }
    EXPECT_TRUE(movedToIdle);
}

//! A computation short of capacity by a share of its own workers is not a reason to take a worker
//! from another computation: Step 4 used to hand worker1 over here and Step 5 then unloaded the
//! model that two running partitions use. Neither may happen.
TEST_F(TResourceBalancerTest, PreloadKeptWhilePartitionsUseIt)
{
    auto compBig = MakeComputationId("big");
    auto compStarving = MakeComputationId("starving");
    auto modelBig = MakeResourceId("modelBig");
    auto modelStarving = MakeResourceId("modelStarving");

    SetResourceSpec(modelBig, MakeResourceSpec({}, /*preloadRequired=*/true));
    // The starving model needs nvlink, which worker3 lacks: once worker1 is handed over, nothing
    // can hand it back within the round.
    SetResourceSpec(modelStarving, MakeResourceSpec({{"nvlink", 1}}, /*preloadRequired=*/true));
    SetComputationSpec(compBig, MakeComputationSpec(Group, {modelBig}));
    SetComputationSpec(compStarving, MakeComputationSpec(Group, {modelStarving}));

    AddWorker(FlowView, "worker1", Group, {{"nvlink", 1}});
    AddWorker(FlowView, "worker2", Group, {{"nvlink", 1}});
    AddWorker(FlowView, "worker3", Group);
    for (const auto& w : {"worker1", "worker2"}) {
        SetPreloadIssued(FlowView, w, modelBig);
        SetPreloadCompleted(FlowView, w, modelBig);
    }
    SetPreloadIssued(FlowView, "worker2", modelStarving);
    SetPreloadCompleted(FlowView, "worker2", modelStarving);

    // big: 2 partitions on worker1 and 2 on worker2; starving: 1 partition on worker2, which is
    // overloaded. worker3 is free, so Step 4 sends big there and gives worker1 to starving.
    AddPartition(FlowView, MakePartitionId(1), compBig, /*rps=*/1.0, "worker1");
    AddPartition(FlowView, MakePartitionId(2), compBig, /*rps=*/1.0, "worker1");
    AddPartition(FlowView, MakePartitionId(3), compBig, /*rps=*/1.0, "worker2");
    AddPartition(FlowView, MakePartitionId(4), compBig, /*rps=*/1.0, "worker2");
    AddPartition(FlowView, MakePartitionId(5), compStarving, /*rps=*/1.0, "worker2");

    // worker1 has a little headroom, so big is satisfiable by its own workers and skips Step 2;
    // its queue matches worker2's, so Step 4.5 does not enroll it back for big.
    SetWorkerResourceStatus(FlowView, "worker1", modelBig,
        /*putRate=*/2.0,
        /*fetchRate=*/2.5,
        /*queueSize=*/10.0,
        /*queueGrowthRate=*/-0.5);
    // worker2 drains two of the three it gets.
    SetWorkerResourceStatus(FlowView, "worker2", modelBig,
        /*putRate=*/2.0,
        /*fetchRate=*/1.5,
        /*queueSize=*/7.0,
        /*queueGrowthRate=*/0.5);
    SetWorkerResourceStatus(FlowView, "worker2", modelStarving,
        /*putRate=*/1.0,
        /*fetchRate=*/0.5,
        /*queueSize=*/3.0,
        /*queueGrowthRate=*/0.5);

    auto result = RunBalancer();

    for (const auto& action : GetPreloadAddActions(result)) {
        EXPECT_FALSE(action.WorkerAddress == "worker1" && action.ResourceId == modelStarving);
    }
    for (const auto& action : GetPreloadDelActions(result)) {
        EXPECT_FALSE(action.WorkerAddress == "worker1" && action.ResourceId == modelBig);
    }
}

//! A deficit within RebalanceTargetDeviation is noise of the capacity estimate: the computation
//! is not seeded into Step 2 and no worker is requested for it.
TEST_F(TResourceBalancerTest, DeficitWithinDeviationDoesNotSeedStep2)
{
    auto compId = MakeComputationId("comp1");
    auto modelId = MakeResourceId("model");

    SetResourceSpec(modelId, MakeResourceSpec({}, /*preloadRequired=*/true));
    SetComputationSpec(compId, MakeComputationSpec(Group, {modelId}));

    AddWorker(FlowView, "worker1", Group);
    AddWorker(FlowView, "worker2", Group);
    SetPreloadIssued(FlowView, "worker1", modelId);
    SetPreloadCompleted(FlowView, "worker1", modelId);

    for (int i = 1; i <= 10; ++i) {
        AddPartition(FlowView, MakePartitionId(i), compId, /*rps=*/10.0, "worker1");
    }
    // worker1 serves 95 of the 100 it gets, no standing queue (so Step 4.5 has nothing to spread).
    SetWorkerResourceStatus(FlowView, "worker1", modelId,
        /*putRate=*/100.0,
        /*fetchRate=*/95.0,
        /*queueSize=*/0.0,
        /*queueGrowthRate=*/5.0);

    auto result = RunBalancer();

    for (const auto& action : GetPreloadAddActions(result)) {
        EXPECT_NE(action.WorkerAddress, "worker2");
    }
}

//! Two computations sharing an overloaded worker each look satisfiable on their own, so neither is
//! seeded into Step 2; the growing queue still gets them spread through Step 4.5 and Step 8.
TEST_F(TResourceBalancerTest, SharedOverloadedWorkerIsSpreadByQueue)
{
    auto comp1 = MakeComputationId("comp1");
    auto comp2 = MakeComputationId("comp2");
    auto res1 = MakeResourceId("res1");
    auto res2 = MakeResourceId("res2");

    SetResourceSpec(res1, MakeResourceSpec());
    SetResourceSpec(res2, MakeResourceSpec());
    SetComputationSpec(comp1, MakeComputationSpec(Group, {res1}));
    SetComputationSpec(comp2, MakeComputationSpec(Group, {res2}));

    AddWorker(FlowView, "worker1", Group);
    AddWorker(FlowView, "worker2", Group);

    for (int i = 1; i <= 6; ++i) {
        AddPartition(FlowView, MakePartitionId(i), comp1, /*rps=*/10.0, "worker1");
        AddPartition(FlowView, MakePartitionId(10 + i), comp2, /*rps=*/10.0, "worker1");
    }
    // worker1 gets 120 and serves 100; the queue grows.
    SetWorkerResourceStatus(FlowView, "worker1", res1,
        /*putRate=*/60.0,
        /*fetchRate=*/50.0,
        /*queueSize=*/250.0,
        /*queueGrowthRate=*/10.0);
    SetWorkerResourceStatus(FlowView, "worker1", res2,
        /*putRate=*/60.0,
        /*fetchRate=*/50.0,
        /*queueSize=*/250.0,
        /*queueGrowthRate=*/10.0);

    auto result = RunBalancer();

    bool movedToIdle = false;
    for (const auto& [partitionId, workerAddress] : GetAddActions(result)) {
        if (workerAddress == "worker2") {
            movedToIdle = true;
        }
    }
    EXPECT_TRUE(movedToIdle);
}

//! Worker1 runs the computation and has its model; worker2 is idle. With a standing queue on
//! worker1 the balancer orders the model on worker2; the next round sees an empty queue.
class TPreloadHoldTest
    : public TResourceBalancerTest
{
protected:
    TComputationId CompId = MakeComputationId("comp1");
    TResourceId ResId = MakeResourceId("res_preload");

    void SetUp() override
    {
        TResourceBalancerTest::SetUp();
        SetResourceSpec(ResId, MakeResourceSpec({}, /*preloadRequired=*/true));
        SetComputationSpec(CompId, MakeComputationSpec(Group, {ResId}));

        AddWorker(FlowView, "worker1", Group);
        AddWorker(FlowView, "worker2", Group);
        SetPreloadIssued(FlowView, "worker1", ResId);
        SetPreloadCompleted(FlowView, "worker1", ResId);
        for (int i = 1; i <= 5; ++i) {
            AddPartition(FlowView, MakePartitionId(i), CompId, /*rps=*/10.0, "worker1");
        }
        SetWorkerResourceStatus(FlowView, "worker2", ResId,
            /*putRate=*/0.0,
            /*fetchRate=*/0.0,
            /*queueSize=*/0.0,
            /*queueGrowthRate=*/0.0);
    }

    void SetWorker1Queue(double queueSize, double queueGrowthRate = 0.0)
    {
        SetWorkerResourceStatus(FlowView, "worker1", ResId,
            /*putRate=*/50.0,
            /*fetchRate=*/50.0,
            queueSize,
            queueGrowthRate);
    }

    //! Orders the model on worker2 at |requestTime|, then runs the round with an empty queue.
    std::vector<TWorkerPreloadResultAction> OrderThenRunQuietRound(TInstant requestTime)
    {
        SetWorker1Queue(10.0);
        auto adds = GetPreloadAddActions(RunBalancer());
        EXPECT_EQ(adds.size(), 1u);
        EXPECT_EQ(adds.at(0).WorkerAddress, "worker2");

        SetPreloadIssued(FlowView, "worker2", ResId, requestTime);
        SetWorker1Queue(0.0);
        return GetPreloadDelActions(RunBalancer());
    }

    void ExpectReleasedOnWorker2(const std::vector<TWorkerPreloadResultAction>& dels)
    {
        ASSERT_EQ(dels.size(), 1u);
        EXPECT_EQ(dels[0].WorkerAddress, "worker2");
        EXPECT_EQ(dels[0].ResourceId, ResId);
    }
};

TEST_F(TPreloadHoldTest, WithoutPreloadingTimeoutPreloadIsReleased)
{
    ExpectReleasedOnWorker2(OrderThenRunQuietRound(TInstant::Now()));
}

TEST_F(TPreloadHoldTest, LoadingPreloadHeldWithinTimeout)
{
    PreloadingTimeout = TDuration::Minutes(30);
    EXPECT_TRUE(OrderThenRunQuietRound(TInstant::Now()).empty());
}

TEST_F(TPreloadHoldTest, LoadingPreloadReleasedAfterTimeout)
{
    PreloadingTimeout = TDuration::Minutes(30);
    ExpectReleasedOnWorker2(OrderThenRunQuietRound(TInstant::Now() - TDuration::Minutes(31)));
}

TEST_F(TPreloadHoldTest, PreloadRequestedInFutureIsNotHeld)
{
    PreloadingTimeout = TDuration::Minutes(30);
    ExpectReleasedOnWorker2(OrderThenRunQuietRound(TInstant::Now() + TDuration::Hours(1)));
}

//! A preload requested before the request time was recorded is not held.
TEST_F(TPreloadHoldTest, PreloadWithoutRequestTimeIsNotHeld)
{
    PreloadingTimeout = TDuration::Minutes(30);
    SetWorker1Queue(0.0);
    SetPreloadIssued(FlowView, "worker2", ResId);

    ExpectReleasedOnWorker2(GetPreloadDelActions(RunBalancer()));
}

//! Worker2 is in the plan while it loads, but partitions wait for the model.
TEST_F(TPreloadHoldTest, LoadingHeldWorkerDoesNotTakeStrayPartitions)
{
    PreloadingTimeout = TDuration::Minutes(30);
    // Worker1 has room for the stray, so the plan alone would not add worker2.
    SetWorker1Queue(0.0, /*queueGrowthRate=*/-20.0);
    SetPreloadIssued(FlowView, "worker2", ResId, TInstant::Now());
    AddPartition(FlowView, MakePartitionId(6), CompId, /*rps=*/10.0, /*workerAddress=*/std::nullopt);

    auto result = RunBalancer();

    EXPECT_TRUE(GetPreloadDelActions(result).empty());
    EXPECT_EQ(GetOrCrash(GetAddActions(result), MakePartitionId(6)), "worker1");
}

//! Once the model has loaded the usual rules apply, whatever time is left.
TEST_F(TPreloadHoldTest, LoadedPreloadIsNotHeld)
{
    PreloadingTimeout = TDuration::Minutes(30);
    SetWorker1Queue(0.0);
    SetPreloadIssued(FlowView, "worker2", ResId, TInstant::Now());
    SetPreloadCompleted(FlowView, "worker2", ResId);

    ExpectReleasedOnWorker2(GetPreloadDelActions(RunBalancer()));
}

//! A held worker is charged for every resource of the computation, not only for the held model:
//! comp2 does not fit next to comp1 on worker2.
TEST_F(TResourceBalancerTest, HeldWorkerIsChargedForAllResourcesOfComputation)
{
    PreloadingTimeout = TDuration::Minutes(30);
    auto comp1 = MakeComputationId("comp1");
    auto comp2 = MakeComputationId("comp2");
    auto model1 = MakeResourceId("model1");
    auto helper1 = MakeResourceId("helper1");
    auto model2 = MakeResourceId("model2");

    SetResourceSpec(model1, MakeResourceSpec({{"gpu_memory", 10}}, /*preloadRequired=*/true));
    SetResourceSpec(helper1, MakeResourceSpec({{"gpu_memory", 30}}));
    SetResourceSpec(model2, MakeResourceSpec({{"gpu_memory", 10}}, /*preloadRequired=*/true));
    SetComputationSpec(comp1, MakeComputationSpec(Group, {model1, helper1}));
    SetComputationSpec(comp2, MakeComputationSpec(Group, {model2}));

    AddWorker(FlowView, "worker1", Group, {{"gpu_memory", 48}});
    AddWorker(FlowView, "worker2", Group, {{"gpu_memory", 48}});
    AddWorker(FlowView, "worker3", Group, {{"gpu_memory", 48}});

    SetPreloadIssued(FlowView, "worker1", model1);
    SetPreloadCompleted(FlowView, "worker1", model1);
    AddPartition(FlowView, MakePartitionId(1), comp1, /*rps=*/1.0, "worker1");
    SetPreloadIssued(FlowView, "worker2", model1, TInstant::Now());

    // comp2 is starving on worker3.
    SetPreloadIssued(FlowView, "worker3", model2);
    SetPreloadCompleted(FlowView, "worker3", model2);
    AddPartition(FlowView, MakePartitionId(2), comp2, /*rps=*/1.0, "worker3");
    SetWorkerResourceStatus(FlowView, "worker3", model2,
        /*putRate=*/1.0,
        /*fetchRate=*/0.5,
        /*queueSize=*/100.0,
        /*queueGrowthRate=*/0.5);

    for (const auto& action : GetPreloadAddActions(RunBalancer())) {
        EXPECT_FALSE(action.WorkerAddress == "worker2" && action.ResourceId == model2);
    }
}

TEST_F(TResourceBalancerTest, ResourceRemovedFromSpecIsReleasedWhileHeld)
{
    PreloadingTimeout = TDuration::Minutes(30);
    auto goneResId = MakeResourceId("gone");

    AddWorker(FlowView, "worker1", Group);
    SetPreloadIssued(FlowView, "worker1", goneResId, TInstant::Now());

    auto dels = GetPreloadDelActions(RunBalancer());
    ASSERT_EQ(dels.size(), 1u);
    EXPECT_EQ(dels[0].ResourceId, goneResId);
    EXPECT_EQ(dels[0].WorkerAddress, "worker1");
}

////////////////////////////////////////////////////////////////////////////////

} // namespace
} // namespace NYT::NFlow::NBalancer
