#include "helpers.h"

#include <yt/yt/server/cell_balancer/bundle_scheduler.h>
#include <yt/yt/server/cell_balancer/config.h>
#include <yt/yt/server/cell_balancer/input_state.h>
#include <yt/yt/server/cell_balancer/mutations.h>
#include <yt/yt/server/cell_balancer/orchid_bindings.h>
#include <yt/yt/server/cell_balancer/pod_id_helpers.h>

#include <yt/yt/core/logging/log_manager.h>

#include <yt/yt/core/test_framework/framework.h>

#include <yt/yt/core/ytree/yson_struct.h>

#include <library/cpp/yt/memory/new.h>

#include <library/cpp/iterator/zip.h>

#include <util/random/shuffle.h>

namespace NYT::NCellBalancer {

using namespace NYTree;

namespace {

////////////////////////////////////////////////////////////////////////////////

constexpr int DefaultNodeCount = 0;
constexpr int DefaultCellCount = 0;
constexpr bool SetNodeTagFilters = true;

////////////////////////////////////////////////////////////////////////////////

bool Contains(const auto& container, const auto& item)
{
    return std::find(container.begin(), container.end(), item) != container.end();
}

////////////////////////////////////////////////////////////////////////////////

THashSet<std::string> GetRandomElements(const auto& collection, int count)
{
    std::vector<std::string> result(collection.begin(), collection.end());
    Shuffle(result.begin(), result.end());
    result.resize(count);
    return {result.begin(), result.end()};
}

////////////////////////////////////////////////////////////////////////////////

DEFINE_ENUM(EZoneSetup,
    (Simple)
    (MultiCluster)
);

class TBundleSchedulerTest
    : public ::testing::Test
    , public ::testing::WithParamInterface<std::tuple<EZoneSetup, int>>
{
protected:
    static void SetUpTestSuite()
    {
        NLogging::TLogManager::Get()->ConfigureFromEnv();
    }

    TSchedulerInputState GenerateInputContext(int nodeCount, int writeThreadCount = 0, int proxyCount = 0)
    {
        auto setup = std::get<0>(GetParam());

        if (setup == EZoneSetup::Simple) {
            return GenerateSimpleInputContext(nodeCount, writeThreadCount, proxyCount);
        } else {
            return GenerateMultiDCInputContext(nodeCount, writeThreadCount, proxyCount);
        }
    }

    int GetDataCenterCount()
    {
        return std::get<1>(GetParam());
    }

    int GetActiveDataCenterCount()
    {
        return GetDataCenterCount() - GetRedundantDataCenterCount();
    }

    int GetRedundantDataCenterCount()
    {
        auto setup = std::get<0>(GetParam());

        if (setup == EZoneSetup::Simple) {
            return 0;
        } else {
            return 1;
        }
    }

    std::vector<std::string> GetDataCenters(const TSchedulerInputState& inputContext)
    {
        auto setup = std::get<0>(GetParam());

        if (setup == EZoneSetup::Simple) {
            return { "default" };
        }

        std::vector<std::string> result;

        const auto& dataCenters = inputContext.Zones.begin()->second->DataCenters;
        for (const auto& [dataCenterName, _] : dataCenters) {
            result.push_back(dataCenterName);
        }

        return result;
    }

    THashMap<std::string, int> ForEachDataCenter(const TSchedulerInputState& inputContext, int count)
    {
        THashMap<std::string, int> expected;
        for (const std::string& dataCenter : GetDataCenters(inputContext)) {
            expected[dataCenter] = count;
        }

        return expected;
    }
};

////////////////////////////////////////////////////////////////////////////////

class TNodeTagsFilterManagerTest
    : public TBundleSchedulerTest
{ };

////////////////////////////////////////////////////////////////////////////////

TEST_P(TBundleSchedulerTest, PreventAllocatingNodeTwice)
{
    constexpr auto bundleName = "bigd";

    auto input = GenerateSimpleInputContext(1, 1, 0);
    GenerateNodesForBundle(input, SpareBundleName, 1);
    GenerateTabletCellsForBundle(input, bundleName, 1);

    input.Config->HasInstanceAllocatorService = false;
    input.Config->DecommissionReleasedNodes = false;
    input.Bundles[bundleName]->EnableNodeTagFilterManagement = true;

    GenerateNodeAllocationsForBundle(input, bundleName, 1);

    TSchedulerMutations mutations;
    ScheduleBundles(input, &mutations);

    // Check that node was either allocated in normal way or allocated via
    // emergency node allocation mechanism.

    EXPECT_EQ(std::ssize(mutations.NewAllocations), 0);

    auto& perDcInfo = GetOrCrash(input.ZoneToSpareNodes, "default-zone");
    auto& spareNodesInfo = GetOrCrash(perDcInfo, "default");

    EXPECT_EQ(0, std::ssize(spareNodesInfo.FreeNodes));
    EXPECT_EQ(1, std::ssize(spareNodesInfo.UsedByBundle[bundleName]));

    bool allocatedViaNormal = std::ssize(mutations.ChangedNodeAnnotations) > 0;
    bool allocatedViaEmergency = std::ssize(mutations.ChangedNodeUserTags) > 0;

    // One of
    EXPECT_NE(allocatedViaNormal, allocatedViaEmergency);
}

TEST_P(TBundleSchedulerTest, AllocationCreated)
{
    auto input = GenerateInputContext(5 * GetDataCenterCount());
    auto dataCenters = GetDataCenters(input);
    TSchedulerMutations mutations;

    for (const std::string& dataCenter : dataCenters) {
        GenerateNodesForBundle(input, "bigd", 1, {.SetFilterTag = false, .SlotCount = 5, .InstanceIndex = 2, .DC = dataCenter});
        GenerateNodeAllocationsForBundle(input, "bigd", 1, dataCenter);
    }

    ScheduleBundles(input, &mutations);

    EXPECT_EQ(0, std::ssize(mutations.AlertsToFire));
    EXPECT_EQ(0, std::ssize(mutations.NewDeallocations));
    VerifyMultiDCNodeAllocationRequests(mutations, ForEachDataCenter(input, 3));

    EXPECT_EQ(GetDataCenterCount() * 4, std::ssize(mutations.ChangedStates["bigd"]->NodeAllocations));
    auto orchidInfo = GetOrCrash(NOrchid::GetBundlesInfo(input, mutations), "bigd");

    THashMap<std::string, THashSet<std::string>> templates;
    for (auto& [allocId, request] : mutations.NewAllocations) {
        templates[request->Spec->YPCluster].insert(request->Spec->PodIdTemplate);

        auto orchidAllocatingInfo = GetOrCrash(orchidInfo->AllocatingTabletNodes, allocId);
        EXPECT_FALSE(orchidAllocatingInfo->HulkRequestLink.empty());
        EXPECT_EQ(orchidAllocatingInfo->HulkRequestState, "REQUEST_CREATED");
        EXPECT_FALSE(orchidAllocatingInfo->InstanceInfo);
    }

    EXPECT_EQ(std::ssize(templates), GetDataCenterCount());

    for (const auto& [_, dcTemplates] : templates) {
        EXPECT_GE(std::ssize(dcTemplates), 3);
        EXPECT_TRUE(dcTemplates.count(GetInstancePodIdTemplate(input.Config->Cluster, "bigd", "tab", 3)));
        EXPECT_TRUE(dcTemplates.count(GetInstancePodIdTemplate(input.Config->Cluster, "bigd", "tab", 4)));
        EXPECT_TRUE(dcTemplates.count(GetInstancePodIdTemplate(input.Config->Cluster, "bigd", "tab", 5)));
    }
}

TEST_P(TBundleSchedulerTest, HostTagFilter)
{
    auto input = GenerateInputContext(5 * GetDataCenterCount());
    auto dataCenters = GetDataCenters(input);
    auto zoneInfo = input.Zones["default-zone"];
    zoneInfo->TabletNodeSizes["default"]->HostTagFilter = "test-host-tag";

    TSchedulerMutations mutations;
    ScheduleBundles(input, &mutations);

    EXPECT_EQ(0, std::ssize(mutations.AlertsToFire));
    EXPECT_EQ(0, std::ssize(mutations.NewDeallocations));
    VerifyMultiDCNodeAllocationRequests(mutations, ForEachDataCenter(input, 5));
    for (const auto& [_, request] : mutations.NewAllocations) {
        EXPECT_EQ("test-host-tag", request->Spec->HostTagFilter);
    }
}

TEST_P(TBundleSchedulerTest, AllocationsAreDisabled)
{
    auto input = GenerateInputContext(5 * GetDataCenterCount());
    auto dataCenters = GetDataCenters(input);
    TSchedulerMutations mutations;

    const auto& bundleInfo = input.Bundles["bigd"];
    bundleInfo->EnableInstanceAllocation = false;

    ScheduleBundles(input, &mutations);

    EXPECT_EQ(0, std::ssize(mutations.AlertsToFire));
    EXPECT_EQ(0, std::ssize(mutations.NewDeallocations));
    VerifyMultiDCNodeAllocationRequests(mutations, ForEachDataCenter(input, 0));
}

TEST_P(TBundleSchedulerTest, InitializeTargetConfig)
{
    auto input = GenerateInputContext(0);

    TSchedulerMutations mutations;
    ScheduleBundles(input, &mutations);

    const auto& bundleInfo = input.Bundles["bigd"];
    bundleInfo->EnableNodeTagFilterManagement = true;
    bundleInfo->EnableTabletNodeDynamicConfig = true;
    bundleInfo->EnableRpcProxyManagement = true;
    bundleInfo->EnableSystemAccountManagement = true;

    EXPECT_EQ(0, std::ssize(mutations.InitializedBundleTargetConfig));

    bundleInfo->TargetConfig = {};
    mutations = TSchedulerMutations{};
    EXPECT_NO_THROW(NOrchid::GetBundlesInfo(input, mutations));

    ScheduleBundles(input, &mutations);

    EXPECT_NO_THROW(NOrchid::GetBundlesInfo(input, mutations));
    EXPECT_EQ(1, std::ssize(mutations.InitializedBundleTargetConfig));
}

TEST_P(TBundleSchedulerTest, AllocationQuotaExceeded)
{
    auto input = GenerateInputContext(5 * GetDataCenterCount());

    {
        auto& bundleInfo = input.Bundles["bigd"];
        bundleInfo->ResourceQuota = New<TResourceQuota>();
        bundleInfo->ResourceQuota->Cpu = 0.1;
        bundleInfo->ResourceQuota->Memory = 10_TB;

        TSchedulerMutations mutations;
        ScheduleBundles(input, &mutations);

        EXPECT_NO_THROW(NOrchid::GetBundlesInfo(input, mutations));

        EXPECT_EQ(0, std::ssize(mutations.NewDeallocations));
        EXPECT_EQ(0, std::ssize(mutations.NewAllocations));
        EXPECT_EQ(GetDataCenterCount(), std::ssize(mutations.AlertsToFire));
        EXPECT_EQ(mutations.AlertsToFire.front().Id, "bundle_resource_quota_exceeded");
    }

    {
        auto& bundleInfo = input.Bundles["bigd"];
        bundleInfo->ResourceQuota->Cpu = 100;
        bundleInfo->ResourceQuota->Memory = 1;

        TSchedulerMutations mutations;
        ScheduleBundles(input, &mutations);

        EXPECT_NO_THROW(NOrchid::GetBundlesInfo(input, mutations));

        EXPECT_EQ(0, std::ssize(mutations.NewDeallocations));
        EXPECT_EQ(0, std::ssize(mutations.NewAllocations));
        EXPECT_EQ(GetDataCenterCount(), std::ssize(mutations.AlertsToFire));
        EXPECT_EQ(mutations.AlertsToFire.front().Id, "bundle_resource_quota_exceeded");
    }

    {
        auto& bundleInfo = input.Bundles["bigd"];
        bundleInfo->ResourceQuota = New<TResourceQuota>();
        bundleInfo->ResourceQuota->Cpu = 1000;
        bundleInfo->ResourceQuota->Memory = 10_TB;
        bundleInfo->ResourceQuota->Network = 10_KB;

        TSchedulerMutations mutations;
        ScheduleBundles(input, &mutations);

        EXPECT_NO_THROW(NOrchid::GetBundlesInfo(input, mutations));

        EXPECT_EQ(0, std::ssize(mutations.NewDeallocations));
        EXPECT_EQ(0, std::ssize(mutations.NewAllocations));
        EXPECT_EQ(GetDataCenterCount(), std::ssize(mutations.AlertsToFire));
        EXPECT_EQ(mutations.AlertsToFire.front().Id, "bundle_resource_quota_exceeded");
    }

    auto& bundleInfo = input.Bundles["bigd"];
    bundleInfo->ResourceQuota->Cpu = 1000;
    bundleInfo->ResourceQuota->Memory = 10_TB;
    bundleInfo->ResourceQuota->Network = 5_GB * GetDataCenterCount() / 8;

    TSchedulerMutations mutations;
    ScheduleBundles(input, &mutations);
    EXPECT_NO_THROW(NOrchid::GetBundlesInfo(input, mutations));

    EXPECT_EQ(0, std::ssize(mutations.AlertsToFire));
    EXPECT_EQ(0, std::ssize(mutations.NewDeallocations));

    VerifyMultiDCNodeAllocationRequests(mutations, ForEachDataCenter(input, 5));

    EXPECT_EQ(5 * GetDataCenterCount(), std::ssize(mutations.ChangedStates["bigd"]->NodeAllocations));
}

TEST_P(TBundleSchedulerTest, AllocationQuotaPerDataCenter)
{
    int dataCenterCount = GetDataCenterCount();
    // The remainder does not result in additional instances in any data center.
    auto input = GenerateInputContext(
        /*nodeCount*/ 3 * dataCenterCount - 1,
        /*writeThreadCount*/ 0,
        /*proxyCount*/ 2 * dataCenterCount - 1);
    const auto& bundleInfo = input.Bundles["bigd"];
    const auto& targetConfig = bundleInfo->TargetConfig;
    targetConfig->TabletNodeResourceGuarantee->Vcpu = 10000;
    targetConfig->RpcProxyResourceGuarantee->Vcpu = 2000;
    targetConfig->RpcProxyResourceGuarantee->NetBytes = 1_GB / 16;

    int targetVcpu = 22000;
    i64 targetMemory = 194_GB;
    i64 targetNetwork = 5_GB / 16;
    const std::vector<std::optional<int>> quotaDataCenterCounts = {std::nullopt, 1, dataCenterCount + 1};
    for (auto quotaDataCenterCount : quotaDataCenterCounts) {
        input.Zones["default-zone"]->QuotaDataCenterCount = quotaDataCenterCount;
        int divisor = quotaDataCenterCount.value_or(dataCenterCount);

        for (int resourceIndex = 0; resourceIndex < 3; ++resourceIndex) {
            SCOPED_TRACE(Format("QuotaDataCenterCount: %v, ResourceIndex: %v", quotaDataCenterCount, resourceIndex));

            auto quota = New<TResourceQuota>();
            quota->Cpu = targetVcpu * divisor / 1000;
            quota->Memory = targetMemory * divisor;
            quota->Network = targetNetwork * divisor;
            bundleInfo->ResourceQuota = quota;

            TSchedulerMutations mutations;
            ScheduleBundles(input, &mutations);

            EXPECT_TRUE(mutations.AlertsToFire.empty());
            EXPECT_EQ(3 * dataCenterCount, std::ssize(mutations.NewAllocations));
            const auto& state = GetOrCrash(mutations.ChangedStates, "bigd");
            EXPECT_EQ(2 * dataCenterCount, std::ssize(state->NodeAllocations));
            EXPECT_EQ(dataCenterCount, std::ssize(state->ProxyAllocations));

            const auto& perDataCenterQuotas = GetOrCrash(input.BundleResourceQuotaPerDataCenter, "bigd");
            const auto& perDataCenterTargets = GetOrCrash(input.BundleResourceTargetPerDataCenter, "bigd");
            EXPECT_EQ(dataCenterCount, std::ssize(perDataCenterQuotas));
            EXPECT_EQ(dataCenterCount, std::ssize(perDataCenterTargets));
            for (const auto& dataCenter : GetDataCenters(input)) {
                const auto& perDataCenterQuota = GetOrCrash(perDataCenterQuotas, dataCenter);
                EXPECT_EQ(targetVcpu, perDataCenterQuota->Vcpu);
                EXPECT_EQ(targetMemory, perDataCenterQuota->Memory);
                EXPECT_EQ(targetNetwork, perDataCenterQuota->NetBytes);

                const auto& perDataCenterTarget = GetOrCrash(perDataCenterTargets, dataCenter);
                EXPECT_EQ(targetVcpu, perDataCenterTarget->Vcpu);
                EXPECT_EQ(targetMemory, perDataCenterTarget->Memory);
                EXPECT_EQ(targetNetwork, perDataCenterTarget->NetBytes);
            }

            auto orchidInfo = GetOrCrash(NOrchid::GetBundlesInfo(input, mutations), "bigd");
            EXPECT_EQ(targetVcpu * divisor, orchidInfo->ResourceQuota->Vcpu);
            EXPECT_EQ(targetMemory * divisor, orchidInfo->ResourceQuota->Memory);

            if (resourceIndex == 0) {
                --quota->Cpu;
            } else if (resourceIndex == 1) {
                --quota->Memory;
            } else {
                --quota->Network;
            }

            mutations = {};
            ScheduleBundles(input, &mutations);

            EXPECT_TRUE(mutations.NewAllocations.empty());
            EXPECT_EQ(2 * dataCenterCount, std::ssize(mutations.AlertsToFire));
            for (const auto& alert : mutations.AlertsToFire) {
                EXPECT_EQ("bundle_resource_quota_exceeded", alert.Id);
                ASSERT_TRUE(alert.DataCenter);
                EXPECT_TRUE(input.Zones["default-zone"]->DataCenters.contains(*alert.DataCenter));
            }
        }
    }
}

TEST_P(TBundleSchedulerTest, AllocationWithZeroResourceQuota)
{
    const std::string bundleName = "bigd";
    auto input = GenerateInputContext(GetDataCenterCount());
    for (bool hasQuota : {false, true, false}) {
        SCOPED_TRACE(Format("HasQuota: %v", hasQuota));

        if (hasQuota) {
            input.Bundles[bundleName]->ResourceQuota = New<TResourceQuota>();
        } else {
            input.Bundles[bundleName]->ResourceQuota.Reset();
        }

        TSchedulerMutations mutations;
        ScheduleBundles(input, &mutations);

        if (hasQuota) {
            EXPECT_TRUE(mutations.NewAllocations.empty());
            EXPECT_EQ(GetDataCenterCount(), std::ssize(mutations.AlertsToFire));
            for (const auto& alert : mutations.AlertsToFire) {
                EXPECT_EQ("bundle_resource_quota_exceeded", alert.Id);
                EXPECT_EQ(bundleName, alert.BundleName);
                ASSERT_TRUE(alert.DataCenter);
                EXPECT_TRUE(input.Zones["default-zone"]->DataCenters.contains(*alert.DataCenter));
            }
        } else {
            EXPECT_TRUE(mutations.AlertsToFire.empty());
            VerifyMultiDCNodeAllocationRequests(mutations, ForEachDataCenter(input, 1));
        }
    }
}

TEST_P(TBundleSchedulerTest, AllocationNetworkQuotaPerDataCenter)
{
    auto input = GenerateInputContext(GetDataCenterCount());
    input.Zones["default-zone"]->QuotaDataCenterCount = GetDataCenterCount() + 1;
    auto quota = New<TResourceQuota>();
    quota->Cpu = 1000;
    quota->Memory = 10_TB;
    input.Bundles["bigd"]->ResourceQuota = quota;

    for (i64 networkQuota : {0, 1}) {
        quota->Network = networkQuota;

        TSchedulerMutations mutations;
        ScheduleBundles(input, &mutations);

        if (networkQuota == 0) {
            EXPECT_TRUE(mutations.AlertsToFire.empty());
            EXPECT_EQ(GetDataCenterCount(), std::ssize(mutations.NewAllocations));
        } else {
            EXPECT_TRUE(mutations.NewAllocations.empty());
            EXPECT_EQ(GetDataCenterCount(), std::ssize(mutations.AlertsToFire));
        }

        const auto& perDataCenterQuotas = GetOrCrash(input.BundleResourceQuotaPerDataCenter, "bigd");
        EXPECT_EQ(GetDataCenterCount(), std::ssize(perDataCenterQuotas));
        for (const auto& dataCenter : GetDataCenters(input)) {
            const auto& perDataCenterQuota = GetOrCrash(perDataCenterQuotas, dataCenter);
            if (networkQuota == 0) {
                EXPECT_FALSE(perDataCenterQuota->NetBytes);
            } else {
                EXPECT_EQ(0, perDataCenterQuota->NetBytes);
            }
        }
    }
}

TEST_P(TBundleSchedulerTest, AllocationProgressTrackCompleted)
{
    auto input = GenerateInputContext(2 * GetDataCenterCount());
    auto dataCenters = GetDataCenters(input);

    const std::string bundleName = "bigd";

    for (const std::string& dataCenter : dataCenters) {
        GenerateNodesForBundle(input, bundleName, 2, {.DC = dataCenter,});
    }

    const std::string dataCenterName = dataCenters.front();

    // To get bundle to node mapping
    {
        TSchedulerMutations mutations;
        ScheduleBundles(input, &mutations);
    }

    GenerateNodeAllocationsForBundle(input, bundleName, 1, dataCenterName);

    const std::string nodeId = input.NodesAllocatedForBundle[bundleName].at(dataCenterName).front();

    GetOrCrash(input.TabletNodes, nodeId)->BundleControllerAnnotations = New<TBundleControllerInstanceAnnotations>();

    {
        auto& request = input.AllocationRequests.begin()->second;
        auto status = New<TAllocationRequestStatus>();
        request->Status = status;
        status->NodeId = GetOrCrash(input.TabletNodes, nodeId)->Host;
        status->PodId = GetPodIdForInstance(nodeId);
        status->State = "COMPLETED";
    }

    // Check Setting node attributes
    {
        TSchedulerMutations mutations;
        ScheduleBundles(input, &mutations);

        EXPECT_EQ(0, std::ssize(mutations.AlertsToFire));
        EXPECT_EQ(0, std::ssize(mutations.NewDeallocations));
        VerifyNodeAllocationRequests(mutations, 0);
        EXPECT_EQ(1, std::ssize(input.BundleStates["bigd"]->NodeAllocations));

        EXPECT_EQ(1, std::ssize(mutations.ChangedNodeAnnotations));
        const auto& annotations = GetOrCrash(mutations.ChangedNodeAnnotations, nodeId);
        EXPECT_EQ(annotations->YPCluster, Format("yp-%v", dataCenterName));
        EXPECT_EQ(annotations->DataCenter, dataCenterName);
        EXPECT_EQ(annotations->Zone, input.Bundles["bigd"]->Zone);
        EXPECT_EQ(annotations->AllocatedForBundle, "bigd");
        EXPECT_EQ(annotations->DeallocationStrategy, DeallocationStrategyHulkRequest);
        EXPECT_EQ(annotations->NannyService, Format("nanny-tablet-nodes-%v", dataCenterName));
        EXPECT_EQ(annotations->Resource->Vcpu, 9999);
        EXPECT_EQ(annotations->Resource->Memory, static_cast<i64>(88_GB));
        EXPECT_EQ(annotations->Resource->NetBytes, std::optional<i64>(1_GB / 8));
        EXPECT_TRUE(annotations->Allocated);
        EXPECT_FALSE(annotations->DeallocatedAt);

        auto orchidInfo = GetOrCrash(NOrchid::GetBundlesInfo(input, mutations), "bigd");
        for (auto& [allocId, allocState] : input.BundleStates["bigd"]->NodeAllocations) {
            auto orchidAllocatingInfo = GetOrCrash(orchidInfo->AllocatingTabletNodes, allocId);
            EXPECT_FALSE(orchidAllocatingInfo->HulkRequestLink.empty());
            EXPECT_EQ(orchidAllocatingInfo->HulkRequestState, "COMPLETED");
            EXPECT_TRUE(orchidAllocatingInfo->InstanceInfo);
            EXPECT_EQ(orchidAllocatingInfo->InstanceInfo->YPCluster, Format("yp-%v", dataCenterName));
            EXPECT_FALSE(orchidAllocatingInfo->InstanceInfo->PodId.empty());
            EXPECT_EQ(orchidAllocatingInfo->InstanceInfo->Resource->Vcpu, 9999);
            EXPECT_EQ(orchidAllocatingInfo->InstanceInfo->Resource->Memory, static_cast<i64>(88_GB));
        }

        input.TabletNodes[nodeId]->BundleControllerAnnotations = annotations;
    }

    // Schedule one more time with annotation tags set
    TSchedulerMutations mutations;
    ScheduleBundles(input, &mutations);

    EXPECT_EQ(0, std::ssize(mutations.AlertsToFire));
    EXPECT_EQ(0, std::ssize(mutations.NewDeallocations));
    EXPECT_EQ(0, std::ssize(mutations.ChangedStates["bigd"]->NodeAllocations));
    EXPECT_EQ(0, std::ssize(mutations.ChangedNodeAnnotations));
    VerifyNodeAllocationRequests(mutations, 0);
    EXPECT_NO_THROW(NOrchid::GetBundlesInfo(input, mutations));
    EXPECT_EQ(0, std::ssize(mutations.NodesToCleanup));
}

TEST_P(TBundleSchedulerTest, AllocationProgressTrackFailed)
{
    auto input = GenerateInputContext(2 * GetDataCenterCount());
    const std::string bundleName = "bigd";
    auto dataCenters = GetDataCenters(input);

    TSchedulerMutations mutations;

    for (const std::string& dataCenter : dataCenters) {
        GenerateNodesForBundle(input, bundleName, 2, {.DC = dataCenter});
        GenerateNodeAllocationsForBundle(input, bundleName, 1, dataCenter);
    }

    for (const auto& [_, request] : input.AllocationRequests) {
        auto status = New<TAllocationRequestStatus>();
        request->Status = status;
        status->State = "FAILED";
    }

    ScheduleBundles(input, &mutations);

    EXPECT_EQ(0, std::ssize(mutations.NewDeallocations));
    EXPECT_EQ(0, std::ssize(mutations.NewAllocations));
    EXPECT_EQ(mutations.ChangedStates.count("bigd"), 0u);
    EXPECT_EQ(GetDataCenterCount(), std::ssize(mutations.AlertsToFire));
    EXPECT_EQ(mutations.AlertsToFire.front().Id, "instance_allocation_failed");
}

TEST_P(TBundleSchedulerTest, AllocationProgressTrackCompletedButNoNode)
{
    auto input = GenerateInputContext(2 * GetDataCenterCount());
    const std::string bundleName = "bigd";
    auto dataCenters = GetDataCenters(input);

    TSchedulerMutations mutations;

    for (const std::string& dataCenter : dataCenters) {
        GenerateNodesForBundle(input, bundleName, 2, {.DC = dataCenter});
        GenerateNodeAllocationsForBundle(input, bundleName, 1, dataCenter);
    }

    for (const auto& [_, request] : input.AllocationRequests) {
        auto status = New<TAllocationRequestStatus>();
        request->Status = status;
        status->NodeId = "non-existing-node";
        status->State = "COMPLETED";
    }

    ScheduleBundles(input, &mutations);

    EXPECT_EQ(0, std::ssize(mutations.AlertsToFire));
    EXPECT_EQ(0, std::ssize(mutations.NewDeallocations));
    VerifyNodeAllocationRequests(mutations, 0);
    EXPECT_EQ(GetDataCenterCount(), std::ssize(input.BundleStates[bundleName]->NodeAllocations));
}

TEST_P(TBundleSchedulerTest, AllocationProgressTrackStaledAllocation)
{
    auto input = GenerateInputContext(2 * GetDataCenterCount());
    auto dataCenters = GetDataCenters(input);
    const std::string bundleName = "bigd";

    TSchedulerMutations mutations;

    for (const auto& dataCenter : dataCenters) {
        GenerateNodesForBundle(input, bundleName, 2, {.DC = dataCenter});
        GenerateNodeAllocationsForBundle(input, bundleName, 1, dataCenter);
    }

    for (auto& [_, allocState] : input.BundleStates[bundleName]->NodeAllocations) {
        allocState->CreationTime = TInstant::Now() - TDuration::Days(1);
    }

    for (const auto& [_, request] : input.AllocationRequests) {
        auto status = New<TAllocationRequestStatus>();
        request->Status = status;
        status->NodeId = "non-existing-node";
        status->State = "COMPLETED";
    }

    ScheduleBundles(input, &mutations);

    EXPECT_EQ(0, std::ssize(mutations.NewDeallocations));
    EXPECT_EQ(0, std::ssize(mutations.NewAllocations));

    const auto& state = GetOrCrash(mutations.ChangedStates, bundleName);
    EXPECT_TRUE(state->NodeAllocations.empty());
    EXPECT_EQ(GetDataCenterCount(), std::ssize(mutations.NewStuckAllocations));

    EXPECT_EQ(GetDataCenterCount(), std::ssize(mutations.AlertsToFire));
    EXPECT_EQ(mutations.AlertsToFire.front().Id, "stuck_instance_allocation");

    THashSet<std::string> expectedDataCenters{dataCenters.begin(), dataCenters.end()};
    THashSet<std::string> actualDataCenters;
    for (const auto& alert : mutations.AlertsToFire) {
        actualDataCenters.insert(*alert.DataCenter);
    }

    EXPECT_EQ(expectedDataCenters, actualDataCenters);
}

TEST_P(TBundleSchedulerTest, DisableAllocationsCausesAllocationFromSpare)
{
    if (GetDataCenterCount() != 1) {
        GTEST_SKIP_("This feature is for 1-DC clusters only");
    }
    constexpr int TabletCellCount = 3;

    {
        auto input = GenerateInputContext(1, TabletCellCount);
        const std::string bundleName = "bigd";
        input.Bundles[bundleName]->TargetConfig->RpcProxyCount = 1;
        auto dataCenters = GetDataCenters(input);

        for (const auto& [zoneName, zoneInfo] : input.Zones) {
            const std::string& spareBundleName = zoneInfo->SpareBundleName;
            for (const auto& dataCenterName : dataCenters) {
                GenerateNodesForBundle(input, spareBundleName, 3, {.SlotCount = 0, .DC = dataCenterName});
                GenerateProxiesForBundle(input, spareBundleName, 3, false, dataCenterName);
            }
        }

        const auto& bundleInfo = GetOrCrash(input.Bundles, bundleName);
        bundleInfo->EnableNodeTagFilterManagement = true;

        input.Config->HasInstanceAllocatorService = false;

        TSchedulerMutations mutations;
        ScheduleBundles(input, &mutations);

        EXPECT_EQ(0, std::ssize(mutations.AlertsToFire));

        EXPECT_EQ(/*nodeCount*/ 1 + /*proxyCount*/ 1, std::ssize(mutations.NewAllocations));
        EXPECT_EQ(0, std::ssize(mutations.ChangedNodeAnnotations));
    }
    {
        auto input = GenerateInputContext(1, TabletCellCount);
        const std::string bundleName = "bigd";
        input.Bundles[bundleName]->TargetConfig->RpcProxyCount = 1;
        auto dataCenters = GetDataCenters(input);

        for (const auto& [zoneName, zoneInfo] : input.Zones) {
            const std::string spareBundleName = zoneInfo->SpareBundleName;
            for (const auto& dataCenterName : dataCenters) {
                GenerateNodesForBundle(input, spareBundleName, 3, {.SlotCount = 0, .DC = dataCenterName});
                GenerateProxiesForBundle(input, spareBundleName, 3, false, dataCenterName);
            }
        }

        GenerateNodeAllocationsForBundle(input, bundleName, 1);
        GenerateProxyAllocationsForBundle(input, bundleName, 1);

        const auto& bundleInfo = GetOrCrash(input.Bundles, bundleName);
        bundleInfo->EnableNodeTagFilterManagement = true;

        input.Config->HasInstanceAllocatorService = false;

        TSchedulerMutations mutations;
        ScheduleBundles(input, &mutations);

        EXPECT_EQ(0, std::ssize(mutations.AlertsToFire));

        EXPECT_EQ(0, std::ssize(mutations.NewAllocations));
        EXPECT_EQ(1, std::ssize(mutations.ChangedNodeAnnotations));
        EXPECT_EQ(1, std::ssize(mutations.ChangedProxyAnnotations));
        for (const auto& annotations : mutations.ChangedNodeAnnotations) {
            EXPECT_EQ(bundleName, annotations.second->AllocatedForBundle);
        }
    }
}

// XXX(ifsmirnov): This test seems rather strange, it creates nodes that are allocated
// to spare bundle but have tags of user bundle. This should never happen.
TEST_P(TBundleSchedulerTest, DisableAllocationsCausesDeallocationToSpare)
{
    if (GetDataCenterCount() != 1) {
        GTEST_SKIP_("This feature is for 1-DC clusters only");
    }

    constexpr int SpareNodeSlotCount = 10;
    constexpr int TabletCellCount = 3;

    auto input = GenerateInputContext(1, TabletCellCount);
    auto dataCenters = GetDataCenters(input);
    const std::string bundleName = "bigd";

    GenerateTabletCellsForBundle(input, bundleName, TabletCellCount);

    for (const auto& [zoneName, zoneInfo] : input.Zones) {
        const std::string spareBundleName = zoneInfo->SpareBundleName;
        for (const auto& dataCenterName : dataCenters) {
            auto nodes = GenerateNodesForBundle(input, spareBundleName, 2, {.SlotCount = SpareNodeSlotCount, .DC = dataCenterName});
            for (const auto& nodeName : nodes) {
                auto& nodeInfo = GetOrCrash(input.TabletNodes, nodeName);
                nodeInfo->UserTags.insert(Format("%v/%v", zoneName, bundleName));
            }
        }
    }

    const auto& bundleInfo = GetOrCrash(input.Bundles, bundleName);
    bundleInfo->EnableNodeTagFilterManagement = true;

    input.Config->HasInstanceAllocatorService = false;

    {
        TSchedulerMutations mutations;
        ScheduleBundles(input, &mutations);

        // Turned off intentionally, see XXX at the beginning of the test.
        // EXPECT_EQ(0, CountAlertsExcept(mutations.AlertsToFire, {"no_free_spare_nodes"}));
        EXPECT_EQ(0, std::ssize(mutations.NewDeallocations));
        EXPECT_EQ(0, std::ssize(mutations.ChangedDecommissionedFlag));
        EXPECT_EQ(0, std::ssize(mutations.ChangedNodeAnnotations));
        EXPECT_EQ(std::ssize(mutations.ChangedNodeAnnotations), std::ssize(mutations.ChangedDecommissionedFlag));
        // TODO: check proxy

        for (const auto& [nodeName, annotations] : mutations.ChangedNodeAnnotations) {
            EXPECT_EQ(SpareBundleName, annotations->AllocatedForBundle);
        }
    }
}

TEST_P(TBundleSchedulerTest, DoNotCreateNewDeallocationsWhileInProgress)
{
    auto input = GenerateInputContext(2 * GetDataCenterCount(), DefaultCellCount);
    auto dataCenters = GetDataCenters(input);
    const std::string bundleName = "bigd";

    for (const auto& dataCenter : dataCenters) {
        auto nodes = GenerateNodesForBundle(input, bundleName, 5, {
            .SetFilterTag = SetNodeTagFilters,
            .SlotCount = DefaultCellCount,
            .DC = dataCenter});
        GenerateNodeDeallocationsForBundle(input, bundleName, { *nodes.begin()}, dataCenter);
    }

    EXPECT_EQ(GetDataCenterCount(), std::ssize(input.BundleStates[bundleName]->NodeDeallocations));
    TSchedulerMutations mutations;
    ScheduleBundles(input, &mutations);

    EXPECT_EQ(0, std::ssize(mutations.AlertsToFire));
    EXPECT_EQ(0, std::ssize(mutations.NewAllocations));
    EXPECT_EQ(0, std::ssize(mutations.NewDeallocations));

    // BundleController state did not change
    EXPECT_EQ(0u, mutations.ChangedStates.count(bundleName));
}

TEST_P(TBundleSchedulerTest, DoNotCreateNewDeallocationsIfSomeNodesAreNotReady)
{
    constexpr int TabletSlotCount = 10;

    auto input = GenerateInputContext(2 * GetDataCenterCount(), TabletSlotCount);
    auto dataCenters = GetDataCenters(input);

    const auto& bundleInfo = input.Bundles["bigd"];
    bundleInfo->EnableNodeTagFilterManagement = true;

    GenerateTabletCellsForBundle(input, "bigd", 2 * TabletSlotCount * GetActiveDataCenterCount());

    // Do not deallocate nodes if node tag filter is not set for all alive nodes
    for (const auto& dataCenter : dataCenters) {
        auto nodes = GenerateNodesForBundle(input, "bigd", 5, {.SetFilterTag = !SetNodeTagFilters, .SlotCount = TabletSlotCount, .DC = dataCenter});

        auto intactNodes = GetRandomElements(nodes, 1);
        for (const auto& nodeName : intactNodes) {
            auto& nodeInfo = GetOrCrash(input.TabletNodes, nodeName);
            nodeInfo->UserTags = { bundleInfo->NodeTagFilter };
        }
    }

    TSchedulerMutations mutations;
    ScheduleBundles(input, &mutations);

    EXPECT_EQ(0, std::ssize(mutations.AlertsToFire));
    EXPECT_EQ(0, std::ssize(mutations.ChangedStates["bigd"]->NodeDeallocations));

    // Do not deallocate nodes if cell cout is not actual for all the nodes
    input.TabletNodes.clear();
    for (const auto& dataCenter : dataCenters) {
        auto nodes = GenerateNodesForBundle(input, "bigd", 5, {.SetFilterTag = SetNodeTagFilters, .SlotCount = TabletSlotCount / 2, .DC = dataCenter});

        auto intactNodes = GetRandomElements(nodes, 1);
        for (const auto& nodeName : intactNodes) {
            auto& nodeInfo = GetOrCrash(input.TabletNodes, nodeName);
            nodeInfo->TabletSlots.resize(TabletSlotCount);
            SetTabletSlotsState(input, nodeName, TabletSlotStateEmpty);
        }
    }
    mutations = TSchedulerMutations{};
    ScheduleBundles(input, &mutations);

    EXPECT_EQ(0, std::ssize(mutations.AlertsToFire));
    EXPECT_EQ(0, std::ssize(mutations.ChangedStates["bigd"]->NodeDeallocations));

    // Finally init deallocations if nodes are up to date.
    input.TabletNodes.clear();
    for (const auto& dataCenter : dataCenters) {
        GenerateNodesForBundle(input, "bigd", 5, {.SetFilterTag = SetNodeTagFilters, .SlotCount = TabletSlotCount, .DC = dataCenter});
    }
    mutations = TSchedulerMutations{};
    ScheduleBundles(input, &mutations);
    EXPECT_EQ(0, std::ssize(mutations.AlertsToFire));
    EXPECT_EQ(3 * GetDataCenterCount(), std::ssize(mutations.ChangedStates["bigd"]->NodeDeallocations));
}

TEST_P(TBundleSchedulerTest, CreateNewDeallocationsIfAllNodesAreNotReady)
{
    constexpr int TabletSlotCount = 10;

    auto input = GenerateInputContext(2 * GetDataCenterCount(), TabletSlotCount);
    auto dataCenters = GetDataCenters(input);

    const auto& bundleInfo = input.Bundles["bigd"];
    bundleInfo->EnableNodeTagFilterManagement = true;

    GenerateTabletCellsForBundle(input, "bigd", 2 * TabletSlotCount * GetActiveDataCenterCount());

    // Do not deallocate nodes if node tag filter is not set for all alive nodes
    for (const auto& dataCenter : dataCenters) {
        auto nodes = GenerateNodesForBundle(input, "bigd", 5, {.SetFilterTag = !SetNodeTagFilters, .SlotCount = TabletSlotCount, .DC = dataCenter});
    }

    TSchedulerMutations mutations;
    ScheduleBundles(input, &mutations);
    EXPECT_EQ(0, std::ssize(mutations.AlertsToFire));
    EXPECT_EQ(3 * GetDataCenterCount(), std::ssize(mutations.ChangedStates["bigd"]->NodeDeallocations));
}

TEST_P(TBundleSchedulerTest, CreateNewDeallocations)
{
    constexpr int TabletSlotCount = 10;

    auto input = GenerateInputContext(2 * GetDataCenterCount(), TabletSlotCount);
    auto dataCenters = GetDataCenters(input);
    const std::string bundleName = "bigd";

    GenerateTabletCellsForBundle(input, bundleName, 2 * TabletSlotCount * GetActiveDataCenterCount());

    for (const auto& dataCenter : dataCenters) {
        GenerateNodesForBundle(input, bundleName, 5, {.SetFilterTag = SetNodeTagFilters, .SlotCount = TabletSlotCount, .DC = dataCenter});
    }

    TSchedulerMutations mutations;

    ScheduleBundles(input, &mutations);

    EXPECT_EQ(0, std::ssize(mutations.AlertsToFire));
    EXPECT_EQ(0, std::ssize(mutations.NewAllocations));
    EXPECT_EQ(0, std::ssize(mutations.NewDeallocations));
    EXPECT_EQ(3 * GetDataCenterCount(), std::ssize(mutations.ChangedStates[bundleName]->NodeDeallocations));

    auto orchidInfo = GetOrCrash(NOrchid::GetBundlesInfo(input, mutations), bundleName);

    for (auto& [nodeName, state] : mutations.ChangedStates[bundleName]->NodeDeallocations) {
        EXPECT_FALSE(state->HulkRequestCreated);
        auto orchidInstanceInfo = GetOrCrash(orchidInfo->AllocatedTabletNodes, state->InstanceName);
        EXPECT_TRUE(*orchidInstanceInfo->Removing);
    }

    ApplyChangedStates(&input, mutations);
    mutations = TSchedulerMutations{};
    ScheduleBundles(input, &mutations);

    EXPECT_EQ(0, std::ssize(mutations.NewDeallocations));
    EXPECT_EQ(3 * GetDataCenterCount(), std::ssize(mutations.ChangedDecommissionedFlag));

    std::vector<std::string> nodesToRemove;
    for (auto& [nodeName, decommissioned] : mutations.ChangedDecommissionedFlag) {
        GetOrCrash(input.TabletNodes, nodeName)->Decommissioned = decommissioned;
        EXPECT_TRUE(decommissioned);
        nodesToRemove.push_back(nodeName);

        SetTabletSlotsState(input, nodeName, PeerStateLeading);
    }

    ApplyChangedStates(&input, mutations);
    mutations = TSchedulerMutations{};
    ScheduleBundles(input, &mutations);

    // Node are decommissioned but tablet slots have to be empty.
    EXPECT_EQ(0, std::ssize(mutations.NewDeallocations));
    EXPECT_EQ(0, std::ssize(mutations.ChangedDecommissionedFlag));

    for (const auto& nodeName : nodesToRemove) {
        SetTabletSlotsState(input, nodeName, TabletSlotStateEmpty);
    }

    ApplyChangedStates(&input, mutations);
    mutations = TSchedulerMutations{};
    ScheduleBundles(input, &mutations);

    // Hulk deallocation requests are finally created.
    ASSERT_TRUE(mutations.ChangedStates.contains(bundleName));
    auto& bundleState = mutations.ChangedStates[bundleName];
    VerifyMultiDCNodeDeallocationRequests(mutations, bundleState, ForEachDataCenter(input, 3));
    EXPECT_EQ(0, std::ssize(mutations.ChangedDecommissionedFlag));

    for (auto& [_, state] : mutations.ChangedStates[bundleName]->NodeDeallocations) {
        EXPECT_TRUE(state->HulkRequestCreated);
    }
}

TEST_P(TBundleSchedulerTest, DeallocationsAreDisabled)
{
    constexpr int TabletSlotCount = 10;

    auto input = GenerateInputContext(2 * GetDataCenterCount(), TabletSlotCount);
    auto dataCenters = GetDataCenters(input);
    const std::string bundleName = "bigd";
    const auto& bundleInfo = input.Bundles[bundleName];
    bundleInfo->EnableInstanceAllocation = false;

    GenerateTabletCellsForBundle(input, bundleName, 2 * TabletSlotCount * GetActiveDataCenterCount());

    for (const auto& dataCenter : dataCenters) {
        GenerateNodesForBundle(input, bundleName, 5, {.SetFilterTag = SetNodeTagFilters, .SlotCount = TabletSlotCount, .DC = dataCenter});
    }

    TSchedulerMutations mutations;

    ScheduleBundles(input, &mutations);

    EXPECT_EQ(0, std::ssize(mutations.AlertsToFire));
    EXPECT_EQ(0, std::ssize(mutations.NewAllocations));
    EXPECT_EQ(0, std::ssize(mutations.NewDeallocations));
    EXPECT_EQ(0, std::ssize(mutations.ChangedStates[bundleName]->NodeDeallocations));
}

TEST_P(TBundleSchedulerTest, DeallocationProgressTrackFailed)
{
    auto input = GenerateInputContext(GetDataCenterCount());
    auto dataCenters = GetDataCenters(input);
    const std::string bundleName = "bigd";

    TSchedulerMutations mutations;

    for (const auto& dataCenter : dataCenters) {
        auto bundleNodes = GenerateNodesForBundle(input, bundleName, 2, {.DC = dataCenter});
        GenerateNodeDeallocationsForBundle(input, bundleName, { *bundleNodes.begin()}, dataCenter);
    }

    for (const auto& [_, request] : input.DeallocationRequests) {
        request->Status->State = "FAILED";
    }

    ScheduleBundles(input, &mutations);

    EXPECT_EQ(0, std::ssize(mutations.NewDeallocations));
    VerifyNodeAllocationRequests(mutations, 0);
    EXPECT_EQ(0u, mutations.ChangedStates.count("bigd"));

    EXPECT_EQ(GetDataCenterCount(), std::ssize(mutations.AlertsToFire));
    EXPECT_EQ(mutations.AlertsToFire.front().Id, "instance_deallocation_failed");
}

TEST_P(TBundleSchedulerTest, DeallocationProgressTrackCompleted)
{
    auto input = GenerateInputContext(GetDataCenterCount());
    auto dataCenters = GetDataCenters(input);

    THashSet<std::string> nodesToDeallocate;

    for (const auto& dataCenter : dataCenters) {
        auto bundleNodes = GenerateNodesForBundle(input, "bigd", 2, {.DC = dataCenter});

        const std::string& nodeId = *bundleNodes.begin();
        nodesToDeallocate.insert(nodeId);

        GenerateNodeDeallocationsForBundle(input, "bigd", {nodeId});
    }

    for (const auto& [_, request] : input.DeallocationRequests) {
        auto& status = request->Status;
        status->State = "COMPLETED";
    }

    // Check Setting node attributes
    {
        TSchedulerMutations mutations;
        ScheduleBundles(input, &mutations);

        EXPECT_EQ(0, std::ssize(mutations.AlertsToFire));
        EXPECT_EQ(0, std::ssize(mutations.NewAllocations));
        EXPECT_EQ(0, std::ssize(mutations.NewDeallocations));
        EXPECT_EQ(GetDataCenterCount(), std::ssize(input.BundleStates["bigd"]->NodeDeallocations));

        EXPECT_EQ(GetDataCenterCount(), std::ssize(mutations.ChangedNodeAnnotations));

        for (const auto& [nodeId, annotations] : mutations.ChangedNodeAnnotations) {
            EXPECT_TRUE(annotations->YPCluster.empty());
            EXPECT_TRUE(annotations->AllocatedForBundle.empty());
            EXPECT_TRUE(annotations->NannyService.empty());
            EXPECT_FALSE(annotations->Allocated);
            EXPECT_TRUE(annotations->DeallocatedAt);
            EXPECT_EQ(annotations->DeallocationStrategy, DeallocationStrategyHulkRequest);
            EXPECT_TRUE(TInstant::Now() - *annotations->DeallocatedAt < TDuration::Minutes(10));
            EXPECT_EQ(nodesToDeallocate.count(nodeId), 1u);

            input.TabletNodes[nodeId]->BundleControllerAnnotations = annotations;
        }
    }

    // Schedule one more time with annotation tags set
    TSchedulerMutations mutations;
    ScheduleBundles(input, &mutations);

    EXPECT_EQ(0, std::ssize(mutations.AlertsToFire));
    EXPECT_EQ(0, std::ssize(mutations.NewDeallocations));
    EXPECT_EQ(0, std::ssize(mutations.NewAllocations));
    EXPECT_EQ(0, std::ssize(mutations.ChangedStates["bigd"]->NodeAllocations));
    EXPECT_EQ(0, std::ssize(mutations.ChangedNodeAnnotations));

    EXPECT_EQ(0, std::ssize(mutations.NodesToCleanup));
}

TEST_P(TBundleSchedulerTest, DeallocationProgressTrackStaledAllocation)
{
    auto input = GenerateInputContext(GetDataCenterCount());
    auto dataCenters = GetDataCenters(input);

    TSchedulerMutations mutations;

    for (const auto& dataCenter : dataCenters) {
        auto bundleNodes = GenerateNodesForBundle(input, "bigd", 2 * GetDataCenterCount(), {.DC = dataCenter});
        const std::string nodeId = *bundleNodes.begin();
        GenerateNodeDeallocationsForBundle(input, "bigd", {nodeId}, dataCenter);
    }

    for (const auto& [_, allocState] : input.BundleStates["bigd"]->NodeDeallocations) {
        allocState->CreationTime = TInstant::Now() - TDuration::Days(1);
    }

    ScheduleBundles(input, &mutations);

    EXPECT_EQ(0, std::ssize(mutations.NewAllocations));
    EXPECT_EQ(0, std::ssize(mutations.NewDeallocations));

    EXPECT_EQ(GetDataCenterCount(), std::ssize(mutations.AlertsToFire));
    EXPECT_EQ(mutations.AlertsToFire.front().Id, "stuck_instance_deallocation");
}

TEST_P(TBundleSchedulerTest, CreateNewCellsCreation)
{
    auto input = GenerateInputContext(2 * GetDataCenterCount(), 5);
    auto dataCenters = GetDataCenters(input);
    TSchedulerMutations mutations;

    for (const auto& dataCenter : dataCenters) {
        GenerateNodesForBundle(input, "bigd", 2, {.DC = dataCenter});
    }

    GenerateTabletCellsForBundle(input, "bigd", 3);

    ScheduleBundles(input, &mutations);

    EXPECT_EQ(0, std::ssize(mutations.AlertsToFire));
    EXPECT_EQ(0, std::ssize(mutations.NewAllocations));
    EXPECT_EQ(0, std::ssize(mutations.NewDeallocations));
    EXPECT_EQ(0, std::ssize(mutations.CellsToRemove));
    EXPECT_EQ(1, std::ssize(mutations.CellsToCreate));

    EXPECT_EQ(2 * GetActiveDataCenterCount() * 5 - 3, mutations.CellsToCreate.at("bigd"));
}

TEST_P(TBundleSchedulerTest, CreateNewCellsNoRemoveNoCreate)
{
    auto input = GenerateInputContext(2 * GetDataCenterCount(), 5);
    auto dataCenters = GetDataCenters(input);
    TSchedulerMutations mutations;

    for (const auto& dataCenter : dataCenters) {
        GenerateNodesForBundle(input, "bigd", 2, {.DC = dataCenter});
    }

    GenerateTabletCellsForBundle(input, "bigd", GetActiveDataCenterCount() * 2 * 5);

    ScheduleBundles(input, &mutations);

    EXPECT_EQ(0, std::ssize(mutations.AlertsToFire));
    EXPECT_EQ(0, std::ssize(mutations.NewAllocations));
    EXPECT_EQ(0, std::ssize(mutations.NewDeallocations));
    EXPECT_EQ(0, std::ssize(mutations.CellsToCreate));
    EXPECT_EQ(0, std::ssize(mutations.CellsToRemove));
}

TEST_P(TBundleSchedulerTest, CreateNewCellsRemove)
{
    auto input = GenerateInputContext(2 * GetDataCenterCount(), 5);
    auto dataCenters = GetDataCenters(input);
    TSchedulerMutations mutations;

    for (const auto& dataCenter : dataCenters) {
        GenerateNodesForBundle(input, "bigd", 2, {.DC = dataCenter});
    }

    GenerateTabletCellsForBundle(input, "bigd", GetActiveDataCenterCount() * 2 * 5 + 3);

    ScheduleBundles(input, &mutations);

    EXPECT_EQ(0, std::ssize(mutations.AlertsToFire));
    EXPECT_EQ(0, std::ssize(mutations.NewAllocations));
    EXPECT_EQ(0, std::ssize(mutations.NewDeallocations));
    EXPECT_EQ(0, std::ssize(mutations.CellsToCreate));
    EXPECT_EQ(3, std::ssize(mutations.CellsToRemove));
}

TEST_P(TBundleSchedulerTest, SpareNodesAllocate)
{
    auto input = GenerateInputContext(0);
    auto zoneInfo = input.Zones["default-zone"];
    zoneInfo->SpareTargetConfig->TabletNodeCount = 3 * GetDataCenterCount();

    TSchedulerMutations mutations;

    ScheduleBundles(input, &mutations);

    EXPECT_EQ(0, std::ssize(mutations.AlertsToFire));
    EXPECT_EQ(0, std::ssize(mutations.NewDeallocations));
    EXPECT_EQ(0, std::ssize(mutations.CellsToCreate));
    EXPECT_EQ(0, std::ssize(mutations.CellsToRemove));
    EXPECT_EQ(3 * GetDataCenterCount(), std::ssize(mutations.NewAllocations));
}

TEST_P(TBundleSchedulerTest, SpareNodesDeallocate)
{
    auto input = GenerateInputContext(0);
    auto zoneInfo = input.Zones["default-zone"];

    zoneInfo->SpareTargetConfig->TabletNodeCount = 2 * GetDataCenterCount();
    auto dataCenters = GetDataCenters(input);

    for (const auto& dataCenter : dataCenters) {
        GenerateNodesForBundle(input, SpareBundleName, 3, {.DC = dataCenter});
    }

    TSchedulerMutations mutations;

    ScheduleBundles(input, &mutations);

    EXPECT_EQ(0, std::ssize(mutations.AlertsToFire));
    EXPECT_EQ(0, std::ssize(mutations.CellsToCreate));
    EXPECT_EQ(0, std::ssize(mutations.CellsToRemove));
    EXPECT_EQ(0, std::ssize(mutations.NewAllocations));
    EXPECT_EQ(GetDataCenterCount(), std::ssize(mutations.ChangedStates[SpareBundleName]->NodeDeallocations));
}

////////////////////////////////////////////////////////////////////////////////

TEST_P(TBundleSchedulerTest, CheckDisruptedState)
{
    auto input = GenerateInputContext(5 * GetDataCenterCount());
    auto dataCenters = GetDataCenters(input);
    TSchedulerMutations mutations;

    auto zoneInfo = input.Zones["default-zone"];
    zoneInfo->SpareTargetConfig->TabletNodeCount = 3 * GetDataCenterCount();

    for (const auto& dataCenter : dataCenters) {
        GenerateNodesForBundle(input, "bigd", 4, {.DC = dataCenter});
        GenerateNodesForBundle(input, SpareBundleName, 3, {.DC = dataCenter});
    }

    for (auto& [_, nodeInfo] : input.TabletNodes) {
        nodeInfo->State = InstanceStateOffline;
    }

    ScheduleBundles(input, &mutations);

    EXPECT_TRUE(std::ssize(mutations.AlertsToFire) > 0);
    EXPECT_EQ(0, std::ssize(mutations.NewDeallocations));
    EXPECT_EQ(0, std::ssize(mutations.NewAllocations));
}

TEST_P(TBundleSchedulerTest, CheckSingleDCDisruptedState)
{
    auto input = GenerateInputContext(5 * GetDataCenterCount());
    auto dataCenters = GetDataCenters(input);
    TSchedulerMutations mutations;

    auto zoneInfo = input.Zones["default-zone"];
    zoneInfo->SpareTargetConfig->TabletNodeCount = 3 * GetDataCenterCount();
    zoneInfo->MaxTabletNodeCount = 10 * GetDataCenterCount();

    for (const auto& dataCenter : dataCenters) {
        GenerateNodesForBundle(input, "bigd", 4, {.DC = dataCenter});
        GenerateNodesForBundle(input, SpareBundleName, 3, {.DC = dataCenter});
    }

    for (auto& [_, nodeInfo] : input.TabletNodes) {
        if (nodeInfo->BundleControllerAnnotations->DataCenter == dataCenters.front()) {
            nodeInfo->State = InstanceStateOffline;
        }
    }

    ScheduleBundles(input, &mutations);

    EXPECT_TRUE(std::ssize(mutations.AlertsToFire) > 0);
    EXPECT_EQ(0, std::ssize(mutations.NewDeallocations));

    // Unaffected data centers are allocating new instances.
    EXPECT_EQ(GetDataCenterCount() - 1, std::ssize(mutations.NewAllocations));
}

TEST_P(TBundleSchedulerTest, CheckAllocationLimit)
{
    auto input = GenerateInputContext(5 * GetDataCenterCount());
    auto dataCenters = GetDataCenters(input);
    TSchedulerMutations mutations;

    auto zoneInfo = input.Zones["default-zone"];
    zoneInfo->SpareTargetConfig->TabletNodeCount = 3 * GetDataCenterCount();

    for (const auto& dataCenter : dataCenters) {
        GenerateNodesForBundle(input, "bigd", 4, {.DC = dataCenter});
        GenerateNodesForBundle(input, SpareBundleName, 3, {.DC = dataCenter});
    }

    zoneInfo->MaxTabletNodeCount = 5 * GetDataCenterCount();

    ScheduleBundles(input, &mutations);

    EXPECT_EQ(0, std::ssize(mutations.NewDeallocations));
    EXPECT_EQ(0, std::ssize(mutations.NewAllocations));

    EXPECT_EQ(GetDataCenterCount(), std::ssize(mutations.AlertsToFire));
}

TEST_P(TBundleSchedulerTest, CheckDynamicConfig)
{
    auto input = GenerateInputContext(5 * GetDataCenterCount(), 5);
    auto dataCenters = GetDataCenters(input);
    input.Bundles["bigd"]->EnableTabletNodeDynamicConfig = true;

    auto zoneInfo = input.Zones["default-zone"];
    zoneInfo->SpareTargetConfig->TabletNodeCount = 3 * GetDataCenterCount();

    for (const auto& dataCenter : dataCenters) {
        GenerateNodesForBundle(input, "bigd", 5, {.DC = dataCenter});
        GenerateNodesForBundle(input, SpareBundleName, 3, {.DC = dataCenter});
    }

    TSchedulerMutations mutations;
    ScheduleBundles(input, &mutations);

    // Check that new dynamic config is set for bundles.
    CheckEmptyAlerts(mutations);
    EXPECT_EQ(0, std::ssize(mutations.NewDeallocations));
    EXPECT_EQ(0, std::ssize(mutations.NewAllocations));

    EXPECT_TRUE(mutations.BundlesDynamicConfig);

    input.BundlesDynamicConfig = *mutations.BundlesDynamicConfig;
    mutations = TSchedulerMutations{};
    ScheduleBundles(input, &mutations);

    // Dynamic config did not change.
    EXPECT_FALSE(mutations.BundlesDynamicConfig);

    mutations = TSchedulerMutations{};
    ScheduleBundles(input, &mutations);

    input.Bundles["bigd"]->TargetConfig->CpuLimits->WriteThreadPoolSize = 212;
    mutations = TSchedulerMutations{};
    ScheduleBundles(input, &mutations);

    // Dynamic config is changed.
    EXPECT_TRUE(mutations.BundlesDynamicConfig);
    CheckEmptyAlerts(mutations);
}

TEST_P(TBundleSchedulerTest, CheckMediumThroughputLimits)
{
    auto input = GenerateInputContext(5 * GetDataCenterCount(), 5);
    auto dataCenters = GetDataCenters(input);
    input.Bundles["bigd"]->EnableTabletNodeDynamicConfig = true;

    auto zoneInfo = input.Zones["default-zone"];
    zoneInfo->SpareTargetConfig->TabletNodeCount = 3 * GetDataCenterCount();

    for (const auto& dataCenter : dataCenters) {
        GenerateNodesForBundle(input, "bigd", 5, {.DC = dataCenter});
        GenerateNodesForBundle(input, SpareBundleName, 3, {.DC = dataCenter});
    }

    TSchedulerMutations mutations;
    ScheduleBundles(input, &mutations);

    // Check that new dynamic config is set for bundles.
    CheckEmptyAlerts(mutations);
    EXPECT_EQ(0, std::ssize(mutations.NewDeallocations));
    EXPECT_EQ(0, std::ssize(mutations.NewAllocations));

    EXPECT_TRUE(mutations.BundlesDynamicConfig);

    input.BundlesDynamicConfig = *mutations.BundlesDynamicConfig;
    mutations = TSchedulerMutations{};
    ScheduleBundles(input, &mutations);

    // Dynamic config did not change.
    EXPECT_FALSE(mutations.BundlesDynamicConfig);

    mutations = TSchedulerMutations{};
    ScheduleBundles(input, &mutations);

    input.Bundles["bigd"]->TargetConfig->MediumThroughputLimits = {
        {"ssd_journals",  New<TMediumThroughputLimits>()},
    };
    mutations = TSchedulerMutations{};
    ScheduleBundles(input, &mutations);

    // Dynamic config is changed.
    EXPECT_TRUE(mutations.BundlesDynamicConfig);
    CheckEmptyAlerts(mutations);
}

////////////////////////////////////////////////////////////////////////////////

TEST_P(TBundleSchedulerTest, ProxyAllocationCreated)
{
    auto input = GenerateInputContext(DefaultNodeCount, DefaultCellCount, 5 * GetDataCenterCount());
    auto dataCenters = GetDataCenters(input);

    TSchedulerMutations mutations;

    for (const auto& dataCenter : dataCenters) {
        GenerateProxiesForBundle(input, "bigd", 1, false, dataCenter);
        GenerateProxyAllocationsForBundle(input, "bigd", 1, dataCenter);
    }

    ScheduleBundles(input, &mutations);

    EXPECT_EQ(0, std::ssize(mutations.AlertsToFire));
    EXPECT_EQ(0, std::ssize(mutations.NewDeallocations));
    VerifyMultiDCProxyAllocationRequests(mutations, ForEachDataCenter(input, 3));

    EXPECT_EQ(0, std::ssize(mutations.ChangedStates["bigd"]->NodeAllocations));
    EXPECT_EQ(4 * GetDataCenterCount(), std::ssize(mutations.ChangedStates["bigd"]->ProxyAllocations));
}

TEST_P(TBundleSchedulerTest, ProxyAllocationProgressTrackCompleted)
{
    auto input = GenerateInputContext(DefaultNodeCount, DefaultCellCount, 2 * GetDataCenterCount());
    auto dataCenters = GetDataCenters(input);

    for (const std::string& dataCenter : dataCenters) {
        GenerateProxiesForBundle(input, "bigd", 2, false, dataCenter);
    }

    const std::string dataCenterName = dataCenters.front();
    // To get bundle to proxy mapping
    {
        TSchedulerMutations mutations;
        ScheduleBundles(input, &mutations);
    }

    GenerateProxyAllocationsForBundle(input, "bigd", 1, dataCenterName);

    const std::string proxyName = input.ProxiesAllocatedForBundle["bigd"].at(dataCenterName).front();
    GetOrCrash(input.RpcProxies, proxyName)->BundleControllerAnnotations = New<TBundleControllerInstanceAnnotations>();

    {
        auto& request = input.AllocationRequests.begin()->second;
        auto status = New<TAllocationRequestStatus>();
        request->Status = status;
        status->PodId = GetPodIdForInstance(proxyName);
        status->State = "COMPLETED";
    }

    // Check Setting proxy attributes
    {
        TSchedulerMutations mutations;
        ScheduleBundles(input, &mutations);

        EXPECT_EQ(0, std::ssize(mutations.AlertsToFire));
        EXPECT_EQ(0, std::ssize(mutations.NewDeallocations));
        EXPECT_EQ(0, std::ssize(mutations.NewAllocations));
        EXPECT_EQ(1, std::ssize(input.BundleStates["bigd"]->ProxyAllocations));

        EXPECT_EQ(1, std::ssize(mutations.ChangedProxyAnnotations));
        const auto& annotations = GetOrCrash(mutations.ChangedProxyAnnotations, proxyName);
        EXPECT_EQ(annotations->YPCluster, Format("yp-%v", dataCenterName));
        EXPECT_EQ(annotations->Zone, input.Bundles["bigd"]->Zone);
        EXPECT_EQ(annotations->AllocatedForBundle, "bigd");
        EXPECT_EQ(annotations->DataCenter, dataCenterName);
        EXPECT_EQ(annotations->DeallocationStrategy, DeallocationStrategyHulkRequest);
        EXPECT_EQ(annotations->NannyService, Format("nanny-rpc-proxies-%v", dataCenterName));
        EXPECT_EQ(annotations->Resource->Vcpu, 1111);
        EXPECT_EQ(annotations->Resource->Memory, static_cast<i64>(18_GB));
        EXPECT_TRUE(annotations->Allocated);
        EXPECT_FALSE(annotations->DeallocatedAt);

        auto orchidInfo = GetOrCrash(NOrchid::GetBundlesInfo(input, mutations), "bigd");
        for (auto& [allocId, allocState] : input.BundleStates["bigd"]->ProxyAllocations) {
            auto orchidAllocatingInfo = GetOrCrash(orchidInfo->AllocatingRpcProxies, allocId);
            EXPECT_FALSE(orchidAllocatingInfo->HulkRequestLink.empty());
            EXPECT_EQ(orchidAllocatingInfo->HulkRequestState, "COMPLETED");
            EXPECT_TRUE(orchidAllocatingInfo->InstanceInfo);
            EXPECT_EQ(orchidAllocatingInfo->InstanceInfo->YPCluster, Format("yp-%v", dataCenterName));
            EXPECT_FALSE(orchidAllocatingInfo->InstanceInfo->PodId.empty());
            EXPECT_EQ(orchidAllocatingInfo->InstanceInfo->Resource->Vcpu, 1111);
            EXPECT_EQ(orchidAllocatingInfo->InstanceInfo->Resource->Memory, static_cast<i64>(18_GB));
        }

        input.RpcProxies[proxyName]->BundleControllerAnnotations = annotations;
    }

    // Schedule one more time with annotation tags set
    TSchedulerMutations mutations;
    ScheduleBundles(input, &mutations);

    EXPECT_EQ(0, std::ssize(mutations.AlertsToFire));
    EXPECT_EQ(0, std::ssize(mutations.NewDeallocations));
    EXPECT_EQ(0, std::ssize(mutations.ChangedStates["bigd"]->ProxyAllocations));
    EXPECT_EQ(0, std::ssize(mutations.ChangedProxyAnnotations));
    EXPECT_EQ(0, std::ssize(mutations.NewAllocations));
}

TEST_P(TBundleSchedulerTest, ProxyAllocationProgressTrackFailed)
{
    auto input = GenerateInputContext(DefaultNodeCount, DefaultCellCount, 2 * GetDataCenterCount());
    auto dataCenters = GetDataCenters(input);
    TSchedulerMutations mutations;

    for (const std::string& dataCenter : dataCenters) {
        GenerateProxiesForBundle(input, "bigd", 2, false, dataCenter);
        GenerateProxyAllocationsForBundle(input, "bigd", 1, dataCenter);
    }

    for (const auto& [_, request] : input.AllocationRequests) {
        auto status = New<TAllocationRequestStatus>();
        request->Status = status;
        status->State = "FAILED";
    }

    ScheduleBundles(input, &mutations);

    EXPECT_EQ(0, std::ssize(mutations.NewDeallocations));
    EXPECT_EQ(0, std::ssize(mutations.NewAllocations));

    // BundleController state did not change
    EXPECT_EQ(0u, mutations.ChangedStates.count("bigd"));

    EXPECT_EQ(GetDataCenterCount(), std::ssize(mutations.AlertsToFire));
    EXPECT_EQ(mutations.AlertsToFire.front().Id, "instance_allocation_failed");
}

TEST_P(TBundleSchedulerTest, ProxyAllocationProgressTrackCompletedButNoProxy)
{
    auto input = GenerateInputContext(DefaultNodeCount, DefaultCellCount, 2 * GetDataCenterCount());
    auto dataCenters = GetDataCenters(input);
    TSchedulerMutations mutations;

    for (const std::string& dataCenter : dataCenters) {
        GenerateProxiesForBundle(input, "bigd", 2, false, dataCenter);
        GenerateProxyAllocationsForBundle(input, "bigd", 1, dataCenter);
    }

    for (const auto& [_, request] : input.AllocationRequests) {
        auto status = New<TAllocationRequestStatus>();
        request->Status = status;
        status->PodId = "non-existing-pod";
        status->State = "COMPLETED";
    }

    ScheduleBundles(input, &mutations);

    EXPECT_EQ(0, std::ssize(mutations.AlertsToFire));
    EXPECT_EQ(0, std::ssize(mutations.NewDeallocations));
    EXPECT_EQ(0, std::ssize(mutations.NewAllocations));
    EXPECT_EQ(GetDataCenterCount(), std::ssize(input.BundleStates["bigd"]->ProxyAllocations));
}

TEST_P(TBundleSchedulerTest, ProxyAllocationProgressTrackStaledAllocation)
{
    auto input = GenerateInputContext(DefaultNodeCount, DefaultCellCount, 2 * GetDataCenterCount());
    auto dataCenters = GetDataCenters(input);
    TSchedulerMutations mutations;

    for (const std::string& dataCenter : dataCenters) {
        GenerateProxiesForBundle(input, "bigd", 2, false, dataCenter);
        GenerateProxyAllocationsForBundle(input, "bigd", 1, dataCenter);
    }

    for (const auto& [_, allocState] : input.BundleStates["bigd"]->ProxyAllocations) {
        allocState->CreationTime = TInstant::Now() - TDuration::Days(1);
    }

    for (const auto& [_, request] : input.AllocationRequests) {
        auto status = New<TAllocationRequestStatus>();
        request->Status = status;
        status->PodId = "non-existing-pod";
        status->State = "COMPLETED";
    }

    ScheduleBundles(input, &mutations);

    EXPECT_EQ(0, std::ssize(mutations.NewDeallocations));
    EXPECT_EQ(0, std::ssize(mutations.NewAllocations));

    EXPECT_EQ(GetDataCenterCount(), std::ssize(mutations.AlertsToFire));
    EXPECT_EQ(mutations.AlertsToFire.front().Id, "stuck_instance_allocation");

    const auto& state = GetOrCrash(mutations.ChangedStates, "bigd");
    EXPECT_TRUE(state->ProxyAllocations.empty());
    EXPECT_EQ(GetDataCenterCount(), std::ssize(mutations.NewStuckAllocations));
}

TEST_P(TBundleSchedulerTest, ProxyCreateNewDeallocations)
{
    auto input = GenerateInputContext(DefaultNodeCount, DefaultCellCount, 2 * GetDataCenterCount());
    auto dataCenters = GetDataCenters(input);

    for (const std::string& dataCenter : dataCenters) {
        GenerateProxiesForBundle(input, "bigd", 5, false, dataCenter);
    }

    TSchedulerMutations mutations;
    ScheduleBundles(input, &mutations);

    EXPECT_EQ(0, std::ssize(mutations.AlertsToFire));
    EXPECT_EQ(0, std::ssize(mutations.NewAllocations));
    EXPECT_EQ(0, std::ssize(mutations.NewDeallocations));
    EXPECT_EQ(3 * GetDataCenterCount(), std::ssize(mutations.ChangedStates["bigd"]->ProxyDeallocations));

    auto orchidInfo = GetOrCrash(NOrchid::GetBundlesInfo(input, mutations), "bigd");

    for (auto& [_, state] : mutations.ChangedStates["bigd"]->ProxyDeallocations) {
        EXPECT_FALSE(state->HulkRequestCreated);

        auto orchidInstanceInfo = GetOrCrash(orchidInfo->AllocatedRpcProxies, state->InstanceName);
        EXPECT_TRUE(*orchidInstanceInfo->Removing);
    }

    ApplyChangedStates(&input, mutations);
    mutations = TSchedulerMutations{};
    ScheduleBundles(input, &mutations);

    // Hulk deallocation requests are created.
    auto& bundleState = mutations.ChangedStates["bigd"];
    VerifyMultiDCProxyDeallocationRequests(mutations, bundleState, ForEachDataCenter(input, 3));
    orchidInfo = GetOrCrash(NOrchid::GetBundlesInfo(input, mutations), "bigd");

    for (auto& [_, state] : mutations.ChangedStates["bigd"]->ProxyDeallocations) {
        EXPECT_TRUE(state->HulkRequestCreated);

        auto orchidInstanceInfo = GetOrCrash(orchidInfo->AllocatedRpcProxies, state->InstanceName);
        EXPECT_TRUE(*orchidInstanceInfo->Removing);
    }
}

TEST_P(TBundleSchedulerTest, ProxyCreateNewDeallocationsLegacyInstances)
{
    auto input = GenerateInputContext(DefaultNodeCount, DefaultCellCount, 2 * GetDataCenterCount());
    auto dataCenters = GetDataCenters(input);

    for (const auto& dataCenter : dataCenters) {
        GenerateProxiesForBundle(input, "bigd", 5, false, dataCenter);
    }

    for (auto& [_, proxyInfo] : input.RpcProxies) {
        proxyInfo->BundleControllerAnnotations->DeallocationStrategy.clear();
    }

    TSchedulerMutations mutations;
    ScheduleBundles(input, &mutations);

    EXPECT_EQ(0, std::ssize(mutations.AlertsToFire));
    EXPECT_EQ(0, std::ssize(mutations.NewAllocations));
    EXPECT_EQ(0, std::ssize(mutations.NewDeallocations));
    EXPECT_EQ(3 * GetDataCenterCount(), std::ssize(mutations.ChangedStates["bigd"]->ProxyDeallocations));

    auto orchidInfo = GetOrCrash(NOrchid::GetBundlesInfo(input, mutations), "bigd");

    for (auto& [_, state] : mutations.ChangedStates["bigd"]->ProxyDeallocations) {
        EXPECT_FALSE(state->HulkRequestCreated);

        auto orchidInstanceInfo = GetOrCrash(orchidInfo->AllocatedRpcProxies, state->InstanceName);
        EXPECT_TRUE(*orchidInstanceInfo->Removing);
    }

    ApplyChangedStates(&input, mutations);
    mutations = TSchedulerMutations{};
    ScheduleBundles(input, &mutations);

    // Hulk deallocation requests are created.
    auto& bundleState = mutations.ChangedStates["bigd"];
    VerifyMultiDCProxyDeallocationRequests(mutations, bundleState, ForEachDataCenter(input, 3));
    orchidInfo = GetOrCrash(NOrchid::GetBundlesInfo(input, mutations), "bigd");

    for (auto& [_, state] : mutations.ChangedStates["bigd"]->ProxyDeallocations) {
        EXPECT_TRUE(state->HulkRequestCreated);

        auto orchidInstanceInfo = GetOrCrash(orchidInfo->AllocatedRpcProxies, state->InstanceName);
        EXPECT_TRUE(*orchidInstanceInfo->Removing);
    }
}

TEST_P(TBundleSchedulerTest, ProxyDeallocationProgressTrackFailed)
{
    auto input = GenerateInputContext(DefaultNodeCount, DefaultCellCount, GetDataCenterCount());
    auto dataCenters = GetDataCenters(input);

    for (const auto& dataCenter : dataCenters) {
        auto bundleProxies = GenerateProxiesForBundle(input, "bigd", 1, false, dataCenter);
        GenerateProxyDeallocationsForBundle(input, "bigd", { *bundleProxies.begin()}, dataCenter);
    }

    TSchedulerMutations mutations;

    for (const auto& [_, request] : input.DeallocationRequests){
        request->Status->State = "FAILED";
    }

    ScheduleBundles(input, &mutations);

    EXPECT_EQ(0, std::ssize(mutations.NewDeallocations));
    EXPECT_EQ(0, std::ssize(mutations.NewAllocations));
    // BundleController state did not change
    EXPECT_EQ(0u, mutations.ChangedStates.count("bigd"));
    EXPECT_EQ(GetDataCenterCount(), std::ssize(mutations.AlertsToFire));
    EXPECT_EQ(mutations.AlertsToFire.front().Id, "instance_deallocation_failed");
}

TEST_P(TBundleSchedulerTest, ProxyDeallocationProgressTrackCompleted)
{
    auto input = GenerateInputContext(DefaultNodeCount, DefaultCellCount, GetDataCenterCount());
    auto dataCenters = GetDataCenters(input);

    for (const auto& dataCenter : dataCenters) {
        auto bundleProxies = GenerateProxiesForBundle(input, "bigd", 2, false, dataCenter);
        const std::string proxyName = *bundleProxies.begin();
        GenerateProxyDeallocationsForBundle(input, "bigd", {proxyName}, dataCenter);
    }

    for (const auto& [_, request] : input.DeallocationRequests){
        auto& status = request->Status;
        status->State = "COMPLETED";
    }

    // Check Setting proxy attributes
    {
        TSchedulerMutations mutations;
        ScheduleBundles(input, &mutations);

        EXPECT_EQ(0, std::ssize(mutations.AlertsToFire));
        EXPECT_EQ(0, std::ssize(mutations.NewAllocations));
        EXPECT_EQ(0, std::ssize(mutations.NewDeallocations));
        EXPECT_EQ(GetDataCenterCount(), std::ssize(input.BundleStates["bigd"]->ProxyDeallocations));

        EXPECT_EQ(GetDataCenterCount(), std::ssize(mutations.ChangedProxyAnnotations));
        for (const auto& [proxyName, annotations] : mutations.ChangedProxyAnnotations) {
            EXPECT_TRUE(annotations->YPCluster.empty());
            EXPECT_TRUE(annotations->AllocatedForBundle.empty());
            EXPECT_TRUE(annotations->NannyService.empty());
            EXPECT_FALSE(annotations->DataCenter);
            EXPECT_FALSE(annotations->Allocated);

            EXPECT_TRUE(annotations->DeallocatedAt);
            EXPECT_TRUE(TInstant::Now() - *annotations->DeallocatedAt < TDuration::Minutes(10));

            input.RpcProxies[proxyName]->BundleControllerAnnotations = annotations;
        }
    }

    // Schedule one more time with annotation tags set
    TSchedulerMutations mutations;
    ScheduleBundles(input, &mutations);

    EXPECT_EQ(GetDataCenterCount(), std::ssize(mutations.ChangedProxyRole));
    for (const auto& [proxyName, role] : mutations.ChangedProxyRole) {
        ASSERT_EQ(role, TrashRole);
        input.RpcProxies[proxyName]->Role = role;
    }

    // Schedule one more time with annotation tags set
    mutations = TSchedulerMutations{};
    ScheduleBundles(input, &mutations);

    EXPECT_EQ(0, std::ssize(mutations.AlertsToFire));
    EXPECT_EQ(0, std::ssize(mutations.NewDeallocations));
    EXPECT_EQ(0, std::ssize(mutations.ChangedStates["bigd"]->ProxyDeallocations));
    EXPECT_EQ(0, std::ssize(mutations.ChangedProxyAnnotations));
}

TEST_P(TBundleSchedulerTest, ProxyDeallocationProgressTrackStaledAllocation)
{
    auto input = GenerateInputContext(DefaultNodeCount, DefaultCellCount, GetDataCenterCount());
    auto dataCenters = GetDataCenters(input);

    for (const auto& dataCenter : dataCenters) {
        auto bundleProxies = GenerateProxiesForBundle(input, "bigd", 2, false, dataCenter);
        const std::string proxyName = *bundleProxies.begin();
        GenerateProxyDeallocationsForBundle(input, "bigd", {proxyName}, dataCenter);
    }

    for (const auto& [_, allocState] : input.BundleStates["bigd"]->ProxyDeallocations) {
        allocState->CreationTime = TInstant::Now() - TDuration::Days(1);
    }

    TSchedulerMutations mutations;
    ScheduleBundles(input, &mutations);

    EXPECT_EQ(0, std::ssize(mutations.NewAllocations));
    EXPECT_EQ(0, std::ssize(mutations.NewDeallocations));

    EXPECT_EQ(GetDataCenterCount(), std::ssize(mutations.AlertsToFire));
    EXPECT_EQ(mutations.AlertsToFire.front().Id, "stuck_instance_deallocation");
}

TEST_P(TBundleSchedulerTest, SpareProxiesAllocate)
{
    auto input = GenerateInputContext(0);
    auto zoneInfo = input.Zones["default-zone"];
    zoneInfo->SpareTargetConfig->RpcProxyCount = GetDataCenterCount();

    TSchedulerMutations mutations;

    ScheduleBundles(input, &mutations);

    EXPECT_EQ(0, std::ssize(mutations.AlertsToFire));
    EXPECT_EQ(0, std::ssize(mutations.NewDeallocations));
    EXPECT_EQ(0, std::ssize(mutations.CellsToCreate));
    EXPECT_EQ(0, std::ssize(mutations.CellsToRemove));
    EXPECT_EQ(GetDataCenterCount(), std::ssize(mutations.NewAllocations));
    EXPECT_EQ(GetDataCenterCount(), std::ssize(mutations.ChangedStates[SpareBundleName]->ProxyAllocations));

    auto dataCenters = GetDataCenters(input);
    THashSet<std::string> index(dataCenters.begin(), dataCenters.end());

    for (const auto& [_, state] : mutations.ChangedStates[SpareBundleName]->ProxyAllocations) {
        EXPECT_TRUE(index.erase(*state->DataCenter));
    }

    EXPECT_EQ(0, std::ssize(index));
}

TEST_P(TBundleSchedulerTest, SpareProxyDeallocate)
{
    auto input = GenerateInputContext(0);

    auto zoneInfo = input.Zones["default-zone"];
    zoneInfo->SpareTargetConfig->RpcProxyCount = 2 * GetDataCenterCount();

    auto dataCenters = GetDataCenters(input);

    for (const auto& dataCenter : dataCenters) {
        GenerateProxiesForBundle(input, SpareBundleName, 3, false, dataCenter);
    }

    TSchedulerMutations mutations;

    ScheduleBundles(input, &mutations);

    EXPECT_EQ(0, std::ssize(mutations.AlertsToFire));
    EXPECT_EQ(0, std::ssize(mutations.CellsToCreate));
    EXPECT_EQ(0, std::ssize(mutations.CellsToRemove));
    EXPECT_EQ(0, std::ssize(mutations.NewAllocations));
    EXPECT_EQ(GetDataCenterCount(), std::ssize(mutations.ChangedStates[SpareBundleName]->ProxyDeallocations));
}

TEST_P(TBundleSchedulerTest, CheckProxyZoneDisruptedState)
{
    auto input = GenerateInputContext(DefaultNodeCount, DefaultCellCount, 5 * GetDataCenterCount());
    auto dataCenters = GetDataCenters(input);

    TSchedulerMutations mutations;

    auto zoneInfo = input.Zones["default-zone"];
    zoneInfo->SpareTargetConfig->RpcProxyCount = 3 * GetDataCenterCount();

    for (const auto& dataCenter : dataCenters) {
        GenerateProxiesForBundle(input, SpareBundleName, 3, false, dataCenter);
        GenerateProxiesForBundle(input, "bigd", 4, false, dataCenter);
    }

    for (auto& [_, proxyInfo] : input.RpcProxies) {
        proxyInfo->Alive.Reset();
    }

    ScheduleBundles(input, &mutations);

    EXPECT_TRUE(std::ssize(mutations.AlertsToFire) > 0);
    EXPECT_EQ(0, std::ssize(mutations.NewDeallocations));
    EXPECT_EQ(0, std::ssize(mutations.NewAllocations));
}

TEST_P(TBundleSchedulerTest, ProxyCheckAllocationLimit)
{
    auto input = GenerateInputContext(DefaultNodeCount, DefaultCellCount, 5 * GetDataCenterCount());
    auto dataCenters = GetDataCenters(input);

    auto zoneInfo = input.Zones["default-zone"];
    zoneInfo->SpareTargetConfig->RpcProxyCount = 3 * GetDataCenterCount();

    for (const auto& dataCenter : dataCenters) {
        GenerateProxiesForBundle(input, SpareBundleName, 3, false, dataCenter);
        GenerateProxiesForBundle(input, "bigd", 4, false, dataCenter);
    }

    zoneInfo->MaxRpcProxyCount = 5 * GetDataCenterCount();

    TSchedulerMutations mutations;
    ScheduleBundles(input, &mutations);

    EXPECT_EQ(0, std::ssize(mutations.NewDeallocations));
    EXPECT_EQ(0, std::ssize(mutations.NewAllocations));

    EXPECT_EQ(GetDataCenterCount(), std::ssize(mutations.AlertsToFire));
}

struct TExpectedLimits
{
    i64 Nodes = 0;
    i64 Chunks = 0;
    i64 SsdBlobs = 0;
    i64 Default = 0;
    i64 SsdJournal = 0;
};

void CheckLimits(const TExpectedLimits& limits, const TAccountResourcesPtr& resource)
{
    ASSERT_EQ(limits.Chunks, resource->ChunkCount);
    ASSERT_EQ(limits.Nodes, resource->NodeCount);
    ASSERT_EQ(limits.SsdJournal, resource->DiskSpacePerMedium["ssd_journal"]);
    ASSERT_EQ(limits.Default, resource->DiskSpacePerMedium["default"]);
    ASSERT_EQ(limits.SsdBlobs, resource->DiskSpacePerMedium["ssd_blobs"]);
}

TEST(TBundleSchedulerSimpleTest, CheckSystemAccountLimit)
{
    auto input = GenerateSimpleInputContext(2, 5);

    input.RootSystemAccount = New<TSystemAccount>();
    auto& bundleInfo1 = input.Bundles["bigd"];

    bundleInfo1->Options->ChangelogAccount = "default-bundle-account";
    bundleInfo1->Options->SnapshotAccount = "default-bundle-account";
    bundleInfo1->Options->ChangelogPrimaryMedium = "ssd_journal";
    bundleInfo1->Options->SnapshotPrimaryMedium = "default";
    bundleInfo1->EnableSystemAccountManagement = true;

    input.SystemAccounts["default-bundle-account"] = New<TSystemAccount>();

    bundleInfo1->SystemAccountQuotaMultiplier = 1.5;
    input.Config->ChunkCountPerCell = 2;
    input.Config->NodeCountPerCell = 3;
    input.Config->JournalDiskSpacePerCell = 5_MB;
    input.Config->SnapshotDiskSpacePerCell = 7_MB;
    input.Config->MinNodeCount = 9;
    input.Config->MinChunkCount = 7;

    GenerateNodesForBundle(input, "bigd", 2);
    {
        auto& limits = input.RootSystemAccount->ResourceLimits;
        limits->NodeCount = 1000;
        limits->ChunkCount = 2000;
        limits->DiskSpacePerMedium["default"] = 1_MB;
    }

    TSchedulerMutations mutations;
    ScheduleBundles(input, &mutations);
    EXPECT_EQ(1, std::ssize(mutations.LiftedSystemAccountLimit));

    EXPECT_EQ(0, std::ssize(mutations.LoweredSystemAccountLimit));

    CheckLimits(
        TExpectedLimits{
            .Nodes = 135,
            .Chunks = 105,
            .Default = 105_MB,
            .SsdJournal = 75_MB,
        },
        mutations.LiftedSystemAccountLimit["default-bundle-account"]);

    CheckLimits(
        TExpectedLimits{
            .Nodes = 1135,
            .Chunks = 2105,
            .Default = 106_MB,
            .SsdJournal = 75_MB
        },
        mutations.ChangedRootSystemAccountLimit);

    // Check nothing changed is limits are ok
    input.SystemAccounts["default-bundle-account"]->ResourceLimits = CloneYsonStruct(mutations.LiftedSystemAccountLimit["default-bundle-account"].Mutation);
    input.RootSystemAccount->ResourceLimits = CloneYsonStruct(mutations.ChangedRootSystemAccountLimit);
    mutations = TSchedulerMutations{};
    ScheduleBundles(input, &mutations);
    EXPECT_EQ(0, std::ssize(mutations.LiftedSystemAccountLimit));
    EXPECT_EQ(0, std::ssize(mutations.LoweredSystemAccountLimit));
    EXPECT_FALSE(mutations.ChangedRootSystemAccountLimit);

    // Check lowered limits
    bundleInfo1->TargetConfig->CpuLimits->WriteThreadPoolSize = 3;

    // With lifted ones
    SetBundleInfo(input, "default-bundle2", 10, 20);
    auto& bundleInfo2 = input.Bundles["default-bundle2"];
    bundleInfo2->SystemAccountQuotaMultiplier = 2;
    bundleInfo2->EnableSystemAccountManagement = true;
    bundleInfo2->Options->ChangelogAccount = "default-bundle2-account";
    bundleInfo2->Options->SnapshotAccount = "default-bundle2-account";
    bundleInfo2->Options->ChangelogPrimaryMedium = "ssd_journal";
    bundleInfo2->Options->SnapshotPrimaryMedium = "ssd_blobs";
    input.SystemAccounts["default-bundle2-account"] = New<TSystemAccount>();

    mutations = TSchedulerMutations{};
    ScheduleBundles(input, &mutations);
    EXPECT_EQ(1, std::ssize(mutations.LiftedSystemAccountLimit));
    EXPECT_EQ(1, std::ssize(mutations.LoweredSystemAccountLimit));

    CheckLimits(
        TExpectedLimits{
            .Nodes = 81,
            .Chunks = 63,
            .Default = 63_MB,
            .SsdJournal = 45_MB
        },
        mutations.LoweredSystemAccountLimit["default-bundle-account"]);

    CheckLimits(
        TExpectedLimits{
            .Nodes = 3600,
            .Chunks = 2800,
            .SsdBlobs = 2800_MB,
            .SsdJournal = 2000_MB
        },
        mutations.LiftedSystemAccountLimit["default-bundle2-account"]);

    CheckLimits(
        TExpectedLimits{
            .Nodes = 4681,
            .Chunks = 4863,
            .SsdBlobs = 2800_MB,
            .Default = 64_MB,
            .SsdJournal = 2045_MB
        },
        mutations.ChangedRootSystemAccountLimit);

    // Test account actual cells count
    GenerateTabletCellsForBundle(input, "default-bundle2", 300);
    mutations = TSchedulerMutations{};
    ScheduleBundles(input, &mutations);

    CheckLimits(
        TExpectedLimits{
            .Nodes = 5400,
            .Chunks = 4200,
            .SsdBlobs = 4200_MB,
            .SsdJournal = 3000_MB
        },
        mutations.LiftedSystemAccountLimit["default-bundle2-account"]);
}

TEST(TBundleSchedulerSimpleTest, SplitAccountDiff)
{
    constexpr int diskSpacePerMediumInitial = 1331;
    constexpr int diskSpacePerMediumLowered = diskSpacePerMediumInitial / 2;
    constexpr int diskSpacePerMediumLifted = diskSpacePerMediumInitial * 2;

    auto input = GenerateSimpleInputContext(1, 1);

    {
        // Initialize bundle with default limits for 2 mediums.

        input.RootSystemAccount = New<TSystemAccount>();
        auto& bundleInfo = input.Bundles["bigd"];

        bundleInfo->Options->ChangelogAccount = "default-bundle-account";
        bundleInfo->Options->SnapshotAccount = "default-bundle-account";
        bundleInfo->Options->ChangelogPrimaryMedium = "ssd_journal";
        bundleInfo->Options->SnapshotPrimaryMedium = "default";
        bundleInfo->EnableSystemAccountManagement = true;

        input.SystemAccounts["default-bundle-account"] = New<TSystemAccount>();
        const auto& account = input.SystemAccounts["default-bundle-account"];
        account->ResourceLimits = New<TAccountResources>();
        auto& limits = account->ResourceLimits;

        limits->NodeCount = 1;
        limits->ChunkCount = 1;
        limits->DiskSpacePerMedium["default"] = diskSpacePerMediumInitial;
        limits->DiskSpacePerMedium["ssd_journal"] = diskSpacePerMediumInitial;

        input.Config->ChunkCountPerCell = 1;
        input.Config->NodeCountPerCell = 1;
        input.Config->JournalDiskSpacePerCell = 1_KB;
        input.Config->SnapshotDiskSpacePerCell = 1_KB;
        input.Config->MinNodeCount = 1;
        input.Config->MinChunkCount = 1;

        GenerateNodesForBundle(input, "bigd", 1);
    }

    {
        // Check that default limits are really default.

        TSchedulerMutations mutations;
        ScheduleBundles(input, &mutations);
        // If checks below are failed, change `diskSpacePerMediumInitial` to
        // pass these checks.  Bundle controller tries to set default values.
        EXPECT_EQ(0, std::ssize(mutations.LiftedSystemAccountLimit));
        EXPECT_EQ(0, std::ssize(mutations.LoweredSystemAccountLimit));
    }

    {
        // Change limits manually and check that quota change is splitted.

        input.Config->JournalDiskSpacePerCell *= 2;
        input.Config->SnapshotDiskSpacePerCell /= 2;

        TSchedulerMutations mutations;
        ScheduleBundles(input, &mutations);

        {
            EXPECT_EQ(1, std::ssize(mutations.LoweredSystemAccountLimit));
            auto& account = mutations.LoweredSystemAccountLimit["default-bundle-account"];
            // First - lower account.
            EXPECT_EQ(account->DiskSpacePerMedium["default"], diskSpacePerMediumLowered);
            EXPECT_EQ(account->DiskSpacePerMedium["ssd_journal"], diskSpacePerMediumInitial);
        }

        {
            EXPECT_EQ(1, std::ssize(mutations.LiftedSystemAccountLimit));
            auto& account = mutations.LiftedSystemAccountLimit["default-bundle-account"];
            // Second - lift account after lower.
            EXPECT_EQ(account->DiskSpacePerMedium["default"], diskSpacePerMediumLowered);
            EXPECT_EQ(account->DiskSpacePerMedium["ssd_journal"], diskSpacePerMediumLifted);
        }
    }
}

TEST_P(TBundleSchedulerTest, ReAllocateOutdatedNodes)
{
    auto input = GenerateInputContext(5 * GetDataCenterCount());
    auto dataCenters = GetDataCenters(input);

    input.Config->ReallocateInstanceBudget = 2;

    for (const auto& dataCenter : dataCenters) {
        GenerateNodesForBundle(input, "bigd", 5, {.SlotCount = 5, .InstanceIndex = 2, .DC = dataCenter});
    }

    TSchedulerMutations mutations;
    ScheduleBundles(input, &mutations);

    EXPECT_EQ(0, std::ssize(mutations.AlertsToFire));
    EXPECT_EQ(0, std::ssize(mutations.NewDeallocations));
    EXPECT_EQ(0, std::ssize(mutations.NewAllocations));

    for (auto& [_, nodeInfo] : input.TabletNodes) {
        nodeInfo->BundleControllerAnnotations->Resource->Vcpu /= 2;
        EXPECT_TRUE(nodeInfo->BundleControllerAnnotations->Resource->Vcpu);
    }

    mutations = TSchedulerMutations{};
    ScheduleBundles(input, &mutations);

    EXPECT_EQ(0, std::ssize(mutations.AlertsToFire));
    EXPECT_EQ(0, std::ssize(mutations.NewDeallocations));
    VerifyMultiDCNodeAllocationRequests(mutations, ForEachDataCenter(input, 2));
}

TEST_P(TBundleSchedulerTest, ReAllocateOutdatedNetworkLimits)
{
    auto input = GenerateInputContext(5 * GetDataCenterCount());
    auto dataCenters = GetDataCenters(input);

    input.Config->ReallocateInstanceBudget = 2;

    for (const auto& dataCenter : dataCenters) {
        GenerateNodesForBundle(input, "bigd", 5, {.SlotCount = 5, .InstanceIndex = 2, .DC = dataCenter});
    }

    TSchedulerMutations mutations;
    ScheduleBundles(input, &mutations);

    EXPECT_EQ(0, std::ssize(mutations.AlertsToFire));
    EXPECT_EQ(0, std::ssize(mutations.NewDeallocations));
    EXPECT_EQ(0, std::ssize(mutations.NewAllocations));

    for (auto& [_, nodeInfo] : input.TabletNodes) {
        nodeInfo->BundleControllerAnnotations->Resource->NetBytes = *nodeInfo->BundleControllerAnnotations->Resource->NetBytes / 2;
        EXPECT_TRUE(nodeInfo->BundleControllerAnnotations->Resource->Vcpu);
    }

    mutations = TSchedulerMutations{};
    ScheduleBundles(input, &mutations);

    EXPECT_EQ(0, std::ssize(mutations.AlertsToFire));
    EXPECT_EQ(0, std::ssize(mutations.NewDeallocations));
    VerifyMultiDCNodeAllocationRequests(mutations, ForEachDataCenter(input, 2));
}

TEST_P(TBundleSchedulerTest, DoNotReAllocateOutdatedNetworkLimitsIfDisabled)
{
    auto input = GenerateInputContext(5 * GetDataCenterCount());
    auto dataCenters = GetDataCenters(input);

    input.Config->ReallocateInstanceBudget = 2;
    input.Config->EnableNetworkLimits = false;

    for (const auto& dataCenter : dataCenters) {
        GenerateNodesForBundle(input, "bigd", 5, {.SlotCount = 5, .InstanceIndex = 2, .DC = dataCenter});
    }

    TSchedulerMutations mutations;
    ScheduleBundles(input, &mutations);

    EXPECT_EQ(0, std::ssize(mutations.AlertsToFire));
    EXPECT_EQ(0, std::ssize(mutations.NewDeallocations));
    EXPECT_EQ(0, std::ssize(mutations.NewAllocations));

    for (auto& [_, nodeInfo] : input.TabletNodes) {
        nodeInfo->BundleControllerAnnotations->Resource->NetBytes = nodeInfo->BundleControllerAnnotations->Resource->NetBytes.value_or(1024 / 8) / 2;
    }

    mutations = TSchedulerMutations{};
    ScheduleBundles(input, &mutations);

    EXPECT_EQ(0, std::ssize(mutations.AlertsToFire));
    EXPECT_EQ(0, std::ssize(mutations.NewDeallocations));
    EXPECT_EQ(0, std::ssize(mutations.NewAllocations));
}

TEST_P(TBundleSchedulerTest, ReAllocateOutdatedProxies)
{
    auto input = GenerateInputContext(DefaultNodeCount, DefaultCellCount, 5 * GetDataCenterCount());
    input.Config->ReallocateInstanceBudget = 4;

    auto dataCenters = GetDataCenters(input);

    for (const auto& dataCenter : dataCenters) {
        GenerateProxiesForBundle(input, "bigd", 5, false, dataCenter);
    }

    TSchedulerMutations mutations;
    ScheduleBundles(input, &mutations);

    EXPECT_EQ(0, std::ssize(mutations.AlertsToFire));
    EXPECT_EQ(0, std::ssize(mutations.NewDeallocations));
    EXPECT_EQ(0, std::ssize(mutations.NewAllocations));

    for (auto& [_, proxyInfo] : input.RpcProxies) {
        proxyInfo->BundleControllerAnnotations->Resource->Memory /= 2;
        EXPECT_TRUE(proxyInfo->BundleControllerAnnotations->Resource->Memory);
    }

    mutations = TSchedulerMutations{};
    ScheduleBundles(input, &mutations);

    EXPECT_EQ(0, std::ssize(mutations.AlertsToFire));
    EXPECT_EQ(0, std::ssize(mutations.NewDeallocations));
    VerifyMultiDCProxyAllocationRequests(mutations, ForEachDataCenter(input, 4));
}

TEST_P(TBundleSchedulerTest, ReAllocateOutdatedNetworkProxies)
{
    auto input = GenerateInputContext(DefaultNodeCount, DefaultCellCount, 5 * GetDataCenterCount());
    input.Config->ReallocateInstanceBudget = 4;
    auto dataCenters = GetDataCenters(input);
    for (const auto& dataCenter : dataCenters) {
        GenerateProxiesForBundle(input, "bigd", 5, false, dataCenter);
    }

    TSchedulerMutations mutations;
    ScheduleBundles(input, &mutations);

    EXPECT_EQ(0, std::ssize(mutations.AlertsToFire));
    EXPECT_EQ(0, std::ssize(mutations.NewDeallocations));
    EXPECT_EQ(0, std::ssize(mutations.NewAllocations));

    for (auto& [_, proxyInfo] : input.RpcProxies) {
        proxyInfo->BundleControllerAnnotations->Resource->NetBytes = 1024 / 8;
    }

    mutations = TSchedulerMutations{};
    ScheduleBundles(input, &mutations);

    EXPECT_EQ(0, std::ssize(mutations.AlertsToFire));
    EXPECT_EQ(0, std::ssize(mutations.NewDeallocations));
    VerifyMultiDCProxyAllocationRequests(mutations, ForEachDataCenter(input, 4));
}

TEST_P(TBundleSchedulerTest, DeallocateOutdatedNodes)
{
    auto input = GenerateInputContext(10 * GetDataCenterCount(), DefaultCellCount);
    auto dataCenters = GetDataCenters(input);

    THashSet<std::string> nodesToRemove;

    for (const auto& dataCenter : dataCenters) {
        GenerateProxiesForBundle(input, "bigd", 5, false, dataCenter);
        auto nodeNames = GenerateNodesForBundle(input, "bigd", 13, {.SetFilterTag = true, .SlotCount = DefaultCellCount, .DC = dataCenter});

        // Mark random nodes as outdated
        auto dataCenterNodesToRemove = GetRandomElements(nodeNames, 3);
        for (const auto& nodeName : dataCenterNodesToRemove) {
            nodesToRemove.insert(nodeName);
            auto& nodeInfo = GetOrCrash(input.TabletNodes, nodeName);
            nodeInfo->BundleControllerAnnotations->Resource->Memory *= 2;
            EXPECT_TRUE(nodeInfo->BundleControllerAnnotations->Resource->Memory);
        }
    }

    TSchedulerMutations mutations;

    ScheduleBundles(input, &mutations);

    EXPECT_EQ(0, std::ssize(mutations.AlertsToFire));
    EXPECT_EQ(0, std::ssize(mutations.NewAllocations));
    EXPECT_EQ(0, std::ssize(mutations.NewDeallocations));
    EXPECT_EQ(std::ssize(nodesToRemove), std::ssize(mutations.ChangedStates["bigd"]->NodeDeallocations));

    // Verify that only outdated nodes are picked
    for (const auto& [_, deallocation] : mutations.ChangedStates["bigd"]->NodeDeallocations) {
        EXPECT_TRUE(nodesToRemove.count(deallocation->InstanceName));
        nodesToRemove.erase(deallocation->InstanceName);
        EXPECT_TRUE(!deallocation->InstanceName.empty());
    }

    EXPECT_EQ(0, std::ssize(nodesToRemove));
}

TEST_P(TBundleSchedulerTest, DeallocateOutdatedProxies)
{
    auto input = GenerateInputContext(DefaultNodeCount, DefaultCellCount, 10 * GetDataCenterCount());
    auto dataCenters = GetDataCenters(input);

    auto zoneInfo = input.Zones["default-zone"];

    THashSet<std::string> proxiesToRemove;

    for (const auto& dataCenter : dataCenters) {
        auto proxyNames = GenerateProxiesForBundle(input, "bigd", 13, false, dataCenter);

        // Mark random proxies as outdated
        auto dataCenterProxiesToRemove = GetRandomElements(proxyNames, 3);
        for (const auto& proxyName : dataCenterProxiesToRemove) {
            proxiesToRemove.insert(proxyName);
            auto& proxyInfo = GetOrCrash(input.RpcProxies, proxyName);
            proxyInfo->BundleControllerAnnotations->Resource->Vcpu *= 2;
            EXPECT_TRUE(proxyInfo->BundleControllerAnnotations->Resource->Vcpu);
        }
    }

    TSchedulerMutations mutations;
    ScheduleBundles(input, &mutations);

    EXPECT_EQ(0, std::ssize(mutations.AlertsToFire));
    EXPECT_EQ(0, std::ssize(mutations.NewAllocations));
    EXPECT_EQ(0, std::ssize(mutations.NewDeallocations));
    EXPECT_EQ(std::ssize(proxiesToRemove), std::ssize(mutations.ChangedStates["bigd"]->ProxyDeallocations));

    // Verify that only outdated proxies are picked
    for (const auto& [_, deallocation] : mutations.ChangedStates["bigd"]->ProxyDeallocations) {
        EXPECT_TRUE(proxiesToRemove.count(deallocation->InstanceName));
        proxiesToRemove.erase(deallocation->InstanceName);
        EXPECT_TRUE(!deallocation->InstanceName.empty());
    }

    EXPECT_EQ(0, std::ssize(proxiesToRemove));
}

TEST_P(TBundleSchedulerTest, ReallocateNodesUnderMaintenance)
{
    auto input = GenerateInputContext(5 * GetDataCenterCount());
    input.Config->ReallocateInstanceBudget = 2;
    auto dataCenters = GetDataCenters(input);

    for (const auto& dataCenter : dataCenters) {
        GenerateNodesForBundle(input, "bigd", 5, {.SlotCount = 5, .InstanceIndex = 2, .DC = dataCenter});
    }

    TSchedulerMutations mutations;
    ScheduleBundles(input, &mutations);

    EXPECT_EQ(0, std::ssize(mutations.AlertsToFire));
    EXPECT_EQ(0, std::ssize(mutations.NewDeallocations));
    EXPECT_EQ(0, std::ssize(mutations.NewAllocations));

    for (auto& [_, nodeInfo] : input.TabletNodes) {
        nodeInfo->CmsMaintenanceRequests["test_service2"] = New<TCmsMaintenanceRequest>();
    }

    mutations = TSchedulerMutations{};
    ScheduleBundles(input, &mutations);
    EXPECT_EQ(0, std::ssize(mutations.AlertsToFire));
    EXPECT_EQ(0, std::ssize(mutations.NewDeallocations));
    VerifyMultiDCNodeAllocationRequests(mutations, ForEachDataCenter(input, 2));
}

TEST_P(TBundleSchedulerTest, ReallocateProxiesUnderMaintenance)
{
    auto input = GenerateInputContext(DefaultNodeCount, DefaultCellCount, 5 * GetDataCenterCount());
    auto dataCenters = GetDataCenters(input);
    input.Config->ReallocateInstanceBudget = 4;

    for (const auto& dataCenter : dataCenters) {
        GenerateProxiesForBundle(input, "bigd", 5, false, dataCenter);
    }

    TSchedulerMutations mutations;
    ScheduleBundles(input, &mutations);

    EXPECT_EQ(0, std::ssize(mutations.AlertsToFire));
    EXPECT_EQ(0, std::ssize(mutations.NewDeallocations));
    EXPECT_EQ(0, std::ssize(mutations.NewAllocations));

    for (auto& [_, proxyInfo] : input.RpcProxies) {
        proxyInfo->CmsMaintenanceRequests["test_service"] = New<TCmsMaintenanceRequest>();
    }

    mutations = TSchedulerMutations{};
    ScheduleBundles(input, &mutations);
    EXPECT_EQ(0, std::ssize(mutations.AlertsToFire));
    EXPECT_EQ(0, std::ssize(mutations.NewDeallocations));
    VerifyMultiDCProxyAllocationRequests(mutations, ForEachDataCenter(input, 4));
}

TEST_P(TBundleSchedulerTest, ReallocateNodeUnderMaintenanceAndOutdated)
{
    auto input = GenerateInputContext(5 * GetDataCenterCount());
    input.Config->ReallocateInstanceBudget = 2;

    auto dataCenters = GetDataCenters(input);

    for (const auto& dataCenter : dataCenters) {
        GenerateNodesForBundle(input, "bigd", 5, {.SlotCount = 5, .InstanceIndex = 2, .DC = dataCenter});
    }

    TSchedulerMutations mutations;
    ScheduleBundles(input, &mutations);

    EXPECT_EQ(0, std::ssize(mutations.AlertsToFire));
    EXPECT_EQ(0, std::ssize(mutations.NewDeallocations));
    EXPECT_EQ(0, std::ssize(mutations.NewAllocations));

    for (auto& [_, nodeInfo] : input.TabletNodes) {
        nodeInfo->CmsMaintenanceRequests["test_service"] = New<TCmsMaintenanceRequest>();
        nodeInfo->BundleControllerAnnotations->Resource->Vcpu /= 2;
    }

    mutations = TSchedulerMutations{};
    ScheduleBundles(input, &mutations);
    EXPECT_EQ(0, std::ssize(mutations.AlertsToFire));
    EXPECT_EQ(0, std::ssize(mutations.NewDeallocations));
    VerifyMultiDCNodeAllocationRequests(mutations, ForEachDataCenter(input, 2));
}

TEST_P(TBundleSchedulerTest, DeallocateNodesUnderMaintenance)
{
    auto input = GenerateInputContext(10 * GetDataCenterCount(), DefaultCellCount);
    auto dataCenters = GetDataCenters(input);

    THashSet<std::string> nodesToRemove;

    for (const auto& dataCenter : dataCenters) {
        auto nodeNames = GenerateNodesForBundle(input, "bigd", 13, {.SetFilterTag = true, .SlotCount = DefaultCellCount, .DC = dataCenter});

        auto dcNodesToRemove = GetRandomElements(nodeNames, 3);
        for (const auto& nodeName : dcNodesToRemove) {
            nodesToRemove.insert(nodeName);
            auto& nodeInfo = GetOrCrash(input.TabletNodes, nodeName);
            nodeInfo->CmsMaintenanceRequests["test_service"] = New<TCmsMaintenanceRequest>();
        }
    }

    TSchedulerMutations mutations;

    ScheduleBundles(input, &mutations);

    EXPECT_EQ(0, std::ssize(mutations.AlertsToFire));
    EXPECT_EQ(0, std::ssize(mutations.NewAllocations));
    EXPECT_EQ(0, std::ssize(mutations.NewDeallocations));
    EXPECT_EQ(std::ssize(nodesToRemove), std::ssize(mutations.ChangedStates["bigd"]->NodeDeallocations));

    // Verify that only nodes under maintenance are picked
    for (const auto& [_, deallocation] : mutations.ChangedStates["bigd"]->NodeDeallocations) {
        EXPECT_TRUE(nodesToRemove.count(deallocation->InstanceName));
        nodesToRemove.erase(deallocation->InstanceName);
        EXPECT_TRUE(!deallocation->InstanceName.empty());
    }

    EXPECT_EQ(0, std::ssize(nodesToRemove));
}

TEST_P(TBundleSchedulerTest, DeallocateProxiesUnderMaintenance)
{
    auto input = GenerateInputContext(DefaultNodeCount, DefaultCellCount, 10 * GetDataCenterCount());
    auto dataCenters = GetDataCenters(input);

    THashSet<std::string> proxiesToRemove;
    for (const auto& dataCenter : dataCenters) {
        auto proxyNames = GenerateProxiesForBundle(input, "bigd", 13, false, dataCenter);

        // Mark random proxies as outdated
        auto dcProxiesToRemove = GetRandomElements(proxyNames, 3);
        for (auto& proxyName : dcProxiesToRemove) {
            proxiesToRemove.insert(proxyName);
            auto& proxyInfo = GetOrCrash(input.RpcProxies, proxyName);
            proxyInfo->CmsMaintenanceRequests["test_service"] = New<TCmsMaintenanceRequest>();
        }
    }

    TSchedulerMutations mutations;
    ScheduleBundles(input, &mutations);

    EXPECT_EQ(0, std::ssize(mutations.AlertsToFire));
    EXPECT_EQ(0, std::ssize(mutations.NewAllocations));
    EXPECT_EQ(0, std::ssize(mutations.NewDeallocations));
    EXPECT_EQ(std::ssize(proxiesToRemove), std::ssize(mutations.ChangedStates["bigd"]->ProxyDeallocations));

    // Verify that only outdated proxies are picked
    for (const auto& [_, deallocation] : mutations.ChangedStates["bigd"]->ProxyDeallocations) {
        EXPECT_TRUE(proxiesToRemove.count(deallocation->InstanceName));
        proxiesToRemove.erase(deallocation->InstanceName);
    }

    EXPECT_EQ(0, std::ssize(proxiesToRemove));
}

////////////////////////////////////////////////////////////////////////////////

TEST_P(TBundleSchedulerTest, RemoveProxyCypressNodes)
{
    auto input = GenerateInputContext(DefaultNodeCount, DefaultCellCount, 10 * GetDataCenterCount());
    auto dataCenters = GetDataCenters(input);

    const auto DateInThePast = TInstant::Now() - TDuration::Days(30);

    THashSet<std::string> proxiesToRemove;
    for (const auto& dataCenter : dataCenters) {
        auto proxyNames = GenerateProxiesForBundle(input, "bigd", 13, false, dataCenter);

        auto dcProxiesToRemove = GetRandomElements(proxyNames, 3);
        for (auto& proxyName : dcProxiesToRemove) {
            proxiesToRemove.insert(proxyName);
            auto& proxyInfo = GetOrCrash(input.RpcProxies, proxyName);
            proxyInfo->BundleControllerAnnotations->Allocated = false;
            proxyInfo->BundleControllerAnnotations->DeallocatedAt = DateInThePast;
            proxyInfo->BundleControllerAnnotations->DeallocationStrategy = DeallocationStrategyHulkRequest;
        }
    }

    TSchedulerMutations mutations;
    ScheduleBundles(input, &mutations);

    EXPECT_EQ(0, std::ssize(mutations.AlertsToFire));
    EXPECT_EQ(0, std::ssize(mutations.ProxiesToCleanup));
    EXPECT_EQ(0, std::ssize(mutations.NodesToCleanup));

    for (auto& proxyName : proxiesToRemove) {
        auto& proxyInfo = GetOrCrash(input.RpcProxies, proxyName);
        proxyInfo->Alive.Reset();
    }

    mutations = {};
    ScheduleBundles(input, &mutations);

    EXPECT_EQ(0, std::ssize(mutations.AlertsToFire));
    EXPECT_EQ(std::ssize(proxiesToRemove), std::ssize(mutations.ProxiesToCleanup));
    EXPECT_EQ(0, std::ssize(mutations.NodesToCleanup));

    for (const auto& proxyName : mutations.ProxiesToCleanup) {
        EXPECT_TRUE(proxiesToRemove.count(proxyName));
        proxiesToRemove.erase(proxyName);
    }

    EXPECT_EQ(0, std::ssize(proxiesToRemove));
}

TEST_P(TBundleSchedulerTest, RemoveTabletNodeCypressNodes)
{
    auto input = GenerateInputContext(DefaultNodeCount, DefaultCellCount, 10 * GetDataCenterCount());
    auto dataCenters = GetDataCenters(input);

    THashSet<std::string> nodesToRemove;
    for (const auto& dataCenter : dataCenters) {
        auto nodeNames = GenerateNodesForBundle(input, "bigd", 13, {.DC = dataCenter});
        const auto DateInThePast = TInstant::Now() - TDuration::Days(30);

        auto dcNodesToRemove = GetRandomElements(nodeNames, 3);
        for (const auto& nodeName : dcNodesToRemove) {
            nodesToRemove.insert(nodeName);
            auto& nodeInfo = GetOrCrash(input.TabletNodes, nodeName);
            nodeInfo->BundleControllerAnnotations->Allocated = false;
            nodeInfo->BundleControllerAnnotations->DeallocationStrategy = DeallocationStrategyHulkRequest;
            nodeInfo->BundleControllerAnnotations->DeallocatedAt = DateInThePast;
        }
    }

    TSchedulerMutations mutations;
    ScheduleBundles(input, &mutations);

    EXPECT_EQ(0, std::ssize(mutations.AlertsToFire));
    EXPECT_EQ(0, std::ssize(mutations.ProxiesToCleanup));
    EXPECT_EQ(0, std::ssize(mutations.NodesToCleanup));

    for (auto& nodeName : nodesToRemove) {
        auto& nodeInfo = GetOrCrash(input.TabletNodes, nodeName);
        nodeInfo->State = InstanceStateOffline;
    }

    mutations = TSchedulerMutations{};
    ScheduleBundles(input, &mutations);

    EXPECT_EQ(0, std::ssize(mutations.AlertsToFire));
    EXPECT_EQ(0, std::ssize(mutations.ProxiesToCleanup));
    EXPECT_EQ(std::ssize(nodesToRemove), std::ssize(mutations.NodesToCleanup));

    for (const auto& nodeName : mutations.NodesToCleanup) {
        EXPECT_TRUE(nodesToRemove.count(nodeName));
        nodesToRemove.erase(nodeName);
    }

    EXPECT_EQ(0, std::ssize(nodesToRemove));
}

////////////////////////////////////////////////////////////////////////////////

TEST_P(TBundleSchedulerTest, CheckBundleShortName)
{
    auto input = GenerateSimpleInputContext(5 * GetDataCenterCount());

    const std::string bundleName = "bigd";
    const std::string clusterShortName = "seneca";

    auto bundleInfo = GetOrCrash(input.Bundles, bundleName);
    bundleInfo->ShortName = "bigc";
    input.Zones["default-zone"]->ShortName = "seneca";

    TSchedulerMutations mutations;
    ScheduleBundles(input, &mutations);

    EXPECT_EQ(0, std::ssize(mutations.AlertsToFire));
    EXPECT_EQ(0, std::ssize(mutations.NewDeallocations));
    EXPECT_EQ(0, std::ssize(mutations.ChangedBundleShortName));
    EXPECT_EQ(5 * GetDataCenterCount(), std::ssize(mutations.NewAllocations));

    EXPECT_EQ(5 * GetDataCenterCount(), std::ssize(mutations.ChangedStates[bundleName]->NodeAllocations));

    THashSet<std::string> templates;
    for (auto& [_, request] : mutations.NewAllocations) {
        templates.insert(request->Spec->PodIdTemplate);
        EXPECT_TRUE(request->Spec->PodIdTemplate.find(*bundleInfo->ShortName) != std::string::npos);
        EXPECT_TRUE(request->Spec->PodIdTemplate.find(clusterShortName) != std::string::npos);

        EXPECT_TRUE(request->Spec->PodIdTemplate.find(bundleName) == std::string::npos);
        EXPECT_TRUE(request->Spec->PodIdTemplate.find(input.Config->Cluster) == std::string::npos);
    }

    EXPECT_EQ(std::ssize(templates), 5 * GetDataCenterCount());
}


TEST_P(TBundleSchedulerTest, CheckCollidingBundleShortNames)
{
    const std::string bundleName = "my_b";
    const std::string baseShortName = "my-b";

    for (int suffix : {1, 10}) {
        SCOPED_TRACE(suffix);

        auto input = GenerateSimpleInputContext(/*nodeCount*/ 0);
        SetBundleInfo(input, baseShortName, /*nodeCount*/ 0)->ShortName = baseShortName;
        for (int index = 1; index < suffix; ++index) {
            auto shortName = Format("%v%v", baseShortName, index);
            SetBundleInfo(input, shortName, /*nodeCount*/ 0)->ShortName = shortName;
        }
        SetBundleInfo(input, bundleName, /*nodeCount*/ 1);

        TSchedulerMutations mutations;
        ScheduleBundles(input, &mutations);

        auto expectedShortName = Format("%v%v", baseShortName, suffix);
        EXPECT_EQ(expectedShortName, GetOrCrash(input.BundleToShortName, bundleName));
        EXPECT_EQ(1, std::ssize(mutations.ChangedBundleShortName));
        EXPECT_EQ(expectedShortName, GetOrCrash(mutations.ChangedBundleShortName, bundleName));
        EXPECT_EQ(0, std::ssize(mutations.AlertsToFire));

        ASSERT_EQ(1, std::ssize(mutations.NewAllocations));
        EXPECT_EQ(
            GetInstancePodIdTemplate(input.Config->Cluster, expectedShortName, "tab", /*index*/ 1),
            mutations.NewAllocations.begin()->second->Spec->PodIdTemplate);
    }
}

TEST_P(TBundleSchedulerTest, CheckBundleAutoShorteningName)
{
    const std::string LongBundleName = "m_looooooong_bundle-name";

    auto input = GenerateSimpleInputContext(0);

    SetBundleInfo(input, LongBundleName, 5 * GetDataCenterCount());

    TSchedulerMutations mutations;
    ScheduleBundles(input, &mutations);

    EXPECT_EQ(0, std::ssize(mutations.AlertsToFire));
    EXPECT_EQ(0, std::ssize(mutations.NewDeallocations));
    EXPECT_EQ(5 * GetDataCenterCount(), std::ssize(mutations.NewAllocations));

    EXPECT_EQ(5 * GetDataCenterCount(), std::ssize(mutations.ChangedStates[LongBundleName]->NodeAllocations));

    EXPECT_EQ(1, std::ssize(mutations.ChangedBundleShortName));

    for (auto& [bundleName, shortName] : mutations.ChangedBundleShortName) {
        EXPECT_EQ(LongBundleName, bundleName);
        EXPECT_EQ(shortName, "m-looooo1");
    }

    THashSet<std::string> templates;
    for (auto& [_, request] : mutations.NewAllocations) {
        templates.insert(request->Spec->PodIdTemplate);

        EXPECT_TRUE(request->Spec->PodIdTemplate.find(LongBundleName) == std::string::npos);
    }

    EXPECT_EQ(std::ssize(templates), 5 * GetDataCenterCount());
}

////////////////////////////////////////////////////////////////////////////////

TEST_P(TBundleSchedulerTest, OfflineInstanceGracePeriod)
{
    const auto OfflineInstanceGracePeriod = TDuration::Minutes(40);

    auto input = GenerateInputContext(5 * GetDataCenterCount());
    input.Config->OfflineInstanceGracePeriod = OfflineInstanceGracePeriod;

    auto dataCenters = GetDataCenters(input);

    for (const auto& dataCenter : dataCenters) {
        GenerateNodesForBundle(input, "bigd", 5, {.SlotCount = 5, .InstanceIndex = 2, .DC = dataCenter});
    }

    TSchedulerMutations mutations;
    ScheduleBundles(input, &mutations);

    EXPECT_EQ(0, std::ssize(mutations.AlertsToFire));
    EXPECT_EQ(0, std::ssize(mutations.NewDeallocations));
    EXPECT_EQ(0, std::ssize(mutations.NewAllocations));
    EXPECT_EQ(0, std::ssize(mutations.ChangedStates["bigd"]->NodeAllocations));

    for (const auto& [_, tabletInfo] : input.TabletNodes) {
        tabletInfo->State = InstanceStateOffline;
        tabletInfo->LastSeenTime = TInstant::Now() - OfflineInstanceGracePeriod / 2;
    }

    mutations = TSchedulerMutations{};
    ScheduleBundles(input, &mutations);

    EXPECT_EQ(0, std::ssize(mutations.AlertsToFire));
    EXPECT_EQ(0, std::ssize(mutations.NewDeallocations));
    EXPECT_EQ(0, std::ssize(mutations.NewAllocations));
    EXPECT_EQ(0, std::ssize(mutations.ChangedStates["bigd"]->NodeAllocations));

    for (const auto& [_, tabletInfo] : input.TabletNodes) {
        tabletInfo->State = InstanceStateOffline;
        tabletInfo->LastSeenTime = TInstant::Now() - OfflineInstanceGracePeriod * 2;
    }

    mutations = TSchedulerMutations{};
    ScheduleBundles(input, &mutations);

    EXPECT_EQ(0, std::ssize(mutations.AlertsToFire));
    EXPECT_EQ(0, std::ssize(mutations.NewDeallocations));
    EXPECT_EQ(5 * GetDataCenterCount(), std::ssize(mutations.NewAllocations));
    EXPECT_EQ(5 * GetDataCenterCount(), std::ssize(mutations.ChangedStates["bigd"]->NodeAllocations));
}

////////////////////////////////////////////////////////////////////////////////

TEST_P(TBundleSchedulerTest, OfflineRpcProxiesGracePeriod)
{
    const auto OfflineInstanceGracePeriod = TDuration::Minutes(40);

    auto input = GenerateInputContext(DefaultNodeCount, DefaultCellCount, 5 * GetDataCenterCount());

    auto dataCenters = GetDataCenters(input);
    input.Config->OfflineInstanceGracePeriod = OfflineInstanceGracePeriod;

    for (const auto& dataCenter : dataCenters) {
        GenerateProxiesForBundle(input, "bigd", 5, false, dataCenter);
    }

    TSchedulerMutations mutations;
    ScheduleBundles(input, &mutations);

    EXPECT_EQ(0, std::ssize(mutations.AlertsToFire));
    EXPECT_EQ(0, std::ssize(mutations.NewDeallocations));
    EXPECT_EQ(0, std::ssize(mutations.NewAllocations));
    EXPECT_EQ(0, std::ssize(mutations.ChangedStates["bigd"]->NodeAllocations));

    for (const auto& [_, proxyInfo] : input.RpcProxies) {
        proxyInfo->Alive.Reset();
        proxyInfo->ModificationTime = TInstant::Now() - OfflineInstanceGracePeriod / 2;
    }

    mutations = TSchedulerMutations{};
    ScheduleBundles(input, &mutations);

    EXPECT_EQ(0, std::ssize(mutations.AlertsToFire));
    EXPECT_EQ(0, std::ssize(mutations.NewDeallocations));
    EXPECT_EQ(0, std::ssize(mutations.NewAllocations));
    EXPECT_EQ(0, std::ssize(mutations.ChangedStates["bigd"]->NodeAllocations));

    for (const auto& [_, proxyInfo] : input.RpcProxies) {
        proxyInfo->Alive.Reset();
        proxyInfo->ModificationTime = TInstant::Now() - OfflineInstanceGracePeriod * 2;
    }

    mutations = TSchedulerMutations{};
    ScheduleBundles(input, &mutations);

    EXPECT_EQ(0, std::ssize(mutations.AlertsToFire));
    EXPECT_EQ(0, std::ssize(mutations.NewDeallocations));
    EXPECT_EQ(5 * GetDataCenterCount(), std::ssize(mutations.NewAllocations));
    EXPECT_EQ(5 * GetDataCenterCount(), std::ssize(mutations.ChangedStates["bigd"]->ProxyAllocations));
}

////////////////////////////////////////////////////////////////////////////////

TEST_P(TBundleSchedulerTest, DeallocateOfflineNodes)
{
    const auto OfflineInstanceGracePeriod = TDuration::Minutes(40);
    const auto DeallocateOfflineInstanceAfter = TDuration::Hours(2);
    const std::string bundleName = "bigd";

    auto input = GenerateInputContext(5 * GetDataCenterCount(), DefaultCellCount);
    auto dataCenters = GetDataCenters(input);

    input.Config->OfflineInstanceGracePeriod = OfflineInstanceGracePeriod;
    input.Config->DecommissionReleasedNodes = false;

    THashSet<std::string> offlineNodes;

    for (const auto& dataCenter : dataCenters) {
        // Alive nodes.
        GenerateNodesForBundle(input, bundleName, 5, {.SetFilterTag = true, .SlotCount = DefaultCellCount, .DC = dataCenter});

        // Offline, long enough to be deallocated.
        for (const auto& nodeName : GenerateNodesForBundle(input, bundleName, 2, {.SetFilterTag = true, .SlotCount = DefaultCellCount, .DC = dataCenter})) {
            auto& nodeInfo = GetOrCrash(input.TabletNodes, nodeName);
            nodeInfo->State = InstanceStateOffline;
            nodeInfo->LastSeenTime = TInstant::Now() - DeallocateOfflineInstanceAfter * 2;
            offlineNodes.insert(nodeName);
        }

        // Offline, but not long enough to be deallocated.
        for (const auto& nodeName : GenerateNodesForBundle(input, bundleName, 2, {.SetFilterTag = true, .SlotCount = DefaultCellCount, .DC = dataCenter})) {
            auto& nodeInfo = GetOrCrash(input.TabletNodes, nodeName);
            nodeInfo->State = InstanceStateOffline;
            nodeInfo->LastSeenTime = TInstant::Now() - DeallocateOfflineInstanceAfter / 2;
        }
    }

    // The option is not set, so offline nodes are kept.
    TSchedulerMutations mutations;
    ScheduleBundles(input, &mutations);

    EXPECT_EQ(0, std::ssize(mutations.AlertsToFire));
    EXPECT_EQ(0, std::ssize(mutations.NewAllocations));
    EXPECT_EQ(0, std::ssize(mutations.NewDeallocations));
    EXPECT_EQ(0, std::ssize(mutations.ChangedStates[bundleName]->NodeDeallocations));

    // Setting the option, offline nodes will be deallocated.
    input.DynamicConfig->DeallocateOfflineInstanceAfter = DeallocateOfflineInstanceAfter;

    mutations = TSchedulerMutations{};
    ScheduleBundles(input, &mutations);

    EXPECT_EQ(0, std::ssize(mutations.AlertsToFire));
    EXPECT_EQ(0, std::ssize(mutations.NewAllocations));
    EXPECT_EQ(std::ssize(offlineNodes), std::ssize(mutations.ChangedStates[bundleName]->NodeDeallocations));

    for (const auto& [_, deallocation] : mutations.ChangedStates[bundleName]->NodeDeallocations) {
        EXPECT_TRUE(offlineNodes.contains(deallocation->InstanceName));
        EXPECT_EQ(deallocation->Strategy, DeallocationStrategyHulkRequest);
    }

    ApplyChangedStates(&input, mutations);
    mutations = TSchedulerMutations{};
    ScheduleBundles(input, &mutations);

    auto& bundleState = mutations.ChangedStates[bundleName];
    VerifyMultiDCNodeDeallocationRequests(mutations, bundleState, ForEachDataCenter(input, 2));
}

TEST_P(TBundleSchedulerTest, DeallocateOfflineProxies)
{
    const auto OfflineInstanceGracePeriod = TDuration::Minutes(40);
    const auto DeallocateOfflineInstanceAfter = TDuration::Hours(2);
    const std::string bundleName = "bigd";

    auto input = GenerateInputContext(DefaultNodeCount, DefaultCellCount, 5 * GetDataCenterCount());
    auto dataCenters = GetDataCenters(input);

    input.Config->OfflineInstanceGracePeriod = OfflineInstanceGracePeriod;

    THashSet<std::string> offlineProxies;

    for (const auto& dataCenter : dataCenters) {
        // Alive proxies.
        GenerateProxiesForBundle(input, bundleName, 5, false, dataCenter);

        // Offline, long enough to be deallocated.
        for (const auto& proxyName : GenerateProxiesForBundle(input, bundleName, 2, false, dataCenter)) {
            auto& proxyInfo = GetOrCrash(input.RpcProxies, proxyName);
            proxyInfo->Alive.Reset();
            proxyInfo->ModificationTime = TInstant::Now() - DeallocateOfflineInstanceAfter * 2;
            offlineProxies.insert(proxyName);
        }

        // Offline, but not long enough to be deallocated.
        for (const auto& proxyName : GenerateProxiesForBundle(input, bundleName, 2, false, dataCenter)) {
            auto& proxyInfo = GetOrCrash(input.RpcProxies, proxyName);
            proxyInfo->Alive.Reset();
            proxyInfo->ModificationTime = TInstant::Now() - DeallocateOfflineInstanceAfter / 2;
        }
    }

    // The option is not set, so offline proxies are kept.
    TSchedulerMutations mutations;
    ScheduleBundles(input, &mutations);

    EXPECT_EQ(0, std::ssize(mutations.AlertsToFire));
    EXPECT_EQ(0, std::ssize(mutations.NewAllocations));
    EXPECT_EQ(0, std::ssize(mutations.NewDeallocations));
    EXPECT_EQ(0, std::ssize(mutations.ChangedStates[bundleName]->ProxyDeallocations));

    // Setting the option, offline proxies will be deallocated.
    input.DynamicConfig->DeallocateOfflineInstanceAfter = DeallocateOfflineInstanceAfter;

    mutations = TSchedulerMutations{};
    ScheduleBundles(input, &mutations);

    EXPECT_EQ(0, std::ssize(mutations.AlertsToFire));
    EXPECT_EQ(0, std::ssize(mutations.NewAllocations));
    EXPECT_EQ(std::ssize(offlineProxies), std::ssize(mutations.ChangedStates[bundleName]->ProxyDeallocations));

    for (const auto& [_, deallocation] : mutations.ChangedStates[bundleName]->ProxyDeallocations) {
        EXPECT_TRUE(offlineProxies.contains(deallocation->InstanceName));
        EXPECT_EQ(deallocation->Strategy, DeallocationStrategyHulkRequest);
    }

    ApplyChangedStates(&input, mutations);
    mutations = TSchedulerMutations{};
    ScheduleBundles(input, &mutations);

    auto& bundleState = mutations.ChangedStates[bundleName];
    VerifyMultiDCProxyDeallocationRequests(mutations, bundleState, ForEachDataCenter(input, 2));
}

////////////////////////////////////////////////////////////////////////////////

TEST_P(TBundleSchedulerTest, CheckResourceLimits)
{
    const auto OfflineInstanceGracePeriod = TDuration::Minutes(40);
    auto input = GenerateInputContext(5 * GetDataCenterCount());
    auto dataCenters = GetDataCenters(input);

    input.Config->OfflineInstanceGracePeriod = OfflineInstanceGracePeriod;
    auto zoneInfo = input.Zones["default-zone"];
    zoneInfo->SpareTargetConfig->TabletNodeCount = 3;

    for (const auto& dataCenter : dataCenters) {
        GenerateNodesForBundle(input, "bigd", 5, {.SlotCount = 5, .InstanceIndex = 2, .DC = dataCenter});
        GenerateNodesForBundle(input, SpareBundleName, 3, {.DC = dataCenter});
    }

    TSchedulerMutations mutations;
    ScheduleBundles(input, &mutations);

    EXPECT_EQ(0, std::ssize(mutations.AlertsToFire));
    EXPECT_EQ(0, std::ssize(mutations.NewDeallocations));
    EXPECT_EQ(0, std::ssize(mutations.NewAllocations));
    EXPECT_EQ(0, std::ssize(mutations.ChangedStates["bigd"]->NodeAllocations));
    EXPECT_EQ(0, std::ssize(mutations.ChangedTabletStaticMemory));

    auto& bundleInfo = input.Bundles["bigd"];
    bundleInfo->TargetConfig->MemoryLimits->TabletStatic = 10_GB;

    mutations = TSchedulerMutations{};
    ScheduleBundles(input, &mutations);
    EXPECT_EQ(1, std::ssize(mutations.ChangedTabletStaticMemory));
    EXPECT_EQ(50_GBs * GetDataCenterCount(), mutations.ChangedTabletStaticMemory["bigd"]);

    bundleInfo->ResourceLimits->TabletStaticMemory = 50_GB * GetDataCenterCount();
    mutations = TSchedulerMutations{};
    ScheduleBundles(input, &mutations);
    EXPECT_EQ(0, std::ssize(mutations.ChangedTabletStaticMemory));

    bundleInfo->Options->PeerCount = 2;
    mutations = TSchedulerMutations{};
    ScheduleBundles(input, &mutations);
    EXPECT_EQ(1, std::ssize(mutations.ChangedTabletStaticMemory));
    EXPECT_EQ(25_GBs * GetDataCenterCount(), mutations.ChangedTabletStaticMemory["bigd"]);
}

////////////////////////////////////////////////////////////////////////////////

TEST_P(TBundleSchedulerTest, DeallocateAdoptedNodes)
{
    auto input = GenerateInputContext(10 * GetDataCenterCount(), DefaultCellCount);
    auto dataCenters = GetDataCenters(input);

    THashSet<std::string> nodesToRemove;

    for (const auto& dataCenter : dataCenters) {
        auto nodeNames = GenerateNodesForBundle(input, "bigd", 13, {.SetFilterTag = true, .SlotCount = DefaultCellCount, .DC = dataCenter});

        // Mark random nodes as outdated
        auto dcNodesToRemove = GetRandomElements(nodeNames, 3);
        for (auto& nodeName : dcNodesToRemove) {
            nodesToRemove.insert(nodeName);
            auto& nodeInfo = GetOrCrash(input.TabletNodes, nodeName);
            nodeInfo->BundleControllerAnnotations->Resource->Memory *= 2;
            nodeInfo->BundleControllerAnnotations->DeallocationStrategy = DeallocationStrategyReturnToBB;
            EXPECT_TRUE(nodeInfo->BundleControllerAnnotations->Resource->Memory);
            nodeInfo->EnableBundleBalancer = false;
        }
    }

    TSchedulerMutations mutations;
    ScheduleBundles(input, &mutations);

    EXPECT_EQ(0, std::ssize(mutations.AlertsToFire));
    EXPECT_EQ(0, std::ssize(mutations.NewAllocations));
    EXPECT_EQ(0, std::ssize(mutations.NewDeallocations));
    EXPECT_EQ(std::ssize(nodesToRemove), std::ssize(mutations.ChangedStates["bigd"]->NodeDeallocations));

    // Verify that only outdated nodes are picked
    for (const auto& [_, deallocation] : mutations.ChangedStates["bigd"]->NodeDeallocations) {
        EXPECT_TRUE(nodesToRemove.count(deallocation->InstanceName));
        EXPECT_TRUE(!deallocation->InstanceName.empty());
        EXPECT_EQ(deallocation->Strategy, DeallocationStrategyReturnToBB);
    }

    ApplyChangedStates(&input, mutations);
    mutations = TSchedulerMutations{};
    ScheduleBundles(input, &mutations);

    EXPECT_EQ(0, std::ssize(mutations.NewDeallocations));
    EXPECT_EQ(3 * GetDataCenterCount(), std::ssize(mutations.ChangedDecommissionedFlag));

    for (auto& [nodeName, decommissioned] : mutations.ChangedDecommissionedFlag) {
        GetOrCrash(input.TabletNodes, nodeName)->Decommissioned = decommissioned;
        EXPECT_TRUE(decommissioned);
        EXPECT_TRUE(nodesToRemove.count(nodeName));

        SetTabletSlotsState(input, nodeName, PeerStateLeading);
    }

    ApplyChangedStates(&input, mutations);
    mutations = TSchedulerMutations{};
    ScheduleBundles(input, &mutations);

    // Node are decommissioned but tablet slots have to be empty.
    EXPECT_EQ(0, std::ssize(mutations.NewDeallocations));
    EXPECT_EQ(0, std::ssize(mutations.ChangedDecommissionedFlag));

    for (const auto& nodeName : nodesToRemove) {
        SetTabletSlotsState(input, nodeName, TabletSlotStateEmpty);
    }

    ApplyChangedStates(&input, mutations);
    mutations = TSchedulerMutations{};
    ScheduleBundles(input, &mutations);

    // Hulk deallocation requests are not created for BB nodes.
    // auto& bundleState = mutations.ChangedStates["bigd"];
    EXPECT_EQ(0, std::ssize(mutations.NewDeallocations));
    EXPECT_EQ(0, std::ssize(mutations.ChangedDecommissionedFlag));
    EXPECT_EQ(0, std::ssize(mutations.ChangedStates));

    // Check Setting node attributes
    {
        EXPECT_EQ(3 * GetDataCenterCount(), std::ssize(mutations.ChangedNodeAnnotations));
        for (auto& nodeId : nodesToRemove) {
            const auto& annotations = GetOrCrash(mutations.ChangedNodeAnnotations, nodeId);
            EXPECT_TRUE(annotations->YPCluster.empty());
            EXPECT_TRUE(annotations->AllocatedForBundle.empty());
            EXPECT_TRUE(annotations->NannyService.empty());
            EXPECT_FALSE(annotations->Allocated);
            EXPECT_TRUE(annotations->DeallocatedAt);
            EXPECT_TRUE(TInstant::Now() - *annotations->DeallocatedAt < TDuration::Minutes(10));
            EXPECT_EQ(annotations->DeallocationStrategy, DeallocationStrategyReturnToBB);

            input.TabletNodes[nodeId]->BundleControllerAnnotations = annotations;
        }
    }

    mutations = TSchedulerMutations{};
    ScheduleBundles(input, &mutations);

    EXPECT_EQ(3 * GetDataCenterCount(), std::ssize(mutations.ChangedNodeUserTags));
    for (auto& [nodeName, tags] : mutations.ChangedNodeUserTags) {
        EXPECT_EQ(0, std::ssize(tags.Mutation));
        const auto& nodeInfo = GetOrCrash(input.TabletNodes, nodeName);
        nodeInfo->UserTags = tags;
        EXPECT_TRUE(nodesToRemove.count(nodeName));
    }

    mutations = TSchedulerMutations{};
    ScheduleBundles(input, &mutations);

    EXPECT_EQ(3 * GetDataCenterCount(), std::ssize(mutations.ChangedEnableBundleBalancerFlag));
    for (auto& [nodeName, enableBundleBalancer] : mutations.ChangedEnableBundleBalancerFlag) {
        GetOrCrash(input.TabletNodes, nodeName)->EnableBundleBalancer = enableBundleBalancer;
        EXPECT_TRUE(enableBundleBalancer);
    }

    // Finally!
    mutations = TSchedulerMutations{};
    ScheduleBundles(input, &mutations);
    EXPECT_EQ(0, std::ssize(mutations.ChangedEnableBundleBalancerFlag));
    EXPECT_EQ(3 * GetDataCenterCount(), std::ssize(mutations.ChangedDecommissionedFlag));
    for (auto& [nodeName, decommissioned] : mutations.ChangedDecommissionedFlag) {
        EXPECT_FALSE(decommissioned);
        EXPECT_TRUE(nodesToRemove.count(nodeName));
    }

    EXPECT_EQ(1, std::ssize(mutations.ChangedStates));
    EXPECT_EQ(0, std::ssize(mutations.ChangedStates["bigd"]->NodeDeallocations));
}

TEST_P(TBundleSchedulerTest, DontRemoveTabletNodeCypressNodesFromBB)
{
    auto input = GenerateInputContext(DefaultNodeCount, DefaultCellCount, 10 * GetDataCenterCount());
    auto dataCenters = GetDataCenters(input);

    for (const auto& dataCenter : dataCenters) {
        auto nodeNames = GenerateNodesForBundle(input, "bigd", 13, {.DC = dataCenter});
        const auto DateInThePast = TInstant::Now() - TDuration::Days(30);

        auto nodesToRemove = GetRandomElements(nodeNames, 3);
        for (auto& nodeName : nodesToRemove) {
            auto& nodeInfo = GetOrCrash(input.TabletNodes, nodeName);
            nodeInfo->BundleControllerAnnotations->Allocated = false;
            nodeInfo->BundleControllerAnnotations->DeallocationStrategy = DeallocationStrategyReturnToBB;
            nodeInfo->BundleControllerAnnotations->DeallocatedAt = DateInThePast;
        }
    }

    TSchedulerMutations mutations;
    ScheduleBundles(input, &mutations);

    EXPECT_EQ(0, std::ssize(mutations.AlertsToFire));
    EXPECT_EQ(0, std::ssize(mutations.ProxiesToCleanup));
    EXPECT_EQ(0, std::ssize(mutations.NodesToCleanup));
}

////////////////////////////////////////////////////////////////////////////////

TEST_P(TBundleSchedulerTest, CreateNewCellsCreationMultiPeer)
{
    auto input = GenerateInputContext(2 * GetDataCenterCount(), 5);
    auto dataCenters = GetDataCenters(input);
    TSchedulerMutations mutations;

    for (const auto& dataCenter : dataCenters) {
        GenerateNodesForBundle(input, "bigd", 2, {.DC = dataCenter});
    }

    GenerateTabletCellsForBundle(input, "bigd", 3 * GetActiveDataCenterCount());
    const auto& bundleInfo = input.Bundles["bigd"];
    bundleInfo->Options->PeerCount = 2;

    ScheduleBundles(input, &mutations);

    EXPECT_EQ(0, std::ssize(mutations.AlertsToFire));
    EXPECT_EQ(0, std::ssize(mutations.NewAllocations));
    EXPECT_EQ(0, std::ssize(mutations.NewDeallocations));
    EXPECT_EQ(0, std::ssize(mutations.CellsToRemove));
    EXPECT_EQ(1, std::ssize(mutations.CellsToCreate));

    EXPECT_EQ(2 * GetActiveDataCenterCount(), mutations.CellsToCreate.at("bigd"));
}

TEST_P(TBundleSchedulerTest, CreateNewCellsNoRemoveNoCreateMultiPeer)
{
    auto input = GenerateInputContext(2 * GetDataCenterCount(), 5);
    auto dataCenters = GetDataCenters(input);
    TSchedulerMutations mutations;

    for (const auto& dataCenter : dataCenters) {
        GenerateNodesForBundle(input, "bigd", 2, {.DC = dataCenter});
    }

    GenerateTabletCellsForBundle(input, "bigd", 5 * GetActiveDataCenterCount());
    const auto& bundleInfo = input.Bundles["bigd"];
    bundleInfo->Options->PeerCount = 2;

    ScheduleBundles(input, &mutations);

    EXPECT_EQ(0, std::ssize(mutations.AlertsToFire));
    EXPECT_EQ(0, std::ssize(mutations.NewAllocations));
    EXPECT_EQ(0, std::ssize(mutations.NewDeallocations));
    EXPECT_EQ(0, std::ssize(mutations.CellsToCreate));
    EXPECT_EQ(0, std::ssize(mutations.CellsToRemove));
}

TEST_P(TBundleSchedulerTest, CreateNewCellsRemoveMultiPeer)
{
    auto input = GenerateInputContext(2 * GetDataCenterCount(), 5);
    auto dataCenters = GetDataCenters(input);
    TSchedulerMutations mutations;

    for (const auto& dataCenter : dataCenters) {
        GenerateNodesForBundle(input, "bigd", 2, {.DC = dataCenter});
    }

    GenerateTabletCellsForBundle(input, "bigd", 5 * GetActiveDataCenterCount() + 3);
    const auto& bundleInfo = input.Bundles["bigd"];
    bundleInfo->Options->PeerCount = 2;

    ScheduleBundles(input, &mutations);

    EXPECT_EQ(0, std::ssize(mutations.AlertsToFire));
    EXPECT_EQ(0, std::ssize(mutations.NewAllocations));
    EXPECT_EQ(0, std::ssize(mutations.NewDeallocations));
    EXPECT_EQ(0, std::ssize(mutations.CellsToCreate));
    EXPECT_EQ(3, std::ssize(mutations.CellsToRemove));
}

TEST_P(TBundleSchedulerTest, DoNotAllocateNodesWithMaintenanceRequests)
{
    if (GetDataCenterCount() != 1) {
        GTEST_SKIP_("This feature is for 1-DC clusters only");
    }
    auto input = GenerateInputContext(DefaultNodeCount, 5, 2 * GetDataCenterCount());
    GenerateNodesForBundle(input, SpareBundleName, DefaultNodeCount, {.SlotCount = 5,});
    GenerateProxiesForBundle(input, SpareBundleName, 2 * GetDataCenterCount());

    GenerateNodeAllocationsForBundle(input, "bigd", 1);
    GenerateProxyAllocationsForBundle(input, "bigd", 1);

    input.Bundles["bigd"]->EnableInstanceAllocation = true;
    input.Bundles["bigd"]->EnableRpcProxyManagement = true;
    input.Bundles["bigd"]->EnableNodeTagFilterManagement = true;

    input.Config->HasInstanceAllocatorService = false;

    for (const auto& [nodeName, nodeInfo] : input.TabletNodes) {
        nodeInfo->CmsMaintenanceRequests["tab_request_id"] = New<TCmsMaintenanceRequest>();
    }
    for (const auto& [proxyName, proxyInfo] : input.RpcProxies) {
        proxyInfo->CmsMaintenanceRequests["rpc_request_id"] = New<TCmsMaintenanceRequest>();
    }

    TSchedulerMutations mutations;
    ScheduleBundles(input, &mutations);

    EXPECT_EQ(std::ssize(GetOrCrash(GetOrCrash(input.ZoneToSpareNodes, "default-zone"), "default").ScheduledForMaintenance), DefaultNodeCount);

    EXPECT_EQ(2, std::ssize(mutations.AlertsToFire));
    for (const auto& alert : mutations.AlertsToFire) {
        EXPECT_EQ(alert.Id, "no_spare_instances_available");
    }
}

////////////////////////////////////////////////////////////////////////////////

class TProxyRoleManagementTest
    : public TBundleSchedulerTest
{ };

////////////////////////////////////////////////////////////////////////////////

TEST_P(TProxyRoleManagementTest, BundleProxyRolesAssigned)
{
    auto input = GenerateInputContext(DefaultNodeCount, DefaultCellCount, 2 * GetDataCenterCount());
    input.Bundles["bigd"]->EnableRpcProxyManagement = true;
    auto dataCenters = GetDataCenters(input);

    for (const auto& dataCenter : dataCenters) {
        GenerateProxiesForBundle(input, "bigd", 2, false, dataCenter);
    }

    TSchedulerMutations mutations;
    ScheduleBundles(input, &mutations);

    CheckEmptyAlerts(mutations);

    EXPECT_EQ(2 * GetDataCenterCount(), std::ssize(mutations.ChangedProxyRole));

    THashMap<std::string, THashSet<std::string>> roleToProxies;
    for (const auto& [proxyName, role] : mutations.ChangedProxyRole) {
        roleToProxies[role.Mutation].insert(proxyName);
        input.RpcProxies[proxyName]->Role = role;
    }

    EXPECT_EQ(2 * GetActiveDataCenterCount(), std::ssize(roleToProxies["bigd"]));
    EXPECT_EQ(2 * GetRedundantDataCenterCount(), std::ssize(roleToProxies[GetReleasedProxyRole("bigd")]));

    mutations = TSchedulerMutations{};
    ScheduleBundles(input, &mutations);

    CheckEmptyAlerts(mutations);

    EXPECT_EQ(0, std::ssize(mutations.ChangedDecommissionedFlag));
    EXPECT_EQ(0, std::ssize(mutations.ChangedProxyRole));
}

TEST_P(TProxyRoleManagementTest, CustomRedundantDataCenterCount)
{
    if (GetDataCenterCount() == 1) {
        return;
    }

    auto input = GenerateInputContext(DefaultNodeCount, DefaultCellCount, 2 * GetDataCenterCount());
    input.Bundles["bigd"]->EnableRpcProxyManagement = true;
    input.Bundles["bigd"]->TargetConfig->RedundantRpcProxyDataCenterCount = 0;
    auto dataCenters = GetDataCenters(input);

    for (const auto& dataCenter : dataCenters) {
        GenerateProxiesForBundle(input, "bigd", 2, false, dataCenter);
    }

    TSchedulerMutations mutations;
    ScheduleBundles(input, &mutations);

    CheckEmptyAlerts(mutations);

    EXPECT_EQ(2 * GetDataCenterCount(), std::ssize(mutations.ChangedProxyRole));

    THashMap<std::string, THashSet<std::string>> roleToProxies;
    for (const auto& [proxyName, role] : mutations.ChangedProxyRole) {
        roleToProxies[role.Mutation].insert(proxyName);
        input.RpcProxies[proxyName]->Role = role;
    }

    EXPECT_EQ(2 * GetDataCenterCount(), std::ssize(roleToProxies["bigd"]));
    EXPECT_EQ(0, std::ssize(roleToProxies[GetReleasedProxyRole("bigd")]));

    // New round: set redundant_rpc_proxy_data_center_count to 1.
    input.Bundles["bigd"]->TargetConfig->RedundantRpcProxyDataCenterCount = 1;
    mutations = TSchedulerMutations{};
    ScheduleBundles(input, &mutations);

    roleToProxies.clear();
    for (const auto& [proxyName, role] : mutations.ChangedProxyRole) {
        roleToProxies[role.Mutation].insert(proxyName);
        input.RpcProxies[proxyName]->Role = role;
    }

    EXPECT_EQ(0, std::ssize(roleToProxies["bigd"]));
    EXPECT_EQ(2 * GetRedundantDataCenterCount(), std::ssize(roleToProxies[GetReleasedProxyRole("bigd")]));

    EXPECT_EQ(0, std::ssize(mutations.ChangedDecommissionedFlag));

    CheckEmptyAlerts(mutations);

    // New round: set redundant_rpc_proxy_data_center_count to 3 and expect alerts.
    input.Bundles["bigd"]->TargetConfig->RedundantRpcProxyDataCenterCount = 3;
    mutations = TSchedulerMutations{};
    ScheduleBundles(input, &mutations);

    EXPECT_EQ(ssize(mutations.AlertsToFire), 1);
    EXPECT_EQ(mutations.AlertsToFire.front().Id, "invalid_bundle_config");
    EXPECT_EQ(0, std::ssize(mutations.ChangedDecommissionedFlag));
    EXPECT_EQ(0, std::ssize(mutations.ChangedProxyRole));
}

TEST_P(TProxyRoleManagementTest, BundleProxyCustomRolesAssigned)
{
    auto input = GenerateInputContext(DefaultNodeCount, DefaultCellCount, 2 * GetDataCenterCount());
    input.Bundles["bigd"]->EnableRpcProxyManagement = true;
    input.Bundles["bigd"]->RpcProxyRole = "custom-role";
    auto dataCenters = GetDataCenters(input);

    for (const auto& dataCenter : dataCenters) {
        GenerateProxiesForBundle(input, "bigd", 2, false, dataCenter);
    }

    TSchedulerMutations mutations;
    ScheduleBundles(input, &mutations);

    CheckEmptyAlerts(mutations);

    EXPECT_EQ(2 * GetDataCenterCount(), std::ssize(mutations.ChangedProxyRole));

    THashMap<std::string, THashSet<std::string>> roleToProxies;
    for (const auto& [proxyName, role] : mutations.ChangedProxyRole) {
        roleToProxies[role.Mutation].insert(proxyName);
        input.RpcProxies[proxyName]->Role = role;
    }

    EXPECT_EQ(2 * GetActiveDataCenterCount(), std::ssize(roleToProxies["custom-role"]));
    EXPECT_EQ(2 * GetRedundantDataCenterCount(), std::ssize(roleToProxies[GetReleasedProxyRole("custom-role")]));

    mutations = TSchedulerMutations{};
    ScheduleBundles(input, &mutations);

    CheckEmptyAlerts(mutations);

    EXPECT_EQ(0, std::ssize(mutations.ChangedDecommissionedFlag));
    EXPECT_EQ(0, std::ssize(mutations.ChangedProxyRole));
}

TEST_P(TProxyRoleManagementTest, BundleProxyBanned)
{
    auto input = GenerateInputContext(DefaultNodeCount, DefaultCellCount, 3 * GetDataCenterCount());
    input.Bundles["bigd"]->EnableRpcProxyManagement = true;
    auto dataCenters = GetDataCenters(input);

    THashSet<std::string> bundleProxies;
    int dcIndex = 0;
    for (const auto& dataCenter : dataCenters) {
        auto customRole = ++dcIndex > GetActiveDataCenterCount() ? GetReleasedProxyRole("bigd") : std::string("bigd");
        auto dcProxies = GenerateProxiesForBundle(input, "bigd", 3, true, dataCenter, customRole);
        if (dcIndex <= GetActiveDataCenterCount()) {
            bundleProxies.insert(dcProxies.begin(), dcProxies.end());
        }
    }

    // Generate Spare proxies
    auto zoneInfo = input.Zones["default-zone"];
    zoneInfo->SpareTargetConfig->RpcProxyCount = 3 * GetDataCenterCount();

    THashSet<std::string> spareProxies;
    for (const auto& dataCenter : dataCenters) {
        auto dcProxies = GenerateProxiesForBundle(input, SpareBundleName, 3, false, dataCenter);
        spareProxies.insert(dcProxies.begin(), dcProxies.end());
    }

    TSchedulerMutations mutations;
    ScheduleBundles(input, &mutations);

    CheckEmptyAlerts(mutations);
    EXPECT_EQ(0, std::ssize(mutations.ChangedProxyRole));
    EXPECT_EQ(0, std::ssize(mutations.RemovedProxyRole));
    EXPECT_EQ(0, std::ssize(mutations.NewAllocations));

    // Ban bundle proxy
    {
        auto& proxy = GetOrCrash(input.RpcProxies, *bundleProxies.begin());
        proxy->Banned = true;
    }

    mutations = TSchedulerMutations{};
    ScheduleBundles(input, &mutations);

    CheckEmptyAlerts(mutations);
    EXPECT_EQ(1, std::ssize(mutations.ChangedProxyRole));
    EXPECT_EQ(1, std::ssize(mutations.NewAllocations));

    for (auto& [proxyName, role] : mutations.ChangedProxyRole) {
        EXPECT_EQ(role, "bigd");
        EXPECT_TRUE(spareProxies.find(proxyName) != spareProxies.end());
    }
}

TEST_P(TProxyRoleManagementTest, BundleProxyRolesWithSpare)
{
    auto input = GenerateInputContext(DefaultNodeCount, DefaultCellCount, 3 * GetDataCenterCount());
    input.Bundles["bigd"]->EnableRpcProxyManagement = true;
    auto dataCenters = GetDataCenters(input);

    THashSet<std::string> bundleProxies;
    int dcIndex = 0;
    for (const auto& dataCenter : dataCenters) {
        auto customRole = ++dcIndex > GetActiveDataCenterCount() ? GetReleasedProxyRole("bigd") : std::string("bigd");
        auto dcProxies = GenerateProxiesForBundle(input, "bigd", 1, true, dataCenter, customRole);
        if (dcIndex <= GetActiveDataCenterCount()) {
            bundleProxies.insert(dcProxies.begin(), dcProxies.end());
        }
    }

    // Generate Spare proxies
    auto zoneInfo = input.Zones["default-zone"];
    zoneInfo->SpareTargetConfig->RpcProxyCount = 3 * GetDataCenterCount();
    THashSet<std::string> spareProxies;
    for (const auto& dataCenter : dataCenters) {
        auto dcProxies = GenerateProxiesForBundle(input, SpareBundleName, 3, false, dataCenter);
        spareProxies.insert(dcProxies.begin(), dcProxies.end());
    }

    TSchedulerMutations mutations;
    ScheduleBundles(input, &mutations);

    CheckEmptyAlerts(mutations);
    EXPECT_EQ(2 * GetActiveDataCenterCount(), std::ssize(mutations.ChangedProxyRole));

    THashSet<std::string> usedSpare;

    for (auto& [proxyName, role] : mutations.ChangedProxyRole) {
        EXPECT_EQ(role, "bigd");
        EXPECT_TRUE(spareProxies.find(proxyName) != spareProxies.end());

        usedSpare.insert(proxyName);
        input.RpcProxies[proxyName]->Role = role;
    }

    EXPECT_EQ(2 * GetActiveDataCenterCount(), std::ssize(usedSpare));

    mutations = TSchedulerMutations{};
    ScheduleBundles(input, &mutations);

    CheckEmptyAlerts(mutations);
    EXPECT_EQ(0, std::ssize(mutations.ChangedProxyRole));

    // Add new proxies to bundle
    dcIndex = 0;
    for (const auto& dataCenter : dataCenters) {
        auto customRole = ++dcIndex > GetActiveDataCenterCount() ? GetReleasedProxyRole("bigd") : std::string("bigd");
        GenerateProxiesForBundle(input, "bigd", 1, true, dataCenter, customRole);
    }

    mutations = TSchedulerMutations{};
    ScheduleBundles(input, &mutations);

    CheckEmptyAlerts(mutations);

    for (const auto& [proxyName, role] : mutations.ChangedProxyRole) {
        EXPECT_TRUE(usedSpare.count(proxyName) != 0);
        input.RpcProxies[proxyName]->Role = role;
    }
    EXPECT_EQ(GetActiveDataCenterCount(), std::ssize(mutations.RemovedProxyRole));

    // Check no more changes
    mutations = TSchedulerMutations{};
    ScheduleBundles(input, &mutations);

    CheckEmptyAlerts(mutations);
    EXPECT_EQ(0, std::ssize(mutations.ChangedProxyRole));
}

TEST_P(TProxyRoleManagementTest, BundleProxyRolesWentOffline)
{
    const auto OfflineInstanceGracePeriod = TDuration::Minutes(40);

    auto input = GenerateInputContext(DefaultNodeCount, DefaultCellCount, 2 * GetDataCenterCount());
    input.Bundles["bigd"]->EnableRpcProxyManagement = true;
    input.Config->OfflineInstanceGracePeriod = OfflineInstanceGracePeriod;
    auto dataCenters = GetDataCenters(input);

    THashSet<std::string> bundleProxies;
    int dcIndex = 0;
    for (const auto& dataCenter : dataCenters) {
        auto customRole = ++dcIndex > GetActiveDataCenterCount() ? GetReleasedProxyRole("bigd") : std::string("bigd");
        auto dcProxies = GenerateProxiesForBundle(input, "bigd", 2, true, dataCenter, customRole);
        if (dcIndex <= GetActiveDataCenterCount()) {
            bundleProxies.insert(dcProxies.begin(), dcProxies.end());
        }
    }

    // Generate Spare proxies
    auto zoneInfo = input.Zones["default-zone"];
    zoneInfo->SpareTargetConfig->RpcProxyCount = 3 * GetDataCenterCount();
    THashSet<std::string> spareProxies;
    for (const auto& dataCenter : dataCenters) {
        auto dcProxies = GenerateProxiesForBundle(input, SpareBundleName, 3, false, dataCenter);
        spareProxies.insert(dcProxies.begin(), dcProxies.end());
    }

    TSchedulerMutations mutations;
    ScheduleBundles(input, &mutations);

    CheckEmptyAlerts(mutations);
    EXPECT_EQ(0, std::ssize(mutations.ChangedProxyRole));

    for (const auto& proxyName : bundleProxies) {
        auto& proxyInfo = GetOrCrash(input.RpcProxies, proxyName);
        proxyInfo->ModificationTime = TInstant::Now() - OfflineInstanceGracePeriod / 2;
        proxyInfo->Alive.Reset();
    }

    mutations = TSchedulerMutations{};
    ScheduleBundles(input, &mutations);

    CheckEmptyAlerts(mutations);
    EXPECT_EQ(2 * GetActiveDataCenterCount(), std::ssize(mutations.ChangedProxyRole));
}

TEST_P(TProxyRoleManagementTest, BundleProxyCustomRolesWithSpare)
{
    auto input = GenerateInputContext(DefaultNodeCount, DefaultCellCount, 3 * GetDataCenterCount());
    input.Bundles["bigd"]->EnableRpcProxyManagement = true;
    input.Bundles["bigd"]->RpcProxyRole = "custom-role";
    auto dataCenters = GetDataCenters(input);

    THashSet<std::string> bundleProxies;
    int dcIndex = 0;
    for (const auto& dataCenter : dataCenters) {
        auto customRole = ++dcIndex > GetActiveDataCenterCount() ? GetReleasedProxyRole("custom-role") : std::string("custom-role");
        auto dcProxies = GenerateProxiesForBundle(input, "bigd", 1, true, dataCenter, customRole);
        if (dcIndex <= GetActiveDataCenterCount()) {
            bundleProxies.insert(dcProxies.begin(), dcProxies.end());
        }
    }

    // Generate Spare proxies
    auto zoneInfo = input.Zones["default-zone"];
    zoneInfo->SpareTargetConfig->RpcProxyCount = 3 * GetDataCenterCount();
    THashSet<std::string> spareProxies;
    for (const auto& dataCenter : dataCenters) {
        auto dcProxies = GenerateProxiesForBundle(input, SpareBundleName, 3, false, dataCenter);
        spareProxies.insert(dcProxies.begin(), dcProxies.end());
    }

    TSchedulerMutations mutations;
    ScheduleBundles(input, &mutations);

    CheckEmptyAlerts(mutations);
    EXPECT_EQ(2 * GetActiveDataCenterCount(), std::ssize(mutations.ChangedProxyRole));

    THashSet<std::string> usedSpare;

    for (auto& [proxyName, role] : mutations.ChangedProxyRole) {
        EXPECT_EQ(role, "custom-role");
        EXPECT_TRUE(spareProxies.find(proxyName) != spareProxies.end());

        usedSpare.insert(proxyName);
        input.RpcProxies[proxyName]->Role = role;
    }

    EXPECT_EQ(2 * GetActiveDataCenterCount(), std::ssize(usedSpare));

    mutations = TSchedulerMutations{};
    ScheduleBundles(input, &mutations);

    CheckEmptyAlerts(mutations);
    EXPECT_EQ(0, std::ssize(mutations.ChangedProxyRole));

    // Add new proxies to bundle
    dcIndex = 0;
    for (const auto& dataCenter : dataCenters) {
        auto customRole = ++dcIndex > GetActiveDataCenterCount() ? GetReleasedProxyRole("custom-role") : std::string("custom-role");
        auto dcProxies = GenerateProxiesForBundle(input, "bigd", 1, true, dataCenter, customRole);
    }

    mutations = TSchedulerMutations{};
    ScheduleBundles(input, &mutations);

    CheckEmptyAlerts(mutations);

    EXPECT_EQ(0, std::ssize(mutations.ChangedProxyRole));
    EXPECT_EQ(GetActiveDataCenterCount(), std::ssize(mutations.RemovedProxyRole));

    // Check no more changes
    mutations = TSchedulerMutations{};
    ScheduleBundles(input, &mutations);

    CheckEmptyAlerts(mutations);
    EXPECT_EQ(0, std::ssize(mutations.ChangedProxyRole));
}

TEST_P(TProxyRoleManagementTest, FreeSpareProxiesExhausted)
{
    auto input = GenerateInputContext(DefaultNodeCount, DefaultCellCount, 4 * GetDataCenterCount());
    input.Bundles["bigd"]->EnableRpcProxyManagement = true;
    auto dataCenters = GetDataCenters(input);

    // Generate Spare proxies
    auto zoneInfo = input.Zones["default-zone"];
    zoneInfo->SpareTargetConfig->RpcProxyCount = 3 * GetDataCenterCount();

    THashSet<std::string> spareProxies;
    for (const auto& dataCenter : dataCenters) {
        auto dcProxies = GenerateProxiesForBundle(input, SpareBundleName, 3, false, dataCenter);
        spareProxies.insert(dcProxies.begin(), dcProxies.end());
    }

    TSchedulerMutations mutations;
    ScheduleBundles(input, &mutations);

    CheckEmptyAlerts(mutations);

    EXPECT_EQ(3 * GetActiveDataCenterCount(), std::ssize(mutations.ChangedProxyRole));

    for (const auto& [proxyName, role] : mutations.ChangedProxyRole) {
        ASSERT_EQ(role, "bigd");
        input.RpcProxies[proxyName]->Role = role;
    }

    mutations = TSchedulerMutations{};
    ScheduleBundles(input, &mutations);

    EXPECT_EQ(GetActiveDataCenterCount(), std::ssize(mutations.AlertsToFire));
    for (const auto& alert : mutations.AlertsToFire) {
        EXPECT_EQ(alert.Id, "no_free_spare_proxies");
    }
}

////////////////////////////////////////////////////////////////////////////////

TEST_P(TNodeTagsFilterManagerTest, BundleWithNoTagFilter)
{
    auto input = GenerateInputContext(2 * GetDataCenterCount(), 5);
    auto dataCenters = GetDataCenters(input);

    input.Bundles["bigd"]->EnableNodeTagFilterManagement = true;
    input.Bundles["bigd"]->NodeTagFilter = {};

    for (const std::string& dataCenter : dataCenters) {
        GenerateNodesForBundle(input, "bigd", 2, {.DC = dataCenter});
    }

    GenerateTabletCellsForBundle(input, "bigd", 10 * GetActiveDataCenterCount());

    TSchedulerMutations mutations;
    ScheduleBundles(input, &mutations);

    EXPECT_EQ(1, std::ssize(mutations.ChangedNodeTagFilters));
    EXPECT_EQ(mutations.ChangedNodeTagFilters["bigd"], "default-zone/bigd");
}

TEST_P(TNodeTagsFilterManagerTest, BundleWithNoTagFilterIgnoreEmptyAreas)
{
    auto input = GenerateInputContext(2 * GetDataCenterCount(), 5);
    auto dataCenters = GetDataCenters(input);

    input.Bundles["bigd"]->EnableNodeTagFilterManagement = true;
    input.Bundles["bigd"]->NodeTagFilter = {};
    input.Bundles["bigd"]->Areas.clear();

    for (const std::string& dataCenter : dataCenters) {
        GenerateNodesForBundle(input, "bigd", 2, {.DC = dataCenter});
    }

    TSchedulerMutations mutations;
    ScheduleBundles(input, &mutations);

    EXPECT_EQ(0, std::ssize(mutations.ChangedNodeTagFilters));
}


TEST_P(TNodeTagsFilterManagerTest, DrillsMode)
{
    const int SlotCount = 10;
    auto input = GenerateInputContext(2 * GetDataCenterCount(), SlotCount);
    auto dataCenters = GetDataCenters(input);

    auto& bundleInfo = input.Bundles["bigd"];
    bundleInfo->EnableNodeTagFilterManagement = true;
    auto bundleNodeTagFilter = bundleInfo->NodeTagFilter;
    bundleInfo->TargetConfig->MemoryLimits->TabletStatic = 212212;

    auto zoneInfo = input.Zones["default-zone"];
    zoneInfo->SpareTargetConfig->TabletNodeCount = 3 * GetDataCenterCount();

    int dataCenterIndex = 0;
    for (const std::string& dataCenter : dataCenters) {
        bool setNodeTagFilter = ++dataCenterIndex <= GetActiveDataCenterCount();
        GenerateNodesForBundle(input, "bigd", 2, {.SetFilterTag = setNodeTagFilter, .SlotCount = SlotCount, .DC = dataCenter});
        GenerateNodesForBundle(input, SpareBundleName, 3, {.SetFilterTag = false, .SlotCount = 15, .DC = dataCenter});
    }

    GenerateTabletCellsForBundle(input, "bigd", SlotCount * GetActiveDataCenterCount());

    TSchedulerMutations mutations;
    ScheduleBundles(input, &mutations);

    CheckEmptyAlerts(mutations);
    EXPECT_EQ(0, std::ssize(mutations.ChangedStates["bigd"]->BundleNodeReleasements));
    EXPECT_EQ(0, std::ssize(mutations.ChangedStates["bigd"]->SpareNodeReleasements));
    EXPECT_EQ(0, std::ssize(mutations.ChangedStates["bigd"]->SpareNodeAssignments));
    EXPECT_EQ(0, std::ssize(mutations.ChangedDecommissionedFlag));
    EXPECT_EQ(0, std::ssize(mutations.ChangedNodeUserTags));
    EXPECT_EQ(0, std::ssize(mutations.ChangedStates.at("bigd")->BundleNodeAssignments));
    EXPECT_EQ(0, std::ssize(mutations.NewAllocations));
    EXPECT_EQ(0, std::ssize(mutations.NewDeallocations));
    EXPECT_EQ(0, std::ssize(mutations.ChangedNodeTagFilters));

    bundleInfo->TargetConfig->EnableDrillsMode = true;

    mutations = TSchedulerMutations{};
    ScheduleBundles(input, &mutations);

    EXPECT_EQ(0, std::ssize(mutations.ChangedNodeTagFilters));
    EXPECT_EQ(1, std::ssize(mutations.AlertsToFire));
    EXPECT_EQ(mutations.AlertsToFire.front().Id, "bundle_has_drills_mode_enabled");
    EXPECT_TRUE(mutations.ChangedStates["bigd"]->DrillsMode->TurningOn);
    ApplyChangedStates(&input, mutations);

    mutations = TSchedulerMutations{};
    ScheduleBundles(input, &mutations);
    EXPECT_EQ(1, std::ssize(mutations.ChangedMuteTabletCellsCheck));
    EXPECT_EQ(1, std::ssize(mutations.ChangedMuteTabletCellSnapshotsCheck));
    EXPECT_EQ(0, std::ssize(mutations.ChangedNodeTagFilters));

    EXPECT_TRUE(mutations.ChangedMuteTabletCellsCheck["bigd"]);
    EXPECT_TRUE(mutations.ChangedMuteTabletCellSnapshotsCheck["bigd"]);

    bundleInfo->MuteTabletCellsCheck = true;
    bundleInfo->MuteTabletCellSnapshotsCheck = true;
    mutations = TSchedulerMutations{};
    ScheduleBundles(input, &mutations);

    EXPECT_EQ(0, std::ssize(mutations.ChangedMuteTabletCellsCheck));
    EXPECT_EQ(0, std::ssize(mutations.ChangedMuteTabletCellSnapshotsCheck));
    EXPECT_EQ(1, std::ssize(mutations.ChangedNodeTagFilters));
    EXPECT_NE(bundleNodeTagFilter, mutations.ChangedNodeTagFilters.at("bigd"));

    bundleInfo->NodeTagFilter = mutations.ChangedNodeTagFilters.at("bigd");

    mutations = TSchedulerMutations{};
    ScheduleBundles(input, &mutations);
    EXPECT_EQ(0, std::ssize(mutations.ChangedMuteTabletCellsCheck));
    EXPECT_EQ(0, std::ssize(mutations.ChangedMuteTabletCellSnapshotsCheck));
    EXPECT_EQ(0, std::ssize(mutations.ChangedNodeTagFilters));
    ApplyChangedStates(&input, mutations);

    mutations = TSchedulerMutations{};
    ScheduleBundles(input, &mutations);
    EXPECT_EQ(0, std::ssize(mutations.ChangedNodeTagFilters));

    ApplyChangedStates(&input, mutations);
    mutations = TSchedulerMutations{};
    ScheduleBundles(input, &mutations);
    EXPECT_EQ(0, std::ssize(mutations.ChangedMuteTabletCellsCheck));
    EXPECT_EQ(0, std::ssize(mutations.ChangedMuteTabletCellSnapshotsCheck));
    EXPECT_EQ(0, std::ssize(mutations.ChangedNodeTagFilters));
    EXPECT_EQ(0, std::ssize(mutations.ChangedNodeUserTags));
    EXPECT_FALSE(input.BundleStates["bigd"]->DrillsMode->TurningOn);

    bundleInfo->TargetConfig->EnableDrillsMode = false;
    mutations = TSchedulerMutations{};
    ScheduleBundles(input, &mutations);
    EXPECT_TRUE(mutations.ChangedStates["bigd"]->DrillsMode->TurningOff);
    ApplyChangedStates(&input, mutations);

    mutations = TSchedulerMutations{};
    ScheduleBundles(input, &mutations);
    EXPECT_EQ(1, std::ssize(mutations.ChangedNodeTagFilters));
    EXPECT_EQ(bundleNodeTagFilter, mutations.ChangedNodeTagFilters.at("bigd"));
    bundleInfo->NodeTagFilter = mutations.ChangedNodeTagFilters.at("bigd");
    ApplyChangedStates(&input, mutations);

    mutations = TSchedulerMutations{};
    ScheduleBundles(input, &mutations);
    ApplyChangedStates(&input, mutations);
    EXPECT_EQ(0, std::ssize(mutations.ChangedMuteTabletCellsCheck));
    EXPECT_EQ(0, std::ssize(mutations.ChangedMuteTabletCellSnapshotsCheck));
    EXPECT_EQ(0, std::ssize(mutations.ChangedNodeTagFilters));
    EXPECT_EQ(0, std::ssize(mutations.ChangedNodeUserTags));
    EXPECT_TRUE(input.BundleStates["bigd"]->DrillsMode->TurningOff);

    mutations = TSchedulerMutations{};
    ScheduleBundles(input, &mutations);
    ApplyChangedStates(&input, mutations);
    EXPECT_EQ(0, std::ssize(mutations.ChangedMuteTabletCellsCheck));
    EXPECT_EQ(0, std::ssize(mutations.ChangedMuteTabletCellSnapshotsCheck));
    EXPECT_EQ(0, std::ssize(mutations.ChangedNodeTagFilters));
    EXPECT_EQ(0, std::ssize(mutations.ChangedNodeUserTags));
    EXPECT_TRUE(input.BundleStates["bigd"]->DrillsMode->TurningOff);

    input.BundleStates["bigd"]->DrillsMode->TurningOff->CreationTime -= TDuration::Hours(2);
    mutations = TSchedulerMutations{};
    ScheduleBundles(input, &mutations);
    ApplyChangedStates(&input, mutations);
    EXPECT_EQ(1, std::ssize(mutations.ChangedMuteTabletCellsCheck));
    EXPECT_EQ(1, std::ssize(mutations.ChangedMuteTabletCellSnapshotsCheck));
    EXPECT_EQ(0, std::ssize(mutations.ChangedNodeTagFilters));
    EXPECT_EQ(0, std::ssize(mutations.ChangedNodeUserTags));

    bundleInfo->MuteTabletCellsCheck = false;
    bundleInfo->MuteTabletCellSnapshotsCheck = false;

    mutations = TSchedulerMutations{};
    ScheduleBundles(input, &mutations);
    ApplyChangedStates(&input, mutations);
    EXPECT_EQ(0, std::ssize(mutations.ChangedMuteTabletCellsCheck));
    EXPECT_EQ(0, std::ssize(mutations.ChangedMuteTabletCellSnapshotsCheck));
    EXPECT_EQ(0, std::ssize(mutations.ChangedNodeTagFilters));
    EXPECT_EQ(0, std::ssize(mutations.ChangedNodeUserTags));
    EXPECT_FALSE(input.BundleStates["bigd"]->DrillsMode->TurningOff);
    EXPECT_FALSE(input.BundleStates["bigd"]->DrillsMode->TurningOn);
}

TEST_P(TNodeTagsFilterManagerTest, BundlesWithHotfixEnabled)
{
    auto input = GenerateInputContext(2 * GetDataCenterCount(), 5);
    auto dataCenters = GetDataCenters(input);

    input.Bundles["bigd"]->BundleHotfix = true;

    TSchedulerMutations mutations;
    ScheduleBundles(input, &mutations);

    EXPECT_EQ(1, std::ssize(mutations.AlertsToFire));
    EXPECT_EQ(mutations.AlertsToFire.front().Id, "hotfix_mode_is_enabled");
}

TEST_P(TNodeTagsFilterManagerTest, DrillsModeOffToOn)
{
    const int SlotCount = 10;
    auto input = GenerateInputContext(2 * GetDataCenterCount(), SlotCount);
    auto dataCenters = GetDataCenters(input);

    auto& bundleInfo = input.Bundles["bigd"];
    bundleInfo->EnableNodeTagFilterManagement = true;
    auto bundleNodeTagFilter = bundleInfo->NodeTagFilter;
    bundleInfo->TargetConfig->MemoryLimits->TabletStatic = 212212;

    auto zoneInfo = input.Zones["default-zone"];
    zoneInfo->SpareTargetConfig->TabletNodeCount = 3 * GetDataCenterCount();

    int dataCenterIndex = 0;
    for (const std::string& dataCenter : dataCenters) {
        bool setNodeTagFilter = ++dataCenterIndex <= GetActiveDataCenterCount();
        GenerateNodesForBundle(input, "bigd", 2, {.SetFilterTag = setNodeTagFilter, .SlotCount = SlotCount, .DC = dataCenter});
        GenerateNodesForBundle(input, SpareBundleName, 3, {.SetFilterTag = false, .SlotCount = 15, .DC = dataCenter});
    }

    GenerateTabletCellsForBundle(input, "bigd", SlotCount * GetActiveDataCenterCount());

    bundleInfo->TargetConfig->EnableDrillsMode = true;
    bundleInfo->MuteTabletCellsCheck = true;
    bundleInfo->MuteTabletCellSnapshotsCheck = true;
    auto mutations = TSchedulerMutations{};
    ScheduleBundles(input, &mutations);
    ApplyChangedStates(&input, mutations);

    mutations = TSchedulerMutations{};
    ScheduleBundles(input, &mutations);
    ApplyChangedStates(&input, mutations);

    EXPECT_NE(bundleNodeTagFilter, mutations.ChangedNodeTagFilters.at("bigd"));
    bundleInfo->NodeTagFilter = mutations.ChangedNodeTagFilters.at("bigd");

    mutations = TSchedulerMutations{};
    ScheduleBundles(input, &mutations);
    ApplyChangedStates(&input, mutations);
    EXPECT_FALSE(input.BundleStates["bigd"]->DrillsMode->TurningOn);

    bundleInfo->TargetConfig->EnableDrillsMode = false;
    mutations = TSchedulerMutations{};
    ScheduleBundles(input, &mutations);
    EXPECT_TRUE(mutations.ChangedStates["bigd"]->DrillsMode->TurningOff);
    ApplyChangedStates(&input, mutations);

    bundleInfo->TargetConfig->EnableDrillsMode = true;
    mutations = TSchedulerMutations{};
    ScheduleBundles(input, &mutations);
    ApplyChangedStates(&input, mutations);
    EXPECT_FALSE(input.BundleStates["bigd"]->DrillsMode->TurningOff);
    EXPECT_TRUE(input.BundleStates["bigd"]->DrillsMode->TurningOn);
}

TEST_P(TNodeTagsFilterManagerTest, BundleNodeTagsAssigned)
{
    auto input = GenerateInputContext(2 * GetDataCenterCount(), 11);
    auto dataCenters = GetDataCenters(input);

    auto& bundleInfo = input.Bundles["bigd"];
    bundleInfo->EnableNodeTagFilterManagement = true;
    auto bundleNodeTagFilter = bundleInfo->NodeTagFilter;
    bundleInfo->TargetConfig->MemoryLimits->TabletStatic = 212212;

    auto zoneInfo = input.Zones["default-zone"];
    zoneInfo->SpareTargetConfig->TabletNodeCount = 3 * GetDataCenterCount();

    for (const std::string& dataCenter : dataCenters) {
        GenerateNodesForBundle(input, "bigd", 2, {.DC = dataCenter});

        GenerateNodesForBundle(input, SpareBundleName, 3, {.SetFilterTag = false, .SlotCount = 15, .DC = dataCenter});
    }

    GenerateTabletCellsForBundle(input, "bigd", 11 * GetActiveDataCenterCount());

    TSchedulerMutations mutations;
    ScheduleBundles(input, &mutations);

    CheckEmptyAlerts(mutations);
    EXPECT_EQ(0, std::ssize(mutations.ChangedStates["bigd"]->BundleNodeReleasements));
    EXPECT_EQ(0, std::ssize(mutations.ChangedStates["bigd"]->SpareNodeReleasements));
    EXPECT_EQ(0, std::ssize(mutations.ChangedStates["bigd"]->SpareNodeAssignments));

    EXPECT_EQ(2 * GetActiveDataCenterCount(), std::ssize(mutations.ChangedDecommissionedFlag));
    EXPECT_EQ(2 * GetActiveDataCenterCount(), std::ssize(mutations.ChangedNodeUserTags));
    EXPECT_EQ(2 * GetActiveDataCenterCount(), std::ssize(mutations.ChangedStates.at("bigd")->BundleNodeAssignments));

    THashSet<std::string> newTabletNodes;
    for (const auto& [nodeName, tags] : mutations.ChangedNodeUserTags) {
        EXPECT_TRUE(mutations.ChangedDecommissionedFlag.at(nodeName));
        EXPECT_TRUE(tags.Mutation.find(bundleNodeTagFilter) != tags.Mutation.end());

        const auto& nodeInfo = GetOrCrash(input.TabletNodes, nodeName);
        nodeInfo->UserTags = tags;
        nodeInfo->Decommissioned = mutations.ChangedDecommissionedFlag[nodeName];

        newTabletNodes.insert(nodeName);
    }

    ApplyChangedStates(&input, mutations);
    mutations = TSchedulerMutations{};
    ScheduleBundles(input, &mutations);
    CheckEmptyAlerts(mutations);

    EXPECT_EQ(0, std::ssize(mutations.ChangedDecommissionedFlag));
    EXPECT_EQ(0, std::ssize(mutations.ChangedNodeUserTags));

    // Nothing happen until node prepared (applied dyn config)
    EXPECT_EQ(0, std::ssize(mutations.ChangedStates));
    EXPECT_EQ(0, std::ssize(mutations.NewAllocations));
    EXPECT_EQ(0, std::ssize(mutations.NewDeallocations));
    EXPECT_EQ(0, std::ssize(mutations.ChangedDecommissionedFlag));
    EXPECT_EQ(0, std::ssize(mutations.ChangedNodeUserTags));

    for (const auto& node : newTabletNodes) {
        const auto& nodeInfo = GetOrCrash(input.TabletNodes, node);
        nodeInfo->TabletSlots.resize(bundleInfo->TargetConfig->CpuLimits->WriteThreadPoolSize.value());
        SetTabletSlotsState(input, node, TabletSlotStateEmpty);
        nodeInfo->Statistics->Memory->TabletStatic->Limit = *bundleInfo->TargetConfig->MemoryLimits->TabletStatic;
    }

    mutations = TSchedulerMutations{};
    ScheduleBundles(input, &mutations);
    CheckEmptyAlerts(mutations);

    EXPECT_EQ(0, std::ssize(mutations.ChangedStates));
    EXPECT_EQ(2 * GetActiveDataCenterCount(), std::ssize(mutations.ChangedDecommissionedFlag));
    EXPECT_EQ(0, std::ssize(mutations.ChangedNodeUserTags));

    for (const auto& [nodeName, decommissioned] : mutations.ChangedDecommissionedFlag) {
        EXPECT_TRUE(newTabletNodes.find(nodeName) != newTabletNodes.end());
        EXPECT_FALSE(decommissioned);

        const auto& nodeInfo = GetOrCrash(input.TabletNodes, nodeName);
        nodeInfo->Decommissioned = decommissioned;
    }

    mutations = TSchedulerMutations{};
    ScheduleBundles(input, &mutations);

    // Finally bundle nodes assigned
    EXPECT_EQ(0, std::ssize(mutations.ChangedDecommissionedFlag));
    EXPECT_EQ(0, std::ssize(mutations.ChangedNodeUserTags));
    EXPECT_TRUE(mutations.ChangedStates.at("bigd")->BundleNodeAssignments.empty());
    EXPECT_TRUE(mutations.ChangedStates.at("bigd")->BundleNodeReleasements.empty());
    EXPECT_TRUE(mutations.ChangedStates.at("bigd")->SpareNodeAssignments.empty());
    EXPECT_TRUE(mutations.ChangedStates.at("bigd")->SpareNodeReleasements.empty());

    ApplyChangedStates(&input, mutations);
    mutations = TSchedulerMutations{};
    ScheduleBundles(input, &mutations);
    EXPECT_EQ(0, std::ssize(mutations.ChangedDecommissionedFlag));
    EXPECT_EQ(0, std::ssize(mutations.ChangedNodeUserTags));
    EXPECT_EQ(0, std::ssize(mutations.ChangedStates));
}

TEST_P(TNodeTagsFilterManagerTest, ExtraBundleNodesReleasement)
{
    auto input = GenerateInputContext(2 * GetDataCenterCount(), 11);
    auto dataCenters = GetDataCenters(input);
    auto zoneInfo = input.Zones["default-zone"];

    auto& bundleInfo = input.Bundles["bigd"];
    bundleInfo->EnableNodeTagFilterManagement = true;
    auto bundleNodeTagFilter = bundleInfo->NodeTagFilter;
    bundleInfo->TargetConfig->MemoryLimits->TabletStatic = 212212;

    for (const std::string& dataCenter : dataCenters) {
        GenerateNodesForBundle(input, "bigd", 2, {.SetFilterTag = true, .DC = dataCenter});
    }

    GenerateTabletCellsForBundle(input, "bigd", 11 * GetActiveDataCenterCount());

    TSchedulerMutations mutations;
    ScheduleBundles(input, &mutations);

    CheckEmptyAlerts(mutations);

    EXPECT_EQ(2 * zoneInfo->RedundantDataCenterCount, std::ssize(mutations.ChangedDecommissionedFlag));
    EXPECT_EQ(2 * zoneInfo->RedundantDataCenterCount, std::ssize(mutations.ChangedStates.at("bigd")->BundleNodeReleasements));
    EXPECT_EQ(0, std::ssize(mutations.NewAllocations));
    EXPECT_EQ(0, std::ssize(mutations.NewDeallocations));

    THashSet<std::string> releasingNodes;
    for (const auto& [nodeName, decommissioned] : mutations.ChangedDecommissionedFlag) {
        EXPECT_TRUE(decommissioned);

        const auto& nodeInfo = GetOrCrash(input.TabletNodes, nodeName);
        nodeInfo->Decommissioned = decommissioned;

        EXPECT_EQ(dataCenters.back(), nodeInfo->BundleControllerAnnotations->DataCenter);

        releasingNodes.insert(nodeName);
    }

    ApplyChangedStates(&input, mutations);
    mutations = TSchedulerMutations{};
    ScheduleBundles(input, &mutations);
    CheckEmptyAlerts(mutations);

    // Nothing happen until tablet cells running on nodes.
    EXPECT_EQ(0, std::ssize(mutations.ChangedStates));
    EXPECT_EQ(0, std::ssize(mutations.ChangedDecommissionedFlag));
    EXPECT_EQ(0, std::ssize(mutations.ChangedNodeUserTags));
    EXPECT_EQ(0, std::ssize(mutations.NewAllocations));
    EXPECT_EQ(0, std::ssize(mutations.NewDeallocations));

    for (const auto& nodeName : releasingNodes) {
        SetTabletSlotsState(input, nodeName, TabletSlotStateEmpty);
    }

    mutations = TSchedulerMutations{};
    ScheduleBundles(input, &mutations);
    CheckEmptyAlerts(mutations);
    EXPECT_EQ(0, std::ssize(mutations.ChangedStates));
    EXPECT_EQ(0, std::ssize(mutations.ChangedDecommissionedFlag));
    EXPECT_EQ(0, std::ssize(mutations.NewAllocations));
    EXPECT_EQ(0, std::ssize(mutations.NewDeallocations));
    EXPECT_EQ(2 * zoneInfo->RedundantDataCenterCount, std::ssize(mutations.ChangedNodeUserTags));

    for (const auto& [nodeName, tags] : mutations.ChangedNodeUserTags) {
        const auto& nodeInfo = GetOrCrash(input.TabletNodes, nodeName);
        nodeInfo->UserTags = tags;
        EXPECT_TRUE(tags.Mutation.count(bundleNodeTagFilter) == 0);
        EXPECT_EQ(1u, releasingNodes.count(nodeName));
    }

    ApplyChangedStates(&input, mutations);
    mutations = TSchedulerMutations{};
    ScheduleBundles(input, &mutations);
    CheckEmptyAlerts(mutations);

    // Recommission node back
    EXPECT_EQ(0, std::ssize(mutations.ChangedStates));
    EXPECT_EQ(2 * zoneInfo->RedundantDataCenterCount, std::ssize(mutations.ChangedDecommissionedFlag));
    EXPECT_EQ(0, std::ssize(mutations.NewAllocations));
    EXPECT_EQ(0, std::ssize(mutations.NewDeallocations));

    for (const auto& [nodeName, decommissioned] : mutations.ChangedDecommissionedFlag) {
        EXPECT_FALSE(decommissioned);
        EXPECT_TRUE(releasingNodes.count(nodeName) != 0);

        const auto& nodeInfo = GetOrCrash(input.TabletNodes, nodeName);
        nodeInfo->Decommissioned = decommissioned;
    }

    // Finally bundle nodes released
    mutations = TSchedulerMutations{};
    ScheduleBundles(input, &mutations);
    CheckEmptyAlerts(mutations);

    // Finally bundle nodes assigned
    EXPECT_EQ(0, std::ssize(mutations.ChangedDecommissionedFlag));
    EXPECT_EQ(0, std::ssize(mutations.ChangedNodeUserTags));

    if (zoneInfo->RedundantDataCenterCount) {
        EXPECT_TRUE(mutations.ChangedStates.at("bigd")->BundleNodeAssignments.empty());
        EXPECT_TRUE(mutations.ChangedStates.at("bigd")->BundleNodeReleasements.empty());
        EXPECT_TRUE(mutations.ChangedStates.at("bigd")->SpareNodeAssignments.empty());
        EXPECT_TRUE(mutations.ChangedStates.at("bigd")->SpareNodeReleasements.empty());
    }

    EXPECT_EQ(0, std::ssize(mutations.NewAllocations));
    EXPECT_EQ(0, std::ssize(mutations.NewDeallocations));

    ApplyChangedStates(&input, mutations);
    mutations = TSchedulerMutations{};
    ScheduleBundles(input, &mutations);
    EXPECT_EQ(0, std::ssize(mutations.ChangedDecommissionedFlag));
    EXPECT_EQ(0, std::ssize(mutations.ChangedNodeUserTags));
    EXPECT_EQ(0, std::ssize(mutations.ChangedStates));
    EXPECT_EQ(0, std::ssize(mutations.NewAllocations));
    EXPECT_EQ(0, std::ssize(mutations.NewDeallocations));
}

TEST_P(TNodeTagsFilterManagerTest, BundleNodesWithSpare)
{
    const int SlotCount = 5;
    auto input = GenerateInputContext(2 * GetDataCenterCount(), SlotCount);
    auto dataCenters = GetDataCenters(input);
    auto& bundleInfo = input.Bundles["bigd"];
    bundleInfo->EnableNodeTagFilterManagement = true;
    bundleInfo->TargetConfig->MemoryLimits->TabletStatic = 212212;

    THashSet<std::string> activeDataCenters;

    int dataCenterIndex = 0;
    for (const std::string& dataCenter : dataCenters) {
        bool setNodeTagFilter = ++dataCenterIndex <= GetActiveDataCenterCount();
        if (setNodeTagFilter) {
            activeDataCenters.insert(dataCenter);
        }

        GenerateNodesForBundle(input, "bigd", 1, {.SetFilterTag = setNodeTagFilter, .SlotCount = SlotCount, .DC = dataCenter});
        GenerateNodeAllocationsForBundle(input, "bigd", 1, dataCenter);
    }

    GenerateTabletCellsForBundle(input, "bigd", 13 * GetActiveDataCenterCount());

    // Generate Spare nodes
    auto zoneInfo = input.Zones["default-zone"];
    zoneInfo->SpareTargetConfig->TabletNodeCount = 3 * GetDataCenterCount();

    THashSet<std::string> spareNodes;

    for (const std::string& dataCenter : dataCenters) {
        auto dataCenterSpareNodes = GenerateNodesForBundle(input, SpareBundleName, 3, {.SetFilterTag = false, .SlotCount = 15, .DC = dataCenter});

        for (const auto& nodeName : dataCenterSpareNodes) {
            const auto& nodeInfo = GetOrCrash(input.TabletNodes, nodeName);
            nodeInfo->TabletSlots.clear();
            spareNodes.insert(nodeName);
        }
    }

    TSchedulerMutations mutations;
    ScheduleBundles(input, &mutations);

    CheckEmptyAlerts(mutations);
    EXPECT_EQ(0, std::ssize(mutations.ChangedStates["bigd"]->BundleNodeAssignments));
    EXPECT_EQ(0, std::ssize(mutations.ChangedStates["bigd"]->BundleNodeReleasements));
    EXPECT_EQ(0, std::ssize(mutations.ChangedStates["bigd"]->SpareNodeReleasements));
    EXPECT_EQ(2 * GetActiveDataCenterCount(), std::ssize(mutations.ChangedStates["bigd"]->SpareNodeAssignments));

    EXPECT_EQ(2 * GetActiveDataCenterCount(), std::ssize(mutations.ChangedDecommissionedFlag));
    EXPECT_EQ(2 * GetActiveDataCenterCount(), std::ssize(mutations.ChangedNodeUserTags));

    ApplyChangedStates(&input, mutations);

    const std::string BundleNodeTagFilter = input.Bundles["bigd"]->NodeTagFilter;
    THashSet<std::string> usedSpare;

    for (const auto& [nodeName, tags] : mutations.ChangedNodeUserTags) {
        EXPECT_TRUE(mutations.ChangedDecommissionedFlag.at(nodeName));
        EXPECT_TRUE(tags.Mutation.find(BundleNodeTagFilter) != tags.Mutation.end());
        EXPECT_TRUE(spareNodes.find(nodeName) != spareNodes.end());
        usedSpare.insert(nodeName);

        const auto& nodeInfo = GetOrCrash(input.TabletNodes, nodeName);
        nodeInfo->UserTags = tags;
        nodeInfo->Decommissioned = mutations.ChangedDecommissionedFlag[nodeName];
    }

    EXPECT_EQ(2 * GetActiveDataCenterCount(), std::ssize(usedSpare));

    for (const std::string& dataCenter : activeDataCenters) {
        EXPECT_EQ(1, std::ssize(input.ZoneToSpareNodes["default-zone"][dataCenter].FreeNodes));
    }

    mutations = TSchedulerMutations{};
    ScheduleBundles(input, &mutations);

    // Nothing happen until node prepared (applied dyn config)
    EXPECT_EQ(0, std::ssize(mutations.ChangedStates));
    EXPECT_EQ(0, std::ssize(mutations.ChangedDecommissionedFlag));
    EXPECT_EQ(0, std::ssize(mutations.ChangedNodeUserTags));

    for (auto& node : spareNodes) {
        const auto& nodeInfo = GetOrCrash(input.TabletNodes, node);
        nodeInfo->TabletSlots.resize(bundleInfo->TargetConfig->CpuLimits->WriteThreadPoolSize.value());
        SetTabletSlotsState(input, node, TabletSlotStateEmpty);
    }

    mutations = TSchedulerMutations{};
    ScheduleBundles(input, &mutations);

    EXPECT_EQ(0, std::ssize(mutations.ChangedStates));
    EXPECT_EQ(0, std::ssize(mutations.ChangedDecommissionedFlag));
    EXPECT_EQ(0, std::ssize(mutations.ChangedNodeUserTags));

    for (auto& node : spareNodes) {
        const auto& nodeInfo = GetOrCrash(input.TabletNodes, node);
        nodeInfo->Statistics->Memory->TabletStatic->Limit = *bundleInfo->TargetConfig->MemoryLimits->TabletStatic;
    }

    mutations = TSchedulerMutations{};
    ScheduleBundles(input, &mutations);

    EXPECT_EQ(0, std::ssize(mutations.ChangedStates));
    EXPECT_EQ(2 * GetActiveDataCenterCount(), std::ssize(mutations.ChangedDecommissionedFlag));
    EXPECT_EQ(0, std::ssize(mutations.ChangedNodeUserTags));

    for (const auto& [nodeName, decommissioned] : mutations.ChangedDecommissionedFlag) {
        EXPECT_TRUE(spareNodes.find(nodeName) != spareNodes.end());
        EXPECT_FALSE(decommissioned);

        const auto& nodeInfo = GetOrCrash(input.TabletNodes, nodeName);
        nodeInfo->Decommissioned = decommissioned;
    }

    mutations = TSchedulerMutations{};
    ScheduleBundles(input, &mutations);

    // Finally spare node assigned
    EXPECT_EQ(0, std::ssize(mutations.ChangedDecommissionedFlag));
    EXPECT_EQ(0, std::ssize(mutations.ChangedNodeUserTags));
    EXPECT_EQ(1, std::ssize(mutations.ChangedStates));
    EXPECT_TRUE(mutations.ChangedStates["bigd"]->SpareNodeAssignments.empty());
    EXPECT_TRUE(mutations.ChangedStates["bigd"]->SpareNodeReleasements.empty());
    EXPECT_TRUE(mutations.ChangedStates["bigd"]->BundleNodeAssignments.empty());
    EXPECT_TRUE(mutations.ChangedStates["bigd"]->BundleNodeReleasements.empty());

    ApplyChangedStates(&input, mutations);
    mutations = TSchedulerMutations{};
    ScheduleBundles(input, &mutations);
    EXPECT_EQ(0, std::ssize(mutations.ChangedDecommissionedFlag));
    EXPECT_EQ(0, std::ssize(mutations.ChangedNodeUserTags));
    EXPECT_EQ(0, std::ssize(mutations.ChangedStates));

    // Populate slots with cell peers.
    for (const auto& spareNode : usedSpare) {
        SetTabletSlotsState(input, spareNode, PeerStateLeading);
    }

    mutations = TSchedulerMutations{};
    ScheduleBundles(input, &mutations);

    CheckEmptyAlerts(mutations);
    EXPECT_EQ(0, std::ssize(mutations.ChangedDecommissionedFlag));
    EXPECT_EQ(0, std::ssize(mutations.ChangedNodeUserTags));
    EXPECT_EQ(0, std::ssize(mutations.ChangedStates));

    // Add new nodes to bundle
    THashSet<std::string> newNodes;
    for (const auto& dataCenter : activeDataCenters) {
        auto dcNodes = GenerateNodesForBundle(input, "bigd", 1, {.SetFilterTag = false, .SlotCount = SlotCount, .DC = dataCenter});
        newNodes.insert(dcNodes.begin(), dcNodes.end());
    }

    mutations = TSchedulerMutations{};
    ScheduleBundles(input, &mutations);

    CheckEmptyAlerts(mutations);

    EXPECT_EQ(GetActiveDataCenterCount(), std::ssize(mutations.ChangedDecommissionedFlag));
    EXPECT_EQ(GetActiveDataCenterCount(), std::ssize(mutations.ChangedNodeUserTags));
    EXPECT_EQ(GetActiveDataCenterCount(), std::ssize(mutations.ChangedStates.at("bigd")->BundleNodeAssignments));
    EXPECT_TRUE(mutations.ChangedStates["bigd"]->SpareNodeAssignments.empty());
    EXPECT_TRUE(mutations.ChangedStates["bigd"]->SpareNodeReleasements.empty());
    EXPECT_TRUE(mutations.ChangedStates["bigd"]->BundleNodeReleasements.empty());

    for (const auto& [nodeName, tags] : mutations.ChangedNodeUserTags) {
        const auto& nodeInfo = GetOrCrash(input.TabletNodes, nodeName);
        nodeInfo->UserTags = tags.Mutation;
        EXPECT_EQ(1u, newNodes.count(nodeName));
        nodeInfo->Decommissioned = mutations.ChangedDecommissionedFlag.at(nodeName);

        nodeInfo->Statistics->Memory->TabletStatic->Limit = *bundleInfo->TargetConfig->MemoryLimits->TabletStatic;
        nodeInfo->TabletSlots.resize(bundleInfo->TargetConfig->CpuLimits->WriteThreadPoolSize.value());
        SetTabletSlotsState(input, nodeName, TabletSlotStateEmpty);
    }

    ApplyChangedStates(&input, mutations);
    mutations = TSchedulerMutations{};
    ScheduleBundles(input, &mutations);
    CheckEmptyAlerts(mutations);

    EXPECT_EQ(0, std::ssize(mutations.ChangedStates));
    EXPECT_EQ(GetActiveDataCenterCount(), std::ssize(mutations.ChangedDecommissionedFlag));
    EXPECT_EQ(0, std::ssize(mutations.ChangedNodeUserTags));

    for (const auto& [nodeName, decommissioned] : mutations.ChangedDecommissionedFlag) {
        const auto& nodeInfo = GetOrCrash(input.TabletNodes, nodeName);
        nodeInfo->Decommissioned = decommissioned;
    }

    mutations = TSchedulerMutations{};
    ScheduleBundles(input, &mutations);

    EXPECT_EQ(0, std::ssize(mutations.ChangedStates.at("bigd")->BundleNodeAssignments));
    EXPECT_EQ(0, std::ssize(mutations.ChangedStates["bigd"]->SpareNodeAssignments));
    EXPECT_EQ(GetActiveDataCenterCount(), std::ssize(mutations.ChangedStates["bigd"]->SpareNodeReleasements));

    CheckEmptyAlerts(mutations);
    EXPECT_EQ(GetActiveDataCenterCount(), std::ssize(mutations.ChangedDecommissionedFlag));
    EXPECT_EQ(0, std::ssize(mutations.ChangedNodeUserTags));
    EXPECT_EQ(1, std::ssize(mutations.ChangedStates));
    EXPECT_EQ(0, std::ssize(mutations.ChangedStates["bigd"]->SpareNodeAssignments));
    EXPECT_EQ(GetActiveDataCenterCount(), std::ssize(mutations.ChangedStates["bigd"]->SpareNodeReleasements));

    THashSet<std::string> spareNodeToRelease;

    for (const auto& [nodeName, decommission] : mutations.ChangedDecommissionedFlag) {
        EXPECT_TRUE(usedSpare.count(nodeName) != 0);
        EXPECT_TRUE(decommission);
        input.TabletNodes[nodeName]->Decommissioned = decommission;
        spareNodeToRelease.insert(nodeName);
    }

    ApplyChangedStates(&input, mutations);

    mutations = TSchedulerMutations{};
    ScheduleBundles(input, &mutations);

    CheckEmptyAlerts(mutations);
    EXPECT_EQ(0, std::ssize(mutations.ChangedDecommissionedFlag));
    EXPECT_EQ(0, std::ssize(mutations.ChangedNodeUserTags));

    // Populate slots with cell peers.
    for (const auto& spareNode : spareNodeToRelease) {
        SetTabletSlotsState(input, spareNode, TabletSlotStateEmpty);
    }

    mutations = TSchedulerMutations{};
    ScheduleBundles(input, &mutations);

    CheckEmptyAlerts(mutations);
    EXPECT_EQ(0, std::ssize(mutations.ChangedDecommissionedFlag));
    EXPECT_EQ(GetActiveDataCenterCount(), std::ssize(mutations.ChangedNodeUserTags));
    EXPECT_EQ(0, std::ssize(mutations.ChangedStates));

    for (auto& [nodeName, tags] : mutations.ChangedNodeUserTags) {
        EXPECT_TRUE(Contains(spareNodeToRelease, nodeName));
        EXPECT_TRUE(tags.Mutation.count(BundleNodeTagFilter) == 0);
        input.TabletNodes[nodeName]->UserTags = tags;
    }

    mutations = TSchedulerMutations{};
    ScheduleBundles(input, &mutations);

    EXPECT_EQ(0, std::ssize(mutations.ChangedStates["bigd"]->SpareNodeReleasements));
    EXPECT_EQ(0, std::ssize(mutations.ChangedDecommissionedFlag));
    EXPECT_EQ(0, std::ssize(mutations.ChangedNodeUserTags));

    for (const auto& dataCenter : activeDataCenters) {
        for (const auto& node : input.ZoneToSpareNodes["default-zone"][dataCenter].ReleasingByBundle["bigd"]) {
            EXPECT_TRUE(Contains(spareNodeToRelease, node));
        }
    }

    mutations = TSchedulerMutations{};
    ScheduleBundles(input, &mutations);

    for (const auto& dataCenter : activeDataCenters) {
        auto& defaultDCSpareNodes = input.ZoneToSpareNodes["default-zone"][dataCenter];
        for (const auto& node : defaultDCSpareNodes.ReleasingByBundle["bigd"]) {
            EXPECT_TRUE(Contains(spareNodeToRelease, node));

            EXPECT_FALSE(Contains(defaultDCSpareNodes.FreeNodes, node));
            EXPECT_FALSE(Contains(defaultDCSpareNodes.UsedByBundle["bigd"], node));
        }
    }

    ApplyChangedStates(&input, mutations);

    mutations = TSchedulerMutations{};
    ScheduleBundles(input, &mutations);

    CheckEmptyAlerts(mutations);
    EXPECT_EQ(0, std::ssize(mutations.ChangedStates));
    EXPECT_EQ(0, std::ssize(mutations.ChangedDecommissionedFlag));
    EXPECT_EQ(0, std::ssize(mutations.ChangedNodeUserTags));

    for (const auto& dataCenter : activeDataCenters) {
        auto& zoneSpare = input.ZoneToSpareNodes["default-zone"][dataCenter];
        EXPECT_TRUE(std::any_of(spareNodeToRelease.begin(), spareNodeToRelease.end(), [&] (const auto& nodeName) {
            return Contains(zoneSpare.FreeNodes, nodeName);
        }));
        EXPECT_EQ(1, std::ssize(zoneSpare.UsedByBundle["bigd"]));
    }

    // Add one more node to bundle
    for (const auto& dataCenter : activeDataCenters) {
        GenerateNodesForBundle(input, "bigd", 1, {.SetFilterTag = true, .SlotCount = SlotCount, .DC = dataCenter});
    }
    mutations = TSchedulerMutations{};
    ScheduleBundles(input, &mutations);

    CheckEmptyAlerts(mutations);
    EXPECT_EQ(GetActiveDataCenterCount(), std::ssize(mutations.ChangedDecommissionedFlag));
    EXPECT_EQ(0, std::ssize(mutations.ChangedNodeUserTags));
    EXPECT_EQ(1, std::ssize(mutations.ChangedStates));
    EXPECT_EQ(0, std::ssize(mutations.ChangedStates["bigd"]->SpareNodeAssignments));
    EXPECT_EQ(GetActiveDataCenterCount(), std::ssize(mutations.ChangedStates["bigd"]->SpareNodeReleasements));
    EXPECT_TRUE(mutations.ChangedStates["bigd"]->SpareNodeAssignments.empty());
    EXPECT_TRUE(mutations.ChangedStates["bigd"]->BundleNodeReleasements.empty());
    EXPECT_TRUE(mutations.ChangedStates["bigd"]->BundleNodeAssignments.empty());
}

TEST_P(TNodeTagsFilterManagerTest, SpareNodesAreReleasedProperly)
{
    if (GetDataCenterCount() != 1) {
        GTEST_SKIP_("This feature is for 1-DC clusters only");
    }

    auto input = GenerateInputContext(3, 5);
    auto& bundleInfo = input.Bundles["bigd"];
    bundleInfo->EnableNodeTagFilterManagement = true;
    bundleInfo->EnableTabletCellManagement = false;
    GenerateTabletCellsForBundle(input, "bigd", 15);
    GenerateNodesForBundle(input, "bigd", 3, {.SetFilterTag = true, .SlotCount = 5});
    auto spareNodes = GenerateNodesForBundle(input, SpareBundleName, 1, {.SlotCount = 5});
    ASSERT_EQ(1, std::ssize(spareNodes));
    const auto& spareNode = *spareNodes.begin();
    input.TabletNodes[spareNode]->UserTags.insert(bundleInfo->NodeTagFilter);

    input.Config->HasInstanceAllocatorService = false;
    input.Config->DecommissionReleasedNodes = false;

    TSchedulerMutations mutations;
    ScheduleBundles(input, &mutations);

    EXPECT_EQ(1, std::ssize(mutations.ChangedStates["bigd"]->SpareNodeReleasements));
}

TEST_P(TNodeTagsFilterManagerTest, SpareNodeOperationsForRemovedBundle)
{
    for (bool releasing : {false, true}) {
        auto input = GenerateInputContext(DefaultNodeCount);
        auto dataCenters = GetDataCenters(input);
        input.Zones["default-zone"]->SpareTargetConfig->TabletNodeCount = GetDataCenterCount();
        auto nodeTagFilter = input.Bundles["bigd"]->NodeTagFilter;
        auto bundleState = New<TBundleControllerState>();
        input.BundleStates["bigd"] = bundleState;
        auto& operations = releasing
            ? bundleState->SpareNodeReleasements
            : bundleState->SpareNodeAssignments;

        for (const auto& dataCenter : dataCenters) {
            auto spareNodes = GenerateNodesForBundle(input, SpareBundleName, /*nodeCount*/ 1, {.DC = dataCenter});
            const auto& nodeName = *spareNodes.begin();
            input.TabletNodes[nodeName]->UserTags.insert(nodeTagFilter);
            operations[nodeName] = New<TNodeTagFilterOperationState>();
        }

        EraseOrCrash(input.Bundles, "bigd");

        TSchedulerMutations mutations;
        ScheduleBundles(input, &mutations);

        ASSERT_EQ(1, std::ssize(mutations.AlertsToFire));
        EXPECT_EQ("spare_node_operations_for_missing_bundle", mutations.AlertsToFire.front().Id);
        EXPECT_EQ("bigd", mutations.AlertsToFire.front().BundleName);

        for (const auto& dataCenter : dataCenters) {
            const auto& spareNodes = input.ZoneToSpareNodes.at("default-zone").at(dataCenter);
            EXPECT_EQ(1, std::ssize(spareNodes.FreeNodes));
            EXPECT_TRUE(spareNodes.UsedByBundle.empty());
            EXPECT_TRUE(spareNodes.ReleasingByBundle.empty());
        }

        operations.clear();
        mutations = {};
        ScheduleBundles(input, &mutations);

        CheckEmptyAlerts(mutations);
    }
}

TEST_P(TNodeTagsFilterManagerTest, SpareNodesAreNotAssignedDuringWriteThreadPoolSizeChange)
{
    const auto nodeCountPerDc = 7;
    const auto initialWriteThreadPoolSize = 6;
    const auto changedWriteThreadPoolSize = 4;

    for (int peerCount = 1; peerCount <= 2; ++peerCount) {
        auto input = GenerateInputContext(GetDataCenterCount() * nodeCountPerDc, initialWriteThreadPoolSize);

        for (auto& [zoneName, zoneInfo] : input.Zones) {
            zoneInfo->SpareTargetConfig->TabletNodeCount = GetDataCenterCount();
            zoneInfo->SpareTargetConfig->CpuLimits->WriteThreadPoolSize = initialWriteThreadPoolSize;
            for (auto dataCenterName : GetDataCenters(input)) {
                GenerateNodesForBundle(input, zoneInfo->SpareBundleName, 1, {.SlotCount = initialWriteThreadPoolSize, .DC = dataCenterName});
            }
        }

        auto& bundleInfo = input.Bundles["bigd"];
        bundleInfo->Options->PeerCount = peerCount;
        bundleInfo->EnableNodeTagFilterManagement = true;
        bundleInfo->EnableTabletCellManagement = true;
        bundleInfo->EnableTabletNodeDynamicConfig = true;
        GenerateTabletCellsForBundle(input, "bigd", GetActiveDataCenterCount() * nodeCountPerDc * initialWriteThreadPoolSize / peerCount);
        for (auto dataCenterName : GetDataCenters(input)) {
            GenerateNodesForBundle(input, "bigd", nodeCountPerDc, {.SetFilterTag = true, .SlotCount = initialWriteThreadPoolSize, .DC = dataCenterName});
        }

        input.Config->DecommissionReleasedNodes = false;

        {
            TSchedulerMutations mutations;
            ScheduleBundles(input, &mutations);
            EXPECT_EQ(0, std::ssize(mutations.ChangedStates["bigd"]->RemovingCells));
            EXPECT_EQ(0, std::ssize(mutations.ChangedStates["bigd"]->SpareNodeAssignments));
            ASSERT_TRUE(mutations.BundlesDynamicConfig.has_value());
            input.BundlesDynamicConfig = *mutations.BundlesDynamicConfig;
        }
        {
            bundleInfo->TargetConfig->CpuLimits->WriteThreadPoolSize = changedWriteThreadPoolSize;
            TSchedulerMutations mutations;
            ScheduleBundles(input, &mutations);
            EXPECT_EQ(
                nodeCountPerDc * GetActiveDataCenterCount() * (initialWriteThreadPoolSize - changedWriteThreadPoolSize) / peerCount,
                std::ssize(mutations.ChangedStates["bigd"]->RemovingCells));
            EXPECT_EQ(0, std::ssize(mutations.ChangedStates["bigd"]->SpareNodeAssignments));
            EXPECT_FALSE(mutations.BundlesDynamicConfig.has_value());
        }
    }
}

TEST_P(TNodeTagsFilterManagerTest, SpareNodesAreNotAssignedWithOptionOff)
{
    auto input = GenerateInputContext(3, 5);
    auto& bundleInfo = input.Bundles["bigd"];
    bundleInfo->EnableNodeTagFilterManagement = true;
    bundleInfo->EnableTabletCellManagement = false;
    GenerateTabletCellsForBundle(input, "bigd", 15);
    auto spareNodes = GenerateNodesForBundle(input, SpareBundleName, 1, {.SlotCount = 5});

    input.Config->EnableSpareNodeAssignment = false;

    TSchedulerMutations mutations;
    ScheduleBundles(input, &mutations);

    EXPECT_EQ(0, std::ssize(mutations.ChangedStates["bigd"]->SpareNodeAssignments));
}

TEST_P(TNodeTagsFilterManagerTest, SeveralBundlesNodesLookingForSpare)
{
    auto input = GenerateInputContext(0, 5);
    auto& bundleInfo = input.Bundles["bigd"];
    bundleInfo->EnableNodeTagFilterManagement = true;
    bundleInfo->EnableTabletCellManagement = false;
    GenerateTabletCellsForBundle(input, "bigd", 9 * GetActiveDataCenterCount());
    auto dataCenters = GetDataCenters(input);

    SetBundleInfo(input, "bigc", 0, 10);
    auto& bundleInfo2 = input.Bundles["bigc"];
    bundleInfo2->EnableNodeTagFilterManagement = true;
    bundleInfo2->EnableTabletCellManagement = false;
    GenerateTabletCellsForBundle(input, "bigc", 17 * GetActiveDataCenterCount());

    SetBundleInfo(input, "bige", 2 * GetDataCenterCount(), 10);
    GenerateNodesForBundle(input, "bige", 1, {.SetFilterTag = true, .SlotCount = 10});
    auto& bundleInfo3 = input.Bundles["bige"];
    bundleInfo3->EnableNodeTagFilterManagement = true;
    bundleInfo3->EnableBundleController = false;
    GenerateTabletCellsForBundle(input, "bige", 17 * GetActiveDataCenterCount());

    bundleInfo->TargetConfig->MemoryLimits->TabletStatic = 212212;

    // Generate Spare nodes
    auto zoneInfo = input.Zones["default-zone"];
    zoneInfo->SpareTargetConfig->TabletNodeCount = 4 * GetDataCenterCount();

    for (const std::string& dataCenter : dataCenters) {
        auto spareNodes = GenerateNodesForBundle(input, SpareBundleName, 4, {.SlotCount = 0, .DC = dataCenter});
        for (const auto& nodeName : spareNodes) {
            const auto& nodeInfo = GetOrCrash(input.TabletNodes, nodeName);
            nodeInfo->TabletSlots.clear();
        }

        // Alien bundle uses spare node
        for (const auto& nodeName : spareNodes) {
            const auto& nodeInfo = GetOrCrash(input.TabletNodes, nodeName);
            nodeInfo->UserTags = {bundleInfo3->NodeTagFilter};
            break;
        }
    }

    TSchedulerMutations mutations;
    ScheduleBundles(input, &mutations);

    EXPECT_EQ(3 * GetActiveDataCenterCount() + zoneInfo->RedundantDataCenterCount, std::ssize(mutations.ChangedDecommissionedFlag));
    EXPECT_EQ(3 * GetActiveDataCenterCount() + zoneInfo->RedundantDataCenterCount, std::ssize(mutations.ChangedNodeUserTags));

    THashSet<std::string> oversubscribedDataCenters;

    for (const std::string& dataCenter : dataCenters) {
        auto& zoneSpare = input.ZoneToSpareNodes["default-zone"][dataCenter];
        if (std::ssize(zoneSpare.FreeNodes) == 0) {
            oversubscribedDataCenters.insert(dataCenter);
        }
    }

    EXPECT_GE(std::ssize(oversubscribedDataCenters), 1);
    EXPECT_LE(std::ssize(oversubscribedDataCenters), GetActiveDataCenterCount());

    ApplyChangedStates(&input, mutations);

    mutations = TSchedulerMutations{};
    ScheduleBundles(input, &mutations);

    for (const std::string& dataCenter : dataCenters) {
        auto& zoneSpare = input.ZoneToSpareNodes["default-zone"][dataCenter];
        auto usingSpareNodeCount = std::ssize(zoneSpare.UsedByBundle["bigd"]) + std::ssize(zoneSpare.UsedByBundle["bigc"]);

        if (oversubscribedDataCenters.count(dataCenter)) {
            EXPECT_EQ(0, std::ssize(zoneSpare.FreeNodes));
            EXPECT_EQ(3, usingSpareNodeCount);
        } else {
            EXPECT_EQ(1, std::ssize(zoneSpare.FreeNodes));
            EXPECT_EQ(2, usingSpareNodeCount);
        }
        EXPECT_EQ(0, std::ssize(zoneSpare.ReleasingByBundle));
    }
}

TEST_P(TNodeTagsFilterManagerTest, BundleNodesGracePeriod)
{
    const bool SetNodeFilterTag = true;
    const int SlotCount = 5;
    const auto OfflineInstanceGracePeriod = TDuration::Minutes(40);

    auto input = GenerateInputContext(2 * GetDataCenterCount(), SlotCount);
    auto dataCenters = GetDataCenters(input);
    input.Config->OfflineInstanceGracePeriod = OfflineInstanceGracePeriod;
    input.Bundles["bigd"]->EnableNodeTagFilterManagement = true;

    THashSet<std::string> nodes;
    for (const std::string& dataCenter : dataCenters) {
        auto dataNodes = GenerateNodesForBundle(input, "bigd", 2, {.SetFilterTag = SetNodeFilterTag, .SlotCount = SlotCount, .DC = dataCenter});
        nodes.insert(dataNodes.begin(), dataNodes.end());
    }

    GenerateTabletCellsForBundle(input, "bigd", 10 * GetActiveDataCenterCount());

    // Generate Spare nodes
    auto zoneInfo = input.Zones["default-zone"];
    zoneInfo->SpareTargetConfig->TabletNodeCount = 3 * GetDataCenterCount();

    for (const std::string& dataCenter : dataCenters) {
        GenerateNodesForBundle(input, SpareBundleName, 3, {.SlotCount = SlotCount, .DC = dataCenter});
    }

    for (const auto& nodeName : nodes) {
        auto& tabletInfo = GetOrCrash(input.TabletNodes, nodeName);
        tabletInfo->State = InstanceStateOffline;
        tabletInfo->LastSeenTime = TInstant::Now() - OfflineInstanceGracePeriod / 2;
    }

    TSchedulerMutations mutations;
    ScheduleBundles(input, &mutations);

    // Checking that grace period does not affect spare nodes assignments
    CheckEmptyAlerts(mutations);
    EXPECT_EQ(2 * GetActiveDataCenterCount(), std::ssize(mutations.ChangedDecommissionedFlag));
    EXPECT_EQ(2 * GetActiveDataCenterCount(), std::ssize(mutations.ChangedNodeUserTags));
}

TEST_P(TNodeTagsFilterManagerTest, BundleNodesDisabledTabletCells)
{
    const bool SetNodeFilterTag = true;
    const int SlotCount = 5;
    auto input = GenerateInputContext(2 * GetDataCenterCount(), SlotCount);
    auto dataCenters = GetDataCenters(input);
    input.Bundles["bigd"]->EnableNodeTagFilterManagement = true;

    THashSet<std::string> nodes;
    for (const std::string& dataCenter : dataCenters) {
        auto dataNodes = GenerateNodesForBundle(input, "bigd", 2, {.SetFilterTag = SetNodeFilterTag, .SlotCount = SlotCount, .DC = dataCenter});
        nodes.insert(dataNodes.begin(), dataNodes.end());
    }

    GenerateTabletCellsForBundle(input, "bigd", 10 * GetActiveDataCenterCount());

    // Generate Spare nodes
    auto zoneInfo = input.Zones["default-zone"];
    zoneInfo->SpareTargetConfig->TabletNodeCount = 3 * GetDataCenterCount();

    for (const std::string& dataCenter : dataCenters) {
        GenerateNodesForBundle(input, SpareBundleName, 3, {.SlotCount = SlotCount, .DC = dataCenter});
    }

    for (const auto& nodeName : nodes) {
        auto& nodeInfo = GetOrCrash(input.TabletNodes, nodeName);
        nodeInfo->DisableTabletCells = true;
    }

    TSchedulerMutations mutations;
    ScheduleBundles(input, &mutations);

    // Checking that grace period does not affect spare nodes assignments
    CheckEmptyAlerts(mutations);
    EXPECT_EQ(2 * GetActiveDataCenterCount(), std::ssize(mutations.ChangedDecommissionedFlag));
    EXPECT_EQ(2 * GetActiveDataCenterCount(), std::ssize(mutations.ChangedNodeUserTags));
    EXPECT_EQ(2 * GetActiveDataCenterCount(), std::ssize(mutations.ChangedStates["bigd"]->SpareNodeAssignments));
}

TEST_P(TNodeTagsFilterManagerTest, SpareNodesExhausted)
{
    const int SlotCount = 5;
    auto input = GenerateInputContext(0, SlotCount);
    auto dataCenters = GetDataCenters(input);
    input.Bundles["bigd"]->EnableNodeTagFilterManagement = true;
    input.Bundles["bigd"]->EnableTabletCellManagement = false;
    GenerateTabletCellsForBundle(input, "bigd", 20 * GetActiveDataCenterCount());

    // Generate Spare nodes
    auto zoneInfo = input.Zones["default-zone"];
    zoneInfo->SpareTargetConfig->TabletNodeCount = 3 * GetDataCenterCount();

    for (const std::string& dataCenter : dataCenters) {
        GenerateNodesForBundle(input, SpareBundleName, 3, {.SlotCount = SlotCount, .DC = dataCenter});
    }

    TSchedulerMutations mutations;
    ScheduleBundles(input, &mutations);

    CheckEmptyAlerts(mutations);
    EXPECT_EQ(3 * GetActiveDataCenterCount(), std::ssize(mutations.ChangedDecommissionedFlag));
    EXPECT_EQ(3 * GetActiveDataCenterCount(), std::ssize(mutations.ChangedNodeUserTags));

    for (auto& [nodeName, tags] : mutations.ChangedNodeUserTags) {
        input.TabletNodes[nodeName]->UserTags = tags;
        input.TabletNodes[nodeName]->Decommissioned = mutations.ChangedDecommissionedFlag[nodeName];
    }
    ApplyChangedStates(&input, mutations);

    mutations = TSchedulerMutations{};
    ScheduleBundles(input, &mutations);

    EXPECT_EQ(GetActiveDataCenterCount(), std::ssize(mutations.AlertsToFire));
    EXPECT_EQ(mutations.AlertsToFire.front().Id, "no_free_spare_nodes");
}

TEST_P(TNodeTagsFilterManagerTest, SpareNodesOffline)
{
    const int SlotCount = 5;
    auto input = GenerateInputContext(0, SlotCount);
    auto dataCenters = GetDataCenters(input);
    input.Bundles["bigd"]->EnableNodeTagFilterManagement = true;
    input.Bundles["bigd"]->EnableTabletCellManagement = false;

    GenerateTabletCellsForBundle(input, "bigd", 10 * GetActiveDataCenterCount());

    // Generate Spare nodes
    auto zoneInfo = input.Zones["default-zone"];
    zoneInfo->SpareTargetConfig->TabletNodeCount = 3 * GetDataCenterCount();

    THashSet<std::string> aliveSpare;

    for (const std::string& dataCenter : dataCenters) {
        auto spareNodes = GenerateNodesForBundle(input, SpareBundleName, 3, {.SlotCount = SlotCount, .DC = dataCenter});
        auto dcAliveSpare = GetRandomElements(spareNodes, 1);
        aliveSpare.insert(dcAliveSpare.begin(), dcAliveSpare.end());

        for (const auto& spareNode : spareNodes) {
            if (dcAliveSpare.count(spareNode) == 0) {
                input.TabletNodes[spareNode]->State = InstanceStateOffline;
                input.TabletNodes[spareNode]->LastSeenTime = TInstant::Now();
            }
        }
    }

    TSchedulerMutations mutations;
    ScheduleBundles(input, &mutations);

    CheckEmptyAlerts(mutations);
    EXPECT_EQ(GetActiveDataCenterCount(), std::ssize(mutations.ChangedDecommissionedFlag));
    EXPECT_EQ(GetActiveDataCenterCount(), std::ssize(mutations.ChangedNodeUserTags));

    for (auto& [nodeName, tags] : mutations.ChangedNodeUserTags) {
        input.TabletNodes[nodeName]->UserTags = tags;
        input.TabletNodes[nodeName]->Decommissioned = mutations.ChangedDecommissionedFlag[nodeName];

        EXPECT_TRUE(aliveSpare.count(nodeName) != 0);
    }
    ApplyChangedStates(&input, mutations);

    mutations = TSchedulerMutations{};
    ScheduleBundles(input, &mutations);

    EXPECT_EQ(GetActiveDataCenterCount(), std::ssize(mutations.AlertsToFire));
    EXPECT_EQ(mutations.AlertsToFire.front().Id, "no_free_spare_nodes");
}

TEST_P(TNodeTagsFilterManagerTest, SpareNodesWentOfflineAfterAssigning)
{
    const int SlotCount = 5;
    auto input = GenerateInputContext(0, SlotCount);
    auto dataCenters = GetDataCenters(input);
    input.Bundles["bigd"]->EnableNodeTagFilterManagement = true;
    input.Bundles["bigd"]->EnableTabletCellManagement = false;
    auto bundleNodeTagFilter = input.Bundles["bigd"]->NodeTagFilter;

    GenerateTabletCellsForBundle(input, "bigd", SlotCount * GetActiveDataCenterCount());

    // Generate Spare nodes
    auto zoneInfo = input.Zones["default-zone"];
    zoneInfo->SpareTargetConfig->TabletNodeCount = 3 * GetDataCenterCount();

    THashSet<std::string> usingSpareNode;
    int dataCenterIndex = 0;
    for (const std::string& dataCenter : dataCenters) {
        auto spareNodes = GenerateNodesForBundle(input, SpareBundleName, 3, {.SlotCount = SlotCount, .DC = dataCenter});
        if (++dataCenterIndex > GetActiveDataCenterCount()) {
            break;
        }

        auto dcUsingSpareNode = GetRandomElements(spareNodes, 1);
        usingSpareNode.insert(dcUsingSpareNode.begin(), dcUsingSpareNode.end());

        for (const auto& spareNode : dcUsingSpareNode) {
            const auto& nodeInfo = GetOrCrash(input.TabletNodes, spareNode);
            nodeInfo->UserTags = { bundleNodeTagFilter };
            nodeInfo->Decommissioned = false;
        }
    }

    TSchedulerMutations mutations;
    ScheduleBundles(input, &mutations);

    CheckEmptyAlerts(mutations);
    EXPECT_EQ(0, std::ssize(mutations.ChangedDecommissionedFlag));
    EXPECT_EQ(0, std::ssize(mutations.ChangedNodeUserTags));

    // Using spare node went offline
    for (const auto& spareNode : usingSpareNode) {
        const auto& nodeInfo = GetOrCrash(input.TabletNodes, spareNode);
        nodeInfo->State = InstanceStateOffline;
        nodeInfo->LastSeenTime = TInstant::Now();
    }
    ApplyChangedStates(&input, mutations);

    mutations = {};
    ScheduleBundles(input, &mutations);

    CheckEmptyAlerts(mutations);
    EXPECT_EQ(GetActiveDataCenterCount(), std::ssize(mutations.ChangedDecommissionedFlag));
    EXPECT_EQ(GetActiveDataCenterCount(), std::ssize(mutations.ChangedNodeUserTags));

    for (auto& [nodeName, tags] : mutations.ChangedNodeUserTags) {
        input.TabletNodes[nodeName]->UserTags = tags.Mutation;
        input.TabletNodes[nodeName]->Decommissioned = mutations.ChangedDecommissionedFlag[nodeName];

        EXPECT_TRUE(usingSpareNode.count(nodeName) == 0);
    }
}

TEST_P(TNodeTagsFilterManagerTest, SpareNodesDecommissionedAfterAssigning)
{
    const int SlotCount = 5;
    auto input = GenerateInputContext(0, SlotCount);
    auto dataCenters = GetDataCenters(input);
    input.Bundles["bigd"]->EnableNodeTagFilterManagement = true;
    input.Bundles["bigd"]->EnableTabletCellManagement = false;
    auto bundleNodeTagFilter = input.Bundles["bigd"]->NodeTagFilter;

    GenerateTabletCellsForBundle(input, "bigd", SlotCount * GetActiveDataCenterCount());

    // Generate Spare nodes
    auto zoneInfo = input.Zones["default-zone"];
    zoneInfo->SpareTargetConfig->TabletNodeCount = 3 * GetDataCenterCount();
    THashSet<std::string> activeDataCenters;
    THashSet<std::string> usingSpareNode;
    int dataCenterIndex = 0;

    for (const auto& dataCenter : dataCenters) {
        auto spareNodes = GenerateNodesForBundle(input, SpareBundleName, 3, {.SlotCount = SlotCount, .DC = dataCenter});
        if (++dataCenterIndex > GetActiveDataCenterCount()) {
            break;
        }

        auto dcUsingSpareNode = GetRandomElements(spareNodes, 1);
        usingSpareNode.insert(dcUsingSpareNode.begin(), dcUsingSpareNode.end());
        activeDataCenters.insert(dataCenter);

        for (const auto& spareNode : dcUsingSpareNode) {
            const auto& nodeInfo = GetOrCrash(input.TabletNodes, spareNode);
            nodeInfo->UserTags = { bundleNodeTagFilter };
            nodeInfo->Decommissioned = false;
        }
    }

    TSchedulerMutations mutations;
    ScheduleBundles(input, &mutations);

    CheckEmptyAlerts(mutations);
    EXPECT_EQ(0, std::ssize(mutations.ChangedDecommissionedFlag));
    EXPECT_EQ(0, std::ssize(mutations.ChangedNodeUserTags));

    // Using spare node were externally decommissioned
    for (const auto& spareNode : usingSpareNode) {
        const auto& nodeInfo = GetOrCrash(input.TabletNodes, spareNode);
        nodeInfo->Decommissioned = true;
    }
    ApplyChangedStates(&input, mutations);

    mutations = {};
    ScheduleBundles(input, &mutations);

    EXPECT_EQ(GetActiveDataCenterCount(), std::ssize(mutations.AlertsToFire));
    for (const auto& alert : mutations.AlertsToFire) {
        EXPECT_EQ(alert.Id, "externally_decommissioned_spare_nodes");
    }

    EXPECT_EQ(GetActiveDataCenterCount(), std::ssize(mutations.ChangedDecommissionedFlag));
    EXPECT_EQ(GetActiveDataCenterCount(), std::ssize(mutations.ChangedNodeUserTags));

    for (auto& [nodeName, tags] : mutations.ChangedNodeUserTags) {
        const auto& nodeInfo = GetOrCrash(input.TabletNodes, nodeName);
        nodeInfo->UserTags = tags.Mutation;
        nodeInfo->Decommissioned = mutations.ChangedDecommissionedFlag[nodeName];

        EXPECT_TRUE(activeDataCenters.count(*nodeInfo->BundleControllerAnnotations->DataCenter) != 0);
        EXPECT_TRUE(usingSpareNode.count(nodeName) == 0);
    }

    ApplyChangedStates(&input, mutations);
    mutations = {};
    ScheduleBundles(input, &mutations);

    EXPECT_EQ(GetActiveDataCenterCount(), std::ssize(mutations.AlertsToFire));
    EXPECT_EQ(mutations.AlertsToFire.front().Id, "externally_decommissioned_spare_nodes");

    for (const std::string& dataCenter : activeDataCenters) {
        const auto& spareNodesInfo = input.ZoneToSpareNodes["default-zone"][dataCenter];
        EXPECT_EQ(1, std::ssize(spareNodesInfo.FreeNodes));
        EXPECT_EQ(1, std::ssize(spareNodesInfo.UsedByBundle.at("bigd")));
        EXPECT_EQ(1, std::ssize(spareNodesInfo.ExternallyDecommissioned));
    }
}

TEST_P(TNodeTagsFilterManagerTest, SpareNodesWentOfflineDuringAssigning)
{
    const int SlotCount = 5;
    auto input = GenerateInputContext(GetDataCenterCount(), SlotCount);
    auto dataCenters = GetDataCenters(input);
    auto& bundleInfo = input.Bundles["bigd"];
    bundleInfo->EnableNodeTagFilterManagement = true;
    bundleInfo->TargetConfig->MemoryLimits->TabletStatic = 212212;

    for (const std::string& dataCenter : dataCenters) {
        GenerateNodeAllocationsForBundle(input, "bigd", GetDataCenterCount(), dataCenter);
    }
    GenerateTabletCellsForBundle(input, "bigd", 5 * GetActiveDataCenterCount());

    // Generate Spare nodes
    auto zoneInfo = input.Zones["default-zone"];
    zoneInfo->SpareTargetConfig->TabletNodeCount = 3 * GetDataCenterCount();
    for (const std::string& dataCenter : dataCenters) {
        auto spareNodes = GenerateNodesForBundle(input, SpareBundleName, 3, {.SlotCount = 15, .DC = dataCenter});
    }

    TSchedulerMutations mutations;
    ScheduleBundles(input, &mutations);

    CheckEmptyAlerts(mutations);
    EXPECT_EQ(GetActiveDataCenterCount(), std::ssize(mutations.ChangedStates["bigd"]->SpareNodeAssignments));
    EXPECT_TRUE(mutations.ChangedStates["bigd"]->BundleNodeReleasements.empty());
    EXPECT_TRUE(mutations.ChangedStates["bigd"]->BundleNodeAssignments.empty());
    EXPECT_TRUE(mutations.ChangedStates["bigd"]->SpareNodeReleasements.empty());

    EXPECT_EQ(GetActiveDataCenterCount(), std::ssize(mutations.ChangedDecommissionedFlag));
    EXPECT_EQ(GetActiveDataCenterCount(), std::ssize(mutations.ChangedNodeUserTags));

    ApplyChangedStates(&input, mutations);
    THashSet<std::string> assigningSpare;

    for (const auto& [nodeName, tags] : mutations.ChangedNodeUserTags) {
        assigningSpare.insert(nodeName);
        const auto& nodeInfo = GetOrCrash(input.TabletNodes, nodeName);
        nodeInfo->UserTags = tags.Mutation;
        nodeInfo->Decommissioned = mutations.ChangedDecommissionedFlag[nodeName];
        // Set wrong settings
        nodeInfo->TabletSlots.clear();
        nodeInfo->Statistics->Memory->TabletStatic->Limit = 212;
    }

    mutations = TSchedulerMutations{};
    ScheduleBundles(input, &mutations);

    // Nothing happen until node prepared (applied dyn config)
    EXPECT_EQ(0, std::ssize(mutations.ChangedStates));
    EXPECT_EQ(0, std::ssize(mutations.ChangedDecommissionedFlag));
    EXPECT_EQ(0, std::ssize(mutations.ChangedNodeUserTags));

    // Here our spare nodes tragically went offline.
    for (const auto& node : assigningSpare) {
        input.TabletNodes[node]->State = InstanceStateOffline;
        input.TabletNodes[node]->LastSeenTime = TInstant::Now();
    }

    mutations = TSchedulerMutations{};
    ScheduleBundles(input, &mutations);

    // At this point we expect the followings:
    // - Old spare node assignment should be finished
    // - New node assignment should be started

    EXPECT_EQ(2 * GetActiveDataCenterCount(), std::ssize(mutations.ChangedStates["bigd"]->SpareNodeAssignments));
    EXPECT_EQ(2 * GetActiveDataCenterCount(), std::ssize(mutations.ChangedDecommissionedFlag));
    EXPECT_EQ(GetActiveDataCenterCount(), std::ssize(mutations.ChangedNodeUserTags));
    EXPECT_TRUE(mutations.ChangedStates["bigd"]->BundleNodeReleasements.empty());
    EXPECT_TRUE(mutations.ChangedStates["bigd"]->BundleNodeAssignments.empty());
    EXPECT_TRUE(mutations.ChangedStates["bigd"]->SpareNodeReleasements.empty());

    for (const auto& node : assigningSpare) {
        EXPECT_TRUE(mutations.ChangedStates["bigd"]->SpareNodeAssignments.count(node) != 0);
    }

    for (const auto& [nodeName, decommissioned] : mutations.ChangedDecommissionedFlag) {
        const auto& nodeInfo = GetOrCrash(input.TabletNodes, nodeName);
        nodeInfo->Decommissioned = decommissioned;
    }

    for (const auto& [nodeName, tags] : mutations.ChangedNodeUserTags) {
        const auto& nodeInfo = GetOrCrash(input.TabletNodes, nodeName);
        nodeInfo->UserTags = tags.Mutation;
    }

    ApplyChangedStates(&input, mutations);
    mutations = TSchedulerMutations{};
    ScheduleBundles(input, &mutations);

    CheckEmptyAlerts(mutations);
    EXPECT_EQ(GetActiveDataCenterCount(), std::ssize(mutations.ChangedStates["bigd"]->SpareNodeAssignments));
    EXPECT_EQ(0, std::ssize(mutations.ChangedDecommissionedFlag));
    EXPECT_EQ(0, std::ssize(mutations.ChangedNodeUserTags));

    for (const auto& node : assigningSpare) {
        EXPECT_TRUE(mutations.ChangedStates["bigd"]->SpareNodeAssignments.count(node) == 0);
    }

    EXPECT_TRUE(mutations.ChangedStates["bigd"]->BundleNodeReleasements.empty());
    EXPECT_TRUE(mutations.ChangedStates["bigd"]->BundleNodeAssignments.empty());
    EXPECT_TRUE(mutations.ChangedStates["bigd"]->SpareNodeReleasements.empty());
}

TEST_P(TNodeTagsFilterManagerTest, SpareNodesWentOfflineDuringReleasing)
{
    const int SlotCount = 5;
    auto input = GenerateInputContext(GetDataCenterCount(), SlotCount);
    auto dataCenters = GetDataCenters(input);
    input.Bundles["bigd"]->EnableNodeTagFilterManagement = true;
    auto bundleNodeTagFilter = input.Bundles["bigd"]->NodeTagFilter;

    for (const std::string& dataCenter : dataCenters) {
        GenerateNodeAllocationsForBundle(input, "bigd", 1, dataCenter);
    }

    GenerateTabletCellsForBundle(input, "bigd", 5 * GetActiveDataCenterCount());

    // Generate Spare nodes
    auto zoneInfo = input.Zones["default-zone"];

    THashSet<std::string> usingSpareNode;

    zoneInfo->SpareTargetConfig->TabletNodeCount = 3 * GetDataCenterCount();
    THashSet<std::string> activeDataCenters;
    int dataCenterIndex = 0;
    for (const std::string& dataCenter : dataCenters) {
        auto flags = TGenerateNodeOptions{.SlotCount = SlotCount, .DC = dataCenter};
        auto spareNodes = GenerateNodesForBundle(input, SpareBundleName, 3, flags);
        if (++dataCenterIndex > GetActiveDataCenterCount()) {
            break;
        }

        activeDataCenters.insert(dataCenter);
        auto dcUsingSpareNode = GetRandomElements(spareNodes, 1);
        for (const auto& spareNode : dcUsingSpareNode) {
            usingSpareNode.insert(spareNode);
            const auto& nodeInfo = GetOrCrash(input.TabletNodes, spareNode);
            nodeInfo->UserTags = { bundleNodeTagFilter };
            nodeInfo->Decommissioned = false;
        }
    }

    TSchedulerMutations mutations;
    ScheduleBundles(input, &mutations);

    CheckEmptyAlerts(mutations);
    EXPECT_EQ(0, std::ssize(mutations.ChangedDecommissionedFlag));
    EXPECT_EQ(0, std::ssize(mutations.ChangedNodeUserTags));

    // Populate slots with cell peers.
    for (const auto& spareNode : usingSpareNode) {
        SetTabletSlotsState(input, spareNode, PeerStateLeading);
    }

    EXPECT_EQ(std::ssize(activeDataCenters), GetActiveDataCenterCount());
    EXPECT_EQ(std::ssize(usingSpareNode), GetActiveDataCenterCount());

    // Add new node to bundle
    for (const auto& dataCenter : activeDataCenters) {
        auto flags = TGenerateNodeOptions{.SetFilterTag = true, .SlotCount = SlotCount, .DC = dataCenter};
        auto nodeNames = GenerateNodesForBundle(input, "bigd", 1, flags);
    }

    mutations = {};
    ScheduleBundles(input, &mutations);

    // Start releasing spare node
    EXPECT_EQ(GetActiveDataCenterCount(), std::ssize(mutations.ChangedDecommissionedFlag));
    EXPECT_EQ(GetActiveDataCenterCount(), std::ssize(mutations.ChangedStates.at("bigd")->SpareNodeReleasements));

    for (const auto& [nodeName, decommission] : mutations.ChangedDecommissionedFlag) {
        EXPECT_TRUE(usingSpareNode.count(nodeName) != 0);
        EXPECT_TRUE(decommission);
        input.TabletNodes[nodeName]->Decommissioned = decommission;
    }

    ApplyChangedStates(&input, mutations);
    mutations = {};
    ScheduleBundles(input, &mutations);

    // Nothing happens until spare node is populated with cells
    EXPECT_EQ(0, std::ssize(mutations.ChangedDecommissionedFlag));
    EXPECT_EQ(0, std::ssize(mutations.ChangedNodeUserTags));
    EXPECT_EQ(0u, mutations.ChangedStates.count("bigd"));

    // Using spare node went offline
    for (const auto& spareNode : usingSpareNode) {
        const auto& nodeInfo = GetOrCrash(input.TabletNodes, spareNode);
        nodeInfo->State = InstanceStateOffline;
        nodeInfo->LastSeenTime = TInstant::Now();
        nodeInfo->TabletSlots.clear();
    }

    mutations = {};
    ScheduleBundles(input, &mutations);

    EXPECT_EQ(GetActiveDataCenterCount(), std::ssize(mutations.ChangedNodeUserTags));
    EXPECT_EQ(0u, mutations.ChangedStates.count("bigd"));

    mutations = {};
    ScheduleBundles(input, &mutations);
    for (auto& [nodeName, tags] : mutations.ChangedNodeUserTags) {
        EXPECT_TRUE(usingSpareNode.count(nodeName) != 0);
        EXPECT_TRUE(tags.Mutation.count(bundleNodeTagFilter) == 0);
        input.TabletNodes[nodeName]->UserTags = tags;
    }
    ApplyChangedStates(&input, mutations);

    mutations = {};
    ScheduleBundles(input, &mutations);

    CheckEmptyAlerts(mutations);
    EXPECT_EQ(0, std::ssize(mutations.ChangedDecommissionedFlag));
    EXPECT_EQ(0, std::ssize(mutations.ChangedNodeUserTags));
    EXPECT_EQ(0, std::ssize(mutations.ChangedStates["bigd"]->SpareNodeReleasements));
}

TEST_P(TNodeTagsFilterManagerTest, MultiPeerBundleLookingForSpare)
{
    auto input = GenerateInputContext(0, 5);
    auto dataCenters = GetDataCenters(input);

    auto& bundleInfo = input.Bundles["bigd"];
    bundleInfo->EnableNodeTagFilterManagement = true;

    THashSet<std::string> activeDataCenters;
    int dataCenterIndex = 0;

    for (const std::string& dataCenter : dataCenters) {
        bool setNodeTagFilter = ++dataCenterIndex <= GetActiveDataCenterCount();
        if (setNodeTagFilter) {
            activeDataCenters.insert(dataCenter);
        }

        GenerateNodesForBundle(input, "bigd", 1, {.SetFilterTag = setNodeTagFilter, .DC = dataCenter});
    }

    EXPECT_EQ(std::ssize(activeDataCenters), GetActiveDataCenterCount());

    static constexpr int PeerCount = 3;
    GenerateTabletCellsForBundle(input, "bigd", 5 * GetActiveDataCenterCount(), PeerCount);
    bundleInfo->Options->PeerCount = PeerCount;
    bundleInfo->TargetConfig->MemoryLimits->TabletStatic = 212212;

    // Generate Spare nodes
    auto zoneInfo = input.Zones["default-zone"];
    zoneInfo->SpareTargetConfig->TabletNodeCount = 4 * GetDataCenterCount();

    THashSet<std::string> usingSpareNode;

    for (const std::string& dataCenter : dataCenters) {
        auto spareNodes = GenerateNodesForBundle(input, SpareBundleName, 4, {.SlotCount = 0, .DC = dataCenter});

        for (const auto& nodeName : spareNodes) {
            const auto& nodeInfo = GetOrCrash(input.TabletNodes, nodeName);
            nodeInfo->TabletSlots.clear();
        }
    }

    TSchedulerMutations mutations;
    ScheduleBundles(input, &mutations);

    EXPECT_EQ(0, std::ssize(mutations.NewDeallocations));

    EXPECT_EQ(2 * GetActiveDataCenterCount(), std::ssize(mutations.ChangedDecommissionedFlag));
    EXPECT_EQ(2 * GetActiveDataCenterCount(), std::ssize(mutations.ChangedNodeUserTags));

    for (const std::string& dataCenter : activeDataCenters) {
        EXPECT_EQ(2, std::ssize(input.ZoneToSpareNodes["default-zone"][dataCenter].FreeNodes));
    }

    ApplyChangedStates(&input, mutations);

    mutations = TSchedulerMutations{};
    ScheduleBundles(input, &mutations);

    for (const auto& dataCenter : activeDataCenters) {
        auto& zoneSpare = input.ZoneToSpareNodes["default-zone"][dataCenter];
        EXPECT_EQ(2, std::ssize(zoneSpare.FreeNodes));
        EXPECT_EQ(2, std::ssize(zoneSpare.UsedByBundle.at("bigd")));
        EXPECT_EQ(0, std::ssize(zoneSpare.ReleasingByBundle));
    }
}

TEST_P(TNodeTagsFilterManagerTest, ReleasingExtraSpareNodes)
{
    const int SlotCount = 5;
    auto input = GenerateInputContext(GetDataCenterCount(), SlotCount);
    auto dataCenters = GetDataCenters(input);
    input.Bundles["bigd"]->EnableNodeTagFilterManagement = true;
    auto bundleNodeTagFilter = input.Bundles["bigd"]->NodeTagFilter;

    for (const std::string& dataCenter : dataCenters) {
        GenerateNodeAllocationsForBundle(input, "bigd", 1, dataCenter);
    }
    GenerateTabletCellsForBundle(input, "bigd", 15 * GetActiveDataCenterCount());

    // Generate Spare nodes
    auto zoneInfo = input.Zones["default-zone"];
    THashSet<std::string> usingSpareNode;

    zoneInfo->SpareTargetConfig->TabletNodeCount = 5 * GetDataCenterCount();
    for (const std::string& dataCenter : dataCenters) {
        auto flags = TGenerateNodeOptions{.SlotCount = SlotCount, .DC = dataCenter};
        auto spareNodes = GenerateNodesForBundle(input, SpareBundleName, 5, flags);

        auto dcUsingSpareNode = GetRandomElements(spareNodes, 3);
        for (const auto& spareNode : dcUsingSpareNode) {
            usingSpareNode.insert(spareNode);
            const auto& nodeInfo = GetOrCrash(input.TabletNodes, spareNode);
            nodeInfo->UserTags = { bundleNodeTagFilter };
            nodeInfo->Decommissioned = false;
        }
    }

    TSchedulerMutations mutations;
    ScheduleBundles(input, &mutations);

    CheckEmptyAlerts(mutations);
    EXPECT_EQ(3 * zoneInfo->RedundantDataCenterCount, std::ssize(mutations.ChangedDecommissionedFlag));

    THashSet<std::string> releasingDC;
    for (const auto& [nodeName, _] : mutations.ChangedDecommissionedFlag) {
        const auto& nodeInfo = GetOrCrash(input.TabletNodes, nodeName);
        releasingDC.insert(*nodeInfo->BundleControllerAnnotations->DataCenter);
    }

    // Releasing data centers are all from single datacenter.
    EXPECT_EQ(zoneInfo->RedundantDataCenterCount, std::ssize(releasingDC));
}

////////////////////////////////////////////////////////////////////////////////

INSTANTIATE_TEST_SUITE_P(
    TBundleSchedulerTest,
    TBundleSchedulerTest,
    ::testing::Values(
        std::tuple(EZoneSetup::Simple, 1),
        std::tuple(EZoneSetup::MultiCluster, 3))
);

INSTANTIATE_TEST_SUITE_P(
    TNodeTagsFilterManagerTest,
    TNodeTagsFilterManagerTest,
    ::testing::Values(
        std::tuple(EZoneSetup::Simple, 1),
        std::tuple(EZoneSetup::MultiCluster, 3))
);

INSTANTIATE_TEST_SUITE_P(
    TProxyRoleManagementTest,
    TProxyRoleManagementTest,
    ::testing::Values(
        std::tuple(EZoneSetup::Simple, 1),
        std::tuple(EZoneSetup::MultiCluster, 3))
);

////////////////////////////////////////////////////////////////////////////////

TEST(TDataCentersPriorityTest, AlphaNumDC)
{
    constexpr int SlotCount = 5;
    constexpr int PerDataCenterCount = 3;

    auto input = GenerateMultiDCInputContext(3 * PerDataCenterCount, SlotCount);
    auto dataCenters = THashSet<std::string>{"dc-1", "dc-2", "dc-3"};
    input.Bundles["bigd"]->EnableNodeTagFilterManagement = true;
    auto bundleNodeTagFilter = input.Bundles["bigd"]->NodeTagFilter;

    // Generate Spare nodes
    auto zoneInfo = input.Zones["default-zone"];
    zoneInfo->SpareTargetConfig->TabletNodeCount = 5 * dataCenters.size();

    // Add new node to bundle
    for (const auto& dataCenter : dataCenters) {
        auto flags = TGenerateNodeOptions{.SetFilterTag = false, .SlotCount = SlotCount, .DC = dataCenter};
        GenerateNodesForBundle(input, "bigd", PerDataCenterCount, flags);
        GenerateNodesForBundle(input, SpareBundleName, 5, {.DC = dataCenter});
    }

    GenerateTabletCellsForBundle(input, "bigd", SlotCount * PerDataCenterCount * 2);

    TSchedulerMutations mutations;
    ScheduleBundles(input, &mutations);

    CheckEmptyAlerts(mutations);
    const auto& assignments = mutations.ChangedStates.at("bigd")->BundleNodeAssignments;
    EXPECT_EQ(6, std::ssize(assignments));

    THashSet<std::string> assigningDC;
    for (const auto& [nodeName, _] : assignments) {
        const auto& nodeInfo = GetOrCrash(input.TabletNodes, nodeName);
        assigningDC.insert(*nodeInfo->BundleControllerAnnotations->DataCenter);
    }

    // Releasing data centers are all from single datacenter.
    EXPECT_EQ(2, std::ssize(assigningDC));
    EXPECT_EQ(assigningDC, THashSet<std::string>({"dc-1", "dc-2"}));
}

TEST(TDataCentersPriorityTest, Feasibility)
{
    constexpr int SlotCount = 5;

    auto input = GenerateMultiDCInputContext(3, SlotCount);
    auto dataCenters = THashSet<std::string>{"dc-1", "dc-2", "dc-3"};
    input.Bundles["bigd"]->EnableNodeTagFilterManagement = true;
    auto bundleNodeTagFilter = input.Bundles["bigd"]->NodeTagFilter;

    // Generate Spare nodes
    auto zoneInfo = input.Zones["default-zone"];
    zoneInfo->SpareTargetConfig->TabletNodeCount = 5 * dataCenters.size();

    // Add new node to bundle
    std::string offlineDC = *GetRandomElements(dataCenters, 1).begin();

    for (const auto& dataCenter : dataCenters) {
        auto flags = TGenerateNodeOptions{.SetFilterTag = true, .SlotCount = SlotCount, .DC = dataCenter};
        auto nodes = GenerateNodesForBundle(input, "bigd", 1, flags);
        auto spareNodes = GenerateNodesForBundle(input, SpareBundleName, 5, {.DC = dataCenter});

        if (dataCenter != offlineDC) {
            continue;
        }

        for (auto& nodeName : spareNodes) {
            auto& nodeInfo = GetOrCrash(input.TabletNodes, nodeName);
            nodeInfo->State = InstanceStateOffline;
        }
    }

    GenerateTabletCellsForBundle(input, "bigd", SlotCount * 6);

    TSchedulerMutations mutations;
    ScheduleBundles(input, &mutations);

    CheckEmptyAlerts(mutations);
    EXPECT_EQ(0, std::ssize(mutations.ChangedStates.at("bigd")->BundleNodeAssignments));
    EXPECT_EQ(4, std::ssize(mutations.ChangedStates.at("bigd")->SpareNodeAssignments));

    THashSet<std::string> assigningDC;
    for (const auto& [nodeName, _] : mutations.ChangedStates.at("bigd")->SpareNodeAssignments) {
        const auto& nodeInfo = GetOrCrash(input.TabletNodes, nodeName);
        assigningDC.insert(*nodeInfo->BundleControllerAnnotations->DataCenter);
    }

    // Releasing data centers are all from single datacenter.
    EXPECT_EQ(2, std::ssize(assigningDC));
    dataCenters.erase(offlineDC);
    EXPECT_EQ(assigningDC, dataCenters);
}

TEST(TDataCentersPriorityTest, Forbidden)
{
    constexpr int SlotCount = 5;

    auto input = GenerateMultiDCInputContext(9, SlotCount);
    auto dataCenters = THashSet<std::string>{"dc-1", "dc-2", "dc-3"};
    input.Bundles["bigd"]->EnableNodeTagFilterManagement = true;
    auto bundleNodeTagFilter = input.Bundles["bigd"]->NodeTagFilter;

    // Generate Spare nodes
    auto zoneInfo = input.Zones["default-zone"];

    // Add new node to bundle
    auto offlineDC = *GetRandomElements(dataCenters, 1).begin();

    for (const auto& dataCenter : dataCenters) {
        auto flags = TGenerateNodeOptions{.SetFilterTag = false, .SlotCount = SlotCount, .DC = dataCenter};
        GenerateNodesForBundle(input, "bigd", 3, flags);
    }

    zoneInfo->DataCenters[offlineDC]->Forbidden = true;

    GenerateTabletCellsForBundle(input, "bigd", SlotCount * 6);

    TSchedulerMutations mutations;
    ScheduleBundles(input, &mutations);

    EXPECT_EQ(1, std::ssize(mutations.AlertsToFire));
    EXPECT_EQ(mutations.AlertsToFire.front().Id, "dc_is_forbidden");

    EXPECT_EQ(6, std::ssize(mutations.ChangedStates.at("bigd")->BundleNodeAssignments));

    THashSet<std::string> assigningDC;
    for (const auto& [nodeName, _] : mutations.ChangedStates.at("bigd")->BundleNodeAssignments) {
        const auto& nodeInfo = GetOrCrash(input.TabletNodes, nodeName);
        assigningDC.insert(*nodeInfo->BundleControllerAnnotations->DataCenter);
    }

    // Releasing data centers are all from single datacenter.
    EXPECT_EQ(2, std::ssize(assigningDC));
    dataCenters.erase(offlineDC);
    EXPECT_EQ(assigningDC, dataCenters);
}

TEST(TDataCentersPriorityTest, PerBundleForbidden)
{
    constexpr int SlotCount = 5;

    auto input = GenerateMultiDCInputContext(9, SlotCount);
    auto dataCenters = THashSet<std::string>{"dc-1", "dc-2", "dc-3"};
    input.Bundles["bigd"]->EnableNodeTagFilterManagement = true;
    auto bundleNodeTagFilter = input.Bundles["bigd"]->NodeTagFilter;

    // Add new node to bundle
    std::string offlineDC = *GetRandomElements(dataCenters, 1).begin();

    input.Bundles["bigd"]->TargetConfig->ForbiddenDataCenters = { offlineDC };

    for (const auto& dataCenter : dataCenters) {
        auto flags = TGenerateNodeOptions{.SetFilterTag = false, .SlotCount = SlotCount, .DC = dataCenter};
        GenerateNodesForBundle(input, "bigd", 3, flags);
    }

    GenerateTabletCellsForBundle(input, "bigd", SlotCount * 6);

    TSchedulerMutations mutations;
    ScheduleBundles(input, &mutations);

    EXPECT_EQ(6, std::ssize(mutations.ChangedStates.at("bigd")->BundleNodeAssignments));

    THashSet<std::string> assigningDC;
    for (const auto& [nodeName, _] : mutations.ChangedStates.at("bigd")->BundleNodeAssignments) {
        const auto& nodeInfo = GetOrCrash(input.TabletNodes, nodeName);
        assigningDC.insert(*nodeInfo->BundleControllerAnnotations->DataCenter);
    }

    // Releasing data centers are all from single datacenter.
    EXPECT_EQ(2, std::ssize(assigningDC));
    dataCenters.erase(offlineDC);
    EXPECT_EQ(assigningDC, dataCenters);

    EXPECT_EQ(1, std::ssize(mutations.AlertsToFire));
    EXPECT_EQ(mutations.AlertsToFire.front().Id, "bundle_has_forbidden_dc");
}

TEST(TDataCentersPriorityTest, DisruptionMinimizing)
{
    constexpr int SlotCount = 5;
    auto input = GenerateMultiDCInputContext(9, SlotCount);
    auto dataCenters = THashSet<std::string>{"dc-1", "dc-2", "dc-3"};
    input.Bundles["bigd"]->EnableNodeTagFilterManagement = true;
    auto bundleNodeTagFilter = input.Bundles["bigd"]->NodeTagFilter;

    // Generate Spare nodes
    auto zoneInfo = input.Zones["default-zone"];

    // Add new node to bundle
    std::string offlineDC = *GetRandomElements(dataCenters, 1).begin();

    for (const auto& dataCenter : dataCenters) {
        auto flags = TGenerateNodeOptions{.SetFilterTag = false, .SlotCount = SlotCount, .DC = dataCenter};
        auto nodes = GenerateNodesForBundle(input, "bigd", 3, flags);

        if (dataCenter == offlineDC) {
            continue;
        }

        for (auto& nodeName : GetRandomElements(nodes, 2)) {
            auto& nodeInfo = GetOrCrash(input.TabletNodes, nodeName);
            nodeInfo->UserTags = { bundleNodeTagFilter };
            nodeInfo->Decommissioned = false;
        }
    }

    GenerateTabletCellsForBundle(input, "bigd", SlotCount * 6);

    TSchedulerMutations mutations;
    ScheduleBundles(input, &mutations);

    CheckEmptyAlerts(mutations);
    EXPECT_EQ(2, std::ssize(mutations.ChangedStates.at("bigd")->BundleNodeAssignments));

    THashSet<std::string> assigningDC;
    for (const auto& [nodeName, _] : mutations.ChangedStates.at("bigd")->BundleNodeAssignments) {
        const auto& nodeInfo = GetOrCrash(input.TabletNodes, nodeName);
        assigningDC.insert(*nodeInfo->BundleControllerAnnotations->DataCenter);
    }

    // Releasing data centers are all from single datacenter.
    EXPECT_EQ(2, std::ssize(assigningDC));
    dataCenters.erase(offlineDC);
    EXPECT_EQ(assigningDC, dataCenters);
}

TEST(TDataCentersPriorityTest, MinimizingTabletMoves)
{
    constexpr int SlotCount = 5;
    auto input = GenerateMultiDCInputContext(9, SlotCount);
    auto dataCenters = THashSet<std::string>{"dc-1", "dc-2", "dc-3"};
    input.Bundles["bigd"]->EnableNodeTagFilterManagement = true;
    auto bundleNodeTagFilter = input.Bundles["bigd"]->NodeTagFilter;

    // Generate Spare nodes
    auto zoneInfo = input.Zones["default-zone"];

    // Add new node to bundle
    std::string offlineDC = *GetRandomElements(dataCenters, 1).begin();

    for (const auto& dataCenter : dataCenters) {
        auto flags = TGenerateNodeOptions{.SetFilterTag = true, .SlotCount = SlotCount, .DC = dataCenter};
        auto nodes = GenerateNodesForBundle(input, "bigd", 3, flags);

        if (dataCenter == offlineDC) {
            continue;
        }

        for (auto& nodeName : nodes) {
            SetTabletSlotsState(input, nodeName, PeerStateLeading);
        }
    }

    GenerateTabletCellsForBundle(input, "bigd", SlotCount * 6);

    TSchedulerMutations mutations;
    ScheduleBundles(input, &mutations);

    CheckEmptyAlerts(mutations);
    EXPECT_EQ(3, std::ssize(mutations.ChangedStates.at("bigd")->BundleNodeReleasements));

    THashSet<std::string> releasingDC;
    for (const auto& [nodeName, _] : mutations.ChangedStates.at("bigd")->BundleNodeReleasements) {
        const auto& nodeInfo = GetOrCrash(input.TabletNodes, nodeName);
        releasingDC.insert(*nodeInfo->BundleControllerAnnotations->DataCenter);
    }

    // Releasing data centers are all from single datacenter.
    EXPECT_EQ(1, std::ssize(releasingDC));
    EXPECT_TRUE(releasingDC.count(offlineDC) != 0);
}


TEST(TDataCentersPriorityTest, ChangeForbiddenSeveralTimes)
{
    NLogging::TLogManager::Get()->ConfigureFromEnv();

    constexpr int SlotCount = 5;

    auto input = GenerateMultiDCInputContext(9, SlotCount);
    auto dataCenters = THashSet<std::string>{"dc-1", "dc-2", "dc-3"};
    input.Bundles["bigd"]->EnableNodeTagFilterManagement = true;
    auto bundleNodeTagFilter = input.Bundles["bigd"]->NodeTagFilter;

    auto zoneInfo = input.Zones["default-zone"];

    for (const auto& dataCenter : dataCenters) {
        auto flags = TGenerateNodeOptions{.SetFilterTag = true, .SlotCount = SlotCount, .DC = dataCenter};
        GenerateNodesForBundle(input, "bigd", 3, flags);
    }

    zoneInfo->DataCenters["dc-1"]->Forbidden = true;

    GenerateTabletCellsForBundle(input, "bigd", SlotCount * 6);

    TSchedulerMutations mutations;
    ScheduleBundles(input, &mutations);

    EXPECT_EQ(1, std::ssize(mutations.AlertsToFire));
    EXPECT_EQ(mutations.AlertsToFire.front().Id, "dc_is_forbidden");

    EXPECT_EQ(3, std::ssize(mutations.ChangedStates.at("bigd")->BundleNodeReleasements));

    for (const auto& [nodeName, _] : mutations.ChangedStates.at("bigd")->BundleNodeReleasements) {
        const auto& nodeInfo = GetOrCrash(input.TabletNodes, nodeName);
        EXPECT_EQ(nodeInfo->BundleControllerAnnotations->DataCenter, "dc-1");
    }

    EXPECT_EQ(3, std::ssize(mutations.ChangedDecommissionedFlag));
    EXPECT_EQ(0, std::ssize(mutations.NewAllocations));
    EXPECT_EQ(0, std::ssize(mutations.NewDeallocations));

    for (const auto& [nodeName, decommissioned] : mutations.ChangedDecommissionedFlag) {
        EXPECT_TRUE(decommissioned);
        const auto& nodeInfo = GetOrCrash(input.TabletNodes, nodeName);
        nodeInfo->Decommissioned = decommissioned;
    }

    zoneInfo->DataCenters["dc-1"]->Forbidden = false;
    zoneInfo->DataCenters["dc-2"]->Forbidden = true;

    ApplyChangedStates(&input, mutations);

    mutations = TSchedulerMutations{};
    ScheduleBundles(input, &mutations);

    // Will not release nodes from dc-2 since dc-1 is not ready.

    EXPECT_EQ(3, std::ssize(mutations.ChangedDecommissionedFlag));
    EXPECT_EQ(0, std::ssize(mutations.ChangedStates.at("bigd")->BundleNodeReleasements));

    for (const auto& [nodeName, decommissioned] : mutations.ChangedDecommissionedFlag) {
        EXPECT_FALSE(decommissioned);
        const auto& nodeInfo = GetOrCrash(input.TabletNodes, nodeName);
        EXPECT_EQ(nodeInfo->BundleControllerAnnotations->DataCenter, "dc-1");
        nodeInfo->Decommissioned = decommissioned;
    }

    ApplyChangedStates(&input, mutations);

    mutations = TSchedulerMutations{};
    ScheduleBundles(input, &mutations);

    // Now dc-1 is ready, releasing nodes from dc-2.

    EXPECT_EQ(3, std::ssize(mutations.ChangedDecommissionedFlag));
    EXPECT_EQ(3, std::ssize(mutations.ChangedStates.at("bigd")->BundleNodeReleasements));

    for (const auto& [nodeName, _] : mutations.ChangedStates.at("bigd")->BundleNodeReleasements) {
        const auto& nodeInfo = GetOrCrash(input.TabletNodes, nodeName);
        EXPECT_EQ(nodeInfo->BundleControllerAnnotations->DataCenter, "dc-2");
    }

    for (const auto& [nodeName, decommissioned] : mutations.ChangedDecommissionedFlag) {
        const auto& nodeInfo = GetOrCrash(input.TabletNodes, nodeName);
        EXPECT_TRUE(decommissioned);
        EXPECT_EQ(nodeInfo->BundleControllerAnnotations->DataCenter, "dc-2");
        nodeInfo->Decommissioned = decommissioned;
    }

    ApplyChangedStates(&input, mutations);
    ScheduleBundles(input, &mutations);
}

TEST(TDataCentersProxyPriorityTest, AlphaNumDC)
{
    constexpr int PerDataCenterCount = 3;
    auto input = GenerateMultiDCInputContext(0, 0, 3 * PerDataCenterCount);
    auto dataCenters = THashSet<std::string>{"dc-1", "dc-2", "dc-3"};
    input.Bundles["bigd"]->EnableRpcProxyManagement = true;

    // Generate Spare nodes
    auto zoneInfo = input.Zones["default-zone"];
    zoneInfo->SpareTargetConfig->RpcProxyCount = 5 * dataCenters.size();

    // Add new node to bundle
    for (const auto& dataCenter : dataCenters) {
        GenerateProxiesForBundle(input, "bigd", PerDataCenterCount, false, dataCenter);
        GenerateProxiesForBundle(input, "spare", 5, false, dataCenter);
    }

    TSchedulerMutations mutations;
    ScheduleBundles(input, &mutations);

    CheckEmptyAlerts(mutations);
    const auto& assignments = mutations.ChangedProxyRole;
    EXPECT_EQ(9, std::ssize(assignments));

    THashSet<std::string> assigningDC;
    for (const auto& [proxyName, role] : assignments) {
        if (role != "bigd") {
            continue;
        }
        const auto& proxyInfo = GetOrCrash(input.RpcProxies, proxyName);
        assigningDC.insert(*proxyInfo->BundleControllerAnnotations->DataCenter);
    }

    EXPECT_EQ(2, std::ssize(assigningDC));
    EXPECT_EQ(assigningDC, THashSet<std::string>({"dc-1", "dc-2"}));
}

TEST(TDataCentersProxyPriorityTest, Feasibility)
{
    constexpr int PerDataCenterCount = 3;

    auto input = GenerateMultiDCInputContext(0, 0, 3 * PerDataCenterCount);
    auto dataCenters = THashSet<std::string>{"dc-1", "dc-2", "dc-3"};
    input.Bundles["bigd"]->EnableRpcProxyManagement = true;

    // Generate Spare nodes
    auto zoneInfo = input.Zones["default-zone"];
    zoneInfo->SpareTargetConfig->TabletNodeCount = 5 * dataCenters.size();

    // Add new node to bundle
    std::string offlineDC = *GetRandomElements(dataCenters, 1).begin();

    for (const auto& dataCenter : dataCenters) {
        GenerateProxiesForBundle(input, "bigd", 1, true, dataCenter);
        auto spareProxies = GenerateProxiesForBundle(input, "spare", 5, false, dataCenter);

        if (dataCenter != offlineDC) {
            continue;
        }

        for (auto& nodeName : spareProxies) {
            auto& proxyInfo = GetOrCrash(input.RpcProxies, nodeName);
            proxyInfo->Alive.Reset();
        }
    }

    TSchedulerMutations mutations;
    ScheduleBundles(input, &mutations);
    CheckEmptyAlerts(mutations);
    const auto& assignments = mutations.ChangedProxyRole;

    THashSet<std::string> assigningDC;
    for (const auto& [proxyName, role] : assignments) {
        if (role != "bigd") {
            continue;
        }
        const auto& proxyInfo = GetOrCrash(input.RpcProxies, proxyName);
        assigningDC.insert(*proxyInfo->BundleControllerAnnotations->DataCenter);
    }

    // Releasing data centers are all from single datacenter.
    EXPECT_EQ(2, std::ssize(assigningDC));
    dataCenters.erase(offlineDC);
    EXPECT_EQ(assigningDC, dataCenters);
}

TEST(TDataCentersProxyPriorityTest, Forbidden)
{
    constexpr int PerDataCenterCount = 3;
    auto input = GenerateMultiDCInputContext(0, 0, 3 * PerDataCenterCount);
    auto dataCenters = THashSet<std::string>{"dc-1", "dc-2", "dc-3"};
    input.Bundles["bigd"]->EnableRpcProxyManagement = true;

    // Generate Spare nodes
    auto zoneInfo = input.Zones["default-zone"];

    // Add new node to bundle
    for (const auto& dataCenter : dataCenters) {
        GenerateProxiesForBundle(input, "bigd", PerDataCenterCount, false, dataCenter);
    }

    auto offlineDC = *GetRandomElements(dataCenters, 1).begin();
    zoneInfo->DataCenters[offlineDC]->Forbidden = true;

    TSchedulerMutations mutations;
    ScheduleBundles(input, &mutations);

    EXPECT_EQ(1, std::ssize(mutations.AlertsToFire));
    EXPECT_EQ(mutations.AlertsToFire.front().Id, "dc_is_forbidden");

    const auto& assignments = mutations.ChangedProxyRole;

    THashSet<std::string> assigningDC;
    for (const auto& [proxyName, role] : assignments) {
        if (role != "bigd") {
            continue;
        }
        const auto& proxyInfo = GetOrCrash(input.RpcProxies, proxyName);
        assigningDC.insert(*proxyInfo->BundleControllerAnnotations->DataCenter);
    }
    // Releasing data centers are all from single datacenter.
    EXPECT_EQ(2, std::ssize(assigningDC));
    dataCenters.erase(offlineDC);
    EXPECT_EQ(assigningDC, dataCenters);
}

TEST(TDataCentersProxyPriorityTest, PerBundleForbidden)
{
    constexpr int PerDataCenterCount = 3;
    auto input = GenerateMultiDCInputContext(0, 0, 3 * PerDataCenterCount);
    auto dataCenters = THashSet<std::string>{"dc-1", "dc-2", "dc-3"};
    input.Bundles["bigd"]->EnableRpcProxyManagement = true;

    // Add new node to bundle
    std::string offlineDC = *GetRandomElements(dataCenters, 1).begin();
    input.Bundles["bigd"]->TargetConfig->ForbiddenDataCenters = { offlineDC };

    // Add new node to bundle
    for (const auto& dataCenter : dataCenters) {
        GenerateProxiesForBundle(input, "bigd", PerDataCenterCount, false, dataCenter);
    }

    TSchedulerMutations mutations;
    ScheduleBundles(input, &mutations);

    const auto& assignments = mutations.ChangedProxyRole;

    THashSet<std::string> assigningDC;
    for (const auto& [proxyName, role] : assignments) {
        if (role != "bigd") {
            continue;
        }
        const auto& proxyInfo = GetOrCrash(input.RpcProxies, proxyName);
        assigningDC.insert(*proxyInfo->BundleControllerAnnotations->DataCenter);
    }

    // Releasing data centers are all from single datacenter.
    EXPECT_EQ(2, std::ssize(assigningDC));
    dataCenters.erase(offlineDC);
    EXPECT_EQ(assigningDC, dataCenters);
}

TEST(TDataCentersProxyPriorityTest, DisruptionMinimizing)
{
    constexpr int PerDataCenterCount = 3;
    auto input = GenerateMultiDCInputContext(0, 0, 3 * PerDataCenterCount);
    auto dataCenters = THashSet<std::string>{"dc-1", "dc-2", "dc-3"};
    input.Bundles["bigd"]->EnableRpcProxyManagement = true;

    // Add new node to bundle
    std::string offlineDC = *GetRandomElements(dataCenters, 1).begin();

    for (const auto& dataCenter : dataCenters) {
        auto proxies = GenerateProxiesForBundle(input, "bigd", PerDataCenterCount, false, dataCenter);

        if (dataCenter == offlineDC) {
            continue;
        }

        for (auto& proxy : GetRandomElements(proxies, 2)) {
            auto& proxyInfo = GetOrCrash(input.RpcProxies, proxy);
            proxyInfo->Role = "bigd";
        }
    }

    TSchedulerMutations mutations;
    ScheduleBundles(input, &mutations);

    CheckEmptyAlerts(mutations);
    const auto& assignments = mutations.ChangedProxyRole;

    THashSet<std::string> assigningDC;
    for (const auto& [proxyName, role] : assignments) {
        if (role != "bigd") {
            continue;
        }
        const auto& proxyInfo = GetOrCrash(input.RpcProxies, proxyName);
        assigningDC.insert(*proxyInfo->BundleControllerAnnotations->DataCenter);
    }

    // Releasing data centers are all from single datacenter.
    EXPECT_EQ(2, std::ssize(assigningDC));
    dataCenters.erase(offlineDC);
    EXPECT_EQ(assigningDC, dataCenters);
}

////////////////////////////////////////////////////////////////////////////////

class TForbiddenDataCentersTest
    : public ::testing::TestWithParam<std::tuple<bool, bool, bool, bool>>
{ };

TEST_P(TForbiddenDataCentersTest, IndependentComponentPlacement)
{
    const auto [perBundle, forbidden, nodesForbidden, rpcProxiesForbidden] = GetParam();
    constexpr int SlotCount = 5;
    constexpr int PerDataCenterCount = 3;
    constexpr int InstanceCount = 3 * PerDataCenterCount;

    auto input = GenerateMultiDCInputContext(InstanceCount, SlotCount, InstanceCount);
    SetBundleInfo(input, "other", InstanceCount, SlotCount, InstanceCount);

    auto& targetConfig = input.Bundles.at("bigd")->TargetConfig;
    auto& zoneInfo = input.Zones.at("default-zone");
    if (perBundle) {
        if (forbidden) {
            targetConfig->ForbiddenDataCenters.insert("dc-1");
        }

        if (nodesForbidden) {
            targetConfig->NodesForbiddenDataCenters.insert("dc-1");
        }

        if (rpcProxiesForbidden) {
            targetConfig->RpcProxiesForbiddenDataCenters.insert("dc-1");
        }
    } else {
        auto& dataCenterInfo = zoneInfo->DataCenters.at("dc-1");
        dataCenterInfo->Forbidden = forbidden;
        dataCenterInfo->NodesForbidden = nodesForbidden;
        dataCenterInfo->RpcProxiesForbidden = rpcProxiesForbidden;
    }

    targetConfig = CloneYsonStruct(targetConfig);
    zoneInfo = CloneYsonStruct(zoneInfo);

    for (const std::string bundleName : {"bigd", "other"}) {
        const auto& bundleInfo = input.Bundles.at(bundleName);
        bundleInfo->EnableNodeTagFilterManagement = true;
        bundleInfo->EnableRpcProxyManagement = true;

        for (const auto& [dataCenterName, _] : zoneInfo->DataCenters) {
            GenerateNodesForBundle(
                input,
                bundleName,
                PerDataCenterCount,
                {
                    .SlotCount = SlotCount,
                    .DC = dataCenterName,
                });
            GenerateProxiesForBundle(
                input,
                bundleName,
                PerDataCenterCount,
                /*setRole*/ false,
                dataCenterName);
        }

        GenerateTabletCellsForBundle(input, bundleName, SlotCount * PerDataCenterCount * 2);
    }

    TSchedulerMutations mutations;
    ScheduleBundles(input, &mutations);

    for (const std::string bundleName : {"bigd", "other"}) {
        bool appliesToBundle = !perBundle || bundleName == "bigd";
        bool effectiveNodesForbidden = appliesToBundle && (forbidden || nodesForbidden);
        bool effectiveRpcProxiesForbidden = appliesToBundle && (forbidden || rpcProxiesForbidden);

        const auto& nodeAssignments = mutations.ChangedStates.at(bundleName)->BundleNodeAssignments;
        EXPECT_EQ(2 * PerDataCenterCount, std::ssize(nodeAssignments));

        THashSet<std::string> nodeDataCenters;
        for (const auto& [nodeName, _] : nodeAssignments) {
            const auto& nodeInfo = GetOrCrash(input.TabletNodes, nodeName);
            nodeDataCenters.insert(*nodeInfo->BundleControllerAnnotations->DataCenter);
        }

        auto expectedNodeDataCenters = THashSet<std::string>{
            effectiveNodesForbidden ? "dc-3" : "dc-1",
            "dc-2",
        };
        EXPECT_EQ(expectedNodeDataCenters, nodeDataCenters);

        THashSet<std::string> proxyDataCenters;
        int assignedProxyCount = 0;
        for (const auto& [proxyName, role] : mutations.ChangedProxyRole) {
            if (role != bundleName) {
                continue;
            }

            const auto& proxyInfo = GetOrCrash(input.RpcProxies, proxyName);
            proxyDataCenters.insert(*proxyInfo->BundleControllerAnnotations->DataCenter);
            ++assignedProxyCount;
        }

        auto expectedProxyDataCenters = THashSet<std::string>{
            effectiveRpcProxiesForbidden ? "dc-3" : "dc-1",
            "dc-2",
        };
        EXPECT_EQ(expectedProxyDataCenters, proxyDataCenters);
        EXPECT_EQ(2 * PerDataCenterCount, assignedProxyCount);
    }

    if (forbidden || nodesForbidden || rpcProxiesForbidden) {
        ASSERT_EQ(1, std::ssize(mutations.AlertsToFire));

        const auto& alert = mutations.AlertsToFire.front();
        EXPECT_EQ(perBundle ? "bundle_has_forbidden_dc" : "dc_is_forbidden", alert.Id);
        auto expectedBundleName = perBundle ? std::optional<std::string>("bigd") : std::nullopt;
        EXPECT_EQ(expectedBundleName, alert.BundleName);
    } else {
        CheckEmptyAlerts(mutations);
    }
}

INSTANTIATE_TEST_SUITE_P(
    GlobalAndPerBundle,
    TForbiddenDataCentersTest,
    ::testing::Combine(::testing::Bool(), ::testing::Bool(), ::testing::Bool(), ::testing::Bool()));

////////////////////////////////////////////////////////////////////////////////

[[maybe_unused]]
void TestTBundleMutationNoImplicitCasts()
{
    static_assert(!std::is_assignable_v<TBundleMutation<double>, TBundleMutation<int>>);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace
} // namespace NYT::NCellBalancer
