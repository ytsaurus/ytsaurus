#include <yt/yt/core/test_framework/framework.h>

#include <yt/yt/server/scheduler/strategy/operation.h>
#include <yt/yt/server/scheduler/strategy/operation_state.h>
#include <yt/yt/server/scheduler/strategy/operation_controller.h>
#include <yt/yt/server/scheduler/strategy/pool_tree.h>
#include <yt/yt/server/scheduler/strategy/pool_tree_element.h>
#include <yt/yt/server/scheduler/strategy/resource_tree.h>

#include <yt/yt/server/scheduler/strategy/policy/public.h>
#include <yt/yt/server/scheduler/strategy/policy/scheduling_heartbeat_context.h>

#include <yt/yt/server/scheduler/common/public.h>
#include <yt/yt/server/scheduler/common/exec_node.h>

#include <yt/yt/ytlib/chunk_client/proto/medium_directory.pb.h>

#include <yt/yt/client/scheduler/private.h>

#include <yt/yt/core/concurrency/action_queue.h>

#include <yt/yt/core/misc/digest.h>

#include <yt/yt/core/yson/null_consumer.h>

#include <library/cpp/iterator/enumerate.h>

#include <library/cpp/testing/gtest/gtest.h>

namespace NYT::NScheduler::NStrategy {

////////////////////////////////////////////////////////////////////////////////

namespace {

using namespace NControllerAgent;

////////////////////////////////////////////////////////////////////////////////

// TODO(eshcherbin): Extract common mocks to a separate file?
class TSchedulerStrategyHostMock
    : public TRefCounted
    , public IStrategyHost
    , public TEventLogHostBase
{
public:
    explicit TSchedulerStrategyHostMock(std::vector<TExecNodePtr> execNodes)
        : NodeShardInvokers_({GetCurrentInvoker()})
        , ExecNodes_(std::move(execNodes))
        , MediumDirectory_(New<NChunkClient::TMediumDirectory>())
    {
        NChunkClient::NProto::TMediumDirectory protoDirectory;
        auto* protoMediumDescriptor = protoDirectory.add_medium_descriptors();
        protoMediumDescriptor->set_name(NChunkClient::DefaultSlotsMediumName);
        protoMediumDescriptor->set_index(NChunkClient::DefaultSlotsMediumIndex);
        protoMediumDescriptor->set_priority(0);
        MediumDirectory_->LoadFrom(protoDirectory);
    }

    TSchedulerStrategyHostMock()
        : TSchedulerStrategyHostMock(std::vector<TExecNodePtr>())
    { }

    IInvokerPtr GetControlInvoker(EControlQueue /*queue*/) const override
    {
        YT_UNIMPLEMENTED();
    }

    IInvokerPtr GetFairShareLoggingInvoker() const override
    {
        YT_UNIMPLEMENTED();
    }

    IInvokerPtr GetFairShareProfilingInvoker() const override
    {
        YT_UNIMPLEMENTED();
    }

    IInvokerPtr GetFairShareUpdateInvoker() const override
    {
        return GetCurrentInvoker();
    }

    IInvokerPtr GetBackgroundInvoker() const override
    {
        return GetCurrentInvoker();
    }

    IInvokerPtr GetOrchidWorkerInvoker() const override
    {
        return GetCurrentInvoker();
    }

    int GetNodeShardId(NNodeTrackerClient::TNodeId /*nodeId*/) const override
    {
        return 0;
    }

    NObjectClient::TCellTag GetPrimaryMasterCellTag() const override
    {
        return NObjectClient::TCellTag(0);
    }

    const std::vector<IInvokerPtr>& GetNodeShardInvokers() const override
    {
        return NodeShardInvokers_;
    }

    NEventLog::TFluentLogEvent LogFairShareEventFluently(TInstant /*now*/) override
    {
        YT_UNIMPLEMENTED();
    }

    NEventLog::TFluentLogEvent LogAccumulatedUsageEventFluently(TInstant /*now*/) override
    {
        YT_UNIMPLEMENTED();
    }

    TJobResources GetResourceLimits(const TSchedulingTagFilter& filter) const override
    {
        TJobResources result;
        for (const auto& execNode : ExecNodes_) {
            if (execNode->CanSchedule(filter)) {
                result += execNode->ResourceLimits();
            }
        }
        return result;
    }

    TJobResources GetResourceUsage(const TSchedulingTagFilter& /*filter*/) const override
    {
        YT_UNIMPLEMENTED();
    }

    void Disconnect(const TError& /*error*/) override
    {
        YT_UNIMPLEMENTED();
    }

    TInstant GetConnectionTime() const override
    {
        return TInstant();
    }

    void MarkOperationAsRunningInStrategy(TOperationId /*operationId*/) override
    { }

    void AbortOperation(TOperationId /*operationId*/, const TError& /*error*/) override
    { }

    void FlushOperationNode(TOperationId /*operationId*/) override
    { }

    TMemoryDistribution GetExecNodeMemoryDistribution(const TSchedulingTagFilter& filter) const override
    {
        TMemoryDistribution result;
        for (const auto& execNode : ExecNodes_)
            if (execNode->CanSchedule(filter)) {
                ++result[execNode->ResourceLimits().GetMemory()];
            }
        return result;
    }

    void AbortAllocationsAtNode(NNodeTrackerClient::TNodeId /*nodeId*/, EAbortReason /*reason*/) override
    {
        YT_UNIMPLEMENTED();
    }

    std::optional<int> FindMediumIndexByName(const std::string& /*mediumName*/) const override
    {
        YT_UNIMPLEMENTED();
    }

    const std::string& GetMediumNameByIndex(int /*mediumIndex*/) const override
    {
        YT_UNIMPLEMENTED();
    }

    void ValidatePoolPermission(
        const std::string& /*treeId*/,
        NObjectClient::TObjectId /*poolObjectId*/,
        const std::string& /*poolName*/,
        const std::string& /*user*/,
        NYTree::EPermission /*permission*/) const override
    { }

    void SetSchedulerAlert(ESchedulerAlertType /*alertType*/, const TError& /*alert*/) override
    { }

    TFuture<void> SetOperationAlert(
        TOperationId /*operationId*/,
        EOperationAlertType /*alertType*/,
        const TError& /*alert*/,
        std::optional<TDuration> /*timeout*/) override
    {
        return OKFuture;
    }

    NYson::IYsonConsumer* GetEventLogConsumer() override
    {
        return NYson::GetNullYsonConsumer();
    }

    const NLogging::TLogger* GetEventLogger() override
    {
        return nullptr;
    }

    std::string FormatResources(const TJobResourcesWithQuota& resources) const override
    {
        YT_VERIFY(MediumDirectory_);
        return NScheduler::FormatResources(resources);
    }

    void SerializeResources(const TJobResourcesWithQuota& /*resources*/, NYson::IYsonConsumer* /*consumer*/) const override
    {
        YT_UNIMPLEMENTED();
    }

    void SerializeDiskQuota(const TDiskQuota& /*diskQuota*/, NYson::IYsonConsumer* /*consumer*/) const override
    {
        YT_UNIMPLEMENTED();
    }

    void LogResourceMetering(
        const TMeteringKey& /*key*/,
        const TMeteringStatistics& /*statistics*/,
        const THashMap<std::string, std::string>& /*otherTags*/,
        TInstant /*connectionTime*/,
        TInstant /*previousLogTime*/,
        TInstant /*currentTime*/) override
    { }

    int GetDefaultAbcId() const override
    {
        return -1;
    }

    const NChunkClient::TMediumDirectoryPtr& GetMediumDirectory() const
    {
        return MediumDirectory_;
    }

    void InvokeStoringStrategyState(TPersistentStrategyStatePtr /*persistentStrategyState*/) override
    { }

    TFuture<void> UpdateLastMeteringLogTime(TInstant /*time*/) override
    {
        return OKFuture;
    }

    const THashMap<std::string, std::string>& GetUserDefaultParentPoolMap() const override
    {
        static const THashMap<std::string, std::string> stub;
        return stub;
    }

private:
    std::vector<IInvokerPtr> NodeShardInvokers_;
    std::vector<TExecNodePtr> ExecNodes_;
    NChunkClient::TMediumDirectoryPtr MediumDirectory_;
};

using TSchedulerStrategyHostMockPtr = TIntrusivePtr<TSchedulerStrategyHostMock>;

////////////////////////////////////////////////////////////////////////////////

class TSchedulingOperationControllerMock
    : public ISchedulingOperationController
{
public:
    explicit TSchedulingOperationControllerMock(TJobResourcesWithQuotaList allocationResourcesList)
        : AllocationResourcesList_(std::move(allocationResourcesList))
    { }

    TControllerEpoch GetEpoch() const override
    {
        return TControllerEpoch(0);
    }

    MOCK_METHOD(TFuture<TControllerScheduleAllocationResultPtr>, ScheduleAllocation, (
        const NPolicy::ISchedulingHeartbeatContextPtr& context,
        const TJobResources& allocationLimits,
        const TDiskResources& diskResourceLimits,
        const std::string& treeId,
        const NYPath::TYPath& poolPath,
        std::optional<TDuration> waitingForResourcesOnNodeTimeout,
        std::optional<std::string> allocationGroupName,
        TAllocationId allocationId), (override));

    MOCK_METHOD(void, OnNonscheduledAllocationAborted, (TAllocationId, EAbortReason, TControllerEpoch), (override));

    TCompositeNeededResources GetNeededResources() const override
    {
        TJobResources totalResources;
        for (const auto& resources : AllocationResourcesList_) {
            totalResources += resources.ToJobResources();
        }
        return TCompositeNeededResources{.DefaultResources = totalResources};
    }

    void UpdateGroupedNeededResources() override
    { }

    TAllocationGroupResourcesMap GetGroupedNeededResources() const override
    {
        TAllocationGroupResourcesMap groupedNeededResources;
        for (const auto& [index, resources] : Enumerate(AllocationResourcesList_)) {
            bool dominated = false;
            for (const auto& [_, allocationGroupResources] : groupedNeededResources) {
                if (Dominates(resources.ToJobResources(), allocationGroupResources.MinNeededResources.ToJobResources())) {
                    dominated = true;
                    break;
                }
            }

            if (!dominated) {
                groupedNeededResources.emplace(
                    Format("task(%v)", index),
                    TAllocationGroupResources{
                        .MinNeededResources = resources,
                        .AllocationCount = 1,
                    });
            }
        }
        return groupedNeededResources;
    }

    TAllocationGroupResourcesMap GetInitialGroupedNeededResources() const override
    {
        return GetGroupedNeededResources();
    }

    EPreemptionMode PreemptionMode = EPreemptionMode::Normal;

    EPreemptionMode GetPreemptionMode() const override
    {
        return PreemptionMode;
    }

private:
    TJobResourcesWithQuotaList AllocationResourcesList_;
};

using TSchedulingOperationControllerMockPtr = TIntrusivePtr<TSchedulingOperationControllerMock>;

////////////////////////////////////////////////////////////////////////////////

class TOperationStrategyHostMock
    : public IOperation
{
public:
    explicit TOperationStrategyHostMock(const TJobResourcesWithQuotaList& allocationResourcesList)
        : StartTime_(TInstant::Now())
        , Id_(TGuid::Create())
        , Controller_(New<TSchedulingOperationControllerMock>(allocationResourcesList))
    { }

    EOperationType GetType() const override
    {
        return EOperationType::Vanilla;
    }

    EOperationState GetState() const override
    {
        YT_UNIMPLEMENTED();
    }

    std::optional<EUnschedulableReason> CheckUnschedulable(const std::optional<std::string>& /*treeId*/) const override
    {
        return UnschedulableReason_;
    }

    void SetUnschedulableReason(std::optional<EUnschedulableReason> reason)
    {
        UnschedulableReason_ = reason;
    }

    TInstant GetStartTime() const override
    {
        return StartTime_;
    }

    std::optional<std::string> GetTitle() const override
    {
        YT_UNIMPLEMENTED();
    }

    std::optional<int> FindSlotIndex(const std::string& /*treeId*/) const override
    {
        return 0;
    }

    void SetSlotIndex(const std::string& /*treeId*/, int /*slotIndex*/) override
    { }

    void ReleaseSlotIndex(const std::string& /*treeId*/) override
    { }

    std::string GetAuthenticatedUser() const override
    {
        return NSecurityClient::RootUserName;
    }

    TOperationId GetId() const override
    {
        return Id_;
    }

    ISchedulingOperationControllerPtr GetControllerStrategyHost() const override
    {
        return Controller_;
    }

    TStrategyOperationSpecPtr GetStrategySpec() const override
    {
        YT_UNIMPLEMENTED();
    }

    TStrategyOperationSpecPtr GetStrategySpecForTree(const std::string& /*treeId*/) const override
    {
        YT_UNIMPLEMENTED();
    }

    const NYson::TYsonString& GetSpecString() const override
    {
        YT_UNIMPLEMENTED();
    }

    const NYson::TYsonString& GetTrimmedAnnotations() const override
    {
        return TrimmedAnnotations_;
    }

    const std::optional<TBriefVanillaTaskSpecMap>& GetMaybeBriefVanillaTaskSpecs() const override
    {
        return BriefVanillaTaskSpecs_;
    }

    void SetBriefVanillaTaskSpecs(TBriefVanillaTaskSpecMap briefVanillaTaskSpecs)
    {
        BriefVanillaTaskSpecs_ = std::move(briefVanillaTaskSpecs);
    }

    TOperationRuntimeParametersPtr GetRuntimeParameters() const override
    {
        YT_UNIMPLEMENTED();
    }

    TSchedulingOperationControllerMock& GetSchedulingOperationController()
    {
        return *Controller_.Get();
    }

    const TOperationOptionsPtr& GetOperationOptions() const override
    {
        YT_UNIMPLEMENTED();
    }

    void UpdatePoolAttributes(const std::string& /*treeId*/, const TOperationPoolTreeAttributes& /*operationPoolTreeAttributes*/) override
    { }

    bool IsTreeErased(const std::string& /*treeId*/) const override
    {
        return false;
    }

    void EraseTrees(const std::vector<std::string>& /*treeIds*/) override
    { }

private:
    TInstant StartTime_;
    NYson::TYsonString TrimmedAnnotations_;
    TOperationId Id_;
    TSchedulingOperationControllerMockPtr Controller_;
    std::optional<TBriefVanillaTaskSpecMap> BriefVanillaTaskSpecs_;
    std::optional<EUnschedulableReason> UnschedulableReason_;
};

using TOperationStrategyHostMockPtr = TIntrusivePtr<TOperationStrategyHostMock>;

////////////////////////////////////////////////////////////////////////////////

class TPoolTreeElementHostMock
    : public IPoolTreeElementHost
{
public:
    explicit TPoolTreeElementHostMock(const TStrategyTreeConfigPtr& treeConfig)
        : ResourceTree_(New<TResourceTree>(StrategyLogger(), treeConfig, std::vector<IInvokerPtr>({GetCurrentInvoker()})))
    { }

    TResourceTree* GetResourceTree() override
    {
        return ResourceTree_.Get();
    }

    NLogging::TLoggingTagList BuildElementLoggingTags(
        const TPoolTreeSnapshotPtr& /*treeSnapshot*/,
        const TPoolTreeElement* /*element*/) const override
    {
        YT_UNIMPLEMENTED();
    }

private:
    TResourceTreePtr ResourceTree_;
};

using TPoolTreeElementHostMockPtr = TIntrusivePtr<TPoolTreeElementHostMock>;

////////////////////////////////////////////////////////////////////////////////

class TPoolTreeElementTest
    : public testing::Test
{
public:
    void SetUp() override
    {
        TreeConfig_->AggressivePreemptionSatisfactionThreshold = 0.5;
        TreeConfig_->MinChildHeapSize = 3;
        TreeConfig_->ShouldDistributeFreeVolumeAmongChildren = true;
        TreeConfig_->BestAllocationShareUpdatePeriod = TDuration::Zero();
        TreeConfig_->NodeReconnectionTimeout = TDuration::Zero();
    }

protected:
    TSchedulerConfigPtr SchedulerConfig_ = New<TSchedulerConfig>();
    TStrategyTreeConfigPtr TreeConfig_ = New<TStrategyTreeConfig>();
    TPoolTreeElementHostMockPtr PoolTreeElementHostMock_ = New<TPoolTreeElementHostMock>(TreeConfig_);

    int SlotIndex_ = 0;
    NNodeTrackerClient::TNodeId ExecNodeId_ = NNodeTrackerClient::TNodeId(0);

    TPoolTreeRootElementPtr CreateTestRootElement(IStrategyHost* strategyHost)
    {
        return New<TPoolTreeRootElement>(
            strategyHost,
            PoolTreeElementHostMock_.Get(),
            TreeConfig_,
            "default",
            SchedulerLogger());
    }

    TPoolTreePoolElementPtr CreateTestPool(IStrategyHost* strategyHost, const std::string& name, TPoolConfigPtr config = New<TPoolConfig>())
    {
        return New<TPoolTreePoolElement>(
            strategyHost,
            PoolTreeElementHostMock_.Get(),
            name,
            /*objectId*/ NObjectClient::TObjectId(),
            std::move(config),
            /*defaultConfigured*/ true,
            TreeConfig_,
            "default",
            SchedulerLogger());
    }

    TPoolConfigPtr CreateSimplePoolConfig(double strongGuaranteeCpu = 0.0, double weight = 1.0)
    {
        auto relaxedPoolConfig = New<TPoolConfig>();
        relaxedPoolConfig->StrongGuaranteeResources->Cpu = strongGuaranteeCpu;
        relaxedPoolConfig->Weight = weight;
        return relaxedPoolConfig;
    }

    TPoolConfigPtr CreateIntegralPoolConfig(EIntegralGuaranteeType type, double flowCpu, double burstCpu, double strongGuaranteeCpu = 0.0, double weight = 1.0)
    {
        auto integralPoolConfig = CreateSimplePoolConfig(strongGuaranteeCpu, weight);
        integralPoolConfig->IntegralGuarantees->GuaranteeType = type;
        integralPoolConfig->IntegralGuarantees->ResourceFlow->Cpu = flowCpu;
        integralPoolConfig->IntegralGuarantees->BurstGuaranteeResources->Cpu = burstCpu;
        return integralPoolConfig;
    }

    TPoolConfigPtr CreateBurstPoolConfig(double flowCpu, double burstCpu, double strongGuaranteeCpu = 0.0, double weight = 1.0)
    {
        return CreateIntegralPoolConfig(EIntegralGuaranteeType::Burst, flowCpu, burstCpu, strongGuaranteeCpu, weight);
    }

    TPoolConfigPtr CreateRelaxedPoolConfig(double flowCpu, double strongGuaranteeCpu = 0.0, double weight = 1.0)
    {
        return CreateIntegralPoolConfig(EIntegralGuaranteeType::Relaxed, flowCpu, 0.0, strongGuaranteeCpu, weight);
    }

    TPoolTreeOperationElementPtr CreateTestOperationElement(
        IStrategyHost* strategyHost,
        IOperationPtr operation,
        TPoolTreeCompositeElement* parent,
        TOperationPoolTreeRuntimeParametersPtr runtimeParameters = nullptr,
        TStrategyOperationSpecPtr operationSpec = nullptr)
    {
        auto operationController = New<TOperationController>(
            operation,
            SchedulerConfig_,
            strategyHost->GetNodeShardInvokers());
        if (!runtimeParameters) {
            runtimeParameters = New<TOperationPoolTreeRuntimeParameters>();
            runtimeParameters->Weight = 1.0;
        }
        if (!operationSpec) {
            operationSpec = New<TStrategyOperationSpec>();
        }
        auto operationElement = New<TPoolTreeOperationElement>(
            TreeConfig_,
            operationSpec,
            New<TOperationOptions>(),
            runtimeParameters,
            operationController,
            SchedulerConfig_,
            New<TStrategyOperationState>(operation, SchedulerConfig_, strategyHost->GetNodeShardInvokers()),
            strategyHost,
            PoolTreeElementHostMock_.Get(),
            operation,
            "default",
            SchedulerLogger());
        operationElement->AttachParent(parent, SlotIndex_++);
        parent->EnableChild(operationElement);
        return operationElement;
    }

    std::pair<TPoolTreeOperationElementPtr, TOperationStrategyHostMockPtr> CreateOperationWithAllocations(
        int allocationCount,
        IStrategyHost* strategyHost,
        TPoolTreeCompositeElement* parent,
        TStrategyOperationSpecPtr operationSpec = nullptr)
    {
        TJobResourcesWithQuota allocationResources;
        allocationResources.SetUserSlots(1);
        allocationResources.SetCpu(1);
        allocationResources.SetMemory(10_MB);

        auto operationHost = New<TOperationStrategyHostMock>(TJobResourcesWithQuotaList(allocationCount, allocationResources));
        auto operationElement = CreateTestOperationElement(
            strategyHost,
            operationHost,
            parent,
            /*runtimeParameters*/ nullptr,
            std::move(operationSpec));
        return {operationElement, operationHost};
    }

    std::pair<TPoolTreeOperationElementPtr, TOperationStrategyHostMockPtr> CreateGangOperationWithAllocations(
        int allocationCount,
        IStrategyHost* strategyHost,
        TPoolTreeCompositeElement* parent)
    {
        auto gangSpec = New<TStrategyOperationSpec>();
        gangSpec->IsGang = true;

        return CreateOperationWithAllocations(allocationCount, strategyHost, parent, std::move(gangSpec));
    }

    TExecNodePtr CreateTestExecNode(const TJobResourcesWithQuota& nodeResources, TBooleanFormulaTags tags = {})
    {
        auto diskResources = TDiskResources{
            .DiskLocationResources = {
                TDiskResources::TDiskLocationResources{
                    .Usage = 0,
                    .Limit = GetOrDefault(
                        nodeResources.DiskQuota().DiskSpacePerMedium,
                        NChunkClient::DefaultSlotsMediumIndex),
                },
            },
        };

        auto nodeId = ExecNodeId_;
        ExecNodeId_ = NNodeTrackerClient::TNodeId(nodeId.Underlying() + 1);
        auto execNode = New<TExecNode>(nodeId, NNodeTrackerClient::TNodeDescriptor(), ENodeState::Online);
        execNode->ResourceLimits() = nodeResources.ToJobResources();
        execNode->DiskResources() = std::move(diskResources);

        execNode->SetTags(std::move(tags));

        return execNode;
    }

    std::vector<TExecNodePtr> CreateTestExecNodeList(int count, const TJobResourcesWithQuota& nodeResources)
    {
        std::vector<TExecNodePtr> execNodes;
        for (int i = 0; i < count; i++) {
            execNodes.push_back(CreateTestExecNode(nodeResources));
        }
        return execNodes;
    }

    TSchedulerStrategyHostMockPtr CreateHostWith10NodesAnd10Cpu()
    {
        TJobResourcesWithQuota nodeResources;
        nodeResources.SetUserSlots(10);
        nodeResources.SetCpu(10);
        nodeResources.SetMemory(100_MB);

        return New<TSchedulerStrategyHostMock>(CreateTestExecNodeList(10, nodeResources));
    }

    TSchedulerStrategyHostMockPtr CreateHostWithSingleNodeAnd10Cpu()
    {
        TJobResourcesWithQuota nodeResources;
        nodeResources.SetUserSlots(10);
        nodeResources.SetCpu(10);
        nodeResources.SetMemory(100_MB);

        return New<TSchedulerStrategyHostMock>(CreateTestExecNodeList(/*count*/ 1, nodeResources));
    }

    void IncreaseOperationResourceUsage(const TPoolTreeOperationElementPtr& operationElement, TJobResources resourceUsageDelta)
    {
        operationElement->CommitHierarchicalResourceUsage(resourceUsageDelta, /*precommittedResources*/ {});
    }

    void DoFairShareUpdate(
        const IStrategyHost* strategyHost,
        const TPoolTreeRootElementPtr& rootElement,
        TInstant now = TInstant(),
        std::optional<TInstant> previousUpdateTime = std::nullopt)
    {
        ResetFairShareUpdateStateRecursively(rootElement.Get());

        auto totalResourceLimits = strategyHost->GetResourceLimits(TreeConfig_->NodeTagFilter);
        TFairSharePreUpdateContext preUpdateContext{
            .Now = now,
            .TotalResourceLimits = totalResourceLimits,
        };

        NVectorHdrf::TFairShareUpdateContext context(
            NVectorHdrf::TFairShareUpdateOptions{
                .MainResource = TreeConfig_->MainResource,
                .IntegralPoolCapacitySaturationPeriod = TreeConfig_->IntegralGuarantees->PoolCapacitySaturationPeriod,
                .IntegralSmoothPeriod = TreeConfig_->IntegralGuarantees->SmoothPeriod,
                .EnableDiscreteFairShareRedistribution = TreeConfig_->EnableDiscreteFairShareRedistribution,
            },
            totalResourceLimits,
            now,
            previousUpdateTime);

        TFairSharePostUpdateContext fairSharePostUpdateContext{
            .TreeConfig = TreeConfig_,
        };

        rootElement->InitializeFairShareUpdate(now);

        rootElement->PreUpdate(&preUpdateContext);

        NVectorHdrf::TFairShareUpdateExecutor updateExecutor(rootElement, &context);
        updateExecutor.Run();

        rootElement->PostUpdate(&fairSharePostUpdateContext);
    }

private:
    void ResetFairShareUpdateStateRecursively(TPoolTreeElement* element)
    {
        element->ResetFairShareFunctions();
        element->ResetDiscreteDemand();
        if (auto* composite = dynamic_cast<TPoolTreeCompositeElement*>(element)) {
            for (const auto& child : composite->EnabledChildren()) {
                ResetFairShareUpdateStateRecursively(child.Get());
            }
        }
    }
};

////////////////////////////////////////////////////////////////////////////////

TResourceVolume GetHugeVolume()
{
    TResourceVolume hugeVolume;
    hugeVolume.SetCpu(TCpuResource(10000000000L));
    hugeVolume.SetUserSlots(10000000000);
    hugeVolume.SetMemory(10000000000_MB);
    return hugeVolume;
}

TJobResources GetOnePercentOfCluster()
{
    TJobResources onePercentOfCluster;
    onePercentOfCluster.SetCpu(TCpuResource(1L));
    onePercentOfCluster.SetUserSlots(1);
    onePercentOfCluster.SetMemory(10_MB);
    return onePercentOfCluster;
}

////////////////////////////////////////////////////////////////////////////////

MATCHER_P2(ResourceVectorNear, vec, absError, "") {
    return TResourceVector::Near(arg, vec, absError);
}

#define EXPECT_RV_NEAR(vector1, vector2) \
    EXPECT_THAT(vector2, ResourceVectorNear(vector1, 1e-7))

MATCHER_P2(ResourceVolumeNear, vec, absError, "") {
    bool result = true;
    TResourceVolume::ForEachResource([&] (EJobResourceType /*resourceType*/, auto TResourceVolume::* resourceDataMember) {
        result = result && std::abs(static_cast<double>(arg.*resourceDataMember - vec.*resourceDataMember)) < absError;
    });
    return result;
}

#define EXPECT_RESOURCE_VOLUME_NEAR(vector1, vector2) \
    EXPECT_THAT(vector2, ResourceVolumeNear(vector1, 1e-7))

////////////////////////////////////////////////////////////////////////////////

// Preupdate and postupdate tests.

TEST_F(TPoolTreeElementTest, TestSatisfactionRatio)
{
    constexpr int OperationCount = 4;

    TJobResourcesWithQuota nodeResources;
    nodeResources.SetUserSlots(10);
    nodeResources.SetCpu(10);
    nodeResources.SetMemory(100);

    TJobResourcesWithQuota allocationResources;
    allocationResources.SetUserSlots(1);
    allocationResources.SetCpu(1);
    allocationResources.SetMemory(10);

    auto strategyHost = New<TSchedulerStrategyHostMock>(CreateTestExecNodeList(10, nodeResources));

    auto rootElement = CreateTestRootElement(strategyHost.Get());

    auto fifoPoolConfig = New<TPoolConfig>();
    fifoPoolConfig->Mode = ESchedulingMode::Fifo;
    fifoPoolConfig->FifoSortParameters = {EFifoSortParameter::Weight};

    auto poolA = CreateTestPool(strategyHost.Get(), "PoolA");
    auto poolB = CreateTestPool(strategyHost.Get(), "PoolB");
    auto poolC = CreateTestPool(strategyHost.Get(), "PoolC", fifoPoolConfig);
    auto poolD = CreateTestPool(strategyHost.Get(), "PoolD", fifoPoolConfig);

    poolA->AttachParent(rootElement.Get());
    poolB->AttachParent(rootElement.Get());
    poolC->AttachParent(rootElement.Get());
    poolD->AttachParent(rootElement.Get());

    std::array<TOperationStrategyHostMockPtr, OperationCount> operations;
    std::array<TPoolTreeOperationElementPtr, OperationCount> operationElements;

    for (auto& operation : operations) {
        operation = New<TOperationStrategyHostMock>(TJobResourcesWithQuotaList(10, allocationResources));
    }

    for (int i = 0; i < OperationCount; ++i) {
        TPoolTreeCompositeElement* parent = i < 2
            ? poolA.Get()
            : poolC.Get();

        TOperationPoolTreeRuntimeParametersPtr operationOptions;
        if (i == 2) {
            // We need this to ensure FIFO order of operations 2 and 3.
            operationOptions = New<TOperationPoolTreeRuntimeParameters>();
            operationOptions->Weight = 10.0;
        }

        operationElements[i] = CreateTestOperationElement(strategyHost.Get(), operations[i], parent, operationOptions);
    }

    for (int i = 0; i < 10; ++i) {
        IncreaseOperationResourceUsage(operationElements[0], allocationResources.ToJobResources());
        IncreaseOperationResourceUsage(operationElements[2], allocationResources.ToJobResources());
    }

    {
        DoFairShareUpdate(strategyHost.Get(), rootElement);

        // Demand increased to 0.2 due to started allocations, so did fair share.
        // usage(0.1) / fair_share(0.2) = 0.5
        EXPECT_EQ(0.5, operationElements[0]->PostUpdateAttributes().SatisfactionRatio);
        EXPECT_EQ(0.0, operationElements[1]->PostUpdateAttributes().SatisfactionRatio);
        EXPECT_EQ(0.5, operationElements[2]->PostUpdateAttributes().SatisfactionRatio);
        EXPECT_EQ(0.0, operationElements[3]->PostUpdateAttributes().SatisfactionRatio);
        EXPECT_EQ(0.0, poolA->PostUpdateAttributes().SatisfactionRatio);
        EXPECT_EQ(InfiniteSatisfactionRatio, poolB->PostUpdateAttributes().SatisfactionRatio);
        EXPECT_EQ(0.0, poolC->PostUpdateAttributes().SatisfactionRatio);
        EXPECT_EQ(InfiniteSatisfactionRatio, poolD->PostUpdateAttributes().SatisfactionRatio);

        const auto& digest = rootElement->PostUpdateAttributes().SatisfactionDigest;
        ASSERT_TRUE(digest);
        EXPECT_NEAR(0.0, digest->GetQuantile(0.0), 1e-7);
        EXPECT_NEAR(0.0, digest->GetQuantile(0.25), 1e-7);
        EXPECT_NEAR(0.0, digest->GetQuantile(0.5), 1e-7);
        EXPECT_NEAR(0.5, digest->GetQuantile(0.51), 1e-7);
        EXPECT_NEAR(0.5, digest->GetQuantile(0.75), 1e-7);
        EXPECT_NEAR(0.5, digest->GetQuantile(1.0), 1e-7);
    }

    for (int i = 0; i < 10; ++i) {
        IncreaseOperationResourceUsage(operationElements[1], allocationResources.ToJobResources());
        IncreaseOperationResourceUsage(operationElements[3], allocationResources.ToJobResources());
    }

    {
        DoFairShareUpdate(strategyHost.Get(), rootElement);

        // Demand increased to 0.2 due to started allocations, so did fair share.
        // usage(0.1) / fair_share(0.2) = 0.5
        EXPECT_EQ(0.5, operationElements[0]->PostUpdateAttributes().SatisfactionRatio);
        EXPECT_EQ(0.5, operationElements[1]->PostUpdateAttributes().SatisfactionRatio);
        EXPECT_EQ(0.5, operationElements[2]->PostUpdateAttributes().SatisfactionRatio);
        EXPECT_EQ(0.5, operationElements[3]->PostUpdateAttributes().SatisfactionRatio);
        EXPECT_EQ(0.5, poolA->PostUpdateAttributes().SatisfactionRatio);
        EXPECT_EQ(InfiniteSatisfactionRatio, poolB->PostUpdateAttributes().SatisfactionRatio);
        EXPECT_EQ(0.5, poolC->PostUpdateAttributes().SatisfactionRatio);
        EXPECT_EQ(InfiniteSatisfactionRatio, poolD->PostUpdateAttributes().SatisfactionRatio);

        const auto& digest = rootElement->PostUpdateAttributes().SatisfactionDigest;
        ASSERT_TRUE(digest);
        EXPECT_NEAR(0.0, digest->GetQuantile(0.0), 1e-7);
        EXPECT_NEAR(0.5, digest->GetQuantile(0.25), 1e-7);
        EXPECT_NEAR(0.5, digest->GetQuantile(0.5), 1e-7);
        EXPECT_NEAR(0.5, digest->GetQuantile(0.51), 1e-7);
        EXPECT_NEAR(0.5, digest->GetQuantile(0.75), 1e-7);
        EXPECT_NEAR(0.5, digest->GetQuantile(1.0), 1e-7);
    }
}

TEST_F(TPoolTreeElementTest, TestFifoChildrenReorderingForGuaranteeUtilizationIsInherited)
{
    TJobResourcesWithQuota nodeResources;
    nodeResources.SetUserSlots(10);
    nodeResources.SetCpu(10);
    nodeResources.SetMemory(100);

    auto strategyHost = New<TSchedulerStrategyHostMock>(CreateTestExecNodeList(1, nodeResources));

    auto rootElement = CreateTestRootElement(strategyHost.Get());

    // Only the subtree root specifies the option, everything below it inherits.
    auto subtreeRootConfig = New<TPoolConfig>();
    subtreeRootConfig->EnableFifoChildrenReorderingForGuaranteeUtilization = true;
    auto subtreeRoot = CreateTestPool(strategyHost.Get(), "SubtreeRoot", std::move(subtreeRootConfig));
    subtreeRoot->AttachParent(rootElement.Get());

    auto childPool = CreateTestPool(strategyHost.Get(), "ChildPool");
    childPool->AttachParent(subtreeRoot.Get());

    auto grandchildPool = CreateTestPool(strategyHost.Get(), "GrandchildPool");
    grandchildPool->AttachParent(childPool.Get());

    auto unrelatedPool = CreateTestPool(strategyHost.Get(), "UnrelatedPool");
    unrelatedPool->AttachParent(rootElement.Get());

    {
        DoFairShareUpdate(strategyHost.Get(), rootElement);

        EXPECT_TRUE(subtreeRoot->GetEffectiveFifoChildrenReorderingForGuaranteeUtilizationEnabled());
        EXPECT_TRUE(childPool->GetEffectiveFifoChildrenReorderingForGuaranteeUtilizationEnabled());
        EXPECT_TRUE(grandchildPool->GetEffectiveFifoChildrenReorderingForGuaranteeUtilizationEnabled());

        EXPECT_FALSE(rootElement->GetEffectiveFifoChildrenReorderingForGuaranteeUtilizationEnabled());
        EXPECT_FALSE(unrelatedPool->GetEffectiveFifoChildrenReorderingForGuaranteeUtilizationEnabled());
    }

    {
        // An explicit setting wins over the inherited one and is itself inherited further down.
        auto childPoolConfig = New<TPoolConfig>();
        childPoolConfig->EnableFifoChildrenReorderingForGuaranteeUtilization = false;
        childPool->SetConfig(std::move(childPoolConfig));

        DoFairShareUpdate(strategyHost.Get(), rootElement);

        EXPECT_TRUE(subtreeRoot->GetEffectiveFifoChildrenReorderingForGuaranteeUtilizationEnabled());
        EXPECT_FALSE(childPool->GetEffectiveFifoChildrenReorderingForGuaranteeUtilizationEnabled());
        EXPECT_FALSE(grandchildPool->GetEffectiveFifoChildrenReorderingForGuaranteeUtilizationEnabled());
    }
}

TEST_F(TPoolTreeElementTest, TestResourceLimits)
{
    TJobResourcesWithQuota nodeResources;
    nodeResources.SetUserSlots(10);
    nodeResources.SetCpu(10);
    nodeResources.SetMemory(100);

    auto strategyHost = New<TSchedulerStrategyHostMock>(CreateTestExecNodeList(1, nodeResources));

    auto rootElement = CreateTestRootElement(strategyHost.Get());

    auto poolA = CreateTestPool(strategyHost.Get(), "PoolA");
    poolA->AttachParent(rootElement.Get());

    auto poolB = CreateTestPool(strategyHost.Get(), "PoolB");
    poolB->AttachParent(poolA.Get());

    {
        DoFairShareUpdate(strategyHost.Get(), rootElement);

        EXPECT_EQ(nodeResources.ToJobResources(), rootElement->GetResourceLimits());
        EXPECT_EQ(nodeResources.ToJobResources(), rootElement->GetTotalResourceLimits());

        EXPECT_EQ(nodeResources.ToJobResources(), poolA->GetResourceLimits());
        EXPECT_EQ(nodeResources.ToJobResources(), poolA->GetTotalResourceLimits());

        EXPECT_EQ(nodeResources.ToJobResources(), poolB->GetResourceLimits());
        EXPECT_EQ(nodeResources.ToJobResources(), poolB->GetTotalResourceLimits());
    }

    TJobResources poolAResourceLimits;
    poolAResourceLimits.SetUserSlots(6);
    poolAResourceLimits.SetCpu(7);
    poolAResourceLimits.SetMemory(80);

    auto poolAConfig = poolA->GetConfig();
    poolAConfig->ResourceLimits->UserSlots = poolAResourceLimits.GetUserSlots();
    poolAConfig->ResourceLimits->Cpu = static_cast<double>(poolAResourceLimits.GetCpu());
    poolAConfig->ResourceLimits->Memory = poolAResourceLimits.GetMemory();
    poolA->SetConfig(poolAConfig);

    {
        DoFairShareUpdate(strategyHost.Get(), rootElement);

        EXPECT_EQ(nodeResources.ToJobResources(), rootElement->GetResourceLimits());
        EXPECT_EQ(nodeResources.ToJobResources(), rootElement->GetTotalResourceLimits());

        EXPECT_EQ(poolAResourceLimits, poolA->GetResourceLimits());
        EXPECT_EQ(nodeResources.ToJobResources(), poolA->GetTotalResourceLimits());

    }
}

TEST_F(TPoolTreeElementTest, TestSchedulingTagFilterResourceLimits)
{
    TJobResourcesWithQuota nodeResources1;
    nodeResources1.SetUserSlots(2);
    nodeResources1.SetCpu(3);
    nodeResources1.SetMemory(10);

    TJobResourcesWithQuota nodeResources2;
    nodeResources2.SetUserSlots(10);
    nodeResources2.SetCpu(10);
    nodeResources2.SetMemory(100);

    TJobResourcesWithQuota nodeResources3;
    nodeResources3.SetUserSlots(20);
    nodeResources3.SetCpu(30);
    nodeResources3.SetMemory(500);

    TJobResourcesWithQuota nodeResources134;
    nodeResources134.SetUserSlots(100);
    nodeResources134.SetCpu(50);
    nodeResources134.SetMemory(1000);

    TJobResourcesWithQuotaList nodeResourceLimitsList = {nodeResources1, nodeResources2, nodeResources3, nodeResources134};

    TBooleanFormulaTags tags1(THashSet<std::string>({"tag_1"}));
    TBooleanFormulaTags tags2(THashSet<std::string>({"tag_2"}));
    TBooleanFormulaTags tags3(THashSet<std::string>({"tag_3"}));
    TBooleanFormulaTags tags134(THashSet<std::string>({"tag_1", "tag_3", "tag_4"}));
    std::vector<TBooleanFormulaTags> tagList = {tags1, tags2, tags3, tags134};

    std::vector<TExecNodePtr> execNodes(4);
    for (int i = 0; i < std::ssize(execNodes); ++i) {
        execNodes[i] = CreateTestExecNode(nodeResourceLimitsList[i], tagList[i]);
    }

    auto strategyHost = New<TSchedulerStrategyHostMock>(execNodes);

    auto rootElement = CreateTestRootElement(strategyHost.Get());

    auto configA = New<TPoolConfig>();
    auto poolA = CreateTestPool(strategyHost.Get(), "PoolA", configA);
    poolA->AttachParent(rootElement.Get());

    auto configB = New<TPoolConfig>();
    configB->SchedulingTagFilter = MakeBooleanFormula("tag_1");
    auto poolB = CreateTestPool(strategyHost.Get(), "PoolB", configB);
    poolB->AttachParent(rootElement.Get());

    auto configC = New<TPoolConfig>();
    configC->SchedulingTagFilter = MakeBooleanFormula("tag_3") & poolB->GetConfig()->SchedulingTagFilter;
    auto poolC = CreateTestPool(strategyHost.Get(), "PoolC", configC);
    poolC->AttachParent(poolB.Get());

    auto configD = New<TPoolConfig>();
    configD->SchedulingTagFilter = MakeBooleanFormula("tag_3");
    auto poolD = CreateTestPool(strategyHost.Get(), "PoolD", configD);
    poolD->AttachParent(poolB.Get());

    auto configE = New<TPoolConfig>();
    configE->SchedulingTagFilter = MakeBooleanFormula("tag_2 | (tag_1 & tag_4)");
    auto poolE = CreateTestPool(strategyHost.Get(), "PoolE", configE);
    poolE->AttachParent(rootElement.Get());

    auto operationOptions = New<TOperationPoolTreeRuntimeParameters>();
    operationOptions->Weight = 1.0;

    TJobResourcesWithQuota allocationResources;
    allocationResources.SetUserSlots(1);
    allocationResources.SetCpu(1);
    allocationResources.SetMemory(10);

    auto operationX = New<TOperationStrategyHostMock>(TJobResourcesWithQuotaList(10, allocationResources));
    auto specX = New<TStrategyOperationSpec>();
    specX->SchedulingTagFilter = MakeBooleanFormula("tag_1 | tag_2 | tag_5");
    auto operationElementX = CreateTestOperationElement(strategyHost.Get(), operationX, rootElement.Get(), operationOptions, specX);

    auto operationY = New<TOperationStrategyHostMock>(TJobResourcesWithQuotaList(5, allocationResources));
    auto operationElementY = CreateTestOperationElement(strategyHost.Get(), operationX, poolD.Get(), operationOptions);

    {
        DoFairShareUpdate(strategyHost.Get(), rootElement);

        EXPECT_EQ(nodeResources1 + nodeResources2 + nodeResources3 + nodeResources134,
            poolA->GetSchedulingTagFilterResourceLimits());
        EXPECT_EQ(nodeResources1 + nodeResources134, poolB->GetSchedulingTagFilterResourceLimits());
        EXPECT_EQ(nodeResources134.ToJobResources(), poolC->GetSchedulingTagFilterResourceLimits());
        EXPECT_EQ(nodeResources3 + nodeResources134, poolD->GetSchedulingTagFilterResourceLimits());
        EXPECT_EQ(nodeResources2 + nodeResources134, poolE->GetSchedulingTagFilterResourceLimits());

        EXPECT_EQ(nodeResources1 + nodeResources2 + nodeResources134,
            operationElementX->GetSchedulingTagFilterResourceLimits());
        EXPECT_EQ(nodeResources1 + nodeResources2 + nodeResources3 + nodeResources134,
            operationElementY->GetSchedulingTagFilterResourceLimits());
    }
}

TEST_F(TPoolTreeElementTest, TestBestAllocationShare)
{
    TJobResourcesWithQuota nodeResourcesA;
    nodeResourcesA.SetUserSlots(10);
    nodeResourcesA.SetCpu(10);
    nodeResourcesA.SetMemory(100);

    TJobResourcesWithQuota nodeResourcesB;
    nodeResourcesB.SetUserSlots(10);
    nodeResourcesB.SetCpu(10);
    nodeResourcesB.SetMemory(200);

    TJobResourcesWithQuota allocationResources;
    allocationResources.SetUserSlots(1);
    allocationResources.SetCpu(1);
    allocationResources.SetMemory(150);

    auto operationOptions = New<TOperationPoolTreeRuntimeParameters>();
    operationOptions->Weight = 1.0;

    auto execNodes = CreateTestExecNodeList(2, nodeResourcesA);
    execNodes.push_back(CreateTestExecNode(nodeResourcesB));

    auto strategyHost = New<TSchedulerStrategyHostMock>(execNodes);

    auto rootElement = CreateTestRootElement(strategyHost.Get());

    auto operationX = New<TOperationStrategyHostMock>(TJobResourcesWithQuotaList(3, allocationResources));
    auto operationElementX = CreateTestOperationElement(strategyHost.Get(), operationX, rootElement.Get(), operationOptions);

    DoFairShareUpdate(strategyHost.Get(), rootElement);

    auto totalResources = nodeResourcesA * 2. + nodeResourcesB.ToJobResources();
    auto demandShare = TResourceVector::FromJobResources(allocationResources * 3., totalResources);
    auto fairShare = TResourceVector::FromJobResources(allocationResources, totalResources);
    EXPECT_EQ(demandShare, operationElementX->Attributes().DemandShare);
    EXPECT_EQ(0.375, operationElementX->PersistentAttributes().BestAllocationShare[EJobResourceType::Memory]);
    EXPECT_RV_NEAR(fairShare, operationElementX->Attributes().FairShare.Total);
}

TEST_F(TPoolTreeElementTest, TestOperationCountLimits)
{
    auto strategyHost = New<TSchedulerStrategyHostMock>();
    auto rootElement = CreateTestRootElement(strategyHost.Get());

    TPoolTreePoolElementPtr pools[3];
    for (int i = 0; i < 3; ++i) {
        pools[i] = CreateTestPool(strategyHost.Get(), "pool" + ToString(i));
    }

    pools[0]->AttachParent(rootElement.Get());
    pools[1]->AttachParent(rootElement.Get());

    pools[2]->AttachParent(pools[1].Get());

    pools[2]->IncreaseOperationCount(1);
    pools[2]->IncreaseRunningOperationCount(1);
    pools[2]->IncreaseLightweightRunningOperationCount(1);

    EXPECT_EQ(1, rootElement->OperationCount());
    EXPECT_EQ(1, rootElement->RunningOperationCount());
    EXPECT_EQ(1, rootElement->LightweightRunningOperationCount());

    EXPECT_EQ(1, pools[1]->OperationCount());
    EXPECT_EQ(1, pools[1]->RunningOperationCount());
    EXPECT_EQ(1, pools[1]->LightweightRunningOperationCount());

    pools[1]->IncreaseOperationCount(5);
    EXPECT_EQ(6, rootElement->OperationCount());
    for (int i = 0; i < 5; ++i) {
        pools[1]->IncreaseOperationCount(-1);
    }
    EXPECT_EQ(1, rootElement->OperationCount());

    pools[2]->IncreaseOperationCount(-1);
    pools[2]->IncreaseRunningOperationCount(-1);
    pools[2]->IncreaseLightweightRunningOperationCount(-1);

    EXPECT_EQ(0, rootElement->OperationCount());
    EXPECT_EQ(0, rootElement->RunningOperationCount());
    EXPECT_EQ(0, rootElement->LightweightRunningOperationCount());
}

TEST_F(TPoolTreeElementTest, TestIncorrectStatusDueToPrecisionError)
{
    // Test is based on real circumstances, all resource amounts are not random.
    TJobResourcesWithQuota nodeResources;
    nodeResources.SetUserSlots(74000);
    nodeResources.SetCpu(7994.4);
    nodeResources.SetMemory(72081411174707);
    nodeResources.SetNetwork(14800);
    nodeResources.SetGpu(1184);
    auto execNode = CreateTestExecNode(nodeResources);

    auto strategyHost = New<TSchedulerStrategyHostMock>(CreateTestExecNodeList(1, nodeResources));
    auto rootElement = CreateTestRootElement(strategyHost.Get());
    auto pool = CreateTestPool(strategyHost.Get(), "pool", CreateSimplePoolConfig());

    pool->AttachParent(rootElement.Get());

    TJobResources allocationResourcesA;
    allocationResourcesA.SetUserSlots(1);
    allocationResourcesA.SetCpu(3.81);
    allocationResourcesA.SetMemory(107340424507);
    allocationResourcesA.SetNetwork(0);
    allocationResourcesA.SetGpu(1);

    auto operationA = New<TOperationStrategyHostMock>(TJobResourcesWithQuotaList());
    auto operationElementA = CreateTestOperationElement(strategyHost.Get(), operationA, pool.Get());
    IncreaseOperationResourceUsage(operationElementA, allocationResourcesA);

    TJobResources allocationResourcesB;
    allocationResourcesB.SetUserSlots(1);
    allocationResourcesB.SetCpu(4);
    allocationResourcesB.SetMemory(107340424507);
    allocationResourcesB.SetNetwork(0);
    allocationResourcesB.SetGpu(1);

    auto operationB = New<TOperationStrategyHostMock>(TJobResourcesWithQuotaList());
    auto operationElementB = CreateTestOperationElement(strategyHost.Get(), operationB, pool.Get());
    IncreaseOperationResourceUsage(operationElementB, allocationResourcesB);

    DoFairShareUpdate(strategyHost.Get(), rootElement);

    EXPECT_EQ(pool->Attributes().UsageShare, pool->Attributes().DemandShare);
    EXPECT_TRUE(Dominates(
        pool->Attributes().DemandShare + TResourceVector::Epsilon(),
        pool->Attributes().FairShare.Total));

    EXPECT_EQ(ESchedulableStatus::Normal, pool->GetStatus());
}

TEST_F(TPoolTreeElementTest, TestBelowFairShareAbsoluteTolerance)
{
    TJobResourcesWithQuota nodeResources;
    nodeResources.SetUserSlots(10);
    nodeResources.SetCpu(20);
    nodeResources.SetMemory(100);
    nodeResources.SetNetwork(100);
    nodeResources.SetGpu(8);
    auto execNode = CreateTestExecNode(nodeResources);

    auto strategyHost = New<TSchedulerStrategyHostMock>(CreateTestExecNodeList(1, nodeResources));
    auto rootElement = CreateTestRootElement(strategyHost.Get());
    auto pool = CreateTestPool(strategyHost.Get(), "pool", CreateSimplePoolConfig());

    pool->AttachParent(rootElement.Get());

    TJobResources allocationResourcesA;
    allocationResourcesA.SetUserSlots(1);
    allocationResourcesA.SetCpu(11);
    allocationResourcesA.SetMemory(50);
    allocationResourcesA.SetNetwork(0);
    allocationResourcesA.SetGpu(1);

    auto operationA = New<TOperationStrategyHostMock>(TJobResourcesWithQuotaList());
    auto operationElementA = CreateTestOperationElement(strategyHost.Get(), operationA, pool.Get());
    IncreaseOperationResourceUsage(operationElementA, allocationResourcesA);

    TJobResourcesWithQuota allocationResourcesB;
    allocationResourcesB.SetUserSlots(1);
    allocationResourcesB.SetCpu(20);
    allocationResourcesB.SetMemory(50);
    allocationResourcesB.SetNetwork(0);
    allocationResourcesB.SetGpu(1);

    auto operationB = New<TOperationStrategyHostMock>(TJobResourcesWithQuotaList(2, allocationResourcesB));
    auto operationElementB = CreateTestOperationElement(strategyHost.Get(), operationB, pool.Get());

    DoFairShareUpdate(strategyHost.Get(), rootElement);

    EXPECT_TRUE(Dominates(
        operationElementB->Attributes().DemandShare + TResourceVector::Epsilon(),
        operationElementB->Attributes().FairShare.Total));

    EXPECT_TRUE(
        Dominates(
            operationElementB->Attributes().FairShare.Total,
            operationElementB->Attributes().UsageShare));

    EXPECT_TRUE(
        Dominates(
            TResourceVector::FromJobResources(allocationResourcesB, nodeResources),
            operationElementB->Attributes().FairShare.Total - operationElementB->Attributes().UsageShare));

    EXPECT_EQ(ESchedulableStatus::BelowFairShare, operationElementB->GetStatus());

    TreeConfig_->EnableAbsoluteFairShareStarvationTolerance = true;

    EXPECT_EQ(ESchedulableStatus::Normal, operationElementB->GetStatus());
    EXPECT_EQ(ESchedulableStatus::BelowFairShare, operationElementB->GetStatusWithoutTolerance());
}

TEST_F(TPoolTreeElementTest, BelowPromisedGuaranteeShareStatus)
{
    // Node: 10 slots, 20 CPU, 100 memory; each allocation is exactly 0.1 of every resource,
    // so all shares are uniform across resources.
    TJobResourcesWithQuota nodeResources;
    nodeResources.SetUserSlots(10);
    nodeResources.SetCpu(20);
    nodeResources.SetMemory(100);
    auto strategyHost = New<TSchedulerStrategyHostMock>(CreateTestExecNodeList(1, nodeResources));

    auto rootElement = CreateTestRootElement(strategyHost.Get());

    auto poolConfig = CreateSimplePoolConfig(/*strongGuaranteeCpu*/ 10.0);
    poolConfig->ComputePromisedGuaranteeFairShare = true;
    auto pool = CreateTestPool(strategyHost.Get(), "pool", poolConfig);
    pool->AttachParent(rootElement.Get());

    TJobResourcesWithQuota allocationResources;
    allocationResources.SetUserSlots(1);
    allocationResources.SetCpu(2);
    allocationResources.SetMemory(10);

    // Total demand is the whole cluster: usage of two allocations plus eight pending allocations.
    auto operation = New<TOperationStrategyHostMock>(TJobResourcesWithQuotaList(8, allocationResources));
    auto operationElement = CreateTestOperationElement(strategyHost.Get(), operation, pool.Get());
    IncreaseOperationResourceUsage(operationElement, allocationResources.ToJobResources() * 2.0);

    DoFairShareUpdate(strategyHost.Get(), rootElement);

    // Promised guarantee fair share is 0.5, fair share is 1.0, usage is 0.2.
    // The status is disabled by default.
    EXPECT_EQ(ESchedulableStatus::BelowFairShare, operationElement->GetStatus());
    EXPECT_EQ(ESchedulableStatus::BelowFairShare, pool->GetStatus());

    TreeConfig_->UseBelowPromisedGuaranteeShareStatus = true;

    EXPECT_EQ(ESchedulableStatus::BelowPromisedGuaranteeShare, operationElement->GetStatus());
    EXPECT_EQ(ESchedulableStatus::BelowPromisedGuaranteeShare, pool->GetStatus());

    IncreaseOperationResourceUsage(operationElement, allocationResources.ToJobResources() * 5.0);
    DoFairShareUpdate(strategyHost.Get(), rootElement);

    EXPECT_EQ(ESchedulableStatus::BelowFairShare, operationElement->GetStatus());

    // Usage meets the demand.
    IncreaseOperationResourceUsage(operationElement, allocationResources.ToJobResources() * 3.0);
    DoFairShareUpdate(strategyHost.Get(), rootElement);

    EXPECT_EQ(ESchedulableStatus::Normal, operationElement->GetStatus());
}

TEST_F(TPoolTreeElementTest, StatusWithoutTolerance)
{
    // Node: 20 slots, 20 CPU, 100 memory; each allocation is exactly 0.05 of every resource.
    TJobResourcesWithQuota nodeResources;
    nodeResources.SetUserSlots(20);
    nodeResources.SetCpu(20);
    nodeResources.SetMemory(100);
    auto strategyHost = New<TSchedulerStrategyHostMock>(CreateTestExecNodeList(1, nodeResources));

    auto rootElement = CreateTestRootElement(strategyHost.Get());

    auto guaranteedPoolConfig = CreateSimplePoolConfig(/*strongGuaranteeCpu*/ 10.0);
    guaranteedPoolConfig->ComputePromisedGuaranteeFairShare = true;
    auto guaranteedPool = CreateTestPool(strategyHost.Get(), "guaranteedPool", guaranteedPoolConfig);
    guaranteedPool->AttachParent(rootElement.Get());

    auto otherPool = CreateTestPool(strategyHost.Get(), "otherPool", CreateSimplePoolConfig(/*strongGuaranteeCpu*/ 10.0));
    otherPool->AttachParent(rootElement.Get());

    TJobResourcesWithQuota allocationResources;
    allocationResources.SetUserSlots(1);
    allocationResources.SetCpu(1);
    allocationResources.SetMemory(5);

    // Both pools demand the whole cluster, so the fair share of each one is its strong guarantee.
    auto operation = New<TOperationStrategyHostMock>(TJobResourcesWithQuotaList(11, allocationResources));
    auto operationElement = CreateTestOperationElement(strategyHost.Get(), operation, guaranteedPool.Get());
    IncreaseOperationResourceUsage(operationElement, allocationResources.ToJobResources() * 9.0);

    auto otherOperation = New<TOperationStrategyHostMock>(TJobResourcesWithQuotaList(20, allocationResources));
    CreateTestOperationElement(strategyHost.Get(), otherOperation, otherPool.Get());

    auto firstCheckTime = TInstant::Seconds(100);
    DoFairShareUpdate(strategyHost.Get(), rootElement, firstCheckTime);

    // Promised guarantee fair share and fair share are 0.5, usage is 0.45: within the tolerance only.
    EXPECT_EQ(ESchedulableStatus::Normal, operationElement->GetStatus());
    EXPECT_EQ(ESchedulableStatus::BelowFairShare, operationElement->GetStatusWithoutTolerance());

    TreeConfig_->UseBelowPromisedGuaranteeShareStatus = true;

    EXPECT_EQ(ESchedulableStatus::Normal, operationElement->GetStatus());
    EXPECT_EQ(ESchedulableStatus::BelowPromisedGuaranteeShare, operationElement->GetStatusWithoutTolerance());

    // Only the timestamps without tolerance are set and the starvation is not affected.
    rootElement->UpdateStarvationStatuses(firstCheckTime, /*enablePoolStarvation*/ true);
    auto secondCheckTime = firstCheckTime + TreeConfig_->FairShareStarvationTimeout + TDuration::Seconds(1);
    rootElement->UpdateStarvationStatuses(secondCheckTime, /*enablePoolStarvation*/ true);

    EXPECT_EQ(std::nullopt, operationElement->GetBelowFairShareSince());
    EXPECT_EQ(std::nullopt, operationElement->GetBelowPromisedGuaranteeShareSince());
    EXPECT_EQ(firstCheckTime, operationElement->GetBelowFairShareWithoutToleranceSince());
    EXPECT_EQ(firstCheckTime, operationElement->GetBelowPromisedGuaranteeShareWithoutToleranceSince());
    EXPECT_EQ(EStarvationStatus::NonStarving, operationElement->GetStarvationStatus());

    // Usage exactly meets the promised guarantee.
    IncreaseOperationResourceUsage(operationElement, allocationResources.ToJobResources());
    auto thirdCheckTime = secondCheckTime + TDuration::Seconds(1);
    DoFairShareUpdate(strategyHost.Get(), rootElement, thirdCheckTime);
    rootElement->UpdateStarvationStatuses(thirdCheckTime, /*enablePoolStarvation*/ true);

    EXPECT_EQ(ESchedulableStatus::Normal, operationElement->GetStatusWithoutTolerance());
    EXPECT_EQ(std::nullopt, operationElement->GetBelowFairShareWithoutToleranceSince());
    EXPECT_EQ(std::nullopt, operationElement->GetBelowPromisedGuaranteeShareWithoutToleranceSince());
}

TEST_F(TPoolTreeElementTest, SchedulingStatusUsesAdaptiveEpsilon)
{
    TJobResourcesWithQuota nodeResources;
    nodeResources.SetUserSlots(20);
    nodeResources.SetCpu(20);
    nodeResources.SetGpu(8);
    nodeResources.SetMemory(100);
    auto strategyHost = New<TSchedulerStrategyHostMock>(CreateTestExecNodeList(1, nodeResources));
    auto rootElement = CreateTestRootElement(strategyHost.Get());
    auto pool = CreateTestPool(strategyHost.Get(), "pool");
    pool->AttachParent(rootElement.Get());

    TJobResourcesWithQuota allocationResources;
    allocationResources.SetUserSlots(1);
    allocationResources.SetCpu(1);
    allocationResources.SetGpu(1);
    allocationResources.SetMemory(10);
    auto operation = New<TOperationStrategyHostMock>(TJobResourcesWithQuotaList(2, allocationResources));
    auto operationElement = CreateTestOperationElement(strategyHost.Get(), operation, pool.Get());

    struct TTestCase
    {
        EJobResourceType Resource;
        double Gap = 0.0;
        bool Below = false;
    };

    // For these limits epsilon is 5e-7 CPU, 1.25e-4 GPU and 1e-5 memory share.
    const std::vector<TTestCase> testCases = {
        {EJobResourceType::Cpu, 0.0, false},
        {EJobResourceType::Cpu, -1e-3, false},
        {EJobResourceType::Cpu, 2.5e-7, false},
        {EJobResourceType::Cpu, 1e-6, true},
        {EJobResourceType::Gpu, 6.25e-5, false},
        {EJobResourceType::Gpu, 2.5e-4, true},
        {EJobResourceType::Memory, 5e-6, false},
        {EJobResourceType::Memory, 2e-5, true},
    };

    for (bool allResourcesBlocked : {false, true}) {
        TreeConfig_->FairShareStarvationTolerance = allResourcesBlocked ? 1.0 : 0.8;
        DoFairShareUpdate(strategyHost.Get(), rootElement);

        for (const auto& element : std::vector<TPoolTreeElementPtr>{pool, operationElement}) {
            for (bool ignoreTolerance : {false, true}) {
                for (bool usePromisedGuaranteeStatus : {false, true}) {
                    TreeConfig_->UseBelowPromisedGuaranteeShareStatus = usePromisedGuaranteeStatus;
                    for (const auto& testCase : testCases) {
                        SCOPED_TRACE(Format(
                            "Resource: %v, Gap: %v, IgnoreTolerance: %v, Promised: %v, AllBlocked: %v, IsOperation: %v",
                            testCase.Resource,
                            testCase.Gap,
                            ignoreTolerance,
                            usePromisedGuaranteeStatus,
                            allResourcesBlocked,
                            element->IsOperation()));

                        auto& attributes = element->Attributes();
                        attributes.FairShare.Total = TResourceVector::Zero();
                        attributes.FairShare.Total[testCase.Resource] = 0.5;
                        attributes.PromisedGuaranteeFairShare.Total = attributes.FairShare.Total;
                        attributes.DemandShare = TResourceVector::Zero();
                        attributes.DemandShare[testCase.Resource] = allResourcesBlocked ? 0.5 : 1.0;
                        attributes.UsageShare = TResourceVector::Zero();
                        double bound = ignoreTolerance || allResourcesBlocked ? 0.5 : 0.4;
                        attributes.UsageShare[testCase.Resource] = bound - testCase.Gap;
                        attributes.UsageShare[EJobResourceType::Network] = 1.0;

                        auto expectedStatus = testCase.Below
                            ? (usePromisedGuaranteeStatus ? ESchedulableStatus::BelowPromisedGuaranteeShare : ESchedulableStatus::BelowFairShare)
                            : ESchedulableStatus::Normal;
                        auto status = ignoreTolerance
                            ? element->GetStatusWithoutTolerance()
                            : element->GetStatus();
                        EXPECT_EQ(expectedStatus, status);
                    }
                }
            }
        }
    }
}

TEST_F(TPoolTreeElementTest, BelowFairShareWithoutPromisedGuarantee)
{
    TJobResourcesWithQuota nodeResources;
    nodeResources.SetUserSlots(10);
    nodeResources.SetCpu(20);
    nodeResources.SetMemory(100);
    auto strategyHost = New<TSchedulerStrategyHostMock>(CreateTestExecNodeList(1, nodeResources));

    auto rootElement = CreateTestRootElement(strategyHost.Get());
    auto pool = CreateTestPool(strategyHost.Get(), "pool", CreateSimplePoolConfig(/*strongGuaranteeCpu*/ 10.0));
    pool->AttachParent(rootElement.Get());

    TJobResourcesWithQuota allocationResources;
    allocationResources.SetUserSlots(1);
    allocationResources.SetCpu(2);
    allocationResources.SetMemory(10);

    auto operation = New<TOperationStrategyHostMock>(TJobResourcesWithQuotaList(8, allocationResources));
    auto operationElement = CreateTestOperationElement(strategyHost.Get(), operation, pool.Get());
    IncreaseOperationResourceUsage(operationElement, allocationResources.ToJobResources() * 2.0);

    TreeConfig_->UseBelowPromisedGuaranteeShareStatus = true;

    DoFairShareUpdate(strategyHost.Get(), rootElement);

    EXPECT_EQ(ESchedulableStatus::BelowFairShare, operationElement->GetStatus());
}

TEST_F(TPoolTreeElementTest, BelowPromisedGuaranteeShareStarvation)
{
    TJobResourcesWithQuota nodeResources;
    nodeResources.SetUserSlots(10);
    nodeResources.SetCpu(20);
    nodeResources.SetMemory(100);
    auto strategyHost = New<TSchedulerStrategyHostMock>(CreateTestExecNodeList(1, nodeResources));

    auto rootElement = CreateTestRootElement(strategyHost.Get());

    auto poolConfig = CreateSimplePoolConfig(/*strongGuaranteeCpu*/ 10.0);
    poolConfig->ComputePromisedGuaranteeFairShare = true;
    auto pool = CreateTestPool(strategyHost.Get(), "pool", poolConfig);
    pool->AttachParent(rootElement.Get());

    TJobResourcesWithQuota allocationResources;
    allocationResources.SetUserSlots(1);
    allocationResources.SetCpu(2);
    allocationResources.SetMemory(10);

    auto operation = New<TOperationStrategyHostMock>(TJobResourcesWithQuotaList(8, allocationResources));
    auto operationElement = CreateTestOperationElement(strategyHost.Get(), operation, pool.Get());
    IncreaseOperationResourceUsage(operationElement, allocationResources.ToJobResources() * 2.0);

    TreeConfig_->UseBelowPromisedGuaranteeShareStatus = true;

    auto firstCheckTime = TInstant::Seconds(100);
    DoFairShareUpdate(strategyHost.Get(), rootElement, firstCheckTime);
    rootElement->UpdateStarvationStatuses(firstCheckTime, /*enablePoolStarvation*/ true);

    EXPECT_EQ(firstCheckTime, operationElement->GetBelowFairShareSince());
    EXPECT_EQ(firstCheckTime, operationElement->GetBelowPromisedGuaranteeShareSince());
    EXPECT_EQ(EStarvationStatus::NonStarving, operationElement->GetStarvationStatus());

    // The status drives the same starvation escalation as BelowFairShare.
    auto secondCheckTime = firstCheckTime + TreeConfig_->FairShareStarvationTimeout + TDuration::Seconds(1);
    rootElement->UpdateStarvationStatuses(secondCheckTime, /*enablePoolStarvation*/ true);

    EXPECT_EQ(firstCheckTime, operationElement->GetBelowFairShareSince());
    EXPECT_EQ(firstCheckTime, operationElement->GetBelowPromisedGuaranteeShareSince());
    EXPECT_EQ(EStarvationStatus::Starving, operationElement->GetStarvationStatus());

    IncreaseOperationResourceUsage(operationElement, allocationResources.ToJobResources() * 8.0);
    auto thirdCheckTime = secondCheckTime + TDuration::Seconds(1);
    DoFairShareUpdate(strategyHost.Get(), rootElement, thirdCheckTime);
    rootElement->UpdateStarvationStatuses(thirdCheckTime, /*enablePoolStarvation*/ true);

    EXPECT_EQ(std::nullopt, operationElement->GetBelowFairShareSince());
    EXPECT_EQ(std::nullopt, operationElement->GetBelowPromisedGuaranteeShareSince());
    EXPECT_EQ(EStarvationStatus::NonStarving, operationElement->GetStarvationStatus());
}

////////////////////////////////////////////////////////////////////////////////

// Integral volume tests.

TEST_F(TPoolTreeElementTest, TestVolumeOverflowDistributionSimple)
{
    auto strategyHost = CreateHostWith10NodesAnd10Cpu();
    auto rootElement = CreateTestRootElement(strategyHost.Get());
    auto ancestor = CreateTestPool(strategyHost.Get(), "ancestor", CreateIntegralPoolConfig(
        EIntegralGuaranteeType::None,
        /*flowCpu*/ 100.0,
        /*burstCpu*/ 100.0));
    ancestor->AttachParent(rootElement.Get());

    // 1% of cluster.
    auto acceptablePool = CreateTestPool(strategyHost.Get(), "acceptablePool", CreateRelaxedPoolConfig(/*flowCpu*/ 1.0));
    acceptablePool->AttachParent(ancestor.Get());

    // 10% of cluster.
    auto overflowedPool = CreateTestPool(strategyHost.Get(), "overflowedPool", CreateRelaxedPoolConfig(/*flowCpu*/ 10.0));
    overflowedPool->AttachParent(ancestor.Get());

    acceptablePool->InitAccumulatedResourceVolume(TResourceVolume());
    overflowedPool->InitAccumulatedResourceVolume(GetHugeVolume());
    {
        auto updateTime = TInstant::Now();
        DoFairShareUpdate(
            strategyHost.Get(),
            rootElement,
            /*now*/ updateTime,
            /*previousUpdateTime*/ updateTime - TDuration::Seconds(10));

        // 1% of cluster for 10 seconds.
        auto selfVolume = TResourceVolume(GetOnePercentOfCluster(), TDuration::Seconds(10));
        // 10% of cluster for 10 seconds.
        auto overflowedVolume = TResourceVolume(GetOnePercentOfCluster() * 10.0, TDuration::Seconds(10));
        auto expectedVolume = selfVolume + overflowedVolume;
        EXPECT_RESOURCE_VOLUME_NEAR(expectedVolume, acceptablePool->GetAccumulatedResourceVolume());
    }
}

TEST_F(TPoolTreeElementTest, TestVolumeOverflowDistributionWithMinimalVolumeShares)
{
    auto strategyHost = CreateHostWith10NodesAnd10Cpu();
    auto rootElement = CreateTestRootElement(strategyHost.Get());
    auto ancestor = CreateTestPool(strategyHost.Get(), "ancestor", CreateIntegralPoolConfig(
        EIntegralGuaranteeType::None,
        /*flowCpu*/ 100.0,
        /*burstCpu*/ 100.0));
    ancestor->AttachParent(rootElement.Get());

    // 1% of cluster.
    auto acceptablePool = CreateTestPool(strategyHost.Get(), "acceptablePool", CreateRelaxedPoolConfig(/*flowCpu*/ 1.0));
    acceptablePool->AttachParent(ancestor.Get());

    // 10% of cluster.
    auto overflowedPool = CreateTestPool(strategyHost.Get(), "overflowedPool", CreateRelaxedPoolConfig(/*flowCpu*/ 10.0));
    overflowedPool->AttachParent(ancestor.Get());

    acceptablePool->InitAccumulatedResourceVolume(TResourceVolume());
    overflowedPool->InitAccumulatedResourceVolume(GetHugeVolume());
    {
        // Volume overflow will be very small due to 1 millisecond interval.
        auto updateTime = TInstant::Now();
        DoFairShareUpdate(
            strategyHost.Get(),
            rootElement,
            /*now*/ updateTime,
            /*previousUpdateTime*/ updateTime - TDuration::MilliSeconds(1));

        // 1% of cluster for 1 millisecond.
        auto selfVolume = TResourceVolume(GetOnePercentOfCluster(), TDuration::MilliSeconds(1));
        // 10% of cluster for 1 millisecond.
        auto overflowedVolume = TResourceVolume(GetOnePercentOfCluster() * 10., TDuration::MilliSeconds(1));
        auto expectedVolume = selfVolume + overflowedVolume;
        auto actualVolume = acceptablePool->GetAccumulatedResourceVolume();

        EXPECT_EQ(expectedVolume.GetCpu(), actualVolume.GetCpu());
        EXPECT_NEAR(expectedVolume.GetMemory(), actualVolume.GetMemory(), 1);
        EXPECT_NEAR(expectedVolume.GetUserSlots(), actualVolume.GetUserSlots(), 1E-6);
        EXPECT_NEAR(expectedVolume.GetNetwork(), actualVolume.GetNetwork(), 1E-6);
        EXPECT_NEAR(expectedVolume.GetGpu(), actualVolume.GetGpu(), 1E-6);
    }
}

TEST_F(TPoolTreeElementTest, TestVolumeOverflowDistributionIfPoolDoesNotAcceptIt)
{
    auto strategyHost = CreateHostWith10NodesAnd10Cpu();
    auto rootElement = CreateTestRootElement(strategyHost.Get());
    auto ancestor = CreateTestPool(strategyHost.Get(), "ancestor", CreateIntegralPoolConfig(
        EIntegralGuaranteeType::None,
        /*flowCpu*/ 100.0,
        /*burstCpu*/ 100.0));
    ancestor->AttachParent(rootElement.Get());

    auto poolConfig = CreateRelaxedPoolConfig(/*flowCpu*/ 1.0);
    poolConfig->IntegralGuarantees->CanAcceptFreeVolume = false;
    // 1% of cluster.
    auto notAcceptablePool = CreateTestPool(strategyHost.Get(), "notAcceptablePool", poolConfig);
    notAcceptablePool->AttachParent(ancestor.Get());

    // 10% of cluster.
    auto overflowedPool = CreateTestPool(strategyHost.Get(), "overflowedPool", CreateRelaxedPoolConfig(/*flowCpu*/ 10.0));
    overflowedPool->AttachParent(ancestor.Get());

    notAcceptablePool->InitAccumulatedResourceVolume(TResourceVolume());
    overflowedPool->InitAccumulatedResourceVolume(GetHugeVolume());
    {
        auto updateTime = TInstant::Now();
        DoFairShareUpdate(
            strategyHost.Get(),
            rootElement,
            /*now*/ updateTime,
            /*previousUpdateTime*/ updateTime - TDuration::Seconds(10));

        auto selfVolume = TResourceVolume(GetOnePercentOfCluster(), TDuration::Seconds(10));
        EXPECT_RESOURCE_VOLUME_NEAR(selfVolume, notAcceptablePool->GetAccumulatedResourceVolume());
    }
}

TEST_F(TPoolTreeElementTest, TestVolumeOverflowDistributionWithLimitedAcceptablePool)
{
    auto strategyHost = CreateHostWith10NodesAnd10Cpu();
    auto rootElement = CreateTestRootElement(strategyHost.Get());

    auto ancestor = CreateTestPool(strategyHost.Get(), "ancestor", CreateIntegralPoolConfig(
        EIntegralGuaranteeType::None,
        /*flowCpu*/ 100.0,
        /*burstCpu*/ 100.0));
    ancestor->AttachParent(rootElement.Get());

    auto emptyVolumePool = CreateTestPool(strategyHost.Get(), "fullyAcceptablePool", CreateRelaxedPoolConfig(/*flowCpu*/ 1.0));
    emptyVolumePool->AttachParent(ancestor.Get());

    auto limitedAcceptablePool = CreateTestPool(strategyHost.Get(), "limitedAcceptablePool", CreateRelaxedPoolConfig(/*flowCpu*/ 1.0));
    limitedAcceptablePool->AttachParent(ancestor.Get());

    auto overflowedPool = CreateTestPool(strategyHost.Get(), "overflowedPool", CreateRelaxedPoolConfig(/*flowCpu*/ 10.0));
    overflowedPool->AttachParent(ancestor.Get());

    // 1% of cluster for 10 seconds.
    auto smallVolumeUnit = TResourceVolume(GetOnePercentOfCluster(), TDuration::Seconds(10));

    emptyVolumePool->InitAccumulatedResourceVolume(TResourceVolume());
    overflowedPool->InitAccumulatedResourceVolume(GetHugeVolume());

    // 1 flow cpu. It is needed for integral pool capacity.
    limitedAcceptablePool->Attributes().ResourceFlowRatio = 0.01;

    auto fullCapacity = limitedAcceptablePool->GetIntegralPoolCapacity();
    // Can accept three units until full capacity.
    limitedAcceptablePool->InitAccumulatedResourceVolume(fullCapacity - smallVolumeUnit * 3);
    {
        auto updateTime = TInstant::Now();
        DoFairShareUpdate(
            strategyHost.Get(),
            rootElement,
            /*now*/ updateTime,
            /*previousUpdateTime*/ updateTime - TDuration::Seconds(10));

        // Limited pool will get 1 (self volume) + 2 (from overflowed sibling) and will have full capacity.
        EXPECT_RESOURCE_VOLUME_NEAR(fullCapacity, limitedAcceptablePool->GetAccumulatedResourceVolume());

        // Empty volume pool will get 1 (self volume) + 8 (remaining from overflowed sibling).
        auto emptyVolumePoolVolume = smallVolumeUnit*9;
        EXPECT_RESOURCE_VOLUME_NEAR(emptyVolumePoolVolume, emptyVolumePool->GetAccumulatedResourceVolume());
    }
}

TEST_F(TPoolTreeElementTest, TestAccumulatedResourceVolumeRatioBeforeFairShareUpdate)
{
    auto strategyHost = CreateHostWith10NodesAnd10Cpu();
    auto rootElement = CreateTestRootElement(strategyHost.Get());

    auto relaxedPool = CreateTestPool(strategyHost.Get(), "relaxed", CreateRelaxedPoolConfig(/*flowCpu*/ 100.0));
    relaxedPool->AttachParent(rootElement.Get());
    EXPECT_EQ(0.0, relaxedPool->GetAccumulatedResourceRatioVolume());
}

TEST_F(TPoolTreeElementTest, TestPoolCapacityDoesntDecreaseExistingAccumulatedVolume)
{
    auto strategyHost = CreateHostWith10NodesAnd10Cpu();
    auto rootElement = CreateTestRootElement(strategyHost.Get());

    auto relaxedPool = CreateTestPool(strategyHost.Get(), "relaxed", CreateRelaxedPoolConfig(/*flowCpu*/ 100));
    relaxedPool->AttachParent(rootElement.Get());

    auto hugeVolume = GetHugeVolume();
    relaxedPool->InitAccumulatedResourceVolume(hugeVolume);
    {
        auto now = TInstant::Now();
        // Enable refill of volume.
        DoFairShareUpdate(
            strategyHost.Get(),
            rootElement,
            now,
            now - TDuration::Seconds(1));

        auto updatedVolume = relaxedPool->GetAccumulatedResourceVolume();
        EXPECT_EQ(hugeVolume.GetCpu(), updatedVolume.GetCpu());
        EXPECT_EQ(hugeVolume.GetMemory(), updatedVolume.GetMemory());
        EXPECT_EQ(hugeVolume.GetUserSlots(), updatedVolume.GetUserSlots());
        EXPECT_EQ(hugeVolume.GetGpu(), updatedVolume.GetGpu());
        EXPECT_EQ(hugeVolume.GetNetwork(), updatedVolume.GetNetwork());
    }
}

////////////////////////////////////////////////////////////////////////////////

// Other tests.

TEST_F(TPoolTreeElementTest, TestGetPoolPath)
{
    auto strategyHost = New<TSchedulerStrategyHostMock>();
    auto rootElement = CreateTestRootElement(strategyHost.Get());

    auto poolA = CreateTestPool(strategyHost.Get(), "PoolA");
    poolA->AttachParent(rootElement.Get());
    auto poolB = CreateTestPool(strategyHost.Get(), "PoolB");
    poolB->AttachParent(poolA.Get());
    auto poolC = CreateTestPool(strategyHost.Get(), "PoolC");
    poolC->AttachParent(poolB.Get());

    EXPECT_EQ(poolC->GetFullPath(/*explicitOnly*/ true), "/default");
    EXPECT_EQ(poolC->GetFullPath(/*explicitOnly*/ false), "/default/PoolA/PoolB/PoolC");

    // NB. Setting non-default config makes pools explicit.
    poolA->SetConfig(New<TPoolConfig>());
    poolB->SetConfig(New<TPoolConfig>());
    poolC->SetConfig(New<TPoolConfig>());

    EXPECT_EQ(poolC->GetFullPath(/*explicitOnly*/ true), "/default/PoolA/PoolB/PoolC");
    EXPECT_EQ(poolC->GetFullPath(/*explicitOnly*/ false), "/default/PoolA/PoolB/PoolC");

    // NB. Setting default config makes pools non-explicit.
    poolC->SetDefaultConfig();

    EXPECT_EQ(poolC->GetFullPath(/*explicitOnly*/ true), "/default/PoolA/PoolB");
    EXPECT_EQ(poolC->GetFullPath(/*explicitOnly*/ false), "/default/PoolA/PoolB/PoolC");
}

////////////////////////////////////////////////////////////////////////////////

TEST_F(TPoolTreeElementTest, DiscreteDemandExport)
{
    auto strategyHost = CreateHostWithSingleNodeAnd10Cpu();
    auto rootElement = CreateTestRootElement(strategyHost.Get());
    auto [operationElement, operationHost] = CreateOperationWithAllocations(
        /*allocationCount*/ 1,
        strategyHost.Get(),
        rootElement.Get());
    operationHost->SetBriefVanillaTaskSpecs(TBriefVanillaTaskSpecMap{{"task", TBriefVanillaTaskSpec{.JobCount = 1}}});
    TreeConfig_->EnableDiscreteFairShareRedistribution = true;

    for (bool considerAsGang : {true, false}) {
        SCOPED_TRACE(considerAsGang);
        TreeConfig_->ConsiderSingleAllocationVanillaOperationsAsGang = considerAsGang;
        DoFairShareUpdate(strategyHost.Get(), rootElement);
        const auto& discreteDemand = operationElement->DiscreteDemand();
        ASSERT_EQ(considerAsGang, discreteDemand.has_value());

        if (considerAsGang) {
            ASSERT_EQ(1, discreteDemand->GetStepCount());
            EXPECT_EQ(operationElement->Attributes().DemandShare, discreteDemand->GetStep(0).Resources);
            EXPECT_EQ(0, discreteDemand->GetStep(0).Count);
        }
    }

    TreeConfig_->ConsiderSingleAllocationVanillaOperationsAsGang = true;
    auto runtimeParameters = operationElement->GetRuntimeParameters();
    runtimeParameters->ResourceLimits->Cpu = 0.5;
    DoFairShareUpdate(strategyHost.Get(), rootElement);
    EXPECT_EQ(TCpuResource(1.0), operationElement->ResourceDemand().GetCpu());
    ASSERT_TRUE(operationElement->DiscreteDemand().has_value());
    EXPECT_TRUE(operationElement->DiscreteDemand()->IsEmpty());
    EXPECT_EQ(TResourceVector::Zero(), operationElement->Attributes().FairShare.Total);

    runtimeParameters->ResourceLimits->Cpu.reset();
    DoFairShareUpdate(strategyHost.Get(), rootElement);
    ASSERT_TRUE(operationElement->DiscreteDemand().has_value());
    ASSERT_EQ(1, operationElement->DiscreteDemand()->GetStepCount());
    EXPECT_EQ(operationElement->Attributes().DemandShare, operationElement->Attributes().FairShare.Total);

    TreeConfig_->EnableDiscreteFairShareRedistribution = false;
    DoFairShareUpdate(strategyHost.Get(), rootElement);
    EXPECT_FALSE(operationElement->DiscreteDemand().has_value());
}

TEST_F(TPoolTreeElementTest, DiscreteDemandForGangWithoutPendingAllocations)
{
    auto strategyHost = CreateHostWithSingleNodeAnd10Cpu();

    TreeConfig_->EnableDiscreteFairShareRedistribution = true;

    auto rootElement = CreateTestRootElement(strategyHost.Get());

    auto [operationElement, operationHost] = CreateGangOperationWithAllocations(
        /*allocationCount*/ 0,
        strategyHost.Get(),
        rootElement.Get());
    operationHost->SetUnschedulableReason(EUnschedulableReason::NoPendingAllocations);

    DoFairShareUpdate(strategyHost.Get(), rootElement);
    ASSERT_EQ(TJobResources(), operationElement->ResourceDemand());
    ASSERT_TRUE(operationElement->DiscreteDemand().has_value());
    EXPECT_TRUE(operationElement->DiscreteDemand()->IsEmpty());
    EXPECT_EQ(TResourceVector::Zero(), operationElement->Attributes().FairShare.Total);

    TJobResources heldResources;
    heldResources.SetUserSlots(3);
    heldResources.SetCpu(3);
    heldResources.SetMemory(30_MB);
    IncreaseOperationResourceUsage(operationElement, heldResources);

    DoFairShareUpdate(strategyHost.Get(), rootElement);
    ASSERT_EQ(heldResources, operationElement->ResourceDemand());

    const auto& discreteDemand = operationElement->DiscreteDemand();
    ASSERT_TRUE(discreteDemand.has_value());
    ASSERT_EQ(1, discreteDemand->GetStepCount());
    const auto& step = discreteDemand->GetStep(0);
    EXPECT_EQ(operationElement->Attributes().DemandShare, step.Resources);
    EXPECT_EQ(0, step.Count);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace
} // namespace NYT::NScheduler::NStrategy
