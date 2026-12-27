#include "node_shard.h"

#include "node_manager.h"
#include "operation_controller.h"
#include "controller_agent.h"
#include "bootstrap.h"
#include "helpers.h"

#include <yt/yt/server/scheduler/strategy/persistent_state.h>
#include <yt/yt/server/scheduler/strategy/strategy.h>
#include <yt/yt/server/scheduler/strategy/scheduling_heartbeat_context.h>

#include <yt/yt/server/scheduler/common/allocation.h>

#include <yt/yt/server/lib/controller_agent/helpers.h>

#include <yt/yt/server/lib/exec_node/public.h>

#include <yt/yt/server/lib/misc/job_report.h>

#include <yt/yt/server/lib/scheduler/config.h>
#include <yt/yt/server/lib/scheduler/helpers.h>

#include <yt/yt/server/lib/scheduler/proto/allocation_tracker_service.pb.h>
#include <yt/yt/server/lib/scheduler/proto/controller_agent_tracker_service.pb.h>

#include <yt/yt/ytlib/api/native/client.h>
#include <yt/yt/ytlib/api/native/connection.h>

#include <yt/yt/ytlib/job_proxy/public.h>

#include <yt/yt/ytlib/scheduler/proto/resources.pb.h>

#include <yt/yt/client/object_client/helpers.h>

#include <yt/yt/core/misc/finally.h>

#include <yt/yt/core/concurrency/context_switch.h>
#include <yt/yt/core/concurrency/delayed_executor.h>
#include <yt/yt/core/concurrency/periodic_executor.h>

#include <yt/yt/core/actions/cancelable_context.h>

#include <yt/yt/core/ytree/ypath_resolver.h>

namespace NYT::NScheduler {

////////////////////////////////////////////////////////////////////////////////

using namespace NChunkClient;
using namespace NCypressClient;
using namespace NConcurrency;
using namespace NControllerAgent;
using namespace NNodeTrackerClient;
using namespace NObjectClient;
using namespace NProfiling;
using namespace NYTree;
using namespace NYson;

using NNodeTrackerClient::TNodeId;

using NYT::FromProto;
using NYT::ToProto;

////////////////////////////////////////////////////////////////////////////////

namespace {

void SetControllerAgentDescriptor(
    const TAgentId& agentId,
    const TAddressMap& addresses,
    TIncarnationId incarnationId,
    NControllerAgent::NProto::TControllerAgentDescriptor* proto)
{
    ToProto(proto->mutable_addresses(), addresses);
    ToProto(proto->mutable_incarnation_id(), incarnationId);
    ToProto(proto->mutable_agent_id(), agentId);
}

void SetControllerAgentIncarnationId(
    const TControllerAgentPtr& agent,
    NControllerAgent::NProto::TControllerAgentDescriptor* proto)
{
    ToProto(proto->mutable_incarnation_id(), agent->GetIncarnationId());
}

void AddAllocationToPreempt(
    NProto::NNode::TRspHeartbeat* response,
    TAllocationId allocationId,
    TDuration duration,
    const std::optional<std::string>& preemptionReason,
    const std::optional<TPreemptedFor>& preemptedFor)
{
    auto allocationToPreempt = response->add_allocations_to_preempt();
    ToProto(allocationToPreempt->mutable_allocation_id(), allocationId);
    allocationToPreempt->set_timeout(ToProto(duration));

    // COMPAT(pogorelov): Remove after 23.3 will be everywhere.
    allocationToPreempt->set_interruption_reason(ToProto(EInterruptionReason::Preemption));

    if (preemptionReason) {
        allocationToPreempt->set_preemption_reason(*preemptionReason);
    }

    if (preemptedFor) {
        ToProto(allocationToPreempt->mutable_preempted_for(), *preemptedFor);
    }
}

std::optional<EAbortReason> ParseAbortReason(const TError& error, TAllocationId allocationId, const NLogging::TLogger& Logger)
{
    auto abortReasonString = error.Attributes().Find<std::string>("abort_reason");
    if (!abortReasonString) {
        return {};
    }

    auto abortReason = TryParseEnum<EAbortReason>(*abortReasonString);
    if (!abortReason) {
        YT_TLOG_DEBUG("Failed to parse abort reason from result")
            .With("AllocationId", allocationId)
            .With("UnparsedAbortReason", *abortReasonString);
    }

    return abortReason;
}

void AddAllocationToAbort(NProto::NNode::TRspHeartbeat* response, const TAllocationToAbort& allocationToAbort)
{
    NProto::ToProto(response->add_allocations_to_abort(), allocationToAbort);
}

} // namespace

////////////////////////////////////////////////////////////////////////////////

void MergeAllocationUpdates(
    NStrategy::TAllocationUpdate* update,
    const NStrategy::TAllocationUpdate& otherUpdate)
{
    YT_VERIFY(update->AllocationId == otherUpdate.AllocationId);
    YT_VERIFY(update->OperationId == otherUpdate.OperationId);
    YT_VERIFY(update->ControllerEpoch == otherUpdate.ControllerEpoch);
    YT_VERIFY(!update->AllocationResources || update->ResourcesUpdateTime > 0);
    YT_VERIFY(!otherUpdate.AllocationResources || otherUpdate.ResourcesUpdateTime > 0);

    update->Finished |= otherUpdate.Finished;

    if (otherUpdate.PreemptibleProgressStartTime &&
        (!update->PreemptibleProgressStartTime ||
            *update->PreemptibleProgressStartTime < *otherUpdate.PreemptibleProgressStartTime))
    {
        update->PreemptibleProgressStartTime = otherUpdate.PreemptibleProgressStartTime;
    }

    if (otherUpdate.AllocationResources &&
        (!update->AllocationResources || update->ResourcesUpdateTime < otherUpdate.ResourcesUpdateTime))
    {
        update->AllocationResources = otherUpdate.AllocationResources;
        update->ResourcesUpdateTime = otherUpdate.ResourcesUpdateTime;
    }
}

////////////////////////////////////////////////////////////////////////////////

TNodeShardGlobalSensors::TNodeShardGlobalSensors(TNodeShard* nodeShard)
    : NodeShard_(nodeShard)
{
    auto globalProfiler = SchedulerProfiler().WithGlobal();
    auto nodeShardProfiler = globalProfiler.WithTag("node_shard_id", ToString(nodeShard->GetId()));

    {
        auto nodeHeartbeatProfiler = nodeShardProfiler.WithPrefix("/node_heartbeat");

        SoftConcurrentHeartbeatLimitReachedCounter_ = nodeHeartbeatProfiler
            .WithTag("limit_type", "soft")
            .Counter("/concurrent_limit_reached_count");
        HardConcurrentHeartbeatLimitReachedCounter_ = nodeHeartbeatProfiler
            .WithTag("limit_type", "hard")
            .Counter("/concurrent_limit_reached_count");
        ConcurrentHeartbeatComplexityLimitReachedCounter_ = nodeHeartbeatProfiler
            .Counter("/concurrent_complexity_limit_reached_count");
        HeartbeatWithScheduleAllocationsCounter_ = nodeHeartbeatProfiler
            .Counter("/with_schedule_jobs_count");
        HeartbeatAllocationCounter_ = nodeHeartbeatProfiler
            .Counter("/job_count");
        HeartbeatCounter_ = nodeHeartbeatProfiler
            .Counter("/count");
        HeartbeatRequestProtoMessageBytes_ = nodeHeartbeatProfiler
            .Counter("/request/proto_message_bytes");
        HeartbeatResponseProtoMessageBytes_ = nodeHeartbeatProfiler
            .Counter("/response/proto_message_bytes");
        HeartbeatRegisteredControllerAgentsBytes_ = nodeHeartbeatProfiler
            .Counter("/response/proto_registered_controller_agents_bytes");
    }

    nodeShardProfiler.AddFuncGauge("/jobs/registered_job_count", MakeStrong(this), [this] {
        return NodeShard_->GetActiveAllocationCount();
    });
    nodeShardProfiler.AddFuncGauge("/jobs/submit_to_strategy_count", MakeStrong(this), [this] {
        return NodeShard_->GetSubmitToStrategyAllocationCount();
    });
    nodeShardProfiler.AddFuncGauge("/total_scheduling_heartbeat_complexity", MakeStrong(this), [this] {
        return NodeShard_->GetTotalConcurrentHeartbeatComplexity();
    });
    nodeShardProfiler.AddFuncGauge("/exec_node_count", MakeStrong(this), [this] {
        return NodeShard_->GetExecNodeCount();
    });
    nodeShardProfiler.AddFuncGauge("/total_node_count", MakeStrong(this), [this] {
        return NodeShard_->GetTotalNodeCount();
    });

    UnutilizedResourcesProducer_ = New<TBufferedProducer>();
    globalProfiler.AddProducer("/unutilized_node_resources", UnutilizedResourcesProducer_);
}

void TNodeShardGlobalSensors::UpdateRunningAllocationProfilingCounter(const TAllocationPtr& allocation, int value)
{
    auto allocationState = allocation->GetState();

    YT_VERIFY(allocationState <= EAllocationState::Running);

    auto createGauge = [&] {
        return SchedulerProfiler()
            .WithTags(TTagSet(TTagList{
                {ProfilingPoolTreeKey, allocation->GetTreeId()},
                {"state", FormatEnum(allocationState)}
            }))
            .Gauge("/allocations/running_allocation_count");
    };

    TRunningAllocationCounterKey key(allocationState, allocation->GetTreeId());

    auto it = RunningAllocationCounters_.find(key);
    if (it == RunningAllocationCounters_.end()) {
        it = RunningAllocationCounters_.emplace(
            std::move(key),
            std::pair(
                0,
                createGauge())).first;
    }

    auto& [count, gauge] = it->second;
    count += value;
    gauge.Update(count);
}

void TNodeShardGlobalSensors::IncrementFinishedAllocationProfilingCounter(const TAllocationPtr& allocation, bool aborted)
{
    auto createCounter = [&] {
        return SchedulerProfiler()
            .WithTags(TTagSet(TTagList{
                {ProfilingPoolTreeKey, allocation->GetTreeId()},
                {"aborted", std::string(FormatBool(aborted))},
            }))
            .Counter("/allocations/finished_allocation_count");
    };

    auto key = TFinishedAllocationCounterKey(aborted, allocation->GetTreeId());

    auto it = FinishedAllocationCounters_.find(key);
    if (it == end(FinishedAllocationCounters_)) {
        it = FinishedAllocationCounters_.emplace(
            std::move(key),
            createCounter()).first;
    }

    auto& counter = it->second;
    counter.Increment();
}

////////////////////////////////////////////////////////////////////////////////

TNodeShard::TNodeShard(
    int id,
    TSchedulerConfigPtr config,
    INodeShardHost* host,
    INodeManagerHost* managerHost,
    TBootstrap* bootstrap)
    : Id_(id)
    , Config_(std::move(config))
    , Host_(host)
    , ManagerHost_(managerHost)
    , Bootstrap_(bootstrap)
    // NB: We intentionally use ':' separator here, since we believe that all node shard
    // threads are equally loaded.
    , ActionQueue_(New<TActionQueue>(Format("NodeShard:%v", id)))
    , CachedExecNodeDescriptorsRefresher_(New<TPeriodicExecutor>(
        GetInvoker(),
        BIND(&TNodeShard::UpdateExecNodeDescriptors, MakeWeak(this)),
        Config_->NodeShardExecNodesCacheUpdatePeriod))
    , ResourceStatisticsByTagsCache_(New<TResourceStatisticsByTagsCache>(
        Config_->SchedulingTagFilterExpireTimeout,
        GetInvoker()))
    , Logger(NodeShardLogger().WithTag("NodeShardId", Id_))
    , RemoveOutdatedScheduleAllocationEntryExecutor_(New<TPeriodicExecutor>(
        GetInvoker(),
        BIND(&TNodeShard::RemoveOutdatedScheduleAllocationEntries, MakeWeak(this)),
        Config_->ScheduleAllocationEntryCheckPeriod))
    , SubmitAllocationsToStrategyExecutor_(New<TPeriodicExecutor>(
        GetInvoker(),
        BIND(&TNodeShard::SubmitAllocationsToStrategy, MakeWeak(this)),
        Config_->NodeShardSubmitAllocationsToStrategyPeriod))
    , UpdateUnutilizedResourcesSensorsExecutor_(New<TPeriodicExecutor>(
        GetInvoker(),
        BIND(&TNodeShard::UpdateUnutilizedResourcesSensors, MakeWeak(this)),
        Config_->UnutilizedResourcesSensorsUpdatePeriod))
{ }

int TNodeShard::GetId() const
{
    return Id_;
}

const IInvokerPtr& TNodeShard::GetInvoker() const
{
    return ActionQueue_->GetInvoker();
}

void TNodeShard::UpdateConfig(const TSchedulerConfigPtr& config)
{
    YT_ASSERT_INVOKER_AFFINITY(GetInvoker());

    Config_ = config;

    RemoveOutdatedScheduleAllocationEntryExecutor_->SetPeriod(config->ScheduleAllocationEntryCheckPeriod);
    SubmitAllocationsToStrategyExecutor_->SetPeriod(config->NodeShardSubmitAllocationsToStrategyPeriod);
    CachedExecNodeDescriptorsRefresher_->SetPeriod(config->NodeShardExecNodesCacheUpdatePeriod);
    UpdateUnutilizedResourcesSensorsExecutor_->SetPeriod(config->UnutilizedResourcesSensorsUpdatePeriod);
    ResourceStatisticsByTagsCache_->SetExpirationTimeout(Config_->SchedulingTagFilterExpireTimeout);
}

IInvokerPtr TNodeShard::OnMasterConnected(const TNodeShardMasterHandshakeResultPtr& result)
{
    YT_ASSERT_INVOKER_AFFINITY(GetInvoker());

    DoCleanup();

    YT_VERIFY(!Connected_);
    Connected_ = true;

    WaitingForRegisterOperationIds_ = result->OperationIds;

    YT_VERIFY(!CancelableContext_);
    CancelableContext_ = New<TCancelableContext>();
    CancelableInvoker_ = CancelableContext_->CreateInvoker(GetInvoker());

    YT_VERIFY(!GlobalSensors_);
    GlobalSensors_ = New<TNodeShardGlobalSensors>(this);

    CachedExecNodeDescriptorsRefresher_->Start();
    SubmitAllocationsToStrategyExecutor_->Start();
    UpdateUnutilizedResourcesSensorsExecutor_->Start();
    RemoveOutdatedScheduleAllocationEntryExecutor_->Start();

    return CancelableInvoker_;
}

void TNodeShard::OnMasterDisconnected()
{
    YT_ASSERT_INVOKER_AFFINITY(GetInvoker());

    DoCleanup();
}

void TNodeShard::ValidateConnected()
{
    YT_ASSERT_INVOKER_AFFINITY(GetInvoker());

    if (!Connected_) {
        THROW_ERROR_EXCEPTION(
            NRpc::EErrorCode::Unavailable,
            "Node shard is not connected");
    }
}

void TNodeShard::DoCleanup()
{
    Connected_ = false;

    if (CancelableContext_) {
        CancelableContext_->Cancel(TError("Node shard disconnected"));
        CancelableContext_.Reset();
    }

    CancelableInvoker_.Reset();

    YT_UNUSED_FUTURE(CachedExecNodeDescriptorsRefresher_->Stop());
    YT_UNUSED_FUTURE(UpdateUnutilizedResourcesSensorsExecutor_->Stop());
    YT_UNUSED_FUTURE(RemoveOutdatedScheduleAllocationEntryExecutor_->Stop());
    YT_UNUSED_FUTURE(SubmitAllocationsToStrategyExecutor_->Stop());

    for (const auto& [nodeId, node] : IdToNode_) {
        TLeaseManager::CloseLease(node->GetRegistrationLease());
        TLeaseManager::CloseLease(node->GetHeartbeatLease());
    }

    IdToOperationState_.clear();

    IdToNode_.clear();
    ExecNodeCount_ = 0;
    TotalNodeCount_ = 0;

    ActiveAllocationCount_ = 0;

    GlobalSensors_.Reset();

    AllocationsToSubmitToStrategy_.clear();

    ConcurrentHeartbeatCount_ = 0;
    ConcurrentHeartbeatComplexity_ = 0;

    JobReporterQueueIsTooLargeNodeCount_ = 0;

    AllocationIdToScheduleEntry_.clear();
    OperationIdToAllocationIterators_.clear();

    RegisteredAgents_.clear();
    RegisteredAgentIncarnationIds_.clear();
}

void TNodeShard::RegisterOperation(
    TOperationId operationId,
    TControllerEpoch controllerEpoch,
    const IOperationControllerPtr& controller,
    bool waitingForRevival)
{
    YT_ASSERT_INVOKER_AFFINITY(GetInvoker());
    YT_VERIFY(Connected_);

    EmplaceOrCrash(
        IdToOperationState_,
        operationId,
        TOperationState(controller, waitingForRevival, ++CurrentEpoch_, controllerEpoch));

    WaitingForRegisterOperationIds_.erase(operationId);

    YT_TLOG_DEBUG("Operation registered at node shard")
        .With("OperationId", operationId)
        .With("WaitingForRevival", waitingForRevival);
}

void TNodeShard::StartOperationRevival(TOperationId operationId, TControllerEpoch newControllerEpoch)
{
    YT_ASSERT_INVOKER_AFFINITY(GetInvoker());
    YT_VERIFY(Connected_);

    auto& operationState = GetOperationState(operationId);
    operationState.WaitingForRevival = true;
    operationState.ForbidNewAllocations = false;
    operationState.OperationUnreadyLoggedAllocationIds = THashSet<TAllocationId>();
    operationState.ControllerEpoch = newControllerEpoch;

    YT_TLOG_DEBUG("Operation revival started at node shard")
        .With("OperationId", operationId)
        .With("AllocationCount", operationState.Allocations.size())
        .With("NewControllerEpoch", newControllerEpoch);

    auto allocations = operationState.Allocations;
    for (const auto& [allocationId, allocation] : allocations) {
        UnregisterAllocation(allocation, /*causedByRevival*/ true);
        AllocationsToSubmitToStrategy_.erase(allocationId);
    }

    for (const auto allocationId : operationState.AllocationsToSubmitToStrategy) {
        AllocationsToSubmitToStrategy_.erase(allocationId);
    }
    operationState.AllocationsToSubmitToStrategy.clear();

    RemoveOperationScheduleAllocationEntries(operationId);

    YT_VERIFY(operationState.Allocations.empty());
}

void TNodeShard::FinishOperationRevival(
    TOperationId operationId,
    const std::vector<TAllocationPtr>& allocations)
{
    YT_ASSERT_INVOKER_AFFINITY(GetInvoker());
    YT_VERIFY(Connected_);

    auto& operationState = GetOperationState(operationId);

    YT_VERIFY(operationState.WaitingForRevival);
    operationState.WaitingForRevival = false;
    operationState.ForbidNewAllocations = false;
    operationState.ControllerTerminated = false;
    operationState.OperationUnreadyLoggedAllocationIds = THashSet<TAllocationId>();

    for (const auto& allocation : allocations) {
        auto node = GetOrRegisterNode(
            allocation->GetRevivalNodeId(),
            TNodeDescriptor(allocation->GetRevivalNodeAddress()),
            ENodeState::Online);
        allocation->SetNode(node);
        RegisterAllocation(allocation);
    }

    YT_TLOG_DEBUG("Operation revival finished at node shard")
        .With("OperationId", operationId)
        .With("RevivedAllocationCount", allocations.size());
}

void TNodeShard::ResetOperationRevival(TOperationId operationId)
{
    YT_ASSERT_INVOKER_AFFINITY(GetInvoker());
    YT_VERIFY(Connected_);

    auto& operationState = GetOperationState(operationId);

    operationState.WaitingForRevival = false;
    operationState.ForbidNewAllocations = false;
    operationState.ControllerTerminated = false;
    operationState.OperationUnreadyLoggedAllocationIds = THashSet<TAllocationId>();

    YT_TLOG_DEBUG("Operation revival state reset at node shard")
        .With("OperationId", operationId);
}

void TNodeShard::UnregisterOperation(TOperationId operationId)
{
    YT_ASSERT_INVOKER_AFFINITY(GetInvoker());
    YT_VERIFY(Connected_);

    auto it = IdToOperationState_.find(operationId);
    YT_VERIFY(it != IdToOperationState_.end());
    auto& operationState = it->second;

    for (const auto& allocation : operationState.Allocations) {
        YT_VERIFY(allocation.second->GetUnregistered());
    }

    for (const auto allocationId : operationState.AllocationsToSubmitToStrategy) {
        AllocationsToSubmitToStrategy_.erase(allocationId);
    }

    IdToOperationState_.erase(it);

    YT_TLOG_DEBUG("Operation unregistered from node shard")
        .With("OperationId", operationId);
}

void TNodeShard::UnregisterAndRemoveNodeById(TNodeId nodeId)
{
    YT_ASSERT_INVOKER_AFFINITY(GetInvoker());

    auto it = IdToNode_.find(nodeId);
    if (it != IdToNode_.end()) {
        const auto& node = it->second;
        UnregisterNode(node);
        RemoveNode(node);
    }
}

void TNodeShard::AbortAllocationsAtNode(TNodeId nodeId, EAbortReason reason)
{
    YT_ASSERT_INVOKER_AFFINITY(GetInvoker());

    auto it = IdToNode_.find(nodeId);
    if (it != IdToNode_.end()) {
        const auto& node = it->second;
        AbortAllAllocationsAtNode(node, reason);
    }
}

void TNodeShard::ProcessHeartbeat(const TScheduler::TCtxNodeHeartbeatPtr& context)
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    GetInvoker()->Invoke(
        BIND([=, this, this_ = MakeStrong(this)] {
            YT_ASSERT_INVOKER_AFFINITY(GetInvoker());

            try {
                ValidateConnected();
                SwitchTo(CancelableInvoker_);

                DoProcessHeartbeat(context);
            } catch (const std::exception& ex) {
                context->Reply(TError(ex));
            }
        }));
}

void TNodeShard::DoProcessHeartbeat(const TScheduler::TCtxNodeHeartbeatPtr& context)
{
    YT_ASSERT_INVOKER_AFFINITY(CancelableInvoker_);

    const auto& strategy = ManagerHost_->GetStrategy();

    auto* request = &context->Request();
    auto* response = &context->Response();

    if (GlobalSensors_) {
        GlobalSensors_->HeartbeatRequestProtoMessageBytes().Increment(request->ByteSizeLong());
    }

    int jobReporterWriteFailuresCount = 0;
    if (request->has_job_reporter_write_failures_count()) {
        jobReporterWriteFailuresCount = request->job_reporter_write_failures_count();
    }
    if (jobReporterWriteFailuresCount > 0) {
        JobReporterWriteFailuresCount_.fetch_add(jobReporterWriteFailuresCount, std::memory_order::relaxed);
    }

    auto nodeId = FromProto<TNodeId>(request->node_id());
    auto descriptor = FromProto<TNodeDescriptor>(request->node_descriptor());
    auto resourceLimits = ToJobResources(request->resource_limits());
    auto resourceUsage = ToJobResources(request->resource_usage());

    context->AnnotateRequest()
        .With("NodeId", nodeId)
        .With("NodeAddress", descriptor.GetDefaultAddress())
        .With("ResourceUsage", ManagerHost_->FormatHeartbeatResourceUsage( resourceUsage, resourceLimits, request->disk_resources()))
        .With("AllocationCount", request->allocations_size());

    YT_VERIFY(Host_->GetNodeShardId(nodeId) == Id_);

    auto node = GetOrRegisterNode(nodeId, descriptor, ENodeState::Online);

    auto maybePauseHeartbeat = [&] (bool beforeStateCheck) {
        auto isPaused = [&] {
            return beforeStateCheck
                ? Config_->TestingOptions->PauseNodeHeartbeatsBeforeStateCheck
                : Config_->TestingOptions->PauseNodeHeartbeatsAfterStateCheck;
        };
        if (isPaused()) {
            node->SetHeartbeatPaused(true);
            auto guard = Finally([&] { node->SetHeartbeatPaused(false); });
            while (isPaused()) {
                TDelayedExecutor::WaitForDuration(TDuration::MilliSeconds(10));
            }
        }
    };
    maybePauseHeartbeat(/*beforeStateCheck*/ true);

    if (node->GetSchedulerState() == ENodeState::Online) {
        // NB: Resource limits and usage of node should be updated even if
        // node is offline at master to avoid getting incorrect total limits
        // when node becomes online.
        UpdateNodeResources(
            node,
            resourceLimits,
            resourceUsage,
            FromProto<TDiskResources>(request->disk_resources()));
    }

    TLeaseManager::RenewLease(node->GetHeartbeatLease(), Config_->NodeHeartbeatTimeout);
    TLeaseManager::RenewLease(node->GetRegistrationLease(), Config_->NodeRegistrationTimeout);

    auto strategyProxy = strategy->CreateNodeHeartbeatStrategyProxy(
        node->GetId(),
        node->GetDefaultAddress(),
        node->Tags(),
        node->GetMatchingTreeCookie());
    node->SetMatchingTreeCookie(strategyProxy->GetMatchingTreeCookie());

    bool isThrottlingActive = false;
    {
        // We need to prevent context switched between checking node state and BeginNodeHeartbeatProcessing.
        TForbidContextSwitchGuard guard;
        if (node->GetMasterState() != NNodeTrackerClient::ENodeState::Online || node->GetSchedulerState() != ENodeState::Online) {
            auto error = TError("Node is not online: master state is %Qlv, scheduler state is %Qlv",
                node->GetMasterState(),
                node->GetSchedulerState());
            if (!node->GetRegistrationError().IsOK()) {
                error = error.With(node->GetRegistrationError());
            }
            context->Reply(error);
            return;
        }

        // We should process only one heartbeat at a time from the same node.
        if (node->GetHasOngoingHeartbeat()) {
            context->Reply(TError("Node already has an ongoing heartbeat"));
            return;
        }

        if (request->has_job_reporter_queue_is_too_large()) {
            auto oldValue = node->GetJobReporterQueueIsTooLarge();
            auto newValue = request->job_reporter_queue_is_too_large();
            if (oldValue && !newValue) {
                --JobReporterQueueIsTooLargeNodeCount_;
            }
            if (!oldValue && newValue) {
                ++JobReporterQueueIsTooLargeNodeCount_;
            }
            YT_TLOG_DEBUG_IF(newValue, "Job reporter queue is too large")
                .With("NodeAddress", descriptor.GetDefaultAddress());
            node->SetJobReporterQueueIsTooLarge(newValue);
        }

        int schedulingHeartbeatComplexity = strategyProxy->GetSchedulingHeartbeatComplexity();
        node->SetSchedulingHeartbeatComplexity(schedulingHeartbeatComplexity);

        isThrottlingActive = Config_->UseHeartbeatSchedulingComplexityThrottling
            ? IsHeartbeatThrottlingWithComplexity(node)
            : IsHeartbeatThrottlingWithCount(node);

        response->set_operations_archive_version(ManagerHost_->GetOperationsArchiveVersion());

        UpdateUnutilizedResourcesOnHeartbeatStart(node, strategyProxy);

        BeginNodeHeartbeatProcessing(node);
    }
    auto finallyGuard = Finally([&, this, cancelableContext = CancelableContext_] {
        if (!cancelableContext->IsCanceled()) {
            EndNodeHeartbeatProcessing(node);
        }

        if (GlobalSensors_) {
            GlobalSensors_->HeartbeatResponseProtoMessageBytes().Increment(response->ByteSizeLong());
        }
    });

    maybePauseHeartbeat(/*beforeStateCheck*/ false);

    if (resourceLimits.GetUserSlots() > 0) {
        MaybeDelay(Config_->TestingOptions->NodeHeartbeatProcessingDelay);
    }

    std::vector<TAllocationPtr> runningAllocations;
    bool hasWaitingAllocations = false;
    YT_PROFILE_TIMING("/scheduler/analysis_time") {
        ProcessHeartbeatAllocations(
            request,
            response,
            node,
            strategyProxy,
            &runningAllocations,
            &hasWaitingAllocations);
    }

    std::optional<ESchedulingSkipReason> schedulingSkipReason;
    if (hasWaitingAllocations) {
        YT_TLOG_DEBUG("Waiting allocations found")
            .With("NodeAddress", node->GetDefaultAddress())
            .With("SuppressingScheduling", Config_->DisableSchedulingOnNodeWithWaitingAllocations);
        if (Config_->DisableSchedulingOnNodeWithWaitingAllocations) {
            schedulingSkipReason = ESchedulingSkipReason::WaitingAllocations;
        }
    }
    if (isThrottlingActive) {
        YT_TLOG_DEBUG("Throttling is active, suppressing new allocations scheduling")
            .With("NodeAddress", node->GetDefaultAddress());
        schedulingSkipReason = ESchedulingSkipReason::Throttling;
    }

    bool skipScheduleAllocations = schedulingSkipReason.has_value();
    response->set_scheduling_skipped(skipScheduleAllocations);
    YT_OPTIONAL_SET_PROTO(response, scheduling_skipped_reason, schedulingSkipReason);

    if (Config_->EnableAllocationAbortOnZeroUserSlots && node->ResourceLimits().GetUserSlots() == 0) {
        // Abort all allocations on node immediately, if it has no user slots.
        // Make a copy, the collection will be modified.
        auto allocations = node->Allocations();
        const auto& address = node->GetDefaultAddress();

        auto error = TError("Node without user slots")
            .With("abort_reason", EAbortReason::NodeWithDisabledJobs);
        for (const auto& allocation : allocations) {
            YT_TLOG_DEBUG("Aborting allocation on node without user slots")
                .With("Address", address)
                .With("AllocationId", allocation->GetId())
                .With("OperationId", allocation->GetOperationId());

            OnAllocationAborted(allocation, error, EAbortReason::NodeWithDisabledJobs);
        }
    }

    SubmitAllocationsToStrategy();

    auto mediumDirectory = Bootstrap_
        ->GetClient()
        ->GetNativeConnection()
        ->GetMediumDirectory();
    auto minSpareResources = strategyProxy->GetMinSpareResourcesForScheduling();
    auto schedulingHeartbeatContext = NStrategy::CreateSchedulingHeartbeatContext(
        Id_,
        Config_,
        node,
        Bootstrap_->GetScheduler()->GetBackgroundInvoker(),
        runningAllocations,
        mediumDirectory,
        minSpareResources);

    Y_UNUSED(WaitFor(strategyProxy->ProcessSchedulingHeartbeat(schedulingHeartbeatContext, skipScheduleAllocations)));

    ProcessScheduledAndPreemptedAllocations(
        schedulingHeartbeatContext,
        response);

    ProcessOperationInfoHeartbeat(request, response);

    ToProto(response->mutable_min_spare_resources(), minSpareResources);

    UpdateUnutilizedResourcesOnHeartbeatEnd(
        schedulingHeartbeatContext,
        node,
        strategyProxy,
        minSpareResources,
        isThrottlingActive,
        hasWaitingAllocations && skipScheduleAllocations
    );

    auto now = TInstant::Now();
    auto shouldSendRegisteredControllerAgents = ShouldSendRegisteredControllerAgents(request);
    response->set_registered_controller_agents_sent(shouldSendRegisteredControllerAgents);
    if (shouldSendRegisteredControllerAgents) {
        AddRegisteredControllerAgentsToResponse(response);
        node->SetLastRegisteredControllerAgentsSentTime(now);
    }

    context->AnnotateResponse()
        .With("NodeShardId", Id_)
        .With("HeartbeatComplexity", node->GetSchedulingHeartbeatComplexity())
        .With("TotalComplexity", ConcurrentHeartbeatComplexity_.load())
        .With("IsThrottling", isThrottlingActive)
        .With("SendRegisteredControllerAgents", shouldSendRegisteredControllerAgents)
        .With("NodeFreeResources", schedulingHeartbeatContext->GetNodeFreeResourcesWithoutDiscount());

    NLogging::TLoggingTagList schedulingAttributeTags;
    {
        TForbidContextSwitchGuard guard;

        schedulingAttributeTags = strategyProxy->BuildSchedulingAttributeTags(schedulingHeartbeatContext);
    }
    context->AnnotateResponse()
        .With(schedulingAttributeTags);

    FillNodeProfilingTags(response, strategyProxy);

    if (!skipScheduleAllocations) {
        if (GlobalSensors_) {
            GlobalSensors_->HeartbeatWithScheduleAllocationsCounter().Increment();
        }

        node->ResourceUsage() = schedulingHeartbeatContext->ResourceUsage();

        // NB: Some allocations maybe considered aborted after processing scheduled allocations.
        SubmitAllocationsToStrategy();

        context->AnnotateResponse()
            .With("StartedAllocations", schedulingHeartbeatContext->StartedAllocations().size())
            .With("PreemptedAllocations", schedulingHeartbeatContext->PreemptedAllocations().size());
    } else {
        context->AnnotateResponse()
            .With("PreemptedAllocations", schedulingHeartbeatContext->PreemptedAllocations().size());
    }

    context->Reply();
}

TRefCountedExecNodeDescriptorMapPtr TNodeShard::GetExecNodeDescriptors()
{
    YT_ASSERT_INVOKER_AFFINITY(GetInvoker());

    UpdateExecNodeDescriptors();

    return CachedExecNodeDescriptors_.Acquire();
}

void TNodeShard::UpdateExecNodeDescriptors()
{
    YT_ASSERT_INVOKER_AFFINITY(GetInvoker());

    auto now = TInstant::Now();

    std::vector<TExecNodePtr> nodesToRemove;

    auto result = New<TRefCountedExecNodeDescriptorMap>();
    result->reserve(IdToNode_.size());
    for (const auto& [nodeId, node] : IdToNode_) {
        if (node->GetLastSeenTime() + Config_->MaxOfflineNodeAge > now) {
            YT_VERIFY(result->emplace(nodeId, node->BuildExecDescriptor()).second);
        } else {
            if (node->GetMasterState() != NNodeTrackerClient::ENodeState::Online && node->GetSchedulerState() == ENodeState::Offline) {
                nodesToRemove.push_back(node);
            }
        }
    }

    for (const auto& node : nodesToRemove) {
        YT_TLOG_INFO("Node has not been seen for too long, removing it")
            .With("MaxOfflineNodeAge", Config_->MaxOfflineNodeAge)
            .With("NodeId", node->GetId())
            .With("Address", node->GetDefaultAddress());
        UnregisterNode(node);
        RemoveNode(node);
    }

    CachedExecNodeDescriptors_.Store(std::move(result));
}

void TNodeShard::UpdateNodeState(
    const TExecNodePtr& node,
    NNodeTrackerClient::ENodeState newMasterState,
    ENodeState newSchedulerState,
    const TError& error)
{
    auto oldMasterState = node->GetMasterState();
    node->SetMasterState(newMasterState);

    auto oldSchedulerState = node->GetSchedulerState();
    node->SetSchedulerState(newSchedulerState);

    node->SetRegistrationError(error);

    if (oldMasterState != newMasterState || oldSchedulerState != newSchedulerState) {
        YT_TLOG_INFO("Node state changed")
            .With("NodeId", node->GetId())
            .With("NodeAddress", node->NodeDescriptor().GetDefaultAddress())
            .WithFormat("MasterState", "%v -> %v", oldMasterState, newMasterState)
            .WithFormat("SchedulerState", "%v -> %v", oldSchedulerState, newSchedulerState);
    }
}

void TNodeShard::RemoveOperationScheduleAllocationEntries(const TOperationId operationId)
{
    auto range = OperationIdToAllocationIterators_.equal_range(operationId);
    for (auto it = range.first; it != range.second; ++it) {
        AllocationIdToScheduleEntry_.erase(it->second);
    }
    OperationIdToAllocationIterators_.erase(operationId);
}

void TNodeShard::RemoveMissingNodes(const std::vector<std::string>& nodeAddresses)
{
    YT_ASSERT_INVOKER_AFFINITY(GetInvoker());

    if (!Connected_) {
        return;
    }

    auto nodeAddressesSet = THashSet<std::string>(nodeAddresses.begin(), nodeAddresses.end());

    std::vector<TExecNodePtr> nodesToUnregister;
    for (const auto& [id, node] : IdToNode_) {
        auto it = nodeAddressesSet.find(node->GetDefaultAddress());
        if (it == nodeAddressesSet.end()) {
            nodesToUnregister.push_back(node);
        }
    }

    for (const auto& node : nodesToUnregister) {
        YT_TLOG_DEBUG("Node is not found at master, unregister and remove it")
            .With("NodeId", node->GetId())
            .With("NodeShardId", Id_)
            .With("Address", node->GetDefaultAddress());
        UnregisterNode(node);
        RemoveNode(node);
    }
}

std::vector<TError> TNodeShard::HandleNodesAttributes(const std::vector<std::pair<std::string, INodePtr>>& nodeMaps)
{
    YT_ASSERT_INVOKER_AFFINITY(GetInvoker());

    if (!Connected_) {
        return {};
    }

    auto now = TInstant::Now();

    MaybeDelay(Config_->TestingOptions->HandleNodesAttributesDelay);

    if (HasOngoingNodesAttributesUpdate_) {
        static constexpr auto Message = "Node shard is handling nodes attributes update for too long, skipping new update"_sb;
        YT_TLOG_WARNING(Message);
        return {TError(Message)};
    }

    HasOngoingNodesAttributesUpdate_ = true;
    auto finallyGuard = Finally([&] { HasOngoingNodesAttributesUpdate_ = false; });

    int nodeChangesCount = 0;
    std::vector<TError> errors;

    for (const auto& nodeMap : nodeMaps) {
        const auto& address = nodeMap.first;
        const auto& attributes = nodeMap.second->Attributes();
        auto objectId = attributes.Get<TObjectId>("id");
        auto nodeId = NodeIdFromObjectId(objectId);
        auto newState = attributes.Get<NNodeTrackerClient::ENodeState>("state");
        auto ioWeights = attributes.Get<THashMap<std::string, double>>("io_weights", {});
        auto annotationsYson = attributes.FindYson("annotations");
        auto schedulingOptionsYson = attributes.FindYson("scheduling_options");

        YT_TLOG_DEBUG("Handling node attributes")
            .With("NodeId", nodeId)
            .With("NodeAddress", address)
            .With("ObjectId", objectId)
            .With("NewState", newState);

        YT_VERIFY(Host_->GetNodeShardId(nodeId) == Id_);

        if (!IdToNode_.contains(nodeId)) {
            if (newState != NNodeTrackerClient::ENodeState::Offline) {
                RegisterNode(nodeId, TNodeDescriptor(address), ENodeState::Offline);
            } else {
                // Skip nodes that offline both at master and at scheduler.
                YT_TLOG_DEBUG("Skipping node since it is offline both at scheduler and at master")
                    .With("NodeId", nodeId)
                    .With("NodeAddress", address);
                continue;
            }
        }

        auto execNode = IdToNode_[nodeId];
        execNode->SetLastReportedMasterState(newState);

        if (newState == NNodeTrackerClient::ENodeState::Online && execNode->GetHasPendingUnregistration()) {
            // Finish unregistering the node before registering it in the strategy again.
            continue;
        }

        if (execNode->GetSchedulerState() == ENodeState::Offline &&
            newState == NNodeTrackerClient::ENodeState::Online &&
            execNode->GetRegistrationError().IsOK())
        {
            YT_TLOG_INFO("Node is not registered at scheduler but online at master")
                .With("NodeId", nodeId)
                .With("NodeAddress", address);
        }

        if (newState == NNodeTrackerClient::ENodeState::Online) {
            TLeaseManager::RenewLease(execNode->GetRegistrationLease(), Config_->NodeRegistrationTimeout);
            if (execNode->GetSchedulerState() == ENodeState::Offline &&
                execNode->GetLastSeenTime() + Config_->MaxNodeUnseenPeriodToAbortAllocations < now)
            {
                AbortAllAllocationsAtNode(execNode, EAbortReason::NodeOffline);
            }
        }

        execNode->SetIOWeights(ioWeights);

        execNode->SetSchedulingOptions(schedulingOptionsYson ? ConvertToAttributes(schedulingOptionsYson) : nullptr);

        static const std::string InfinibandClusterAnnotationsPath = "/" + InfinibandClusterNameKey;
        auto infinibandCluster = annotationsYson
            ? TryGetString(annotationsYson.AsStringBuf(), InfinibandClusterAnnotationsPath)
            : std::nullopt;
        if (auto nodeInfinibandCluster = execNode->GetInfinibandCluster()) {
            YT_TLOG_WARNING_IF(nodeInfinibandCluster != infinibandCluster, "Node's infiniband cluster tag has changed")
                .With("NodeAddress", address)
                .With("OldInfinibandCluster", nodeInfinibandCluster)
                .With("NewInfinibandCluster", infinibandCluster);
        }
        execNode->SetInfinibandCluster(std::move(infinibandCluster));

        auto oldState = execNode->GetMasterState();
        auto tags = TBooleanFormulaTags(attributes.Get<THashSet<std::string>>("tags"));

        if (oldState == NNodeTrackerClient::ENodeState::Online && newState != NNodeTrackerClient::ENodeState::Online) {
            // NOTE: Tags will be validated when node become online, no need in additional check here.
            execNode->SetTags(std::move(tags));
            SubtractNodeResources(execNode);
            // State change must happen before aborting allocations.
            UpdateNodeState(execNode, newState, execNode->GetSchedulerState());

            UnregisterNode(execNode);
            ++nodeChangesCount;
            continue;
        } else if (oldState != newState) {
            UpdateNodeState(execNode, newState, execNode->GetSchedulerState());
        }

        if (newState != NNodeTrackerClient::ENodeState::Online) {
            // Offline nodes must not be registered in the strategy when their tags change.
            if (execNode->Tags() != tags) {
                execNode->SetTags(std::move(tags));
                ++nodeChangesCount;
            }
            continue;
        }

        if ((oldState != NNodeTrackerClient::ENodeState::Online && newState == NNodeTrackerClient::ENodeState::Online) || execNode->Tags() != tags || !execNode->GetRegistrationError().IsOK()) {
            auto updateResult = WaitFor(ManagerHost_->GetStrategy()->RegisterOrUpdateNode(nodeId, address, tags));
            if (!updateResult.IsOK()) {
                static constexpr auto Message = "Node tags update failed"_sb;
                YT_TLOG_WARNING(Message)
                    .With("NodeId", nodeId)
                    .With("Address", address)
                    .With("Tags", tags)
                    .With(updateResult);
                auto error = TError(Message)
                    .With("node_id", nodeId)
                    .With("address", address)
                    .With("tags", tags)
                    .With(updateResult);
                errors.push_back(error);

                // State change must happen before aborting allocations.
                auto previousSchedulerState = execNode->GetSchedulerState();
                UpdateNodeState(execNode, /*newMasterState*/ newState, /*newSchedulerState*/ ENodeState::Offline, error);
                if (oldState == NNodeTrackerClient::ENodeState::Online && previousSchedulerState == ENodeState::Online) {
                    SubtractNodeResources(execNode);

                    AbortAllAllocationsAtNode(execNode, EAbortReason::NodeOffline);
                }
            } else {
                if (oldState != NNodeTrackerClient::ENodeState::Online && newState == NNodeTrackerClient::ENodeState::Online) {
                    AddNodeResources(execNode);
                }
                execNode->SetTags(std::move(tags));
                UpdateNodeState(execNode, /*newMasterState*/ newState, /*newSchedulerState*/ execNode->GetSchedulerState());
            }
            ++nodeChangesCount;
        }
    }

    if (nodeChangesCount > Config_->NodeChangesCountThresholdToUpdateCache) {
        UpdateExecNodeDescriptors();
        ResourceStatisticsByTagsCache_->Clear();
    }

    return errors;
}

void TNodeShard::AbortOperationAllocations(
    TOperationId operationId,
    const TError& abortError,
    EAbortReason abortReason,
    bool controllerTerminated)
{
    YT_ASSERT_INVOKER_AFFINITY(GetInvoker());

    ValidateConnected();

    if (controllerTerminated) {
        RemoveOperationScheduleAllocationEntries(operationId);
    }

    auto* operationState = FindOperationState(operationId);
    if (!operationState) {
        return;
    }

    operationState->ControllerTerminated = controllerTerminated;
    operationState->ForbidNewAllocations = true;
    auto allocations = operationState->Allocations;
    for (const auto& [allocationId, allocation] : allocations) {
        YT_TLOG_DEBUG("Aborting allocation")
            .With("AllocationId", allocationId)
            .With("OperationId", operationId)
            .With(abortError);
        OnAllocationAborted(allocation, abortError, abortReason);
    }

    for (const auto& allocation : operationState->Allocations) {
        YT_VERIFY(allocation.second->GetUnregistered());
    }
}

void TNodeShard::SuspendOperationScheduling(TOperationId operationId)
{
    YT_ASSERT_INVOKER_AFFINITY(GetInvoker());

    ValidateConnected();

    if (auto* operationState = FindOperationState(operationId)) {
        operationState->ForbidNewAllocations = true;
    }

    MaybeDelay(Config_->TestingOptions->OperationSchedulingSuspensionDelay);
}

void TNodeShard::ResumeOperationScheduling(TOperationId operationId)
{
    YT_ASSERT_INVOKER_AFFINITY(GetInvoker());

    ValidateConnected();

    auto* operationState = FindOperationState(operationId);
    if (!operationState || operationState->ControllerTerminated) {
        return;
    }

    operationState->ForbidNewAllocations = false;
}

TNodeDescriptor TNodeShard::GetAllocationNode(TAllocationId allocationId)
{
    YT_ASSERT_INVOKER_AFFINITY(GetInvoker());

    ValidateConnected();

    const auto& allocation = FindAllocation(allocationId);

    if (allocation) {
        return allocation->GetNode()->NodeDescriptor();
    } else {
        auto node = FindNodeByAllocation(allocationId);
        if (!node) {
            THROW_ERROR_EXCEPTION(
                NScheduler::EErrorCode::NoSuchAllocation,
                "Allocation %v not found",
                allocationId);
        }

        return node->NodeDescriptor();
    }
}

TAllocationDescription TNodeShard::GetAllocationDescription(TAllocationId allocationId)
{
    YT_ASSERT_INVOKER_AFFINITY(GetInvoker());

    ValidateConnected();

    TAllocationDescription result;

    result.NodeId = NodeIdFromAllocationId(allocationId);

    if (const auto& node = FindNodeByAllocation(allocationId)) {
        result.NodeAddress = node->GetDefaultAddress();
    }

    if (const auto& allocation = FindAllocation(allocationId)) {
        result.Running = true;
        result.Properties = TAllocationDescription::TAllocationProperties{
            .OperationId = allocation->GetOperationId(),
            .StartTime = allocation->GetStartTime(),
            .State = allocation->GetState(),
            .TreeId = allocation->GetTreeId(),
            .Preempted = allocation->GetPreempted(),
            .PreemptionReason = allocation->GetPreemptionReason(),
            .PreemptionTimeout = CpuDurationToDuration(allocation->GetPreemptionTimeout()),
            .PreemptibleProgressStartTime = allocation->GetPreemptibleProgressStartTime(),
            .AllocationGroupName = allocation->AllocationGroupName(),
        };
    } else {
        result.Running = false;
    }

    return result;
}

void TNodeShard::AbortAllocation(TAllocationId allocationId, const TError& error, EAbortReason abortReason)
{
    YT_ASSERT_INVOKER_AFFINITY(GetInvoker());
    YT_VERIFY(Connected_);

    auto allocation = FindAllocation(allocationId);
    if (!allocation) {
        YT_TLOG_DEBUG("Requested to abort an unknown allocation, ignored")
            .With("AllocationId", allocationId)
            .With(error);
        return;
    }

    YT_TLOG_DEBUG("Aborting allocation by internal request")
        .With("AllocationId", allocationId)
        .With("OperationId", allocation->GetOperationId())
        .With("AbortReason", abortReason)
        .With(error);

    OnAllocationAborted(allocation, error, abortReason);
}

void TNodeShard::AbortAllocations(const std::vector<TAllocationId>& allocationIds, const TError& error, EAbortReason abortReason)
{
    YT_ASSERT_INVOKER_AFFINITY(GetInvoker());
    YT_VERIFY(Connected_);

    for (auto allocationId : allocationIds) {
        AbortAllocation(allocationId, error, abortReason);
    }
}

TNodeYsonList TNodeShard::BuildNodeYsonList() const
{
    YT_ASSERT_INVOKER_AFFINITY(GetInvoker());

    // NB: A context switch under #BuildNodeYson would let node (un)registration
    // invalidate the iterator, so it is explicitly forbidden here.
    TForbidContextSwitchGuard guard;

    TNodeYsonList nodeYsons;
    nodeYsons.reserve(std::ssize(IdToNode_));
    for (const auto& [nodeId, node] : IdToNode_) {
        nodeYsons.emplace_back(nodeId, BuildNodeYson(node));
    }

    return nodeYsons;
}

TOperationId TNodeShard::FindOperationIdByAllocationId(TAllocationId allocationId)
{
    YT_ASSERT_INVOKER_AFFINITY(GetInvoker());

    const auto& allocation = FindAllocation(allocationId);
    if (allocation) {
        return allocation->GetOperationId();
    }

    return {};
}

TNodeShard::TResourceStatistics TNodeShard::GetResourceStatisticsByTags(const TSchedulingTagFilter& filter) const
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    return ResourceStatisticsByTagsCache_->GetOrPut(
        filter,
        [&] {
            auto descriptors = CachedExecNodeDescriptors_.Acquire();

            TResourceStatistics statistics;
            for (const auto& [nodeId, descriptor] : *descriptors) {
                if (descriptor->Online && descriptor->CanSchedule(filter)) {
                    statistics.Usage += descriptor->ResourceUsage;
                    statistics.Limits += descriptor->ResourceLimits;
                }
            }
            return statistics;
        });
}

TJobResources TNodeShard::GetResourceLimits(const TSchedulingTagFilter& filter) const
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    return GetResourceStatisticsByTags(filter).Limits;
}

TJobResources TNodeShard::GetResourceUsage(const TSchedulingTagFilter& filter) const
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    return GetResourceStatisticsByTags(filter).Usage;
}

int TNodeShard::GetActiveAllocationCount() const
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    return ActiveAllocationCount_;
}

int TNodeShard::GetSubmitToStrategyAllocationCount() const
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    return SubmitToStrategyAllocationCount_;
}

int TNodeShard::GetExecNodeCount() const
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    return ExecNodeCount_;
}

int TNodeShard::GetTotalNodeCount() const
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    return TotalNodeCount_;
}

int TNodeShard::GetTotalConcurrentHeartbeatComplexity() const
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    return ConcurrentHeartbeatComplexity_;
}

TFuture<TControllerScheduleAllocationResultPtr> TNodeShard::BeginScheduleAllocation(
    TIncarnationId incarnationId,
    TOperationId operationId,
    TAllocationId allocationId)
{
    YT_ASSERT_INVOKER_AFFINITY(GetInvoker());

    ValidateConnected();

    auto it = EmplaceOrCrash(
        AllocationIdToScheduleEntry_,
        allocationId,
        TScheduleAllocationEntry{
            .OperationId = operationId,
            .IncarnationId = incarnationId,
            .Promise = NewPromise<TControllerScheduleAllocationResultPtr>(),
            .StartTime = GetCpuInstant(),
            .TraceContext = NTracing::TryGetCurrentTraceContext(),
        });

    auto& entry = it->second;
    entry.OperationIdToAllocationIdsIterator = OperationIdToAllocationIterators_.emplace(operationId, it);

    return entry.Promise.ToFuture();
}

void TNodeShard::EndScheduleAllocation(const NProto::TScheduleAllocationResponse& response)
{
    YT_ASSERT_INVOKER_AFFINITY(GetInvoker());
    YT_VERIFY(Connected_);

    auto allocationId = FromProto<TAllocationId>(response.allocation_id());
    auto operationId = FromProto<TOperationId>(response.operation_id());

    auto it = AllocationIdToScheduleEntry_.find(allocationId);
    if (it == std::end(AllocationIdToScheduleEntry_)) {
        YT_TLOG_WARNING("No schedule entry for allocation, probably allocation was scheduled by controller too late; aborting allocation in controller")
            .With("OperationId", operationId)
            .With("AllocationId", allocationId);

        if (auto* operation = FindOperationState(operationId)) {
            const auto& controller = operation->Controller;
            controller->OnNonscheduledAllocationAborted(
                allocationId,
                EAbortReason::SchedulingTimeout,
                operation->ControllerEpoch);
        }
        return;
    }

    auto& entry = it->second;
    YT_VERIFY(operationId == entry.OperationId);

    NTracing::TCurrentTraceContextGuard traceContextGuard(entry.TraceContext);

    auto scheduleAllocationDuration = CpuDurationToDuration(GetCpuInstant() - entry.StartTime);
    if (scheduleAllocationDuration > Config_->ScheduleAllocationDurationLoggingThreshold) {
        YT_TLOG_DEBUG("Allocation schedule response received")
            .With("OperationId", operationId)
            .With("AllocationId", allocationId)
            .With("Success", response.success())
            .With("Duration", scheduleAllocationDuration.MilliSeconds());
    }

    auto result = New<TControllerScheduleAllocationResult>();
    if (response.success()) {
        result->StartDescriptor.emplace(TAllocationStartDescriptor{
            .Id = allocationId,
            .ResourceLimits = FromProto<TJobResourcesWithQuota>(response.resource_limits()),
        });
        FromProto(
            &(result->StartDescriptor->AllocationAttributes),
            response.allocation_attributes());
        // A successful schedule response always carries the allocation group name.
        YT_VERIFY(response.has_allocation_group_name());
        result->StartDescriptor->AllocationGroupName = FromProto<std::string>(response.allocation_group_name());
    }
    for (const auto& protoCounter : response.failed()) {
        result->Failed[static_cast<EScheduleFailReason>(protoCounter.reason())] = protoCounter.value();
    }
    FromProto(&result->Duration, response.duration());
    if (response.has_next_duration_estimate()) {
        result->NextDurationEstimate = FromProto<TDuration>(response.next_duration_estimate());
    }
    result->IncarnationId = entry.IncarnationId;
    result->ControllerEpoch = TControllerEpoch(response.controller_epoch());

    entry.Promise.Set(std::move(result));

    OperationIdToAllocationIterators_.erase(entry.OperationIdToAllocationIdsIterator);
    AllocationIdToScheduleEntry_.erase(it);
}

void TNodeShard::RemoveOutdatedScheduleAllocationEntries()
{
    std::vector<TAllocationId> allocationIdsToRemove;
    auto now = TInstant::Now();
    for (const auto& [allocationId, entry] : AllocationIdToScheduleEntry_) {
        if (CpuInstantToInstant(entry.StartTime) + Config_->ScheduleAllocationEntryRemovalTimeout < now) {
            allocationIdsToRemove.push_back(allocationId);
        }
    }

    for (auto allocationId : allocationIdsToRemove) {
        auto it = AllocationIdToScheduleEntry_.find(allocationId);
        if (it == std::end(AllocationIdToScheduleEntry_)) {
            continue;
        }

        auto& entry = it->second;

        OperationIdToAllocationIterators_.erase(entry.OperationIdToAllocationIdsIterator);
        AllocationIdToScheduleEntry_.erase(it);
    }
}

int TNodeShard::ExtractJobReporterWriteFailuresCount()
{
    return JobReporterWriteFailuresCount_.exchange(0);
}

int TNodeShard::GetJobReporterQueueIsTooLargeNodeCount()
{
    return JobReporterQueueIsTooLargeNodeCount_.load();
}

TControllerEpoch TNodeShard::GetOperationControllerEpoch(TOperationId operationId)
{
    YT_ASSERT_INVOKER_AFFINITY(GetInvoker());

    if (auto* operationState = FindOperationState(operationId)) {
        return operationState->ControllerEpoch;
    } else {
        return InvalidControllerEpoch;
    }
}

TControllerEpoch TNodeShard::GetAllocationControllerEpoch(TAllocationId allocationId)
{
    YT_ASSERT_INVOKER_AFFINITY(GetInvoker());

    if (auto allocation = FindAllocation(allocationId)) {
        return allocation->GetControllerEpoch();
    } else {
        return InvalidControllerEpoch;
    }
}

bool TNodeShard::IsOperationControllerTerminated(const TOperationId operationId) const noexcept
{
    const auto statePtr = FindOperationState(operationId);
    return !statePtr || statePtr->ControllerTerminated;
}

bool TNodeShard::IsOperationRegistered(const TOperationId operationId) const noexcept
{
    YT_ASSERT_INVOKER_AFFINITY(GetInvoker());

    return FindOperationState(operationId);
}

bool TNodeShard::AreNewAllocationsForbiddenForOperation(const TOperationId operationId) const noexcept
{
    YT_ASSERT_INVOKER_AFFINITY(GetInvoker());

    const auto& operationState = GetOperationState(operationId);
    return operationState.ForbidNewAllocations;
}

int TNodeShard::GetOnGoingHeartbeatCount() const noexcept
{
    return ConcurrentHeartbeatCount_;
}

void TNodeShard::RegisterAgent(
    TAgentId id,
    NNodeTrackerClient::TAddressMap addresses,
    TIncarnationId incarnationId)
{
    YT_TLOG_DEBUG("Agent registered at node shard")
        .With("AgentId", id)
        .With("IncarnationId", incarnationId);

    EmplaceOrCrash(
        RegisteredAgents_,
        std::move(id),
        TControllerAgentInfo{std::move(addresses), incarnationId});
    InsertOrCrash(
        RegisteredAgentIncarnationIds_,
        incarnationId);
}

void TNodeShard::UnregisterAgent(TAgentId id)
{
    YT_TLOG_DEBUG("Agent unregistered from node shard")
        .With("AgentId", id);

    auto it = GetIteratorOrCrash(RegisteredAgents_, id);
    const auto& info = it->second;

    EraseOrCrash(RegisteredAgentIncarnationIds_, info.IncarnationId);
    RegisteredAgents_.erase(it);
}

TExecNodePtr TNodeShard::GetOrRegisterNode(TNodeId nodeId, const TNodeDescriptor& descriptor, ENodeState state)
{
    TExecNodePtr node;

    auto it = IdToNode_.find(nodeId);
    if (it == IdToNode_.end()) {
        node = RegisterNode(nodeId, descriptor, state);
    } else {
        node = it->second;

        // Update the current descriptor and state, just in case.
        node->NodeDescriptor() = descriptor;

        // Update state to online only if node has no registration errors.
        if (state != ENodeState::Online || node->GetRegistrationError().IsOK()) {
            node->SetSchedulerState(state);
        }
    }

    return node;
}

void TNodeShard::UpdateAllocationPreemptibleProgressStartTime(const TAllocationPtr& allocation, TInstant newPreemptibleProgressStartTime)
{
    auto previousPreemptibleProgressStartTime = allocation->GetPreemptibleProgressStartTime();
    YT_VERIFY(!previousPreemptibleProgressStartTime.has_value() ||
        previousPreemptibleProgressStartTime < newPreemptibleProgressStartTime);

    allocation->SetPreemptibleProgressStartTime(newPreemptibleProgressStartTime);

    if (auto* operationState = FindOperationState(allocation->GetOperationId())) {
        YT_TLOG_DEBUG("Preemptible progress reset")
            .With("AllocationId", allocation->GetId());
        auto& allocationToSubmitToStrategy = AddAllocationUpdateToSubmitToStrategy(
            allocation,
            operationState);
        allocationToSubmitToStrategy.PreemptibleProgressStartTime = newPreemptibleProgressStartTime;
    }
}

void TNodeShard::UpdateCumulativeUnutilizedResources(
    EUnutilizedResourceReason reason,
    const TJobResources& resources,
    const TCompactVector<NProfiling::TTag, 2>& tags)
{
    auto& cumulativeResources = CumulativeUnutilizedResources_[reason];
    auto it = std::find_if(
        cumulativeResources.begin(),
        cumulativeResources.end(),
        [&] (const auto& entry) { return entry.first == tags; });

    if (it != cumulativeResources.end()) {
        it->second += resources;
    } else {
        cumulativeResources.emplace_back(std::move(tags), resources);
    }
}

NStrategy::TAllocationUpdate& TNodeShard::AddAllocationUpdateToSubmitToStrategy(
    const TAllocationPtr& allocation,
    TNonNullPtr<TOperationState> operationState)
{
    auto [it, inserted] = AllocationsToSubmitToStrategy_.try_emplace(allocation->GetId(), NStrategy::TAllocationUpdate{});
    auto& allocationToSubmitToStrategy = it->second;

    if (inserted) {
        allocationToSubmitToStrategy = NStrategy::TAllocationUpdate{
            .NodeId = allocation->GetNode()->GetId(),
            .OperationId = allocation->GetOperationId(),
            .AllocationId = allocation->GetId(),
            .TreeId = allocation->GetTreeId(),
            .AllocationDataCenter = allocation->GetNode()->NodeDescriptor().GetDataCenter(),
            .AllocationInfinibandCluster = allocation->GetNode()->GetInfinibandCluster(),
        };

        operationState->AllocationsToSubmitToStrategy.insert(allocation->GetId());
    }

    allocationToSubmitToStrategy.ControllerEpoch = operationState->ControllerEpoch;

    return allocationToSubmitToStrategy;
}

void TNodeShard::UpdateRunningAllocationsStatistics(const std::vector<TRunningAllocationStatisticsUpdate>& updates)
{
    YT_TLOG_DEBUG("Update running allocation time statistics")
        .With("UpdateCount", std::size(updates));

    // Allocation statistics currently contain only progress info.
    for (auto [allocationId, progressInfo] : updates) {
        if (const auto& allocation = FindAllocation(allocationId)) {
            UpdateAllocationPreemptibleProgressStartTime(allocation, progressInfo.ProgressStartTime);
        }
    }
}

void TNodeShard::OnNodeRegistrationLeaseExpired(TNodeId nodeId)
{
    auto it = IdToNode_.find(nodeId);
    if (it == IdToNode_.end()) {
        return;
    }
    auto node = it->second;

    YT_TLOG_INFO("Node lease expired, unregistering")
        .With("Address", node->GetDefaultAddress());

    UnregisterNode(node);

    auto lease = TLeaseManager::CreateLease(
        Config_->NodeRegistrationTimeout,
        BIND(&TNodeShard::OnNodeRegistrationLeaseExpired, MakeWeak(this), node->GetId())
            .Via(GetInvoker()));
    node->SetRegistrationLease(lease);
}

void TNodeShard::OnNodeHeartbeatLeaseExpired(TNodeId nodeId)
{
    auto it = IdToNode_.find(nodeId);
    if (it == IdToNode_.end()) {
        return;
    }
    auto node = it->second;

    // We intentionally do not abort allocations here, it will happen when RegistrationLease expired or
    // at node attributes update by separate timeout.
    UpdateNodeState(node, /*newMasterState*/ node->GetMasterState(), /*newSchedulerState*/ ENodeState::Offline);

    auto lease = TLeaseManager::CreateLease(
        Config_->NodeHeartbeatTimeout,
        BIND(&TNodeShard::OnNodeHeartbeatLeaseExpired, MakeWeak(this), node->GetId())
            .Via(GetInvoker()));
    node->SetHeartbeatLease(lease);
}

TExecNodePtr TNodeShard::RegisterNode(TNodeId nodeId, const TNodeDescriptor& descriptor, ENodeState state)
{
    auto node = New<TExecNode>(nodeId, descriptor, state);
    const auto& address = node->GetDefaultAddress();

    {
        auto lease = TLeaseManager::CreateLease(
            Config_->NodeRegistrationTimeout,
            BIND_NO_PROPAGATE(&TNodeShard::OnNodeRegistrationLeaseExpired, MakeWeak(this), node->GetId())
                .Via(GetInvoker()));
        node->SetRegistrationLease(lease);
    }

    {
        auto lease = TLeaseManager::CreateLease(
            Config_->NodeHeartbeatTimeout,
            BIND_NO_PROPAGATE(&TNodeShard::OnNodeHeartbeatLeaseExpired, MakeWeak(this), node->GetId())
                .Via(GetInvoker()));
        node->SetHeartbeatLease(lease);
    }

    EmplaceOrCrash(IdToNode_, node->GetId(), node);

    node->SetLastSeenTime(TInstant::Now());

    YT_TLOG_INFO("Node registered")
        .With("Address", address);

    return node;
}

void TNodeShard::RemoveNode(TExecNodePtr node)
{
    TLeaseManager::CloseLease(node->GetRegistrationLease());
    TLeaseManager::CloseLease(node->GetHeartbeatLease());

    IdToNode_.erase(node->GetId());

    YT_TLOG_INFO("Node removed")
        .With("NodeId", node->GetId())
        .With("Address", node->GetDefaultAddress())
        .With("NodeShardId", Id_);
}

void TNodeShard::UnregisterNode(const TExecNodePtr& node)
{
    if (node->GetHasOngoingHeartbeat()) {
        YT_TLOG_INFO("Node unregistration postponed until heartbeat is finished")
            .With("Address", node->GetDefaultAddress());
        node->SetHasPendingUnregistration(true);
    } else {
        DoUnregisterNode(node);
    }
}

void TNodeShard::DoUnregisterNode(const TExecNodePtr& node)
{
    node->SetHasPendingUnregistration(false);

    if (node->GetMasterState() == NNodeTrackerClient::ENodeState::Online && node->GetSchedulerState() == ENodeState::Online) {
        SubtractNodeResources(node);
    }

    AbortAllAllocationsAtNode(node, EAbortReason::NodeOffline);

    if (node->GetJobReporterQueueIsTooLarge()) {
        --JobReporterQueueIsTooLargeNodeCount_;
        node->SetJobReporterQueueIsTooLarge(false);
    }

    node->SetSchedulerState(ENodeState::Offline);

    const auto& address = node->GetDefaultAddress();

    ManagerHost_->GetStrategy()->UnregisterNode(node->GetId(), address);

    YT_TLOG_INFO("Node unregistered")
        .With("Address", address);
}

void TNodeShard::AbortAllAllocationsAtNode(const TExecNodePtr& node, EAbortReason reason)
{
    if (node->GetHasOngoingHeartbeat()) {
        YT_TLOG_INFO("Allocations abortion postponed until heartbeat is finished")
            .With("Address", node->GetDefaultAddress());
        node->SetPendingAllocationsAbortionReason(reason);
    } else {
        DoAbortAllAllocationsAtNode(node, reason);
    }
}

void TNodeShard::DoAbortAllAllocationsAtNode(const TExecNodePtr& node, EAbortReason reason)
{
    std::vector<TAllocationId> allocationIds;
    for (const auto& allocation : node->Allocations()) {
        allocationIds.push_back(allocation->GetId());
    }
    const auto& address = node->GetDefaultAddress();
    YT_TLOG_DEBUG("Aborting all allocations on a node")
        .With("Address", address)
        .With("Reason", reason)
        .With("AllocationIds", allocationIds);

    // Make a copy, the collection will be modified.
    auto allocations = node->Allocations();
    auto error = TError("All allocations on the node were aborted by scheduler")
        .With("abort_reason", reason);
    for (const auto& allocation : allocations) {
        OnAllocationAborted(allocation, error, reason);
    }
}

// TODO(eshcherbin): This method has become too big -- gotta split it.
void TNodeShard::ProcessHeartbeatAllocations(
    TScheduler::TCtxNodeHeartbeat::TTypedRequest* request,
    TScheduler::TCtxNodeHeartbeat::TTypedResponse* response,
    const TExecNodePtr& node,
    const NStrategy::INodeHeartbeatStrategyProxyPtr& strategyProxy,
    std::vector<TAllocationPtr>* runningAllocations,
    bool* hasWaitingAllocations)
{
    YT_VERIFY(runningAllocations->empty());

    auto now = GetCpuInstant();

    bool shouldLogOngoingAllocations = false;
    auto lastAllocationsLogTime = node->GetLastAllocationsLogTime();
    if (!lastAllocationsLogTime || now > *lastAllocationsLogTime + DurationToCpuDuration(Config_->AllocationsLoggingPeriod)) {
        shouldLogOngoingAllocations = true;
        node->SetLastAllocationsLogTime(now);
    }

    bool checkMissingAllocations = false;
    auto lastCheckMissingAllocationsTime = node->GetLastCheckMissingAllocationsTime();
    if ((!lastCheckMissingAllocationsTime ||
        now > *lastCheckMissingAllocationsTime + DurationToCpuDuration(Config_->MissingAllocationsCheckPeriod)))
    {
        checkMissingAllocations = true;
        node->SetLastCheckMissingAllocationsTime(now);
    }

    if (checkMissingAllocations) {
        for (const auto& allocation : node->Allocations()) {
            // Verify that all flags are in the initial state.
            YT_VERIFY(!allocation->GetFoundOnNode());
        }
    }

    // Used for debug logging.
    TStateToAllocationList ongoingAllocationsByState;
    for (auto& allocationStatus : *request->mutable_allocations()) {
        auto allocationId = FromProto<TAllocationId>(allocationStatus.allocation_id());

        TAllocationPtr allocation;
        try {
            allocation = ProcessAllocationHeartbeat(
                node,
                response,
                &allocationStatus);
        } catch (const std::exception& ex) {
            if (Config_->CrashOnAllocationHeartbeatProcessingException) {
                YT_TLOG_FATAL("Failed to process allocation heartbeat")
                    .With("AllocationId", allocationId)
                    .With(ex);
            } else {
                YT_TLOG_WARNING("Failed to process allocation heartbeat")
                    .With("AllocationId", allocationId)
                    .With(ex);
                throw;
            }
        }

        if (allocation) {
            if (checkMissingAllocations) {
                allocation->SetFoundOnNode(true);
            }
            switch (allocation->GetState()) {
                case EAllocationState::Running: {
                    runningAllocations->push_back(allocation);
                    ongoingAllocationsByState[allocation->GetState()].push_back(allocation);
                    break;
                }
                case EAllocationState::Waiting:
                    *hasWaitingAllocations = true;
                    ongoingAllocationsByState[allocation->GetState()].push_back(allocation);
                    break;
                default:
                    break;
            }
        }
    }
    if (GlobalSensors_) {
        GlobalSensors_->HeartbeatAllocationCounter().Increment(request->allocations_size());
        GlobalSensors_->HeartbeatCounter().Increment();
    }

    if (shouldLogOngoingAllocations) {
        LogOngoingAllocationsOnHeartbeat(
            strategyProxy,
            CpuInstantToInstant(now),
            ongoingAllocationsByState,
            node);
    }

    if (checkMissingAllocations) {
        std::vector<TAllocationPtr> missingAllocations;
        for (const auto& allocation : node->Allocations()) {
            if (!allocation->GetFoundOnNode()) {
                // This situation is possible if heartbeat from node has timed out,
                // but we have scheduled some allocations.
                // TODO(ignat):  YT-15875: consider deadline from node.
                YT_TLOG_INFO("Allocation is disappeared from node")
                    .With("Address", node->GetDefaultAddress())
                    .With("AllocationId", allocation->GetId())
                    .With("OperationId", allocation->GetOperationId());
                missingAllocations.push_back(allocation);
            } else {
                allocation->SetFoundOnNode(false);
            }
        }

        auto error = TError("Allocation disappeared from node")
            .With("abort_reason", EAbortReason::DisappearedFromNode);
        for (const auto& allocation : missingAllocations) {
            YT_TLOG_DEBUG("Aborting vanished allocation")
                .With("AllocationId", allocation->GetId())
                .With("OperationId", allocation->GetOperationId());
            OnAllocationAborted(allocation, error, EAbortReason::DisappearedFromNode);
        }
    }

    ProcessAllocationsToAbort(response, node);
}

void TNodeShard::FillNodeProfilingTags(
    TScheduler::TCtxNodeHeartbeat::TTypedResponse* response,
    const NStrategy::INodeHeartbeatStrategyProxyPtr& strategyProxy)
{
    auto* mutableTags = response->mutable_profiling_tags();

    auto addTag = [mutableTags] (const auto& key, const auto& value) {
        auto* newTag = mutableTags->add_tags();

        ToProto(newTag->mutable_key(), key);
        ToProto(newTag->mutable_value(), value);
    };

    if (auto maybeTreeId = strategyProxy->GetMaybeTreeId()) {
        addTag(ExeNodeProfilingPoolTreeKey, *maybeTreeId);
    } else {
        addTag(ExeNodeProfilingPoolTreeKey, ExeNodeProfilingUnknownPoolTreeName);
    }
    // TODO(arkady-e1ppa): Something else?
}

void TNodeShard::LogOngoingAllocationsOnHeartbeat(
    const NStrategy::INodeHeartbeatStrategyProxyPtr& strategyProxy,
    TInstant now,
    const TStateToAllocationList& ongoingAllocationsByState,
    const TExecNodePtr& node) const
{
    TForbidContextSwitchGuard guard;

    for (auto allocationState : TEnumTraits<EAllocationState>::GetDomainValues()) {
        const auto& allocations = ongoingAllocationsByState[allocationState];
        if (allocations.empty() || !strategyProxy->HasMatchingTree()) {
            continue;
        }

        YT_TLOG_DEBUG("Ongoing allocations on heartbeat")
            .With("AllocationState", allocationState)
            .With(strategyProxy->BuildSchedulingAttributeTagsForOngoingAllocations(allocations, now))
            .With("NodeAddress", node->GetDefaultAddress());
    }
}

TAllocationPtr TNodeShard::ProcessAllocationHeartbeat(
    const TExecNodePtr& node,
    NProto::NNode::TRspHeartbeat* response,
    NProto::TAllocationStatus* allocationStatus)
{
    auto allocationId = FromProto<TAllocationId>(allocationStatus->allocation_id());
    auto operationId = FromProto<TOperationId>(allocationStatus->operation_id());

    auto allocationState = FromProto<EAllocationState>(allocationStatus->state());

    const auto& address = node->GetDefaultAddress();

    if (IsAllocationAborted(allocationId, node)) {
        return nullptr;
    }

    auto allocation = FindAllocation(allocationId, node);
    auto operationState = FindOperationState(operationId);

    if (!allocation) {
        auto Logger = SchedulerLogger()
            .WithTag("Address", address)
            .WithTag("AllocationId", allocationId)
            .WithTag("OperationId", operationId)
            .WithTag("AllocationState", allocationState);

        // We can decide what to do with the allocation of an operation only when all allocations are revived.
        if ((operationState && operationState->WaitingForRevival) ||
            WaitingForRegisterOperationIds_.contains(operationId))
        {
            if (operationState && !operationState->OperationUnreadyLoggedAllocationIds.contains(allocationId)) {
                YT_TLOG_DEBUG("Allocation is skipped since operation allocations are not ready yet");
                operationState->OperationUnreadyLoggedAllocationIds.insert(allocationId);
            }
            return nullptr;
        }

        switch (allocationState) {
            case EAllocationState::Finished:
                YT_TLOG_DEBUG("Unknown allocation has finished");
                break;

            case EAllocationState::Running:
                AddAllocationToAbort(response, {allocationId, EAbortReason::JobNotKnown});
                YT_TLOG_DEBUG("Unknown allocation is running, abort it");
                break;

            case EAllocationState::Waiting:
                AddAllocationToAbort(response, {allocationId, EAbortReason::JobNotKnown});
                YT_TLOG_DEBUG("Unknown allocation is waiting, abort it");
                break;

            case EAllocationState::Finishing:
                YT_TLOG_DEBUG("Unknown allocation is finishing");
                break;

            default:
                YT_ABORT();
        }
        return nullptr;
    }

    auto guard = allocation->MakeCodicilGuard();

    const auto& Logger = allocation->Logger();

    YT_VERIFY(operationState);

    // Check if the allocation is running on a proper node.
    if (node->GetId() != allocation->GetNode()->GetId()) {
        // Allocation has moved from one node to another. No idea how this could happen.
        switch (allocationState) {
            case EAllocationState::Finishing:
                // Allocation is already finishing, do nothing.
                break;
            case EAllocationState::Finished:
                YT_TLOG_WARNING("Allocation status report was expected from other node")
                    .With("ExpectedAddress", node->GetDefaultAddress());
                break;
            case EAllocationState::Waiting:
            case EAllocationState::Running:
                AddAllocationToAbort(response, {allocationId, EAbortReason::JobOnUnexpectedNode});
                YT_TLOG_WARNING("Allocation status report was expected from other node, abort scheduled")
                    .With("ExpectedAddress", node->GetDefaultAddress());
                break;
            default:
                YT_ABORT();
        }
        return nullptr;
    }

    bool stateChanged = allocationState != allocation->GetState();

    switch (allocationState) {
        case EAllocationState::Finished: {
            if (auto error = FromProto<TError>(allocationStatus->result().error());
                !error.IsOK())
            {
                YT_TLOG_DEBUG("Allocation finished with error")
                    .With(error);

                if (ParseAbortReason(error, allocationId, Logger).value_or(EAbortReason::Scheduler) == EAbortReason::GetSpecFailed) {
                    OnAllocationAborted(allocation, error, EAbortReason::GetSpecFailed);
                } else {
                    OnAllocationFinished(allocation);
                }
            } else {
                YT_TLOG_DEBUG("Allocation finished");

                OnAllocationFinished(allocation);
            }

            break;
        }

        case EAllocationState::Running:
        case EAllocationState::Waiting:
            if (stateChanged) {
                SetAllocationState(allocation, allocationState);
            }
            switch (allocationState) {
                case EAllocationState::Running:
                    YT_TLOG_DEBUG_IF(stateChanged, "Allocation is now running");
                    OnAllocationRunning(allocation, allocationStatus);
                    break;

                case EAllocationState::Waiting:
                    YT_TLOG_DEBUG_IF(stateChanged, "Allocation is now waiting");
                    break;
                default:
                    YT_ABORT();
            }

            if (allocation->GetPreempted()) {
                SendPreemptedAllocationToNode(
                    response,
                    allocation,
                    CpuDurationToDuration(allocation->GetPreemptionTimeout()));
            }

            break;

        case EAllocationState::Finishing:
            YT_TLOG_DEBUG("Allocation is finishing");
            break;

        default:
            YT_ABORT();
    }

    return allocation;
}

bool TNodeShard::IsHeartbeatThrottlingWithComplexity(const TExecNodePtr& node)
{
    if (ConcurrentHeartbeatComplexity_ >= Config_->SchedulingHeartbeatComplexityLimit) {
        YT_TLOG_DEBUG("Heartbeat complexity limit reached")
            .With("NodeAddress", node->GetDefaultAddress())
            .With("TotalHeartbeatComplexity", ConcurrentHeartbeatComplexity_.load())
            .With("CurrentComplexity", node->GetSchedulingHeartbeatComplexity());

        if (GlobalSensors_) {
            GlobalSensors_->ConcurrentHeartbeatComplexityLimitReachedCounter().Increment();
        }

        return true;
    }

    return false;
}

bool TNodeShard::IsHeartbeatThrottlingWithCount(const TExecNodePtr& node)
{
    if (ConcurrentHeartbeatCount_ >= Config_->HardConcurrentHeartbeatLimit) {
        YT_TLOG_INFO("Hard heartbeat limit reached")
            .With("NodeAddress", node->GetDefaultAddress())
            .With("Limit", Config_->HardConcurrentHeartbeatLimit)
            .With("Count", ConcurrentHeartbeatCount_);

        if (GlobalSensors_) {
            GlobalSensors_->HardConcurrentHeartbeatLimitReachedCounter().Increment();
        }

        return true;
    }

    if (ConcurrentHeartbeatCount_ >= Config_->SoftConcurrentHeartbeatLimit &&
        node->GetLastSeenTime() + Config_->HeartbeatProcessBackoff > TInstant::Now())
    {
        YT_TLOG_DEBUG("Soft heartbeat limit reached")
            .With("NodeAddress", node->GetDefaultAddress())
            .With("Limit", Config_->SoftConcurrentHeartbeatLimit)
            .With("Count", ConcurrentHeartbeatCount_);

        if (GlobalSensors_) {
            GlobalSensors_->SoftConcurrentHeartbeatLimitReachedCounter().Increment();
        }

        return true;
    }

    return false;
}

void TNodeShard::SubtractNodeResources(const TExecNodePtr& node)
{
    YT_ASSERT_INVOKER_AFFINITY(GetInvoker());

    TotalNodeCount_ -= 1;
    if (node->ResourceLimits().GetUserSlots() > 0) {
        ExecNodeCount_ -= 1;
    }
}

void TNodeShard::AddNodeResources(const TExecNodePtr& node)
{
    YT_ASSERT_INVOKER_AFFINITY(GetInvoker());

    TotalNodeCount_ += 1;

    if (node->ResourceLimits().GetUserSlots() > 0) {
        ExecNodeCount_ += 1;
    } else {
        // Check that we successfully reset all resource limits to zero for node with zero user slots.
        YT_VERIFY(node->ResourceLimits() == TJobResources());
    }
}

void TNodeShard::UpdateNodeResources(
    const TExecNodePtr& node,
    const TJobResources& limits,
    const TJobResources& usage,
    TDiskResources diskResources)
{
    YT_ASSERT_INVOKER_AFFINITY(GetInvoker());

    auto oldResourceLimits = node->ResourceLimits();

    YT_VERIFY(node->GetSchedulerState() == ENodeState::Online);

    if (limits.GetUserSlots() > 0) {
        if (node->ResourceLimits().GetUserSlots() == 0 && node->GetMasterState() == NNodeTrackerClient::ENodeState::Online) {
            ExecNodeCount_ += 1;
        }
        node->ResourceLimits() = limits;
        node->ResourceUsage() = usage;
        node->DiskResources() = std::move(diskResources);
    } else {
        if (node->ResourceLimits().GetUserSlots() > 0 && node->GetMasterState() == NNodeTrackerClient::ENodeState::Online) {
            ExecNodeCount_ -= 1;
        }
        node->ResourceLimits() = {};
        node->ResourceUsage() = {};
    }

    if (node->GetMasterState() == NNodeTrackerClient::ENodeState::Online) {
        // Clear cache if node has come with non-zero usage.
        if (oldResourceLimits.GetUserSlots() == 0 && node->ResourceUsage().GetUserSlots() > 0) {
            ResourceStatisticsByTagsCache_->Clear();
        }

        if (!Dominates(node->ResourceLimits(), node->ResourceUsage())) {
            if (!node->GetResourcesOvercommitStartTime()) {
                node->SetResourcesOvercommitStartTime(TInstant::Now());
            }
        } else {
            node->SetResourcesOvercommitStartTime(TInstant());
        }
    }
}

void TNodeShard::BeginNodeHeartbeatProcessing(const TExecNodePtr& node)
{
    YT_VERIFY(!node->GetHasOngoingHeartbeat());
    node->SetHasOngoingHeartbeat(true);
    node->SetLastSeenTime(TInstant::Now());

    ConcurrentHeartbeatComplexity_ += node->GetSchedulingHeartbeatComplexity();
    ConcurrentHeartbeatCount_ += 1;
}

void TNodeShard::EndNodeHeartbeatProcessing(const TExecNodePtr& node)
{
    YT_VERIFY(node->GetHasOngoingHeartbeat());

    TForbidContextSwitchGuard guard;

    node->SetHasOngoingHeartbeat(false);

    ConcurrentHeartbeatComplexity_ -= node->GetSchedulingHeartbeatComplexity();
    ConcurrentHeartbeatCount_ -= 1;

    node->SetLastSeenTime(TInstant::Now());

    if (node->GetPendingAllocationsAbortionReason()) {
        DoAbortAllAllocationsAtNode(node, *node->GetPendingAllocationsAbortionReason());
        node->SetPendingAllocationsAbortionReason({});
    }

    if (node->GetHasPendingUnregistration()) {
        DoUnregisterNode(node);
    }
}

void TNodeShard::ProcessScheduledAndPreemptedAllocations(
    const NStrategy::NPolicy::ISchedulingHeartbeatContextPtr& schedulingHeartbeatContext,
    NProto::NNode::TRspHeartbeat* response)
{
    std::vector<TAllocationId> startedAllocations;
    for (const auto& [allocation, _] : schedulingHeartbeatContext->StartedAllocations()) {
        auto* operationState = FindOperationState(allocation->GetOperationId());
        if (!operationState) {
            YT_TLOG_DEBUG("Allocation cannot be started since operation is no longer known")
                .With("AllocationId", allocation->GetId())
                .With("OperationId", allocation->GetOperationId());
            continue;
        }

        if (operationState->ForbidNewAllocations) {
            YT_TLOG_DEBUG("Allocation cannot be started since new allocations are forbidden")
                .With("AllocationId", allocation->GetId())
                .With("OperationId", allocation->GetOperationId());
            if (!operationState->ControllerTerminated) {
                const auto& controller = operationState->Controller;
                controller->OnNonscheduledAllocationAborted(
                    allocation->GetId(),
                    EAbortReason::SchedulingOperationSuspended,
                    allocation->GetControllerEpoch());

                auto& allocationToSubmitToStrategy = AddAllocationUpdateToSubmitToStrategy(
                    allocation,
                    operationState);
                allocationToSubmitToStrategy.Finished = true;
            }
            continue;
        }

        const auto& controller = operationState->Controller;
        auto agent = controller->FindAgent();
        if (!agent) {
            YT_TLOG_DEBUG("Cannot start allocation: agent is no longer known")
                .With("AllocationId", allocation->GetId())
                .With("OperationId", allocation->GetOperationId());
            continue;
        }
        if (agent->GetIncarnationId() != allocation->GetIncarnationId()) {
            YT_TLOG_DEBUG("Cannot start allocation: wrong agent incarnation")
                .With("AllocationId", allocation->GetId())
                .With("OperationId", allocation->GetOperationId())
                .With("ExpectedIncarnationId", allocation->GetIncarnationId())
                .With("ActualIncarnationId", agent->GetIncarnationId());
            continue;
        }

        RegisterAllocation(allocation);

        auto* startInfo = response->add_allocations_to_start();
        ToProto(startInfo->mutable_allocation_id(), allocation->GetId());
        ToProto(startInfo->mutable_operation_id(), allocation->GetOperationId());

        YT_OPTIONAL_SET_PROTO(startInfo, network_priority, allocation->GetNetworkPriority());

        *startInfo->mutable_resource_limits() = ToNodeResources(allocation->ResourceUsage());

        ToProto(startInfo->mutable_allocation_attributes(), allocation->AllocationAttributes());

        SetControllerAgentIncarnationId(agent, startInfo->mutable_controller_agent_descriptor());
    }

    for (const auto& preemptedAllocation : schedulingHeartbeatContext->PreemptedAllocations()) {
        auto& allocation = preemptedAllocation.Allocation;
        auto preemptionTimeout = preemptedAllocation.PreemptionTimeout;
        if (!FindOperationState(allocation->GetOperationId()) || allocation->GetUnregistered()) {
            YT_TLOG_DEBUG("Cannot preempt allocation since operation is no longer known or the allocation is unregistered")
                .With("AllocationId", allocation->GetId())
                .With("OperationId", allocation->GetOperationId());
            continue;
        }

        ProcessPreemptedAllocation(response, allocation, preemptionTimeout);
    }
}

void TNodeShard::OnAllocationRunning(const TAllocationPtr& allocation, NProto::TAllocationStatus* status)
{
    YT_VERIFY(status);

    auto now = GetCpuInstant();
    if (now < allocation->GetRunningAllocationUpdateDeadline()) {
        return;
    }
    allocation->SetRunningAllocationUpdateDeadline(now + DurationToCpuDuration(Config_->RunningAllocationsUpdatePeriod));

    allocation->ResourceUsage() = ToJobResources(status->resource_usage());

    YT_VERIFY(Dominates(allocation->ResourceUsage(), TJobResources()));

    auto* operationState = FindOperationState(allocation->GetOperationId());
    if (operationState) {
        auto& allocationToSubmitToStrategy = AddAllocationUpdateToSubmitToStrategy(
            allocation,
            operationState);

        allocationToSubmitToStrategy.AllocationResources = allocation->ResourceUsage();
        allocationToSubmitToStrategy.ResourcesUpdateTime = now;
    }
}

void TNodeShard::OnAllocationFinished(const TAllocationPtr& allocation)
{
    if (const auto allocationState = allocation->GetState();
        allocationState == EAllocationState::Finishing ||
        allocationState == EAllocationState::Finished)
    {
        return;
    }

    SetFinishedState(allocation, /*aborted*/ false);

    if (auto* operationState = FindOperationState(allocation->GetOperationId())) {
        const auto& controller = operationState->Controller;
        controller->OnAllocationFinished(allocation);
    }

    UnregisterAllocation(allocation);
}

void TNodeShard::OnAllocationAborted(
    const TAllocationPtr& allocation,
    const TError& error,
    EAbortReason abortReason)
{
    YT_VERIFY(!error.IsOK());

    if (auto allocationState = allocation->GetState();
        allocationState == EAllocationState::Finishing ||
        allocationState == EAllocationState::Finished)
    {
        return;
    }

    SetFinishedState(allocation, /*aborted*/ true);

    if (auto* operationState = FindOperationState(allocation->GetOperationId())) {
        const auto& controller = operationState->Controller;
        controller->OnAllocationAborted(allocation, error, /*scheduled*/ true, abortReason);
    }

    EmplaceOrCrash(allocation->GetNode()->AllocationsToAbort(), allocation->GetId(), abortReason);

    UnregisterAllocation(allocation);
}

void TNodeShard::SubmitAllocationsToStrategy()
{
    YT_PROFILE_TIMING("/scheduler/strategy_job_processing_time") {
        THashMap<TAllocationId, NStrategy::TAllocationUpdate> allocationsToSubmit;
        std::swap(allocationsToSubmit, AllocationsToSubmitToStrategy_);

        if (!allocationsToSubmit.empty()) {
            THashSet<TAllocationId> allocationsToPostpone;
            THashMap<TAllocationId, EAbortReason> allocationsToAbort;
            auto allocationUpdates = GetValues(allocationsToSubmit);
            ManagerHost_->GetStrategy()->ProcessAllocationUpdates(
                allocationUpdates,
                &allocationsToPostpone,
                &allocationsToAbort);

            for (const auto& [allocationId, abortReason] : allocationsToAbort) {
                auto error = TError("Aborting allocation by strategy request")
                    .With("abort_reason", abortReason);
                AbortAllocation(allocationId, error, abortReason);
            }

            for (const auto& allocationId : allocationsToPostpone) {
                auto& allocationUpdate = GetOrCrash(allocationsToSubmit, allocationId);

                // An update produced before a revival must not be replayed after it: revival recreates
                // an allocation state for every allocation of the controller agent's snapshot, so a
                // stale finish would retire a live allocation.
                auto* operationState = FindOperationState(allocationUpdate.OperationId);
                if (!operationState || operationState->ControllerEpoch != allocationUpdate.ControllerEpoch) {
                    continue;
                }

                // The submit map was swapped out while the batch was in flight, so it may already hold
                // another update for this allocation, produced by a heartbeat or re-added by another
                // parked batch. Folding the two together is what keeps a finish from being dropped.
                // NB: try_emplace does not touch |allocationUpdate| when the key is already present.
                auto [it, inserted] = AllocationsToSubmitToStrategy_.try_emplace(allocationId, std::move(allocationUpdate));
                if (!inserted) {
                    auto& submittedUpdate = it->second;
                    MergeAllocationUpdates(&submittedUpdate, allocationUpdate);
                }

                // NB: A concurrent batch's erase loop below may have dropped this allocation from the
                // per-operation index while this batch was in flight, and an entry missing from the
                // index survives every purge.
                operationState->AllocationsToSubmitToStrategy.insert(allocationId);
            }

            for (const auto& allocation : allocationUpdates) {
                if (allocationsToPostpone.contains(allocation.AllocationId)) {
                    continue;
                }

                // A newer update for this allocation may have been produced while the batch was in
                // flight. The per-operation index must keep mirroring the global submit map, otherwise
                // that update is dropped by the guard above and its entry outlives every purge.
                if (AllocationsToSubmitToStrategy_.contains(allocation.AllocationId)) {
                    continue;
                }

                if (auto* operationState = FindOperationState(allocation.OperationId)) {
                    operationState->AllocationsToSubmitToStrategy.erase(allocation.AllocationId);
                }
            }
        }
        SubmitToStrategyAllocationCount_.store(size(AllocationsToSubmitToStrategy_));
    }
}

void TNodeShard::UpdateUnutilizedResourcesSensors()
{
    if (!GlobalSensors_) {
        return;
    }

    TSensorBuffer buffer;
    for (auto reason : TEnumTraits<EUnutilizedResourceReason>::GetDomainValues()) {
        auto it = CumulativeUnutilizedResources_.find(reason);
        if (it == CumulativeUnutilizedResources_.end()) {
            continue;
        }

        TWithTagGuard reasonTagGuard(&buffer, "reason", FormatEnum(reason));
        for (const auto& [tags, resources] : it->second) {
            TWithTagGuard tagsGuard(&buffer);
            for (const auto& tag : tags) {
                tagsGuard.AddTag(tag);
            }
            ProfileResources(&buffer, resources, "", NProfiling::EMetricType::Counter);
        }
    }

    GlobalSensors_->UnutilizedResourcesProducer()->Update(std::move(buffer));
}

void TNodeShard::SetAllocationState(const TAllocationPtr& allocation, const EAllocationState state)
{
    YT_VERIFY(state != EAllocationState::Scheduled);

    if (GlobalSensors_) {
        GlobalSensors_->UpdateRunningAllocationProfilingCounter(allocation, -1);
    }
    allocation->SetState(state);
    if (GlobalSensors_) {
        GlobalSensors_->UpdateRunningAllocationProfilingCounter(allocation, 1);
    }
}

void TNodeShard::SetFinishedState(const TAllocationPtr& allocation, bool aborted)
{
    if (GlobalSensors_) {
        GlobalSensors_->UpdateRunningAllocationProfilingCounter(allocation, -1);
    }
    allocation->SetState(EAllocationState::Finished);
    if (GlobalSensors_) {
        GlobalSensors_->IncrementFinishedAllocationProfilingCounter(allocation, aborted);
    }
}

void TNodeShard::ProcessOperationInfoHeartbeat(
    const TScheduler::TCtxNodeHeartbeat::TTypedRequest* request,
    TScheduler::TCtxNodeHeartbeat::TTypedResponse* response)
{
    for (const auto& protoOperationId : request->operations_ids_to_request_info()) {
        auto operationId = FromProto<TOperationId>(protoOperationId);

        auto* protoOperationInfo = response->add_operation_infos();
        *protoOperationInfo->mutable_operation_id() = protoOperationId;

        const auto* operationState = FindOperationState(operationId);
        if (!operationState) {
            protoOperationInfo->set_running(WaitingForRegisterOperationIds_.contains(operationId));
            continue;
        }

        protoOperationInfo->set_running(true);

        auto agent = operationState->Controller->FindAgent();
        if (!agent) {
            continue;
        }

        SetControllerAgentIncarnationId(agent, protoOperationInfo->mutable_controller_agent_descriptor());
    }
}

void TNodeShard::UpdateUnutilizedResourceCounters(
    const TExecNodePtr& node,
    std::optional<std::string> poolTree,
    bool withinHeartbeat)
{
    auto now = TInstant::Now();
    auto secondsSinceLastUpdate = (now - node->LastUnutilisedCountersUpdateTime()).SecondsFloat();

    const auto& unutilizedResources = node->UnutilizedResourcesByReason();
    for (auto reason : TEnumTraits<EUnutilizedResourceReason>::GetDomainValues()) {
        if (unutilizedResources[reason]) {
            auto unutilizedVolume = unutilizedResources[reason].value() * secondsSinceLastUpdate;
            if (GlobalSensors_) {
                UpdateCumulativeUnutilizedResources(
                    reason,
                    unutilizedVolume,
                    {
                        {ProfilingPoolTreeKey, poolTree.value_or(ProfilingUndefinedPoolTreeValue)},
                        {ProfilingWithinHeartbeatKey, ToString(withinHeartbeat)},
                    });
            }
        }
    }

    node->LastUnutilisedCountersUpdateTime() = now;
}

void TNodeShard::UpdateUnutilizedResourcesOnHeartbeatStart(
    const TExecNodePtr& node,
    const NStrategy::INodeHeartbeatStrategyProxyPtr& strategyProxy)
{
    UpdateUnutilizedResourceCounters(
        node,
        strategyProxy->GetMaybeTreeId(),
        /*withinHeartbeat*/ false);

    auto freeResources = node->ResourceLimits() - node->ResourceUsage();
    auto freedSinceLastHeartbeat = Max(freeResources - node->LastHeartbeatUnutilizedResources(), TJobResources());
    if (freedSinceLastHeartbeat != TJobResources()) {
        node->UnutilizedResourcesByReason()[EUnutilizedResourceReason::FinishedJobs] = freedSinceLastHeartbeat;
    }
    node->UnutilizedResourcesByReason()[EUnutilizedResourceReason::Utilized] = node->ResourceUsage();
}

void TNodeShard::UpdateUnutilizedResourcesOnHeartbeatEnd(
    const NStrategy::NPolicy::ISchedulingHeartbeatContextPtr& schedulingHeartbeatContext,
    const TExecNodePtr& node,
    const NStrategy::INodeHeartbeatStrategyProxyPtr& strategyProxy,
    const TJobResources& minSpareResources,
    bool isThrottlingActive,
    bool hasWaitingAllocations)
{
    // Update counters.
    UpdateUnutilizedResourceCounters(
        node,
        strategyProxy->GetMaybeTreeId(),
        /*withinHeartbeat*/ true);

    // Reset all resource reasons.
    node->UnutilizedResourcesByReason() = {};

    // Prepare unutilized resources for the next heartbeat.
    auto nodeFreeResources = schedulingHeartbeatContext->GetNodeFreeResourcesWithoutDiscount();
    EUnutilizedResourceReason reason;
    if (Dominates(nodeFreeResources, minSpareResources)) {
        if (isThrottlingActive) {
            reason = EUnutilizedResourceReason::Throttling;
        } else if (hasWaitingAllocations) {
            reason = EUnutilizedResourceReason::NodeHasWaitingAllocations;
        } else if (schedulingHeartbeatContext->IsHeartbeatTimeoutExpired()) {
            reason = EUnutilizedResourceReason::Timeout;
        } else {
            reason = EUnutilizedResourceReason::Unknown;
        }
        node->UnutilizedResourcesByReason()[reason] = nodeFreeResources;
    } else {
        auto acceptableFragmentation = Min(nodeFreeResources, minSpareResources);
        auto excessiveFragmentation = nodeFreeResources - acceptableFragmentation;

        node->UnutilizedResourcesByReason()[EUnutilizedResourceReason::AcceptableFragmentation] = acceptableFragmentation;
        node->UnutilizedResourcesByReason()[EUnutilizedResourceReason::ExcessiveFragmentation] = excessiveFragmentation;
    }

    node->UnutilizedResourcesByReason()[EUnutilizedResourceReason::Utilized] = node->ResourceUsage();

    node->LastHeartbeatUnutilizedResources() = nodeFreeResources;
}

bool TNodeShard::ShouldSendRegisteredControllerAgents(TScheduler::TCtxNodeHeartbeat::TTypedRequest* request)
{
    THashSet<TIncarnationId> nodeAgentIncarnationIds;
    for (const auto& protoAgentDescriptor : request->registered_controller_agents()) {
        InsertOrCrash(
            nodeAgentIncarnationIds,
            FromProto<NScheduler::TIncarnationId>(protoAgentDescriptor.incarnation_id()));
    }

    return nodeAgentIncarnationIds != RegisteredAgentIncarnationIds_;
}

void TNodeShard::AddRegisteredControllerAgentsToResponse(auto* response)
{
    response->set_registered_controller_agents_sent(true);
    for (const auto& [agentId, agentInfo] : RegisteredAgents_) {
        auto agentDescriptorProto = response->add_registered_controller_agents();
        SetControllerAgentDescriptor(agentId, agentInfo.Addresses, agentInfo.IncarnationId, agentDescriptorProto);
    }

    if (GlobalSensors_) {
        GlobalSensors_->HeartbeatRegisteredControllerAgentsBytes().Increment(
            response->registered_controller_agents().SpaceUsedExcludingSelfLong());
    }
}

void TNodeShard::RegisterAllocation(const TAllocationPtr& allocation)
{
    auto& operationState = GetOperationState(allocation->GetOperationId());

    auto node = allocation->GetNode();

    EmplaceOrCrash(operationState.Allocations, allocation->GetId(), allocation);
    EmplaceOrCrash(node->Allocations(), allocation);
    EmplaceOrCrash(node->IdToAllocation(), allocation->GetId(), allocation);
    ++ActiveAllocationCount_;

    if (GlobalSensors_) {
        GlobalSensors_->UpdateRunningAllocationProfilingCounter(allocation, 1);
    }

    YT_TLOG_DEBUG("Allocation registered")
        .With("AllocationId", allocation->GetId())
        .With("Revived", allocation->IsRevived())
        .With("OperationId", allocation->GetOperationId())
        .With("ControllerEpoch", allocation->GetControllerEpoch())
        .With("SchedulingIndex", allocation->GetSchedulingIndex())
        .With("NodeId", node->GetId())
        .With("NodeAddress", node->GetDefaultAddress());

    if (allocation->IsRevived()) {
        allocation->GetNode()->AllocationsToAbort().erase(allocation->GetId());
    }
}

void TNodeShard::UnregisterAllocation(const TAllocationPtr& allocation, bool causedByRevival)
{
    if (allocation->GetUnregistered()) {
        return;
    }

    auto allocationId = allocation->GetId();

    allocation->SetUnregistered(true);

    auto* operationState = FindOperationState(allocation->GetOperationId());
    const auto& node = allocation->GetNode();

    EraseOrCrash(node->Allocations(), allocation);
    EraseOrCrash(node->IdToAllocation(), allocationId);
    --ActiveAllocationCount_;

    if (operationState && operationState->Allocations.erase(allocationId)) {
        auto& allocationToSubmitToStrategy = AddAllocationUpdateToSubmitToStrategy(
            allocation,
            operationState);

        allocationToSubmitToStrategy.Finished = true;

        YT_TLOG_DEBUG_IF(!causedByRevival, "Allocation unregistered")
            .With("AllocationId", allocationId)
            .With("OperationId", allocation->GetOperationId());
    } else {
        YT_TLOG_DEBUG_IF(!causedByRevival, "Dangling allocation unregistered")
            .With("AllocationId", allocationId)
            .With("OperationId", allocation->GetOperationId());
    }
}

void TNodeShard::SendPreemptedAllocationToNode(
    NProto::NNode::TRspHeartbeat* response,
    const TAllocationPtr& allocation,
    TDuration preemptionTimeout) const
{
    YT_TLOG_DEBUG("Add allocation to preempt")
        .With("AllocationId", allocation->GetId())
        .With("PreemptionTimeout", preemptionTimeout);
    AddAllocationToPreempt(
        response,
        allocation->GetId(),
        preemptionTimeout,
        allocation->GetPreemptionReason(),
        allocation->GetPreemptedFor());
}

void TNodeShard::ProcessPreemptedAllocation(
    NProto::NNode::TRspHeartbeat* response,
    const TAllocationPtr& allocation,
    TDuration preemptionTimeout)
{
    PreemptAllocation(allocation, DurationToCpuDuration(preemptionTimeout));
    SendPreemptedAllocationToNode(response, allocation, preemptionTimeout);
}

void TNodeShard::PreemptAllocation(const TAllocationPtr& allocation, TCpuDuration preemptionTimeout)
{
    YT_TLOG_DEBUG("Preempting allocation")
        .With("AllocationId", allocation->GetId())
        .With("OperationId", allocation->GetOperationId())
        .With("TreeId", allocation->GetTreeId())
        .With("Reason", allocation->GetPreemptionReason());

    DoPreemptAllocation(allocation, preemptionTimeout);
}

// TODO(pogorelov): Refactor preemption processing
void TNodeShard::DoPreemptAllocation(
    const TAllocationPtr& allocation,
    TCpuDuration preemptionTimeout)
{
    YT_TLOG_DEBUG("Preempting allocation")
        .WithFormat("PreemptionTimeout", "%.3g", CpuDurationToDuration(preemptionTimeout).SecondsFloat())
        .With("AllocationId", allocation->GetId())
        .With("OperationId", allocation->GetOperationId());

    allocation->SetPreempted(true);

    if (preemptionTimeout != 0) {
        allocation->SetPreemptionTimeout(preemptionTimeout);
    }
}

void TNodeShard::ProcessAllocationsToAbort(NProto::NNode::TRspHeartbeat* response, const TExecNodePtr& node)
{
    for (auto& [allocationId, abortReason] : node->AllocationsToAbort()) {
        YT_TLOG_DEBUG("Sent allocation abort request to node")
            .With("Reason", abortReason)
            .With("AllocationId", allocationId);
        AddAllocationToAbort(response, {allocationId, abortReason});
    }

    node->AllocationsToAbort().clear();
}

TExecNodePtr TNodeShard::FindNodeByAllocation(TAllocationId allocationId)
{
    auto nodeId = NodeIdFromAllocationId(allocationId);
    auto it = IdToNode_.find(nodeId);
    return it == IdToNode_.end() ? nullptr : it->second;
}

bool TNodeShard::IsAllocationAborted(TAllocationId allocationId, const TExecNodePtr& node)
{
    return node->AllocationsToAbort().contains(allocationId);
}

TAllocationPtr TNodeShard::FindAllocation(TAllocationId allocationId, const TExecNodePtr& node)
{
    const auto& idToAllocation = node->IdToAllocation();
    auto it = idToAllocation.find(allocationId);
    return it == idToAllocation.end() ? nullptr : it->second;
}

TAllocationPtr TNodeShard::FindAllocation(TAllocationId allocationId)
{
    auto node = FindNodeByAllocation(allocationId);
    if (!node) {
        return nullptr;
    }
    return FindAllocation(allocationId, node);
}

TAllocationPtr TNodeShard::GetAllocationOrThrow(TAllocationId allocationId)
{
    auto allocation = FindAllocation(allocationId);
    if (!allocation) {
        THROW_ERROR_EXCEPTION(
            NScheduler::EErrorCode::NoSuchAllocation,
            "No such allocation %v",
            allocationId);
    }
    return allocation;
}

TNodeShard::TOperationState* TNodeShard::FindOperationState(TOperationId operationId) noexcept
{
    return const_cast<TNodeShard::TOperationState*>(const_cast<const TNodeShard*>(this)->FindOperationState(operationId));
}

const TNodeShard::TOperationState* TNodeShard::FindOperationState(TOperationId operationId) const noexcept
{
    auto it = IdToOperationState_.find(operationId);
    return it != IdToOperationState_.end() ? &it->second : nullptr;
}

TNodeShard::TOperationState& TNodeShard::GetOperationState(TOperationId operationId) noexcept
{
    return const_cast<TNodeShard::TOperationState&>(const_cast<const TNodeShard*>(this)->GetOperationState(operationId));
}

const TNodeShard::TOperationState& TNodeShard::GetOperationState(TOperationId operationId) const noexcept
{
    return GetOrCrash(IdToOperationState_, operationId);
}

NYson::TYsonString TNodeShard::BuildNodeYson(const TExecNodePtr& node) const
{
    const auto& strategy = ManagerHost_->GetStrategy();
    return BuildYsonStringFluently<EYsonType::MapFragment>()
        .Item(node->GetDefaultAddress()).BeginMap()
            .Do([&] (TFluentMap fluent) {
                node->BuildAttributes(fluent);
            })
            .Do([&] (TFluentMap fluent) {
                strategy->BuildSchedulingAttributesForNode(node->GetId(), node->GetDefaultAddress(), node->Tags(), fluent);
            })
        .EndMap()
        .Finish();
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NScheduler
