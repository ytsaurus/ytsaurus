#include "scheduler_connector.h"

#include "allocation.h"
#include "bootstrap.h"
#include "job_controller.h"
#include "private.h"
#include "slot_manager.h"

#include <yt/yt/server/node/cluster_node/master_connector.h>

#include <yt/yt/server/node/job_agent/job_resource_manager.h>

#include <yt/yt/server/lib/exec_node/config.h>

#include <yt/yt/server/lib/scheduler/allocation_tracker_service_proxy.h>

#include <yt/yt/server/lib/misc/job_reporter.h>

#include <yt/yt/ytlib/api/native/client.h>
#include <yt/yt/ytlib/api/native/connection.h>

#include <yt/yt/ytlib/node_tracker_client/helpers.h>

#include <yt/yt/ytlib/scheduler/job_resources_helpers.h>

#include <yt/yt/library/tracing/jaeger/sampler.h>

#include <yt/yt/core/concurrency/scheduler.h>

#include <yt/yt/core/ytree/fluent.h>
#include <yt/yt/core/ytree/ypath_service.h>

namespace NYT::NExecNode {

using namespace NTracing;
using namespace NJobAgent;
using namespace NNodeTrackerClient;
using namespace NNodeTrackerClient::NProto;
using namespace NJobTrackerClient;
using namespace NObjectClient;
using namespace NClusterNode;
using namespace NConcurrency;
using namespace NScheduler;

////////////////////////////////////////////////////////////////////////////////

constinit const auto Logger = ExecNodeLogger;

////////////////////////////////////////////////////////////////////////////////

TSchedulerConnector::TSchedulerConnector(IBootstrap* bootstrap)
    : Bootstrap_(bootstrap)
    , DynamicConfig_(New<TSchedulerConnectorDynamicConfig>())
    , HeartbeatExecutor_(New<TRetryingPeriodicExecutor>(
        Bootstrap_->GetControlInvoker(),
        BIND([this, weakThis = MakeWeak(this)] {
            auto this_ = weakThis.Lock();
            return this_ ? SendHeartbeat() : TError("Scheduler connector is destroyed");
        }),
        DynamicConfig_.Acquire()->HeartbeatExecutor))
    , TimeBetweenSentHeartbeatsCounter_(SchedulerConnectorProfiler().Timer("/time_between_sent_heartbeats"))
    , TimeBetweenAcknowledgedHeartbeatsCounter_(SchedulerConnectorProfiler().Timer("/time_between_acknowledged_heartbeats"))
    , TimeBetweenFullyProcessedHeartbeatsCounter_(SchedulerConnectorProfiler().Timer("/time_between_fully_processed_heartbeats"))
    , PendingResourceHolderHeartbeatSkippedCounter_(
        HeartbeatOutOfBandAttemptsProfiler()
            .WithTag("reason", "pending_resource_holders")
            .Counter("/skipped"))
    , NotEnoughResourcesHeartbeatSkippedCounter_(
        HeartbeatOutOfBandAttemptsProfiler()
            .WithTag("reason", "not_enough_resources")
            .Counter("/skipped"))
    , ResourcesAcquiredHeartbeatRequestedCounter_(
        HeartbeatOutOfBandAttemptsProfiler()
            .WithTag("reason", "resources_acquired")
            .Counter("/requested"))
    , ResourcesReleasedHeartbeatRequestedCounter_(
        HeartbeatOutOfBandAttemptsProfiler()
            .WithTag("reason", "resources_released")
            .Counter("/requested"))
    , AllocationFinishedHeartbeatRequestedCounter_(
        HeartbeatOutOfBandAttemptsProfiler()
            .WithTag("reason", "allocation_finished")
            .Counter("/requested"))
    , TracingSampler_(New<TSampler>(
        DynamicConfig_.Acquire()->TracingSampler,
        SchedulerConnectorProfiler().WithPrefix("/tracing")))
{
    YT_ASSERT_INVOKER_THREAD_AFFINITY(Bootstrap_->GetControlInvoker(), ControlThread);
}

void TSchedulerConnector::Initialize()
{
    const auto& jobResourceManager = Bootstrap_->GetJobResourceManager();

    jobResourceManager->SubscribeResourcesAcquired(BIND_NO_PROPAGATE(
        &TSchedulerConnector::OnResourcesAcquired,
        MakeWeak(this)));

    jobResourceManager->SubscribeResourcesReleased(BIND_NO_PROPAGATE(
        &TSchedulerConnector::OnResourcesReleased,
        MakeWeak(this)));

    const auto& clusterNodeMasterConnector = Bootstrap_->GetClusterNodeBootstrap()->GetMasterConnector();
    clusterNodeMasterConnector->SubscribeStartHeartbeats(BIND_NO_PROPAGATE(
        &TSchedulerConnector::OnStartHeartbeats,
        MakeWeak(this)));
    clusterNodeMasterConnector->SubscribeMasterDisconnected(BIND_NO_PROPAGATE(
        &TSchedulerConnector::OnMasterDisconnected,
        MakeWeak(this)));
}

void TSchedulerConnector::Start()
{ }

NYTree::IYPathServicePtr TSchedulerConnector::GetOrchidService() const
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    return NYTree::IYPathService::FromProducer(BIND([this, this_ = MakeStrong(this)] (NYson::IYsonConsumer* consumer) {
        YT_ASSERT_THREAD_AFFINITY(ControlThread);

        NYTree::BuildYsonFluently(consumer)
            .BeginMap()
                .DoIf(HeartbeatInfo_.LastSentHeartbeatTime != TInstant::Zero(), [&] (auto fluent) {
                    fluent.Item("last_sent_heartbeat").BeginMap()
                        .Item("rack").Value(HeartbeatInfo_.LastSentRack)
                        .Item("data_center").Value(HeartbeatInfo_.LastSentDataCenter)
                    .EndMap();
                })
            .EndMap();
    }))->Via(Bootstrap_->GetControlInvoker());
}

void TSchedulerConnector::OnDynamicConfigChanged(
    const TSchedulerConnectorDynamicConfigPtr& /*oldConfig*/,
    const TSchedulerConnectorDynamicConfigPtr& newConfig)
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    DynamicConfig_.Store(newConfig);

    YT_TLOG_DEBUG("Set new scheduler heartbeat options")
        .With("NewPeriod", newConfig->HeartbeatExecutor.Period)
        .With("NewSplay", newConfig->HeartbeatExecutor.Splay)
        .With("NewMinBackoff", newConfig->HeartbeatExecutor.MinBackoff)
        .With("NewMaxBackoff", newConfig->HeartbeatExecutor.MaxBackoff)
        .With("NewBackoffMultiplier", newConfig->HeartbeatExecutor.BackoffMultiplier);
    HeartbeatExecutor_->SetOptions(newConfig->HeartbeatExecutor);

    TracingSampler_->UpdateConfig(newConfig->TracingSampler);
}

void TSchedulerConnector::DoSendOutOfBandHeartbeatIfNeeded()
{
    YT_ASSERT_INVOKER_AFFINITY(Bootstrap_->GetJobInvoker());

    bool considerUserJobFreeMemoryWatermark = DynamicConfig_.Acquire()->ConsiderUserJobFreeMemoryWatermark;

    auto scheduleOutOfBandHeartbeat = [&] {
        YT_TLOG_DEBUG("Send out of band heartbeat to scheduler")
            .With("ConsiderUserJobFreeMemoryWatermark", considerUserJobFreeMemoryWatermark);
        HeartbeatExecutor_->ScheduleOutOfBand();
    };

    const auto& jobResourceManager = Bootstrap_->GetJobResourceManager();
    auto resourceLimits = jobResourceManager->GetResourceLimits(considerUserJobFreeMemoryWatermark);
    auto resourceUsage = DynamicConfig_.Acquire()->IncludeReleasingResourcesInSchedulerHeartbeat
        ? jobResourceManager->GetResourceUsage({
            NJobAgent::EResourcesState::Pending,
            NJobAgent::EResourcesState::Acquired,
            NJobAgent::EResourcesState::Releasing,
        })
        : jobResourceManager->GetResourceUsage({
            NJobAgent::EResourcesState::Pending,
            NJobAgent::EResourcesState::Acquired,
        });
    auto freeResources = ToJobResources(ToNodeResources(MakeNonnegative(resourceLimits - resourceUsage)));

    auto pendingResourceHolderCount = jobResourceManager->GetPendingResourceHolderCount();
    if (pendingResourceHolderCount > 0) {
        PendingResourceHolderHeartbeatSkippedCounter_.Increment();
        YT_TLOG_DEBUG("Skipping out of band heartbeat because of pending resource holders")
            .With("PendingResourceHolderCount", pendingResourceHolderCount);

        return;
    }

    if (Dominates(MinSpareResources_, freeResources)) {
        NotEnoughResourcesHeartbeatSkippedCounter_.Increment();
        YT_TLOG_DEBUG("Skipping out of band heartbeat because of not enough resources")
            .With("FreeResources", freeResources)
            .With("MinSpareResources", MinSpareResources_)
            .With("ConsiderUserJobFreeMemoryWatermark", considerUserJobFreeMemoryWatermark);

        return;
    }

    scheduleOutOfBandHeartbeat();
}

void TSchedulerConnector::SendOutOfBandHeartbeatIfNeeded()
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    Bootstrap_->GetJobInvoker()->Invoke(
        BIND(&TSchedulerConnector::DoSendOutOfBandHeartbeatIfNeeded, MakeStrong(this)));
}

void TSchedulerConnector::OnResourcesAcquired()
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    ResourcesAcquiredHeartbeatRequestedCounter_.Increment();

    SendOutOfBandHeartbeatIfNeeded();
}

void TSchedulerConnector::OnResourcesReleased()
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    ResourcesReleasedHeartbeatRequestedCounter_.Increment();

    if (DynamicConfig_.Acquire()->SendHeartbeatOnResourcesReleased) {
        SendOutOfBandHeartbeatIfNeeded();
    }
}

void TSchedulerConnector::SetMinSpareResources(const NScheduler::TJobResources& minSpareResources)
{
    YT_ASSERT_INVOKER_AFFINITY(Bootstrap_->GetJobInvoker());

    YT_TLOG_INFO("Setting new min spare resources")
        .With("MinSpareResources", minSpareResources);

    MinSpareResources_ = minSpareResources;
}

void TSchedulerConnector::EnqueueFinishedAllocation(TAllocationPtr allocation)
{
    YT_ASSERT_INVOKER_AFFINITY(Bootstrap_->GetJobInvoker());

    YT_TLOG_DEBUG("Finished allocation enqueued, send out of band heartbeat to scheduler")
        .With("AllocationId", allocation->GetId());

    FinishedAllocations_.emplace(std::move(allocation));

    AllocationFinishedHeartbeatRequestedCounter_.Increment();

    HeartbeatExecutor_->ScheduleOutOfBand();
}

void TSchedulerConnector::RemoveSentAllocations(const THashSet<TAllocationPtr>& allocations)
{
    YT_ASSERT_INVOKER_AFFINITY(Bootstrap_->GetJobInvoker());

    for (const auto& allocation : allocations) {
        EraseOrCrash(FinishedAllocations_, allocation);
    }
}

TError TSchedulerConnector::DoSendHeartbeat()
{
    YT_ASSERT_THREAD_AFFINITY(ControlThread);

    const auto& client = Bootstrap_->GetClient();

    TAllocationTrackerServiceProxy proxy(client->GetSchedulerChannel());
    auto nodeId = Bootstrap_->GetNodeId();

    TTraceContextPtr requestTraceContext;
    bool enableTracing = DynamicConfig_.Acquire()->EnableTracing;

    if (enableTracing) {
        requestTraceContext = TTraceContext::NewRoot("SchedulerHeartbeat");
        requestTraceContext->SetRecorded();
        requestTraceContext->AddTag("node_id", nodeId);

        static const std::string SchedulerConnectorTracingUserName = "scheduler_connector";
        TracingSampler_->SampleTraceContext(SchedulerConnectorTracingUserName, requestTraceContext);
    }

    auto contextGuard = TTraceContextGuard(requestTraceContext);

    auto req = proxy.Heartbeat();
    req->SetRequestCodec(NCompression::ECodec::Lz4);
    req->SetTimeout(DynamicConfig_.Acquire()->HeartbeatTimeout);

    auto heartbeatContext = New<TSchedulerHeartbeatContext>();
    PrepareHeartbeatRequest(req, heartbeatContext);

    auto profileInterval = [&] (TInstant lastTime, NProfiling::TEventTimer& counter) {
        if (lastTime != TInstant::Zero()) {
            auto delta = TInstant::Now() - lastTime;
            counter.Record(delta);
        }
    };

    profileInterval(HeartbeatInfo_.LastSentHeartbeatTime, TimeBetweenSentHeartbeatsCounter_);
    HeartbeatInfo_.LastSentHeartbeatTime = TInstant::Now();
    const auto& descriptor = req->node_descriptor();
    HeartbeatInfo_.LastSentRack = descriptor.has_rack() ? std::make_optional(descriptor.rack()) : std::nullopt;
    HeartbeatInfo_.LastSentDataCenter = descriptor.has_data_center() ? std::make_optional(descriptor.data_center()) : std::nullopt;

    YT_TLOG_INFO("Scheduler heartbeat sent")
        .With("ResourceUsage", FormatResourceUsage(req->resource_usage(), req->resource_limits(), req->disk_resources()));

    auto rspOrError = WaitFor(req->Invoke());
    if (!rspOrError.IsOK()) {
        auto [minBackoff, maxBackoff] = HeartbeatExecutor_->GetBackoffInterval();
        YT_TLOG_ERROR("Error reporting heartbeat to scheduler")
            .WithFormat("BackoffTime", "[%v, %v]", minBackoff, maxBackoff)
            .With(rspOrError);
        return TError("Failed to report heartbeat to scheduler");
    }

    YT_TLOG_INFO("Successfully reported heartbeat to scheduler");

    profileInterval(
        std::max(HeartbeatInfo_.LastFullyProcessedHeartbeatTime, HeartbeatInfo_.LastThrottledHeartbeatTime),
        TimeBetweenAcknowledgedHeartbeatsCounter_);

    const auto& rsp = rspOrError.Value();
    // Keep reporting resource changes while allocations wait. Older schedulers omit the reason.
    auto skipReason = NYT::FromProto<ESchedulingSkipReason>(rsp->scheduling_skipped_reason());
    bool operationSuccessful = !rsp->scheduling_skipped() || skipReason == ESchedulingSkipReason::WaitingAllocations;
    if (operationSuccessful) {
        profileInterval(
            HeartbeatInfo_.LastFullyProcessedHeartbeatTime,
            TimeBetweenFullyProcessedHeartbeatsCounter_);
        HeartbeatInfo_.LastFullyProcessedHeartbeatTime = TInstant::Now();
    } else {
        auto [minBackoff, maxBackoff] = HeartbeatExecutor_->GetBackoffInterval();
        YT_TLOG_DEBUG("Failed to report heartbeat to scheduler because scheduling was skipped")
            .With("SchedulingSkipReason", skipReason)
            .WithFormat("BackoffTime", "[%v, %v]", minBackoff, maxBackoff);
        HeartbeatInfo_.LastThrottledHeartbeatTime = TInstant::Now();
    }

    ProcessHeartbeatResponse(rsp, heartbeatContext);

    return operationSuccessful
        ? TError()
        : TError("Scheduling skipped");
}

void TSchedulerConnector::OnStartHeartbeats()
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    YT_TLOG_INFO("Starting heartbeats to scheduler");

    HeartbeatExecutor_->Start();
}

void TSchedulerConnector::OnMasterDisconnected()
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    YT_TLOG_INFO("Stopping heartbeats to scheduler");

    YT_UNUSED_FUTURE(HeartbeatExecutor_->Stop());
}

TError TSchedulerConnector::SendHeartbeat()
{
    YT_ASSERT_THREAD_AFFINITY(ControlThread);

    if (!Bootstrap_->IsConnected() || !Bootstrap_->GetSlotManager()->IsInitialized()) {
        return TError();
    }

    return DoSendHeartbeat();
}

void TSchedulerConnector::PrepareHeartbeatRequest(
    const TReqHeartbeatPtr& request,
    const TSchedulerHeartbeatContextPtr& context)
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    SetNodeInfoToRequest(
        Bootstrap_->GetNodeId(),
        Bootstrap_->GetLocalDescriptor(),
        request);

    auto error = WaitFor(BIND(
            &TSchedulerConnector::DoPrepareHeartbeatRequest,
            MakeStrong(this),
            request,
            context)
        .AsyncVia(Bootstrap_->GetJobInvoker())
        .Run());

    YT_TLOG_FATAL_IF(!error.IsOK(), "Failed to prepare scheduler heartbeat request")
        .With(error);
}

void TSchedulerConnector::ProcessHeartbeatResponse(
    const TRspHeartbeatPtr& response,
    const TSchedulerHeartbeatContextPtr& context)
{
    YT_ASSERT_THREAD_AFFINITY_ANY();

    auto error = WaitFor(BIND(
            &TSchedulerConnector::DoProcessHeartbeatResponse,
            MakeStrong(this),
            response,
            context)
        .AsyncVia(Bootstrap_->GetJobInvoker())
        .Run());

    YT_TLOG_FATAL_IF(!error.IsOK(), "Error while processing scheduler heartbeat response")
        .With(error);
}

void TSchedulerConnector::DoPrepareHeartbeatRequest(
    const TReqHeartbeatPtr& request,
    const TSchedulerHeartbeatContextPtr& context)
{
    YT_ASSERT_INVOKER_AFFINITY(Bootstrap_->GetJobInvoker());

    context->FinishedAllocations = FinishedAllocations_;
    context->RequestNewAgentDelay = DynamicConfig_.Acquire()->RequestNewAgentDelay;
    const auto& jobResourceManager = Bootstrap_->GetJobResourceManager();

    bool considerUserJobFreeMemoryWatermark = DynamicConfig_.Acquire()->ConsiderUserJobFreeMemoryWatermark;

    {
        auto resourceLimits = ToNodeResources(jobResourceManager->GetResourceLimits(considerUserJobFreeMemoryWatermark));
        auto diskResources = jobResourceManager->GetDiskResources();

        bool includeReleasingResources = DynamicConfig_.Acquire()->IncludeReleasingResourcesInSchedulerHeartbeat;
        auto resourceUsage = includeReleasingResources
            ? ToNodeResources(jobResourceManager->GetResourceUsage({
                NJobAgent::EResourcesState::Pending,
                NJobAgent::EResourcesState::Acquired,
                NJobAgent::EResourcesState::Releasing,
            }))
            : ToNodeResources(jobResourceManager->GetResourceUsage({
                NJobAgent::EResourcesState::Pending,
                NJobAgent::EResourcesState::Acquired,
            }));

        YT_TLOG_DEBUG("Reporting resource usage to scheduler")
            .With("IncludeReleasingResources", includeReleasingResources)
            .With("Usage", resourceUsage)
            .With("Limits", resourceLimits)
            .With("DiskResources", diskResources)
            .With("ConsiderUserJobFreeMemoryWatermark", considerUserJobFreeMemoryWatermark);

        *request->mutable_resource_limits() = resourceLimits;
        *request->mutable_resource_usage() = resourceUsage;
        *request->mutable_disk_resources() = diskResources;
    }

    const auto& controllerAgentConnectorPool = Bootstrap_->GetExecNodeBootstrap()->GetControllerAgentConnectorPool();
    context->Epoch = controllerAgentConnectorPool->GetEpoch();

    const auto& jobController = Bootstrap_->GetJobController();
    jobController->PrepareSchedulerHeartbeatRequest(request, context);
}

void TSchedulerConnector::DoProcessHeartbeatResponse(
    const TRspHeartbeatPtr& response,
    const TSchedulerHeartbeatContextPtr& context)
{
    YT_ASSERT_INVOKER_AFFINITY(Bootstrap_->GetJobInvoker());

    if (DynamicConfig_.Acquire()->UseProfilingTagsFromScheduler && response->has_profiling_tags()) {
        std::vector<NProfiling::TTag> tags;
        tags.reserve(response->profiling_tags().tags_size());
        for (const auto& tag : response->profiling_tags().tags()) {
            tags.push_back(NProfiling::TTag{
                tag.key(),
                tag.value(),
            });
        }

        Bootstrap_->UpdateNodeProfilingTags(std::move(tags));
    }

    if (response->has_operations_archive_version()) {
        Bootstrap_->GetJobReporter()->SetOperationsArchiveVersion(response->operations_archive_version());
    }

    const auto& jobController = Bootstrap_->GetJobController();
    jobController->ProcessSchedulerHeartbeatResponse(response, context);

    RemoveSentAllocations(context->FinishedAllocations);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NExecNode
