#include "job_controller.h"

#include "allocation.h"
#include "bootstrap.h"
#include "helpers.h"
#include "job.h"
#include "private.h"
#include "scheduler_connector.h"
#include "slot_manager.h"

#include <yt/yt/server/node/cluster_node/config.h>
#include <yt/yt/server/node/cluster_node/dynamic_config_manager.h>
#include <yt/yt/server/node/cluster_node/master_connector.h>

#include <yt/yt/server/node/data_node/bootstrap.h>
#include <yt/yt/server/node/data_node/job_controller.h>

#include <yt/yt/server/lib/exec_node/config.h>
#include <yt/yt/server/lib/exec_node/helpers.h>

#include <yt/yt/server/lib/controller_agent/helpers.h>
#include <yt/yt/server/lib/controller_agent/job_statistics_wire.h>

#include <yt/yt/server/lib/job_agent/config.h>
#include <yt/yt/server/lib/job_agent/structs.h>

#include <yt/yt/server/lib/scheduler/proto/allocation_tracker_service.pb.h>

#include <yt/yt/server/lib/scheduler/helpers.h>
#include <yt/yt/server/lib/scheduler/structs.h>

#include <yt/yt/server/lib/misc/job_reporter.h>

#include <yt/yt/ytlib/node_tracker_client/helpers.h>

#include <yt/yt/ytlib/controller_agent/proto/job.pb.h>

#include <yt/yt/ytlib/scheduler/config.h>
#include <yt/yt/ytlib/scheduler/job_resources_helpers.h>

#include <yt/yt/library/process/process.h>
#include <yt/yt/library/process/subprocess.h>

#include <yt/yt/core/concurrency/periodic_executor.h>
#include <yt/yt/core/concurrency/scheduler_api.h>

#include <yt/yt/core/misc/backoff_strategy.h>
#include <yt/yt/core/misc/process_exit_profiler.h>
#include <yt/yt/core/misc/statistics.h>

#include <yt/yt/core/rpc/dispatcher.h>

#include <yt/yt/core/ytree/composite_map.h>
#include <yt/yt/core/ytree/service_combiner.h>
#include <yt/yt/core/ytree/virtual.h>
#include <yt/yt/core/ytree/ypath_resolver.h>

#include <library/cpp/yt/memory/atomic_intrusive_ptr.h>

namespace NYT::NExecNode {

using namespace NConcurrency;
using namespace NRpc;
using namespace NYson;
using namespace NYTree;
using namespace NJobAgent;
using namespace NClusterNode;
using namespace NObjectClient;
using namespace NJobTrackerClient;
using namespace NNodeTrackerClient;
using namespace NScheduler::NProto::NNode;
using namespace NScheduler::NProto;
using namespace NControllerAgent::NProto;
using namespace NProfiling;
using namespace NScheduler;
using namespace NControllerAgent;
using namespace NServer;
using namespace NGpu;

using NYT::FromProto;

using NNodeTrackerClient::NProto::TNodeResources;

using TControllerAgentConnectorPtr = TControllerAgentConnectorPool::TControllerAgentConnectorPtr;

using TJobStartInfo = TControllerAgentConnectorPool::TControllerAgentConnector::TJobStartInfo;

////////////////////////////////////////////////////////////////////////////////

constinit const auto Logger = ExecNodeLogger;

////////////////////////////////////////////////////////////////////////////////

namespace {

NScheduler::TAllocationToAbort ParseAllocationToAbort(const NScheduler::NProto::NNode::TAllocationToAbort& allocationToAbortProto)
{
    NScheduler::TAllocationToAbort result;

    NScheduler::NProto::FromProto(&result, allocationToAbortProto);

    return result;
}

} // namespace

////////////////////////////////////////////////////////////////////////////////

class TJobController
    : public IJobController
{
public:
    DEFINE_SIGNAL_OVERRIDE(void(TJobPtr job), JobFinished);
    DEFINE_SIGNAL_OVERRIDE(void(TJobId jobId), JobCompletelyRemoved);
    DEFINE_SIGNAL_OVERRIDE(void(const TError& error), JobProxyBuildInfoUpdated);

public:
    TJobController(IBootstrapBase* bootstrap)
        : Bootstrap_(bootstrap)
        , DynamicConfig_(New<TJobControllerDynamicConfig>())
        , Profiler_("/job_controller")
        , JobProxyExitProfiler_(Profiler_, "/job_proxy_process_exit")
        , CacheHitArtifactsSizeCounter_(Profiler_.Counter("/chunk_cache/cache_hit_artifacts_size"))
        , CacheMissArtifactsSizeCounter_(Profiler_.Counter("/chunk_cache/cache_miss_artifacts_size"))
        , CacheBypassedArtifactsSizeCounter_(Profiler_.Counter("/chunk_cache/cache_bypassed_artifacts_size"))
        , TmpfsUsageGauge_(Profiler_.Gauge("/tmpfs/usage"))
        , TmpfsLimitGauge_(Profiler_.Gauge("/tmpfs/limit"))
        , JobProxyMaxMemoryGauge_(Profiler_.Gauge("/job_proxy_max_memory"))
        , UserJobMaxMemoryGauge_(Profiler_.Gauge("/user_job_max_memory"))
        , JobCleanupTimer_(Profiler_.TimeHistogram("/job_cleanup_duration", GetJobCleanupTimerBounds()))
    {
        YT_VERIFY(Bootstrap_);

        YT_ASSERT_INVOKER_THREAD_AFFINITY(Bootstrap_->GetJobInvoker(), JobThread);

        Profiler_.AddProducer("/gpu_utilization", GpuUtilizationBuffer_);
        Profiler_.AddProducer("", JobCountBuffer_);

        ExecNodeProfiler()
            .WithSparse()
            .WithProducerRemoveSupport()
                .AddProducer("", RpcProxyInJobProxyCountBuffer_);
    }

    void Initialize() override
    {
        auto dynamicConfig = GetDynamicConfig();

        InitAllocationProfiler(Profiler_);

        JobResourceManager_ = Bootstrap_->GetJobResourceManager();
        JobResourceManager_->RegisterResourcesConsumer(
            BIND_NO_PROPAGATE(&TJobController::OnResourceReleased, MakeWeak(this))
                .Via(Bootstrap_->GetJobInvoker()),
            EResourcesConsumerType::SchedulerAllocation);
        JobResourceManager_->SubscribeReservedMemoryOvercommitted(
            BIND_NO_PROPAGATE(&TJobController::OnReservedMemoryOvercommitted, MakeWeak(this))
                .Via(Bootstrap_->GetJobInvoker()));
        JobResourceManager_->SubscribeResourceUsageOverdraftOccurred(
            BIND_NO_PROPAGATE(&TJobController::OnResourceUsageOverdraftOccurred, MakeWeak(this))
                .Via(Bootstrap_->GetJobInvoker()));
        ProfilingExecutor_ = New<TPeriodicExecutor>(
            Bootstrap_->GetJobInvoker(),
            BIND_NO_PROPAGATE(&TJobController::OnProfiling, MakeWeak(this)),
            dynamicConfig->ProfilingPeriod);
        ResourceAdjustmentExecutor_ = New<TPeriodicExecutor>(
            Bootstrap_->GetJobInvoker(),
            BIND_NO_PROPAGATE(&TJobController::AdjustResources, MakeWeak(this)),
            dynamicConfig->ResourceAdjustmentPeriod);
        RecentlyRemovedJobCleaner_ = New<TPeriodicExecutor>(
            Bootstrap_->GetJobInvoker(),
            BIND_NO_PROPAGATE(&TJobController::CleanRecentlyRemovedJobs, MakeWeak(this)),
            dynamicConfig->RecentlyRemovedJobsCleanPeriod);
        JobProxyBuildInfoUpdater_ = New<TPeriodicExecutor>(
            Bootstrap_->GetJobInvoker(),
            BIND_NO_PROPAGATE(&TJobController::UpdateJobProxyBuildInfo, MakeWeak(this)));

        const auto& clusterNodeMasterConnector = Bootstrap_->GetClusterNodeBootstrap()->GetMasterConnector();
        clusterNodeMasterConnector->SubscribeMasterConnected(BIND_NO_PROPAGATE(&TJobController::OnMasterConnected, MakeWeak(this)));
        clusterNodeMasterConnector->SubscribeMasterDisconnected(BIND_NO_PROPAGATE(&TJobController::OnMasterDisconnected, MakeWeak(this)));
    }

    TFuture<void> Start() override
    {
        auto dynamicConfig = GetDynamicConfig();

        ProfilingExecutor_->Start();
        ResourceAdjustmentExecutor_->Start();
        RecentlyRemovedJobCleaner_->Start();
        auto buildInfoReadyFuture = JobProxyBuildInfoUpdater_->StartAndGetFirstExecutedEvent();
        JobProxyBuildInfoUpdater_->SetPeriod(dynamicConfig->JobProxyBuildInfoUpdatePeriod);

        return buildInfoReadyFuture;
    }

    TJobPtr FindJob(TJobId jobId) const override
    {
        YT_ASSERT_THREAD_AFFINITY_ANY();

        auto guard = ReaderGuard(JobsLock_);
        auto it = IdToJob_.find(jobId);
        return it == std::end(IdToJob_) ? nullptr : it->second;
    }

    TJobPtr GetJobOrThrow(TJobId jobId) const override
    {
        YT_ASSERT_THREAD_AFFINITY_ANY();

        auto job = FindJob(jobId);
        if (!job) {
            THROW_ERROR_EXCEPTION(
                NExecNode::EErrorCode::NoSuchJob,
                "Job %v is unknown",
                jobId);
        }
        return job;
    }

    TJobPtr FindRecentlyRemovedJob(TJobId jobId) const override
    {
        YT_ASSERT_THREAD_AFFINITY(JobThread);

        auto it = RecentlyRemovedJobMap_.find(jobId);
        return it == RecentlyRemovedJobMap_.end() ? nullptr : it->second.Job;
    }

    void OnMasterConnected() override
    {
        YT_ASSERT_THREAD_AFFINITY_ANY();

        YT_TLOG_INFO("Node connected to master");

        MasterConnected_.store(true);
    }

    void OnMasterDisconnected() override
    {
        YT_ASSERT_THREAD_AFFINITY_ANY();

        MasterConnected_.store(false);

        YT_TLOG_INFO("Node disconnected from master");

        YT_UNUSED_FUTURE(BIND(
            &TJobController::AbortAllAllocations,
            MakeStrong(this),
            TError("Master disconnected")
                .With("abort_reason", EAbortReason::NodeOffline))
            .AsyncVia(Bootstrap_->GetJobInvoker())
            .Run());
    }

    void SetJobsDisabledByMaster(bool value) override
    {
        YT_ASSERT_THREAD_AFFINITY_ANY();

        JobsDisabledByMaster_.store(value);

        if (value) {
            TError error{"All scheduler jobs are disabled"};

            Bootstrap_->GetJobInvoker()->Invoke(BIND([=, this, this_ = MakeStrong(this), error{std::move(error)}] {
                YT_ASSERT_THREAD_AFFINITY(JobThread);

                InterruptAllJobs(std::move(error));
            }));
        }
    }

    void InterruptJob(TJobId jobId, EInterruptionReason interruptionReason, TDuration interruptionTimeout) override
    {
        YT_ASSERT_THREAD_AFFINITY_ANY();

        if (auto job = FindJob(jobId)) {
            Bootstrap_->GetJobInvoker()->Invoke(BIND([this, this_ = MakeStrong(this), job = std::move(job), interruptionReason, interruptionTimeout] {
                YT_ASSERT_THREAD_AFFINITY(JobThread);

                DoInterruptJob(job, interruptionReason, interruptionTimeout);
            }));
        }
    }

    void PrepareAgentHeartbeatRequest(
        const TControllerAgentConnectorPool::TControllerAgentConnector::TReqHeartbeatPtr& request,
        const TAgentHeartbeatContextPtr& context) override
    {
        YT_ASSERT_THREAD_AFFINITY(JobThread);

        DoPrepareAgentHeartbeatRequest(request, context);
    }

    void ProcessAgentHeartbeatResponse(
        const TControllerAgentConnectorPool::TControllerAgentConnector::TRspHeartbeatPtr& response,
        const TAgentHeartbeatContextPtr& context) override
    {
        YT_ASSERT_THREAD_AFFINITY(JobThread);

        DoProcessAgentHeartbeatResponse(response, context);
    }

    void PrepareSchedulerHeartbeatRequest(
        const TSchedulerConnector::TReqHeartbeatPtr& request,
        const TSchedulerHeartbeatContextPtr& context) override
    {
        YT_ASSERT_THREAD_AFFINITY(JobThread);

        DoPrepareSchedulerHeartbeatRequest(request, context);
    }

    void ProcessSchedulerHeartbeatResponse(
        const TSchedulerConnector::TRspHeartbeatPtr& response,
        const TSchedulerHeartbeatContextPtr& context) override
    {
        YT_ASSERT_THREAD_AFFINITY(JobThread);

        DoProcessSchedulerHeartbeatResponse(response, context);
    }

    bool IsJobProxyProfilingDisabled() const override
    {
        YT_ASSERT_THREAD_AFFINITY_ANY();

        return GetDynamicConfig()->DisableJobProxyProfiling;
    }

    NJobProxy::TJobProxyDynamicConfigPtr GetJobProxyDynamicConfig() const override
    {
        YT_ASSERT_THREAD_AFFINITY_ANY();

        return GetDynamicConfig()->JobProxy;
    }

    TBuildInfoPtr GetBuildInfo() const override
    {
        YT_ASSERT_THREAD_AFFINITY_ANY();

        auto buildInfo = CachedJobProxyBuildInfo_.Load();
        if (buildInfo.IsOK()) {
            return buildInfo.Value();
        } else {
            return nullptr;
        }
    }

    bool AreJobsDisabled() const noexcept override
    {
        YT_ASSERT_THREAD_AFFINITY_ANY();

        const auto& slotManager = Bootstrap_->GetExecNodeBootstrap()->GetSlotManager();

        return JobsDisabledByMaster_.load() || !MasterConnected_.load() || slotManager->IsJobSchedulingDisabled();
    }

    void ScheduleStartAllocations()
    {
        YT_ASSERT_THREAD_AFFINITY(JobThread);

        if (StartAllocationsScheduled_) {
            return;
        }

        if (AllocationsWaitingForResources_.empty()) {
            return;
        }

        StartAllocationsScheduled_ = true;

        auto delay = GetDynamicConfig()->Testing->ResourceAcquisitionDelay;
        auto readyFuture = delay
            ? TDelayedExecutor::MakeDelayed(*delay)
            : OKFuture;

        readyFuture.Subscribe(
            BIND([weakThis = MakeWeak(this)] (const TError& /*error*/) {
                if (auto this_ = weakThis.Lock()) {
                    this_->StartWaitingAllocations();
                }
            })
                .Via(Bootstrap_->GetJobInvoker()));
    }

    IYPathServicePtr GetOrchidService() override
    {
        YT_ASSERT_THREAD_AFFINITY_ANY();

        return DoGetOrchidService();
    }

    void OnAgentIncarnationOutdated(const TControllerAgentDescriptor& outdatedAgentDescriptor) override
    {
        YT_ASSERT_THREAD_AFFINITY(JobThread);

        TForbidContextSwitchGuard guard;

        for (const auto& [_, job] : IdToJob_) {
            if (job->GetControllerAgentDescriptor() == outdatedAgentDescriptor) {
                UpdateJobControllerAgent(job, {});
            }
        }

        for (const auto& [_, allocation] : IdToAllocations_) {
            if (allocation->GetControllerAgentDescriptor() == outdatedAgentDescriptor) {
                allocation->UpdateControllerAgentDescriptor({});
            }
        }
    }

    void OnJobMemoryThrashing(TJobId jobId) override
    {
        YT_ASSERT_THREAD_AFFINITY(JobThread);

        auto job = GetJobOrThrow(jobId);
        job->Abort(TError("Aborting job due to extensive memory thrashing in job container")
            .With("abort_reason", NScheduler::EAbortReason::JobMemoryThrashing));
    }

    TFuture<void> AbortAllAllocations(const TError& error) override
    {
        YT_ASSERT_THREAD_AFFINITY(JobThread);

        YT_TLOG_INFO("Aborting all allocations")
            .With(error);

        TForbidContextSwitchGuard guard;

        auto cleanupFinished = GetAllAllocationCleanupFinishedFuture();
        for (auto& [_, allocation] : IdToAllocations_) {
            allocation->Abort(error);
        }

        return cleanupFinished;
    }

    void AbortAllocation(TAllocationId allocationId, TError error)
    {
        YT_ASSERT_THREAD_AFFINITY(JobThread);

        auto it = IdToAllocations_.find(allocationId);
        if (it == std::end(IdToAllocations_)) {
            YT_TLOG_DEBUG("Requested to abort unknown allocation")
                .With("AllocationId", allocationId);
            return;
        }

        it->second->Abort(std::move(error));
    }

    TFuture<void> GetAllAllocationCleanupFinishedFuture() override
    {
        YT_ASSERT_THREAD_AFFINITY(JobThread);

        TForbidContextSwitchGuard guard;

        std::vector<TFuture<void>> cleanupFutures;
        cleanupFutures.reserve(
            std::size(IdToAllocations_) +
            std::size(AllocationCleanupFutures_));

        for (const auto& [_, cleanupFinished] : AllocationCleanupFutures_) {
            cleanupFutures.push_back(cleanupFinished);
        }

        for (const auto& [_, allocation] : IdToAllocations_) {
            cleanupFutures.push_back(allocation->GetCleanupFinishedFuture());
        }

        return AllSucceeded(std::move(cleanupFutures))
            .AsVoid();
    }

    TFuture<void> GetJobCleanupDelayReleasedFuture() const override
    {
        YT_ASSERT_THREAD_AFFINITY_ANY();

        auto guard = ReaderGuard(JobsLock_);
        return JobCleanupDelaysReleased_.ToFuture().ToUncancelable();
    }

    void OnDynamicConfigChanged(
        const TJobControllerDynamicConfigPtr& oldConfig,
        const TJobControllerDynamicConfigPtr& newConfig) override
    {
        YT_ASSERT_INVOKER_AFFINITY(Bootstrap_->GetControlInvoker());

        if (*newConfig == *oldConfig) {
            return;
        }

        DynamicConfig_.Store(newConfig);

        if (newConfig->Testing->ReleaseJobCleanupDelays != oldConfig->Testing->ReleaseJobCleanupDelays) {
            TPromise<void> promiseToRelease;
            {
                auto guard = WriterGuard(JobsLock_);
                if (newConfig->Testing->ReleaseJobCleanupDelays) {
                    promiseToRelease = JobCleanupDelaysReleased_;
                } else {
                    JobCleanupDelaysReleased_ = NewPromise<void>();
                }
            }
            if (promiseToRelease) {
                promiseToRelease.TrySet();
            }
        }

        ProfilingExecutor_->SetPeriod(
            newConfig->ProfilingPeriod);
        ResourceAdjustmentExecutor_->SetPeriod(
            newConfig->ResourceAdjustmentPeriod);
        RecentlyRemovedJobCleaner_->SetPeriod(
            newConfig->RecentlyRemovedJobsCleanPeriod);
        JobProxyBuildInfoUpdater_->SetPeriod(
            newConfig->JobProxyBuildInfoUpdatePeriod);
    }

    TGuid RegisterThrottlingRequest(TFuture<void> future) override
    {
        YT_ASSERT_THREAD_AFFINITY(JobThread);
        auto id = TGuid::Create();
        YT_VERIFY(OutstandingThrottlingRequests_.emplace(id, future).second);
        // Remove future from outstanding requests after it was set + timeout.
        future.Subscribe(BIND([=, this, this_ = MakeStrong(this)] (const TError& /*error*/) {
            TDelayedExecutor::Submit(
                BIND(&TJobController::EvictThrottlingRequest, this_, id).Via(Bootstrap_->GetJobInvoker()),
                GetDynamicConfig()->JobCommon->JobThrottler->MaxBackoffTime * 2);
        }));
        return id;
    }

    TFuture<void> GetThrottlingRequestOrThrow(TGuid id) override
    {
        YT_ASSERT_THREAD_AFFINITY(JobThread);
        auto future = FindThrottlingRequest(id);
        if (!future) {
            THROW_ERROR_EXCEPTION("Unknown throttling request %v", id);
        }
        return future;
    }

    TJobControllerDynamicConfigPtr GetDynamicConfig() const override
    {
        YT_ASSERT_THREAD_AFFINITY_ANY();

        return DynamicConfig_.Acquire();
    }

    void OnJobProxyProcessFinished(const TError& error, std::optional<TDuration> delay) override
    {
        YT_ASSERT_THREAD_AFFINITY(JobThread);

        JobProxyExitProfiler_.OnProcessExit(error, delay);
    }

    void OnJobCleanupFinished(TDuration duration) final
    {
        YT_ASSERT_THREAD_AFFINITY_ANY();

        JobCleanupTimer_.Record(duration);
    }

    void EvictThrottlingRequest(TGuid id)
    {
        YT_ASSERT_THREAD_AFFINITY(JobThread);
        YT_TLOG_DEBUG("Outstanding throttling request evicted")
            .With("ThrottlingRequestId", id);
        YT_VERIFY(OutstandingThrottlingRequests_.erase(id) == 1);
    }

    TFuture<void> FindThrottlingRequest(TGuid id)
    {
        YT_ASSERT_THREAD_AFFINITY(JobThread);
        auto it = OutstandingThrottlingRequests_.find(id);
        return it == OutstandingThrottlingRequests_.end() ? TFuture<void>() : it->second;
    }

    std::optional<int> GetOperationsArchiveVersion() const override
    {
        return OperationsArchiveVersion_;
    }

private:
    NClusterNode::IBootstrapBase* const Bootstrap_;
    TAtomicIntrusivePtr<TJobControllerDynamicConfig> DynamicConfig_;

    TJobResourceManagerPtr JobResourceManager_;

    // For converting vcpu to cpu back after getting response from scheduler.
    // It is needed because cpu_to_vcpu_factor can change between preparing request and processing response.
    double LastHeartbeatCpuToVCpuFactor_ = 1.0;

    YT_DECLARE_SPIN_LOCK(TReaderWriterSpinLock, JobsLock_);

    THashMap<TJobId, TJobPtr> IdToJob_;
    THashMap<TAllocationId, TAllocationPtr> IdToAllocations_;
    THashMap<TAllocationId, TFuture<void>> AllocationCleanupFutures_;
    std::vector<TAllocationPtr> AllocationsWaitingForResources_;
    THashMap<TOperationId, THashSet<TJobPtr>> OperationIdToJobs_;

    THashSet<TJobPtr> JobsWaitingForCleanup_;
    TPromise<void> JobCleanupDelaysReleased_ = NewPromise<void>();

    // Map of jobs to hold after remove. It is used to prolong lifetime of stderrs and job specs.
    struct TRecentlyRemovedJobRecord
    {
        TJobPtr Job;
        TInstant RemovalTime;
    };
    THashMap<TJobId, TRecentlyRemovedJobRecord> RecentlyRemovedJobMap_;

    bool StartAllocationsScheduled_ = false;

    std::atomic<bool> JobsDisabledByMaster_ = false;
    std::atomic<bool> MasterConnected_ = false;

    std::optional<TInstant> UserMemoryOverdraftInstant_;
    std::optional<TInstant> CpuOverdraftInstant_;

    TProfiler Profiler_;
    TProcessExitProfiler JobProxyExitProfiler_;
    TBufferedProducerPtr GpuUtilizationBuffer_ = New<TBufferedProducer>();
    TBufferedProducerPtr JobCountBuffer_ = New<TBufferedProducer>();
    TBufferedProducerPtr RpcProxyInJobProxyCountBuffer_ = New<TBufferedProducer>();
    THashMap<EJobState, TCounter> JobFinalStateCounters_;

    // Chunk cache counters.
    TCounter CacheHitArtifactsSizeCounter_;
    TCounter CacheMissArtifactsSizeCounter_;
    TCounter CacheBypassedArtifactsSizeCounter_;

    TGauge TmpfsUsageGauge_;
    TGauge TmpfsLimitGauge_;
    TGauge JobProxyMaxMemoryGauge_;
    TGauge UserJobMaxMemoryGauge_;

    TEventTimer JobCleanupTimer_;

    TPeriodicExecutorPtr ProfilingExecutor_;
    TPeriodicExecutorPtr ResourceAdjustmentExecutor_;
    TPeriodicExecutorPtr RecentlyRemovedJobCleaner_;
    TPeriodicExecutorPtr JobProxyBuildInfoUpdater_;

    TAtomicObject<TErrorOr<TBuildInfoPtr>> CachedJobProxyBuildInfo_;

    THashMap<TGuid, TFuture<void>> OutstandingThrottlingRequests_;

    std::atomic<std::optional<int>> OperationsArchiveVersion_;

    DECLARE_THREAD_AFFINITY_SLOT(JobThread);

    void OnAllocationFinished(TAllocationPtr allocation)
    {
        YT_ASSERT_THREAD_AFFINITY(JobThread);

        TForbidContextSwitchGuard guard;

        auto allocationId = allocation->GetId();
        auto cleanupFinished = allocation->GetCleanupFinishedFuture();
        EmplaceOrCrash(AllocationCleanupFutures_, allocationId, cleanupFinished);
        cleanupFinished.Subscribe(BIND_NO_PROPAGATE([this, this_ = MakeStrong(this), allocationId] (const TError&) {
            YT_ASSERT_THREAD_AFFINITY(JobThread);

            EraseOrCrash(AllocationCleanupFutures_, allocationId);
        }).Via(Bootstrap_->GetJobInvoker()));

        EraseOrCrash(IdToAllocations_, allocationId);

        const auto& schedulerConnector = Bootstrap_->GetExecNodeBootstrap()->GetSchedulerConnector();
        schedulerConnector->EnqueueFinishedAllocation(std::move(allocation));
    }

    TError MakeJobsDisabledError() const
    {
        auto error = TError("Jobs disabled on node")
            .With("abort_reason", EAbortReason::NodeWithDisabledJobs);
        return error;
    }

    std::vector<TJobPtr> GetJobs() const
    {
        YT_ASSERT_THREAD_AFFINITY(JobThread);

        TForbidContextSwitchGuard guard;

        std::vector<TJobPtr> currentJobs;
        currentJobs.reserve(IdToJob_.size());

        for (const auto& [_, job] : IdToJob_) {
            currentJobs.push_back(job);
        }

        return currentJobs;
    }

    TAllocationPtr FindAllocation(TAllocationId allocationId)
    {
        YT_ASSERT_THREAD_AFFINITY(JobThread);

        if (auto it = IdToAllocations_.find(allocationId); it != std::end(IdToAllocations_)) {
            return it->second;
        }

        return nullptr;
    }

    void CreateAndStartAllocations(std::vector<TAllocationStartInfo> allocationStartInfoProtos,
        const TSchedulerHeartbeatContextPtr& context)
    {
        YT_ASSERT_THREAD_AFFINITY(JobThread);

        TForbidContextSwitchGuard guard;

        bool areJobsDisabled = AreJobsDisabled();

        for (auto& startInfoProto : allocationStartInfoProtos) {
            auto operationId = FromProto<TOperationId>(startInfoProto.operation_id());
            auto allocationId = FromProto<TAllocationId>(startInfoProto.allocation_id());

            auto networkPriority = YT_OPTIONAL_FROM_PROTO(startInfoProto, network_priority);

            auto incarnationId = FromProto<NScheduler::TIncarnationId>(
                startInfoProto.controller_agent_descriptor().incarnation_id());

            auto allocationAttributes = FromProto<NScheduler::TAllocationAttributes>(startInfoProto.allocation_attributes());

            const auto& controllerAgentConnectorPool = Bootstrap_->GetExecNodeBootstrap()->GetControllerAgentConnectorPool();
            auto agentDescriptor = controllerAgentConnectorPool->FindDescriptorByIncarnationId(incarnationId);

            auto resourceDemand = FromNodeResources(startInfoProto.resource_limits());

            auto allocation = CreateAllocation(
                allocationId,
                operationId,
                resourceDemand,
                std::move(allocationAttributes),
                networkPriority,
                *agentDescriptor,
                Bootstrap_->GetExecNodeBootstrap());

            if (!agentDescriptor) {
                if (controllerAgentConnectorPool->GetEpoch() == context->Epoch) {
                    static constexpr auto Message = "Descriptor not found but epoch did not change"_sb;
                    YT_TLOG_ERROR(Message)
                        .With("OperationId", operationId)
                        .With("AllocationId", allocationId)
                        .With("IncarnationId", incarnationId);

                    auto error = TError(Message)
                        .With("abort_reason", EAbortReason::ControllerAgentDescriptorNotFound);
                    allocation->Abort(error);
                }
                continue;
            }

            if (areJobsDisabled) {
                YT_TLOG_INFO("Allocation not created since jobs disabled on node")
                    .With("OperationId", operationId)
                    .With("AllocationId", allocationId)
                    .With("ControllerAgentDescriptor", agentDescriptor);

                allocation->Abort(MakeJobsDisabledError());
                continue;
            }

            YT_TLOG_INFO("Allocation created")
                .With("OperationId", operationId)
                .With("AllocationId", allocationId)
                .With("ControllerAgentDescriptor", agentDescriptor);

            allocation->SubscribeAllocationPrepared(
                BIND_NO_PROPAGATE(&TJobController::OnAllocationPrepared, MakeStrong(this))
                    .Via(Bootstrap_->GetJobInvoker()));
            allocation->SubscribeAllocationFinished(
                BIND_NO_PROPAGATE(&TJobController::OnAllocationFinished, MakeStrong(this))
                    .Via(Bootstrap_->GetJobInvoker()));

            allocation->SubscribeJobSettled(
                BIND_NO_PROPAGATE(&TJobController::OnJobSettled, MakeStrong(this))
                    .Via(Bootstrap_->GetJobInvoker()));
            allocation->SubscribeJobPrepared(
                BIND_NO_PROPAGATE(&TJobController::OnJobPrepared, MakeStrong(this))
                    .Via(Bootstrap_->GetJobInvoker()));
            allocation->SubscribeJobFinished(
                BIND_NO_PROPAGATE(&TJobController::OnJobFinished, MakeStrong(this))
                    .Via(Bootstrap_->GetJobInvoker()));

            EmplaceOrCrash(IdToAllocations_, allocationId, allocation);

            allocation->Start();
        }
    }

    void OnAllocationPrepared(TAllocationPtr allocation, TDuration waitingForResourcesTimeout)
    {
        YT_ASSERT_THREAD_AFFINITY(JobThread);

        TDelayedExecutor::Submit(
            BIND(&TJobController::OnWaitingAllocationTimeout, MakeWeak(this), MakeWeak(allocation), waitingForResourcesTimeout),
            waitingForResourcesTimeout,
            Bootstrap_->GetJobInvoker());

        AllocationsWaitingForResources_.push_back(std::move(allocation));

        ScheduleStartAllocations();
    }

    void OnJobSettled(TJobPtr job)
    {
        YT_ASSERT_THREAD_AFFINITY(JobThread);

        TForbidContextSwitchGuard guard;

        {
            auto guard = WriterGuard(JobsLock_);
            EmplaceOrCrash(IdToJob_, job->GetId(), job);
            EmplaceOrCrash(OperationIdToJobs_[job->GetOperationId()], job);
        }

        job->GetCleanupFinishedEvent()
            .Subscribe(BIND_NO_PROPAGATE([this, this_ = MakeStrong(this), weakJob = MakeWeak(job)] (const TError& result) {
                YT_TLOG_FATAL_IF(!result.IsOK(), "Cleanup finish failed")
                    .With(result);
                if (auto strongJob = weakJob.Lock()) {
                    OnJobCleanupFinished(strongJob);
                }
            })
                .Via(Bootstrap_->GetJobInvoker()));

    }

    void OnProfiling()
    {
        YT_ASSERT_THREAD_AFFINITY(JobThread);

        TForbidContextSwitchGuard guard;

        static const std::string tmpfsSizeSensorName = "/user_job/tmpfs_size/sum";
        static const std::string jobProxyMaxMemorySensorName = "/job_proxy/max_memory/sum";
        static const std::string userJobMaxMemorySensorName = "/user_job/max_memory/sum";

        JobCountBuffer_->Update([this] (ISensorWriter* writer) {
            TWithTagGuard tagGuard(writer, "origin", FormatEnum(EJobOrigin::Scheduler));

            writer->AddGauge("/active_job_count", std::size(IdToJob_));
            writer->AddGauge("/allocation_count", std::size(IdToAllocations_));
            writer->AddGauge("/waiting_allocation_count", std::size(AllocationsWaitingForResources_));

            int runningJobCount = 0;
            for (const auto& [_, allocation] : IdToAllocations_) {
                if (const auto& job = allocation->GetJob(); job && job->GetState() == EJobState::Running) {
                    ++runningJobCount;
                }
            }
            writer->AddGauge("/running_job_count", runningJobCount);
        });

        const auto& gpuManager = Bootstrap_->GetExecNodeBootstrap()->GetGpuManager();
        GpuUtilizationBuffer_->Update([gpuManager] (ISensorWriter* writer) {
            for (const auto& [index, gpuInfo] : gpuManager->GetGpuInfoMap()) {
                TWithTagGuard tagGuard(writer);
                tagGuard.AddTag("gpu_name", gpuInfo.Name);
                tagGuard.AddTag("device_number", ToString(index));
                ProfileGpuInfo(writer, gpuInfo);
            }
        });

        i64 totalJobProxyMaxMemory = 0;
        i64 totalUserJobMaxMemory = 0;
        i64 tmpfsLimit = 0;
        i64 tmpfsUsage = 0;

        THashMap<std::string, i64> userToRpcProxyCount;

        for (const auto& [_, allocation] : IdToAllocations_) {
            const auto& job = allocation->GetJob();
            if (!job || job->GetState() != EJobState::Running || job->GetPhase() != EJobPhase::Running) {
                continue;
            }

            if (!job->HasUserJobSpec()) {
                continue;
            }

            for (const auto& tmpfsVolume : job->GetTmpfsVolumeSpecs()) {
                tmpfsLimit += tmpfsVolume.Size;
            }

            userToRpcProxyCount[job->GetAuthenticatedUser()] += job->HasRpcProxyInJobProxy();

            auto statisticsYson = job->GetStatistics();
            if (!statisticsYson) {
                continue;
            }

            if (auto jobProxyMaxMemory = TryGetInt64(statisticsYson.AsStringBuf(), jobProxyMaxMemorySensorName)) {
                totalJobProxyMaxMemory += *jobProxyMaxMemory;
            }

            if (auto tmpfsSizeSum = TryGetInt64(statisticsYson.AsStringBuf(), tmpfsSizeSensorName)) {
                tmpfsUsage += *tmpfsSizeSum;
            }

            if (auto userJobMaxMemory = TryGetInt64(statisticsYson.AsStringBuf(), userJobMaxMemorySensorName)) {
                totalUserJobMaxMemory += *userJobMaxMemory;
            }
        }

        RpcProxyInJobProxyCountBuffer_->Update([&userToRpcProxyCount] (ISensorWriter* writer) {
            for (const auto& [user, count] : userToRpcProxyCount) {
                TWithTagGuard tagGuard(writer, "user", user);
                writer->AddGauge("/rpc_proxy_in_job_proxy_count", count);
            }
        });

        TmpfsUsageGauge_.Update(tmpfsUsage);
        TmpfsLimitGauge_.Update(tmpfsLimit);

        JobProxyMaxMemoryGauge_.Update(totalJobProxyMaxMemory);
        UserJobMaxMemoryGauge_.Update(totalUserJobMaxMemory);
    }

    TCounter* GetJobFinalStateCounter(EJobState state)
    {
        YT_ASSERT_THREAD_AFFINITY(JobThread);

        auto it = JobFinalStateCounters_.find(state);
        if (it == JobFinalStateCounters_.end()) {
            auto counter = Profiler_
                .WithTag("state", FormatEnum(state))
                .WithTag("origin", FormatEnum(EJobOrigin::Scheduler))
                .Counter("/job_final_state");

            it = JobFinalStateCounters_.emplace(state, counter).first;
        }

        return &it->second;
    }

    void ReplaceCpuWithVCpu(TNodeResources& resources) const
    {
        YT_ASSERT_THREAD_AFFINITY(JobThread);

        resources.set_cpu(static_cast<double>(NVectorHdrf::TCpuResource(resources.cpu() * LastHeartbeatCpuToVCpuFactor_)));
        resources.clear_vcpu();
    }

    void OnResourceUsageOverdraftOccurred(TResourceHolderPtr resourceHolder)
    {
        YT_ASSERT_THREAD_AFFINITY(JobThread);

        TForbidContextSwitchGuard guard;

        TAllocationPtr currentAllocation;
        TAllocationId currentAllocationId;

        if (auto resourceOwner = resourceHolder->GetOwner()) {
            currentAllocation = DynamicPointerCast<TAllocation>(std::move(resourceOwner));
            if (currentAllocation) {
                currentAllocationId = currentAllocation->GetId();

                YT_TLOG_INFO("Handling resource usage overdraft caused by allocation resource usage update")
                    .With("AllocationId", currentAllocationId);
            } else {
                YT_TLOG_INFO("Resource usage overdraft happened for the resource holder with no allocation")
                    .With("ResourceHolderId", resourceHolder->GetId());
            }
        } else {
            // It is a rare situation. For example:
            // 1) JP sends OnResourcesUpdated
            // 2) Concurrenty node aborts job
            // 3) Allocation evicts job and JP is killed
            // 4) Node receives OnResourcesUpdated and overdraft occured.

            // It looks dangerous to just ignore this overdraft, so we abort some other job.

            YT_TLOG_INFO("Resources overdraft happened for the resource holder with no owner")
                .With("ResourceHolderId", resourceHolder->GetId());
        }

        if (currentAllocation && currentAllocation->IsResourceUsageOverdraftOccurred()) {
            currentAllocation->Abort(TError(
                NExecNode::EErrorCode::ResourceOverdraft,
                "Resource usage overdraft occurred")
                // GetResourceUsage can be updated again, but it is pretty rare situation.
                .With("resource_usage", currentAllocation->GetResourceUsage()));
        } else {
            bool foundJobToAbort = false;
            for (const auto& [_, allocation] : IdToAllocations_) {
                if (const auto& job = allocation->GetJob();
                    job && job->GetState() == EJobState::Running && allocation->IsResourceUsageOverdraftOccurred())
                {
                    allocation->Abort(TError(
                        NExecNode::EErrorCode::ResourceOverdraft,
                        "Some other allocation with guarantee overdraft total node resource usage")
                        .With("resource_usage", job->GetResourceUsage())
                        .With("other_allocation_id", currentAllocationId));
                    foundJobToAbort = true;
                    break;
                }
            }

            if (!foundJobToAbort) {
                YT_TLOG_WARNING("Resource overdraft occured, but no allocation with resource overdraft found")
                    .With("CurrentResourceHolderId", resourceHolder->GetId());
            }
        }
    }

    void OnResourceReleased()
    {
        YT_ASSERT_THREAD_AFFINITY(JobThread);

        ScheduleStartAllocations();
    }

    void DoPrepareAgentHeartbeatRequest(
        const TControllerAgentConnectorPool::TControllerAgentConnector::TReqHeartbeatPtr& request,
        const TAgentHeartbeatContextPtr& context)
    {
        YT_ASSERT_THREAD_AFFINITY(JobThread);

        TForbidContextSwitchGuard guard;

        const auto& agentDescriptor = context->ControllerAgentConnector->GetDescriptor();

        auto Logger = NExecNode::Logger().WithTag("ControllerAgentDescriptor", agentDescriptor);

        ToProto(request->mutable_controller_agent_incarnation_id(), agentDescriptor.IncarnationId);

        auto tryFillJobStatistics = [&] (
            const TJobPtr& job,
            TNonNullPtr<NControllerAgent::NProto::TJobStatus> status,
            bool throttleStatistics)
        {
            auto statistics = job->GetStatisticsForHeartbeat(context->JobStatisticsWireFlags);
            auto hasJobStatistics = static_cast<bool>(statistics);
            if (!hasJobStatistics) {
                if (const auto& timeStatistics = job->GetTimeStatistics(); !timeStatistics.IsEmpty()) {
                    TStatistics timeStatisticsToSend;
                    timeStatisticsToSend.SetTimestamp(TInstant::Now());

                    timeStatistics.AddSamplesTo(&timeStatisticsToSend);

                    statistics = Any(context->JobStatisticsWireFlags & EJobStatisticsWireFlags::Compact)
                        ? SerializeCompactStatistics(timeStatisticsToSend)
                        : NYson::ConvertToYsonString(timeStatisticsToSend);
                }
            }

            if (!statistics) {
                return false;
            }
            if (throttleStatistics && !context->StatisticsThrottler->TryAcquire(statistics.AsStringBuf().size())) {
                return false;
            }

            if (hasJobStatistics) {
                job->FillStatisticsForHeartbeat(status, context->JobStatisticsWireFlags);
            } else {
                EncodeJobStatisticsForHeartbeat(
                    status,
                    statistics,
                    context->JobStatisticsWireFlags,
                    /*inputDataStatisticsOmitted*/ false,
                    /*outputDataStatisticsOmittedCount*/ 0);
            }
            return true;
        };

        auto addAllocationInfoToHeartbeatRequest = [&] (const TAllocationPtr& allocation) {
            YT_TLOG_DEBUG("Add allocation to controller agent heartbeat")
                .With("AllocationId", allocation->GetId())
                .With("OperationId", allocation->GetOperationId());
            ToProto(request->add_allocations()->mutable_allocation_id(), allocation->GetId());
        };

        std::vector<TJobPtr> runningJobs;
        runningJobs.reserve(std::size(IdToAllocations_));

        i64 finishedJobsStatisticsSize = 0;

        auto sendFinishedJob = [&] (const TJobPtr& job) {
            YT_TLOG_DEBUG("Adding finished job info to controller agent heartbeat")
                .With("JobId", job->GetId())
                .With("JobState", job->GetState())
                .With("OperationId", job->GetOperationId());

            auto* jobStatus = request->add_jobs();
            FillJobStatus(jobStatus, job);

            *jobStatus->mutable_result() = job->GetResult();

            job->ResetStatisticsLastSendTime();

            if (tryFillJobStatistics(job, GetPtr(*jobStatus), /*throttleStatistics*/ false)) {
                finishedJobsStatisticsSize += jobStatus->statistics().size();
            }
        };

        request->mutable_jobs()->Reserve(std::ssize(IdToAllocations_) + std::size(context->JobsToForcefullySend));

        std::vector<TJobPtr> agentMismatchJobs;

        auto jobsToForcefullySend = context->JobsToForcefullySend;

        int confirmedJobCount = 0;

        for (const auto& [_, job] : IdToJob_) {
            const auto& jobAgentDescriptor = job->GetControllerAgentDescriptor();

            bool jobConfirmationRequested = jobsToForcefullySend.erase(job);

            if (!jobAgentDescriptor) {
                YT_TLOG_DEBUG("Skipping heartbeat for job since old agent incarnation is outdated and new incarnation is not received yet")
                    .With("JobId", job->GetId())
                    .With("OperationId", job->GetOperationId());
                if (jobConfirmationRequested) {
                    agentMismatchJobs.push_back(job);
                }
                continue;
            }

            if (jobAgentDescriptor != agentDescriptor) {
                if (jobConfirmationRequested) {
                    YT_TLOG_DEBUG("Skip job confirmation since job is managed by another controller agent")
                        .With("JobId", job->GetId())
                        .With("JobAgentDescriptor", jobAgentDescriptor);
                    agentMismatchJobs.push_back(job);
                }
                continue;
            }

            if (job->GetStored()) {
                YT_VERIFY(job->IsFinished());
                bool shouldResend = job->ShouldResend(context->JobStalenessDelay);
                if (!jobConfirmationRequested && !shouldResend) {
                    continue;
                }

                {
                    auto* storedJob = request->add_stored_jobs();
                    ToProto(storedJob->mutable_job_id(), job->GetId());
                    ToProto(storedJob->mutable_operation_id(), job->GetOperationId());
                }

                YT_TLOG_DEBUG("Confirming job")
                    .With("JobId", job->GetId())
                    .With("OperationId", job->GetOperationId())
                    .With("State", job->GetState())
                    .With("Reason", shouldResend ? "resend" : "confirmation");

                if (!context->ResendFullJobInfo && !jobConfirmationRequested) {
                    continue;
                }
            }

            switch (job->GetState()) {
                case EJobState::Waiting:
                case EJobState::Running:
                    runningJobs.push_back(job);
                    break;
                case EJobState::Aborted:
                case EJobState::Failed:
                case EJobState::Completed:
                    sendFinishedJob(job);
                    break;
                default:
                    break;
            }
        }

        for (const auto& [_, allocation] : IdToAllocations_) {
            if (allocation->GetControllerAgentDescriptor() == agentDescriptor) {
                addAllocationInfoToHeartbeatRequest(allocation);
            }
        }

        if (!std::empty(agentMismatchJobs)) {
            constexpr int maxJobCountToLog = 5;

            TCompactVector<TJobId, maxJobCountToLog> nonSentJobs;
            nonSentJobs.reserve(maxJobCountToLog);
            for (const auto& job : agentMismatchJobs) {
                if (std::ssize(nonSentJobs) >= maxJobCountToLog) {
                    break;
                }
                nonSentJobs.push_back(job->GetId());
            }

            YT_TLOG_DEBUG("Some jobs not reported in controller agent heartbeat because of agent mismatch")
                .With("TotalUnreportedJobCount", std::size(agentMismatchJobs))
                .With("JobSample", nonSentJobs);
        }

        if (!std::empty(jobsToForcefullySend)) {
            for (const auto& job : jobsToForcefullySend) {
                YT_TLOG_DEBUG("Forcefully adding removed job info to controller agent heartbeat")
                    .With("JobId", job->GetId())
                    .With("JobState", job->GetState())
                    .With("OperationId", job->GetOperationId());

                sendFinishedJob(job);
            }
        }

        // In case of statistics size throttling we want to report older jobs first to ensure
        // that all jobs will sent statistics eventually.
        std::sort(
            runningJobs.begin(),
            runningJobs.end(),
            [] (const auto& lhs, const auto& rhs) noexcept {
                return lhs->GetStatisticsLastSendTime() < rhs->GetStatisticsLastSendTime();
            });

        const auto now = TInstant::Now();
        int consideredRunningJobCount = 0;
        int reportedRunningJobCount = 0;
        i64 runningJobsStatisticsSize = 0;

        for (const auto& job : runningJobs) {
            YT_TLOG_DEBUG("Adding running job info to controller agent heartbeat")
                .With("JobId", job->GetId())
                .With("OperationId", job->GetOperationId());

            auto* jobStatus = request->add_jobs();

            FillJobStatus(jobStatus, job);

            if (now - job->GetStatisticsLastSendTime() < context->RunningJobStatisticsSendingBackoff) {
                continue;
            }

            ++consideredRunningJobCount;

            if (tryFillJobStatistics(job, GetPtr(*jobStatus), /*throttleStatistics*/ true)) {
                ++reportedRunningJobCount;

                job->ResetStatisticsLastSendTime();
                runningJobsStatisticsSize += jobStatus->statistics().size();
            }
        }

        request->set_confirmed_job_count(confirmedJobCount);
        if (!std::empty(context->UnconfirmedJobIds)) {
            ToProto(request->mutable_unconfirmed_job_ids(), context->UnconfirmedJobIds);
        }

        YT_TLOG_DEBUG("Job statistics for agent prepared")
            .With("RunningJobsStatisticsSize", runningJobsStatisticsSize)
            .With("FinishedJobsStatisticsSize", finishedJobsStatisticsSize)
            .With("RunningJobCount", std::size(runningJobs))
            .With("SkippedJobCountDueToBackoff", std::ssize(runningJobs) - consideredRunningJobCount)
            .With("SkippedJobCountDueToStatisticsSizeThrottling", consideredRunningJobCount - reportedRunningJobCount);
    }

    void DoProcessAgentHeartbeatResponse(
        const TControllerAgentConnectorPool::TControllerAgentConnector::TRspHeartbeatPtr& response,
        const TAgentHeartbeatContextPtr& context)
    {
        YT_ASSERT_THREAD_AFFINITY(JobThread);

        const auto& agentDescriptor = context->ControllerAgentConnector->GetDescriptor();

        auto Logger = NExecNode::Logger().WithTag("ControllerAgentDescriptor", agentDescriptor);

        for (const auto& protoJobToStore : response->jobs_to_store()) {
            auto jobToStore = FromProto<NControllerAgent::TJobToStore>(protoJobToStore);

            auto job = FindJob(jobToStore.JobId);

            if (!job) {
                YT_TLOG_DEBUG("Controller agent requested to store non-existent job; ignore")
                    .With("JobId", jobToStore.JobId);

                continue;
            }

            YT_TLOG_DEBUG("Controller agent requested to store job")
                .With("JobId", jobToStore.JobId);

            YT_VERIFY(job->IsFinished());
            job->SetStored();
        }

        {
            std::vector<TJobId> jobIdsToConfirm;
            jobIdsToConfirm.reserve(response->jobs_to_confirm_size());
            for (const auto& protoJobToConfirm : response->jobs_to_confirm()) {
                auto jobToConfirm = FromProto<NControllerAgent::TJobToConfirm>(protoJobToConfirm);

                YT_TLOG_DEBUG("Controller agent requested to confirm job")
                    .With("JobId", jobToConfirm.JobId);

                if (auto job = FindJob(jobToConfirm.JobId)) {
                    if (job->GetControllerAgentDescriptor() != agentDescriptor) {
                        UpdateJobControllerAgent(job, agentDescriptor);
                    }
                }

                jobIdsToConfirm.push_back(jobToConfirm.JobId);
            }

            ConfirmJobs(jobIdsToConfirm, context->ControllerAgentConnector);
        }

        for (const auto& protoJobToInterrupt : response->jobs_to_interrupt()) {
            auto jobId = FromProto<TJobId>(protoJobToInterrupt.job_id());
            auto interruptionReason = FromProto<EInterruptionReason>(protoJobToInterrupt.reason());
            auto timeout = FromProto<TDuration>(protoJobToInterrupt.timeout());

            if (auto job = FindJob(jobId)) {
                YT_TLOG_DEBUG("Controller agent requested to interrupt job")
                    .With("JobId", jobId)
                    .With("InterruptionReason", interruptionReason);

                DoInterruptJob(
                    job,
                    interruptionReason,
                    timeout);
            } else {
                YT_TLOG_WARNING("Controller agent requested to interrupt a non-existent job")
                    .With("JobId", jobId);
            }
        }

        for (const auto& protoJobToAbort : response->jobs_to_abort()) {
            auto jobToAbort = FromProto<NControllerAgent::TJobToAbort>(protoJobToAbort);

            if (auto job = FindJob(jobToAbort.JobId)) {
                YT_TLOG_DEBUG("Controller agent requested to abort job")
                    .With("JobId", jobToAbort.JobId)
                    .With("RequestNewJobs", jobToAbort.RequestNewJob);

                AbortJob(job, jobToAbort.AbortReason, jobToAbort.Graceful, jobToAbort.RequestNewJob);
            } else {
                YT_TLOG_WARNING("Controller agent requested to abort a non-existent job")
                    .With("JobId", jobToAbort.JobId)
                    .With("AbortReason", jobToAbort.AbortReason);
            }
        }

        for (const auto& protoJobToRemove : response->jobs_to_remove()) {
            auto jobToRemove = FromProto<TJobToRelease>(protoJobToRemove);
            auto jobId = jobToRemove.JobId;

            if (auto job = FindJob(jobId)) {
                YT_TLOG_DEBUG("Controller agent requested to remove job")
                    .With("JobId", jobId)
                    .With("ReleaseFlags", jobToRemove.ReleaseFlags);

                if (job->IsFinished()) {
                    RemoveJob(job, jobToRemove.ReleaseFlags);
                } else {
                    YT_TLOG_DEBUG("Requested to remove running job; aborting job")
                        .With("JobId", jobId)
                        .With("JobState", job->GetState());
                    AbortJob(job, EAbortReason::JobRemovedByControllerAgent, /*graceful*/ false, /*requestNewJob*/ false);
                    RemoveJob(job, jobToRemove.ReleaseFlags);
                }
            } else {
                YT_TLOG_WARNING("Controller agent requested to remove a non-existent job")
                    .With("JobId", jobId);
            }
        }

        for (auto protoOperationId : response->unknown_operation_ids()) {
            auto operationId = NYT::FromProto<TOperationId>(protoOperationId);

            YT_TLOG_DEBUG("Operation is not handled by agent, reset it for jobs")
                .With("OperationId", operationId);

            UpdateOperationControllerAgent(operationId, {});
        }
    }

    void DoPrepareSchedulerHeartbeatRequest(
        const TSchedulerConnector::TReqHeartbeatPtr& request,
        const TSchedulerHeartbeatContextPtr& context)
    {
        YT_ASSERT_THREAD_AFFINITY(JobThread);

        TForbidContextSwitchGuard guard;

        YT_TLOG_DEBUG("Preparing scheduler heartbeat request");

        const auto& controllerAgentConnectorPool = Bootstrap_->GetExecNodeBootstrap()->GetControllerAgentConnectorPool();

        for (auto incarnationId : controllerAgentConnectorPool->GetRegisteredAgentIncarnationIds()) {
            auto* agentDescriptorProto = request->add_registered_controller_agents();
            ToProto(agentDescriptorProto->mutable_incarnation_id(), incarnationId);
        }

        const auto& jobReporter = Bootstrap_->GetExecNodeBootstrap()->GetJobReporter();
        request->set_job_reporter_write_failures_count(jobReporter->ExtractWriteFailuresCount());
        request->set_job_reporter_queue_is_too_large(jobReporter->IsQueueIsTooLarge());

        // Only for scheduler `cpu` stores `vcpu` actually.
        // In all resource limits and usages we send and get back vcpu instead of cpu.
        LastHeartbeatCpuToVCpuFactor_ = JobResourceManager_->GetCpuToVCpuFactor();
        ReplaceCpuWithVCpu(*request->mutable_resource_limits());
        ReplaceCpuWithVCpu(*request->mutable_resource_usage());

        auto* execNodeBootstrap = Bootstrap_->GetExecNodeBootstrap();
        auto slotManager = execNodeBootstrap->GetSlotManager();

        THashSet<TOperationId> operationIdsToRequestInfo;

        for (const auto& [_, allocation] : IdToAllocations_) {
            YT_TLOG_DEBUG("Adding allocation info to scheduler heartbeat")
                .With("AllocationId", allocation->GetId())
                .With("AllocationState", allocation->GetState())
                .With("OperationId", allocation->GetOperationId());

            auto* allocationStatus = request->add_allocations();
            FillStatus(allocationStatus, allocation);
            // TODO(pogorelov): Move it to FillStatus.
            {
                auto& resourceUsage = *allocationStatus->mutable_resource_usage();
                resourceUsage = ToNodeResources(allocation->GetResourceUsage(/*excludeReleasing*/ true));
                ReplaceCpuWithVCpu(resourceUsage);
            }
        }

        for (const auto& [_, job] : IdToJob_) {
            if (!job->GetControllerAgentDescriptor()) {
                if (job->GetControllerAgentResetTime() + context->RequestNewAgentDelay < TInstant::Now()) {
                    YT_TLOG_DEBUG("Requesting new agent for job and reset agent for it")
                        .With("JobId", job->GetId())
                        .With("OperationId", job->GetOperationId())
                        .With("JobState", job->GetState())
                        .With("ControllerAgentResetTime", job->GetControllerAgentResetTime())
                        .With("Delay", context->RequestNewAgentDelay);

                    // NB(pogorelov): We need to reset agent for job here, to prevent backpressure when scheduler overloaded.
                    job->UpdateControllerAgentDescriptor({});

                    operationIdsToRequestInfo.insert(job->GetOperationId());
                } else {
                    YT_TLOG_DEBUG("Job is orphaned but request new agent delay is not expired; skip requesting new agent")
                        .With("JobId", job->GetId())
                        .With("OperationId", job->GetOperationId())
                        .With("JobState", job->GetState())
                        .With("ControllerAgentResetTime", job->GetControllerAgentResetTime())
                        .With("Delay", context->RequestNewAgentDelay);
                }
            }
        }

        for (const auto& allocation : context->FinishedAllocations) {
            YT_TLOG_DEBUG("Forcefully adding allocation to scheduler heartbeat")
                .With("AllocationId", allocation->GetId())
                .With("OperationId", allocation->GetOperationId());

            YT_VERIFY(allocation->GetState() == EAllocationState::Finished);

            auto* allocationStatus = request->add_allocations();
            FillStatus(allocationStatus, allocation);
        }

        if (!empty(operationIdsToRequestInfo)) {
            YT_TLOG_DEBUG("Adding operation info requests for stored jobs")
                .With("Count", std::size(operationIdsToRequestInfo));

            ToProto(request->mutable_operations_ids_to_request_info(), operationIdsToRequestInfo);
        }

        YT_TLOG_DEBUG("Scheduler heartbeat request prepared");
    }

    void DoProcessSchedulerHeartbeatResponse(
        const TSchedulerConnector::TRspHeartbeatPtr& response,
        const TSchedulerHeartbeatContextPtr& context)
    {
        YT_ASSERT_THREAD_AFFINITY(JobThread);

        if (response->registered_controller_agents_sent()) {
            THashSet<TControllerAgentDescriptor> receivedRegisteredAgents;
            receivedRegisteredAgents.reserve(response->registered_controller_agents_size());
            for (const auto& protoAgentDescriptor : response->registered_controller_agents()) {
                auto descriptorOrError = TryParseControllerAgentDescriptor(
                    protoAgentDescriptor,
                    Bootstrap_->GetNetworks());
                YT_TLOG_FATAL_IF(!descriptorOrError.IsOK(), "Failed to parse registered controller agent descriptor")
                    .With(descriptorOrError);

                EmplaceOrCrash(receivedRegisteredAgents, std::move(descriptorOrError.Value()));
            }

            const auto& controllerAgentConnectorPool = Bootstrap_->GetExecNodeBootstrap()->GetControllerAgentConnectorPool();
            controllerAgentConnectorPool->OnRegisteredAgentSetReceived(std::move(receivedRegisteredAgents));
        }

        for (const auto& protoAllocationToAbort : response->allocations_to_abort()) {
            auto allocationToAbort = ParseAllocationToAbort(protoAllocationToAbort);

            if (const auto& allocation = FindAllocation(allocationToAbort.AllocationId)) {
                YT_TLOG_INFO("Scheduler requested to abort allocation")
                    .With("AllocationId", allocationToAbort.AllocationId);

                AbortAllocation(allocation, allocationToAbort);
            } else {
                YT_TLOG_WARNING("Scheduler requested to abort a non-existent allocation")
                    .With("AllocationId", allocationToAbort.AllocationId)
                    .With("AbortReason", allocationToAbort.AbortReason);
            }
        }

        for (const auto& protoOperationInfo : response->operation_infos()) {
            auto operationId = FromProto<TOperationId>(protoOperationInfo.operation_id());
            if (!protoOperationInfo.running()) {
                HandleJobsOfNonRunningOperation(operationId);
                continue;
            }

            if (!protoOperationInfo.has_controller_agent_descriptor()) {
                continue;
            }

            auto incarnationId = FromProto<NScheduler::TIncarnationId>(
                protoOperationInfo.controller_agent_descriptor().incarnation_id());

            const auto& controllerAgentConnectorPool = Bootstrap_->GetExecNodeBootstrap()->GetControllerAgentConnectorPool();
            auto descriptor = controllerAgentConnectorPool->FindDescriptorByIncarnationId(incarnationId);
            if (!descriptor) {
                if (controllerAgentConnectorPool->GetEpoch() == context->Epoch) {
                    YT_VERIFY(descriptor);
                } else {
                    continue;
                }
            }

            UpdateOperationControllerAgent(operationId, std::move(*descriptor));
        }

        for (const auto& allocationToPreempt : response->allocations_to_preempt()) {
            auto timeout = FromProto<TDuration>(allocationToPreempt.timeout());
            auto allocationId = FromProto<TAllocationId>(allocationToPreempt.allocation_id());

            if (auto allocation = FindAllocation(allocationId)) {
                YT_TLOG_INFO("Scheduler requested to preempt allocation")
                    .With("AllocationId", allocationId);

                std::string preemptionReason;
                if (allocationToPreempt.has_preemption_reason()) {
                    preemptionReason = allocationToPreempt.preemption_reason();
                }

                std::optional<NScheduler::TPreemptedFor> preemptedFor;
                if (allocationToPreempt.has_preempted_for()) {
                    preemptedFor = FromProto<NScheduler::TPreemptedFor>(allocationToPreempt.preempted_for());
                }

                allocation->Preempt(
                    timeout,
                    preemptionReason,
                    preemptedFor);
            } else {
                YT_TLOG_INFO("Scheduler requested to preempt a non-existent allocation")
                    .With("AllocationId", allocationId);
            }
        }

        {
            auto minSpareResources = FromProto<NScheduler::TJobResources>(response->min_spare_resources());

            const auto& schedulerConnector = Bootstrap_->GetExecNodeBootstrap()->GetSchedulerConnector();
            schedulerConnector->SetMinSpareResources(minSpareResources);
        }

        YT_VERIFY(response->Attachments().empty());

        std::vector<TAllocationStartInfo> allocationStartInfos;
        allocationStartInfos.reserve(response->allocations_to_start_size());
        for (const auto& startInfo : response->allocations_to_start()) {
            allocationStartInfos.push_back(startInfo);

            // We get vcpu here. Need to replace it with real cpu back.
            auto& resourceLimits = *allocationStartInfos.back().mutable_resource_limits();
            resourceLimits.set_vcpu(resourceLimits.cpu());
            resourceLimits.set_cpu(static_cast<double>(NVectorHdrf::TCpuResource(resourceLimits.cpu() / LastHeartbeatCpuToVCpuFactor_)));

            // NB: to avoid rounding errors we skip recalculating of vcpu if cpu_to_vcpu_factor is not changed.
            auto actualCpuToVCpuFactor = JobResourceManager_->GetCpuToVCpuFactor();
            if (actualCpuToVCpuFactor != LastHeartbeatCpuToVCpuFactor_) {
                resourceLimits.set_vcpu(static_cast<double>(NVectorHdrf::TCpuResource(resourceLimits.cpu() * actualCpuToVCpuFactor)));
            }
        }

        if (response->has_operations_archive_version()) {
            OperationsArchiveVersion_ = response->operations_archive_version();
        }

        CreateAndStartAllocations(std::move(allocationStartInfos), context);
    }

    void StartWaitingAllocations()
    {
        YT_ASSERT_THREAD_AFFINITY(JobThread);

        auto resourceAcquiringContext = JobResourceManager_->GetResourceAcquiringContext();

        StartAllocationsScheduled_ = false;

        auto allocationsToStart = std::move(AllocationsWaitingForResources_);

        if (AreJobsDisabled()) {
            for (const auto& allocation : allocationsToStart) {
                allocation->Abort(MakeJobsDisabledError());
            }

            return;
        }

        for (auto& allocation : allocationsToStart) {
            auto allocationId = allocation->GetId();
            if (!IdToAllocations_.contains(allocationId) || allocation->GetState() != EAllocationState::Waiting) {
                YT_TLOG_DEBUG("No such allocation, it seems to be aborted")
                    .With("AllocationId", allocationId);
                continue;
            }

            YT_TLOG_DEBUG("Trying to start allocation")
                .With("AllocationId", allocationId);

            try {
                if (!resourceAcquiringContext.TryAcquireResourcesFor(allocation->GetResourceHolder())) {
                    YT_TLOG_DEBUG("Allocation was not started")
                        .With("AllocationId", allocationId);
                    AllocationsWaitingForResources_.push_back(std::move(allocation));
                } else {
                    YT_TLOG_DEBUG("Allocation started")
                        .With("AllocationId", allocationId);
                    allocation->OnResourcesAcquired();
                }
            } catch (const std::exception& ex) {
                allocation->Abort(TError("Failed to acquire resources for job")
                    .With(ex));
            } catch (...) {
                YT_TLOG_FATAL("Unexpected exception during starting allocations")
                    .With("CurrentAllocationId", allocationId);
            }
        }
    }

    void OnJobCleanupFinished(const TJobPtr& job)
    {
        YT_ASSERT_THREAD_AFFINITY(JobThread);

        YT_VERIFY(job->GetPhase() == EJobPhase::Finished);
        if (JobsWaitingForCleanup_.erase(job)) {
            JobCompletelyRemoved_.Fire(job->GetId());

            YT_TLOG_DEBUG("Job cleanup finished")
                .With("JobId", job->GetId());
        }
    }

    void UnregisterJob(const TJobPtr& job)
    {
        YT_ASSERT_THREAD_AFFINITY(JobThread);

        auto operationId = job->GetOperationId();

        auto guard = WriterGuard(JobsLock_);

        EraseOrCrash(IdToJob_, job->GetId());

        auto& jobIds = GetOrCrash(OperationIdToJobs_, operationId);
        EraseOrCrash(jobIds, job);
        if (std::empty(jobIds)) {
            EraseOrCrash(OperationIdToJobs_, operationId);
        }
    }

    void OnWaitingAllocationTimeout(const TWeakPtr<TAllocation>& weakAllocation, TDuration waitingForResourcesTimeout)
    {
        YT_ASSERT_THREAD_AFFINITY(JobThread);

        auto allocation = weakAllocation.Lock();
        if (!allocation) {
            return;
        }

        if (allocation->GetState() == EAllocationState::Waiting) {
            // TODO(pogorelov): Rename error code.
            allocation->Abort(TError(NExecNode::EErrorCode::WaitingJobTimeout, "Allocation waiting for resources has timed out")
                .With("timeout", waitingForResourcesTimeout));
        }
    }

    void AbortAllocation(const TAllocationPtr& allocation, const NScheduler::TAllocationToAbort& abortAttributes)
    {
        YT_ASSERT_THREAD_AFFINITY(JobThread);

        // COMPAT(pogorelov): Older schedulers omit the reason for an unknown allocation.
        auto error = TError(NExecNode::EErrorCode::AbortByScheduler, "Job aborted by scheduler")
            .With("abort_reason", abortAttributes.AbortReason.value_or(EAbortReason::JobNotKnown));

        allocation->Abort(std::move(error));
    }

    void AbortJob(const TJobPtr& job, EAbortReason abortReason, bool graceful, bool requestNewJob)
    {
        YT_ASSERT_THREAD_AFFINITY(JobThread);

        if (const auto& allocation = job->GetAllocation();
            !allocation || allocation->IsFinished())
        {
            auto Logger = NExecNode::Logger().WithTag("JobId", job->GetId());
            if (allocation) {
                Logger.AddTag("AllocationId", allocation->GetId());
            }

            YT_TLOG_INFO("Job abortion skipped since it is not settled in running allocation");
            return;
        }

        YT_TLOG_INFO("Aborting job")
            .With("JobId", job->GetId())
            .With("AbortReason", abortReason);

        auto error = TError(NExecNode::EErrorCode::AbortByControllerAgent, "Job aborted by controller agent")
            .With("abort_reason", abortReason)
            .With("graceful_abort", graceful);

        DoAbortJob(job, std::move(error), graceful, requestNewJob);
    }

    void DoAbortJob(const TJobPtr& job, TError abortionError, bool graceful, bool requestNewJob)
    {
        YT_ASSERT_THREAD_AFFINITY(JobThread);

        YT_VERIFY(job->GetAllocation());

        job->GetAllocation()->AbortJob(std::move(abortionError), graceful, requestNewJob);
    }

    void DoInterruptJob(const TJobPtr& job, EInterruptionReason interruptionReason, TDuration interruptionTimeout)
    {
        YT_ASSERT_THREAD_AFFINITY(JobThread);

        if (const auto& allocation = job->GetAllocation();
            !allocation || allocation->IsFinished())
        {
            auto Logger = NExecNode::Logger().WithTag("JobId", job->GetId());
            if (allocation) {
                Logger.AddTag("AllocationId", allocation->GetId());
            }

            YT_TLOG_INFO("Job interruption skipped since it is not settled in running allocation");
            return;
        }

        job->GetAllocation()->InterruptJob(interruptionReason, interruptionTimeout);
    }

    void RemoveJob(
        const TJobPtr& job,
        const NControllerAgent::TReleaseJobFlags& releaseFlags)
    {
        YT_ASSERT_THREAD_AFFINITY(JobThread);
        YT_VERIFY(job->GetPhase() >= EJobPhase::FinalizingJobProxy);

        job->SetStored();

        auto jobId = job->GetId();

        YT_TLOG_DEBUG_IF(job->GetAllocation(), "Removing job settled in allocation")
            .With("JobId", job->GetId());

        if (releaseFlags.ArchiveJobSpec) {
            YT_TLOG_INFO("Archiving job spec")
                .With("JobId", jobId);
            job->ReportSpec();
        }

        if (releaseFlags.ArchiveStderr) {
            YT_TLOG_INFO("Archiving stderr")
                .With("JobId", jobId);
            job->ReportStderr();
        } else {
            // We report zero stderr size to make dynamic tables with jobs and stderrs consistent.
            YT_TLOG_INFO("Stderr will not be archived, reporting zero stderr size")
                .With("JobId", jobId);
            job->SetStderrSize(0);
        }

        if (releaseFlags.ArchiveFailContext) {
            YT_TLOG_INFO("Archiving fail context")
                .With("JobId", jobId);
            job->ReportFailContext();
        }

        if (releaseFlags.ArchiveProfile) {
            YT_TLOG_INFO("Archiving profile")
                .With("JobId", jobId);
            job->ReportProfile();
        }

        bool shouldSave = releaseFlags.ArchiveJobSpec || releaseFlags.ArchiveStderr;
        if (shouldSave) {
            YT_TLOG_INFO("Job saved to recently finished jobs")
                .With("JobId", jobId);
            RecentlyRemovedJobMap_.emplace(jobId, TRecentlyRemovedJobRecord{job, TInstant::Now()});
        }

        if (job->GetPhase() != EJobPhase::Finished) {
            YT_TLOG_DEBUG("Job waiting for cleanup")
                .With("JobId", jobId)
                .With("JobPhase", job->GetPhase());

            EmplaceOrCrash(JobsWaitingForCleanup_, job);
        } else {
            JobCompletelyRemoved_.Fire(job->GetId());
        }

        UnregisterJob(job);

        YT_TLOG_INFO("Job removed")
            .With("JobId", job->GetId())
            .With("Save", shouldSave);
    }

    TDuration GetMemoryOverdraftTimeout() const
    {
        YT_ASSERT_THREAD_AFFINITY(JobThread);

        return GetDynamicConfig()->MemoryOverdraftTimeout;
    }

    TDuration GetCpuOverdraftTimeout() const
    {
        YT_ASSERT_THREAD_AFFINITY(JobThread);

        return GetDynamicConfig()->CpuOverdraftTimeout;
    }

    TDuration GetRecentlyRemovedJobsStoreTimeout() const
    {
        YT_ASSERT_THREAD_AFFINITY(JobThread);

        return GetDynamicConfig()->RecentlyRemovedJobsStoreTimeout;
    }

    void CleanRecentlyRemovedJobs()
    {
        YT_ASSERT_THREAD_AFFINITY(JobThread);

        auto now = TInstant::Now();

        std::vector<TJobId> jobIdsToRemove;
        for (const auto& [jobId, jobRecord] : RecentlyRemovedJobMap_) {
            if (jobRecord.RemovalTime + GetRecentlyRemovedJobsStoreTimeout() < now) {
                jobIdsToRemove.push_back(jobId);
            }
        }

        for (auto jobId : jobIdsToRemove) {
            YT_TLOG_INFO("Job is finally removed")
                .With("JobId", jobId);
            RecentlyRemovedJobMap_.erase(jobId);
        }
    }

    void OnReservedMemoryOvercommitted(i64 mappedMemory)
    {
        YT_ASSERT_THREAD_AFFINITY(JobThread);

        auto usage = JobResourceManager_->GetResourceUsage({
            NJobAgent::EResourcesState::Acquired,
            NJobAgent::EResourcesState::Releasing,
        });
        const auto limits = JobResourceManager_->GetResourceLimits(/*considerUserJobFreeMemoryWatermark*/ false);
        auto schedulerJobs = GetRunningJobsSortedByStartTime();

        while (usage.UserMemory + mappedMemory > limits.UserMemory &&
            !schedulerJobs.empty())
        {
            usage -= schedulerJobs.back()->GetResourceUsage();
            schedulerJobs.back()->Abort(TError(
                NExecNode::EErrorCode::ResourceOverdraft,
                "Mapped memory usage overdraft"));
            schedulerJobs.pop_back();
        }
    }

    void AdjustResources()
    {
        YT_ASSERT_THREAD_AFFINITY(JobThread);

        auto usage = JobResourceManager_->GetResourceUsage({
            NJobAgent::EResourcesState::Acquired,
            NJobAgent::EResourcesState::Releasing,
        });
        auto limits = JobResourceManager_->GetResourceLimits(/*considerUserJobFreeMemoryWatermark*/ false);

        bool preemptMemoryOverdraft = false;
        bool preemptCpuOverdraft = false;
        if (usage.UserMemory > limits.UserMemory) {
            if (UserMemoryOverdraftInstant_) {
                preemptMemoryOverdraft = *UserMemoryOverdraftInstant_ + GetMemoryOverdraftTimeout() <
                    TInstant::Now();
            } else {
                UserMemoryOverdraftInstant_ = TInstant::Now();
            }
        } else {
            UserMemoryOverdraftInstant_ = std::nullopt;
        }

        if (usage.Cpu > limits.Cpu) {
            if (CpuOverdraftInstant_) {
                preemptCpuOverdraft = *CpuOverdraftInstant_ + GetCpuOverdraftTimeout() <
                    TInstant::Now();
            } else {
                CpuOverdraftInstant_ = TInstant::Now();
            }
        } else {
            CpuOverdraftInstant_ = std::nullopt;
        }

        YT_TLOG_DEBUG("Resource adjustment parameters")
            .With("PreemptMemoryOverdraft", preemptMemoryOverdraft)
            .With("PreemptCpuOverdraft", preemptCpuOverdraft)
            .With("MemoryOverdraftInstant", UserMemoryOverdraftInstant_)
            .With("CpuOverdraftInstant", CpuOverdraftInstant_);

        if (preemptCpuOverdraft || preemptMemoryOverdraft) {
            auto jobs = GetRunningJobsSortedByStartTime();

            while ((preemptCpuOverdraft && usage.Cpu > limits.Cpu) ||
                (preemptMemoryOverdraft && usage.UserMemory > limits.UserMemory))
            {
                if (jobs.empty()) {
                    break;
                }

                usage -= jobs.back()->GetResourceUsage();
                jobs.back()->Abort(TError(
                    NExecNode::EErrorCode::ResourceOverdraft,
                    "Resource usage overdraft adjustment"));
                jobs.pop_back();
            }

            UserMemoryOverdraftInstant_ = std::nullopt;
            CpuOverdraftInstant_ = std::nullopt;
        }
    }

    std::vector<TJobPtr> GetRunningJobsSortedByStartTime() const
    {
        YT_ASSERT_THREAD_AFFINITY(JobThread);

        std::vector<TJobPtr> schedulerJobs;
        for (TForbidContextSwitchGuard guard; const auto& [_, job] : IdToJob_) {
            if (job->GetState() == EJobState::Running) {
                schedulerJobs.push_back(job);
            }
        }

        std::sort(schedulerJobs.begin(), schedulerJobs.end(), [] (const TJobPtr& lhs, const TJobPtr& rhs) {
            return lhs->GetStartTime() < rhs->GetStartTime();
        });

        return schedulerJobs;
    }

    void InterruptAllJobs(const TError& error)
    {
        YT_ASSERT_THREAD_AFFINITY(JobThread);

        for (const auto& job : GetJobs()) {
            try {
                YT_TLOG_DEBUG("Trying to interrupt job")
                    .With("JobId", job->GetId())
                    .With(error);
                DoInterruptJob(
                    job,
                    EInterruptionReason::JobsDisabledOnNode,
                    GetDynamicConfig()->DisabledJobsInterruptionTimeout);
            } catch (const std::exception& ex) {
                YT_TLOG_WARNING("Failed to interrupt job")
                    .With(ex);
            }
        }
    }

    void OnJobPrepared(const TJobPtr& job)
    {
        YT_ASSERT_THREAD_AFFINITY(JobThread);

        YT_VERIFY(job->IsStarted());

        const auto& artifactStatistics = job->GetArtifactStatistics();
        CacheHitArtifactsSizeCounter_.Increment(artifactStatistics.CacheHitArtifactsSize);
        CacheMissArtifactsSizeCounter_.Increment(artifactStatistics.CacheMissArtifactsSize);
        CacheBypassedArtifactsSizeCounter_.Increment(artifactStatistics.CacheBypassedArtifactsSize);
    }

    void OnJobFinished(TJobPtr job)
    {
        YT_ASSERT_THREAD_AFFINITY(JobThread);

        TForbidContextSwitchGuard guard;

        YT_TLOG_DEBUG("On job finished")
            .With("JobId", job->GetId());

        auto* jobFinalStateCounter = GetJobFinalStateCounter(job->GetState());
        jobFinalStateCounter->Increment();

        JobFinished_.Fire(job);
    }

    void UpdateJobProxyBuildInfo()
    {
        YT_ASSERT_THREAD_AFFINITY(JobThread);

        TErrorOr<TBuildInfoPtr> buildInfo;

        try {
            buildInfo = WaitFor(BIND([] {
                auto jobProxyPath = ResolveBinaryPath(JobProxyProgramName)
                    .ValueOrThrow();

                TSubprocess jobProxy(jobProxyPath);
                jobProxy.AddArguments({"--build", "--yson"});

                auto result = jobProxy.Execute();
                result.Status.ThrowOnError();

                return ConvertTo<TBuildInfoPtr>(TYsonString(result.Output));
            })
                .AsyncVia(NRpc::TDispatcher::Get()->GetHeavyInvoker())
                .Run())
                .ValueOrThrow();
        } catch (const std::exception& ex) {
            buildInfo = TError(NExecNode::EErrorCode::JobProxyUnavailable, "Failed to receive job proxy build info")
                .With(ex);
        }

        CachedJobProxyBuildInfo_.Store(buildInfo);

        JobProxyBuildInfoUpdated_.Fire(static_cast<TError>(buildInfo));
    }

    void HandleJobsOfNonRunningOperation(TOperationId operationId)
    {
        YT_ASSERT_THREAD_AFFINITY(JobThread);

        YT_TLOG_DEBUG("Removing jobs of operation")
            .With("OperationId", operationId);

        auto operationJobsIt = OperationIdToJobs_.find(operationId);
        if (operationJobsIt == std::end(OperationIdToJobs_)) {
            YT_TLOG_DEBUG("There are no operation jobs on node")
                .With("OperationId", operationId);
            return;
        }

        std::vector operationJobs(std::begin(operationJobsIt->second), std::end(operationJobsIt->second));
        for (auto job : operationJobs) {
            if (job->IsFinished()) {
                auto removeJob = [
                    jobId = job->GetId(),
                    weakJob = MakeWeak(job),
                    this_ = MakeStrong(this),
                    this
                ]
                {
                    YT_ASSERT_THREAD_AFFINITY(JobThread);

                    if (auto job = weakJob.Lock(); job && !IsJobRemoved(job)) {
                        RemoveJob(job, NControllerAgent::TReleaseJobFlags{});
                    } else {
                        YT_TLOG_DEBUG("Delayed remove skipped since job is already removed")
                            .With("JobId", jobId);
                    }
                };

                auto removalDelay = GetDynamicConfig()->UnknownOperationJobsRemovalDelay;

                YT_TLOG_DEBUG("Schedule delayed removal of job")
                    .With("JobId", job->GetId())
                    .With("Delay", removalDelay);

                TDelayedExecutor::Submit(
                    BIND(removeJob),
                    removalDelay,
                    Bootstrap_->GetJobInvoker());
            } else {
                auto error = TError("Operation %v is not running", operationId)
                    .With("abort_reason", EAbortReason::OperationFinished);
                job->Abort(std::move(error));
            }
        }
    }

    bool IsJobRemoved(const TJobPtr& job) const
    {
        YT_ASSERT_THREAD_AFFINITY(JobThread);

        return !IdToJob_.contains(job->GetId());
    }

    void UpdateOperationControllerAgent(
        TOperationId operationId,
        TControllerAgentDescriptor controllerAgentDescriptor)
    {
        YT_ASSERT_THREAD_AFFINITY(JobThread);

        auto operationJobsIt = OperationIdToJobs_.find(operationId);
        if (operationJobsIt == std::end(OperationIdToJobs_)) {
            return;
        }

        YT_TLOG_DEBUG("Updating controller agent for jobs")
            .With("OperationId", operationId)
            .With("ControllerAgentAddress", controllerAgentDescriptor.Address)
            .With("ControllerAgentIncarnationId", controllerAgentDescriptor.IncarnationId);

        auto& operationJobs = operationJobsIt->second;
        for (const auto& job : operationJobs) {
            UpdateJobControllerAgent(job, controllerAgentDescriptor);
        }
    }

    void UpdateJobControllerAgent(const TJobPtr& job, const TControllerAgentDescriptor& newDescriptor)
    {
        YT_ASSERT_THREAD_AFFINITY(JobThread);

        if (const auto& allocation = job->GetAllocation()) {
            allocation->UpdateControllerAgentDescriptor(newDescriptor);
        } else {
            job->UpdateControllerAgentDescriptor(newDescriptor);
        }
    }

    void ConfirmJobs(const std::vector<TJobId>& jobIds, TControllerAgentConnectorPtr initiator)
    {
        YT_ASSERT_THREAD_AFFINITY(JobThread);

        std::vector<TJobId> unconfirmedJobIds;
        for (auto jobId : jobIds) {
            YT_TLOG_DEBUG("Requested to confirm job")
                .With("JobId", jobId);

            if (auto job = FindJob(jobId)) {
                if (auto controllerAgentConnector = job->GetControllerAgentConnector()) {
                    controllerAgentConnector->EnqueueFinishedJob(job);
                } else {
                    YT_TLOG_DEBUG("Controller agent for job is not received yet; finished job info will be reported later")
                        .With("JobId", jobId)
                        .With("JobControllerAgentDescriptor", job->GetControllerAgentDescriptor());
                }
            } else {
                YT_TLOG_DEBUG("Job unconfirmed")
                    .With("JobId", jobId);

                unconfirmedJobIds.push_back(jobId);
            }
        }

        initiator->AddUnconfirmedJobIds(std::move(unconfirmedJobIds));

        Bootstrap_->GetExecNodeBootstrap()->GetControllerAgentConnectorPool()->SendOutOfBandHeartbeatsIfNeeded();
    }

    static void BuildJobsWaitingForCleanupInfo(
        const std::vector<std::pair<TJobId, EJobPhase>>& jobsWaitingForCleanupInfo,
        TFluentAny fluent)
    {
        YT_ASSERT_THREAD_AFFINITY_ANY();

        fluent.DoMapFor(
            jobsWaitingForCleanupInfo,
            [] (TFluentMap fluent, const auto& jobInfo) {
                auto [id, phase] = jobInfo;

                fluent
                    .Item(ToString(id)).BeginMap()
                        .Item("phase").Value(phase)
                    .EndMap();
            });
    }

    static void BuildJobProxyBuildInfo(const TErrorOr<TBuildInfoPtr>& buildInfo, TFluentAny fluent)
    {
        YT_ASSERT_THREAD_AFFINITY_ANY();

        if (buildInfo.IsOK()) {
            fluent.Value(buildInfo.Value());
        } else {
            fluent
                .BeginMap()
                    .Item("error").Value(static_cast<TError>(buildInfo))
                .EndMap();
        }
    }

    auto DoGetStaticOrchidInfo() const
    {
        YT_ASSERT_THREAD_AFFINITY(JobThread);

        TForbidContextSwitchGuard guard;

        auto jobCount = std::ssize(IdToJob_);

        std::vector<std::pair<TJobId, EJobPhase>> jobsWaitingForCleanupInfo;
        jobsWaitingForCleanupInfo.reserve(JobsWaitingForCleanup_.size());

        for (const auto& job : JobsWaitingForCleanup_) {
            jobsWaitingForCleanupInfo.emplace_back(job->GetId(), job->GetPhase());
        }

        return std::tuple(
            jobCount,
            std::move(jobsWaitingForCleanupInfo),
            CachedJobProxyBuildInfo_.Load());
    }

    auto GetStaticOrchidInfo() const
    {
        YT_ASSERT_THREAD_AFFINITY_ANY();

        auto staticOrchidInfo = WaitFor(BIND(
            &TJobController::DoGetStaticOrchidInfo,
            MakeStrong(this))
            .AsyncVia(Bootstrap_->GetJobInvoker())
            .Run());

        YT_TLOG_FATAL_UNLESS(staticOrchidInfo.IsOK(), "Unexpected failure while getting job controller static orchid info")
            .With(staticOrchidInfo);

        return std::move(staticOrchidInfo.Value());
    }

    void BuildStaticOrchid(IYsonConsumer* consumer) const
    {
        YT_ASSERT_THREAD_AFFINITY_ANY();

        auto [
            jobsCount,
            jobsWaitingForCleanupInfo,
            buildInfo
        ] = GetStaticOrchidInfo();

        BuildYsonFluently(consumer).BeginMap()
            .Item("active_job_count").Value(jobsCount)
            .Item("jobs_waiting_for_cleanup").Do(std::bind(
                &TJobController::BuildJobsWaitingForCleanupInfo,
                jobsWaitingForCleanupInfo,
                std::placeholders::_1))
            .Item("job_proxy_build").Do(std::bind(
                &TJobController::BuildJobProxyBuildInfo,
                buildInfo,
                std::placeholders::_1))
        .EndMap();
    }

    IYPathServicePtr CreateActiveJobsService()
    {
        YT_ASSERT_THREAD_AFFINITY_ANY();

        class TActiveJobsService
            : public TVirtualMapBase
        {
        public:
            explicit TActiveJobsService(TIntrusivePtr<TJobController> jobController)
                : JobController_(std::move(jobController))
            {
                SetOpaque(false);
            }

            std::vector<std::string> GetKeys(i64 limit = std::numeric_limits<i64>::max()) const
            {
                std::vector<std::string> keys;
                keys.reserve(std::min<i64>(GetSize(), limit));

                for (const auto& [id, _] : JobController_->IdToJob_) {
                    if (std::ssize(keys) >= limit) {
                        break;
                    }

                    keys.push_back(NYT::ToString(id));
                }

                return keys;
            }

            i64 GetSize() const
            {
                return std::ssize(JobController_->IdToJob_);
            }

            IYPathServicePtr FindItemService(const std::string& key) const
            {
                // NB: There is no guarantee that obtained key is
                // still valid due to potential context switches
                // during which IdToJob_ could be mutated.
                if (auto job = JobController_->FindJob(TJobId(TGuid::FromString(key)))) {
                    return job->GetOrchidService();
                }

                return nullptr;
            }

        private:
            const TIntrusivePtr<TJobController> JobController_;
        };

        return New<TActiveJobsService>(MakeStrong(this))->Via(Bootstrap_->GetJobInvoker());
    }

    IYPathServicePtr CreateAllocationsService()
    {
        YT_ASSERT_THREAD_AFFINITY_ANY();

        class TAllocationsService
            : public TVirtualMapBase
        {
        public:
            explicit TAllocationsService(TIntrusivePtr<TJobController> jobController)
                : JobController_(std::move(jobController))
            {
                SetOpaque(false);
            }

            std::vector<std::string> GetKeys(i64 limit = std::numeric_limits<i64>::max()) const
            {
                std::vector<std::string> keys;
                keys.reserve(std::min<i64>(GetSize(), limit));

                for (const auto& [id, _] : JobController_->IdToAllocations_) {
                    if (std::ssize(keys) >= limit) {
                        break;
                    }

                    keys.push_back(NYT::ToString(id));
                }

                return keys;
            }

            i64 GetSize() const
            {
                return std::ssize(JobController_->IdToAllocations_);
            }

            IYPathServicePtr FindItemService(const std::string& key) const
            {
                // NB: There is no guarantee that obtained key is
                // still valid due to potential context switches
                // during which IdToAllocations_ could be mutated.
                if (auto allocation = JobController_->FindAllocation(TAllocationId(TGuid::FromString(key)))) {
                    return allocation->GetOrchidService();
                }

                return nullptr;
            }

        private:
            const TIntrusivePtr<TJobController> JobController_;
        };

        return New<TAllocationsService>(MakeStrong(this))->Via(Bootstrap_->GetJobInvoker());
    }

    IYPathServicePtr GetDynamicOrchidService()
    {
        YT_ASSERT_THREAD_AFFINITY_ANY();

        return CreateCompositeMapService()
            ->AddChild(
                "active_jobs",
                CreateActiveJobsService())
            ->AddChild(
                "allocations",
                CreateAllocationsService());
    }

    IYPathServicePtr DoGetOrchidService()
    {
        YT_ASSERT_THREAD_AFFINITY_ANY();

        auto staticOrchidService = IYPathService::FromProducer(BIND_NO_PROPAGATE(
            &TJobController::BuildStaticOrchid,
            MakeStrong(this)));

        auto dynamicOrchidService = GetDynamicOrchidService();

        return CreateServiceCombiner(
            {
                std::move(staticOrchidService),
                std::move(dynamicOrchidService),
            });
    }

    static std::vector<TDuration> GetJobCleanupTimerBounds()
    {
        return {
            TDuration::Seconds(1),
            TDuration::Seconds(5),
            TDuration::Seconds(30),
            TDuration::Seconds(120),
        };
    }
};

////////////////////////////////////////////////////////////////////////////////

IJobControllerPtr CreateJobController(NClusterNode::IBootstrapBase* bootstrap)
{
    return New<TJobController>(bootstrap);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NExecNode
