#include "job_tracker.h"

#include "buffer_state_manager.h"
#include "input_buffer.h"
#include "input_manager.h"
#include "job.h"
#include "job_spec.h"
#include "lineage_tracker.h"

#include "message_distributor.h"
#include "traced_invoker.h"


#include "private.h"

#include <yt/yt/flow/library/cpp/common/external_metrics_reporter.h>
#include <yt/yt/flow/library/cpp/common/flow_view.h>
#include <yt/yt/flow/library/cpp/common/job_status.h>
#include <yt/yt/flow/library/cpp/common/message.h>
#include <yt/yt/flow/library/cpp/common/payload_converter.h>
#include <yt/yt/flow/library/cpp/common/resource_manager.h>
#include <yt/yt/flow/library/cpp/common/state_cache.h>
#include <yt/yt/flow/library/cpp/common/stream_spec_storage.h>

#include <yt/yt/flow/library/cpp/computation/stores/timer_page_catalogue.h>

#include <yt/yt/flow/library/cpp/distributed_throttler/factory.h>

#include <yt/yt/flow/library/cpp/tables/context.h>
#include <yt/yt/flow/library/cpp/tables/timer_pages.h>

#include <yt/yt/flow/library/cpp/misc/ema.h>
#include <yt/yt/flow/library/cpp/misc/load_throughput_throttler.h>
#include <yt/yt/flow/library/cpp/status_profiler/status_profiler.h>

#include <yt/yt/core/actions/cancelable_context.h>
#include <yt/yt/core/actions/codicil_guarded_invoker.h>

#include <yt/yt/core/concurrency/action_queue.h>
#include <yt/yt/core/concurrency/fair_share_thread_pool.h>
#include <yt/yt/core/concurrency/periodic_executor.h>
#include <yt/yt/core/concurrency/system_invokers.h>
#include <yt/yt/core/concurrency/throughput_throttler.h>

#include <yt/yt/core/misc/collection_helpers.h>
#include <yt/yt/core/misc/ema_counter.h>

#include <yt/yt/flow/library/cpp/common/column_evaluator_cache.h>

#include <yt/yt/library/query/engine_api/column_evaluator.h>

#include <yt/yt/library/ytprof/heap_profiler.h>

#include <library/cpp/yt/string/guid.h>

namespace NYT::NFlow::NWorker {

using namespace NApi;
using namespace NConcurrency;
using NYT::ToProto;
using namespace NQueryClient;
using namespace NTracing;
using namespace NYPath;
using namespace NYson;
using namespace NYTree;

////////////////////////////////////////////////////////////////////////////////

IClientPtr TJobTrackerContext::GetClient() const
{
    THROW_ERROR_EXCEPTION_UNLESS(PipelinePath.GetCluster().has_value(), "Pipeline path must have cluster");
    return ClientsCache->GetClient(*PipelinePath.GetCluster());
}

////////////////////////////////////////////////////////////////////////////////

constinit const auto Logger = WorkerLogger;

constexpr auto JobIdTag = "job_id";

////////////////////////////////////////////////////////////////////////////////

struct TFailedJob
    : public IJob
{
    TFailedJob(
        TJobId jobId,
        TComputationId computationId,
        TJobStreamLimitUsageStates streamLimitUsageStates,
        TError error)
        : JobId_(jobId)
        , ComputationId_(std::move(computationId))
        , StreamLimitUsageStates_(std::move(streamLimitUsageStates))
        , Error_(std::move(error))
        , Timestamp_(TInstant::Now())
    {
        CancelableContext_->Cancel(Error_);
    }

    TFuture<void> Start() override
    {
        return OKFuture;
    }

    TFuture<void> Reconfigure(i64 /*specGeneration*/, TDynamicJobSpecPtr /*dynamicSpec*/) override
    {
        return OKFuture;
    }

    TFuture<void> UpdateWatermarkState(TWatermarkStatePtr /*watermarkState*/) override
    {
        return OKFuture;
    }

    TFuture<void> UpdateInputProgress(TJobInputProgress /*progress*/) override
    {
        return OKFuture;
    }

    void UpdateMessageTransferingInfo(TMessageTransferingInfoPtr /*messageTransferingInfo*/) override
    { }

    void Stop() override
    { }

    const TCancelableContextPtr& GetCancelableContext() const override
    {
        return CancelableContext_;
    }

    TJobId GetJobId() override
    {
        return JobId_;
    }

    TComputationId GetComputationId() override
    {
        return ComputationId_;
    }

    TJobOrchidStatePtr GetOrchidState() override
    {
        auto readStreamUsages = [] (const TStreamLimitUsageStateMap& streams) {
            THashMap<TStreamId, TStreamUsage> usages;
            usages.reserve(streams.size());
            for (const auto& [streamId, state] : streams) {
                usages.emplace(streamId, state->Read());
            }
            return usages;
        };

        auto state = New<TJobOrchidState>();
        state->InputStreams = readStreamUsages(StreamLimitUsageStates_.Input);
        state->OutputStreams = readStreamUsages(StreamLimitUsageStates_.Output);
        return state;
    }

    IInputBufferPtr GetInputBuffer() override
    {
        return nullptr;
    }

    TJobRuntimeCountersPtr GetRuntimeCounters() override
    {
        return RuntimeCounters_;
    }

    TFuture<TWorkerJobStatusPtr> GetStatus(TProtobufArenaPtr arena) override
    {
        auto status = CreateWorkerJobStatus(arena);
        ToProto(status->mutable_job_id(), GetJobId());
        status->set_epoch(0);
        status->set_is_finished(true);
        status->set_start_time(Timestamp_.MicroSeconds());
        status->set_finish_time(Timestamp_.MicroSeconds());
        status->set_update_time(TInstant::Now().MicroSeconds());
        ToProto(status->mutable_error(), Error_);
        return MakeFuture(std::move(status));
    }

private:
    const TJobId JobId_;
    const TComputationId ComputationId_;
    const TJobStreamLimitUsageStates StreamLimitUsageStates_;
    const TCancelableContextPtr CancelableContext_ = New<TCancelableContext>();
    const TError Error_;
    const TInstant Timestamp_;
    const TJobRuntimeCountersPtr RuntimeCounters_ = New<TJobRuntimeCounters>();
};

////////////////////////////////////////////////////////////////////////////////

class TExternalPerformanceMetricsReporter
    : public IExternalPerformanceMetricsReporter
{
public:
    TExternalPerformanceMetricsReporter()
        : ElapsedCpuTimeMicros_(0)
        , MemoryUsage_(0)
    { }

    void SetMemoryUsage(size_t memoryUsage) override
    {
        MemoryUsage_.store(memoryUsage, std::memory_order::relaxed);
    }

    void AddCpuTime(TDuration cpuTime) override
    {
        ElapsedCpuTimeMicros_.fetch_add(cpuTime.MicroSeconds(), std::memory_order::relaxed);
    }

    size_t GetMemoryUsage()
    {
        return MemoryUsage_.load(std::memory_order::relaxed);
    }

    TDuration GetElapsedCpuTime()
    {
        return TDuration::MicroSeconds(ElapsedCpuTimeMicros_.load(std::memory_order::relaxed));
    }

private:
    std::atomic<ui64> ElapsedCpuTimeMicros_;
    std::atomic<size_t> MemoryUsage_;
};

DEFINE_REFCOUNTED_TYPE(TExternalPerformanceMetricsReporter);

////////////////////////////////////////////////////////////////////////////////

TInputProgress BuildWindowInputProgress(
    const THashSet<TStreamId>& inputIds,
    const TInputProgress& progress,
    EPartitionState state,
    i64 epoch)
{
    TInputProgress inputs;
    for (const auto& streamId : inputIds) {
        auto it = progress.find(streamId);
        auto input = it == progress.end() ? New<TStreamProgress>() : it->second;
        if (state == EPartitionState::Interrupting) {
            if (it != progress.end()) {
                input = CloneYsonStruct(input);
            }
            input->Epoch = epoch;
            input->State = EStreamState::Completed;
        }
        inputs.emplace(streamId, std::move(input));
    }
    return inputs;
}

int GetJobThreadPoolSize(const TDynamicPipelineSpecPtr& dynamicSpec, const TNodeInfoPtr& nodeInfo)
{
    if (auto size = dynamicSpec->JobTracker->JobThreads) {
        return *size;
    }
    return nodeInfo->GetCpuCount().value_or(TDynamicJobTrackerSpec::DefaultJobThreads);
}

bool ShouldMarkPerformanceCountersSteady(i64 nonEmptyIterations, i64 inputMessages, TDuration jobAge)
{
    // The first iteration with input carries the initialization (state download, index build), so
    // the counters are marked steady once it has completed. An idle job is marked after a delay
    // instead: its near-zero rates must reach the balancer rather than stay unmeasured until input
    // arrives. A first iteration still consuming its input is not idle.
    return nonEmptyIterations >= 1 || (inputMessages == 0 && jobAge >= IdleMetricsSteadyDelay);
}

////////////////////////////////////////////////////////////////////////////////

class TJobTracker
    : public IJobTracker
{
public:
    explicit TJobTracker(TJobTrackerContextPtr context)
        : Context_(std::move(context))
        , ExecutionSpec_(New<TExecutionSpec>())
        , LineageTracker_(New<TLineageTracker>())
        , BufferStateManager_(CreateBufferStateManager(
            Context_->ControlInvoker,
            Context_->JobDirectory,
            GetDynamicPipelineSpec()->JobTracker->BufferStateManager,
            &TInstant::Now,
            Context_->WorkerGroups))
        , EvaluatorCache_(CreateFastColumnEvaluatorCache())
        , JobControlThreadPool_(CreateFairShareThreadPool(GetDynamicPipelineSpec()->JobTracker->JobControlThreads, "JobControl"))
        , JobThreadPool_(CreateFairShareThreadPool(GetJobThreadPoolSize(GetDynamicPipelineSpec(), Context_->WorkerNodeInfo), "Jobs"))
        , LoadThroughputThrottler_(New<TLoadThroughputThrottler>("yt_load", Logger(), WorkerProfiler()))
        , StateCache_(New<TStateCache>(
            GetDynamicPipelineSpec()->JobTracker->StateCache,
            WorkerProfiler().WithPrefix("/state_cache"),
            Context_->StateCacheConfig))
        , PerformanceCountersUpdater_(New<TPeriodicExecutor>(
            Context_->ControlInvoker,
            BIND(&TJobTracker::UpdatePerformanceCounters, MakeWeak(this)),
            TDuration::Seconds(1)))
        , JobStartCounter_(WorkerProfiler()
                .Counter("/job_start"))
        , HungStoppingJobs_(WorkerProfiler().Gauge("/hung_stopping_jobs"))
    {
        ResourceManager_ = CreateWorkerResourceManager();

        PerformanceCountersUpdater_->Start();
    }

    TPipelineSpecPtr GetPipelineSpec() const
    {
        return ExecutionSpec_->PipelineSpec->GetValue();
    }

    TDynamicPipelineSpecPtr GetDynamicPipelineSpec() const
    {
        return ExecutionSpec_->DynamicPipelineSpec->GetValue();
    }

    void CancelAllJobs(TError error) override
    {
        YT_ASSERT_THREAD_AFFINITY(Control);

        TForbidContextSwitchGuard contextSwitchGuard;

        YT_TLOG_INFO("Cancelling all jobs")
            .With("JobCount", JobIdToRuntimeState_.size());

        for (const auto& [jobId, state] : JobIdToRuntimeState_) {
            state.Job->GetCancelableContext()->Cancel(error);
        }
    }

    TFuture<std::vector<TWorkerJobStatusPtr>> GetStatuses(const TProtobufArenaPtr& arena) override
    {
        YT_ASSERT_THREAD_AFFINITY(Control);
        UpdateMetrics();

        std::vector<TFuture<TWorkerJobStatusPtr>> futures;
        futures.reserve(JobIdToRuntimeState_.size());
        {
            TForbidContextSwitchGuard contextSwitchGuard;
            bool markSteadyAfterFirstIteration = ExecutionSpec_ &&
                ExecutionSpec_->DynamicPipelineSpec->GetValue()->JobTracker->MarkPerformanceMetricsSteadyAfterFirstIteration;
            for (const auto& [jobId, state] : JobIdToRuntimeState_) {
                auto performanceMetrics = state.PerformanceCounters.BuildMetrics();
                performanceMetrics->MetricsSteadyPending = markSteadyAfterFirstIteration && !state.MetricsSteady;
                performanceMetrics->FlowCoreVersion = Context_->WorkerNodeInfo->FlowCoreVersion;
                performanceMetrics->PipelineSpecVersion = state.PipelineSpecVersion;
                auto attachMetrics = BIND_NO_PROPAGATE([performanceMetrics = std::move(performanceMetrics)] (const TWorkerJobStatusPtr& status) {
                    ToProto(status->mutable_performance_metrics(), *performanceMetrics);
                    // FlowView consumers expect input metrics even for jobs without inputs.
                    status->mutable_input_metrics();
                    return status;
                });
                futures.push_back(state.Job->GetStatus(arena).Apply(std::move(attachMetrics)));
            }
        }

        return AllSucceeded(std::move(futures));
    }

    void FillRuntimeStatus(const TWorkerStatusPtr& status) override
    {
        YT_ASSERT_THREAD_AFFINITY(Control);
        TForbidContextSwitchGuard contextSwitchGuard;
        status->ResourceInstanceStatuses = ResourceManager_->CollectResourceInstanceStatuses();
    }

    TLineageRatios GetLineageRatios(TInstant now) override
    {
        return LineageTracker_->GetRatios(now);
    }

    void Reconfigure(
        TExecutionSpecPtr newExecutionSpec,
        const THashMap<TJobId, TDynamicPartitionSpecPtr>& newDynamicComputationPartitionSpecs,
        const THashMap<TResourceInstanceId, TResourceInstanceDynamicSpecPtr>& resourceDynamicSpecs) override
    {
        YT_ASSERT_THREAD_AFFINITY(Control);

        TForbidContextSwitchGuard contextSwitchGuard;

        auto oldExecutionSpec = ExecutionSpec_;
        bool dynamicPipelineSpecChanged =
            oldExecutionSpec->DynamicPipelineSpec->GetVersion() != newExecutionSpec->DynamicPipelineSpec->GetVersion();
        const bool staticPipelineSpecChanged =
            oldExecutionSpec->PipelineSpec->GetVersion() != newExecutionSpec->PipelineSpec->GetVersion();
        TStreamBufferDurationSnapshotPtr durationSnapshot;
        if (staticPipelineSpecChanged || dynamicPipelineSpecChanged || !BufferDurationSnapshotInitialized_) {
            durationSnapshot = BuildStreamBufferDurationSnapshot(
                newExecutionSpec->PipelineSpec->GetValue(),
                newExecutionSpec->DynamicPipelineSpec->GetValue());
        }

        ExecutionSpec_ = newExecutionSpec;
        auto oldExecutionSpecGeneration = ExecutionSpecGeneration_;
        ExecutionSpecGeneration_ = newExecutionSpec->GetEpoch();
        auto oldDynamicJobSpecs = DynamicJobSpecs_;
        DynamicJobSpecs_ = BuildNewJobSpecs(oldDynamicJobSpecs, newDynamicComputationPartitionSpecs, oldExecutionSpec, ExecutionSpec_);

        if (durationSnapshot) {
            YT_TLOG_INFO("Updated stream buffer duration snapshot")
                .With("StaticSpecVersion", ExecutionSpec_->PipelineSpec->GetVersion())
                .With("DynamicSpecVersion", ExecutionSpec_->DynamicPipelineSpec->GetVersion());

            BufferStateManager_->Reconfigure(GetDynamicPipelineSpec()->JobTracker->BufferStateManager, std::move(durationSnapshot));
            BufferDurationSnapshotInitialized_ = true;
        }

        if (dynamicPipelineSpecChanged) {
            const auto& jobTrackerSpec = ExecutionSpec_->DynamicPipelineSpec->GetValue()->JobTracker;
            JobControlThreadPool_->SetThreadCount(jobTrackerSpec->JobControlThreads);
            // Shrinking joins the removed threads, which may be destroying jobs. The join may block
            // for long, so it runs on the Shutdown invoker rather than on Control or the Finalizer.
            GetShutdownInvoker()->Invoke(BIND_NO_PROPAGATE(
                &IFairShareThreadPool::SetThreadCount,
                MakeWeak(JobThreadPool_),
                GetJobThreadPoolSize(ExecutionSpec_->DynamicPipelineSpec->GetValue(), Context_->WorkerNodeInfo)));
            LoadThroughputThrottler_->Reconfigure(jobTrackerSpec->LoadThroughputThrottler);
            StateCache_->Reconfigure(jobTrackerSpec->StateCache);
        }
        if (staticPipelineSpecChanged || dynamicPipelineSpecChanged) {
            Context_->ThrottlerFactory->Reconfigure(GetDynamicPipelineSpec()->Throttlers);
        }

        // Drop too old jobs.
        if (staticPipelineSpecChanged) {
            DropAllJobs();
        } else {
            for (const auto& jobId : GetKeys(JobIdToRuntimeState_)) {
                if (!ExecutionSpec_->Layout->Jobs.contains(jobId)) {
                    DropJob(jobId);
                }
            }
        }

        THashMap<TResourceInstanceId, TResourceInstancePtr> instances;
        for (const auto& [instanceId, instance] : ExecutionSpec_->Layout->ResourceInstances) {
            if (instance->WorkerAddress == Context_->WorkerNodeInfo->RpcAddress &&
                instance->WorkerIncarnationId == Context_->WorkerNodeInfo->IncarnationId)
            {
                instances.emplace(instanceId, instance);
            }
        }
        ResourceManager_->ReconfigureInstances(GetPipelineSpec()->Resources, instances, resourceDynamicSpecs);

        for (const auto& [jobId, state] : JobIdToRuntimeState_) {
            if (auto newSpecIt = DynamicJobSpecs_.find(jobId); newSpecIt != DynamicJobSpecs_.end()) {
                auto specChanged = [&] {
                    if (auto oldSpecIt = oldDynamicJobSpecs.find(jobId); oldSpecIt != oldDynamicJobSpecs.end()) {
                        return newSpecIt->second != oldSpecIt->second;
                    }
                    return true;
                };
                if (specChanged() || oldExecutionSpecGeneration != ExecutionSpecGeneration_) {
                    YT_UNUSED_FUTURE(state.Job->Reconfigure(ExecutionSpecGeneration_, newSpecIt->second));
                }
            }
        }

        if (oldExecutionSpec->InputStreamsProgress->GetVersion() != ExecutionSpec_->InputStreamsProgress->GetVersion() ||
            oldExecutionSpec->InputStreamsTraverse->GetVersion() != ExecutionSpec_->InputStreamsTraverse->GetVersion() ||
            (GetPipelineSpec()->ExperimentalProgressMode == EProgressMode::InflightWindows && oldExecutionSpecGeneration != ExecutionSpecGeneration_))
        {
            for (const auto& [jobId, state] : JobIdToRuntimeState_) {
                auto job = GetOrCrash(ExecutionSpec_->Layout->Jobs, jobId);
                auto partitionState = GetOrCrash(ExecutionSpec_->Layout->Partitions, job->PartitionId)->State;
                YT_UNUSED_FUTURE(state.Job->UpdateInputProgress(BuildInputProgress(state.Job->GetComputationId(), partitionState)));
            }
        }

        if (oldExecutionSpec->WatermarkState->GetVersion() != ExecutionSpec_->WatermarkState->GetVersion()) {
            for (const auto& [jobId, state] : JobIdToRuntimeState_) {
                YT_UNUSED_FUTURE(UpdateWatermarkState(state.Job));
            }
        }

        for (const auto& [jobId, newDynamicComputationPartitionSpec] : newDynamicComputationPartitionSpecs) {
            auto jobIt = ExecutionSpec_->Layout->Jobs.find(jobId);
            if (jobIt == ExecutionSpec_->Layout->Jobs.end() || JobIdToRuntimeState_.contains(jobId)) {
                continue;
            }
            auto job = jobIt->second;
            YT_TLOG_FATAL_UNLESS(
                job->WorkerAddress == Context_->WorkerNodeInfo->RpcAddress && job->WorkerIncarnationId == Context_->WorkerNodeInfo->IncarnationId,
                "Worker received invalid dynamic computation partition specs")
                .With("WrongJobId", jobId)
                .With("ActualIncarnationId", Context_->WorkerNodeInfo->IncarnationId)
                .With("JobAssignedIncarnationId", job->WorkerIncarnationId);
            YT_UNUSED_FUTURE(StartJob(jobId));
        }
    }

    void UpdateMessageTransferingInfo(TMessageTransferingInfoPtr messageTransferingInfo) override
    {
        YT_ASSERT_THREAD_AFFINITY(Control);

        YT_VERIFY(messageTransferingInfo);
        MessageTransferingInfo_ = std::move(messageTransferingInfo);
        // Update buffer state manager so new jobs start with warm demand estimates.
        BufferStateManager_->UpdateMessageTransferingInfo(MessageTransferingInfo_);
        for (const auto& [jobId, jobRuntimeState] : JobIdToRuntimeState_) {
            jobRuntimeState.Job->UpdateMessageTransferingInfo(MessageTransferingInfo_);
        }
    }

    void UpdateMetrics()
    {
        YT_ASSERT_THREAD_AFFINITY(Control);

        THashMap<TComputationId, ui64> counts;
        for (const auto& [jobId, state] : JobIdToRuntimeState_) {
            counts[state.Job->GetComputationId()] += 1;
        }

        auto now = TInstant::Now();
        i64 hungStoppingJobs = 0;
        for (auto it = JobStopTimes_.begin(); it != JobStopTimes_.end();) {
            const auto& [weakPtr, stopTime] = it->second;
            if (weakPtr.IsExpired()) {
                JobStopTimes_.erase(it++);
                continue;
            }
            if (stopTime != TInstant::Max()) {
                auto lag = now - stopTime;
                if (lag > TDuration::Minutes(1)) {
                    ++hungStoppingJobs;
                    YT_TLOG_ERROR("Job can not stop in time")
                        .With("JobId", it->first)
                        .With("StoppingLag", lag);
                }
            }
            ++it;
        }
        HungStoppingJobs_.Update(hungStoppingJobs);

        for (const auto& [computationId, count] : counts) {
            JobCountPerComputationGauges_.emplace(
                computationId,
                WorkerProfiler()
                    .WithTag("computation_id", computationId.Underlying())
                    .Gauge("/job_count"));
        }

        for (auto& [computationId, gauge] : JobCountPerComputationGauges_) {
            if (auto* count = counts.FindPtr(computationId)) {
                gauge.Update(*count);
            } else {
                gauge.Update(0);
            }
        }
    }

    NYTree::IYPathServicePtr CreateOrchidService() override
    {
        return IYPathService::FromProducer(BIND(&TJobTracker::BuildOrchid, MakeStrong(this)))
            ->Via(Context_->ControlInvoker);
    }

    ~TJobTracker() override
    {
        YT_ASSERT_THREAD_AFFINITY(Control);

        DropAllJobs();
    }

private:
    // Jobs outliving the tracker are destroyed asynchronously and may still submit work to the pools,
    // so the job context keeps the pools alive.
    struct TJobContextWithThreadPools
        : public TJobContext
    {
        const IFairShareThreadPoolPtr JobControlThreadPool;
        const IFairShareThreadPoolPtr JobThreadPool;

        TJobContextWithThreadPools(IFairShareThreadPoolPtr jobControlThreadPool, IFairShareThreadPoolPtr jobThreadPool)
            : JobControlThreadPool(std::move(jobControlThreadPool))
            , JobThreadPool(std::move(jobThreadPool))
        { }
    };

    // TODO(gryzlov-ad): Add inner invoker for periodic job CPU/memory monitoring and buffer management.
    const TJobTrackerContextPtr Context_;
    TExecutionSpecPtr ExecutionSpec_;
    i64 ExecutionSpecGeneration_ = -1;
    THashMap<TJobId, TDynamicJobSpecPtr> DynamicJobSpecs_;

    const TLineageTrackerPtr LineageTracker_;
    const IBufferStateManagerPtr BufferStateManager_;
    const IColumnEvaluatorCachePtr EvaluatorCache_;
    const IFairShareThreadPoolPtr JobControlThreadPool_;
    const IFairShareThreadPoolPtr JobThreadPool_;
    const TLoadThroughputThrottlerPtr LoadThroughputThrottler_;
    const TStateCachePtr StateCache_;

    bool BufferDurationSnapshotInitialized_ = false;

    IResourceManagerPtr ResourceManager_;
    TTimerPageCataloguePtr TimerPageCatalogue_;

    TMessageTransferingInfoPtr MessageTransferingInfo_ = New<TMessageTransferingInfo>();

    class TJobPerformanceCounters
    {
    public:
        explicit TJobPerformanceCounters(const NProfiling::TProfiler& profiler)
            : Profiler_(profiler)
            , CpuTimeCounter_(profiler.TimeCounter("/cpu_time"))
            , MemoryUsageGauge_(profiler.Gauge("/memory_usage"))
        { }

        void Update(TDuration cpuTime, size_t memoryUsage, i64 inputMessageCount)
        {
            auto now = TInstant::Now();
            CpuTimeEmaCounter_.Update(cpuTime.SecondsFloat(), now);
            InputMessagesEmaCounter_.Update(inputMessageCount, now);
            MemoryUsageEma_.Set(static_cast<i64>(memoryUsage), now);

            CpuTimeCounter_.Add(std::max(cpuTime, TotalCpuTime_) - TotalCpuTime_);
            TotalCpuTime_ = cpuTime;
            MemoryUsageGauge_.Update(memoryUsage);
        }

        //! Marks the present as the moment the windows start describing steady-state work. The
        //! windows themselves keep running: what was measured before decays out of them on its own
        //! (the long window keeps 13% of it after ten minutes), and the memory average stays
        //! available instead of vanishing for a whole window after a reset.
        void MarkSteady()
        {
            StartTime_ = TInstant::Now();
        }

        TNodePerformanceMetricsPtr BuildMetrics() const
        {
            auto now = TInstant::Now();
            auto metrics = New<TNodePerformanceMetrics>();
            metrics->CpuUsageCurrent = CpuTimeEmaCounter_.ImmediateRate;
            metrics->CpuUsage30s = CpuTimeEmaCounter_.GetDecayedRate(0, now);
            metrics->CpuUsage10m = CpuTimeEmaCounter_.GetDecayedRate(1, now);
            metrics->MessagesPerSecond30s = InputMessagesEmaCounter_.GetDecayedRate(0, now);
            metrics->MessagesPerSecond10m = InputMessagesEmaCounter_.GetDecayedRate(1, now);
            metrics->MetricsStartTime = StartTime_;
            metrics->MemoryUsageCurrent = MemoryUsageEma_.Last();
            metrics->MemoryUsage30s = MemoryUsageEma_.Average()[0];
            metrics->MemoryUsage10m = MemoryUsageEma_.Average()[1];
            return metrics;
        }

    private:
        static constexpr int TimeWindowsCount = 2;
        static constexpr TDuration ShortWindow = TDuration::Seconds(30);
        static constexpr TDuration LongWindow = TDuration::Minutes(10);
        TEmaCounter<double, TimeWindowsCount> CpuTimeEmaCounter_{{ShortWindow, LongWindow}};
        TEmaCounter<double, TimeWindowsCount> InputMessagesEmaCounter_{{ShortWindow, LongWindow}};
        TInstant StartTime_ = TInstant::Now();
        TMultiWindowEma<i64, TimeWindowsCount, /*CalculateRate*/ false> MemoryUsageEma_{{ShortWindow, LongWindow}};

        const NProfiling::TProfiler Profiler_;
        TDuration TotalCpuTime_ = TDuration::Zero();
        NProfiling::TTimeCounter CpuTimeCounter_;
        NProfiling::TGauge MemoryUsageGauge_;
    };

    struct TJobRuntimeState
    {
        IJobPtr Job;
        TJobPerformanceCounters PerformanceCounters;
        TJobCpuTimeAccountantPtr CpuTimeAccountant;
        TExternalPerformanceMetricsReporterPtr ExternalMetricsReporter;
        //! Version of the pipeline spec the job was started with; reported with its metrics.
        TVersion PipelineSpecVersion;
        TInstant StartTime;
        bool MetricsSteady = false;
    };

    THashMap<TJobId, TJobRuntimeState> JobIdToRuntimeState_;
    THashMap<TJobId, std::pair<TWeakPtr<IJob>, TInstant>> JobStopTimes_; // To track hung jobs.
    TPeriodicExecutorPtr PerformanceCountersUpdater_;

    THashMap<TComputationId, NProfiling::TGauge> JobCountPerComputationGauges_;
    NProfiling::TCounter JobStartCounter_;
    NProfiling::TGauge HungStoppingJobs_;

    DECLARE_THREAD_AFFINITY_SLOT(Control);

    IResourceManagerPtr CreateWorkerResourceManager()
    {
        auto context = New<TResourceManagerContext>();
        context->PipelineAuthenticator = Context_->PipelineAuthenticator;
        context->ClientsCache = Context_->ClientsCache;
        context->PipelinePath = Context_->PipelinePath;
        context->FileStorage = Context_->FileStorage;
        context->Logger = WorkerLogger().WithTag("Manager", "Resource");
        context->Invoker = JobThreadPool_->GetInvoker("ResourceManager");
        context->Profiler = WorkerProfiler();
        context->StatusProfiler = Context_->StatusProfiler->WithPrefix("/resource_manager");
        context->IsController = false;
        context->Capabilities = Context_->Capabilities;
        return CreateResourceManager(std::move(context));
    }

    TTimerPageCataloguePtr CreateTimerPageCatalogue()
    {
        auto client = Context_->GetClient();
        auto tablesContext = New<NTables::TContext>();
        tablesContext->Client = client;
        tablesContext->PipelinePath = Context_->PipelinePath;
        tablesContext->LoadThroughputThrottler = LoadThroughputThrottler_;
        tablesContext->Logger = Logger();
        tablesContext->Profiler = WorkerProfiler().WithPrefix("/tables");
        return New<TTimerPageCatalogue>(
            New<NTables::TTimerPages>(tablesContext, New<TDynamicTableRequestSpec>()),
            [client] {
                return client->StartTransaction(NTransactionClient::ETransactionType::Tablet);
            },
            JobControlThreadPool_->GetInvoker("TimerPages"),
            Logger(),
            WorkerProfiler());
    }

    void UpdatePerformanceCounters()
    {
        YT_ASSERT_THREAD_AFFINITY(Control);

        auto snapshot = NYTProf::GetGlobalMemoryUsageSnapshot();
        auto now = TInstant::Now();
        bool markSteadyAfterFirstIteration = ExecutionSpec_ &&
            ExecutionSpec_->DynamicPipelineSpec->GetValue()->JobTracker->MarkPerformanceMetricsSteadyAfterFirstIteration;
        for (auto& [jobId, state] : JobIdToRuntimeState_) {
            const auto& runtimeCounters = state.Job->GetRuntimeCounters();
            if (markSteadyAfterFirstIteration && !state.MetricsSteady &&
                ShouldMarkPerformanceCountersSteady(runtimeCounters->NonEmptyIterationCount.load(), runtimeCounters->InputMessageCount.load(), now - state.StartTime))
            {
                state.PerformanceCounters.MarkSteady();
                state.MetricsSteady = true;
            }
            // A sum memory usage for particular job inside main Flow process and corresponding companion process.
            auto memoryUsage = snapshot->GetUsage(JobIdTag, ToString(jobId)) + state.ExternalMetricsReporter->GetMemoryUsage();
            // The maximum node CPU load is generally same in terms of VCPU load, but might be very different in CPU load.
            // Thus, to balance the load evenly on a diverse set of workers, we should recalculate to VCPU in performance counters.
            auto cpuTime = (state.CpuTimeAccountant->GetCpuTime() + state.ExternalMetricsReporter->GetElapsedCpuTime()) * Context_->WorkerNodeInfo->VcpuFactor.value_or(1);
            state.PerformanceCounters.Update(cpuTime, memoryUsage, runtimeCounters->InputMessageCount.load());
        }
    }

    TFuture<void> StartJob(const TJobId& jobId)
    {
        YT_ASSERT_THREAD_AFFINITY(Control);

        YT_VERIFY(!JobIdToRuntimeState_.contains(jobId));

        const auto& job = GetOrCrash(ExecutionSpec_->Layout->Jobs, jobId);
        const auto& partition = GetOrCrash(ExecutionSpec_->Layout->Partitions, job->PartitionId);

        YT_TLOG_INFO("Executing start job")
            .With("JobId", jobId)
            .With("PartitionId", partition->PartitionId)
            .With("ComputationId", partition->ComputationId);

        auto jobSpec = BuildJobSpec(jobId);

        auto jobContext = New<TJobContextWithThreadPools>(JobControlThreadPool_, JobThreadPool_);
        jobContext->WorkerAddress = Context_->WorkerNodeInfo->RpcAddress;
        jobContext->FlowCoreTarget = ExecutionSpec_->FlowCoreTarget->GetValue();
        jobContext->ClientsCache = Context_->ClientsCache;
        jobContext->PipelinePath = Context_->PipelinePath;
        jobContext->EvaluatorCache = EvaluatorCache_;
        jobContext->ConverterCache = CreatePayloadConverterCache(EvaluatorCache_);
        jobContext->MessageDistributor = Context_->MessageDistributor;
        jobContext->StreamSpecStorage = Context_
            ->StreamSpecStorage
            ->GetComputationStreamSpecStorage(partition->ComputationId);

        auto jobIdString = ToString(jobId);
        auto traceContext = TTraceContext::NewRoot(Format("Job-%v", jobIdString));
        traceContext->SetAllocationTag(JobIdTag, jobIdString);
        traceContext->AddLoggingTagFormat(
            "JobPropagatingTag",
            "%v/%v",
            partition->ComputationId,
            partition->PartitionId);

        auto cpuTimeAccountant = New<TJobCpuTimeAccountant>();
        auto wrapInvoker = [&] (const auto& underlying) {
            auto tracedInvoker = CreateTracedInvoker(underlying, traceContext, cpuTimeAccountant);
            auto codicil = Format("ComputationId: %v, PartitionId: %v, JobId: %v, %v",
                partition->ComputationId,
                partition->PartitionId,
                jobId,
                traceContext->GetLoggingTags());
            auto codicilInvoker = CreateCodicilGuardedInvoker(tracedInvoker, codicil);
            return codicilInvoker;
        };

        jobContext->ControlSerializedInvoker = wrapInvoker(CreateSerializedInvoker(JobControlThreadPool_->GetInvoker("JobControl"), "JobControl"));
        jobContext->PoolInvoker = wrapInvoker(JobThreadPool_->GetInvoker(Format("Computation-%v", jobSpec->Partition->ComputationId)));
        jobContext->InputBufferPoolInvoker = wrapInvoker(Context_->InputBufferPoolInvoker);
        jobContext->SerializedInvoker = CreateSerializedInvoker(jobContext->PoolInvoker, "Job");

        jobContext->ClockClusterTag = Context_->ClockClusterTag;
        jobContext->ResourceManager = ResourceManager_;

        auto streamLimitUsageStates = BufferStateManager_->RegisterJob(jobId, jobSpec);
        jobContext->PartitionBufferState = CreatePartitionBufferState(
            BufferStateManager_,
            jobId,
            streamLimitUsageStates.Output);
        jobContext->LoadThroughputThrottler = LoadThroughputThrottler_;
        if (!TimerPageCatalogue_) {
            TimerPageCatalogue_ = CreateTimerPageCatalogue();
        }
        jobContext->TimerPageCatalogue = TimerPageCatalogue_;
        jobContext->JobStateCache = StateCache_->WithJob(
            jobId,
            WorkerProfiler()
                .WithTag("computation_id", jobSpec->Partition->ComputationId.Underlying())
                .WithPrefix("/computation")
                .WithPrefix("/job_state_cache"));
        jobContext->LineageTracker = LineageTracker_;

        auto externalMetricsReporter = New<TExternalPerformanceMetricsReporter>();
        jobContext->ExternalMetricsReporter = externalMetricsReporter;

        jobContext->HttpClient = Context_->HttpClient;
        jobContext->HttpsClient = Context_->HttpsClient;
        jobContext->Poller = Context_->Poller;
        jobContext->ControllerChannel = Context_->ControllerChannel;
        jobContext->ThrottlerFactory = Context_->ThrottlerFactory;

        auto dynamicJobSpec = GetOrCrash(DynamicJobSpecs_, jobId);

        auto inputProgress = BuildInputProgress(partition->ComputationId, partition->State);
        auto watermarkState = BuildWatermarkState(partition->ComputationId);

        auto preparedJob = [&] () -> IJobPtr {
            try {
                for (const auto& [instanceId, instance] : ExecutionSpec_->Layout->ResourceInstances) {
                    if (instance->WorkerAddress == job->WorkerAddress && instance->WorkerIncarnationId == job->WorkerIncarnationId) {
                        EmplaceOrCrash(jobContext->ResourceInstanceIds, instance->ResourceId, instanceId);
                    }
                }
                return CreateJob(
                    jobContext,
                    streamLimitUsageStates,
                    ExecutionSpec_->GetEpoch(),
                    jobSpec,
                    dynamicJobSpec,
                    std::move(inputProgress),
                    watermarkState);
            } catch (const std::exception& ex) {
                YT_TLOG_ERROR("Job creation failed")
                    .With(ex);
                return New<TFailedJob>(
                    jobId,
                    jobSpec->Partition->ComputationId,
                    std::move(streamLimitUsageStates),
                    TError(ex));
            }
        }();

        preparedJob->UpdateMessageTransferingInfo(MessageTransferingInfo_);
        Context_->InputManager->AddJob(jobId, preparedJob->GetInputBuffer());

        EmplaceOrCrash(
            JobIdToRuntimeState_,
            jobId,
            TJobRuntimeState{
                .Job = preparedJob,
                .PerformanceCounters = TJobPerformanceCounters{
                    WorkerProfiler()
                        .WithTag("computation_id", jobSpec->Partition->ComputationId.Underlying())
                        .WithPrefix("/computation")},
                .CpuTimeAccountant = std::move(cpuTimeAccountant),
                .ExternalMetricsReporter = externalMetricsReporter,
                .PipelineSpecVersion = ExecutionSpec_->PipelineSpec->GetVersion(),
                .StartTime = TInstant::Now(),
            });
        EmplaceOrCrash(JobStopTimes_, jobId, std::pair{MakeWeak(preparedJob), TInstant::Max()});
        JobStartCounter_.Increment();
        return preparedJob->Start();
    }

    void DropAllJobs()
    {
        YT_ASSERT_THREAD_AFFINITY(Control);

        TForbidContextSwitchGuard contextSwitchGuard;

        for (const auto& jobId : GetKeys(JobIdToRuntimeState_)) {
            DropJob(jobId);
        }
    }

    void DropJob(const TJobId& jobId)
    {
        YT_ASSERT_THREAD_AFFINITY(Control);

        YT_TLOG_INFO("Executing drop job")
            .With("JobId", jobId);

        if (auto it = JobIdToRuntimeState_.find(jobId); it != JobIdToRuntimeState_.end()) {
            auto job = it->second.Job;
            JobIdToRuntimeState_.erase(it);
            GetOrCrash(JobStopTimes_, jobId).second = TInstant::Now();
            job->Stop();
            Context_->InputManager->RemoveJob(jobId);
            BufferStateManager_->RemoveJob(jobId);
        } else {
            YT_TLOG_WARNING("Unknown job")
                .With("JobId", jobId);
        }
    }

    TFuture<void> UpdateWatermarkState(const IJobPtr& job)
    {
        return job->UpdateWatermarkState(BuildWatermarkState(job->GetComputationId()));
    }

    TJobSpecPtr BuildJobSpec(const TJobId& jobId) const
    {
        const auto& job = GetOrCrash(ExecutionSpec_->Layout->Jobs, jobId);
        const auto& partition = GetOrCrash(ExecutionSpec_->Layout->Partitions, job->PartitionId);
        auto jobSpec = New<TJobSpec>();
        jobSpec->ComputationSpec = GetOrCrash(ExecutionSpec_->PipelineSpec->GetValue()->Computations, partition->ComputationId);
        jobSpec->FailureHandlerEnabled = ExecutionSpec_->PipelineSpec->GetValue()->FailureHandler->Enabled;
        jobSpec->ProgressMode = ExecutionSpec_->PipelineSpec->GetValue()->ExperimentalProgressMode;
        jobSpec->ExtendedComputationSpec = GetOrCrash(ExecutionSpec_->ExtendedPipelineSpec->GetValue()->Computations, partition->ComputationId);
        jobSpec->Job = job;
        jobSpec->Partition = partition;
        return jobSpec;
    }

    static THashMap<TJobId, TDynamicJobSpecPtr> BuildNewJobSpecs(
        const THashMap<TJobId, TDynamicJobSpecPtr>& oldDynamicJobSpecs,
        const THashMap<TJobId, TDynamicPartitionSpecPtr>& newDynamicComputationPartitionSpecs,
        const TExecutionSpecPtr& oldExecutionSpec,
        const TExecutionSpecPtr& newExecutionSpec)
    {
        YT_VERIFY(newExecutionSpec);
        THashMap<TJobId, TDynamicJobSpecPtr> result;
        for (const auto& [jobId, newDynamicComputationPartitionSpec] : newDynamicComputationPartitionSpecs) {
            const auto layoutJobIt = newExecutionSpec->Layout->Jobs.find(jobId);
            if (layoutJobIt == newExecutionSpec->Layout->Jobs.end()) {
                continue;
            }
            const auto& partition = GetOrCrash(newExecutionSpec->Layout->Partitions, layoutJobIt->second->PartitionId);

            auto oldDynamicJobSpec = GetOrDefault(oldDynamicJobSpecs, jobId);

            auto newDynamicJobSpec = New<TDynamicJobSpec>();

            if (oldDynamicJobSpec && oldExecutionSpec && oldExecutionSpec->DynamicPipelineSpec->GetVersion() == newExecutionSpec->DynamicPipelineSpec->GetVersion()) {
                newDynamicJobSpec->DynamicComputationSpec = oldDynamicJobSpec->DynamicComputationSpec;
            } else {
                newDynamicJobSpec->DynamicComputationSpec = NYTree::CloneYsonStruct(GetOrDefault(
                    newExecutionSpec->DynamicPipelineSpec->GetValue()->Computations,
                    partition->ComputationId,
                    New<TDynamicComputationSpec>()));
                const auto& state = newExecutionSpec->PipelineState->GetValue();
                if (state == EPipelineState::Stopped || state == EPipelineState::Draining) {
                    newDynamicJobSpec->DynamicComputationSpec->Draining = true;
                }
            }

            if (oldDynamicJobSpec &&
                AreNodesEqual(
                    ConvertToNode(oldDynamicJobSpec->DynamicComputationPartitionSpec),
                    ConvertToNode(newDynamicComputationPartitionSpec)))
            {
                newDynamicJobSpec->DynamicComputationPartitionSpec = oldDynamicJobSpec->DynamicComputationPartitionSpec;
            } else {
                newDynamicJobSpec->DynamicComputationPartitionSpec = newDynamicComputationPartitionSpec;
            }

            newDynamicJobSpec->FailureHandler = newExecutionSpec->DynamicPipelineSpec->GetValue()->FailureHandler;
            newDynamicJobSpec->Throttlers = newExecutionSpec->DynamicPipelineSpec->GetValue()->Throttlers;
            if (oldDynamicJobSpec &&
                oldDynamicJobSpec->Throttlers == newDynamicJobSpec->Throttlers &&
                oldDynamicJobSpec->FailureHandler == newDynamicJobSpec->FailureHandler &&
                oldDynamicJobSpec->DynamicComputationPartitionSpec == newDynamicJobSpec->DynamicComputationPartitionSpec &&
                oldDynamicJobSpec->DynamicComputationSpec == newDynamicJobSpec->DynamicComputationSpec)
            {
                newDynamicJobSpec = oldDynamicJobSpec;
            }

            result[jobId] = newDynamicJobSpec;
        }
        return result;
    }

    TJobInputProgress BuildInputProgress(const TComputationId& computationId, EPartitionState state) const
    {
        const auto& pipelineSpec = ExecutionSpec_->PipelineSpec->GetValue();
        const auto& inputIds = GetOrCrash(pipelineSpec->Computations, computationId)->InputStreamIds;
        if (pipelineSpec->ExperimentalProgressMode == EProgressMode::InflightWindows) {
            return BuildWindowInputProgress(inputIds, ExecutionSpec_->InputStreamsProgress->GetValue(), state, ExecutionSpecGeneration_);
        }

        auto traverse = New<TToPartitionTraverseData>();
        for (const auto& streamId : inputIds) {
            if (state == EPartitionState::Executing || state == EPartitionState::Completing) {
                traverse->InputStreams[streamId] = GetOrCrash(ExecutionSpec_->InputStreamsTraverse->GetValue(), streamId);
            } else if (state == EPartitionState::Interrupting) {
                auto streamTraverse = GetOrCrash(ExecutionSpec_->InputStreamsTraverse->GetValue(), streamId);
                auto streamSpec = GetOrCrash(ExecutionSpec_->PipelineSpec->GetValue()->Streams, streamId);
                traverse->InputStreams[streamId] = MakeCompletedStreamTraverseData(
                    streamTraverse->Epoch,
                    /*systemWatermark*/ streamTraverse->SystemWatermark,
                    /*eventWatermark*/ streamTraverse->SystemWatermark);
            } else {
                YT_TLOG_FATAL("Unexpected partition state")
                    .With("PartitionState", state);
            }
        }
        return traverse;
    }

    TWatermarkStatePtr BuildWatermarkState(const TComputationId& /*computationId*/) const
    {
        return ExecutionSpec_->WatermarkState->GetValue();
    }

    void BuildOrchid(IYsonConsumer* consumer)
    {
        YT_ASSERT_THREAD_AFFINITY(Control);

        THashMap<TJobId, TJobOrchidStatePtr> jobStates;
        jobStates.reserve(JobIdToRuntimeState_.size());
        for (const auto& [jobId, state] : JobIdToRuntimeState_) {
            jobStates.emplace(jobId, state.Job->GetOrchidState());
        }

        // clang-format off
        BuildYsonFluently(consumer)
            .BeginMap()
                .Item("jobs").Value(jobStates)
                .OptionalItem("buffer_diagnostics", BufferStateManager_->GetDiagnostics())
            .EndMap();
        // clang-format on
    }
};

////////////////////////////////////////////////////////////////////////////////

IJobTrackerPtr CreateJobTracker(TJobTrackerContextPtr context)
{
    return New<TJobTracker>(std::move(context));
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow::NWorker
