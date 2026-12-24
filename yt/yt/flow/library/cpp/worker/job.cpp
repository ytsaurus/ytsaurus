#include "job.h"

#include "lineage_tracker.h"

#include "buffer_state_manager.h"
#include "input_buffer.h"
#include "job_spec.h"

#include "message_distributor.h"
#include "private.h"
#include <yt/yt/flow/library/cpp/computation/stores/output_store.h>

#include <yt/yt/flow/library/cpp/common/computation.h>
#include <yt/yt/flow/library/cpp/common/distributing_tracker.h>
#include <yt/yt/flow/library/cpp/common/flow_view.h>
#include <yt/yt/flow/library/cpp/common/job_status.h>
#include <yt/yt/flow/library/cpp/common/message.h>
#include <yt/yt/flow/library/cpp/common/registry.h>
#include <yt/yt/flow/library/cpp/common/resource.h>
#include <yt/yt/flow/library/cpp/common/resource_manager.h>
#include <yt/yt/flow/library/cpp/common/schema.h>
#include <yt/yt/flow/library/cpp/common/spec.h>

#include <yt/yt/flow/library/cpp/common/message_migration.h>
#include <yt/yt/flow/library/cpp/common/stream_spec_storage.h>

#include <yt/yt/flow/library/cpp/distributed_throttler/factory.h>

#include <yt/yt/flow/library/cpp/misc/counter.h>
#include <yt/yt/flow/library/cpp/misc/remedian_splitter.h>
#include <yt/yt/flow/library/cpp/status_profiler/status_profiler.h>

#include <yt/yt/flow/library/cpp/native_client/public.h>

#include <yt/yt/client/api/client.h>
#include <yt/yt/client/api/transaction.h>

#include <yt/yt/core/ypath/helpers.h>

#include <yt/yt/core/actions/bind.h>
#include <yt/yt/core/actions/cancelable_context.h>
#include <yt/yt/core/actions/future.h>
#include <yt/yt/core/actions/invoker_util.h>

#include <yt/yt/core/concurrency/delayed_executor.h>
#include <yt/yt/core/concurrency/fair_share_thread_pool.h>
#include <yt/yt/core/concurrency/nonblocking_queue.h>
#include <yt/yt/core/concurrency/serialized_invoker.h>
#include <yt/yt/core/concurrency/thread_affinity.h>

#include <yt/yt/core/misc/error.h>
#include <yt/yt/core/misc/finally.h>

#include <yt/yt/core/utilex/random.h>

#include <yt/yt/library/heavy_hitters/misra_gries.h>

#include <library/cpp/yt/string/guid.h>

#include <library/cpp/iterator/zip.h>

namespace NYT::NFlow::NWorker {

using namespace NApi;
using namespace NConcurrency;
using NYT::ToProto;

////////////////////////////////////////////////////////////////////////////////

using TKeyHeavyHittersCounter = TMisraGriesHeavyHitters<TKey>;
using TKeyHeavyHittersCounterPtr = TIntrusivePtr<TKeyHeavyHittersCounter>;

////////////////////////////////////////////////////////////////////////////////

class TJob;
class TComputationRunContext;

////////////////////////////////////////////////////////////////////////////////

void TJobOrchidState::Register(TRegistrar registrar)
{
    registrar.Parameter("committed_epoch_count", &TThis::CommittedEpochCount)
        .Default();
    registrar.Parameter("input_streams", &TThis::InputStreams)
        .Default();
    registrar.Parameter("output_streams", &TThis::OutputStreams)
        .Default();
}

////////////////////////////////////////////////////////////////////////////////

namespace {

TError MakeExecutionInterruptedError()
{
    return TError("Job execution has been interrupted");
}

} // namespace

////////////////////////////////////////////////////////////////////////////////

class TComputationRunContext
    : public IComputationRunContext
{
public:
    explicit TComputationRunContext(TWeakPtr<TJob> job);

    TFuture<std::vector<TInputMessageConstPtr>> GetNextBatch(const THashSet<TStreamId>& allowedStreams) override;
    TFuture<THashMap<TStreamId, TInflightMetricsPtr>> GetInputInflightMetrics() override;
    void RegisterSourceMessages(i64 count) override;
    void MarkPersisted(std::span<const TMessageId> messageIds) override;
    void MarkDeduplicated(std::span<const TMessageId> messageIds) override;
    void RegisterOutputMessages(
        std::span<const TOutputMessageConstPtr> messages,
        std::span<TDistributingTracker> trackers) override;
    void Commit() override;
    TSystemTimestamp GetInputOrderingKey() const override;

private:
    const TWeakPtr<TJob> Job_;
};

////////////////////////////////////////////////////////////////////////////////

class TJob
    : public IJob
{
public:
    TJob(
        TJobContextPtr jobContext,
        TJobStreamLimitUsageStates streamLimitUsageStates,
        i64 specGeneration,
        TJobSpecPtr jobSpec,
        TDynamicJobSpecPtr dynamicJobSpec,
        TJobInputProgress inputProgress,
        TWatermarkStatePtr watermarkState)
        : JobContext_(std::move(jobContext))
        , StreamLimitUsageStates_(std::move(streamLimitUsageStates))
        , SpecGeneration_(specGeneration)
        , JobSpec_(std::move(jobSpec))
        , DynamicJobSpec_(std::move(dynamicJobSpec))
        , InputProgress_(std::move(inputProgress))
        , WatermarkState_(std::move(watermarkState))
        , Logger(
            WorkerLogger()
                .WithTag("JobId", JobSpec_->Job->JobId)
                .WithTag("PartitionId", JobSpec_->Partition->PartitionId)
                .WithTag("ComputationId", JobSpec_->Partition->ComputationId))
        , Profiler(
            WorkerProfiler()
                .WithTag("computation_id", JobSpec_->Partition->ComputationId.Underlying())
                .WithPrefix("/computation"))
        , JobRootStatusProfiler_(CreateStatusProfiler(JobContext_->ControlSerializedInvoker, Logger, {}, WorkerProfiler()))
        , ThrottlerFactory_(JobContext_->ThrottlerFactory->CreateFactoryForComputation(
            ToString(JobSpec_->Job->JobId),
            JobRootStatusProfiler_->WithPrefix("/throttlers"),
            Logger.WithTag("Factory", "Throttler"),
            Profiler.WithPrefix("/throttlers"),
            std::string(JobSpec_->Partition->ComputationId.Underlying())))
        , Distributor_(JobContext_->MessageDistributor)
        , InputBuffer_(
            CreateInputBuffer(
                JobSpec_->Job->JobId,
                StreamLimitUsageStates_.Input,
                StreamLimitUsageStates_.InputOfferedRateEstimators,
                JobSpec_->ComputationSpec,
                JobSpec_->Partition->ComputationId,
                DynamicJobSpec_->DynamicComputationSpec,
                JobContext_->InputBufferPoolInvoker,
                Profiler))
        , ControlSerializedInvoker_(JobContext_->ControlSerializedInvoker)
        , JobSerializedInvoker_(JobContext_->SerializedInvoker)
        , EvaluatorCache_(JobContext_->EvaluatorCache)
        , MetricsInvoker_(NConcurrency::CreateSerializedInvoker(JobContext_->PoolInvoker))
        , GlobalHeavyHittersCounter_(CreateGlobalHeavyHitterCounter(JobSpec_->ComputationSpec))
        , StreamHeavyHittersCounters_(CreateStreamHeavyHitterCounters(JobSpec_->ComputationSpec))
        , GlobalInputBytesCounter_(CreateGlobalInputBytesCounter(JobSpec_->ComputationSpec))
        , StreamInputBytesCounters_(CreateStreamInputBytesCounters(JobSpec_->ComputationSpec))
        , JobInputMetrics_(New<TNodeInputMetrics>())
    {
        YT_VERIFY(
            JobSpec_->Partition->State == EPartitionState::Executing ||
            JobSpec_->Partition->State == EPartitionState::Completing ||
            JobSpec_->Partition->State == EPartitionState::Interrupting);

        CancelableContext_->SubscribeCanceled(BIND_NO_PROPAGATE(&TJob::StopSync, MakeWeak(this))
                .Via(ControlSerializedInvoker_));

        ThrottlerFactory_->SetQuotaClasses(DynamicJobSpec_->DynamicComputationSpec->GetThrottlerQuotaClasses());

        ReconfigureInputBuffer(/*specChanged*/ false);
    }

    TFuture<void> Start() override
    {
        YT_ASSERT_THREAD_AFFINITY_ANY();

        return BIND_NO_PROPAGATE(&TJob::StartSync, MakeWeak(this))
            .AsyncVia(ControlSerializedInvoker_)
            .Run()
            .ToUncancelable();
    }

    void StartSync()
    {
        YT_ASSERT_SERIALIZED_INVOKER_AFFINITY(ControlSerializedInvoker_);

        YT_VERIFY(!ExecutorFiberFuture_, "Job cannot be started twice");

        StartTime_ = TInstant::Now();
        YT_TLOG_INFO("Job execution started");

        ExecutorFiberFuture_ = BIND(&TJob::ExecutorFiber, MakeStrong(this))
            .AsyncVia(JobSerializedInvoker_)
            .Run()
            .ToImmediatelyCancelable();
        ExecutorFiberFuture_.Subscribe(BIND([this, this_ = MakeStrong(this)] (const TError& result) {
            if (result.IsOK()) {
                YT_TLOG_INFO("Job execution completed")
                    .With(result);
            } else if (result.FindMatching(EErrorCode::GracefulShutdown)) {
                // Graceful rebalance signals job completion via a typed error (the controller then
                // recreates the job on the target worker). This is a normal lifecycle event, not a
                // failure, so log it at Info like an ordinary completion rather than at Error.
                YT_TLOG_INFO("Job finished by graceful shutdown signal")
                    .With(result);
            } else {
                YT_TLOG_ERROR("Job execution failed")
                    .With(result);
            }

            InitializePromise_.TrySet(result);
            IsFinished_ = true;
            FinishTime_ = TInstant::Now();
            ResultError_ = result;
            CancelableContext_->Cancel(result.IsOK()
                    ? TError(NYT::EErrorCode::Canceled, "Job execution finished")
                    : result);
        }).Via(ControlSerializedInvoker_));
    }

    TFuture<void> Reconfigure(i64 specGeneration, TDynamicJobSpecPtr dynamicJobSpec) override
    {
        YT_ASSERT_THREAD_AFFINITY_ANY();

        YT_TLOG_DEBUG("Scheduled job reconfigure");

        ReconfigureFuture_ = ReconfigureFuture_
            .Apply(BIND_NO_PROPAGATE(&TJob::ReconfigureSync, MakeWeak(this), specGeneration, dynamicJobSpec)
                    .AsyncVia(ControlSerializedInvoker_))
            .ToUncancelable();

        return ReconfigureFuture_;
    }

    void ReconfigureSync(i64 specGeneration, TDynamicJobSpecPtr dynamicJobSpec)
    {
        YT_ASSERT_SERIALIZED_INVOKER_AFFINITY(ControlSerializedInvoker_);

        YT_TLOG_DEBUG("Job reconfiguration started")
            .With("OldSpecGeneration", SpecGeneration_)
            .With("NewSpecGeneration", specGeneration)
            .With("Draining", dynamicJobSpec->DynamicComputationSpec->Draining);

        const bool specChanged = *DynamicJobSpec_->DynamicComputationSpec != *dynamicJobSpec->DynamicComputationSpec;
        SpecGeneration_ = specGeneration;
        DynamicJobSpec_ = std::move(dynamicJobSpec);
        YT_VERIFY(InitializePromise_.IsSet());

        auto dynamicComputationContext = New<TDynamicComputationContext>();
        dynamicComputationContext->SpecGeneration = SpecGeneration_;
        dynamicComputationContext->DynamicComputationSpec = DynamicJobSpec_->DynamicComputationSpec;
        dynamicComputationContext->DynamicPartitionSpec = DynamicJobSpec_->DynamicComputationPartitionSpec;
        dynamicComputationContext->FailureHandler = DynamicJobSpec_->FailureHandler;
        dynamicComputationContext->Throttlers = DynamicJobSpec_->Throttlers;
        ThrottlerFactory_->SetQuotaClasses(DynamicJobSpec_->DynamicComputationSpec->GetThrottlerQuotaClasses());
        YT_VERIFY(Computation_);
        Computation_->Reconfigure(dynamicComputationContext);

        ReconfigureInputBuffer(specChanged);

        YT_TLOG_DEBUG("Job reconfiguration completed")
            .With("Draining", DynamicJobSpec_->DynamicComputationSpec->Draining);
    }

    TFuture<void> UpdateWatermarkState(TWatermarkStatePtr watermarkState) override
    {
        YT_ASSERT_THREAD_AFFINITY_ANY();

        ReconfigureFuture_ = ReconfigureFuture_
            .Apply(BIND_NO_PROPAGATE(&TJob::UpdateWatermarkStateSync, MakeWeak(this), watermarkState)
                    .AsyncVia(ControlSerializedInvoker_))
            .ToUncancelable();

        return ReconfigureFuture_;
    }

    void UpdateWatermarkStateSync(TWatermarkStatePtr watermarkState)
    {
        YT_ASSERT_SERIALIZED_INVOKER_AFFINITY(ControlSerializedInvoker_);

        YT_TLOG_DEBUG("Watermark state updated");
        WatermarkState_ = std::move(watermarkState);
        YT_VERIFY(InitializePromise_.IsSet());
        Computation_->UpdateWatermarkState(WatermarkState_);
    }

    TFuture<void> UpdateInputProgress(TJobInputProgress progress) override
    {
        YT_ASSERT_THREAD_AFFINITY_ANY();

        ReconfigureFuture_ = ReconfigureFuture_
            .Apply(BIND_NO_PROPAGATE(&TJob::UpdateInputProgressSync, MakeWeak(this), Passed(std::move(progress)))
                    .AsyncVia(ControlSerializedInvoker_))
            .ToUncancelable();

        return ReconfigureFuture_;
    }

    void UpdateInputProgressSync(TJobInputProgress progress)
    {
        YT_ASSERT_SERIALIZED_INVOKER_AFFINITY(ControlSerializedInvoker_);

        YT_VERIFY(InitializePromise_.IsSet());

        InputProgress_ = std::move(progress);
        SetInputProgress(Computation_, InputProgress_);
        ReconfigureInputBuffer(/*specChanged*/ false);

        YT_TLOG_DEBUG("Input progress updated");
    }

    void UpdateMessageTransferingInfo(TMessageTransferingInfoPtr messageTransferingInfo) override
    {
        YT_ASSERT_THREAD_AFFINITY_ANY();
        InputBuffer_->UpdateMessageTransferingInfo(messageTransferingInfo);
    }

    const TCancelableContextPtr& GetCancelableContext() const override
    {
        return CancelableContext_;
    }

    void Stop() override
    {
        YT_ASSERT_THREAD_AFFINITY_ANY();

        CancelableContext_->Cancel(MakeExecutionInterruptedError());
    }

    void StopSync(const TError& error)
    {
        YT_ASSERT_SERIALIZED_INVOKER_AFFINITY(ControlSerializedInvoker_);

        if (!ExecutorFiberFuture_ || IsFinished_) {
            return;
        }
        YT_TLOG_INFO("Job stopping")
            .With(error);
        ExecutorFiberFuture_.Cancel(error);
    }

    TJobId GetJobId() override
    {
        YT_ASSERT_THREAD_AFFINITY_ANY();

        return JobSpec_->Job->JobId;
    }

    TComputationId GetComputationId() override
    {
        YT_ASSERT_THREAD_AFFINITY_ANY();

        return JobSpec_->Partition->ComputationId;
    }

    IInputBufferPtr GetInputBuffer() override
    {
        YT_ASSERT_THREAD_AFFINITY_ANY();

        return InputBuffer_;
    }

    TJobRuntimeCountersPtr GetRuntimeCounters() override
    {
        YT_ASSERT_THREAD_AFFINITY_ANY();

        return RuntimeCounters_;
    }

    TSystemTimestamp GetInputOrderingKey()
    {
        YT_ASSERT_THREAD_AFFINITY_ANY();

        return InputBuffer_->GetMinOrderingKey();
    }

    TFuture<TWorkerJobStatusPtr> GetStatus(TProtobufArenaPtr arena) override
    {
        YT_ASSERT_THREAD_AFFINITY_ANY();

        return BIND_NO_PROPAGATE(&TJob::GetStatusSync, MakeStrong(this), std::move(arena))
            .AsyncVia(ControlSerializedInvoker_)
            .Run()
            .ToUncancelable();
    }

    TWorkerJobStatusPtr GetStatusSync(const TProtobufArenaPtr& arena)
    {
        YT_ASSERT_SERIALIZED_INVOKER_AFFINITY(ControlSerializedInvoker_);

        auto status = CreateWorkerJobStatus(arena);
        ToProto(status->mutable_job_id(), GetJobId());
        status->set_is_finished(IsFinished_);
        status->set_start_time(StartTime_.MicroSeconds());
        if (FinishTime_) {
            status->set_finish_time(FinishTime_->MicroSeconds());
        }
        auto now = TInstant::Now();
        status->set_update_time(now.MicroSeconds());
        status->set_epoch(SpecGeneration_);
        if (!ResultError_.IsOK()) {
            ToProto(status->mutable_error(), ResultError_);
        }

        if (InitializePromise_.IsSetOK()) {
            try {
                auto computationStatus = Computation_->GetStatus();
                if (!computationStatus->InflightHistory.empty()) {
                    Computation_->TrimInflightHistory(computationStatus->InflightHistory.back()->CommitTimestamp);
                }
                FillJobStatus(status.get(), *computationStatus, JobSpec_->ProgressMode);
                RuntimeCounters_->NonEmptyIterationCount.store(computationStatus->NonEmptyIterationCount);
                if (status->has_traverse()) {
                    YT_TLOG_INFO("Report status")
                        .With("TraverseData", ConvertToYsonString(status->traverse(), NYson::EYsonFormat::Text));
                }
                if (status->has_traverse() || !status->stream_reports().ids().empty()) {
                    if (!FirstProgressReportTime_) {
                        FirstProgressReportTime_ = now;
                    }
                    status->set_inited_time(FirstProgressReportTime_->MicroSeconds());

                    if (!JobSpec_->ComputationSpec->InputStreamIds.empty()) {
                        TNodeInputMetricsPtr metrics;
                        {
                            auto guard = Guard(Lock_);
                            metrics = JobInputMetrics_;
                        }
                        ToProto(status->mutable_input_metrics(), *metrics);
                    }
                }
                for (const auto& [component, error] : JobRootStatusProfiler_->GetStatus().Errors) {
                    ToProto(&(*status->mutable_retryable_errors())[component], error);
                }

                // Limit/Used/Pending/Demand are all reported in inflated bytes (raw payload plus the
                // per-message technical cost), so back-pressure and status read in the same units.
                auto fillBufferLimits = [] (const auto& name, const NFlow::TStreamLimitUsageStateMap& states, auto* allLimits) {
                    if (states.empty()) {
                        return;
                    }
                    auto* limits = (*allLimits)[std::string(name)].mutable_streams();
                    for (const auto& [streamId, state] : states) {
                        auto usage = state->Read();
                        auto& limit = (*limits)[std::string(streamId.Underlying())];
                        limit.set_limit(state->GetLimitBytes());
                        limit.set_used(usage.GetInflatedInflightBytes(state->GetInflationPerMessage()));
                        limit.set_pending(usage.PendingInflatedBytes);
                        if (auto demand = state->GetDemandBytes()) {
                            limit.set_demand(*demand);
                        } else {
                            limit.clear_demand();
                        }
                    }
                };

                fillBufferLimits(InputBufferBytesLimitType, StreamLimitUsageStates_.Input, status->mutable_input_limits());
                fillBufferLimits(OutputBufferBytesLimitType, StreamLimitUsageStates_.Output, status->mutable_output_limits());
            } catch (const std::exception& ex) {
                auto error = TError(ex);
                ToProto(status->mutable_error(), error);
                status->clear_traverse();
                status->clear_inflight_history();
                status->clear_stream_ids();
                status->clear_stream_reports();
                CancelableContext_->Cancel(error);
            }
        }

        return status;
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
        state->CommittedEpochCount = CommittedEpochCount_.load(std::memory_order::relaxed);
        state->InputStreams = readStreamUsages(StreamLimitUsageStates_.Input);
        state->OutputStreams = readStreamUsages(StreamLimitUsageStates_.Output);
        return state;
    }

    void RegisterSourceMessages(i64 count)
    {
        RuntimeCounters_->InputMessageCount.fetch_add(count);
    }

    TFuture<std::vector<TInputMessageConstPtr>> GetNextBatch(const THashSet<TStreamId>& allowedStreams)
    {
        YT_ASSERT_THREAD_AFFINITY_ANY();

        if (JobSpec_->ComputationSpec->InputStreamIds.empty()) {
            return MakeFuture(std::vector<TInputMessageConstPtr>{});
        }

        return InputBuffer_->GetInputBatch(allowedStreams)
            .AsUnique()
            .Apply(BIND([weakThis = MakeWeak(this)] (TErrorOr<std::vector<TInputMessageConstPtr>>&& errorOrMessages) -> std::vector<TInputMessageConstPtr> {
                if (auto this_ = weakThis.Lock()) {
                    auto inputMessages = std::move(errorOrMessages).ValueOrThrow();
                    // Input metrics only drive repartition, so compute them off the fetch critical
                    // path: the executor fiber must not block on the per-key sketch work.
                    // TODO(pechatnov): hand the batch over as a shared range instead of copying the
                    // vector, which bumps every message's ref-count just to pass it to the metrics task.
                    this_->MetricsInvoker_->Invoke(
                        BIND([this_, batch = inputMessages] {
                            this_->RegisterInputBatch(batch);
                        }));
                    return inputMessages;
                } else {
                    THROW_ERROR_EXCEPTION(MakeExecutionInterruptedError());
                }
            }).AsyncVia(JobContext_->PoolInvoker));
    }

    TFuture<THashMap<TStreamId, TInflightMetricsPtr>> GetInputInflightMetrics()
    {
        YT_ASSERT_SERIALIZED_INVOKER_AFFINITY(JobSerializedInvoker_);

        FlushInputAcknowledgements();
        return InputBuffer_->GetInflightMetrics();
    }

    void MarkPersisted(std::span<const TMessageId> messageIds)
    {
        EnqueueAcknowledgements(messageIds, /*reportProcessed*/ true);
    }

    void MarkDeduplicated(std::span<const TMessageId> messageIds)
    {
        EnqueueAcknowledgements(messageIds, /*reportProcessed*/ false);
    }

    void EnqueueAcknowledgements(
        std::span<const TMessageId> messageIds,
        bool reportProcessed)
    {
        YT_ASSERT_THREAD_AFFINITY_ANY();

        if (messageIds.empty()) {
            return;
        }

        // Auto-batching of persisted messages.
        bool queueWasEmpty = false;
        {
            auto guard = Guard(MarkPersistedQueueLock_);
            queueWasEmpty = MarkPersistedQueue_.empty() && DuplicateAcknowledgementQueue_.empty();
            auto& queue = reportProcessed
                ? MarkPersistedQueue_
                : DuplicateAcknowledgementQueue_;
            queue.insert(queue.end(), messageIds.begin(), messageIds.end());
        }
        if (queueWasEmpty) {
            JobSerializedInvoker_->Invoke(BIND_NO_PROPAGATE(
                &TJob::FlushInputAcknowledgements,
                MakeStrong(this)));
        }
    }

    void FlushInputAcknowledgements()
    {
        YT_ASSERT_SERIALIZED_INVOKER_AFFINITY(JobSerializedInvoker_);

        std::deque<TMessageId> queuedMessageIds;
        std::deque<TMessageId> duplicateMessageIds;
        {
            auto guard = Guard(MarkPersistedQueueLock_);
            std::swap(queuedMessageIds, MarkPersistedQueue_);
            std::swap(duplicateMessageIds, DuplicateAcknowledgementQueue_);
        }
        if (!queuedMessageIds.empty()) {
            InputBuffer_->MarkPersisted(std::move(queuedMessageIds));
        }
        if (!duplicateMessageIds.empty()) {
            InputBuffer_->MarkDeduplicated(std::move(duplicateMessageIds));
        }
    }

    void RegisterOutputMessages(
        std::span<const TOutputMessageConstPtr> messages,
        std::span<TDistributingTracker> trackers)
    {
        YT_VERIFY(messages.size() == trackers.size());
        auto guard = Guard(DistributingLock_);
        for (int i = 0; i < std::ssize(messages); ++i) {
            const auto& message = messages[i];
            auto& tracker = trackers[i];
            auto it = JobSpec_->ExtendedComputationSpec->Subscribers.find(message->StreamId);
            if (it == JobSpec_->ExtendedComputationSpec->Subscribers.end() || it->second.empty()) {
                continue;
            }
            for (const auto& computationId : it->second) {
                DistributingQueue_.push_back(TDistributorOutputMessage{
                    .ComputationId = computationId,
                    .Message = message,
                    .OnDistributed = tracker.AddDestination(),
                });
            }
        }
    }

    void Commit()
    {
        if (StreamLimitUsageStates_.IOTracker) {
            StreamLimitUsageStates_.IOTracker->Commit();
        }

        CommittedEpochCount_.fetch_add(1, std::memory_order::relaxed);
        std::deque<TDistributorOutputMessage> toDistribute;
        {
            auto guard = Guard(DistributingLock_);
            std::swap(toDistribute, DistributingQueue_);
        }
        if (toDistribute.empty()) {
            return;
        }
        Distributor_->DistributeOutputMessages(
            GetJobId(),
            std::move(toDistribute));
    }

private:
    const TJobContextPtr JobContext_;
    const TJobStreamLimitUsageStates StreamLimitUsageStates_;
    i64 SpecGeneration_;
    const TJobSpecPtr JobSpec_;
    TDynamicJobSpecPtr DynamicJobSpec_;
    TJobInputProgress InputProgress_;
    bool AllInputsDrained_ = false;
    TWatermarkStatePtr WatermarkState_;

    TPromise<void> InitializePromise_ = NewPromise<void>();
    // Can be used after InitializePromise_ is set successfully.
    IComputationPtr Computation_ = nullptr;
    TFuture<void> ReconfigureFuture_ = InitializePromise_.ToFuture();
    std::atomic<i64> CommittedEpochCount_ = 0;

    const NLogging::TLogger Logger;
    const NProfiling::TProfiler Profiler;
    const IStatusProfilerPtr JobRootStatusProfiler_;
    const NDistributedThrottler::IJobThrottlerFactoryPtr ThrottlerFactory_;

    const IMessageDistributorPtr Distributor_;

    const IInputBufferPtr InputBuffer_;
    const IInvokerPtr ControlSerializedInvoker_;
    const IInvokerPtr JobSerializedInvoker_;
    const NQueryClient::IColumnEvaluatorCachePtr EvaluatorCache_;

    const TCancelableContextPtr CancelableContext_ = New<TCancelableContext>();

    TInstant StartTime_;
    std::optional<TInstant> FirstProgressReportTime_;

    bool IsFinished_ = false;
    std::optional<TInstant> FinishTime_;
    TError ResultError_;

    TFuture<void> ExecutorFiberFuture_;

    // #JobSerializedInvoker_ initializes #RemedianSplitter_ before #IComputation::Run().
    // #MetricsInvoker_ serializes subsequent sketch updates off the executor fiber.
    const IInvokerPtr MetricsInvoker_;
    TKeyHeavyHittersCounterPtr GlobalHeavyHittersCounter_;
    THashMap<TStreamId, TKeyHeavyHittersCounterPtr> StreamHeavyHittersCounters_;
    TSimpleEmaCounter GlobalInputBytesCounter_;
    THashMap<TStreamId, TSimpleEmaCounter> StreamInputBytesCounters_;
    std::optional<TRemedianSplitter<TKey>> RemedianSplitter_;
    YT_DECLARE_SPIN_LOCK(TSpinLock, Lock_);
    TNodeInputMetricsPtr JobInputMetrics_;
    const TJobRuntimeCountersPtr RuntimeCounters_ = New<TJobRuntimeCounters>();

    struct TDeliveryLogEntry
    {
        TMessageId MessageId;
        std::optional<TMessage> Message;
        TComputationId DestinationComputation;
    };

    DECLARE_THREAD_AFFINITY_SLOT(ControlThread);

    YT_DECLARE_SPIN_LOCK(TSpinLock, DistributingLock_);
    std::deque<TDistributorOutputMessage> DistributingQueue_;

    YT_DECLARE_SPIN_LOCK(TSpinLock, MarkPersistedQueueLock_);
    std::deque<TMessageId> MarkPersistedQueue_;
    std::deque<TMessageId> DuplicateAcknowledgementQueue_;

private:
    void ExecutorFiber()
    {
        YT_ASSERT_SERIALIZED_INVOKER_AFFINITY(JobSerializedInvoker_);

        if (CancelableContext_->IsCanceled()) {
            CancelableContext_->GetCancelationError()
                .ThrowOnError();
        }

        YT_TLOG_INFO("Computation construction started");
        Computation_ = CreateComputation(
            SpecGeneration_,
            JobSpec_,
            DynamicJobSpec_,
            WatermarkState_,
            InputProgress_,
            JobContext_,
            JobSerializedInvoker_,
            JobContext_->PoolInvoker,
            Logger,
            Profiler,
            JobRootStatusProfiler_);

        const auto partitioning = DynamicPointerCast<TPartitioningSpec>(Computation_->GetParametersBase());
        if (auto pivotFinder = JobSpec_->ComputationSpec->ResolvePivotFinder(partitioning)) {
            RemedianSplitter_.emplace(pivotFinder->PartCount, pivotFinder->WindowSize);
        }

        // Cancellation may finish the executor future before initialization returns.
        InitializePromise_.TrySet();
        YT_TLOG_INFO("Computation::Run started");
        auto context = New<TComputationRunContext>(MakeWeak(this));
        Computation_->Run(context);
        YT_TLOG_INFO("Computation::Run completed");
    }

    void RegisterInputBatch(const std::vector<TInputMessageConstPtr>& messages)
    {
        if (messages.empty()) {
            return;
        }
        RuntimeCounters_->InputMessageCount.fetch_add(std::ssize(messages));

        auto now = TInstant::Now();

        struct TStreamState
        {
            std::vector<TKey> Keys;
            i64 Bytes = 0;
        };

        THashMap<TStreamId, TStreamState> streamStates;
        for (const auto& message : messages) {
            auto& streamState = streamStates[message->StreamId];
            streamState.Keys.push_back(message->Key);
            streamState.Bytes += message->ByteSize;
        }

        i64 totalBytes = 0;
        for (const auto& [streamId, streamState] : streamStates) {
            totalBytes += streamState.Bytes;
            GetOrCrash(StreamInputBytesCounters_, streamId).Inc(streamState.Bytes, now);
        }
        GlobalInputBytesCounter_.Inc(totalBytes, now);

        std::vector<TKey> allKeys;
        for (const auto& [streamId, streamState] : streamStates) {
            GetOrCrash(StreamHeavyHittersCounters_, streamId)->Register(streamState.Keys, now);
            for (auto& key : streamState.Keys) {
                allKeys.push_back(key);
            }
        }
        GlobalHeavyHittersCounter_->Register(allKeys, now);

        auto inputMetrics = New<TNodeInputMetrics>();
        auto globalStats = GlobalHeavyHittersCounter_->GetStatistics(now);
        inputMetrics->Global.MessagesPerSecond = globalStats.Total;
        inputMetrics->Global.BytesPerSecond = GlobalInputBytesCounter_.GetDecayedRate(now).value_or(0);
        for (const auto& [key, fraction] : globalStats.Fractions) {
            inputMetrics->Global.HeavyHitters.emplace_back(fraction, key);
        }

        if (RemedianSplitter_) {
            for (auto& key : allKeys) {
                RemedianSplitter_->Push(std::move(key));
            }
            allKeys.clear();
            if (RemedianSplitter_->IsResultReady()) {
                inputMetrics->Global.Pivots = RemedianSplitter_->Result();
            }
        }

        for (const auto& [streamId, counter] : StreamHeavyHittersCounters_) {
            auto stats = counter->GetStatistics(now);
            inputMetrics->Streams[streamId].MessagesPerSecond = stats.Total;
            for (const auto& [key, fraction] : stats.Fractions) {
                inputMetrics->Streams[streamId].HeavyHitters.emplace_back(fraction, key);
            }
        }
        for (const auto& [streamId, counter] : StreamInputBytesCounters_) {
            inputMetrics->Streams[streamId].BytesPerSecond = counter.GetDecayedRate(now).value_or(0);
        }

        {
            auto guard = Guard(Lock_);
            std::swap(JobInputMetrics_, inputMetrics);
        }
    }

    IComputationPtr CreateComputation(
        i64 specGeneration,
        const TJobSpecPtr& jobSpec,
        const TDynamicJobSpecPtr& dynamicJobSpec,
        const TWatermarkStatePtr& watermarkState,
        const TJobInputProgress& inputProgress,
        const TJobContextPtr& jobContext,
        const IInvokerPtr& jobSerializedInvoker,
        const IInvokerPtr& jobPoolInvoker,
        const NLogging::TLogger& logger,
        const NProfiling::TProfiler& profiler,
        const IStatusProfilerPtr& statusProfiler)
    {
        auto computationContext = New<TComputationContext>();
        computationContext->ComputationSpec = jobSpec->ComputationSpec;
        if (jobSpec->ExtendedComputationSpec) {
            computationContext->FrontierDeduplicationInputStreamIds = jobSpec->ExtendedComputationSpec->FrontierDeduplicationInputStreamIds;
        }
        computationContext->FailureHandlerEnabled = jobSpec->FailureHandlerEnabled;
        computationContext->ProgressMode = jobSpec->ProgressMode;
        computationContext->FlowCoreTarget = jobContext->FlowCoreTarget;
        computationContext->ClientsCache = jobContext->ClientsCache;
        computationContext->PipelinePath = jobContext->PipelinePath;
        computationContext->Partition = jobSpec->Partition;
        computationContext->Job = jobSpec->Job;
        computationContext->JobCancelableContext = CancelableContext_;
        computationContext->SerializedInvoker = jobSerializedInvoker;
        computationContext->PoolInvoker = jobPoolInvoker;
        computationContext->Logger = logger;
        computationContext->Profiler = profiler;
        computationContext->StatusProfiler = statusProfiler;
        computationContext->ClockClusterTag = jobContext->ClockClusterTag;
        computationContext->EvaluatorCache = jobContext->EvaluatorCache;
        computationContext->ConverterCache = jobContext->ConverterCache;
        computationContext->LoadThroughputThrottler = jobContext->LoadThroughputThrottler;
        computationContext->TimerPageCatalogue = jobContext->TimerPageCatalogue;
        computationContext->PartitionBufferState = jobContext->PartitionBufferState;
        computationContext->StreamSpecStorage = jobContext->StreamSpecStorage;
        computationContext->JobStateCache = jobContext->JobStateCache;
        computationContext->ExternalMetricsReporter = jobContext->ExternalMetricsReporter;
        computationContext->HttpClient = jobContext->HttpClient;
        computationContext->HttpsClient = jobContext->HttpsClient;
        computationContext->Poller = jobContext->Poller;
        computationContext->JobLineageTracker = CreateJobLineageTracker(
            jobContext->LineageTracker,
            jobSpec->Partition->ComputationId,
            jobSpec->ComputationSpec,
            StreamLimitUsageStates_.IOTracker);
        auto dynamicComputationContext = New<TDynamicComputationContext>();
        dynamicComputationContext->SpecGeneration = specGeneration;
        dynamicComputationContext->DynamicComputationSpec = dynamicJobSpec->DynamicComputationSpec;
        dynamicComputationContext->DynamicPartitionSpec = dynamicJobSpec->DynamicComputationPartitionSpec;
        dynamicComputationContext->FailureHandler = dynamicJobSpec->FailureHandler;
        dynamicComputationContext->Throttlers = dynamicJobSpec->Throttlers;

        THashSet<TResourceInstanceId> requiredResourceIds;
        for (const auto& [resourceId, resourceDescription] : jobSpec->ComputationSpec->RequiredResourceIds) {
            if (!resourceDescription->Worker) {
                continue;
            }

            const auto binding = jobContext->ResourceInstanceIds.find(resourceId);
            THROW_ERROR_EXCEPTION_UNLESS(binding != jobContext->ResourceInstanceIds.end(),
                "Job %v has no instance binding for resource %v",
                jobSpec->Job->JobId,
                resourceId);
            const auto instanceId = binding->second;
            requiredResourceIds.insert(instanceId);
            auto aliasResourceId = resourceDescription->Alias ? *resourceDescription->Alias : resourceId;
            auto resource = jobContext->ResourceManager->Get(instanceId);
            resource->GetCancelableContext()->PropagateTo(CancelableContext_);
            EmplaceOrCrash(computationContext->StaticResources, aliasResourceId, std::move(resource));
        }

        WaitFor(jobContext->ResourceManager->Load(requiredResourceIds))
            .ThrowOnError();

        computationContext->DistributedThrottlerControllerChannelProvider = [channel = jobContext->ControllerChannel] {
            return channel;
        };
        computationContext->ThrottlerFactory = ThrottlerFactory_;

        auto computation = TRegistry::Get()->CreateComputation(
            computationContext,
            dynamicComputationContext);

        // Fire-and-forget: new spec will be applied at the start of the first run iteration.
        computation->UpdateWatermarkState(watermarkState);
        SetInputProgress(computation, inputProgress);

        return computation;
    }

    template <class TInputs>
    bool IsEveryInputDrained(const TInputs& inputs) const
    {
        for (const auto& streamId : JobSpec_->ComputationSpec->InputStreamIds) {
            auto it = inputs.find(streamId);
            if (it == inputs.end() ||
                it->second->Epoch != SpecGeneration_ ||
                it->second->State < EStreamState::Drained)
            {
                return false;
            }
        }
        return true;
    }

    bool IsEveryInputDrained() const
    {
        if (JobSpec_->ComputationSpec->InputStreamIds.empty()) {
            return false;
        }

        if (const auto* progress = std::get_if<TInputProgress>(&InputProgress_)) {
            return IsEveryInputDrained(*progress);
        }
        return IsEveryInputDrained(std::get<TToPartitionTraverseDataPtr>(InputProgress_)->InputStreams);
    }

    void ReconfigureInputBuffer(bool specChanged)
    {
        const bool allInputsDrained = IsEveryInputDrained();
        if (!specChanged && allInputsDrained == AllInputsDrained_) {
            return;
        }

        AllInputsDrained_ = allInputsDrained;
        InputBuffer_->Reconfigure(DynamicJobSpec_->DynamicComputationSpec, allInputsDrained);
    }

    static void SetInputProgress(const IComputationPtr& computation, const TJobInputProgress& progress)
    {
        if (const auto* inputs = std::get_if<TInputProgress>(&progress)) {
            computation->SetInputProgress(*inputs);
        } else {
            computation->SetInputTraverse(std::get<TToPartitionTraverseDataPtr>(progress)->InputStreams);
        }
    }

    static TKeyHeavyHittersCounterPtr CreateGlobalHeavyHitterCounter(const TComputationSpecPtr& spec)
    {
        return New<TKeyHeavyHittersCounter>(spec->HeavyHitters.Threshold, spec->HeavyHitters.Window, spec->HeavyHitters.Limit);
    }

    static THashMap<TStreamId, TKeyHeavyHittersCounterPtr> CreateStreamHeavyHitterCounters(const TComputationSpecPtr& spec)
    {
        THashMap<TStreamId, TKeyHeavyHittersCounterPtr> counters;
        for (const auto& streamId : spec->InputStreamIds) {
            counters[streamId] = New<TKeyHeavyHittersCounter>(spec->HeavyHitters.Threshold, spec->HeavyHitters.Window, spec->HeavyHitters.Limit);
        }
        return counters;
    }

    static TSimpleEmaCounter CreateGlobalInputBytesCounter(const TComputationSpecPtr& spec)
    {
        // Use the same window as for messages counter (embedded in heavy hitters counter).
        return TSimpleEmaCounter(spec->HeavyHitters.Window);
    }

    static THashMap<TStreamId, TSimpleEmaCounter> CreateStreamInputBytesCounters(const TComputationSpecPtr& spec)
    {
        THashMap<TStreamId, TSimpleEmaCounter> counters;
        for (const auto& streamId : spec->InputStreamIds) {
            // Use the same window as for messages counter (embedded in heavy hitters counter).
            counters.emplace(streamId, TSimpleEmaCounter(spec->HeavyHitters.Window));
        }
        return counters;
    }
};

////////////////////////////////////////////////////////////////////////////////

TComputationRunContext::TComputationRunContext(TWeakPtr<TJob> job)
    : Job_(std::move(job))
{ }

TFuture<std::vector<TInputMessageConstPtr>> TComputationRunContext::GetNextBatch(const THashSet<TStreamId>& allowedStreams)
{
    if (auto job = Job_.Lock()) {
        return job->GetNextBatch(allowedStreams);
    }
    return MakeFuture<std::vector<TInputMessageConstPtr>>(MakeExecutionInterruptedError());
}

void TComputationRunContext::RegisterSourceMessages(i64 count)
{
    if (auto job = Job_.Lock()) {
        job->RegisterSourceMessages(count);
    }
}

TFuture<THashMap<TStreamId, TInflightMetricsPtr>> TComputationRunContext::GetInputInflightMetrics()
{
    if (auto job = Job_.Lock()) {
        return job->GetInputInflightMetrics();
    }
    return MakeFuture<THashMap<TStreamId, TInflightMetricsPtr>>(MakeExecutionInterruptedError());
}

void TComputationRunContext::MarkPersisted(std::span<const TMessageId> messageIds)
{
    if (auto job = Job_.Lock()) {
        return job->MarkPersisted(messageIds);
    }
}

void TComputationRunContext::MarkDeduplicated(std::span<const TMessageId> messageIds)
{
    if (auto job = Job_.Lock()) {
        return job->MarkDeduplicated(messageIds);
    }
}

void TComputationRunContext::RegisterOutputMessages(
    std::span<const TOutputMessageConstPtr> messages,
    std::span<TDistributingTracker> trackers)
{
    if (auto job = Job_.Lock()) {
        job->RegisterOutputMessages(messages, trackers);
        return;
    }
    THROW_ERROR(MakeExecutionInterruptedError());
}

void TComputationRunContext::Commit()
{
    if (auto job = Job_.Lock()) {
        return job->Commit();
    }
}

TSystemTimestamp TComputationRunContext::GetInputOrderingKey() const
{
    if (auto job = Job_.Lock()) {
        return job->GetInputOrderingKey();
    }
    return InfinitySystemTimestamp;
}

////////////////////////////////////////////////////////////////////////////////

namespace {

//! Creates a deleter that destroys the job on |invoker| instead of the thread that releases the
//! last reference, since the job destructor may take seconds.
auto CreateHeavyDeleter(IInvokerPtr invoker)
{
    return [invoker = std::move(invoker)] (TJob* job) {
        // The last reference may be released under the Jobs queue lock, so the callback is first
        // submitted via #GetFinalizerInvoker(). A stopped pool discards it, and #MakeGuardedCallback()
        // then destroys the job on the Finalizer.
        NYT::GetFinalizerInvoker()->Invoke(BIND_NO_PROPAGATE([invoker, job] {
            auto destroy = BIND_NO_PROPAGATE([job] {
                NYT::NDetail::DestroyRefCountedImpl(job);
            });
            invoker->Invoke(MakeGuardedCallback(destroy, destroy.Via(NYT::GetFinalizerInvoker())));
        }));
    };
}

} // namespace

////////////////////////////////////////////////////////////////////////////////

IJobPtr CreateJob(
    TJobContextPtr jobContext,
    TJobStreamLimitUsageStates streamLimitUsageStates,
    i64 specGeneration,
    TJobSpecPtr jobSpec,
    TDynamicJobSpecPtr dynamicJobSpec,
    TJobInputProgress inputProgress,
    TWatermarkStatePtr watermarkState)
{
    return NewWithDeleter<TJob>(
        CreateHeavyDeleter(jobContext->PoolInvoker),
        std::move(jobContext),
        std::move(streamLimitUsageStates),
        specGeneration,
        std::move(jobSpec),
        std::move(dynamicJobSpec),
        std::move(inputProgress),
        std::move(watermarkState));
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFlow::NWorker
