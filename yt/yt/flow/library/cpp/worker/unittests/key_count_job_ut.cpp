#include <yt/yt/flow/library/cpp/common/unittests/mock/resource.h>

#include <yt/yt/flow/library/cpp/common/controller/channel_provider.h>

#include <yt/yt/flow/library/cpp/distributed_throttler/factory.h>

#include <yt/yt/flow/library/cpp/worker/input_buffer.h>
#include <yt/yt/flow/library/cpp/worker/job.h>
#include <yt/yt/flow/library/cpp/worker/job_spec.h>
#include <yt/yt/flow/library/cpp/worker/lineage_tracker.h>
#include <yt/yt/flow/library/cpp/worker/traced_invoker.h>

#include <yt/yt/flow/library/cpp/computation/universal_controller.h>

#include <yt/yt/flow/library/cpp/common/computation.h>
#include <yt/yt/flow/library/cpp/common/computation_statistics.h>
#include <yt/yt/flow/library/cpp/common/job_status.h>
#include <yt/yt/flow/library/cpp/common/key.h>
#include <yt/yt/flow/library/cpp/common/message.h>
#include <yt/yt/flow/library/cpp/common/registry.h>
#include <yt/yt/flow/library/cpp/common/resource.h>
#include <yt/yt/flow/library/cpp/common/resource_manager.h>
#include <yt/yt/flow/library/cpp/common/spec.h>

#include <yt/yt/flow/library/cpp/status_profiler/status_profiler.h>

#include <yt/yt/client/table_client/schema.h>

#include <yt/yt/core/actions/invoker_util.h>

#include <yt/yt/core/concurrency/action_queue.h>
#include <yt/yt/core/concurrency/delayed_executor.h>
#include <yt/yt/core/concurrency/fair_share_thread_pool.h>
#include <yt/yt/core/concurrency/serialized_invoker.h>
#include <yt/yt/core/concurrency/system_invokers.h>

#include <yt/yt/core/misc/finally.h>

#include <yt/yt/core/tracing/trace_context.h>

#include <yt/yt/core/test_framework/framework.h>

#include <library/cpp/yt/system/thread_id.h>
#include <library/cpp/yt/system/thread_name.h>

#include <google/protobuf/arena.h>

#include <util/system/event.h>

#include <atomic>
#include <cstdlib>
#include <future>

namespace NYT::NFlow::NWorker {
namespace {

using namespace NConcurrency;

////////////////////////////////////////////////////////////////////////////////

struct TComputationDestructionProbe
    : public TRefCounted
{
    const TPromise<TThreadName> ThreadName = NewPromise<TThreadName>();
    std::atomic<int> Count = 0;
};

struct TKeySnapshotProbe
{
    TPromise<void> Started = NewPromise<void>();
    TPromise<IComputationRunContextPtr> RunContext = NewPromise<IComputationRunContextPtr>();
    TPromise<void> Finish = NewPromise<void>();
    std::atomic<bool> Constructed = false;
    bool Enable = true;
    IComputation::TParametersPtr Parameters;
    TNodeTraverseDataPtr NodeTraverse;
    TIntrusivePtr<TComputationDestructionProbe> Destruction;
};

std::atomic<TKeySnapshotProbe*>& GetActiveKeySnapshotProbe()
{
    static std::atomic<TKeySnapshotProbe*> Probe = nullptr;
    return Probe;
}

class TTerminalKeySnapshotComputation
    : public IComputation
{
public:
    using TComputationController = TUniversalComputationController;

    static constexpr auto InputAcknowledgementPolicy = EInputAcknowledgementPolicy::PersistAfterEpoch;

    TTerminalKeySnapshotComputation(TComputationContextPtr, TDynamicComputationContextPtr)
        : Probe_(GetActiveKeySnapshotProbe().load())
    {
        Probe_->Constructed.store(true);
        for (int key = 0; key < 1200; ++key) {
            Keys_.emplace(MakeKey(key), TInstant::Now());
        }
    }

    TParametersPtr GetParametersBase() const override
    {
        return Probe_->Parameters;
    }

    TDynamicParametersPtr GetDynamicParametersBase() const override
    {
        return nullptr;
    }

    TDynamicPartitionSpecPtr GetDynamicPartitionSpecBase() const override
    {
        return nullptr;
    }

    void Run(const IComputationRunContextPtr&) override
    {
        THROW_ERROR_EXCEPTION(EErrorCode::PartitionKeyLimitExceeded, "Key limit");
    }

    void Reconfigure(TDynamicComputationContextPtr) override
    { }

    void SubscribeOnReconfigure(TCallback<void()>, EWatchReconfigure) override
    { }

    void UpdateWatermarkState(TWatermarkStatePtr) override
    { }

    void SetInputTraverse(THashMap<TStreamId, TStreamTraverseDataPtr>) override
    { }

    TComputationStatusPtr GetStatus() override
    {
        auto status = New<TComputationStatus>();
        status->NodeTraverse = Probe_->NodeTraverse;
        if (Probe_->Enable) {
            status->ObservedKeys = Keys_;
        }
        return status;
    }

protected:
    TKeySnapshotProbe* const Probe_;

private:
    THashMap<TKey, TInstant> Keys_;
};

YT_FLOW_DEFINE_COMPUTATION(TTerminalKeySnapshotComputation);

class TOrdinaryFailureKeySnapshotComputation
    : public TTerminalKeySnapshotComputation
{
public:
    using TTerminalKeySnapshotComputation::TTerminalKeySnapshotComputation;

    void Run(const IComputationRunContextPtr&) override
    {
        THROW_ERROR_EXCEPTION("Ordinary failure");
    }
};

class TSuccessfulKeySnapshotComputation
    : public TTerminalKeySnapshotComputation
{
public:
    TSuccessfulKeySnapshotComputation(TComputationContextPtr context, TDynamicComputationContextPtr dynamicContext)
        : TTerminalKeySnapshotComputation(std::move(context), std::move(dynamicContext))
        , DestructionProbe_(Probe_->Destruction)
    { }

    ~TSuccessfulKeySnapshotComputation() override
    {
        if (DestructionProbe_) {
            ++DestructionProbe_->Count;
            DestructionProbe_->ThreadName.TrySet(GetCurrentThreadName());
        }
    }

    void Run(const IComputationRunContextPtr& /*context*/) override
    {
        if (DestructionProbe_) {
            Probe_->Started.Set();
        }
    }

private:
    const TIntrusivePtr<TComputationDestructionProbe> DestructionProbe_;
};

YT_FLOW_DEFINE_COMPUTATION(TOrdinaryFailureKeySnapshotComputation);
YT_FLOW_DEFINE_COMPUTATION(TSuccessfulKeySnapshotComputation);

class TRunningKeySnapshotComputation
    : public TTerminalKeySnapshotComputation
{
public:
    using TTerminalKeySnapshotComputation::TTerminalKeySnapshotComputation;

    void SetInputProgress(THashMap<TStreamId, TStreamProgressPtr>) override
    { }

    void Run(const IComputationRunContextPtr& context) override
    {
        Probe_->RunContext.Set(context);
        Probe_->Started.Set();
        WaitFor(Probe_->Finish.ToFuture()).ThrowOnError();
    }
};

YT_FLOW_DEFINE_COMPUTATION(TRunningKeySnapshotComputation);

class TEmptyCommitComputation
    : public TTerminalKeySnapshotComputation
{
public:
    using TTerminalKeySnapshotComputation::TTerminalKeySnapshotComputation;

    void Run(const IComputationRunContextPtr& context) override
    {
        context->Commit();
    }
};

YT_FLOW_DEFINE_COMPUTATION(TEmptyCommitComputation);

class TInputBytesComputation
    : public TTerminalKeySnapshotComputation
{
public:
    using TTerminalKeySnapshotComputation::TTerminalKeySnapshotComputation;

    void Run(const IComputationRunContextPtr& context) override
    {
        for (int batchIndex = 0; batchIndex < 2; ++batchIndex) {
            while (WaitFor(context->GetNextBatch({TStreamId("input")})).ValueOrThrow().empty()) {
                TDelayedExecutor::WaitForDuration(TDuration::MilliSeconds(1));
            }

            if (batchIndex == 0) {
                Probe_->Started.Set();
            }
        }

        WaitFor(Probe_->Finish.ToFuture()).ThrowOnError();
    }

    TComputationStatusPtr GetStatus() override
    {
        auto status = New<TComputationStatus>();
        status->NodeTraverse = New<TNodeTraverseData>();
        return status;
    }
};

YT_FLOW_DEFINE_COMPUTATION(TInputBytesComputation);

class TSharedJobResource
    : public TResourceMockBase
{
public:
    TSharedJobResource(TResourceContextPtr, TDynamicResourceContextPtr)
    { }

    TFuture<void> Load(const THashMap<TResourceId, IResourcePtr>&) override
    {
        return OKFuture;
    }

    TResourceRevisionState GetRevisionState() const override
    {
        return {};
    }

    TParametersPtr GetParametersBase() const override
    {
        return nullptr;
    }

    TDynamicParametersPtr GetDynamicParametersBase() const override
    {
        return nullptr;
    }
};

YT_FLOW_DEFINE_RESOURCE(TSharedJobResource);

class TKeyCountJobTest
    : public ::testing::Test
{
protected:
    const TActionQueuePtr Queue_ = New<TActionQueue>("KeyCountJobTest");
    const TDynamicJobSpecPtr Dynamic_ = New<TDynamicJobSpec>();
    TKeySnapshotProbe Probe_;
    IJobPtr Job_;
    TActionQueuePtr InputBufferQueue_;
    IInvokerPtr InputBufferPoolInvoker_;
    IInvokerPtr JobPoolInvoker_;
    TJobCpuTimeAccountantPtr CpuTimeAccountant_;
    TJobSpecPtr Spec_;
    TBufferIOTrackerPtr IOTracker_;

    void SetUp() override
    {
        YT_VERIFY(!GetActiveKeySnapshotProbe().exchange(&Probe_));
        Dynamic_->DynamicComputationSpec = New<TDynamicComputationSpec>();
        Dynamic_->DynamicComputationPartitionSpec = New<TDynamicPartitionSpec>();
    }

    void TearDown() override
    {
        Probe_.Finish.TrySet();
        if (Job_) {
            Job_->Stop();
            WaitFor(BIND([] {
            }).AsyncVia(Queue_->GetInvoker())
                    .Run())
                .ThrowOnError();
        }
        Queue_->Shutdown();
        if (InputBufferQueue_) {
            InputBufferQueue_->Shutdown();
        }
        GetActiveKeySnapshotProbe().store(nullptr);
    }

    void Create(
        std::string className,
        bool enable = true,
        IResourceManagerPtr resourceManager = nullptr,
        bool input = false,
        TDuration batchDuration = TDuration::Zero(),
        TJobInputProgress inputProgress = New<TToPartitionTraverseData>())
    {
        auto jobContext = New<TJobContext>();
        jobContext->ThrottlerFactory = NDistributedThrottler::CreateWorkerThrottlerFactory(
            {},
            NRpc::CreateRoamingChannel(New<TControllerChannelProvider>()));
        jobContext->ControlSerializedInvoker = Queue_->GetInvoker();
        jobContext->PoolInvoker = JobPoolInvoker_ ? JobPoolInvoker_ : Queue_->GetInvoker();
        jobContext->InputBufferPoolInvoker = InputBufferPoolInvoker_ ? InputBufferPoolInvoker_ : Queue_->GetInvoker();
        if (CpuTimeAccountant_) {
            jobContext->PoolInvoker = CreateTracedInvoker(
                jobContext->PoolInvoker,
                NTracing::TTraceContext::NewRoot("JobTest"),
                CpuTimeAccountant_);
        }
        jobContext->SerializedInvoker = CreateSerializedInvoker(jobContext->PoolInvoker);
        auto resourceContext = New<TResourceManagerContext>();
        resourceContext->Invoker = Queue_->GetInvoker();
        resourceContext->StatusProfiler = CreateSyncStatusProfiler();
        jobContext->ResourceManager = resourceManager ? resourceManager : CreateResourceManager(resourceContext, {}, {});
        for (const auto& [resourceId, state] : jobContext->ResourceManager->GetResourceInstanceStates()) {
            jobContext->ResourceInstanceIds[resourceId] = state.InstanceId;
        }
        Spec_ = New<TJobSpec>();
        const auto& spec = Spec_;
        spec->ComputationSpec = New<TComputationSpec>();
        spec->ComputationSpec->ComputationClassName = std::move(className);
        TJobStreamLimitUsageStates streamLimits;
        streamLimits.IOTracker = IOTracker_;
        if (input) {
            const TStreamId streamId("input");
            spec->ComputationSpec->InputStreamIds.insert(streamId);
            spec->ComputationSpec->HeavyHitters.Window = TDuration::MilliSeconds(10);
            Dynamic_->DynamicComputationSpec->BatchDuration = batchDuration;
            streamLimits.Input.emplace(streamId, New<TStreamLimitUsageState>());
        }
        Probe_.Enable = enable;
        spec->Partition = New<TPartition>();
        spec->Partition->PartitionId = TPartitionId(TGuid::Create());
        spec->Partition->ComputationId = TComputationId("key-count");
        spec->Partition->State = EPartitionState::Executing;
        spec->Job = New<TJob>();
        spec->Job->JobId = TJobId(TGuid::Create());
        spec->Job->PartitionId = spec->Partition->PartitionId;
        if (std::holds_alternative<TInputProgress>(inputProgress)) {
            spec->ProgressMode = EProgressMode::InflightWindows;
        }
        Job_ = CreateJob(
            jobContext,
            std::move(streamLimits),
            /*specGeneration*/ 1,
            spec,
            Dynamic_,
            std::move(inputProgress),
            New<TWatermarkState>());
    }

    void Start(std::string className, bool enable = true, bool input = false)
    {
        Create(std::move(className), enable, nullptr, input);
        WaitFor(Job_->Start()).ThrowOnError();
    }

    void WaitForDuration(TDuration duration)
    {
        WaitFor(BIND([duration] {
            TDelayedExecutor::WaitForDuration(duration);
        })
                .AsyncVia(Queue_->GetInvoker())
                .Run())
            .ThrowOnError();
    }

    TWorkerJobStatusPtr WaitForFinished()
    {
        for (int iteration = 0; iteration < 100; ++iteration) {
            auto status = WaitFor(Job_->GetStatus()).ValueOrThrow();
            if (status->is_finished()) {
                return status;
            }
            WaitForDuration(TDuration::MilliSeconds(10));
        }
        return WaitFor(Job_->GetStatus()).ValueOrThrow();
    }

    void CheckInputPivots(bool keyCountPartitioning, ssize_t expectedPivotCount)
    {
        const TStreamId streamId("input");
        const auto windowSize = TPivotFinderSpec{}.WindowSize;
        Dynamic_->DynamicComputationSpec->MaxRowsPerBatch = NYTree::TSize(windowSize);
        auto parameters = New<TCombinedYsonStruct<IComputation::TParameters, TPartitioningSpec>>();
        parameters->KeyCountPartitioning->Enable = keyCountPartitioning;
        Probe_.Parameters = parameters;
        Probe_.NodeTraverse = New<TNodeTraverseData>();
        Create(TypeName<TRunningKeySnapshotComputation>(), /*enable*/ false, /*resourceManager*/ nullptr, /*input*/ true);
        Spec_->ComputationSpec->ExperimentalEnableNonUintKey = true;
        WaitFor(Job_->Start())
            .ThrowOnError();
        auto context = WaitFor(Probe_.RunContext.ToFuture().WithTimeout(TDuration::Seconds(5)))
            .ValueOrThrow();
        Job_->UpdateMessageTransferingInfo(New<TMessageTransferingInfo>());

        auto schema = New<NTableClient::TTableSchema>();
        IInputBuffer::TMessageBatches batches;
        auto& messages = batches.emplace_back();
        messages.reserve(windowSize);

        for (ssize_t index = 0; index < windowSize; ++index) {
            TMessageBuilder builder(streamId, schema);
            builder.SetMessageId(TMessageId(Format("msg-%v", index)));
            builder.SetSystemTimestamp(TSystemTimestamp(100));
            builder.SetAlignmentTimestamp(TSystemTimestamp(100));
            builder.SetEventTimestamp(TSystemTimestamp(100));
            messages.push_back(New<TInputMessage>(builder.Finish(), MakeKey(Format("key-%v", index))));
        }

        // Fetch the whole window in one batch so the first published stream metrics cover all keys.
        WaitFor(Job_->GetInputBuffer()->PushMessages(TGuid::Create(), /*offer*/ {}, std::move(batches), /*onProcessed*/ {}))
            .ThrowOnError();
        auto batch = WaitFor(context->GetNextBatch({streamId}).WithTimeout(TDuration::Seconds(5)))
            .ValueOrThrow();
        ASSERT_EQ(std::ssize(batch), windowSize);

        TWorkerJobStatusPtr status;
        WaitForPredicate([&] {
            status = WaitFor(Job_->GetStatus())
                .ValueOrThrow();
            return status->input_metrics().streams().contains(std::string(streamId.Underlying()));
        },
            "Input metrics were not published");
        EXPECT_EQ(status->input_metrics().global().pivots_size(), expectedPivotCount);
    }

    void CheckStopBeforeExecutorStarts()
    {
        auto reconfigured = NewPromise<void>();
        WaitFor(BIND([&] {
            YT_UNUSED_FUTURE(Job_->Start());
            Queue_->GetInvoker()->Invoke(BIND([&] {
                Job_->GetCancelableContext()->Cancel(TError(TErrorCode(12345), "Resource failed during job startup"));
                Job_->GetCancelableContext()->Cancel(TError(TErrorCode(12346), "Repeated cancellation"));
                reconfigured.SetFrom(Job_->Reconfigure(2, Dynamic_));
            }));
        })
                .AsyncVia(Queue_->GetInvoker())
                .Run())
            .ThrowOnError();
        auto status = WaitForFinished();
        EXPECT_TRUE(status->is_finished());
        EXPECT_TRUE(NYT::FromProto<TError>(status->error()).FindMatching(TErrorCode(12345)));
        EXPECT_FALSE(Probe_.Constructed.load());
        auto reconfigureError = WaitFor(reconfigured.ToFuture().WithTimeout(TDuration::Seconds(1)));
        EXPECT_TRUE(reconfigureError.FindMatching(TErrorCode(12345)));
    }

    void CheckTerminalSnapshotSurvivesStop(std::string className, int errorCode)
    {
        Start(std::move(className));
        auto before = WaitForFinished();
        ASSERT_TRUE(before->is_finished());
        EXPECT_EQ(NYT::FromProto<TError>(before->error()).GetCode(), errorCode);
        ASSERT_TRUE(before->has_observed_keys());
        Job_->Stop();
        for (int iteration = 0; iteration < 3; ++iteration) {
            auto after = WaitFor(Job_->GetStatus()).ValueOrThrow();
            ASSERT_TRUE(after->has_observed_keys());
            EXPECT_EQ(after->observed_keys().entries().size(), 1200u);
            EXPECT_EQ(GetKeys(after), GetKeys(before));
        }
    }

    static THashMap<TKey, TInstant> GetKeys(const TWorkerJobStatusPtr& status)
    {
        THashMap<TKey, TInstant> keys;
        FromProto(&keys, status->observed_keys());
        return keys;
    }
};

TEST_F(TKeyCountJobTest, DiscardingLastJobReferenceDestroysComputationOnFinalizer)
{
    auto shutDownJobs = [&] {
        constexpr auto timeout = TDuration::Seconds(10);
        auto pool = CreateFairShareThreadPool(1, "Jobs");
        JobPoolInvoker_ = pool->GetInvoker("job");
        Probe_.Destruction = New<TComputationDestructionProbe>();
        Create(TypeName<TSuccessfulKeySnapshotComputation>());
        WaitFor(Job_->Start().WithTimeout(timeout))
            .ThrowOnError();
        WaitFor(Probe_.Started.ToFuture().WithTimeout(timeout))
            .ThrowOnError();

        // Keep the only worker occupied until Shutdown discards the queued job reference.
        TManualEvent releaseWorker;
        auto release = Finally([&] {
            releaseWorker.Signal();
        });
        auto workerBlocked = NewPromise<void>();
        JobPoolInvoker_->Invoke(BIND([releaseWorker, workerBlocked] () mutable {
            workerBlocked.Set();
            releaseWorker.Wait();
        }));
        WaitFor(workerBlocked.ToFuture().WithTimeout(timeout))
            .ThrowOnError();
        auto status = WaitFor(Job_->GetStatus().WithTimeout(timeout))
            .ValueOrThrow();
        ASSERT_TRUE(status->is_finished());
        // Flush the Control callback that held a job reference while reading the status.
        WaitFor(BIND([] {
        })
                .AsyncVia(Queue_->GetInvoker())
                .Run()
                .WithTimeout(timeout))
            .ThrowOnError();

        JobPoolInvoker_->Invoke(MakeGuardedCallback(
            BIND([job = std::move(Job_)] {
                ADD_FAILURE() << "Unexpected execution of queued job " << ToString(job->GetJobId());
            }),
            BIND([releaseWorker] () mutable {
                releaseWorker.Signal();
            })));
        TDelayedExecutor::Submit(BIND([] {
            Cerr << "Timed out in Jobs shutdown or Finalizer cleanup" << Endl;
            std::_Exit(EXIT_FAILURE);
        }),
            timeout);
        pool->Shutdown();

        auto threadName = WaitFor(Probe_.Destruction->ThreadName.ToFuture().WithTimeout(timeout))
            .ValueOrThrow();
        WaitFor(BIND([] {
        })
                .AsyncVia(NConcurrency::GetFinalizerInvoker())
                .Run()
                .WithTimeout(timeout))
            .ThrowOnError();
        EXPECT_EQ(threadName.ToStringBuf(), "Finalizer");
        EXPECT_EQ(Probe_.Destruction->Count.load(), 1);
    };

    GTEST_FLAG_SET(death_test_style, "threadsafe");
    EXPECT_EXIT({
        shutDownJobs();
        std::_Exit(::testing::Test::HasFailure() ? EXIT_FAILURE : EXIT_SUCCESS); }, ::testing::ExitedWithCode(0), "");
}

TEST_F(TKeyCountJobTest, FinishedJobsReleaseCancellationContexts)
{
    auto context = New<TResourceManagerContext>();
    context->Invoker = Queue_->GetInvoker();
    context->StatusProfiler = CreateSyncStatusProfiler();
    auto resourceId = TResourceId("shared");
    auto spec = New<TResourceSpec>();
    spec->ResourceClassName = TypeName<TSharedJobResource>();
    auto manager = CreateResourceManager(context, {{resourceId, spec}}, {});
    auto resource = manager->Get(resourceId);

    for (const auto& className : {
            TypeName<TSuccessfulKeySnapshotComputation>(),
            TypeName<TOrdinaryFailureKeySnapshotComputation>(),
            TypeName<TSuccessfulKeySnapshotComputation>()})
    {
        Create(className, true, manager);
        Spec_->ComputationSpec->RequiredResourceIds[resourceId] = New<TResourceDescription>();
        WaitFor(Job_->Start())
            .ThrowOnError();
        ASSERT_TRUE(WaitForFinished()->is_finished());
        EXPECT_TRUE(Job_->GetCancelableContext()->IsCanceled());
        EXPECT_FALSE(resource->GetCancelableContext()->IsCanceled());
        auto weakContext = MakeWeak(Job_->GetCancelableContext());
        Job_.Reset();
        WaitForPredicate([&] {
            return weakContext.IsExpired();
        },
            Format("Finished job %v still retains its cancellation context", className));
    }
}

TEST_F(TKeyCountJobTest, StopBeforeExecutorStartsPreservesError)
{
    Create(TypeName<TRunningKeySnapshotComputation>());
    CheckStopBeforeExecutorStarts();
}

TEST_F(TKeyCountJobTest, StopBeforeExecutorStartsSkipsResourceInitialization)
{
    Create(TypeName<TSuccessfulKeySnapshotComputation>());
    Spec_->ComputationSpec->RequiredResourceIds.emplace(TResourceId("unassigned"), New<TResourceDescription>());
    CheckStopBeforeExecutorStarts();
}

TEST_F(TKeyCountJobTest, TerminalSnapshotSurvivesStopAndRepeatedStatusRequests)
{
    CheckTerminalSnapshotSurvivesStop(TypeName<TTerminalKeySnapshotComputation>(), static_cast<int>(EErrorCode::PartitionKeyLimitExceeded));
}

TEST_F(TKeyCountJobTest, OrdinaryFailureStillReportsLifetimeKeys)
{
    CheckTerminalSnapshotSurvivesStop(TypeName<TOrdinaryFailureKeySnapshotComputation>(), 1);
}

TEST_F(TKeyCountJobTest, SuccessfulFinishStillReportsLifetimeKeys)
{
    CheckTerminalSnapshotSurvivesStop(TypeName<TSuccessfulKeySnapshotComputation>(), 0);
}

TEST_F(TKeyCountJobTest, CancelableContextCanBeCanceledBeforeStart)
{
    Create(TypeName<TRunningKeySnapshotComputation>());
    Job_->GetCancelableContext()->Cancel(TError(TErrorCode(12345), "Canceled before start"));
    WaitFor(Job_->Start())
        .ThrowOnError();
    auto status = WaitForFinished();
    EXPECT_TRUE(status->is_finished());
    EXPECT_TRUE(NYT::FromProto<TError>(status->error()).FindMatching(TErrorCode(12345)));
    EXPECT_FALSE(Probe_.Constructed.load());
}

TEST_F(TKeyCountJobTest, CancelableContextStopsRunningJob)
{
    Start(TypeName<TRunningKeySnapshotComputation>());
    WaitFor(Probe_.Started.ToFuture())
        .ThrowOnError();
    Job_->GetCancelableContext()->Cancel(TError(TErrorCode(12345), "External owner failed"));
    Job_->GetCancelableContext()->Cancel(TError(TErrorCode(12346), "Later failure"));
    auto status = WaitForFinished();
    EXPECT_TRUE(status->is_finished());
    EXPECT_TRUE(NYT::FromProto<TError>(status->error()).FindMatching(TErrorCode(12345)));
    EXPECT_FALSE(NYT::FromProto<TError>(status->error()).FindMatching(TErrorCode(12346)));
}

TEST_F(TKeyCountJobTest, StatusKeepsArenaAliveAfterCancellation)
{
    Start(TypeName<TRunningKeySnapshotComputation>());
    WaitFor(Probe_.Started.ToFuture()).ThrowOnError();

    auto heapStatus = WaitFor(Job_->GetStatus()).ValueOrThrow();
    EXPECT_EQ(heapStatus->GetArena(), nullptr);

    auto arena = std::make_shared<google::protobuf::Arena>();
    std::weak_ptr weakArena = arena;
    // Cancel on the job's control queue before it can start collecting the status.
    auto status = WaitFor(BIND([&] {
        auto pending = Job_->GetStatus(std::move(arena));
        EXPECT_FALSE(pending.IsSet());
        pending.Cancel(TError("Heartbeat canceled"));
        return pending;
    }).AsyncVia(Queue_->GetInvoker())
            .Run())
        .ValueOrThrow();

    ASSERT_FALSE(weakArena.expired());
    EXPECT_EQ(status->GetArena(), weakArena.lock().get());
    EXPECT_EQ(status->observed_keys().GetArena(), status->GetArena());
    EXPECT_EQ(GetKeys(status), GetKeys(heapStatus));
}

TEST_F(TKeyCountJobTest, EveryRunningStatusReportsKeys)
{
    Start(TypeName<TRunningKeySnapshotComputation>());
    WaitFor(Probe_.Started.ToFuture()).ThrowOnError();
    auto first = WaitFor(Job_->GetStatus()).ValueOrThrow();
    ASSERT_TRUE(first->has_observed_keys());
    EXPECT_EQ(first->observed_keys().entries().size(), 1200u);
    for (int iteration = 0; iteration < 3; ++iteration) {
        auto status = WaitFor(Job_->GetStatus()).ValueOrThrow();
        EXPECT_FALSE(status->is_finished());
        EXPECT_EQ(GetKeys(status), GetKeys(first));
    }
    Probe_.Finish.Set();
    auto finished = WaitForFinished();
    ASSERT_TRUE(finished->is_finished());
    EXPECT_EQ(GetKeys(finished), GetKeys(first));
}

class TInputBatchJobTest
    : public TKeyCountJobTest
    , public ::testing::WithParamInterface<EProgressMode>
{ };

TEST_P(TInputBatchJobTest, OnlySpecAndDrainTransitionsInterruptBatchDelay)
{
    const TStreamId streamId("input");
    const auto timeout = TDuration::Seconds(5);
    auto makeProgress = [&] (i64 epoch, EStreamState state, TSystemTimestamp watermark) -> TJobInputProgress {
        if (GetParam() == EProgressMode::InflightWindows) {
            auto input = New<TStreamProgress>();
            input->Epoch = epoch;
            input->State = state;
            input->SystemWatermark = watermark;
            return TInputProgress{{streamId, input}};
        }
        auto traverse = New<TToPartitionTraverseData>();
        auto input = MakeCompletedStreamTraverseData(epoch, /*systemWatermark*/ watermark, /*eventWatermark*/ watermark);
        input->State = state;
        traverse->InputStreams.emplace(streamId, input);
        return traverse;
    };

    Dynamic_->DynamicComputationSpec->Draining = true;
    Dynamic_->DynamicComputationSpec->DrainedBatchPeriod = TDuration::MilliSeconds(20);
    Create(
        TypeName<TRunningKeySnapshotComputation>(),
        /*enable*/ false,
        /*resourceManager*/ nullptr,
        /*input*/ true,
        /*batchDuration*/ TDuration::Minutes(5),
        makeProgress(/*epoch*/ 1, EStreamState::Drained, TSystemTimestamp(1)));
    WaitFor(Job_->Start())
        .ThrowOnError();
    auto context = WaitFor(Probe_.RunContext.ToFuture().WithTimeout(timeout))
        .ValueOrThrow();
    auto read = [&] {
        return WaitFor(context->GetNextBatch({streamId}).WithTimeout(timeout))
            .ValueOrThrow();
    };

    // Initial progress already permits the short delay.
    EXPECT_TRUE(read().empty());
    EXPECT_TRUE(read().empty());

    // The old Drained observation no longer applies in the new generation.
    WaitFor(Job_->Reconfigure(/*specGeneration*/ 2, Dynamic_))
        .ThrowOnError();
    EXPECT_TRUE(read().empty());
    auto futureBatch = context->GetNextBatch({streamId});
    auto unchanged = NYTree::CloneYsonStruct(Dynamic_);
    WaitFor(Job_->Reconfigure(/*specGeneration*/ 2, unchanged))
        .ThrowOnError();
    WaitFor(Job_->UpdateInputProgress(makeProgress(/*epoch*/ 1, EStreamState::Drained, TSystemTimestamp(2))))
        .ThrowOnError();
    WaitFor(Job_->UpdateInputProgress(makeProgress(/*epoch*/ 2, EStreamState::Active, TSystemTimestamp(3))))
        .ThrowOnError();
    WaitFor(Job_->UpdateInputProgress(makeProgress(/*epoch*/ 2, EStreamState::Active, TSystemTimestamp(4))))
        .ThrowOnError();
    WaitFor(Job_->GetInputBuffer()->GetInflightMetrics())
        .ThrowOnError();
    WaitForDuration(TDuration::MilliSeconds(100));
    EXPECT_FALSE(futureBatch.IsSet());

    WaitFor(Job_->UpdateInputProgress(makeProgress(/*epoch*/ 2, EStreamState::Completed, TSystemTimestamp(4))))
        .ThrowOnError();
    auto batch = WaitFor(futureBatch.WithTimeout(timeout))
        .ValueOrThrow();
    EXPECT_TRUE(batch.empty());
    EXPECT_TRUE(read().empty());

    auto regular = NYTree::CloneYsonStruct(Dynamic_);
    regular->DynamicComputationSpec->DrainedBatchPeriod.reset();
    WaitFor(Job_->Reconfigure(/*specGeneration*/ 2, regular))
        .ThrowOnError();
    EXPECT_TRUE(read().empty());
    auto futureRegularBatch = context->GetNextBatch({streamId});
    WaitFor(Job_->UpdateInputProgress(makeProgress(/*epoch*/ 2, EStreamState::Completed, TSystemTimestamp(5))))
        .ThrowOnError();
    WaitFor(Job_->GetInputBuffer()->GetInflightMetrics())
        .ThrowOnError();
    WaitForDuration(TDuration::MilliSeconds(100));
    EXPECT_FALSE(futureRegularBatch.IsSet());
    WaitFor(Job_->Reconfigure(/*specGeneration*/ 2, Dynamic_))
        .ThrowOnError();
    auto regularBatch = WaitFor(futureRegularBatch.WithTimeout(timeout))
        .ValueOrThrow();
    EXPECT_TRUE(regularBatch.empty());
    EXPECT_TRUE(read().empty());
}

INSTANTIATE_TEST_SUITE_P(
    ,
    TInputBatchJobTest,
    ::testing::Values(EProgressMode::Traverse, EProgressMode::InflightWindows),
    [] (const auto& info) {
        return ToString(info.param);
    });

TEST_F(TKeyCountJobTest, AutoPartitioningReportsPivotsForStringKeys)
{
    CheckInputPivots(/*keyCountPartitioning*/ false, TPivotFinderSpec{}.PartCount - 1);
}

TEST_F(TKeyCountJobTest, KeyCountPartitioningSkipsPivotsForStringKeys)
{
    CheckInputPivots(/*keyCountPartitioning*/ true, /*expectedPivotCount*/ 0);
}

TEST_F(TKeyCountJobTest, CommitPublishesFilteredInputWithEmptyDistributionQueue)
{
    IOTracker_ = New<TBufferIOTracker>();
    IOTracker_->Reset(/*enabled*/ true);
    TLineageDelta delta;
    const TStreamId output("output");
    delta[output][TStreamId("input")] = {.InputCount = 1, .InputByteSize = 10};
    IOTracker_->SetPendingDelta(std::move(delta));

    Start(TypeName<TEmptyCommitComputation>(), /*enable*/ false, /*input*/ true);
    auto status = WaitForFinished();
    ASSERT_TRUE(status->is_finished());
    ASSERT_TRUE(NYT::FromProto<TError>(status->error()).IsOK());

    int observations = 0;
    IOTracker_->TakeCommitted().ForEachInput(output, [&] (const TStreamId& parent, TBufferIOTracker::TVolumes volumes) {
        EXPECT_EQ(parent, TStreamId("input"));
        EXPECT_EQ(volumes.Input, 10 + InputMessageExtraTechnicalMemoryCost);
        EXPECT_EQ(volumes.Output, 0);
        ++observations;
    });
    EXPECT_EQ(observations, 1);
}

TEST_F(TKeyCountJobTest, EqualSizedInputBatchesHavePositiveByteRate)
{
    const TStreamId streamId("input");
    Start(TypeName<TInputBytesComputation>(), /*enable*/ false, /*input*/ true);
    Job_->UpdateMessageTransferingInfo(New<TMessageTransferingInfo>());
    auto schema = New<NTableClient::TTableSchema>();
    auto connectionId = TGuid::Create();
    i64 firstByteSize = 0;
    auto addMessage = [&] (int index) {
        TMessageBuilder builder(streamId, schema);
        builder.SetMessageId(TMessageId(Format("msg-%v", index)));
        builder.SetSystemTimestamp(TSystemTimestamp(100 + index));
        builder.SetAlignmentTimestamp(TSystemTimestamp(100 + index));
        builder.SetEventTimestamp(TSystemTimestamp(100 + index));
        auto message = New<TInputMessage>(builder.Finish(), MakeKey("key"));
        ASSERT_GT(message->ByteSize, 0);
        if (index == 1) {
            firstByteSize = message->ByteSize;
        } else {
            ASSERT_EQ(message->ByteSize, firstByteSize);
        }
        WaitFor(Job_->GetInputBuffer()->PushMessages(connectionId, /*offer*/ {}, {{std::move(message)}}, /*onProcessed*/ {}))
            .ThrowOnError();
    };

    addMessage(1);
    WaitFor(Probe_.Started.ToFuture()).ThrowOnError();
    bool firstBatchRegistered = false;
    for (int iteration = 0; iteration < 100; ++iteration) {
        auto status = WaitFor(Job_->GetStatus()).ValueOrThrow();
        ASSERT_TRUE(NYT::FromProto<TError>(status->error()).IsOK()) << ToString(NYT::FromProto<TError>(status->error()));
        if (status->input_metrics().streams().contains(std::string(streamId.Underlying()))) {
            firstBatchRegistered = true;
            break;
        }
        WaitForDuration(TDuration::MilliSeconds(10));
    }
    ASSERT_TRUE(firstBatchRegistered);
    WaitForDuration(TDuration::MilliSeconds(20));
    addMessage(2);

    TNodeInputMetricsPtr metrics;
    for (int iteration = 0; iteration < 100; ++iteration) {
        auto status = WaitFor(Job_->GetStatus()).ValueOrThrow();
        ASSERT_TRUE(NYT::FromProto<TError>(status->error()).IsOK()) << ToString(NYT::FromProto<TError>(status->error()));
        if (status->has_input_metrics()) {
            metrics = New<TNodeInputMetrics>();
            FromProto(metrics.Get(), status->input_metrics());
        }
        if (metrics && metrics->Global.BytesPerSecond > 0) {
            break;
        }
        WaitForDuration(TDuration::MilliSeconds(10));
    }
    ASSERT_TRUE(metrics);
    EXPECT_GT(metrics->Global.BytesPerSecond, 0);
    EXPECT_GT(GetOrCrash(metrics->Streams, streamId).BytesPerSecond, 0);
}

TEST_F(TKeyCountJobTest, InputBufferRunsIndependentlyAndChargesJobCpu)
{
    InputBufferQueue_ = New<TActionQueue>("MsgServiceTest");
    const auto& serviceQueue = InputBufferQueue_;
    CpuTimeAccountant_ = New<TJobCpuTimeAccountant>();
    InputBufferPoolInvoker_ = CreateTracedInvoker(
        serviceQueue->GetInvoker(),
        NTracing::TTraceContext::NewRoot("InputBufferTest"),
        CpuTimeAccountant_);
    constexpr int messageCount = 4096;
    Dynamic_->DynamicComputationSpec = New<TDynamicComputationSpec>();
    Dynamic_->DynamicComputationSpec->MaxRowsPerBatch = NYTree::TSize(messageCount);
    Start(TypeName<TRunningKeySnapshotComputation>(), /*enable*/ false, /*input*/ true);
    WaitFor(Probe_.Started.ToFuture()).ThrowOnError();
    Job_->UpdateMessageTransferingInfo(New<TMessageTransferingInfo>());
    auto buffer = Job_->GetInputBuffer();
    WaitFor(buffer->GetInflightMetrics()).ThrowOnError();

    auto release = std::make_shared<std::promise<void>>();
    auto gate = release->get_future().share();
    auto releaseGuard = Finally([release] {
        release->set_value();
    });
    auto started = NewPromise<void>();
    Queue_->GetInvoker()->Invoke(BIND([started, gate] {
        started.Set();
        // Hold the job thread to verify that buffer operations do not need it.
        gate.wait();
    }));
    WaitFor(started.ToFuture().WithTimeout(TDuration::Seconds(5))).ThrowOnError();
    auto cpuBefore = CpuTimeAccountant_->GetCpuTime();

    const TStreamId streamId("input");
    auto schema = New<NTableClient::TTableSchema>();
    auto connectionId = TGuid::Create();
    auto offer = WaitFor(buffer->PushMessages(
        connectionId,
        {{streamId, {{TSystemTimestamp(100), 1'000'000}}}},
        /*batches*/ {},
        /*onProcessed*/ {})
            .WithTimeout(TDuration::Seconds(5)))
        .ValueOrThrow();
    EXPECT_THAT(offer.ConnectionLimits, ::testing::ElementsAre(::testing::Pair(0u, ::testing::Gt(0))));

    IInputBuffer::TMessageBatches batches;
    auto& messages = batches.emplace_back();
    for (int index = 0; index < messageCount; ++index) {
        TMessageBuilder builder(streamId, schema);
        builder.SetMessageId(TMessageId(Format("msg-%v", index)));
        builder.SetSystemTimestamp(TSystemTimestamp(100));
        builder.SetAlignmentTimestamp(TSystemTimestamp(100));
        builder.SetEventTimestamp(TSystemTimestamp(100));
        messages.push_back(New<TInputMessage>(builder.Finish(), MakeKey("key")));
    }
    auto processed = NewPromise<std::pair<int, bool>>();
    auto onProcessed = BIND([processed, threadId = serviceQueue->GetInvoker()->GetThreadId()] (TJobId, std::vector<TMessageId> ids) {
        processed.Set({std::ssize(ids), GetSystemThreadId() == threadId});
    });
    auto result = WaitFor(buffer->PushMessages(connectionId, /*offer*/ {}, std::move(batches), onProcessed)
            .WithTimeout(TDuration::Seconds(5)))
        .ValueOrThrow();
    const auto& states = result.DeliveryStates;
    EXPECT_EQ(std::count(states.begin(), states.end(), EMessageDeliveryState::Accepted), messageCount);
    auto batch = WaitFor(buffer->GetInputBatch({streamId}).WithTimeout(TDuration::Seconds(5))).ValueOrThrow();
    ASSERT_EQ(std::ssize(batch), messageCount);
    std::deque<TMessageId> ids;
    for (const auto& message : batch) {
        ids.push_back(message->MessageId);
    }
    buffer->MarkPersisted(std::move(ids));
    auto [processedCount, onServiceThread] = WaitFor(processed.ToFuture().WithTimeout(TDuration::Seconds(5))).ValueOrThrow();
    EXPECT_EQ(processedCount, messageCount);
    EXPECT_TRUE(onServiceThread);
    auto metrics = WaitFor(buffer->GetInflightMetrics().WithTimeout(TDuration::Seconds(5))).ValueOrThrow();
    EXPECT_EQ(metrics.at(streamId)->Count, 0);
    // Drain the service queue so the traced callbacks have finished CPU accounting.
    auto flush = BIND([] {
    });
    WaitFor(flush.AsyncVia(serviceQueue->GetInvoker()).Run()).ThrowOnError();
    EXPECT_GT(CpuTimeAccountant_->GetCpuTime(), cpuBefore);
}

TEST_F(TKeyCountJobTest, DisabledComputationOmitsKeys)
{
    Start(TypeName<TSuccessfulKeySnapshotComputation>(), /*enable*/ false);
    auto finished = WaitForFinished();
    ASSERT_TRUE(finished->is_finished());
    EXPECT_FALSE(finished->has_observed_keys());
}

////////////////////////////////////////////////////////////////////////////////

} // namespace
} // namespace NYT::NFlow::NWorker
