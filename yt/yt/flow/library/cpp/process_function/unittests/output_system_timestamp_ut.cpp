#include "adapter_test_context.h"

#include <yt/yt/flow/library/cpp/process_function/host/swift_stable_batch_source_computation.h>

#include <yt/yt/flow/library/cpp/process_function/testing/process_function_test_harness.h>

#include <yt/yt/flow/library/cpp/computation/computation_tracer.h>

#include <yt/yt/flow/library/cpp/common/computation.h>
#include <yt/yt/flow/library/cpp/common/flow_view.h>
#include <yt/yt/flow/library/cpp/common/input_context.h>

#include <yt/yt/core/concurrency/action_queue.h>
#include <yt/yt/core/concurrency/scheduler_api.h>

#include <yt/yt/core/test_framework/framework.h>

#include <yt/yt/core/tracing/trace_context.h>

#include <util/system/type_name.h>

namespace NYT::NFlow::NTesting {
namespace {

using namespace NConcurrency;
using namespace NTracing;

////////////////////////////////////////////////////////////////////////////////

IComputationTracerPtr MakeTracer()
{
    auto context = New<TComputationContext>();
    context->Partition = New<TPartition>();
    return CreateComputationTracer(context, New<TComputationSpec>(), New<TDynamicPartitionTracerSpec>());
}

TEST(TOutputSystemTimestampTest, ReadyTimestampDoesNotWait)
{
    auto tracer = MakeTracer();
    TTraceContextGuard epoch(tracer->StartEpochTraceContext(1));
    auto provider = CreateStableBatchOutputSystemTimestampProvider(
        MakeFuture(ITimeProvider::TGlobalUniqueSeqNo{TSystemTimestamp(123), TUniqueSeqNo(456)}),
        tracer,
        std::nullopt);
    EXPECT_EQ(provider(), TSystemTimestamp(123));
    EXPECT_EQ(provider(), TSystemTimestamp(123));
    EXPECT_FALSE(tracer->GetPartStates().contains("GenerateGlobalUniqueSeqNo"));
}

TEST(TOutputSystemTimestampTest, ReplayDoesNotWaitForFreshTimestamp)
{
    auto promise = NewPromise<ITimeProvider::TGlobalUniqueSeqNo>();
    auto provider = CreateStableBatchOutputSystemTimestampProvider(promise.ToFuture(), MakeTracer(), TSystemTimestamp(123));
    EXPECT_EQ(provider(), TSystemTimestamp(123));
    EXPECT_FALSE(promise.IsSet());
    promise.Set(TError("New clock failed"));
    EXPECT_EQ(provider(), TSystemTimestamp(123));
}

TEST(TOutputSystemTimestampTest, PendingTimestampIsLazyAndWaitsUnderClockTrace)
{
    auto queue = New<TActionQueue>("TimestampTest");
    auto invoker = queue->GetInvoker();
    auto promise = NewPromise<ITimeProvider::TGlobalUniqueSeqNo>();
    auto tracer = MakeTracer();
    auto provider = CreateStableBatchOutputSystemTimestampProvider(promise.ToFuture(), tracer, std::nullopt);
    EXPECT_FALSE(promise.IsSet());
    EXPECT_TRUE(tracer->GetPartStates().empty());

    WaitFor(BIND([=] {
        TTraceContextGuard epoch(tracer->StartEpochTraceContext(1));
        TTraceContextGuard process(tracer->CreateEpochPartTraceContext("Process"));
        // The resolver runs on this same invoker only after the getter yields.
        invoker->Invoke(BIND([promise] {
            promise.Set(ITimeProvider::TGlobalUniqueSeqNo{TSystemTimestamp(123), TUniqueSeqNo(456)});
        }));
        EXPECT_FALSE(promise.IsSet());
        EXPECT_EQ(provider(), TSystemTimestamp(123));
        EXPECT_EQ(provider(), TSystemTimestamp(123));
    }).AsyncVia(invoker)
            .Run())
        .ThrowOnError();
    EXPECT_TRUE(tracer->GetPartStates().contains("GenerateGlobalUniqueSeqNo"));
}

TEST(TOutputSystemTimestampTest, ClockFailureIsPropagated)
{
    auto provider = CreateStableBatchOutputSystemTimestampProvider(
        MakeFuture<ITimeProvider::TGlobalUniqueSeqNo>(TError("Clock failed")),
        MakeTracer(),
        std::nullopt);
    EXPECT_THROW_WITH_SUBSTRING(provider(), "Clock failed");
}

TEST(TOutputSystemTimestampTest, EpochRefreshClearsTimestamp)
{
    auto context = New<TComputationRuntimeContext>(New<TComputationSpec>(), /*streamSpecs*/ nullptr, /*keySchema*/ nullptr, /*converterCache*/ nullptr, /*throttlerFactory*/ nullptr);
    context->SetOutputSystemTimestampProvider(BIND([] {
        return TSystemTimestamp(123);
    }));
    EXPECT_EQ(context->GetOutputSystemTimestamp(), TSystemTimestamp(123));
    context->RefreshEpochState(/*watermarkState*/ nullptr, /*dynamicParametersNode*/ nullptr);
    EXPECT_THROW_WITH_SUBSTRING(context->GetOutputSystemTimestamp(), "unavailable");
    EXPECT_THROW_WITH_SUBSTRING(TTestRuntimeContextBuilder().Build()->GetOutputSystemTimestamp(), "unavailable");
    EXPECT_EQ(TTestRuntimeContextBuilder().SetOutputSystemTimestamp(TSystemTimestamp(456)).Build()->GetOutputSystemTimestamp(), TSystemTimestamp(456));
    EXPECT_EQ(TTestRuntimeContextBuilder().SetOutputSystemTimestamp(TSystemTimestamp(0)).Build()->GetOutputSystemTimestamp(), TSystemTimestamp(0));
}

class TTimestampProbe
    : public IBatchProcessFunction
    , public ISyncProcessFunction
{
public:
    IRuntimeContextPtr SavedContext;
    bool Fail = false;
    int SyncCount = 0;

    void Init(const IRuntimeInitContextPtr& /*context*/) override
    {
        if (SavedContext) {
            EXPECT_THROW_WITH_SUBSTRING(SavedContext->GetOutputSystemTimestamp(), "unavailable");
        }
    }

    void Process(const IInputContextPtr& /*input*/, const IOutputCollectorPtr& /*output*/, const IRuntimeContextPtr& context) override
    {
        SavedContext = context;
        EXPECT_EQ(context->GetOutputSystemTimestamp(), TSystemTimestamp(123));
        EXPECT_EQ(context->GetOutputSystemTimestamp(), TSystemTimestamp(123));
        if (Fail) {
            THROW_ERROR_EXCEPTION("Process failed");
        }
    }

    void Sync(const IRetryableTransactionPtr& /*transaction*/, const IRuntimeContextPtr& context) override
    {
        EXPECT_THROW_WITH_SUBSTRING(context->GetOutputSystemTimestamp(), "unavailable");
        ++SyncCount;
    }
};

TEST(TOutputSystemTimestampTest, StandardHarnessScopesTimestampAcrossEpochsAndFailures)
{
    TTestStateEnvironment environment;
    auto function = New<TTimestampProbe>();
    auto context = TTestRuntimeContextBuilder().SetOutputSystemTimestamp(TSystemTimestamp(123)).Build();
    EXPECT_THROW_WITH_SUBSTRING(context->IRuntimeContext::GetOutputSystemTimestamp(), "unavailable");
    function->SavedContext = context;
    TProcessFunctionTestHarness harness(environment, function, context);
    EXPECT_THROW_WITH_SUBSTRING(context->GetOutputSystemTimestamp(), "unavailable");

    harness.RunEpoch(std::vector<TInputMessageConstPtr>{});
    EXPECT_EQ(function->SyncCount, 1);
    EXPECT_THROW_WITH_SUBSTRING(function->SavedContext->GetOutputSystemTimestamp(), "unavailable");

    function->Fail = true;
    EXPECT_THROW_WITH_SUBSTRING(harness.RunEpoch(std::vector<TInputMessageConstPtr>{}), "Process failed");
    EXPECT_EQ(function->SyncCount, 1);
    EXPECT_THROW_WITH_SUBSTRING(function->SavedContext->GetOutputSystemTimestamp(), "unavailable");

    function->Fail = false;
    harness.RunEpoch(std::vector<TInputMessageConstPtr>{});
    EXPECT_EQ(function->SyncCount, 2);
    EXPECT_THROW_WITH_SUBSTRING(function->SavedContext->GetOutputSystemTimestamp(), "unavailable");
}

TEST(TOutputSystemTimestampTest, StandardHarnessesShareConfiguredTimestamp)
{
    auto context = TTestRuntimeContextBuilder().SetOutputSystemTimestamp(TSystemTimestamp(123)).Build();
    for (int index = 0; index < 2; ++index) {
        TTestStateEnvironment environment;
        auto function = New<TTimestampProbe>();
        function->SavedContext = context;
        TProcessFunctionTestHarness harness(environment, function, context);
        EXPECT_THROW_WITH_SUBSTRING(context->GetOutputSystemTimestamp(), "unavailable");
        harness.RunEpoch(std::vector<TInputMessageConstPtr>{});
        EXPECT_EQ(function->SyncCount, 1);
        EXPECT_THROW_WITH_SUBSTRING(context->GetOutputSystemTimestamp(), "unavailable");
    }
}

template <class TBase>
class TTimestampAdapter
    : public TBase
{
public:
    using TBase::TBase;

    void Seed(const TIntrusivePtr<TTimestampProbe>& function)
    {
        this->Function_ = function;
        this->Batch_ = function;
        this->SyncFunction_ = function.Get();
        this->UpdateWatermarkState(New<TWatermarkState>());
        this->ApplyPendingStates();
    }

    void PublishTimestamp()
    {
        this->OutputSystemTimestampProvider_ = BIND([] {
            return TSystemTimestamp(123);
        });
    }
};

template <class TAdapter>
void TestAdapterAvailability()
{
    auto queue = New<TActionQueue>("TimestampAdapterTest");
    auto invoker = queue->GetInvoker();
    auto function = New<TTimestampProbe>();
    WaitFor(BIND([&] {
        auto spec = New<TComputationSpec>();
        spec->ComputationClassName = TypeName<TAdapter>();
        auto computation = New<TTimestampAdapter<TAdapter>>(
            MakeAdapterTestComputationContext(invoker, std::move(spec)),
            MakeAdapterTestDynamicComputationContext());
        computation->Seed(function);
        auto input = New<TInputContext>(std::vector<TInputMessageConstPtr>{}, std::vector<TInputTimerConstPtr>{});
        computation->PublishTimestamp();
        computation->DoProcess(input, nullptr);
        EXPECT_THROW_WITH_SUBSTRING(function->SavedContext->GetOutputSystemTimestamp(), "unavailable");
        computation->DoSync(nullptr);
        EXPECT_EQ(function->SyncCount, 1);
        function->Fail = true;
        computation->PublishTimestamp();
        EXPECT_THROW_WITH_SUBSTRING(computation->DoProcess(input, nullptr), "Process failed");
        EXPECT_THROW_WITH_SUBSTRING(function->SavedContext->GetOutputSystemTimestamp(), "unavailable");
        EXPECT_THROW_WITH_SUBSTRING(computation->DoProcess(input, nullptr), "unavailable");
    }).AsyncVia(invoker)
            .Run())
        .ThrowOnError();
    EXPECT_THROW_WITH_SUBSTRING(function->SavedContext->GetOutputSystemTimestamp(), "unavailable");
}

TEST(TOutputSystemTimestampTest, TransformContextIsScopedToProcess)
{
    TestAdapterAvailability<TProcessFunctionComputation>();
}

TEST(TOutputSystemTimestampTest, TransformSourceContextIsScopedToProcess)
{
    TestAdapterAvailability<TProcessFunctionTransformOrderedSourceComputation>();
}

TEST(TOutputSystemTimestampTest, StableBatchContextAndSyncAreScoped)
{
    static_assert(TSwiftStableBatchSourceComputation::InvokesProcessFunctionSync);
    TestAdapterAvailability<TSwiftStableBatchSourceComputation>();
}

////////////////////////////////////////////////////////////////////////////////

} // namespace
} // namespace NYT::NFlow::NTesting
