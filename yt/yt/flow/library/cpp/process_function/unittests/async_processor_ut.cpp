#include "adapter_test_context.h"

#include <yt/yt/flow/library/cpp/process_function/host/computation.h>
#include <yt/yt/flow/library/cpp/process_function/host/runtime_init_context.h>

#include <yt/yt/flow/library/cpp/process_function/testing/entity_builders.h>
#include <yt/yt/flow/library/cpp/process_function/testing/process_function_test_harness.h>
#include <yt/yt/flow/library/cpp/process_function/testing/recording_output_collector.h>
#include <yt/yt/flow/library/cpp/process_function/testing/test_state_environment.h>

#include <yt/yt/flow/library/cpp/computation/async_processor_manager.h>

#include <yt/yt/flow/library/cpp/common/async_processor.h>
#include <yt/yt/flow/library/cpp/common/input_context.h>
#include <yt/yt/flow/library/cpp/common/key.h>
#include <yt/yt/flow/library/cpp/common/message_trace_context.h>
#include <yt/yt/flow/library/cpp/common/registry.h>
#include <yt/yt/flow/library/cpp/common/runtime_context.h>
#include <yt/yt/flow/library/cpp/common/spec.h>
#include <yt/yt/flow/library/cpp/common/state_client.h>

#include <yt/yt/client/table_client/schema.h>

#include <yt/yt/core/concurrency/action_queue.h>
#include <yt/yt/core/concurrency/scheduler_api.h>

#include <yt/yt/core/test_framework/framework.h>

#include <util/system/type_name.h>

namespace NYT::NFlow::NTesting {
namespace {

using namespace NConcurrency;

////////////////////////////////////////////////////////////////////////////////

struct TProbeTask
    : public TYsonMessage
{
    std::string TraceParent;

    REGISTER_YSON_STRUCT(TProbeTask);

    static void Register(TRegistrar registrar)
    {
        registrar.Parameter("trace_parent", &TThis::TraceParent)
            .Default();
    }
};

struct TProbeResult
    : public TYsonMessage
{
    i64 Value = 0;

    REGISTER_YSON_STRUCT(TProbeResult);

    static void Register(TRegistrar registrar)
    {
        registrar.Parameter("value", &TThis::Value)
            .Default();
    }
};

//! Registers an async processor whose result handler records what it gets.
class TAsyncProbeFunction
    : public IProcessFunction
{
public:
    TAsyncProcessorDescriptorPtr Descriptor;
    std::vector<i64> Values;
    std::vector<TWatermarkStatePtr> WatermarkStates;
    std::vector<IOutputCollectorPtr> Outputs;
    IComputationTracerPtr InitTracer;
    bool Propagate = true;
    NTracing::TTraceContextPtr StartContext;
    NTracing::TTraceContextPtr ResultContext;

    void Init(const IRuntimeInitContextPtr& initContext) override
    {
        InitTracer = initContext->GetComputationTracer();
        EXPECT_EQ(InitTracer, initContext->WithPrefix("child")->GetComputationTracer());
        initContext->InitAsyncProcessor(
            Processor_,
            "probe",
            Propagate
                ? BIND(&TAsyncProbeFunction::Start, Unretained(this))
                : BIND_NO_PROPAGATE(&TAsyncProbeFunction::Start, Unretained(this)),
            Propagate
                ? BIND(&TAsyncProbeFunction::OnResult, Unretained(this))
                : BIND_NO_PROPAGATE(&TAsyncProbeFunction::OnResult, Unretained(this)));
        Descriptor = Processor_.GetDescriptor();
    }

    void ProcessTimer(const TInputTimerConstPtr&, const IOutputCollectorPtr& output, const IRuntimeContextPtr&) override
    {
        output->Add(Processor_, New<TProbeTask>());
    }

private:
    TAsyncProcessorHandle<TProbeTask, TProbeResult> Processor_;

    TFuture<TIntrusivePtr<TProbeResult>> Start(TIntrusivePtr<TProbeTask> /*task*/)
    {
        StartContext = NTracing::TryGetCurrentTraceContext();
        return MakeFuture(New<TProbeResult>());
    }

    void OnResult(
        const TCompletedAsyncTask<TProbeTask, TProbeResult>& completedTask,
        const IOutputCollectorPtr& output,
        const IRuntimeContextPtr& context)
    {
        auto result = completedTask.GetResult()
            .ValueOrThrow();
        ResultContext = NTracing::TryGetCurrentTraceContext();
        Values.push_back(result->Value);
        WatermarkStates.push_back(context->GetEpochWatermarkState());
        Outputs.push_back(output);
        EXPECT_EQ(InitTracer, context->GetComputationTracer());
    }
};

YT_FLOW_DEFINE_PROCESS_FUNCTION(TAsyncProbeFunction);

class TDefaultTracingFunction
    : public IProcessFunction
{
public:
    std::vector<NTracing::TTraceContextPtr> Contexts;
    NTracing::TTraceContextPtr InitContext;
    bool Fail = false;

    void Init(const IRuntimeInitContextPtr& /*context*/) override
    {
        InitContext = NTracing::TryGetCurrentTraceContext();
    }

    void ProcessMessage(const TInputMessageConstPtr&, const IOutputCollectorPtr&, const IRuntimeContextPtr&) override
    {
        RecordContext();
    }

    void ProcessTimer(const TInputTimerConstPtr&, const IOutputCollectorPtr&, const IRuntimeContextPtr&) override
    {
        RecordContext();
    }

    void ProcessVisit(const TInputVisitConstPtr&, const IOutputCollectorPtr&, const IRuntimeContextPtr&) override
    {
        RecordContext();
    }

private:
    void RecordContext()
    {
        auto* current = NTracing::TryGetCurrentTraceContext();
        ASSERT_TRUE(current);
        EXPECT_FALSE(current->IsRecorded());
        NTracing::TChildTraceContextGuard child("NoMessageTrace");
        EXPECT_EQ(NTracing::TryGetCurrentTraceContext(), current);
        Contexts.push_back(current);
        if (Fail) {
            THROW_ERROR_EXCEPTION("User callback failed");
        }
    }
};

YT_FLOW_DEFINE_PROCESS_FUNCTION(TDefaultTracingFunction);

constexpr TStringBuf AsyncTraceParent = "00-0123456789abcdef0123456789abcdef-0123456789abcdef-01";

class TTracedAsyncFunction
    : public IProcessFunction
{
public:
    NTracing::TTraceContextPtr MessageSpan;
    NTracing::TTraceContextPtr StartSpan;
    NTracing::TTraceContextPtr ResultSpan;

    void Init(const IRuntimeInitContextPtr& initContext) override
    {
        initContext->InitAsyncProcessor(
            Processor_,
            "traced_probe",
            BIND_NO_PROPAGATE(&TTracedAsyncFunction::Start, Unretained(this)),
            BIND_NO_PROPAGATE(&TTracedAsyncFunction::OnResult, Unretained(this)));
    }

    void ProcessMessage(
        const TInputMessageConstPtr& /*message*/,
        const IOutputCollectorPtr& /*output*/,
        const IRuntimeContextPtr& /*context*/) override
    {
        auto span = TryCreateMessageTraceContext("ProcessMessage", AsyncTraceParent);
        ASSERT_TRUE(span);
        NTracing::TTraceContextGuard guard(span);
        MessageSpan = span;
    }

    void ProcessTimer(
        const TInputTimerConstPtr& /*timer*/,
        const IOutputCollectorPtr& output,
        const IRuntimeContextPtr& /*context*/) override
    {
        ASSERT_TRUE(MessageSpan);
        auto task = New<TProbeTask>();
        task->TraceParent = NTracing::FormatTraceParent(MessageSpan->GetSpanContext());
        output->Add(Processor_, std::move(task));
    }

private:
    TAsyncProcessorHandle<TProbeTask, TProbeResult> Processor_;

    TFuture<TIntrusivePtr<TProbeResult>> Start(TIntrusivePtr<TProbeTask> task)
    {
        auto span = TryCreateMessageTraceContext("Start", task->TraceParent);
        THROW_ERROR_EXCEPTION_UNLESS(span, "Expected a sampled start span");
        NTracing::TTraceContextGuard guard(span);
        StartSpan = span;
        return MakeFuture(New<TProbeResult>());
    }

    void OnResult(
        const TCompletedAsyncTask<TProbeTask, TProbeResult>& completedTask,
        const IOutputCollectorPtr& /*output*/,
        const IRuntimeContextPtr& /*context*/)
    {
        auto span = TryCreateMessageTraceContext("Result", completedTask.GetTask().TraceParent);
        ASSERT_TRUE(span);
        NTracing::TTraceContextGuard guard(span);
        ResultSpan = span;
    }
};

YT_FLOW_DEFINE_PROCESS_FUNCTION(TTracedAsyncFunction);

//! Sends a task from every timer and counts the tasks of the key in its state. The result handler sends
//! one more task after a failed one; otherwise it adds a timer whose trigger is that count.
//! The failed tasks alternate between a null future and an exception.
class TAsyncRetryFunction
    : public IProcessFunction
{
public:
    //! The number of tasks that fail before one succeeds.
    int FailuresLeft = 0;
    std::vector<IRuntimeContextPtr> ResultContexts;

    void Init(const IRuntimeInitContextPtr& initContext) override
    {
        initContext->InitClient<i64>(Attempts_, "attempts");
        initContext->InitAsyncProcessor(
            Processor_,
            "probe",
            BIND(&TAsyncRetryFunction::Start, Unretained(this)),
            BIND(&TAsyncRetryFunction::OnResult, Unretained(this)));
    }

    // A message cannot be the root of a task.
    void ProcessMessage(
        const TInputMessageConstPtr& /*message*/,
        const IOutputCollectorPtr& output,
        const IRuntimeContextPtr& /*context*/) override
    {
        output->Add(Processor_, New<TProbeTask>());
    }

    void ProcessTimer(
        const TInputTimerConstPtr& timer,
        const IOutputCollectorPtr& output,
        const IRuntimeContextPtr& /*context*/) override
    {
        AddTask(timer, output);
    }

private:
    TMutableStateKeyClient<i64> Attempts_;
    TAsyncProcessorHandle<TProbeTask, TProbeResult> Processor_;

    void AddTask(const TInputTimerConstPtr& timer, const IOutputCollectorPtr& output)
    {
        auto attempts = Attempts_.GetState(timer->Key);
        *attempts = *attempts + 1;
        output->Add(Processor_, New<TProbeTask>());
    }

    TFuture<TIntrusivePtr<TProbeResult>> Start(TIntrusivePtr<TProbeTask> /*task*/)
    {
        if (FailuresLeft > 0) {
            if (--FailuresLeft % 2 == 0) {
                THROW_ERROR_EXCEPTION("Probe failed");
            }
            return {};
        }
        return MakeFuture(New<TProbeResult>());
    }

    void OnResult(
        const TCompletedAsyncTask<TProbeTask, TProbeResult>& completedTask,
        const IOutputCollectorPtr& output,
        const IRuntimeContextPtr& context)
    {
        ResultContexts.push_back(context);
        const auto& timer = completedTask.GetRootTimer();
        if (!completedTask.GetResult().IsOK()) {
            AddTask(timer, output);
            return;
        }
        output->AddTimer(TSystemTimestamp(*Attempts_.GetState(timer->Key)));
    }
};

//! Adds |TasksPerEpoch| tasks and |TimersPerEpoch| timers right in the batch, so they descend from all
//! the inputs of the epoch.
class TAsyncBatchFunction
    : public IBatchProcessFunction
{
public:
    int TasksPerEpoch = 1;
    int TimersPerEpoch = 0;

    void Init(const IRuntimeInitContextPtr& initContext) override
    {
        initContext->InitAsyncProcessor(
            Processor_,
            "probe",
            BIND([] (TIntrusivePtr<TProbeTask> /*task*/) {
                return MakeFuture(New<TProbeResult>());
            }),
            BIND([] (const TCompletedAsyncTask<TProbeTask, TProbeResult>& /*completedTask*/, const IOutputCollectorPtr& /*output*/, const IRuntimeContextPtr& /*context*/) {
            }));
    }

    void Process(
        const IInputContextPtr& /*input*/,
        const IOutputCollectorPtr& output,
        const IRuntimeContextPtr& /*context*/) override
    {
        for (int index = 0; index < TasksPerEpoch; ++index) {
            output->Add(Processor_, New<TProbeTask>());
        }
        for (int index = 0; index < TimersPerEpoch; ++index) {
            output->AddTimer(TSystemTimestamp(index + 1));
        }
    }

private:
    TAsyncProcessorHandle<TProbeTask, TProbeResult> Processor_;
};

//! Registers two async processors under the same name.
class TDuplicateAsyncProcessorFunction
    : public IProcessFunction
{
public:
    void Init(const IRuntimeInitContextPtr& initContext) override
    {
        for (auto* processor : {&First_, &Second_}) {
            initContext->InitAsyncProcessor(
                *processor,
                "probe",
                BIND([] (TIntrusivePtr<TProbeTask> /*task*/) {
                    return MakeFuture(New<TProbeResult>());
                }),
                BIND([] (const TCompletedAsyncTask<TProbeTask, TProbeResult>& /*completedTask*/, const IOutputCollectorPtr& /*output*/, const IRuntimeContextPtr& /*context*/) {
                }));
        }
    }

private:
    TAsyncProcessorHandle<TProbeTask, TProbeResult> First_;
    TAsyncProcessorHandle<TProbeTask, TProbeResult> Second_;
};

// ApplyPendingStates and Function_ are protected, hence this exposing subclass of the registered adapter.
class TSeededAdapterComputation
    : public TProcessFunctionComputation
{
public:
    using TProcessFunctionComputation::ApplyPendingStates;
    using TProcessFunctionComputation::Function_;
    using TProcessFunctionComputation::TProcessFunctionComputation;
    using TProcessFunctionComputation::Tracer_;
};

TComputationSpecPtr MakeSpec(TStringBuf computationClassName)
{
    auto spec = New<TComputationSpec>();
    spec->ComputationClassName = computationClassName;
    spec->ProcessingFunction = std::string(TypeName<TAsyncProbeFunction>());
    return spec;
}

TUntypedCompletedAsyncTaskPtr MakeCompletedTask(TAsyncProcessorDescriptorPtr processor, i64 value)
{
    auto result = New<TProbeResult>();
    result->Value = value;
    auto task = New<TUntypedCompletedAsyncTask>();
    task->Processor = std::move(processor);
    task->Task = New<TProbeTask>();
    task->Result = TYsonMessagePtr(std::move(result));
    return task;
}

////////////////////////////////////////////////////////////////////////////////

TEST(TProcessFunctionAsyncProcessorTest, HostAndHarnessDisableTracingOncePerBatch)
{
    auto queue = New<TActionQueue>("UserTracingTest");
    auto invoker = queue->GetInvoker();
    WaitFor(BIND([&] {
        auto epoch = NTracing::TTraceContext::NewRoot("Epoch");
        epoch->SetSampled(true);
        NTracing::TCurrentTraceContextGuard epochGuard(epoch);
        auto key = MakeKey<ui64>(1);
        auto input = New<TInputContext>(
            std::vector{MakeTestMessage("input", key, New<NTableClient::TTableSchema>())},
            std::vector{MakeTestTimer(key, TSystemTimestamp(1))},
            std::vector{MakeTestVisit(key, "input")});
        for (bool useHarness : {false, true}) {
            TTestStateEnvironment environment;
            TIntrusivePtr<TDefaultTracingFunction> function;
            TCallback<void()> process;
            if (useHarness) {
                function = New<TDefaultTracingFunction>();
                auto harness = std::make_shared<TProcessFunctionTestHarness>(environment, function);
                process = BIND_NO_PROPAGATE([harness, input] {
                    harness->RunEpoch(input);
                });
            } else {
                auto spec = MakeSpec("NYT::NFlow::TProcessFunctionComputation");
                spec->ProcessingFunction = std::string(TypeName<TDefaultTracingFunction>());
                auto computation = New<TSeededAdapterComputation>(
                    MakeAdapterTestComputationContext(invoker, spec),
                    MakeAdapterTestDynamicComputationContext());
                computation->DoInit(environment.GetStateManager()->CreateContext());
                computation->UpdateWatermarkState(New<TWatermarkState>());
                computation->ApplyPendingStates();
                function = DynamicPointerCast<TDefaultTracingFunction>(computation->Function_);
                process = BIND_NO_PROPAGATE([computation, input] {
                    computation->DoProcess(input, New<TRecordingOutputCollector>());
                });
            }
            process();
            EXPECT_EQ(function->InitContext, epoch);
            ASSERT_EQ(function->Contexts.size(), 3u);
            auto disabled = function->Contexts.front();
            for (const auto& context : function->Contexts) {
                EXPECT_EQ(context, disabled);
            }
            EXPECT_TRUE(disabled->IsFinished());
            EXPECT_EQ(NTracing::TryGetCurrentTraceContext(), epoch.Get());
            const auto cpu = epoch->GetElapsedCpuTime();
            constexpr NProfiling::TCpuDuration Delta = 100;
            disabled->IncrementElapsedCpuTime(Delta);
            EXPECT_EQ(epoch->GetElapsedCpuTime(), cpu + Delta);
            function->Fail = true;
            EXPECT_THROW_WITH_SUBSTRING(process(), "User callback failed");
            EXPECT_EQ(NTracing::TryGetCurrentTraceContext(), epoch.Get());
            EXPECT_TRUE(epoch->IsSampled());
            EXPECT_FALSE(epoch->IsFinished());
        }
    }).AsyncVia(invoker)
            .Run())
        .ThrowOnError();
}

TEST(TProcessFunctionAsyncProcessorTest, HarnessAsyncCallbacksDisableTracing)
{
    auto epoch = NTracing::TTraceContext::NewRoot("Epoch");
    epoch->SetSampled(true);
    NTracing::TCurrentTraceContextGuard epochGuard(epoch);
    TTestStateEnvironment environment;
    auto function = New<TAsyncProbeFunction>();
    function->Propagate = false;
    TProcessFunctionTestHarness harness(environment, function);
    harness.RunEpoch({}, {MakeTestTimer(MakeKey<ui64>(1), TSystemTimestamp(1))});
    harness.RunEpoch({}, {}, {});
    for (const auto& context : {function->StartContext, function->ResultContext}) {
        ASSERT_TRUE(context);
        EXPECT_FALSE(context->IsRecorded());
        EXPECT_TRUE(context->IsFinished());
    }
    EXPECT_EQ(NTracing::TryGetCurrentTraceContext(), epoch.Get());
    EXPECT_TRUE(epoch->IsSampled());
    EXPECT_FALSE(epoch->IsFinished());
}

TEST(TProcessFunctionAsyncProcessorTest, DirectCallbacksDisableTracingAndPreserveCapturedContext)
{
    auto queue = New<TActionQueue>("AsyncTracingTest");
    auto invoker = queue->GetInvoker();
    WaitFor(BIND([&] {
        TTestStateEnvironment environment;
        auto epoch = NTracing::TTraceContext::NewRoot("Epoch");
        epoch->SetSampled(true);
        NTracing::TCurrentTraceContextGuard epochGuard(epoch);
        auto runtime = TTestRuntimeContextBuilder().Build();
        for (bool propagate : {false, true}) {
            auto manager = New<TAsyncProcessorManager>(invoker, NProfiling::TProfiler(), NLogging::TLogger("Test"));
            auto init = New<TRuntimeInitContext>(
                environment.GetStateManager()->CreateContext(/*prefix*/ {}, manager),
                environment.GetStateManager(),
                environment.GetComputationId(),
                environment.GetPartitionId(),
                /*parametersNode*/ nullptr,
                /*parametersObject*/ nullptr,
                THashMap<TResourceId, IResourcePtr>{},
                NProfiling::TProfiler(),
                /*httpClient*/ nullptr,
                /*httpsClient*/ nullptr,
                BIND_NO_PROPAGATE([runtime] {
                    return runtime;
                }));
            auto function = New<TAsyncProbeFunction>();
            function->Propagate = propagate;
            function->Init(init);
            WaitFor(function->Descriptor->Start(New<TProbeTask>())).ThrowOnError();
            function->Descriptor->ResultHandler(MakeCompletedTask(function->Descriptor, 1), New<TRecordingOutputCollector>());
            for (const auto& context : {function->StartContext, function->ResultContext}) {
                ASSERT_TRUE(context);
                EXPECT_EQ(context->IsSampled(), propagate);
                if (propagate) {
                    EXPECT_EQ(context, epoch);
                } else {
                    EXPECT_FALSE(context->IsRecorded());
                    EXPECT_TRUE(context->IsFinished());
                    const auto cpu = epoch->GetElapsedCpuTime();
                    context->IncrementElapsedCpuTime(100);
                    EXPECT_EQ(epoch->GetElapsedCpuTime(), cpu + 100);
                }
            }
            EXPECT_EQ(NTracing::TryGetCurrentTraceContext(), epoch.Get());
            EXPECT_FALSE(epoch->IsFinished());
            manager->Stop();
        }
    }).AsyncVia(invoker)
            .Run())
        .ThrowOnError();
}

// The results are processed before DoProcess(), which is where the adapter refreshes the runtime
// context for the other hooks, so every result handler must see the state of its own epoch.
TEST(TProcessFunctionAsyncProcessorTest, ResultHandlerGetsContextOfCurrentEpoch)
{
    auto queue = New<TActionQueue>("AsyncProcessorTest");
    auto invoker = queue->GetInvoker();
    auto context = MakeAdapterTestComputationContext(invoker, MakeSpec("NYT::NFlow::TProcessFunctionComputation"));
    auto dynamicContext = MakeAdapterTestDynamicComputationContext();
    TTestStateEnvironment environment;
    auto manager = New<TAsyncProcessorManager>(invoker, NProfiling::TProfiler(), NLogging::TLogger("Test"));

    TIntrusivePtr<TAsyncProbeFunction> function;
    std::vector<TWatermarkStatePtr> watermarkStates;
    std::vector<IOutputCollectorPtr> outputs;
    WaitFor(
        BIND([&] {
            auto computation = New<TSeededAdapterComputation>(context, dynamicContext);
            computation->DoInit(environment.GetStateManager()->CreateContext(/*prefix*/ {}, manager));
            function = DynamicPointerCast<TAsyncProbeFunction>(computation->Function_);
            ASSERT_TRUE(function);
            ASSERT_TRUE(computation->Tracer_);
            EXPECT_EQ(computation->Tracer_, function->InitTracer);
            for (i64 value : {1, 2}) {
                watermarkStates.push_back(New<TWatermarkState>());
                computation->UpdateWatermarkState(watermarkStates.back());
                computation->ApplyPendingStates();
                outputs.push_back(New<TRecordingOutputCollector>());
                function->Descriptor->ResultHandler(MakeCompletedTask(function->Descriptor, value), outputs.back());
            }
            manager->Stop();
        }).AsyncVia(invoker)
            .Run())
        .ThrowOnError();

    ASSERT_TRUE(function);
    EXPECT_EQ(function->Values, std::vector<i64>({1, 2}));
    EXPECT_EQ(function->WatermarkStates, watermarkStates);
    EXPECT_EQ(function->Outputs, outputs);
}

TEST(TProcessFunctionAsyncProcessorTest, ExplicitlyCarriesTraceParentAcrossCallbacks)
{
    auto queue = New<TActionQueue>("AsyncProcessorTraceTest");
    auto invoker = queue->GetInvoker();
    auto spec = MakeSpec("NYT::NFlow::TProcessFunctionComputation");
    spec->ProcessingFunction = std::string(TypeName<TTracedAsyncFunction>());
    auto context = MakeAdapterTestComputationContext(invoker, std::move(spec));
    auto dynamicContext = MakeAdapterTestDynamicComputationContext();
    TTestStateEnvironment environment;
    auto manager = New<TAsyncProcessorManager>(invoker, NProfiling::TProfiler(), NLogging::TLogger("Test"));
    auto timer = MakeTestTimer(MakeKey<ui64>(1), TSystemTimestamp(1));
    auto output = New<TRecordingOutputCollector>();
    const auto& stateManager = environment.GetStateManager();
    auto computation = WaitFor(
        BIND([context, dynamicContext, stateManager, manager, timer, output] {
            auto computation = New<TSeededAdapterComputation>(context, dynamicContext);
            computation->DoInit(stateManager->CreateContext(/*prefix*/ {}, manager));
            computation->UpdateWatermarkState(New<TWatermarkState>());
            computation->ApplyPendingStates();

            auto message = MakeTestMessage("input", timer->Key, New<NTableClient::TTableSchema>());
            computation->DoProcess(
                New<TInputContext>(std::vector{message}, std::vector<TInputTimerConstPtr>{}),
                output);
            computation->DoProcess(
                New<TInputContext>(std::vector<TInputMessageConstPtr>{}, std::vector{timer}),
                output);
            EXPECT_EQ(output->GetTasks().size(), 1u);

            auto ambient = NTracing::TTraceContext::NewRoot("Start epoch");
            NTracing::TCurrentTraceContextGuard guard(ambient);
            manager->Start(output->GetTasks());
            EXPECT_EQ(NTracing::TryGetCurrentTraceContext(), ambient.Get());
            return computation;
        }).AsyncVia(invoker)
            .Run())
        .ValueOrThrow();

    auto function = DynamicPointerCast<TTracedAsyncFunction>(computation->Function_);
    ASSERT_TRUE(function);

    WaitFor(
        BIND([manager, timer, output] {
            auto tasks = manager->TakeReady({timer->StreamId}, /*maxRows*/ 1, /*maxByteSize*/ 1_KB);
            EXPECT_EQ(tasks.size(), 1u);
            if (!tasks.empty()) {
                auto ambient = NTracing::TTraceContext::NewRoot("Result epoch");
                NTracing::TCurrentTraceContextGuard guard(ambient);
                tasks.front()->Processor->ResultHandler(tasks.front(), output->SetParents({}, {timer}, {}));
                EXPECT_EQ(NTracing::TryGetCurrentTraceContext(), ambient.Get());
            }
            manager->Stop();
        }).AsyncVia(invoker)
            .Run())
        .ThrowOnError();

    ASSERT_TRUE(function->MessageSpan);
    ASSERT_TRUE(function->StartSpan);
    ASSERT_TRUE(function->ResultSpan);
    NTracing::TSpanContext remote;
    ASSERT_TRUE(NTracing::TryParseTraceParent(AsyncTraceParent, remote));
    EXPECT_EQ(function->MessageSpan->GetTraceId(), remote.TraceId);
    EXPECT_EQ(function->MessageSpan->GetParentSpanId(), remote.SpanId);
    for (const auto& span : {function->StartSpan, function->ResultSpan}) {
        EXPECT_TRUE(span->IsFinished());
        EXPECT_TRUE(span->IsSampled());
        EXPECT_EQ(span->GetTraceId(), remote.TraceId);
        EXPECT_EQ(span->GetParentSpanId(), function->MessageSpan->GetSpanId());
    }
    EXPECT_NE(function->StartSpan->GetSpanId(), function->ResultSpan->GetSpanId());
}

// The job context of a computation without async processors has no manager.
TEST(TProcessFunctionAsyncProcessorTest, HostRejectsAsyncProcessorsWithoutManager)
{
    auto queue = New<TActionQueue>("AsyncProcessorTest");
    auto invoker = queue->GetInvoker();
    auto context = MakeAdapterTestComputationContext(
        invoker,
        MakeSpec("NYT::NFlow::TProcessFunctionTransformOrderedSourceComputation"));
    auto dynamicContext = MakeAdapterTestDynamicComputationContext();
    TTestStateEnvironment environment;

    auto result = WaitFor(
        BIND([&] {
            auto computation = New<TProcessFunctionTransformOrderedSourceComputation>(context, dynamicContext);
            computation->DoInit(environment.GetStateManager()->CreateContext());
        }).AsyncVia(invoker)
            .Run());
    EXPECT_THROW_WITH_SUBSTRING(result.ThrowOnError(), "Async processors are not supported by this computation");
}

// Without the provider the results would have no context, so the processor is rejected at Init.
TEST(TProcessFunctionAsyncProcessorTest, HostRejectsAsyncProcessorsWithoutResultHandlerContext)
{
    auto queue = New<TActionQueue>("AsyncProcessorTest");
    auto invoker = queue->GetInvoker();
    TTestStateEnvironment environment;
    auto manager = New<TAsyncProcessorManager>(invoker, NProfiling::TProfiler(), NLogging::TLogger("Test"));
    auto initContext = New<TRuntimeInitContext>(
        environment.GetStateManager()->CreateContext(/*prefix*/ {}, manager),
        environment.GetStateManager(),
        environment.GetComputationId(),
        environment.GetPartitionId());

    EXPECT_THROW_WITH_SUBSTRING(
        New<TAsyncProbeFunction>()->Init(initContext),
        "Async processors are not supported by this host of the process function");
}

// The harness runs the tasks of an epoch in the next one, as the worker does after a commit.
TEST(TProcessFunctionAsyncProcessorTest, HarnessRunsTasksAndPassesResultsToHandlers)
{
    TTestStateEnvironment environment;
    auto function = New<TAsyncRetryFunction>();
    function->FailuresLeft = 2;
    TProcessFunctionTestHarness harness(environment, function);
    auto timer = MakeTestTimer(MakeKey<ui64>(1), TSystemTimestamp(1));

    harness.RunEpoch({}, {timer});
    ASSERT_EQ(std::ssize(harness.GetTasks()), 1);
    EXPECT_EQ(harness.GetTasks()[0].RootTimer, timer);
    EXPECT_TRUE(function->ResultContexts.empty());

    // The task fails, so its result handler sends one more task of the same timer.
    for (int failure = 0; failure < 2; ++failure) {
        harness.RunEpoch({}, {}, {});
        ASSERT_EQ(std::ssize(harness.GetTasks()), 1);
        EXPECT_EQ(harness.GetTasks()[0].RootTimer, timer);
        EXPECT_TRUE(harness.GetTimers().empty());
    }

    // The handler reads the state of the key of the root timer, which is not an input of the epoch.
    harness.RunEpoch({}, {}, {});
    EXPECT_TRUE(harness.GetTasks().empty());
    ASSERT_EQ(std::ssize(harness.GetTimers()), 1);
    EXPECT_EQ(harness.GetTimers()[0].TriggerTimestamp, TSystemTimestamp(3));
    EXPECT_EQ(harness.GetTimers()[0].ParentIds, std::vector{timer->MessageId});
    EXPECT_EQ(function->ResultContexts, std::vector<IRuntimeContextPtr>(3, harness.GetContext()));

    harness.RunEpoch({}, {}, {});
    EXPECT_TRUE(harness.GetTimers().empty());
    EXPECT_EQ(std::ssize(function->ResultContexts), 3);
}

// The timer adds its task before the message fails the epoch; an epoch that did not commit starts no task.
TEST(TProcessFunctionAsyncProcessorTest, HarnessRejectsTaskWithoutRootTimer)
{
    TTestStateEnvironment environment;
    auto function = New<TAsyncRetryFunction>();
    TProcessFunctionTestHarness harness(environment, function);
    auto message = MakeTestMessage("input", MakeKey<ui64>(1), New<NTableClient::TTableSchema>());
    auto timer = MakeTestTimer(MakeKey<ui64>(1), TSystemTimestamp(1));

    EXPECT_THROW_WITH_SUBSTRING(
        harness.RunEpoch({message}, {timer}),
        "must have a single parent, a swift timer");
    EXPECT_EQ(std::ssize(harness.GetTasks()), 1);

    harness.RunEpoch({}, {}, {});
    EXPECT_TRUE(function->ResultContexts.empty());
}

// As in the worker, the batch gets a collector whose parents are the inputs of the epoch.
TEST(TProcessFunctionAsyncProcessorTest, HarnessPassesInputsAsParentsOfBatch)
{
    TTestStateEnvironment environment;
    TProcessFunctionTestHarness harness(environment, New<TAsyncBatchFunction>());
    auto timer = MakeTestTimer(MakeKey<ui64>(1), TSystemTimestamp(1));

    harness.RunEpoch({}, {timer});
    ASSERT_EQ(std::ssize(harness.GetTasks()), 1);
    EXPECT_EQ(harness.GetTasks()[0].RootTimer, timer);
}

TEST(TProcessFunctionAsyncProcessorTest, HarnessRejectsTwoTasksOfTimerInEpoch)
{
    TTestStateEnvironment environment;
    auto function = New<TAsyncBatchFunction>();
    function->TasksPerEpoch = 2;
    TProcessFunctionTestHarness harness(environment, function);

    EXPECT_THROW_WITH_SUBSTRING(
        harness.RunEpoch({}, {MakeTestTimer(MakeKey<ui64>(1), TSystemTimestamp(1))}),
        "gets two tasks in one epoch");
}

// As in the worker, a timer that gets a task may not emit outputs: a restart would replay them.
TEST(TProcessFunctionAsyncProcessorTest, HarnessRejectsOutputsOfTimerWithTask)
{
    TTestStateEnvironment environment;
    auto function = New<TAsyncBatchFunction>();
    function->TimersPerEpoch = 1;
    TProcessFunctionTestHarness harness(environment, function);

    EXPECT_THROW_WITH_SUBSTRING(
        harness.RunEpoch({}, {MakeTestTimer(MakeKey<ui64>(1), TSystemTimestamp(1))}),
        "adds a task and a timer in one epoch");
}

TEST(TProcessFunctionAsyncProcessorTest, HarnessChecksAsyncProcessorNamesOfEachInit)
{
    TTestStateEnvironment environment;
    TProcessFunctionTestHarness duplicate(environment, New<TDuplicateAsyncProcessorFunction>());
    EXPECT_THROW_WITH_SUBSTRING(duplicate.RunEpoch({}, {}, {}), "Async processor \"probe\" is registered twice");

    // The names are checked per Init, so several functions of the environment may use the same name.
    for (int job = 0; job < 2; ++job) {
        TProcessFunctionTestHarness harness(environment, New<TAsyncBatchFunction>());
        harness.RunEpoch({}, {MakeTestTimer(MakeKey<ui64>(1), TSystemTimestamp(1))});
    }
}

////////////////////////////////////////////////////////////////////////////////

} // namespace
} // namespace NYT::NFlow::NTesting
