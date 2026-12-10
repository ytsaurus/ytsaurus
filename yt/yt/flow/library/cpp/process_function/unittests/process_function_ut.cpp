#include <yt/yt/flow/library/cpp/common/unittests/mock/resource.h>

#include <yt/yt/flow/library/cpp/common/process_function.h>
#include <yt/yt/flow/library/cpp/common/runtime_context.h>
#include <yt/yt/flow/library/cpp/common/runtime_init_context.h>

#include <yt/yt/flow/library/cpp/common/registry.h>

#include <yt/yt/flow/library/cpp/process_function/testing/entity_builders.h>
#include <yt/yt/flow/library/cpp/process_function/testing/in_memory_external_state_manager.h>
#include <yt/yt/flow/library/cpp/process_function/testing/process_function_test_harness.h>
#include <yt/yt/flow/library/cpp/process_function/testing/recording_output_collector.h>
#include <yt/yt/flow/library/cpp/process_function/testing/test_runtime_context.h>
#include <yt/yt/flow/library/cpp/process_function/testing/test_state_environment.h>

#include <yt/yt/flow/library/cpp/computation/simple_external_state_manager.h>

#include <yt/yt/flow/library/cpp/common/input_context.h>
#include <yt/yt/flow/library/cpp/common/key.h>
#include <yt/yt/flow/library/cpp/common/message.h>
#include <yt/yt/flow/library/cpp/common/payload.h>
#include <yt/yt/flow/library/cpp/common/spec.h>
#include <yt/yt/flow/library/cpp/common/yson_message.h>

#include <yt/yt/flow/library/cpp/common/resource.h>

#include <yt/yt/flow/library/cpp/misc/retryable_client.h>
#include <yt/yt/flow/library/cpp/misc/retryable_transaction.h>
#include <yt/yt/flow/library/cpp/status_profiler/status_profiler.h>

#include <yt/yt/client/cache/cache.h>
#include <yt/yt/client/table_client/schema.h>
#include <yt/yt/client/unittests/mock/client.h>

#include <yt/yt/library/profiling/solomon/registry.h>
#include <yt/yt/library/profiling/testing.h>

#include <yt/yt/core/ytree/yson_struct.h>

#include <yt/yt/core/actions/bind.h>

#include <yt/yt/core/concurrency/scheduler_api.h>

#include <yt/yt/core/http/mock/client.h>

#include <yt/yt/core/test_framework/framework.h>
#include <yt/yt/core/yson/string.h>
#include <yt/yt/core/ytree/convert.h>

#include <util/generic/algorithm.h>
#include <util/generic/yexception.h>
#include <util/string/split.h>
#include <util/system/type_name.h>

#include <algorithm>

namespace NYT::NFlow {
namespace {

using namespace NTableClient;
using namespace NYTree;
using namespace NYson;
using namespace NYT::NFlow::NTesting;

////////////////////////////////////////////////////////////////////////////////

struct TWordMessage
    : public TYsonMessage
{
    std::string Word;

    REGISTER_YSON_STRUCT(TWordMessage);

    static void Register(TRegistrar registrar)
    {
        registrar.Parameter("word", &TThis::Word)
            .Default();
    }
};

YT_FLOW_DEFINE_YSON_MESSAGE(TWordMessage);

////////////////////////////////////////////////////////////////////////////////

//! Per-key counter. Increments internal key state and emits a timer carrying the count.
class TCountingRowFunction
    : public IProcessFunction
{
public:
    void Init(const IRuntimeInitContextPtr& initContext) override
    {
        initContext->InitClient<i64>(Counter_, "counter");
    }

    void ProcessMessage(
        const TInputMessageConstPtr& message,
        const IOutputCollectorPtr& output,
        const IRuntimeContextPtr& /*context*/) override
    {
        auto state = Counter_.GetState(message->Key);
        *state = *state + 1;
        output->AddTimer(TSystemTimestamp(*state));
    }

private:
    TMutableStateKeyClient<i64> Counter_;
};

////////////////////////////////////////////////////////////////////////////////

//! Splits the "text" column into words, emitting one TWordMessage per word. A plain row
//! function — used below under a source computation, but equally hostable by transform.
class TSplitFunction
    : public IProcessFunction
{
public:
    void ProcessMessage(
        const TInputMessageConstPtr& message,
        const IOutputCollectorPtr& output,
        const IRuntimeContextPtr& context) override
    {
        auto text = GetColumnValue<std::string>(message, "text");
        for (const auto& word : StringSplitter(text).Split(' ').SkipEmpty()) {
            auto wordMessage = New<TWordMessage>();
            wordMessage->Word = word;
            output->AddMessage(context->ConvertToMessage(wordMessage));
        }
    }
};

////////////////////////////////////////////////////////////////////////////////

//! Fills the columns of the output stream by hand instead of emitting a YSON message -- the
//! shape of a source that owns its output schema.
class TRawColumnFunction
    : public IProcessFunction
{
public:
    void ProcessMessage(
        const TInputMessageConstPtr& message,
        const IOutputCollectorPtr& output,
        const IRuntimeContextPtr& context) override
    {
        auto builder = context->MakeOutputMessageBuilder();
        builder.Payload().Set(GetColumnValue<std::string>(message, "text"), "value");
        output->AddMessage(builder.Finish());
    }
};

////////////////////////////////////////////////////////////////////////////////

//! Whole-batch variant of TSplitFunction: overrides Process to split every message in the
//! epoch's batch.
class TBatchSplitFunction
    : public IBatchProcessFunction
{
public:
    void Process(
        const IInputContextPtr& input,
        const IOutputCollectorPtr& output,
        const IRuntimeContextPtr& context) override
    {
        for (const auto& message : input->GetMessages()) {
            auto text = GetColumnValue<std::string>(message, "text");
            for (const auto& word : StringSplitter(text).Split(' ').SkipEmpty()) {
                auto wordMessage = New<TWordMessage>();
                wordMessage->Word = word;
                output->AddMessage(context->ConvertToMessage(wordMessage));
            }
        }
    }
};

////////////////////////////////////////////////////////////////////////////////

//! Whole-batch function: sees the whole epoch's input — all keys — in one call (the
//! Process analog) and emits a single summary of the total message count.
class TWholeBatchFunction
    : public IBatchProcessFunction
{
public:
    void Process(
        const IInputContextPtr& input,
        const IOutputCollectorPtr& output,
        const IRuntimeContextPtr& context) override
    {
        auto summary = New<TWordMessage>();
        summary->Word = Format("%v", input->GetMessages().size());
        output->AddMessage(context->ConvertToMessage(summary));
    }
};

//! Whole-key function: sees a key's messages and timers together in one call (the
//! ProcessKey analog) and emits a single summary of the counts.
class TKeySummaryFunction
    : public IKeyedBatchProcessFunction
{
public:
    void ProcessKey(
        const IInputContextPtr& input,
        const IOutputCollectorPtr& output,
        const IRuntimeContextPtr& context) override
    {
        auto summary = New<TWordMessage>();
        summary->Word = Format("%v:%v", input->GetMessages().size(), input->GetTimers().size());
        output->AddMessage(context->ConvertToMessage(summary));
    }
};

//! Throws only for a chosen key, so a test can assert the reported key is the failing one.
class TThrowForKeyFunction
    : public IKeyedBatchProcessFunction
{
public:
    explicit TThrowForKeyFunction(ui64 badKey)
        : BadKey_(badKey)
    { }

    void ProcessKey(
        const IInputContextPtr& input,
        const IOutputCollectorPtr& /*output*/,
        const IRuntimeContextPtr& /*context*/) override
    {
        auto key = ExtractFirstUintFromKey(input->GetMessages()[0]->Key);
        if (key == BadKey_) {
            THROW_ERROR_EXCEPTION("Boom for key %v", BadKey_);
        }
    }

private:
    const ui64 BadKey_;
};

//! Throws from every per-element hook, for the tagging tests.
class TThrowingElementFunction
    : public IProcessFunction
{
public:
    void ProcessMessage(
        const TInputMessageConstPtr& /*message*/,
        const IOutputCollectorPtr& /*output*/,
        const IRuntimeContextPtr& /*context*/) override
    {
        THROW_ERROR_EXCEPTION("Boom in message");
    }

    void ProcessTimer(
        const TInputTimerConstPtr& /*timer*/,
        const IOutputCollectorPtr& /*output*/,
        const IRuntimeContextPtr& /*context*/) override
    {
        THROW_ERROR_EXCEPTION("Boom in timer");
    }

    void ProcessVisit(
        const TInputVisitConstPtr& /*visit*/,
        const IOutputCollectorPtr& /*output*/,
        const IRuntimeContextPtr& /*context*/) override
    {
        THROW_ERROR_EXCEPTION("Boom in visit");
    }
};

//! Throws via Y_THROW_UNLESS, exercising the non-TError exception path.
class TYThrowUnlessKeyFunction
    : public IKeyedBatchProcessFunction
{
public:
    void ProcessKey(
        const IInputContextPtr& /*input*/,
        const IOutputCollectorPtr& /*output*/,
        const IRuntimeContextPtr& /*context*/) override
    {
        Y_THROW_UNLESS(false, "Y_THROW_UNLESS boom");
    }
};

////////////////////////////////////////////////////////////////////////////////

// User-defined parameters struct, deserialized from the spec's `function_parameters` block.
struct TThresholdParameters
    : public NYTree::TYsonStruct
{
    i64 Threshold = 0;

    REGISTER_YSON_STRUCT(TThresholdParameters);

    static void Register(TRegistrar registrar)
    {
        registrar.Parameter("threshold", &TThis::Threshold)
            .Default(0);
    }
};

// A parameters type nothing registers, used to assert typed-access mismatches throw.
struct TUnrelatedParameters
    : public NYTree::TYsonStruct
{
    REGISTER_YSON_STRUCT(TUnrelatedParameters);

    static void Register(TRegistrar /*registrar*/)
    { }
};

// Reads its static parameters in Init and its dynamic parameters per message; records both
// so the test can assert on them.
class TParameterReadingFunction
    : public IProcessFunction
{
public:
    void Init(const IRuntimeInitContextPtr& initContext) override
    {
        StaticThreshold = initContext->GetParameters<TThresholdParameters>()->Threshold;
    }

    void ProcessMessage(
        const TInputMessageConstPtr& /*message*/,
        const IOutputCollectorPtr& /*output*/,
        const IRuntimeContextPtr& context) override
    {
        RuntimeStaticThreshold = context->GetParameters<TThresholdParameters>()->Threshold;
        DynamicThreshold = context->GetDynamicParameters<TThresholdParameters>()->Threshold;
    }

    i64 StaticThreshold = -1;
    i64 RuntimeStaticThreshold = -1;
    i64 DynamicThreshold = -1;
};

////////////////////////////////////////////////////////////////////////////////

// Opts into the end-of-epoch sync phase by deriving ISyncProcessFunction.
class TSyncingProcessFunction
    : public IProcessFunction
    , public ISyncProcessFunction
{
public:
    void Sync(const IRetryableTransactionPtr& /*transaction*/, const IRuntimeContextPtr& /*context*/) override
    { }
};

////////////////////////////////////////////////////////////////////////////////

//! Per-key counter kept in external state: reads the "count" column, writes it back +1.
class TExternalCountingFunction
    : public IProcessFunction
{
public:
    void Init(const IRuntimeInitContextPtr& initContext) override
    {
        initContext->InitExternalStateClient(StateClient_, "/state");
    }

    void ProcessMessage(
        const TInputMessageConstPtr& message,
        const IOutputCollectorPtr& /*output*/,
        const IRuntimeContextPtr& /*context*/) override
    {
        auto state = StateClient_.GetState(message->Key);
        i64 count = state->GetColumnValue<std::optional<i64>>("count").value_or(0);
        TPayloadBuilder builder(state->Schema);
        builder.Set(count + 1, "count");
        state->Payload = builder.Finish();
    }

private:
    TMutableStateKeyClient<TSimpleExternalState> StateClient_;
};

//! Erases the message's external state while |Erase| is set, reads it otherwise.
class TExternalErasingFunction
    : public IProcessFunction
{
public:
    bool Erase = true;
    //! Whether a read right after the erase was rejected, as the epoch contract requires.
    bool SawErasedError = false;

    void Init(const IRuntimeInitContextPtr& initContext) override
    {
        initContext->InitExternalStateClient(StateClient_, "/state");
    }

    void ProcessMessage(
        const TInputMessageConstPtr& message,
        const IOutputCollectorPtr& /*output*/,
        const IRuntimeContextPtr& /*context*/) override
    {
        if (!Erase) {
            StateClient_.GetState(message->Key);
            return;
        }
        StateClient_.EraseState(message->Key);
        try {
            StateClient_.GetState(message->Key);
        } catch (const std::exception& ex) {
            SawErasedError = TString(ex.what()).Contains("was erased in this epoch");
        }
    }

private:
    TMutableStateKeyClient<TSimpleExternalState> StateClient_;
};

//! Reads a per-key "limit" from a read-only external state joiner and echoes it as a word.
class TJoinerReadingFunction
    : public IProcessFunction
{
public:
    void Init(const IRuntimeInitContextPtr& initContext) override
    {
        initContext->InitExternalStateClient(ReferenceJoiner_, "/reference");
    }

    void ProcessMessage(
        const TInputMessageConstPtr& message,
        const IOutputCollectorPtr& output,
        const IRuntimeContextPtr& context) override
    {
        auto state = ReferenceJoiner_.GetState(message->Key);
        i64 limit = state->GetColumnValue<std::optional<i64>>("limit").value_or(0);
        auto word = New<TWordMessage>();
        word->Word = Format("%v", limit);
        output->AddMessage(context->ConvertToMessage(word));
    }

private:
    TJoinedStateKeyClient<TSimpleExternalState> ReferenceJoiner_;
};

class TContextConstructorFunction
    : public IProcessFunction
{
public:
    explicit TContextConstructorFunction(const TProcessFunctionContextPtr& context)
        : ConstructorContext(context)
    { }

    void Init(const IRuntimeInitContextPtr& context) override
    {
        EXPECT_EQ(context, ConstructorContext->InitContext);
        ++InitCallCount;
    }

    const TProcessFunctionContextPtr ConstructorContext;
    int InitCallCount = 0;
};

class TBothConstructorsFunction
    : public IProcessFunction
{
public:
    TBothConstructorsFunction() = default;

    explicit TBothConstructorsFunction(const TProcessFunctionContextPtr& /*context*/)
        : UsedContextConstructor(true)
    { }

    bool UsedContextConstructor = false;
};

class TDependencyConstructorFunction
    : public IProcessFunction
{
public:
    explicit TDependencyConstructorFunction(const TProcessFunctionContextPtr& context)
        : InitContext(context->InitContext)
        , ClientsCache(context->ClientsCache)
        , Invoker(context->Invoker)
        , StatusProfiler(context->StatusProfiler)
        , PrimaryClient(context->RetryableClient)
        , HasLogger(static_cast<bool>(context->Logger))
    { }

    const IRuntimeInitContextPtr InitContext;
    const NClient::NCache::IClientsCachePtr ClientsCache;
    const IInvokerPtr Invoker;
    const IStatusProfilerPtr StatusProfiler;
    const IRetryableClientPtr PrimaryClient;
    const bool HasLogger;
};

class TMockClientsCache
    : public NClient::NCache::IClientsCache
{
public:
    NApi::IClientPtr GetClient(TStringBuf /*cluster*/) override
    {
        return nullptr;
    }
};

////////////////////////////////////////////////////////////////////////////////

// Register the test functions in the process-function registry (the hosting computation is
// chosen in the spec, not here).
YT_FLOW_DEFINE_PROCESS_FUNCTION(TCountingRowFunction);
YT_FLOW_DEFINE_PROCESS_FUNCTION(TSplitFunction);
YT_FLOW_DEFINE_PROCESS_FUNCTION(TBatchSplitFunction);
YT_FLOW_DEFINE_PROCESS_FUNCTION(TParameterReadingFunction, TThresholdParameters, TThresholdParameters);
YT_FLOW_DEFINE_PROCESS_FUNCTION(TSyncingProcessFunction);
YT_FLOW_DEFINE_PROCESS_FUNCTION(TExternalCountingFunction);
YT_FLOW_DEFINE_PROCESS_FUNCTION(TJoinerReadingFunction);
YT_FLOW_DEFINE_PROCESS_FUNCTION(TContextConstructorFunction);
YT_FLOW_DEFINE_PROCESS_FUNCTION(TBothConstructorsFunction);
YT_FLOW_DEFINE_PROCESS_FUNCTION(TDependencyConstructorFunction);

////////////////////////////////////////////////////////////////////////////////

TEST(TProcessFunctionTest, RowFunctionStateAndOutput)
{
    TTestStateEnvironment stateEnv;
    auto context = TTestRuntimeContextBuilder().Build();
    auto output = New<TRecordingOutputCollector>();

    auto function = New<TCountingRowFunction>();
    function->Init(stateEnv.GetInitContext());

    auto key = MakeKey<ui64>(7);
    auto emptySchema = New<TTableSchema>();

    auto message1 = MakeTestMessage("input", key, emptySchema);
    auto message2 = MakeTestMessage("input", key, emptySchema);
    stateEnv.PreloadKeyStates(New<TInputContext>(
        std::vector<TInputMessageConstPtr>{message1, message2},
        std::vector<TInputTimerConstPtr>{}));

    function->ProcessMessage(message1, output, context);
    function->ProcessMessage(message2, output, context);

    ASSERT_EQ(std::ssize(output->GetTimers()), 2);
    EXPECT_EQ(output->GetTimers()[0].TriggerTimestamp, TSystemTimestamp(1));
    EXPECT_EQ(output->GetTimers()[1].TriggerTimestamp, TSystemTimestamp(2));

    // State persisted and reloaded from the in-memory tables.
    EXPECT_EQ(stateEnv.ReadKeyState<i64>("counter", key), 2);
}

TEST(TProcessFunctionTest, RowFunctionPerKeyIsolation)
{
    TTestStateEnvironment stateEnv;
    auto context = TTestRuntimeContextBuilder().Build();
    auto output = New<TRecordingOutputCollector>();

    auto function = New<TCountingRowFunction>();
    function->Init(stateEnv.GetInitContext());

    auto emptySchema = New<TTableSchema>();
    auto message1 = MakeTestMessage("input", MakeKey<ui64>(1), emptySchema);
    auto message2 = MakeTestMessage("input", MakeKey<ui64>(2), emptySchema);
    stateEnv.PreloadKeyStates(New<TInputContext>(
        std::vector<TInputMessageConstPtr>{message1, message2},
        std::vector<TInputTimerConstPtr>{}));

    function->ProcessMessage(message1, output, context);
    function->ProcessMessage(message2, output, context);

    EXPECT_EQ(stateEnv.ReadKeyState<i64>("counter", MakeKey<ui64>(1)), 1);
    EXPECT_EQ(stateEnv.ReadKeyState<i64>("counter", MakeKey<ui64>(2)), 1);
}

TEST(TProcessFunctionTest, SourceFunctionEmitsWords)
{
    auto context = TTestRuntimeContextBuilder()
        .RegisterStream<TWordMessage>("words")
        .Build();
    auto output = New<TRecordingOutputCollector>();

    auto inputSchema = ConvertTo<TTableSchemaPtr>(TYsonString(TStringBuf(
        R"([{name=text;type=string}])")));
    auto message = MakeTestMessage("input", MakeKey<ui64>(0), inputSchema, [] (TMessageBuilder& builder) {
        builder.Payload().Set(std::string("hello world flow"), "text");
    });

    auto function = New<TSplitFunction>();
    function->ProcessMessage(message, output, context);

    ASSERT_EQ(std::ssize(output->GetMessages()), 3);
    EXPECT_EQ(GetColumnValue<std::string>(output->GetMessages()[0].Message, "word"), "hello");
    EXPECT_EQ(GetColumnValue<std::string>(output->GetMessages()[1].Message, "word"), "world");
    EXPECT_EQ(GetColumnValue<std::string>(output->GetMessages()[2].Message, "word"), "flow");
}

TEST(TProcessFunctionTest, RawSchemaStreamTakesItsColumns)
{
    auto context = TTestRuntimeContextBuilder()
        .RegisterStream(
            "values",
            ConvertTo<TTableSchemaPtr>(TYsonString(TStringBuf(R"([{name=value;type=string}])"))))
        .Build();
    auto output = New<TRecordingOutputCollector>();

    auto inputSchema = ConvertTo<TTableSchemaPtr>(TYsonString(TStringBuf(
        R"([{name=text;type=string}])")));
    auto message = MakeTestMessage("input", MakeKey<ui64>(0), inputSchema, [] (TMessageBuilder& builder) {
        builder.Payload().Set(std::string("flow"), "text");
    });

    New<TRawColumnFunction>()->ProcessMessage(message, output, context);

    ASSERT_EQ(std::ssize(output->GetMessages()), 1);
    EXPECT_EQ(output->GetMessages()[0].Message.StreamId, TStreamId("values"));
    EXPECT_EQ(GetColumnValue<std::string>(output->GetMessages()[0].Message, "value"), "flow");
}

TEST(TProcessFunctionTest, EpochUniqueSeqNoIsExposedWhenPublished)
{
    auto context = TTestRuntimeContextBuilder()
        .SetEpochUniqueSeqNo(TUniqueSeqNo(1'900'000'000'000'000'000ull))
        .Build();

    EXPECT_EQ(context->GetEpochUniqueSeqNo(), TUniqueSeqNo(1'900'000'000'000'000'000ull));
}

TEST(TProcessFunctionTest, EpochUniqueSeqNoThrowsWhenNotPublished)
{
    auto context = TTestRuntimeContextBuilder().Build();

    EXPECT_THROW_WITH_SUBSTRING(
        Y_UNUSED(context->GetEpochUniqueSeqNo()),
        "was not published for this epoch");
}

TEST(TProcessFunctionTest, StandaloneContextsHaveNoComputationTracer)
{
    TTestStateEnvironment environment;
    EXPECT_FALSE(environment.GetInitContext()->GetComputationTracer());
    EXPECT_FALSE(environment.GetInitContext()->WithPrefix("child")->GetComputationTracer());
    EXPECT_FALSE(TTestRuntimeContextBuilder().Build()->GetComputationTracer());
}

TEST(TProcessFunctionTest, HarnessRecordsFailedMessagesPerEpoch)
{
    class TFailingFunction
        : public IProcessFunction
    {
    public:
        void ProcessMessage(
            const TInputMessageConstPtr& message,
            const IOutputCollectorPtr& output,
            const IRuntimeContextPtr& /*context*/) override
        {
            output->AddFailedMessage(message, TError("Invalid input"));
        }
    };

    TTestStateEnvironment environment;
    TProcessFunctionTestHarness harness(environment, New<TFailingFunction>());
    auto schema = New<TTableSchema>();
    std::vector<TInputMessageConstPtr> messages{
        MakeTestMessage("input", MakeKey<ui64>(1), schema),
        MakeTestMessage("input", MakeKey<ui64>(2), schema),
    };

    EXPECT_TRUE(harness.GetFailedMessages().empty());
    harness.RunEpoch(messages);
    const auto& failures = harness.GetFailedMessages();
    ASSERT_EQ(std::ssize(failures), std::ssize(messages));
    for (int index = 0; index < std::ssize(messages); ++index) {
        EXPECT_EQ(failures[index].Message, messages[index]);
        EXPECT_EQ(failures[index].Reason.GetMessage(), "Invalid input");
    }
    EXPECT_TRUE(harness.GetMessages().empty());
    EXPECT_TRUE(harness.GetTimers().empty());

    harness.RunEpoch(std::vector<TInputMessageConstPtr>{});
    EXPECT_TRUE(harness.GetFailedMessages().empty());
}

TEST(TProcessFunctionTest, OutputCollectorStampsParents)
{
    auto output = New<TRecordingOutputCollector>();
    auto parent = MakeTestMessage("input", MakeKey<ui64>(1), New<TTableSchema>());

    auto child = output->SetParents({parent}, {}, {});
    child->AddTimer(TSystemTimestamp(5));

    ASSERT_EQ(std::ssize(output->GetTimers()), 1);
    ASSERT_EQ(std::ssize(output->GetTimers()[0].ParentIds), 1);
    EXPECT_EQ(output->GetTimers()[0].ParentIds[0], parent->MessageId);
}

TEST(TProcessFunctionTest, RegistrationUnderFunctionTypeName)
{
    TTestStateEnvironment environment;
    auto context = environment.CreateProcessFunctionContext();
    // Each function is registered in the common registry under its TypeName and can be
    // instantiated by name.
    EXPECT_TRUE(static_cast<bool>(
        TRegistry::Get()->CreateProcessFunction(std::string(TypeName<TCountingRowFunction>()), context)));
    EXPECT_TRUE(static_cast<bool>(
        TRegistry::Get()->CreateProcessFunction(std::string(TypeName<TSplitFunction>()), context)));
    EXPECT_TRUE(static_cast<bool>(
        TRegistry::Get()->CreateProcessFunction(std::string(TypeName<TBatchSplitFunction>()), context)));

    // An unknown function name throws.
    EXPECT_THROW(TRegistry::Get()->CreateProcessFunction("NoSuchFunction", context), std::exception);
}

TEST(TProcessFunctionTest, RegistryPrefersProcessFunctionContextConstructor)
{
    TTestStateEnvironment environment;
    auto context = environment.CreateProcessFunctionContext();
    auto name = std::string(TypeName<TContextConstructorFunction>());

    auto function = DynamicPointerCast<TContextConstructorFunction>(
        TRegistry::Get()->CreateProcessFunction(name, context));
    ASSERT_TRUE(function);
    EXPECT_EQ(function->ConstructorContext, context);

    auto bothName = std::string(TypeName<TBothConstructorsFunction>());
    auto withContext = DynamicPointerCast<TBothConstructorsFunction>(
        TRegistry::Get()->CreateProcessFunction(bothName, context));
    ASSERT_TRUE(withContext);
    EXPECT_TRUE(withContext->UsedContextConstructor);
}

TEST(TProcessFunctionTest, HarnessUsesProductionConstructionOrder)
{
    TTestStateEnvironment environment;
    auto harness = TProcessFunctionTestHarness::Create<TContextConstructorFunction>(environment);
    auto function = harness.GetFunction<TContextConstructorFunction>();

    EXPECT_EQ(function->ConstructorContext->InitContext, environment.GetInitContext());
    EXPECT_EQ(function->InitCallCount, 0);
    harness.RunEpoch({}, {}, {});
    EXPECT_EQ(function->InitCallCount, 1);
    harness.RunEpoch({}, {}, {});
    EXPECT_EQ(function->InitCallCount, 1);
}

TEST(TProcessFunctionTest, MultipleConstructorAwareHarnessesShareEnvironment)
{
    TTestStateEnvironment environment;
    auto firstHarness = TProcessFunctionTestHarness::Create<TContextConstructorFunction>(environment);
    auto secondHarness = TProcessFunctionTestHarness::Create<TContextConstructorFunction>(environment);
    auto firstFunction = firstHarness.GetFunction<TContextConstructorFunction>();
    auto secondFunction = secondHarness.GetFunction<TContextConstructorFunction>();

    EXPECT_NE(firstFunction->ConstructorContext, secondFunction->ConstructorContext);
    EXPECT_EQ(firstFunction->ConstructorContext->InitContext, secondFunction->ConstructorContext->InitContext);

    firstHarness.RunEpoch({}, {}, {});
    secondHarness.RunEpoch({}, {}, {});
    EXPECT_EQ(firstFunction->InitCallCount, 1);
    EXPECT_EQ(secondFunction->InitCallCount, 1);
}

TEST(TProcessFunctionTest, ExplicitContextConstructionDoesNotFreezeEnvironment)
{
    TTestStateEnvironment environment;
    auto context = New<TProcessFunctionContext>();

    auto function = DynamicPointerCast<TContextConstructorFunction>(
        environment.CreateProcessFunction<TContextConstructorFunction>(context));
    ASSERT_TRUE(function);
    EXPECT_EQ(function->ConstructorContext, context);
    EXPECT_NO_THROW(environment.SetLogger(NLogging::TLogger("AfterConstruction")));
}

TEST(TProcessFunctionTest, HarnessFreezesConstructorContextForInit)
{
    TTestStateEnvironment environment;
    auto harness = TProcessFunctionTestHarness::Create<TContextConstructorFunction>(environment);
    auto function = harness.GetFunction<TContextConstructorFunction>();
    auto constructionContext = function->ConstructorContext;

    EXPECT_THROW_WITH_SUBSTRING(
        environment.SetStaticParameters(New<TThresholdParameters>()),
        "must be configured before Create<T>()");
    EXPECT_THROW_WITH_SUBSTRING(
        environment.SetLogger(NLogging::TLogger("AfterSnapshot")),
        "must be configured before Create<T>()");
    ASSERT_EQ(environment.GetInitContext(), constructionContext->InitContext);

    harness.RunEpoch({}, {}, {});
    EXPECT_EQ(function->ConstructorContext, constructionContext);
    EXPECT_EQ(function->InitCallCount, 1);
}

TEST(TProcessFunctionTest, PointerBasedHarnessKeepsLazyEnvironmentContext)
{
    TTestStateEnvironment environment;
    auto function = New<TParameterReadingFunction>();
    TProcessFunctionTestHarness harness(environment, function);

    auto parameters = New<TThresholdParameters>();
    parameters->Threshold = 7;
    environment.SetStaticParameters(parameters);

    harness.RunEpoch({}, {}, {});
    EXPECT_EQ(function->StaticThreshold, 7);
}

TEST(TProcessFunctionTest, HarnessProvidesDefaultConstructorDependencies)
{
    TTestStateEnvironment environment;
    auto harness = TProcessFunctionTestHarness::Create<TDependencyConstructorFunction>(environment);
    auto function = harness.GetFunction<TDependencyConstructorFunction>();

    EXPECT_TRUE(function->InitContext);
    EXPECT_TRUE(function->ClientsCache);
    EXPECT_TRUE(function->Invoker);
    EXPECT_TRUE(function->StatusProfiler);
    EXPECT_TRUE(function->PrimaryClient);
    EXPECT_TRUE(function->HasLogger);
}

TEST(TProcessFunctionTest, ConstructorReceivesRuntimeDependencies)
{
    TTestStateEnvironment environment;
    auto logger = NLogging::TLogger("ConstructorDependenciesTest");
    auto statusProfiler = CreateSyncStatusProfiler(logger);
    auto primaryUnderlying = New<NApi::TMockClient>();
    auto primaryClient = CreateRetryableClient(
        primaryUnderlying,
        GetSyncInvoker(),
        statusProfiler,
        logger);
    auto clientsCache = New<TMockClientsCache>();
    const auto& invoker = GetSyncInvoker();

    environment.SetLogger(logger);
    environment.SetStatusProfiler(statusProfiler);
    environment.SetClientsCache(clientsCache);
    environment.SetInvoker(invoker);
    environment.SetPrimaryRetryableClient(primaryClient);

    auto harness = TProcessFunctionTestHarness::Create<TDependencyConstructorFunction>(environment);
    auto function = harness.GetFunction<TDependencyConstructorFunction>();
    EXPECT_EQ(function->InitContext, environment.GetInitContext());
    EXPECT_EQ(function->ClientsCache, clientsCache);
    EXPECT_EQ(function->Invoker, invoker);
    EXPECT_EQ(function->StatusProfiler, statusProfiler);
    EXPECT_EQ(function->PrimaryClient, primaryClient);
    EXPECT_TRUE(function->HasLogger);
}

TEST(TProcessFunctionTest, BatchSourceFunctionEmitsWords)
{
    auto context = TTestRuntimeContextBuilder()
        .RegisterStream<TWordMessage>("words")
        .Build();
    auto output = New<TRecordingOutputCollector>();

    auto inputSchema = ConvertTo<TTableSchemaPtr>(TYsonString(TStringBuf(
        R"([{name=text;type=string}])")));
    std::vector<TInputMessageConstPtr> messages;
    messages.push_back(MakeTestMessage("input", MakeKey<ui64>(0), inputSchema, [] (TMessageBuilder& builder) {
        builder.Payload().Set(std::string("hello world"), "text");
    }));
    messages.push_back(MakeTestMessage("input", MakeKey<ui64>(1), inputSchema, [] (TMessageBuilder& builder) {
        builder.Payload().Set(std::string("flow"), "text");
    }));

    auto function = New<TBatchSplitFunction>();
    function->Process(New<TInputContext>(messages, std::vector<TInputTimerConstPtr>{}), output, context);

    ASSERT_EQ(std::ssize(output->GetMessages()), 3);
    EXPECT_EQ(GetColumnValue<std::string>(output->GetMessages()[0].Message, "word"), "hello");
    EXPECT_EQ(GetColumnValue<std::string>(output->GetMessages()[1].Message, "word"), "world");
    EXPECT_EQ(GetColumnValue<std::string>(output->GetMessages()[2].Message, "word"), "flow");
}

TEST(TProcessFunctionTest, ExternalStateManagerRegisteredGenerically)
{
    TTestStateEnvironment stateEnv;
    auto context = TTestRuntimeContextBuilder().Build();
    auto output = New<TRecordingOutputCollector>();

    auto stateSchema = ConvertTo<TTableSchemaPtr>(TYsonString(TStringBuf(
        R"([{name=count;type=int64}])")));
    // The generic overload accepts any IExternalStateManager instance (a real serializable-
    // profile TProfileManager over a mock client would be registered the same way).
    stateEnv.RegisterExternalState("/state", New<TInMemorySimpleExternalStateManager>(stateSchema));

    auto function = New<TExternalCountingFunction>();
    function->Init(stateEnv.GetInitContext());

    auto key = MakeKey<ui64>(7);
    auto emptySchema = New<TTableSchema>();
    auto message = MakeTestMessage("input", key, emptySchema);

    function->ProcessMessage(message, output, context);
    function->ProcessMessage(message, output, context);

    EXPECT_EQ(
        stateEnv.ReadExternalKeyState<TSimpleExternalState>("/state", key)
            .GetColumnValue<std::optional<i64>>("count"),
        2);
}

// The in-memory manager's erase tombstone ends with the harness epoch, as the worker's Sync
// would end a real manager's.
TEST(TProcessFunctionTest, ExternalStateErasedKeyIsReadableInNextEpoch)
{
    TTestStateEnvironment stateEnv;
    auto stateSchema = ConvertTo<TTableSchemaPtr>(TYsonString(TStringBuf(R"([{name=count;type=int64}])")));
    auto manager = stateEnv.RegisterExternalState("/state", stateSchema);

    auto context = TTestRuntimeContextBuilder().Build();
    auto function = New<TExternalErasingFunction>();
    TProcessFunctionTestHarness harness(stateEnv, function, context);

    auto key = MakeKey<ui64>(1);
    auto message = MakeTestMessage("input", key, New<TTableSchema>());

    harness.RunEpoch({message}, {}, {});
    EXPECT_TRUE(function->SawErasedError);
    // The harness epoch ended: the tombstone is gone.
    EXPECT_NO_THROW(manager->GetState(key));

    function->Erase = false;
    EXPECT_NO_THROW(harness.RunEpoch({message}, {}, {}));
}

TEST(TProcessFunctionTest, ExternalStateJoiner)
{
    TTestStateEnvironment stateEnv;
    auto context = TTestRuntimeContextBuilder()
        .RegisterStream<TWordMessage>("words")
        .Build();
    auto output = New<TRecordingOutputCollector>();

    auto stateSchema = ConvertTo<TTableSchemaPtr>(TYsonString(TStringBuf(
        R"([{name=limit;type=int64}])")));
    auto joiner = stateEnv.RegisterExternalStateJoiner("/reference", stateSchema);

    // Seed the read-only reference state for the key the function will look up.
    auto key = MakeKey<ui64>(42);
    auto seed = joiner->GetMutableState(key);
    TPayloadBuilder builder(seed->Get().Schema);
    builder.Set(i64(100), "limit");
    seed->Get().Payload = builder.Finish();

    auto function = New<TJoinerReadingFunction>();
    function->Init(stateEnv.GetInitContext());

    auto message = MakeTestMessage("input", key, New<TTableSchema>());
    function->ProcessMessage(message, output, context);

    ASSERT_EQ(std::ssize(output->GetMessages()), 1);
    EXPECT_EQ(GetColumnValue<std::string>(output->GetMessages()[0].Message, "word"), "100");
}

TEST(TProcessFunctionTest, ExternalJoinerRemainsLoadedDuringSync)
{
    class TResettableJoiner
        : public TInMemorySimpleExternalStateJoiner
    {
    public:
        std::vector<std::string> Events;

        explicit TResettableJoiner(TTableSchemaPtr stateSchema)
            : TInMemorySimpleExternalStateJoiner(std::move(stateSchema), DefaultTestKeySchema())
        { }

        TFuture<void> PreloadKeyStates(const THashSet<TKey>& keys) override
        {
            Events.push_back("preload");
            LoadedKeys_ = keys;
            return OKFuture;
        }

        IStateHolderPtr GetState(const TKey& key) override
        {
            THROW_ERROR_EXCEPTION_UNLESS(LoadedKeys_.contains(key), "Key was not preloaded");

            Events.push_back("read");
            return TInMemorySimpleExternalStateJoiner::GetState(key);
        }

        void Reset() override
        {
            Events.push_back("reset");
            LoadedKeys_.clear();
        }

    private:
        THashSet<TKey> LoadedKeys_;
    };

    class TSyncJoinerFunction
        : public IBatchProcessFunction
        , public ISyncProcessFunction
    {
    public:
        std::vector<i64> ReadValues;
        bool FailSync = false;

        void Init(const IRuntimeInitContextPtr& context) override
        {
            context->InitExternalStateClient(Joiner_, "/reference");
        }

        void Process(
            const IInputContextPtr& input,
            const IOutputCollectorPtr& /*output*/,
            const IRuntimeContextPtr& /*context*/) override
        {
            Keys_ = ExtractKeys(input);
            NConcurrency::WaitFor(Joiner_.PreloadKeyStates(Keys_))
                .ThrowOnError();
        }

        void Sync(const IRetryableTransactionPtr& transaction, const IRuntimeContextPtr& /*context*/) override
        {
            EXPECT_TRUE(transaction);

            for (const auto& key : Keys_) {
                ReadValues.push_back(Joiner_.GetState(key)->GetColumnValue<i64>("limit"));
            }

            THROW_ERROR_EXCEPTION_IF(FailSync, "Injected sync failure");
        }

    private:
        TJoinedStateKeyClient<TSimpleExternalState> Joiner_;
        THashSet<TKey> Keys_;
    };

    for (int storeCount : {0, 2}) {
        SCOPED_TRACE(storeCount);
        TTestStateEnvironment environment;
        auto stateSchema = ConvertTo<TTableSchemaPtr>(TYsonStringBuf("[{name=limit;type=int64;}]"));
        auto joiner = New<TResettableJoiner>(stateSchema);
        environment.RegisterExternalStateJoiner("/reference", joiner);
        auto key = MakeKey<ui64>(42);
        TPayloadBuilder builder(stateSchema);
        builder.Set(i64{100}, "limit");
        joiner->GetMutableState(key)->Get().Payload = builder.Finish();

        int commitCount = 0;
        for (int index = 0; index < storeCount; ++index) {
            environment.RegisterEpochCommit([&] (const IRetryableTransactionPtr& transaction) {
                EXPECT_TRUE(transaction);
                joiner->Events.push_back("commit");
                ++commitCount;
            });
        }

        auto function = New<TSyncJoinerFunction>();
        TProcessFunctionTestHarness harness(environment, function);
        auto message = MakeTestMessage("input", key, New<TTableSchema>());
        std::vector<std::string> expectedEvents = {"preload", "read", "reset"};
        expectedEvents.insert(expectedEvents.end(), storeCount, "commit");
        for (int epoch = 0; epoch < 2; ++epoch) {
            SCOPED_TRACE(epoch);
            joiner->Events.clear();
            harness.RunEpoch({message});
            EXPECT_EQ(joiner->Events, expectedEvents);
            EXPECT_EQ(function->ReadValues, std::vector<i64>(epoch + 1, 100));
            EXPECT_EQ(commitCount, (epoch + 1) * storeCount);
            EXPECT_THROW_WITH_SUBSTRING(joiner->GetState(key), "Key was not preloaded");
        }

        // A failed user hook must not reset the joiner or commit a store.
        function->FailSync = true;
        joiner->Events.clear();
        EXPECT_THROW_WITH_SUBSTRING(harness.RunEpoch({message}), "Injected sync failure");
        EXPECT_EQ(joiner->Events, (std::vector<std::string>{"preload", "read"}));
        EXPECT_EQ(commitCount, 2 * storeCount);
    }
}

TEST(TProcessFunctionTest, WholeBatchFunctionSeesAllKeys)
{
    auto context = TTestRuntimeContextBuilder()
        .RegisterStream<TWordMessage>("words")
        .Build();
    auto output = New<TRecordingOutputCollector>();

    auto emptySchema = New<TTableSchema>();
    // Messages of different keys are delivered together, without per-key grouping.
    std::vector<TInputMessageConstPtr> messages{
        MakeTestMessage("input", MakeKey<ui64>(1), emptySchema),
        MakeTestMessage("input", MakeKey<ui64>(2), emptySchema),
        MakeTestMessage("input", MakeKey<ui64>(1), emptySchema),
    };

    auto function = New<TWholeBatchFunction>();
    function->Process(New<TInputContext>(messages, std::vector<TInputTimerConstPtr>{}), output, context);

    ASSERT_EQ(std::ssize(output->GetMessages()), 1);
    EXPECT_EQ(GetColumnValue<std::string>(output->GetMessages()[0].Message, "word"), "3");
}

TEST(TProcessFunctionTest, DispatchHelpersSetParentsAndAcceptBoundMethods)
{
    // The helpers give a batch function the adapter's per-entity contract: parents are set to
    // the entity, and a callback may be a bound method or a bound lambda.
    class TCountingFunction
        : public IBatchProcessFunction
    {
    public:
        int Messages = 0;

        void ProcessMessage(const TInputMessageConstPtr& /*message*/, const IOutputCollectorPtr& output, const IRuntimeContextPtr& /*context*/)
        {
            ++Messages;
            output->AddTimer(TSystemTimestamp(5));
        }
    };

    auto context = TTestRuntimeContextBuilder().Build();
    auto output = New<TRecordingOutputCollector>();

    auto key = MakeKey<ui64>(1);
    auto message = MakeTestMessage("input", key, New<TTableSchema>());
    auto visit = MakeTestVisit(key, "input");
    auto input = New<TInputContext>(
        std::vector<TInputMessageConstPtr>{message},
        std::vector<TInputTimerConstPtr>{},
        std::vector<TInputVisitConstPtr>{visit});

    auto function = New<TCountingFunction>();
    ProcessMessages(input, output, context, BIND(&TCountingFunction::ProcessMessage, function));
    ProcessVisits(input, output, context, BIND([] (const TInputVisitConstPtr& /*visit*/, const IOutputCollectorPtr& output, const IRuntimeContextPtr& /*context*/) {
        output->AddTimer(TSystemTimestamp(6));
    }));

    EXPECT_EQ(function->Messages, 1);
    ASSERT_EQ(std::ssize(output->GetTimers()), 2);
    ASSERT_EQ(std::ssize(output->GetTimers()[0].ParentIds), 1);
    EXPECT_EQ(output->GetTimers()[0].ParentIds[0], message->MessageId);
    ASSERT_EQ(std::ssize(output->GetTimers()[1].ParentIds), 1);
    EXPECT_EQ(output->GetTimers()[1].ParentIds[0], visit->MessageId);
}

TEST(TProcessFunctionTest, DispatchHelpersTagFailureWithKey)
{
    auto context = TTestRuntimeContextBuilder().Build();
    auto output = New<TRecordingOutputCollector>();

    auto key = MakeKey<ui64>(11);
    auto input = New<TInputContext>(
        std::vector<TInputMessageConstPtr>{},
        std::vector<TInputTimerConstPtr>{},
        std::vector<TInputVisitConstPtr>{MakeTestVisit(key, "input")});

    try {
        ProcessVisits(input, output, context, BIND([] (const TInputVisitConstPtr& /*visit*/, const IOutputCollectorPtr& /*output*/, const IRuntimeContextPtr& /*context*/) {
            THROW_ERROR_EXCEPTION("Boom in visit");
        }));
        ADD_FAILURE() << "ProcessVisits was expected to throw";
    } catch (const std::exception& ex) {
        TError error(ex);
        auto keyAttribute = error.Attributes().Find<TKey>("key");
        ASSERT_TRUE(keyAttribute.has_value());
        EXPECT_EQ(*keyAttribute, key);
        EXPECT_TRUE(ToString(error).Contains("Failed to process visit"));
        EXPECT_TRUE(ToString(error).Contains("Boom in visit"));
    }
}

TEST(TProcessFunctionTest, ElementFunctionDispatchesEachEntityKind)
{
    // WrapAsBatch yields a batch form that fans the epoch's input to the per-element hooks in
    // timer, message then visit order; each hook tags its emission so the test can assert it ran.
    class TTaggingFunction
        : public IProcessFunction
    {
    public:
        void ProcessTimer(const TInputTimerConstPtr& /*timer*/, const IOutputCollectorPtr& output, const IRuntimeContextPtr& context) override
        {
            Emit("timer", output, context);
        }

        void ProcessMessage(const TInputMessageConstPtr& /*message*/, const IOutputCollectorPtr& output, const IRuntimeContextPtr& context) override
        {
            Emit("message", output, context);
        }

        void ProcessVisit(const TInputVisitConstPtr& /*visit*/, const IOutputCollectorPtr& output, const IRuntimeContextPtr& context) override
        {
            Emit("visit", output, context);
        }

    private:
        static void Emit(TStringBuf tag, const IOutputCollectorPtr& output, const IRuntimeContextPtr& context)
        {
            auto message = New<TWordMessage>();
            message->Word = tag;
            output->AddMessage(context->ConvertToMessage(message));
        }
    };

    auto context = TTestRuntimeContextBuilder()
        .RegisterStream<TWordMessage>("words")
        .Build();
    auto output = New<TRecordingOutputCollector>();

    auto emptySchema = New<TTableSchema>();
    auto key = MakeKey<ui64>(1);
    std::vector<TInputMessageConstPtr> messages{MakeTestMessage("input", key, emptySchema)};
    std::vector<TInputTimerConstPtr> timers{MakeTestTimer(key, TSystemTimestamp(1))};
    std::vector<TInputVisitConstPtr> visits{MakeTestVisit(key, "input")};

    auto function = New<TTaggingFunction>();
    WrapAsBatch(function)->Process(New<TInputContext>(messages, timers, visits), output, context);

    ASSERT_EQ(std::ssize(output->GetMessages()), 3);
    EXPECT_EQ(GetColumnValue<std::string>(output->GetMessages()[0].Message, "word"), "timer");
    EXPECT_EQ(GetColumnValue<std::string>(output->GetMessages()[1].Message, "word"), "message");
    EXPECT_EQ(GetColumnValue<std::string>(output->GetMessages()[2].Message, "word"), "visit");
}

TEST(TProcessFunctionTest, KeyFunctionSeesMessagesAndTimersTogether)
{
    auto context = TTestRuntimeContextBuilder()
        .RegisterStream<TWordMessage>("words")
        .Build();
    auto output = New<TRecordingOutputCollector>();

    auto emptySchema = New<TTableSchema>();
    auto key = MakeKey<ui64>(7);
    std::vector<TInputMessageConstPtr> messages{
        MakeTestMessage("input", key, emptySchema),
        MakeTestMessage("input", key, emptySchema),
    };
    std::vector<TInputTimerConstPtr> timers{
        MakeTestTimer(key, TSystemTimestamp(5)),
    };

    auto function = New<TKeySummaryFunction>();
    function->ProcessKey(New<TInputContext>(messages, timers), output, context);

    ASSERT_EQ(std::ssize(output->GetMessages()), 1);
    EXPECT_EQ(GetColumnValue<std::string>(output->GetMessages()[0].Message, "word"), "2:1");
}

TEST(TProcessFunctionTest, KeyedFunctionProcessGroupsByKey)
{
    auto context = TTestRuntimeContextBuilder()
        .RegisterStream<TWordMessage>("words")
        .Build();
    auto output = New<TRecordingOutputCollector>();

    auto emptySchema = New<TTableSchema>();
    std::vector<TInputMessageConstPtr> messages{
        MakeTestMessage("input", MakeKey<ui64>(1), emptySchema),
        MakeTestMessage("input", MakeKey<ui64>(2), emptySchema),
        MakeTestMessage("input", MakeKey<ui64>(1), emptySchema),
    };

    // WrapAsBatch yields a batch form that groups by key and calls ProcessKey once per key:
    // key 1 (2 messages) and key 2 (1 message) yield two per-key summaries.
    auto function = New<TKeySummaryFunction>();
    WrapAsBatch(function)->Process(New<TInputContext>(messages, std::vector<TInputTimerConstPtr>{}), output, context);

    ASSERT_EQ(std::ssize(output->GetMessages()), 2);
    std::vector<std::string> summaries{
        GetColumnValue<std::string>(output->GetMessages()[0].Message, "word"),
        GetColumnValue<std::string>(output->GetMessages()[1].Message, "word"),
    };
    std::sort(summaries.begin(), summaries.end());
    EXPECT_EQ(summaries[0], "1:0");
    EXPECT_EQ(summaries[1], "2:0");
}

TEST(TProcessFunctionTest, KeyedAdapterTagsFailureWithKey)
{
    // A failing key hook is tagged with its key instead of escaping anonymously.
    auto context = TTestRuntimeContextBuilder().Build();
    auto output = New<TRecordingOutputCollector>();

    auto emptySchema = New<TTableSchema>();
    auto key = MakeKey<ui64>(7);
    std::vector<TInputMessageConstPtr> messages{MakeTestMessage("input", key, emptySchema)};

    auto function = New<TThrowForKeyFunction>(/*badKey*/ 7);

    try {
        WrapAsBatch(function)->Process(
            New<TInputContext>(messages, std::vector<TInputTimerConstPtr>{}),
            output,
            context);
        ADD_FAILURE() << "Process was expected to throw";
    } catch (const std::exception& ex) {
        TError error(ex);
        auto keyAttribute = error.Attributes().Find<TKey>("key");
        ASSERT_TRUE(keyAttribute.has_value());
        EXPECT_EQ(*keyAttribute, key);
        EXPECT_TRUE(ToString(error).Contains("Failed to process key"));
        // Original error is preserved.
        EXPECT_TRUE(ToString(error).Contains("Boom for key"));
    }
}

TEST(TProcessFunctionTest, KeyedAdapterAttachesTheFailingKey)
{
    // With several keys batched, the key attached is the one that actually failed.
    auto context = TTestRuntimeContextBuilder().Build();
    auto output = New<TRecordingOutputCollector>();

    auto emptySchema = New<TTableSchema>();
    std::vector<TInputMessageConstPtr> messages{
        MakeTestMessage("input", MakeKey<ui64>(1), emptySchema),
        MakeTestMessage("input", MakeKey<ui64>(2), emptySchema),
        MakeTestMessage("input", MakeKey<ui64>(3), emptySchema),
    };

    auto function = New<TThrowForKeyFunction>(/*badKey*/ 2);

    try {
        WrapAsBatch(function)->Process(
            New<TInputContext>(messages, std::vector<TInputTimerConstPtr>{}),
            output,
            context);
        ADD_FAILURE() << "Process was expected to throw";
    } catch (const std::exception& ex) {
        TError error(ex);
        auto keyAttribute = error.Attributes().Find<TKey>("key");
        ASSERT_TRUE(keyAttribute.has_value());
        EXPECT_EQ(*keyAttribute, MakeKey<ui64>(2));
    }
}

TEST(TProcessFunctionTest, KeyedAdapterTagsYThrowUnlessWithKey)
{
    // The key is attached even for a non-TError exception, preserving its message.
    auto context = TTestRuntimeContextBuilder().Build();
    auto output = New<TRecordingOutputCollector>();

    auto emptySchema = New<TTableSchema>();
    auto key = MakeKey<ui64>(99);
    std::vector<TInputMessageConstPtr> messages{MakeTestMessage("input", key, emptySchema)};

    auto function = New<TYThrowUnlessKeyFunction>();

    try {
        WrapAsBatch(function)->Process(
            New<TInputContext>(messages, std::vector<TInputTimerConstPtr>{}),
            output,
            context);
        ADD_FAILURE() << "Process was expected to throw";
    } catch (const std::exception& ex) {
        TError error(ex);
        auto keyAttribute = error.Attributes().Find<TKey>("key");
        ASSERT_TRUE(keyAttribute.has_value());
        EXPECT_EQ(*keyAttribute, key);
        EXPECT_TRUE(ToString(error).Contains("Failed to process key"));
        EXPECT_TRUE(ToString(error).Contains("Y_THROW_UNLESS boom"));
    }
}

TEST(TProcessFunctionTest, ElementAdapterTagsMessageFailureWithKey)
{
    // A failing message hook is tagged with the message's key.
    auto context = TTestRuntimeContextBuilder().Build();
    auto output = New<TRecordingOutputCollector>();

    auto key = MakeKey<ui64>(11);
    std::vector<TInputMessageConstPtr> messages{MakeTestMessage("input", key, New<TTableSchema>())};

    auto function = New<TThrowingElementFunction>();

    try {
        WrapAsBatch(function)->Process(
            New<TInputContext>(messages, std::vector<TInputTimerConstPtr>{}),
            output,
            context);
        ADD_FAILURE() << "Process was expected to throw";
    } catch (const std::exception& ex) {
        TError error(ex);
        auto keyAttribute = error.Attributes().Find<TKey>("key");
        ASSERT_TRUE(keyAttribute.has_value());
        EXPECT_EQ(*keyAttribute, key);
        EXPECT_TRUE(ToString(error).Contains("Failed to process message"));
        EXPECT_TRUE(ToString(error).Contains("Boom in message"));
    }
}

TEST(TProcessFunctionTest, ElementAdapterTagsTimerFailureWithKey)
{
    // A failing timer hook is tagged with the timer's key.
    auto context = TTestRuntimeContextBuilder().Build();
    auto output = New<TRecordingOutputCollector>();

    auto key = MakeKey<ui64>(22);
    std::vector<TInputTimerConstPtr> timers{MakeTestTimer(key, TSystemTimestamp(1))};

    auto function = New<TThrowingElementFunction>();

    try {
        WrapAsBatch(function)->Process(
            New<TInputContext>(std::vector<TInputMessageConstPtr>{}, timers),
            output,
            context);
        ADD_FAILURE() << "Process was expected to throw";
    } catch (const std::exception& ex) {
        TError error(ex);
        auto keyAttribute = error.Attributes().Find<TKey>("key");
        ASSERT_TRUE(keyAttribute.has_value());
        EXPECT_EQ(*keyAttribute, key);
        EXPECT_TRUE(ToString(error).Contains("Failed to process timer"));
        EXPECT_TRUE(ToString(error).Contains("Boom in timer"));
    }
}

TEST(TProcessFunctionTest, ElementAdapterTagsVisitFailureWithKey)
{
    // A failing visit hook is tagged with the visit's key.
    auto context = TTestRuntimeContextBuilder().Build();
    auto output = New<TRecordingOutputCollector>();

    auto key = MakeKey<ui64>(33);
    std::vector<TInputVisitConstPtr> visits{MakeTestVisit(key, "input")};

    auto function = New<TThrowingElementFunction>();

    try {
        WrapAsBatch(function)->Process(
            New<TInputContext>(std::vector<TInputMessageConstPtr>{}, std::vector<TInputTimerConstPtr>{}, visits),
            output,
            context);
        ADD_FAILURE() << "Process was expected to throw";
    } catch (const std::exception& ex) {
        TError error(ex);
        auto keyAttribute = error.Attributes().Find<TKey>("key");
        ASSERT_TRUE(keyAttribute.has_value());
        EXPECT_EQ(*keyAttribute, key);
        EXPECT_TRUE(ToString(error).Contains("Failed to process visit"));
        EXPECT_TRUE(ToString(error).Contains("Boom in visit"));
    }
}

TEST(TProcessFunctionTest, SyncIsInvoked)
{
    class TSyncingFunction
        : public IProcessFunction
        , public ISyncProcessFunction
    {
    public:
        void Sync(const IRetryableTransactionPtr& /*transaction*/, const IRuntimeContextPtr& /*context*/) override
        {
            Synced = true;
        }

        bool Synced = false;
    };

    auto function = New<TSyncingFunction>();
    function->Sync(/*transaction*/ nullptr, TTestRuntimeContextBuilder().Build());
    EXPECT_TRUE(function->Synced);
}

TEST(TProcessFunctionTest, SyncCommitsSideEffects)
{
    // Buffers per message and, in Sync, enrolls the buffered work into the epoch's transaction —
    // the real shape of a sync-phase commit.
    class TBufferingSyncFunction
        : public IProcessFunction
        , public ISyncProcessFunction
    {
    public:
        void ProcessMessage(
            const TInputMessageConstPtr& message,
            const IOutputCollectorPtr& /*output*/,
            const IRuntimeContextPtr& /*context*/) override
        {
            Buffered_.push_back(message->Key);
        }

        void Sync(const IRetryableTransactionPtr& transaction, const IRuntimeContextPtr& /*context*/) override
        {
            if (Buffered_.empty()) {
                return;
            }
            transaction->Apply(BIND([buffered = std::move(Buffered_)] (const NApi::ITransactionPtr& /*tx*/) {
                // In production this writes |buffered| rows; the test only checks the writer was enrolled.
            }));
            Flushed = true;
        }

        bool Flushed = false;

    private:
        std::vector<TKey> Buffered_;
    };

    auto context = TTestRuntimeContextBuilder().Build();
    auto output = New<TRecordingOutputCollector>();
    auto emptySchema = New<TTableSchema>();

    auto function = New<TBufferingSyncFunction>();
    function->ProcessMessage(MakeTestMessage("input", MakeKey<ui64>(1), emptySchema), output, context);
    function->ProcessMessage(MakeTestMessage("input", MakeKey<ui64>(2), emptySchema), output, context);

    auto transaction = CreateRetryableTransaction();
    EXPECT_TRUE(transaction->IsEmpty());

    function->Sync(transaction, context);

    EXPECT_TRUE(function->Flushed);
    EXPECT_FALSE(transaction->IsEmpty());
}

TEST(TProcessFunctionTest, SyncViewResolvesMixin)
{
    // The registry recovers the sync mix-in without RTTI for a function that opted in, and yields
    // null for one that did not.
    TTestStateEnvironment environment;
    auto context = environment.CreateProcessFunctionContext();
    auto syncName = std::string(TypeName<TSyncingProcessFunction>());
    auto syncFunction = TRegistry::Get()->CreateProcessFunction(syncName, context);
    EXPECT_TRUE(TRegistry::Get()->ViewProcessFunctionAsSync(syncName, syncFunction));

    auto plainName = std::string(TypeName<TSplitFunction>());
    auto plainFunction = TRegistry::Get()->CreateProcessFunction(plainName, context);
    EXPECT_FALSE(TRegistry::Get()->ViewProcessFunctionAsSync(plainName, plainFunction));
}

TEST(TProcessFunctionTest, FunctionParameters)
{
    // Static parameters: read from the init context in Init.
    TTestStateEnvironment stateEnv;
    auto staticParameters = New<TThresholdParameters>();
    staticParameters->Threshold = 5;
    stateEnv.SetStaticParameters(staticParameters);

    auto function = New<TParameterReadingFunction>();
    function->Init(stateEnv.GetInitContext());
    EXPECT_EQ(function->StaticThreshold, 5);

    auto spec = New<TComputationSpec>();
    spec->ProcessingFunctionParameters = NYTree::ConvertTo<NYTree::IMapNodePtr>(staticParameters);

    // Static and dynamic parameters are available per message.
    auto dynamicParameters = New<TThresholdParameters>();
    dynamicParameters->Threshold = 9;
    auto context = TTestRuntimeContextBuilder()
        .SetProcessingFunction<TParameterReadingFunction>()
        .SetDynamicParameters(dynamicParameters)
        .SetSpec(spec)
        .Build();
    auto output = New<TRecordingOutputCollector>();
    auto message = MakeTestMessage("input", MakeKey<ui64>(1), New<TTableSchema>());
    function->ProcessMessage(message, output, context);
    EXPECT_EQ(function->RuntimeStaticThreshold, 5);
    EXPECT_EQ(function->DynamicThreshold, 9);
}

TEST(TProcessFunctionTest, FunctionParametersDefaultWhenAbsent)
{
    // No `function_parameters` block: the struct gets its declared defaults.
    TTestStateEnvironment stateEnv;
    auto function = New<TParameterReadingFunction>();
    function->Init(stateEnv.GetInitContext());
    EXPECT_EQ(function->StaticThreshold, 0);

    auto context = TTestRuntimeContextBuilder().Build();
    auto output = New<TRecordingOutputCollector>();
    auto message = MakeTestMessage("input", MakeKey<ui64>(1), New<TTableSchema>());
    function->ProcessMessage(message, output, context);
    EXPECT_EQ(function->RuntimeStaticThreshold, 0);
    EXPECT_EQ(function->DynamicThreshold, 0);
}

TEST(TProcessFunctionTest, FunctionParametersTypeMismatchThrows)
{
    // Static parameters: requesting a type other than the supplied one throws.
    TTestStateEnvironment stateEnv;
    stateEnv.SetStaticParameters(New<TThresholdParameters>());
    EXPECT_THROW_WITH_SUBSTRING(
        Y_UNUSED(stateEnv.GetInitContext()->GetParameters<TUnrelatedParameters>()),
        "Static function parameters type mismatch");

    // Dynamic parameters: requesting a type other than the registered one throws.
    auto context = TTestRuntimeContextBuilder()
        .SetProcessingFunction<TParameterReadingFunction>()
        .SetDynamicParameters(New<TThresholdParameters>())
        .Build();
    EXPECT_THROW_WITH_SUBSTRING(
        Y_UNUSED(context->GetParameters<TUnrelatedParameters>()),
        "Static function parameters type mismatch");
    EXPECT_THROW_WITH_SUBSTRING(
        Y_UNUSED(context->GetDynamicParameters<TUnrelatedParameters>()),
        "Dynamic function parameters type mismatch");
}

TEST(TProcessFunctionTest, DynamicParametersRequireProcessingFunction)
{
    // Without a processing function there is no registered type to parse into.
    EXPECT_THROW_WITH_SUBSTRING(
        TTestRuntimeContextBuilder()
            .SetDynamicParameters(New<TThresholdParameters>())
            .Build(),
        "name one via SetProcessingFunction");
}

////////////////////////////////////////////////////////////////////////////////

// Builds a one-computation pipeline spec that hosts |functionName| under a process-function
// adapter with the given static `processing_function_parameters`, and runs the spec validator.
std::vector<TError> ValidateStaticSpec(const std::string& functionName, TStringBuf parametersYson)
{
    auto specYson = Format("{computations={comp={"
        "computation_class_name=\"NYT::NFlow::TProcessFunctionComputation\";"
        "input_stream_ids=[s];"
        "processing_function=%Qv;"
        "processing_function_parameters=%v}}}",
        functionName,
        parametersYson);
    return TRegistry::Get()->ValidatePipelineSpecParseability(ConvertTo<IMapNodePtr>(TYsonString(specYson)));
}

// Builds a one-computation pipeline spec that hosts |functionName| under |computationClassName|
// (no parameters) and runs the spec validator.
std::vector<TError> ValidateStaticSpecWithHost(
    TStringBuf computationClassName,
    const std::string& functionName)
{
    auto specYson = Format("{computations={comp={"
        "computation_class_name=%Qv;"
        "input_stream_ids=[s];"
        "processing_function=%Qv}}}",
        computationClassName,
        functionName);
    return TRegistry::Get()->ValidatePipelineSpecParseability(ConvertTo<IMapNodePtr>(TYsonString(specYson)));
}

// Same, but validates the dynamic `processing_function_parameters` against the dynamic schema.
std::vector<TError> ValidateDynamicSpec(const std::string& functionName, TStringBuf dynamicParametersYson)
{
    auto staticSpecYson = Format("{computations={comp={"
        "computation_class_name=\"NYT::NFlow::TProcessFunctionComputation\";"
        "input_stream_ids=[s];"
        "processing_function=%Qv}}}",
        functionName);
    auto pipelineSpec = ConvertTo<TPipelineSpecPtr>(TYsonString(staticSpecYson));

    auto dynamicSpecYson = Format("{computations={comp={processing_function_parameters=%v}}}", dynamicParametersYson);
    return TRegistry::Get()->ValidateDynamicPipelineSpecParseability(
        pipelineSpec,
        ConvertTo<IMapNodePtr>(TYsonString(dynamicSpecYson)));
}

bool HasErrorContaining(const std::vector<TError>& errors, TStringBuf needle)
{
    for (const auto& error : errors) {
        if (ToString(error).Contains(needle)) {
            return true;
        }
    }
    return false;
}

TEST(TProcessFunctionSpecValidationTest, AcceptsValidStaticParameters)
{
    auto errors = ValidateStaticSpec(std::string(TypeName<TParameterReadingFunction>()), "{threshold=5}");
    EXPECT_FALSE(HasErrorContaining(errors, "unrecognized"));
    EXPECT_FALSE(HasErrorContaining(errors, "processing_function_parameters"));
}

TEST(TProcessFunctionSpecValidationTest, RejectsUnknownStaticField)
{
    auto errors = ValidateStaticSpec(std::string(TypeName<TParameterReadingFunction>()), "{threshold=5;bogus_field=1}");
    EXPECT_TRUE(HasErrorContaining(errors, "unrecognized"));
}

TEST(TProcessFunctionSpecValidationTest, RejectsParametersForParameterlessFunction)
{
    auto errors = ValidateStaticSpec(std::string(TypeName<TSplitFunction>()), "{anything=1}");
    EXPECT_TRUE(HasErrorContaining(errors, "unrecognized"));
}

TEST(TProcessFunctionSpecValidationTest, RejectsUnknownProcessingFunction)
{
    auto errors = ValidateStaticSpec("NoSuchProcessingFunction", "{}");
    EXPECT_TRUE(HasErrorContaining(errors, "Unknown processing function"));
}

TEST(TProcessFunctionSpecValidationTest, RejectsMissingProcessingFunction)
{
    // The adapter requires a processing_function; a spec that omits it fails at parse.
    auto specNode = ConvertTo<IMapNodePtr>(TYsonString(TStringBuf(
        "{computations={comp={computation_class_name=\"NYT::NFlow::TProcessFunctionComputation\";input_stream_ids=[s]}}}")));
    auto errors = TRegistry::Get()->ValidatePipelineSpecParseability(specNode);
    EXPECT_TRUE(HasErrorContaining(errors, "processing_function"));
}

TEST(TProcessFunctionSpecValidationTest, RejectsSyncFunctionOnNonSyncHost)
{
    // A sync function on a host that runs no sync phase is rejected; its side effects would be lost.
    auto errors = ValidateStaticSpecWithHost(
        "NYT::NFlow::TProcessFunctionSwiftMapComputation",
        std::string(TypeName<TSyncingProcessFunction>()));
    EXPECT_TRUE(HasErrorContaining(errors, "requires a sync phase"));
}

TEST(TProcessFunctionSpecValidationTest, AcceptsSyncFunctionOnSyncHost)
{
    // The host runs a sync phase, so a sync function is allowed.
    auto errors = ValidateStaticSpecWithHost(
        "NYT::NFlow::TProcessFunctionComputation",
        std::string(TypeName<TSyncingProcessFunction>()));
    EXPECT_FALSE(HasErrorContaining(errors, "requires a sync phase"));
}

TEST(TProcessFunctionSpecValidationTest, AcceptsNonSyncFunctionOnNonSyncHost)
{
    // A function with no sync phase is fine on a host that runs none.
    auto errors = ValidateStaticSpecWithHost(
        "NYT::NFlow::TProcessFunctionSwiftMapComputation",
        std::string(TypeName<TSplitFunction>()));
    EXPECT_FALSE(HasErrorContaining(errors, "requires a sync phase"));
}

TEST(TProcessFunctionSpecValidationTest, AcceptsValidDynamicParameters)
{
    auto errors = ValidateDynamicSpec(std::string(TypeName<TParameterReadingFunction>()), "{threshold=9}");
    EXPECT_FALSE(HasErrorContaining(errors, "unrecognized"));
}

TEST(TProcessFunctionSpecValidationTest, RejectsUnknownDynamicField)
{
    auto errors = ValidateDynamicSpec(std::string(TypeName<TParameterReadingFunction>()), "{bogus_field=1}");
    EXPECT_TRUE(HasErrorContaining(errors, "unrecognized"));
}

////////////////////////////////////////////////////////////////////////////////

//! Minimal resource for testing the init-context accessor.
class TTaggedTestResource
    : public TResourceMockBase
{
public:
    explicit TTaggedTestResource(int tag)
        : Tag_(tag)
    { }

    int GetTag() const
    {
        return Tag_;
    }

    TFuture<void> Load(const THashMap<TResourceId, IResourcePtr>& /*dependencies*/) override
    {
        return MakeFuture(TError());
    }

    TResourceRevisionState GetRevisionState() const override
    {
        return {};
    }

    TParametersPtr GetParametersBase() const override
    {
        return New<TParameters>();
    }

    TDynamicParametersPtr GetDynamicParametersBase() const override
    {
        return New<TDynamicParameters>();
    }

private:
    const int Tag_;
};

TEST(TProcessFunctionResourceTest, InitContextExposesRegisteredResources)
{
    TTestStateEnvironment stateEnv;
    auto processFunctionContext = stateEnv.CreateProcessFunctionContext();
    auto initContext = processFunctionContext->InitContext;

    auto resource = New<TTaggedTestResource>(/*tag*/ 17);
    stateEnv.RegisterStaticResource(TResourceId("TestExecutor"), resource);

    // The typed As<T> cast returns the very instance that was registered.
    auto fetched = initContext->GetStaticResource("TestExecutor");
    EXPECT_EQ(fetched, resource);
    EXPECT_EQ(fetched->As<TTaggedTestResource>()->GetTag(), 17);

    // Resource access is prefix-independent, like the underlying static resources map.
    EXPECT_EQ(initContext->WithPrefix("sub")->GetStaticResource("TestExecutor"), resource);

    // An unregistered id throws.
    EXPECT_THROW_WITH_SUBSTRING(
        Y_UNUSED(initContext->GetStaticResource("MissingResource")),
        "is not registered");
}

////////////////////////////////////////////////////////////////////////////////

//! Counts messages through a sensor built from the init context's profiler.
class TProfiledFunction
    : public IProcessFunction
{
public:
    void Init(const IRuntimeInitContextPtr& initContext) override
    {
        Messages_ = initContext->GetProfiler().Counter("/messages");
    }

    void ProcessMessage(
        const TInputMessageConstPtr& /*message*/,
        const IOutputCollectorPtr& /*output*/,
        const IRuntimeContextPtr& /*context*/) override
    {
        Messages_.Increment();
    }

    const NProfiling::TCounter& GetMessagesCounter() const
    {
        return Messages_;
    }

private:
    NProfiling::TCounter Messages_;
};

TEST(TProcessFunctionProfilerTest, InitContextExposesTheConfiguredProfiler)
{
    TTestStateEnvironment stateEnv;
    auto registry = New<NProfiling::TSolomonRegistry>();
    stateEnv.SetProfiler(NProfiling::TProfiler(registry, "/test_computation"));

    const auto& initContext = stateEnv.GetInitContext();
    EXPECT_TRUE(initContext->GetProfiler().IsEnabled());

    // Prefixing keeps the profiler.
    EXPECT_TRUE(initContext->WithPrefix("sub")->GetProfiler().IsEnabled());

    // A sensor created in Init records.
    auto function = New<TProfiledFunction>();
    function->Init(initContext);

    auto context = TTestRuntimeContextBuilder().Build();
    auto output = New<TRecordingOutputCollector>();
    auto emptySchema = New<TTableSchema>();
    auto key = MakeKey<ui64>(7);
    function->ProcessMessage(MakeTestMessage("input", key, emptySchema), output, context);
    function->ProcessMessage(MakeTestMessage("input", key, emptySchema), output, context);

    EXPECT_EQ(NProfiling::TTesting::ReadCounter(function->GetMessagesCounter()), 2);

    // The sensor is registered under the profiler's prefix, not somewhere else in the registry.
    registry->SetWindowSize(12);
    registry->ProcessRegistrations();
    auto sensors = registry->ListSensors();
    EXPECT_TRUE(AnyOf(sensors, [] (const NProfiling::TSensorInfo& sensor) {
        return sensor.Name == "yt/test_computation/messages";
    }));
}

TEST(TProcessFunctionProfilerTest, InitContextProfilerIsNullByDefault)
{
    // A null profiler still initializes the function; its sensors are no-ops.
    TTestStateEnvironment stateEnv;
    EXPECT_FALSE(stateEnv.GetInitContext()->GetProfiler().IsEnabled());

    auto function = New<TProfiledFunction>();
    function->Init(stateEnv.GetInitContext());
    EXPECT_FALSE(static_cast<bool>(function->GetMessagesCounter()));
}

////////////////////////////////////////////////////////////////////////////////

class THttpClientFunction
    : public IProcessFunction
{
public:
    void Init(const IRuntimeInitContextPtr& initContext) override
    {
        HttpClient_ = initContext->GetHttpClient();
    }

    void ProcessMessage(
        const TInputMessageConstPtr& /*message*/,
        const IOutputCollectorPtr& /*output*/,
        const IRuntimeContextPtr& /*context*/) override
    {
        auto response = NConcurrency::WaitForFast(HttpClient_->Get("http://localhost/ping"))
            .ValueOrThrow();
        LastStatusCode_ = response->GetStatusCode();
    }

    const NHttp::IClientPtr& GetHttpClient() const
    {
        return HttpClient_;
    }

    std::optional<NHttp::EStatusCode> GetLastStatusCode() const
    {
        return LastStatusCode_;
    }

private:
    NHttp::IClientPtr HttpClient_;
    std::optional<NHttp::EStatusCode> LastStatusCode_;
};

TEST(TProcessFunctionHttpClientTest, InitContextExposesTheHostClients)
{
    auto httpClient = New<NHttp::TMockClient>();
    auto httpsClient = New<NHttp::TMockClient>();

    TTestStateEnvironment stateEnv;
    stateEnv.SetHttpClient(httpClient);
    stateEnv.SetHttpsClient(httpsClient);

    const auto& initContext = stateEnv.GetInitContext();
    EXPECT_EQ(initContext->GetHttpClient(), httpClient);
    EXPECT_EQ(initContext->GetHttpsClient(), httpsClient);

    // Client access is prefix-independent, like the profiler and the static resources.
    EXPECT_EQ(initContext->WithPrefix("sub")->GetHttpClient(), httpClient);

    // The client a function keeps from Init is usable while processing.
    auto function = New<THttpClientFunction>();
    function->Init(initContext);
    EXPECT_EQ(function->GetHttpClient(), httpClient);

    EXPECT_CALL(*httpClient, Get("http://localhost/ping", testing::_))
        .WillOnce(testing::Return(NHttp::TMockResponse{.StatusCode = NHttp::EStatusCode::OK}));

    auto context = TTestRuntimeContextBuilder().Build();
    auto output = New<TRecordingOutputCollector>();
    function->ProcessMessage(MakeTestMessage("input", MakeKey<ui64>(7), New<TTableSchema>()), output, context);

    EXPECT_EQ(function->GetLastStatusCode(), NHttp::EStatusCode::OK);
}

TEST(TProcessFunctionHttpClientTest, InitContextWithoutClientsThrows)
{
    TTestStateEnvironment stateEnv;
    EXPECT_THROW(stateEnv.GetInitContext()->GetHttpClient(), std::exception);
    EXPECT_THROW(stateEnv.GetInitContext()->GetHttpsClient(), std::exception);
}

////////////////////////////////////////////////////////////////////////////////

//! Derives a sharding key from the partition it runs on, the way a function that routes
//! its output to a per-partition downstream shard does.
class TPartitionShardingFunction
    : public IProcessFunction
{
public:
    void Init(const IRuntimeInitContextPtr& initContext) override
    {
        PartitionId_ = initContext->GetPartitionId();
    }

    void ProcessMessage(
        const TInputMessageConstPtr& /*message*/,
        const IOutputCollectorPtr& /*output*/,
        const IRuntimeContextPtr& /*context*/) override
    { }

    TPartitionId GetPartitionId() const
    {
        return PartitionId_;
    }

private:
    TPartitionId PartitionId_;
};

TEST(TProcessFunctionPartitionTest, InitContextExposesThePartitionId)
{
    TTestStateEnvironment stateEnv;

    const auto& initContext = stateEnv.GetInitContext();
    EXPECT_EQ(initContext->GetPartitionId(), stateEnv.GetPartitionId());

    // Prefixing keeps the partition id: state naming does not change who is running.
    EXPECT_EQ(initContext->WithPrefix("sub")->GetPartitionId(), stateEnv.GetPartitionId());

    auto function = New<TPartitionShardingFunction>();
    function->Init(initContext);
    EXPECT_EQ(function->GetPartitionId(), stateEnv.GetPartitionId());
}

TEST(TProcessFunctionPartitionTest, PartitionIdsDifferBetweenPartitions)
{
    // Two environments stand for two partitions of one computation: a function keying on the
    // partition id gets a different value in each.
    TTestStateEnvironment firstEnv;
    TTestStateEnvironment secondEnv;

    EXPECT_NE(firstEnv.GetInitContext()->GetPartitionId(), secondEnv.GetInitContext()->GetPartitionId());
}

//! Tags its output with the computation it runs in, the way a function that needs the
//! computation id (for logging, metrics or external requests) does.
class TComputationTaggingFunction
    : public IProcessFunction
{
public:
    void Init(const IRuntimeInitContextPtr& initContext) override
    {
        ComputationId_ = initContext->GetComputationId();
    }

    void ProcessMessage(
        const TInputMessageConstPtr& /*message*/,
        const IOutputCollectorPtr& /*output*/,
        const IRuntimeContextPtr& /*context*/) override
    { }

    TComputationId GetComputationId() const
    {
        return ComputationId_;
    }

private:
    TComputationId ComputationId_;
};

TEST(TProcessFunctionComputationTest, InitContextExposesTheComputationId)
{
    TTestStateEnvironment stateEnv;

    const auto& initContext = stateEnv.GetInitContext();
    EXPECT_EQ(initContext->GetComputationId(), stateEnv.GetComputationId());

    // Prefixing keeps the computation id: state naming does not change who is running.
    EXPECT_EQ(initContext->WithPrefix("sub")->GetComputationId(), stateEnv.GetComputationId());

    auto function = New<TComputationTaggingFunction>();
    function->Init(initContext);
    EXPECT_EQ(function->GetComputationId(), stateEnv.GetComputationId());
}

////////////////////////////////////////////////////////////////////////////////

} // namespace
} // namespace NYT::NFlow
