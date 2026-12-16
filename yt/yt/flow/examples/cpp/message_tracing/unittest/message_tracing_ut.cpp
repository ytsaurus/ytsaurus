#include <yt/yt/flow/examples/cpp/message_tracing/lib/message_tracing_process_function.h>

#include <yt/yt/flow/library/cpp/process_function/testing/process_function_test_harness.h>
#include <yt/yt/flow/library/cpp/process_function/testing/test_runtime_context.h>
#include <yt/yt/flow/library/cpp/process_function/testing/test_state_environment.h>

#include <yt/yt/client/table_client/schema.h>

#include <yt/yt/core/misc/finally.h>

#include <yt/yt/library/tracing/tracer.h>

#include <library/cpp/testing/gtest/gtest.h>

#include <array>

namespace NYT::NFlow::NExample {
namespace {

using namespace NTableClient;
using namespace NTesting;
using namespace NTracing;

////////////////////////////////////////////////////////////////////////////////

class TRecordingTracer
    : public ITracer
{
public:
    std::vector<TTraceContextPtr> Spans;

    void Enqueue(TTraceContextPtr trace) override
    {
        Spans.push_back(std::move(trace));
    }

    void Stop() override
    { }
};

TInputMessageConstPtr MakeInput(i64 id, std::string text, std::optional<std::string> traceParent = {})
{
    auto schema = New<TTableSchema>(std::vector{
        TColumnSchema("id", EValueType::Int64),
        TColumnSchema("text", EValueType::String),
        TColumnSchema("traceparent", EValueType::String),
    });
    return MakeTestMessage("input", MakeKey(static_cast<ui64>(id)), schema, [&] (TMessageBuilder& builder) {
        builder.Payload().Set(id, "id");
        builder.Payload().Set(text, "text");
        builder.Payload().Set(traceParent, "traceparent");
    });
}

TEST(TMessageTracingExampleTest, ContinuesTwoExternalTracesInOneBatch)
{
    ASSERT_FALSE(GetGlobalTracer());
    auto exporter = New<TRecordingTracer>();
    SetGlobalTracer(exporter);
    auto resetExporter = Finally([] {
        SetGlobalTracer(nullptr);
    });

    auto context = TTestRuntimeContextBuilder().RegisterStream<TNormalizedTextMessage>("normalized").Build();
    TTestStateEnvironment environment;
    TProcessFunctionTestHarness harness(environment, New<TMessageTracingProcessFunction>(), context);

    const std::array<std::string, 2> traceParents = {
        "00-0123456789abcdef0123456789abcdef-0123456789abcdef-01",
        "00-fedcba9876543210fedcba9876543210-fedcba9876543210-01",
    };
    harness.RunEpoch({
        MakeInput(1, "  alpha  ", traceParents[0]),
        MakeInput(2, "  beta  ", traceParents[1]),
        MakeInput(3, "  gamma  "),
    });

    std::vector<std::pair<i64, std::string>> actual;
    for (const auto& record : harness.GetMessages()) {
        auto message = ConvertToYsonMessage<TNormalizedTextMessage>(record.Message);
        actual.emplace_back(message->Id, message->Text);
    }
    const std::vector<std::pair<i64, std::string>> expected = {{1, "alpha"}, {2, "beta"}, {3, "gamma"}};
    EXPECT_EQ(actual, expected);

    ASSERT_EQ(exporter->Spans.size(), 4u);
    for (int index = 0; index < std::ssize(traceParents); ++index) {
        TSpanContext parent;
        ASSERT_TRUE(TryParseTraceParent(traceParents[index], parent));
        const auto& trim = exporter->Spans[2 * index];
        const auto& normalize = exporter->Spans[2 * index + 1];
        EXPECT_EQ(normalize->GetSpanName(), "NormalizeMessage");
        EXPECT_EQ(normalize->GetTraceId(), parent.TraceId);
        EXPECT_EQ(normalize->GetParentSpanId(), parent.SpanId);
        EXPECT_EQ(trim->GetSpanName(), "TrimText");
        EXPECT_EQ(trim->GetTraceId(), parent.TraceId);
        EXPECT_EQ(trim->GetParentSpanId(), normalize->GetSpanId());
    }
}

////////////////////////////////////////////////////////////////////////////////

} // namespace
} // namespace NYT::NFlow::NExample
