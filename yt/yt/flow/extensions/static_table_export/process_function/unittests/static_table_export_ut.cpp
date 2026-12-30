#include <yt/yt/flow/extensions/static_table_export/process_function/private.h>
#include <yt/yt/flow/extensions/static_table_export/process_function/static_table_export.h>

#include <yt/yt/flow/library/cpp/common/message_trace_context.h>
#include <yt/yt/flow/library/cpp/common/output_collector.h>
#include <yt/yt/flow/library/cpp/common/process_function.h>
#include <yt/yt/flow/library/cpp/common/registry.h>
#include <yt/yt/flow/library/cpp/common/stream_spec_storage.h>

#include <yt/yt/flow/library/cpp/process_function/testing/entity_builders.h>
#include <yt/yt/flow/library/cpp/process_function/testing/test_runtime_context.h>

#include <yt/yt/flow/library/cpp/status_profiler/status_profiler.h>

#include <yt/yt/client/table_client/name_table.h>
#include <yt/yt/client/table_client/schema.h>

#include <yt/yt/core/test_framework/framework.h>

namespace NYT::NFlow::NTesting {
namespace {

using namespace NTableClient;
using namespace NTracing;

////////////////////////////////////////////////////////////////////////////////

struct TMockPartitionSource
    : public IStaticTableExportPartitionSource
{
    MOCK_METHOD(int, GetPartition, (), (const, override));
    MOCK_METHOD(std::string, GetIdentity, (), (const, override));
    MOCK_METHOD(TStaticTableExportMessage, GetExportMessage, (const TOutputMessage&), (const, override));
    MOCK_METHOD(bool, IsRejected, (const TOutputMessage&), (const, override));
    MOCK_METHOD(void, ValidateDynamicSpec, (const TComputationSpec&, const TDynamicComputationSpec&), (const, override));
};

class TTracingExportFunction
    : public IProcessFunction
{
public:
    void ProcessMessage(
        const TInputMessageConstPtr& message,
        const IOutputCollectorPtr& output,
        const IRuntimeContextPtr& /*context*/) override
    {
        auto* current = TryGetCurrentTraceContext();
        ASSERT_TRUE(current);
        EXPECT_FALSE(current->IsRecorded());
        {
            auto guard = TryCreateMessageTraceContextGuard("ExportRow", /*w3cTraceParent*/ {}, EMessageTraceSampling::Force);
            ASSERT_TRUE(guard);
            EXPECT_TRUE(TryGetCurrentTraceContext()->IsSampled());
        }
        EXPECT_EQ(TryGetCurrentTraceContext(), current);
        EXPECT_FALSE(current->IsFinished());
        output->AddMessage(TMessage(*message));
    }
};

YT_FLOW_DEFINE_PROCESS_FUNCTION(TTracingExportFunction);

TEST(TProcessFunctionStaticTableExportTest, MessageTracingIsOptIn)
{
    auto schema = New<TTableSchema>(std::vector{TColumnSchema("value", EValueType::Int64)});
    auto context = New<TSinkContext>();
    context->ComputationSpec = New<TComputationSpec>();
    context->StatusProfiler = CreateSyncStatusProfiler();
    auto parameters = New<TProcessFunctionStaticTableExportParameters>();
    parameters->Schema = schema;
    parameters->ProcessingFunction = TypeName<TTracingExportFunction>();
    auto source = New<TMockPartitionSource>();
    EXPECT_CALL(*source, IsRejected).WillOnce(testing::Return(false));
    auto parseRows = NFlow::NDetail::CreateStaticTableExportRowParser(context, parameters, source);

    auto runtime = TTestRuntimeContextBuilder().RegisterStream("input", schema).Build();
    auto input = MakeTestRawMessage("input", schema, [] (TMessageBuilder& builder) {
        builder.Payload().Set<i64>(42, "value");
    });
    auto message = New<TOutputMessage>(std::move(input), runtime->GetStreamSpecs());

    auto writer = TTraceContext::NewRoot("Writer");
    writer->SetSampled(true);
    TTraceContextGuard writerGuard(writer);
    auto result = parseRows(message, New<TNameTable>(), /*partition*/ 0);
    ASSERT_EQ(result.Rows.Size(), 1u);
    ASSERT_EQ(result.Rows[0].GetCount(), 1u);
    EXPECT_EQ(result.Rows[0][0].Data.Int64, 42);
    EXPECT_EQ(TryGetCurrentTraceContext(), writer.Get());
    EXPECT_TRUE(writer->IsSampled());
    EXPECT_FALSE(writer->IsFinished());
}

////////////////////////////////////////////////////////////////////////////////

} // namespace
} // namespace NYT::NFlow::NTesting
