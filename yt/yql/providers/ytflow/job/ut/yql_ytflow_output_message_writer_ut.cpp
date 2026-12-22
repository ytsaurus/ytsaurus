#include "yql_ytflow_test_utils.h"

#include <yt/yql/providers/ytflow/job/yql_ytflow_output_message_writer.h>

#include <yql/essentials/minikql/computation/mkql_computation_node_holders.h>
#include <yql/essentials/minikql/computation/mkql_value_builder.h>

#include <yql/essentials/minikql/mkql_alloc.h>
#include <yql/essentials/minikql/mkql_mem_info.h>
#include <yql/essentials/minikql/mkql_type_builder.h>

#include <yt/yt/client/table_client/schema.h>
#include <yt/yt/client/table_client/unversioned_row.h>

#include <library/cpp/testing/gtest/gtest.h>

#include <utility>


namespace NYql::NYtflow::NTest {
namespace {

using namespace NKikimr::NMiniKQL;

class TOutputMessageWriterTest
    : public ::testing::Test
{
protected:
    TScopedAlloc Alloc;
    TTypeEnvironment TypeEnv;
    TTypeBuilder TypeBuilder;
    TMemoryUsageHolder MemUsage;
    THolderFactory HolderFactory;
    THolder<NUdf::IValueBuilder> ValueBuilder;

    TOutputMessageWriterTest()
        : Alloc(__LOCATION__)
        , TypeEnv(Alloc)
        , TypeBuilder(TypeEnv)
        , MemUsage("output_message_writer_test")
        , HolderFactory(Alloc.Ref(), MemUsage)
        , ValueBuilder(MakeHolder<TDefaultValueBuilder>(HolderFactory))
    { }

    TType* MakeRowType(TStringBuf name, NUdf::EDataSlot slot)
    {
        return TypeBuilder.NewStructType({{name, TypeBuilder.NewDataType(slot)}});
    }

    NUdf::TUnboxedValue MakeRow(NUdf::TUnboxedValue value)
    {
        NUdf::TUnboxedValue* items = nullptr;
        auto row = ValueBuilder->NewArray(1, items);
        items[0] = std::move(value);

        return row;
    }

    NUdf::TUnboxedValue MakeStringRow(TStringBuf value)
    {
        return MakeRow(ValueBuilder->NewString(NUdf::TStringRef(value.data(), value.size())));
    }
};

TEST_F(TOutputMessageWriterTest, EncodesStructOutput)
{
    auto* type = MakeRowType("value", NUdf::EDataSlot::Uint64);
    auto schema = MakeSchema("value", NYT::NTableClient::EValueType::Uint64);
    TOutputMessageWriter writer(
        type,
        {{0, {{NYT::NFlow::TStreamId("output"), schema}}}},
        /*profiler*/ {});
    TVector<NYT::NFlow::TMessage> messages;

    writer.Write(MakeRow(NUdf::TUnboxedValuePod(ui64{42})), messages);

    ASSERT_EQ(1, messages.size());
    EXPECT_EQ(NYT::NFlow::TStreamId("output"), messages[0].StreamId);
    EXPECT_EQ(schema, messages[0].PayloadSchema);

    const auto& row = messages[0].Payload.Underlying();
    ASSERT_EQ(1, row.GetCount());
    EXPECT_EQ(0, row[0].Id);
    EXPECT_EQ(42, row[0].Data.Uint64);
}

TEST_F(TOutputMessageWriterTest, RoutesVariantOutputsWithDifferentSchemas)
{
    auto* firstType = MakeRowType("value", NUdf::EDataSlot::Uint64);
    auto* secondType = MakeRowType("other", NUdf::EDataSlot::String);
    auto* type = TypeBuilder.NewVariantType(TypeBuilder.NewTupleType({firstType, secondType}));

    auto firstSchema = MakeSchema("value", NYT::NTableClient::EValueType::Uint64);
    auto secondSchema = MakeSchema("other", NYT::NTableClient::EValueType::String);
    TOutputMessageWriter writer(
        type,
        {
            {0, {{NYT::NFlow::TStreamId("first"), firstSchema}}},
            {1, {{NYT::NFlow::TStreamId("second"), secondSchema}}},
        },
        /*profiler*/ {});

    TVector<NYT::NFlow::TMessage> messages;
    writer.Write(ValueBuilder->NewVariant(1, MakeStringRow("second output")), messages);
    writer.Write(ValueBuilder->NewVariant(0, MakeRow(NUdf::TUnboxedValuePod(ui64{7}))), messages);
    writer.Write(ValueBuilder->NewVariant(1, MakeStringRow("second output again")), messages);

    ASSERT_EQ(3, messages.size());
    EXPECT_EQ(NYT::NFlow::TStreamId("second"), messages[0].StreamId);
    EXPECT_EQ(NYT::NFlow::TStreamId("first"), messages[1].StreamId);
    EXPECT_EQ(NYT::NFlow::TStreamId("second"), messages[2].StreamId);

    EXPECT_EQ(secondSchema, messages[0].PayloadSchema);
    EXPECT_EQ(firstSchema, messages[1].PayloadSchema);
    EXPECT_EQ(secondSchema, messages[2].PayloadSchema);

    for (const auto& message : messages) {
        ASSERT_EQ(1, message.Payload.Underlying().GetCount());
    }

    EXPECT_EQ("second output", messages[0].Payload.Underlying()[0].AsStringBuf());
    EXPECT_EQ(7, messages[1].Payload.Underlying()[0].Data.Uint64);
    EXPECT_EQ("second output again", messages[2].Payload.Underlying()[0].AsStringBuf());
}

TEST_F(TOutputMessageWriterTest, SendsOutputToAllItsStreams)
{
    auto* type = MakeRowType("value", NUdf::EDataSlot::Uint64);
    auto firstSchema = MakeSchema("value", NYT::NTableClient::EValueType::Uint64);
    auto secondSchema = MakeSchema("value", NYT::NTableClient::EValueType::Uint64);
    ASSERT_NE(firstSchema.Get(), secondSchema.Get());

    TOutputMessageWriter writer(
        type,
        {{0, TOutputInfo{
            {NYT::NFlow::TStreamId("first"), firstSchema},
            {NYT::NFlow::TStreamId("second"), secondSchema},
        }}},
        /*profiler*/ {});

    TVector<NYT::NFlow::TMessage> messages;
    writer.Write(MakeRow(NUdf::TUnboxedValuePod(ui64{23})), messages);

    ASSERT_EQ(2, messages.size());
    EXPECT_EQ(NYT::NFlow::TStreamId("first"), messages[0].StreamId);
    EXPECT_EQ(NYT::NFlow::TStreamId("second"), messages[1].StreamId);

    EXPECT_EQ(firstSchema, messages[0].PayloadSchema);
    EXPECT_EQ(secondSchema, messages[1].PayloadSchema);

    for (const auto& message : messages) {
        ASSERT_EQ(1, message.Payload.Underlying().GetCount());
        EXPECT_EQ(23, message.Payload.Underlying()[0].Data.Uint64);
    }
}

TEST_F(TOutputMessageWriterTest, RetainsPayloadAfterBufferReuseAndWriterDestruction)
{
    auto* type = MakeRowType("value", NUdf::EDataSlot::String);
    auto schema = MakeSchema("value", NYT::NTableClient::EValueType::String);
    TVector<NYT::NFlow::TMessage> messages;
    {
        TOutputMessageWriter writer(
            type,
            {{0, {{NYT::NFlow::TStreamId("output"), schema}}}},
            /*profiler*/ {});

        TString value(128, 'a');
        writer.Write(MakeStringRow(value), messages);

        value.assign(128, 'b');
        writer.Write(MakeStringRow(value), messages);
    }

    ASSERT_EQ(2, messages.size());
    ASSERT_EQ(1, messages[0].Payload.Underlying().GetCount());
    ASSERT_EQ(1, messages[1].Payload.Underlying().GetCount());
    EXPECT_EQ(TString(128, 'a'), messages[0].Payload.Underlying()[0].AsStringBuf());
    EXPECT_EQ(TString(128, 'b'), messages[1].Payload.Underlying()[0].AsStringBuf());
}

TEST_F(TOutputMessageWriterTest, RequiresExactlyOneOutputForNonVariantType)
{
    auto* type = MakeRowType("value", NUdf::EDataSlot::Uint64);
    auto schema = MakeSchema("value", NYT::NTableClient::EValueType::Uint64);
    THashMap<ui32, TOutputInfo> outputs;

    ASSERT_THROW_MESSAGE_HAS_SUBSTR(
        TOutputMessageWriter(type, outputs, /*profiler*/ {}),
        yexception,
        "Expected one output index, but got: 0");

    outputs.emplace(0, TOutputInfo{{NYT::NFlow::TStreamId("first"), schema}});
    outputs.emplace(1, TOutputInfo{{NYT::NFlow::TStreamId("second"), schema}});

    ASSERT_THROW_MESSAGE_HAS_SUBSTR(
        TOutputMessageWriter(type, outputs, /*profiler*/ {}),
        yexception,
        "Expected one output index, but got: 2");
}

TEST_F(TOutputMessageWriterTest, RequiresZeroOutputIndexForNonVariantType)
{
    auto* type = MakeRowType("value", NUdf::EDataSlot::Uint64);
    auto schema = MakeSchema("value", NYT::NTableClient::EValueType::Uint64);
    THashMap<ui32, TOutputInfo> outputs{{1, {{NYT::NFlow::TStreamId("output"), schema}}}};

    ASSERT_THROW_MESSAGE_HAS_SUBSTR(
        TOutputMessageWriter(type, outputs, /*profiler*/ {}),
        yexception,
        "Expected '0' output index, but got: 1");
}

} // namespace
} // namespace NYql::NYtflow::NTest
