#include <yt/yt/flow/library/cpp/computation/stores/repair_reader.h>

#include <yt/yt/flow/library/cpp/common/flow_view.h>
#include <yt/yt/flow/library/cpp/common/key.h>
#include <yt/yt/flow/library/cpp/common/spec.h>
#include <yt/yt/flow/library/cpp/common/stream_spec_storage.h>

#include <yt/yt/flow/library/cpp/misc/load_throughput_throttler.h>

#include <yt/yt/flow/library/cpp/tables/context.h>
#include <yt/yt/flow/library/cpp/tables/repaired_messages.h>

#include <yt/yt/client/api/rowset.h>

#include <yt/yt/client/table_client/name_table.h>
#include <yt/yt/client/table_client/row_buffer.h>

#include <yt/yt/client/unittests/mock/client.h>

#include <yt/yt/core/concurrency/delayed_executor.h>

#include <yt/yt/core/misc/protobuf_helpers.h>

#include <yt/yt/core/test_framework/framework.h>

#include <yt/yt/core/ytree/convert.h>

namespace NYT::NFlow {
namespace {

using namespace NApi;
using namespace NConcurrency;
using namespace NTableClient;
using namespace NYTree;
using namespace testing;

class TRepairedMessagesStoreTest
    : public Test
{
protected:
    TIntrusivePtr<StrictMock<TMockClient>> Client_;
    NTables::TRepairedMessagesStorePtr Store_;
    IUnversionedRowsetPtr Rows_;

    void SetUp() override
    {
        Client_ = New<StrictMock<TMockClient>>();
        auto spec = New<TStreamSpec>();
        spec->Schema = New<TTableSchema>(std::vector{
            TColumnSchema("key", EValueType::Uint64),
            TColumnSchema("padding", EValueType::String),
        });
        auto otherSpec = New<TStreamSpec>();
        otherSpec->Schema = New<TTableSchema>(std::vector{
            TColumnSchema("key", EValueType::Uint64),
            TColumnSchema("padding", EValueType::String),
        });
        auto streams = New<TComputationStreamSpecStorage>(
            New<TStreamSpecs>(THashMap<TStreamId, TMap<TStreamSpecId, TStreamSpecPtr>>{
                {TStreamId("input"), {{TStreamSpecId(1), spec}}},
                {TStreamId("other"), {{TStreamSpecId(2), otherSpec}}},
            }),
            New<TTableSchema>(std::vector{TColumnSchema("key", EValueType::Uint64)}),
            CreatePayloadConverterCache(nullptr));
        auto partition = New<TPartition>();
        partition->ComputationId = TComputationId("capture");
        partition->SourceKey = MakeKey(ui64(7));
        auto context = New<NTables::TContext>();
        context->Client = Client_;
        context->PipelinePath = "//pipeline";
        context->LoadThroughputThrottler = New<TLoadThroughputThrottler>("Test", context->Logger, context->Profiler);
        Store_ = New<NTables::TRepairedMessagesStore>(context, partition, streams, THashSet<TStreamId>{TStreamId("input"), TStreamId("other")});

        auto schema = New<TTableSchema>(std::vector{
            TColumnSchema("computation_id", EValueType::String),
            TColumnSchema("key", EValueType::Any),
            TColumnSchema("stream_id", EValueType::String),
            TColumnSchema("message_id", EValueType::String),
            TColumnSchema("payload", EValueType::String),
            TColumnSchema("stream_spec_id", EValueType::Int64),
            TColumnSchema("event_timestamp", EValueType::Uint64),
        });
        TPayloadBuilder payload(spec->Schema);
        payload.Set(ui64(7), 0);
        payload.Set(std::string(), 1);
        auto serialized = ToProto<TProtobufString>(payload.Finish());
        auto keyYson = NYson::ConvertToYsonString(partition->SourceKey->Underlying());
        TUnversionedRowsBuilder builder;
        builder.AddRow(
            TAnnotatedValue("capture", 0),
            TAnnotatedValue(keyYson, 1),
            TAnnotatedValue("input", 2),
            TAnnotatedValue("first", 3),
            TAnnotatedValue(serialized, 4),
            TAnnotatedValue(i64(1), 5),
            TAnnotatedValue(ui64(12), 6));
        Rows_ = CreateRowset(schema, builder.Build());
    }

    IUnversionedRowsetPtr ReplaceField(const char* name, TUnversionedValue value, IUnversionedRowsetPtr source = nullptr)
    {
        if (!source) {
            source = Rows_;
        }
        const auto& schema = source->GetSchema();
        value.Id = schema->GetColumnIndexOrThrow(name);
        auto buffer = New<TRowBuffer>();
        std::vector<TUnversionedRow> rows;
        for (auto row : source->GetRows()) {
            TUnversionedRowBuilder builder;
            for (const auto& original : row) {
                builder.AddValue(original.Id == value.Id ? value : original);
            }
            rows.push_back(buffer->CaptureRow(builder.GetRow()));
        }
        return CreateRowset(schema, MakeSharedRange(std::move(rows), buffer));
    }
};

TEST_W(TRepairedMessagesStoreTest, RepairReaderSkipsReadsUntilPollingIsAllowed)
{
    auto reader = New<TRepairReader>(Store_, THashSet<TStreamId>{TStreamId("input")});
    EXPECT_FALSE(reader->GetNextBatch({}, TDuration::Minutes(1)));
    EXPECT_FALSE(reader->GetNextBatch({TStreamId("other")}, TDuration::Minutes(1)));

    auto emptyRows = CreateRowset(Rows_->GetSchema(), MakeSharedRange(std::vector<TUnversionedRow>{}));
    EXPECT_CALL(*Client_, SelectRows(_, _))
        .WillOnce(Return(MakeFuture(TSelectRowsResult{.Rowset = emptyRows})))
        .WillOnce(Return(MakeFuture(TSelectRowsResult{.Rowset = Rows_})))
        .WillOnce(Return(MakeFuture(TSelectRowsResult{.Rowset = emptyRows})));

    auto future = reader->GetNextBatch({TStreamId("input")}, TDuration::Minutes(1));
    ASSERT_TRUE(future);
    EXPECT_TRUE(WaitFor(future).ValueOrThrow().empty());
    EXPECT_FALSE(reader->GetNextBatch({TStreamId("input")}, TDuration::Minutes(1)));

    TDelayedExecutor::WaitForDuration(TDuration::MilliSeconds(1));
    future = reader->GetNextBatch({TStreamId("input")}, TDuration::MicroSeconds(1));
    ASSERT_TRUE(future);
    EXPECT_EQ(WaitFor(future).ValueOrThrow().size(), 1u);

    future = reader->GetNextBatch({TStreamId("input")}, TDuration::Minutes(1));
    ASSERT_TRUE(future);
    EXPECT_TRUE(WaitFor(future).ValueOrThrow().empty());
    EXPECT_FALSE(reader->GetNextBatch({TStreamId("input")}, TDuration::Minutes(1)));
}

TEST_W(TRepairedMessagesStoreTest, ReaderPreservesMessageIdentityAndEventTimestamp)
{
    EXPECT_CALL(*Client_, SelectRows(_, _))
        .WillOnce(Return(MakeFuture(TSelectRowsResult{.Rowset = Rows_})));
    const auto readStartedAt = TSystemTimestamp(TInstant::Now().Seconds());
    auto messages = WaitFor(Store_->Read(TStreamId("input")))
        .ValueOrThrow();
    ASSERT_EQ(messages.size(), 1u);
    EXPECT_EQ(messages[0]->MessageId, TMessageId("first"));
    EXPECT_GE(messages[0]->SystemTimestamp, readStartedAt);
    EXPECT_LE(messages[0]->SystemTimestamp, TSystemTimestamp(TInstant::Now().Seconds()));
    EXPECT_EQ(messages[0]->AlignmentTimestamp, messages[0]->SystemTimestamp);
    EXPECT_EQ(messages[0]->EventTimestamp, TSystemTimestamp(12));
}

TEST_W(TRepairedMessagesStoreTest, ReaderRejectsCorruptedStreamSchemaKeyAndTimestamps)
{
    auto spec = New<TTableSchema>(std::vector{
        TColumnSchema("key", EValueType::Uint64),
        TColumnSchema("padding", EValueType::String),
    });
    TPayloadBuilder changedPayload(spec);
    changedPayload.Set(ui64(8), 0);
    changedPayload.Set(std::string(), 1);
    const auto serialized = ToProto<TProtobufString>(changedPayload.Finish());
    const auto otherKey = NYson::ConvertToYsonString(MakeKey(ui64(8)).Underlying());
    for (auto [name, value] : std::vector<std::pair<const char*, TUnversionedValue>>{
            {"message_id", MakeUnversionedStringValue("")},
            {"stream_id", MakeUnversionedStringValue("removed")},
            {"stream_spec_id", MakeUnversionedInt64Value(99)},
            {"stream_spec_id", MakeUnversionedInt64Value(2)},
            {"key", MakeUnversionedAnyValue(otherKey.AsStringBuf())},
            {"payload", MakeUnversionedStringValue(serialized)},
            {"event_timestamp", MakeUnversionedUint64Value(0)},
            {"event_timestamp", MakeUnversionedUint64Value(MaxAdequateTimestamp.Underlying() + 1)},
         }) {
        EXPECT_CALL(*Client_, SelectRows(_, _))
            .WillOnce(Return(MakeFuture(TSelectRowsResult{.Rowset = ReplaceField(name, value)})));
        EXPECT_FALSE(WaitFor(Store_->Read(TStreamId("input"))).IsOK()) << name;
        Mock::VerifyAndClearExpectations(Client_.Get());
    }
}

} // namespace
} // namespace NYT::NFlow
