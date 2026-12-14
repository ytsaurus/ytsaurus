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

#include <util/generic/size_literals.h>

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

    IUnversionedRowsetPtr MakeRows(TStreamId streamId, int begin, int count, i64 paddingSize = 0)
    {
        TPayloadBuilder payload(New<TTableSchema>(std::vector{
            TColumnSchema("key", EValueType::Uint64),
            TColumnSchema("padding", EValueType::String),
        }));
        payload.Set(ui64(7), 0);
        payload.Set(std::string(paddingSize, 'x'), 1);
        const auto serialized = ToProto<TProtobufString>(payload.Finish());
        const auto keyYson = NYson::ConvertToYsonString(MakeKey(ui64(7)).Underlying());
        TUnversionedRowsBuilder builder;
        for (int index = begin; index < begin + count; ++index) {
            builder.AddRow(
                TAnnotatedValue("capture", 0),
                TAnnotatedValue(keyYson, 1),
                TAnnotatedValue(streamId.Underlying(), 2),
                TAnnotatedValue(ToString(1000 + index), 3),
                TAnnotatedValue(serialized, 4),
                TAnnotatedValue(i64(streamId == TStreamId("input") ? 1 : 2), 5),
                TAnnotatedValue(ui64(12), 6));
        }
        return CreateRowset(Rows_->GetSchema(), builder.Build());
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
    EXPECT_FALSE(reader->GetNextBatch({}, TDuration::Minutes(1), 1, 10_MB));
    EXPECT_FALSE(reader->GetNextBatch({TStreamId("other")}, TDuration::Minutes(1), 1, 10_MB));

    auto emptyRows = CreateRowset(Rows_->GetSchema(), MakeSharedRange(std::vector<TUnversionedRow>{}));
    EXPECT_CALL(*Client_, SelectRows(_, _))
        .WillOnce(Return(MakeFuture(TSelectRowsResult{.Rowset = emptyRows})))
        .WillOnce(Return(MakeFuture(TSelectRowsResult{.Rowset = Rows_})))
        .WillOnce(Return(MakeFuture(TSelectRowsResult{.Rowset = emptyRows})));

    auto future = reader->GetNextBatch({TStreamId("input")}, TDuration::Minutes(1), 1, 10_MB);
    ASSERT_TRUE(future);
    EXPECT_TRUE(WaitFor(future).ValueOrThrow().empty());
    EXPECT_FALSE(reader->GetNextBatch({TStreamId("input")}, TDuration::Minutes(1), 1, 10_MB));

    TDelayedExecutor::WaitForDuration(TDuration::MilliSeconds(1));
    future = reader->GetNextBatch({TStreamId("input")}, TDuration::MicroSeconds(1), 1, 10_MB);
    ASSERT_TRUE(future);
    EXPECT_EQ(WaitFor(future).ValueOrThrow().size(), 1u);

    future = reader->GetNextBatch({TStreamId("input")}, TDuration::Minutes(1), 1, 10_MB);
    ASSERT_TRUE(future);
    EXPECT_TRUE(WaitFor(future).ValueOrThrow().empty());
    EXPECT_FALSE(reader->GetNextBatch({TStreamId("input")}, TDuration::Minutes(1), 1, 10_MB));
}

TEST_W(TRepairedMessagesStoreTest, ReaderPreservesMessageIdentityAndEventTimestamp)
{
    EXPECT_CALL(*Client_, SelectRows(_, _))
        .WillOnce(Return(MakeFuture(TSelectRowsResult{.Rowset = Rows_})));
    const auto readStartedAt = TSystemTimestamp(TInstant::Now().Seconds());
    auto messages = WaitFor(Store_->Read(TStreamId("input"), 1, 10_MB))
        .ValueOrThrow();
    ASSERT_EQ(messages.size(), 1u);
    EXPECT_EQ(messages[0]->MessageId, TMessageId("first"));
    EXPECT_GE(messages[0]->SystemTimestamp, readStartedAt);
    EXPECT_LE(messages[0]->SystemTimestamp, TSystemTimestamp(TInstant::Now().Seconds()));
    EXPECT_EQ(messages[0]->AlignmentTimestamp, messages[0]->SystemTimestamp);
    EXPECT_EQ(messages[0]->EventTimestamp, TSystemTimestamp(12));
}

TEST_W(TRepairedMessagesStoreTest, ReadsConfiguredRowLimitInOneRequest)
{
    for (auto limit : {1, 100, 2}) {
        EXPECT_CALL(*Client_, SelectRows(_, _))
            .WillOnce([&] (const auto&, const TSelectRowsOptions& options) {
                EXPECT_EQ(*options.OutputRowLimit, limit);
                return MakeFuture(TSelectRowsResult{.Rowset = MakeRows(TStreamId("input"), 0, limit)});
            });
        auto messages = WaitFor(Store_->Read(TStreamId("input"), limit, 10_MB))
            .ValueOrThrow();
        ASSERT_EQ(std::ssize(messages), limit);
        Mock::VerifyAndClearExpectations(Client_.Get());
    }
}

TEST_W(TRepairedMessagesStoreTest, ReadFailureAllowsNextReadWithReducedLimit)
{
    auto reader = New<TRepairReader>(Store_, THashSet<TStreamId>{TStreamId("input")});
    EXPECT_CALL(*Client_, SelectRows(_, _))
        .WillOnce([] (const auto&, const TSelectRowsOptions& options) {
            EXPECT_EQ(*options.OutputRowLimit, 100);
            return MakeFuture<TSelectRowsResult>(TError("Not enough memory to serve allocation"));
        });
    EXPECT_FALSE(WaitFor(reader->GetNextBatch({TStreamId("input")}, TDuration::Minutes(1), 100, 10_MB)).IsOK());
    Mock::VerifyAndClearExpectations(Client_.Get());

    EXPECT_CALL(*Client_, SelectRows(_, _))
        .WillOnce([&] (const auto&, const TSelectRowsOptions& options) {
            EXPECT_EQ(*options.OutputRowLimit, 2);
            return MakeFuture(TSelectRowsResult{.Rowset = MakeRows(TStreamId("input"), 0, 2)});
        });
    auto messages = WaitFor(reader->GetNextBatch({TStreamId("input")}, TDuration::Minutes(1), 2, 10_MB))
        .ValueOrThrow();
    EXPECT_EQ(messages.size(), 2u);
}

TEST_W(TRepairedMessagesStoreTest, ReaderSharesRowBudgetAcrossInputsAndReconfigures)
{
    auto reader = New<TRepairReader>(Store_, THashSet<TStreamId>{TStreamId("input"), TStreamId("other")});
    for (auto limit : {1, 3, 2}) {
        int readRows = 0;
        THashMap<TStreamId, int> streamRows;
        EXPECT_CALL(*Client_, SelectRows(_, _))
            .WillRepeatedly([&] (const std::string& query, const TSelectRowsOptions& options) {
                auto stream = query.find("stream_id = \"input\"") != std::string::npos ? TStreamId("input") : TStreamId("other");
                auto count = static_cast<int>(std::min<i64>(2 - streamRows[stream], *options.OutputRowLimit));
                streamRows[stream] += count;
                auto rows = MakeRows(stream, readRows, count);
                readRows += count;
                return MakeFuture(TSelectRowsResult{.Rowset = rows});
            });
        auto messages = WaitFor(reader->GetNextBatch({TStreamId("input"), TStreamId("other")}, TDuration::Minutes(1), limit, 10_MB))
            .ValueOrThrow();
        ASSERT_EQ(std::ssize(messages), limit);
        EXPECT_EQ(readRows, limit);
        if (limit == 3) {
            EXPECT_NE(messages.front()->StreamId, messages.back()->StreamId);
        }
        Mock::VerifyAndClearExpectations(Client_.Get());
    }
}

TEST_W(TRepairedMessagesStoreTest, ReaderSharesByteBudgetAcrossInputs)
{
    auto reader = New<TRepairReader>(Store_, THashSet<TStreamId>{TStreamId("input"), TStreamId("other")});
    THashMap<TStreamId, int> returnedRows;
    EXPECT_CALL(*Client_, SelectRows(_, _))
        .WillRepeatedly([&] (const std::string& query, const TSelectRowsOptions&) {
            auto streamId = query.find("stream_id = \"input\"") != std::string::npos
                ? TStreamId("input")
                : TStreamId("other");
            auto count = returnedRows[streamId]++ == 0 ? 1 : 0;
            return MakeFuture(TSelectRowsResult{.Rowset = MakeRows(streamId, 0, count, 600_KB)});
        });
    auto messages = WaitFor(reader->GetNextBatch(
        {TStreamId("input"), TStreamId("other")},
        TDuration::Minutes(1),
        10,
        1_MB))
        .ValueOrThrow();
    ASSERT_EQ(messages.size(), 2u);
    EXPECT_NE(messages.front()->StreamId, messages.back()->StreamId);
    EXPECT_GT(messages[0]->ByteSize + messages[1]->ByteSize, 1_MB);
}

TEST_W(TRepairedMessagesStoreTest, ByteLimitIsCheckedAfterAddingMessage)
{
    for (i64 byteLimit : {i64(0), i64(1_MB), i64(2_MB)}) {
        int returnedRows = 0;
        EXPECT_CALL(*Client_, SelectRows(_, _))
            .WillOnce([&] (const auto&, const TSelectRowsOptions& options) {
                auto count = static_cast<int>(*options.OutputRowLimit);
                auto rows = MakeRows(TStreamId("input"), returnedRows, count, 600_KB);
                returnedRows += count;
                return MakeFuture(TSelectRowsResult{.Rowset = rows});
            });
        auto messages = WaitFor(Store_->Read(TStreamId("input"), 10, byteLimit))
            .ValueOrThrow();
        i64 size = 0;
        for (const auto& message : messages) {
            size += message->ByteSize;
        }
        ASSERT_FALSE(messages.empty());
        EXPECT_GT(size, byteLimit);
        EXPECT_LT(size - messages.back()->ByteSize, std::max<i64>(1, byteLimit));
        EXPECT_EQ(returnedRows, 10);
        Mock::VerifyAndClearExpectations(Client_.Get());
    }
}

TEST_W(TRepairedMessagesStoreTest, FirstOversizedMessageAndZeroLimitsMakeProgress)
{
    for (i64 byteLimit : {i64(0), i64(1_MB)}) {
        auto reader = New<TRepairReader>(Store_, THashSet<TStreamId>{TStreamId("input"), TStreamId("other")});
        int requests = 0;
        EXPECT_CALL(*Client_, SelectRows(_, _))
            .Times(2)
            .WillRepeatedly([&] (const std::string& query, const TSelectRowsOptions& options) {
                EXPECT_EQ(*options.OutputRowLimit, byteLimit == 0 ? 1 : 10);
                auto streamId = query.find("stream_id = \"input\"") != std::string::npos
                    ? TStreamId("input")
                    : TStreamId("other");
                return MakeFuture(TSelectRowsResult{.Rowset = MakeRows(streamId, 0, requests++, 2_MB)});
            });
        auto messages = WaitFor(reader->GetNextBatch(
            {TStreamId("input"), TStreamId("other")},
            TDuration::Minutes(1),
            byteLimit == 0 ? 0 : 10,
            byteLimit))
            .ValueOrThrow();
        ASSERT_EQ(messages.size(), 1u);
        EXPECT_GT(messages.front()->ByteSize, 1_MB);
        Mock::VerifyAndClearExpectations(Client_.Get());
    }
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
        EXPECT_FALSE(WaitFor(Store_->Read(TStreamId("input"), 1, 10_MB)).IsOK()) << name;
        Mock::VerifyAndClearExpectations(Client_.Get());
    }
}

} // namespace
} // namespace NYT::NFlow
