#include <yt/yt/flow/library/cpp/tables/context.h>
#include <yt/yt/flow/library/cpp/tables/failed_messages.h>

#include <yt/yt/flow/library/cpp/common/key.h>
#include <yt/yt/flow/library/cpp/common/spec.h>
#include <yt/yt/flow/library/cpp/common/stream_spec_storage.h>

#include <yt/yt/flow/library/cpp/misc/load_throughput_throttler.h>
#include <yt/yt/flow/library/cpp/misc/retryable_transaction.h>
#include <yt/yt/flow/library/cpp/status_profiler/status_profiler.h>

#include <yt/yt/client/api/rowset.h>

#include <yt/yt/client/table_client/helpers.h>
#include <yt/yt/client/table_client/name_table.h>
#include <yt/yt/client/table_client/row_buffer.h>
#include <yt/yt/client/table_client/schema.h>

#include <yt/yt/client/unittests/mock/transaction.h>

#include <yt/yt/core/concurrency/action_queue.h>
#include <yt/yt/core/concurrency/scheduler_api.h>
#include <yt/yt/core/concurrency/throughput_throttler.h>

#include <yt/yt/core/misc/protobuf_helpers.h>

#include <yt/yt/core/test_framework/framework.h>

#include <yt/yt/core/ytree/convert.h>

#include <yt/yt/library/profiling/solomon/registry.h>

#include <util/generic/hash.h>
#include <util/generic/map.h>

namespace NYT::NFlow::NTables {
namespace {

using namespace NApi;
using namespace NTableClient;
using namespace NYTree;
using namespace NYson;
using namespace testing;

class TMockWriteThrottler
    : public NConcurrency::IThroughputThrottler
{
public:
    MOCK_METHOD(TFuture<void>, Throttle, (i64), (override));
    MOCK_METHOD(bool, TryAcquire, (i64), (override));
    MOCK_METHOD(i64, TryAcquireAvailable, (i64), (override));
    MOCK_METHOD(void, Acquire, (i64), (override));
    MOCK_METHOD(void, Release, (i64), (override));
    MOCK_METHOD(bool, IsOverdraft, (), (override));
    MOCK_METHOD(i64, GetQueueTotalAmount, (), (const, override));
    MOCK_METHOD(TDuration, GetEstimatedOverdraftDuration, (), (const, override));
    MOCK_METHOD(i64, GetAvailable, (), (const, override));
};

class TFailedMessagesStoreTest
    : public Test
{
protected:
    const NProfiling::TSolomonRegistryPtr Registry_ = New<NProfiling::TSolomonRegistry>();
    TFailedMessagesStorePtr Table_;
    TIntrusivePtr<StrictMock<TMockWriteThrottler>> WriteThrottler_;
    IStatusProfilerPtr StatusProfiler_;
    TStreamSpecsPtr StreamSpecs_;
    const TPartitionId PartitionId_ = TPartitionId(TGuid::Create());
    const TSystemTimestamp BatchTimestamp_ = TSystemTimestamp(123);

    void SetUp() override
    {
        Registry_->SetWindowSize(12);
        CreateStore();
    }

    void CreateStore(bool source = false)
    {
        auto context = New<TContext>();
        context->PipelinePath = "//pipeline";
        context->Profiler = NProfiling::TProfiler(Registry_, "/failed_messages_test");
        context->LoadThroughputThrottler = New<TLoadThroughputThrottler>("FailedMessagesTest", context->Logger, context->Profiler);
        auto originalSpec = New<TStreamSpec>();
        originalSpec->Schema = New<TTableSchema>(std::vector{TColumnSchema("value", EValueType::String)});
        auto currentSpec = New<TStreamSpec>();
        currentSpec->Schema = New<TTableSchema>(std::vector{
            TColumnSchema("value", EValueType::String),
            TColumnSchema("tag", EValueType::String),
        });
        StreamSpecs_ = New<TStreamSpecs>(THashMap<TStreamId, TMap<TStreamSpecId, TStreamSpecPtr>>{
            {TStreamId("source"), {{TStreamSpecId(1), originalSpec}, {TStreamSpecId(2), currentSpec}}},
        });
        WriteThrottler_ = New<StrictMock<TMockWriteThrottler>>();
        StatusProfiler_ = CreateSyncStatusProfiler();
        Table_ = New<TFailedMessagesStore>(
            context,
            source ? nullptr : StreamSpecs_,
            "capture-worker:9012",
            TFlowCoreTarget("capture-core-target"),
            WriteThrottler_,
            StatusProfiler_->ErrorState("/write_quota"));
    }

    i64 CollectCapturedRows()
    {
        Registry_->ProcessRegistrations();
        Registry_->Collect();
        const auto dump = Registry_->DumpSensors();
        for (const auto& cube : dump.cubes()) {
            if (cube.name() != "yt/failed_messages_test/captured_rows") {
                continue;
            }
            i64 value = 0;
            for (const auto& projection : cube.projections()) {
                if (projection.has_counter()) {
                    value = std::max(value, projection.counter());
                }
            }
            return value;
        }
        ADD_FAILURE() << "Missing captured_rows counter";
        return -1;
    }

    TFailedMessage MakeFailure(const char* messageId = "original-id")
    {
        auto schema = StreamSpecs_->GetSchema(TStreamSpecId(1));
        TMessageBuilder builder(TStreamId("source"), schema);
        builder.SetMessageId(TMessageId(messageId));
        builder.SetSystemTimestamp(TSystemTimestamp(11));
        builder.SetAlignmentTimestamp(TSystemTimestamp(11));
        builder.SetEventTimestamp(TSystemTimestamp(7));
        builder.Payload().Set(std::string("original-payload"), 0);
        return {
            New<TInputMessage>(builder.Finish(), MakeKey("queue-identity", ui64(7))),
            TError("Invalid input"),
        };
    }

    TFailedMessage MakeFailureWithUnregisteredSchema()
    {
        auto failure = MakeFailure();
        auto message = New<TInputMessage>(TMessage(*failure.Message), failure.Message->Key);
        message->PayloadSchema = New<TTableSchema>(*message->PayloadSchema);
        failure.Message = message;
        return failure;
    }
};

TEST_W(TFailedMessagesStoreTest, PreservesOriginalStreamSpecIdPayloadSourceKeyAndFirstCapture)
{
    EXPECT_EQ(StreamSpecs_->GetLastSpecId(TStreamId("source")), TStreamSpecId(2));
    auto failure = MakeFailure();
    auto duplicate = failure;
    duplicate.Reason = TError("Second capture must not replace the first");
    auto transaction = CreateRetryableTransaction();
    EXPECT_CALL(*WriteThrottler_, Throttle(1))
        .WillOnce(Return(OKFuture));
    Table_->Register(TComputationId("computation"), PartitionId_, BatchTimestamp_, {failure, duplicate});
    Table_->Sync(transaction);

    auto attempt = New<StrictMock<TMockTransaction>>();
    attempt->StartTimestamp = NTransactionClient::TTimestamp(100);
    EXPECT_CALL(*attempt, LookupRows("//pipeline/failed_messages", _, _, _))
        .WillOnce([] (const auto&, const auto&, const auto& keys, const auto& options) {
            EXPECT_EQ(keys.Size(), 1u);
            EXPECT_TRUE(options.KeepMissingRows);
            EXPECT_EQ(options.Timestamp, NTransactionClient::TTimestamp(100));
            return MakeFuture(TUnversionedLookupRowsResult{
                .Rowset = CreateRowset(New<TTableSchema>(), MakeSharedRange(std::vector<TUnversionedRow>{TUnversionedRow{}})),
            });
        });
    EXPECT_CALL(*attempt, ModifyRows("//pipeline/failed_messages", _, _, _))
        .WillOnce([&] (const auto&, const auto& names, const auto& modifications, const auto&) {
            ASSERT_EQ(modifications.Size(), 1u);
            const auto row = std::get<NRowModifications::TWriteRow>(modifications[0]).Row;
            auto cell = [&] (const char* name) {
                const auto id = names->GetIdOrThrow(name);
                for (const auto& value : row) {
                    if (value.Id == id) {
                        return value;
                    }
                }
                YT_ABORT();
            };
            EXPECT_EQ(FromUnversionedValue<std::string>(cell("message_id")), "original-id");
            EXPECT_EQ(FromUnversionedValue<ui64>(cell("event_timestamp")), 7u);
            EXPECT_EQ(FromUnversionedValue<ui64>(cell("failed_at")), 123'000u);
            EXPECT_EQ(FromUnversionedValue<ui64>(cell("replay_attempts")), 0u);
            EXPECT_EQ(FromUnversionedValue<std::string>(cell("payload")), ToProto<TProtobufString>(failure.Message->Payload));
            EXPECT_EQ(cell("key").AsStringBuf(), ConvertToYsonString(failure.Message->Key.Underlying()).AsStringBuf());
            EXPECT_EQ(FromUnversionedValue<i64>(cell("stream_spec_id")), 1);
            auto diagnostic = ConvertToNode(NYson::TYsonString(cell("diagnostic").AsStringBuf()))->AsMap();
            EXPECT_EQ(diagnostic->GetChildValueOrThrow<ui64>("system_timestamp"), 11u);
            EXPECT_EQ(diagnostic->GetChildValueOrThrow<std::string>("worker_id"), "capture-worker:9012");
            EXPECT_EQ(diagnostic->GetChildValueOrThrow<std::string>("flow_core_target"), "capture-core-target");
            EXPECT_EQ(diagnostic->GetChildValueOrThrow<TError>("error").GetMessage(), "Invalid input");
        });
    EXPECT_EQ(CollectCapturedRows(), 1);
    transaction->DoAttempt(attempt);
    EXPECT_EQ(CollectCapturedRows(), 0);
}

TEST_W(TFailedMessagesStoreTest, SourceCaptureDoesNotRequireRegisteredSchema)
{
    CreateStore(/*source*/ true);
    auto failure = MakeFailureWithUnregisteredSchema();

    EXPECT_CALL(*WriteThrottler_, Throttle(1))
        .WillOnce(Return(OKFuture));
    auto transaction = CreateRetryableTransaction();
    Table_->Register(TComputationId("source"), PartitionId_, BatchTimestamp_, {failure});
    Table_->Sync(transaction);

    auto attempt = New<StrictMock<TMockTransaction>>();
    attempt->StartTimestamp = NTransactionClient::TTimestamp(100);
    EXPECT_CALL(*attempt, LookupRows("//pipeline/failed_messages", _, _, _))
        .WillOnce(Return(MakeFuture(TUnversionedLookupRowsResult{
            .Rowset = CreateRowset(New<TTableSchema>(), MakeSharedRange(std::vector<TUnversionedRow>{TUnversionedRow{}})),
        })));
    EXPECT_CALL(*attempt, ModifyRows("//pipeline/failed_messages", _, _, _))
        .WillOnce([&] (const auto&, const auto& names, const auto& modifications, const auto&) {
            ASSERT_EQ(modifications.Size(), 1u);
            const auto row = std::get<NRowModifications::TWriteRow>(modifications[0]).Row;
            const auto schemaId = names->GetIdOrThrow("stream_spec_id");
            const auto payloadId = names->GetIdOrThrow("payload");
            bool foundSchema = false;
            bool foundPayload = false;
            for (const auto& value : row) {
                if (value.Id == schemaId) {
                    EXPECT_EQ(value.Type, EValueType::Null);
                    foundSchema = true;
                }

                if (value.Id == payloadId) {
                    EXPECT_EQ(value.AsStringBuf(), ToProto<TProtobufString>(failure.Message->Payload));
                    foundPayload = true;
                }
            }

            EXPECT_TRUE(foundSchema);
            EXPECT_TRUE(foundPayload);
        });
    transaction->DoAttempt(attempt);
}

TEST_W(TFailedMessagesStoreTest, TransformCaptureRejectsUnregisteredSchema)
{
    auto failure = MakeFailureWithUnregisteredSchema();
    EXPECT_THROW_WITH_SUBSTRING(
        Table_->Prepare(PartitionId_, BatchTimestamp_, {failure}),
        "Unregistered pointer to schema");
}

TEST_W(TFailedMessagesStoreTest, RereadsEveryAttemptAndNeverOverwritesAnExistingFailure)
{
    EXPECT_CALL(*WriteThrottler_, Throttle(1))
        .Times(2)
        .WillRepeatedly(Return(OKFuture));
    auto transaction = CreateRetryableTransaction();
    Table_->Register(TComputationId("computation"), PartitionId_, BatchTimestamp_, {MakeFailure()});
    Table_->Sync(transaction);
    auto attempt = New<StrictMock<TMockTransaction>>();
    attempt->StartTimestamp = NTransactionClient::TTimestamp(100);
    bool exists = false;
    auto rowBuffer = New<TRowBuffer>();
    TUnversionedRowBuilder builder;
    builder.AddValue(MakeUnversionedStringValue("computation", 0));
    const TUnversionedRow presentRow = rowBuffer->CaptureRow(builder.GetRow());
    EXPECT_CALL(*attempt, LookupRows("//pipeline/failed_messages", _, _, _))
        .Times(3)
        .WillRepeatedly([&] (const auto&, const auto&, const auto&, const auto&) {
            return MakeFuture(TUnversionedLookupRowsResult{
                .Rowset = CreateRowset(New<TTableSchema>(), MakeSharedRange(std::vector<TUnversionedRow>{exists ? presentRow : TUnversionedRow{}}, rowBuffer)),
            });
        });
    EXPECT_CALL(*attempt, ModifyRows("//pipeline/failed_messages", _, _, _)).Times(1);
    transaction->DoAttempt(attempt);
    exists = true;
    transaction->DoAttempt(attempt);

    auto repeatedFailure = MakeFailure();
    repeatedFailure.Reason = TError("Repeated failure");
    auto repeatedCapture = CreateRetryableTransaction();
    Table_->Register(TComputationId("computation"), PartitionId_, TSystemTimestamp(124), {repeatedFailure});
    Table_->Sync(repeatedCapture);
    repeatedCapture->DoAttempt(attempt);

    EXPECT_EQ(CollectCapturedRows(), 2);
}

TEST_W(TFailedMessagesStoreTest, EmptyWriteDoesNotIncrementCaptureCount)
{
    auto transaction = CreateRetryableTransaction();
    Table_->Register(TComputationId("computation"), PartitionId_, BatchTimestamp_, {});
    Table_->Sync(transaction);

    EXPECT_TRUE(transaction->IsEmpty());
    EXPECT_EQ(CollectCapturedRows(), 0);
}

TEST_W(TFailedMessagesStoreTest, FailedLookupDoesNotRepeatCaptureCount)
{
    auto transaction = CreateRetryableTransaction();
    EXPECT_CALL(*WriteThrottler_, Throttle(1))
        .WillOnce(Return(OKFuture));
    Table_->Register(TComputationId("computation"), PartitionId_, BatchTimestamp_, {MakeFailure()});
    Table_->Sync(transaction);
    auto attempt = New<StrictMock<TMockTransaction>>();
    attempt->StartTimestamp = NTransactionClient::TTimestamp(100);
    EXPECT_CALL(*attempt, LookupRows("//pipeline/failed_messages", _, _, _))
        .WillOnce(Return(MakeFuture<TUnversionedLookupRowsResult>(TError("Lookup failed"))))
        .WillOnce(Return(MakeFuture(TUnversionedLookupRowsResult{
            .Rowset = CreateRowset(New<TTableSchema>(), MakeSharedRange(std::vector<TUnversionedRow>{TUnversionedRow{}})),
        })));
    EXPECT_THROW(transaction->DoAttempt(attempt), TErrorException);
    EXPECT_EQ(CollectCapturedRows(), 1);

    EXPECT_CALL(*attempt, ModifyRows("//pipeline/failed_messages", _, _, _)).Times(1);
    transaction->DoAttempt(attempt);
    EXPECT_EQ(CollectCapturedRows(), 0);
}

TEST_W(TFailedMessagesStoreTest, AcquiresQuotaInSingleMessagePortions)
{
    auto transaction = CreateRetryableTransaction();
    EXPECT_CALL(*WriteThrottler_, Throttle(1))
        .Times(3)
        .WillRepeatedly(Return(OKFuture));
    Table_->Register(TComputationId("computation"), PartitionId_, BatchTimestamp_, {MakeFailure("first"), MakeFailure("second"), MakeFailure("third")});
    Table_->Sync(transaction);
    EXPECT_FALSE(transaction->IsEmpty());
}

TEST_W(TFailedMessagesStoreTest, WaitsForQuotaBeforePreparingWrites)
{
    auto queue = New<NConcurrency::TActionQueue>("WriteQuotaTest");
    auto transaction = CreateRetryableTransaction();
    auto requested = NewPromise<void>();
    auto granted = NewPromise<void>();
    Table_->Register(TComputationId("computation"), PartitionId_, BatchTimestamp_, {MakeFailure()});
    EXPECT_TRUE(transaction->IsEmpty());
    EXPECT_CALL(*WriteThrottler_, Throttle(1))
        .WillOnce([&] (i64) {
            requested.Set();
            return granted.ToFuture();
        });
    auto futureSync = BIND([this, transaction] {
        Table_->Sync(transaction);
    }).AsyncVia(queue->GetInvoker())
        .Run();
    NConcurrency::WaitFor(requested.ToFuture())
        .ThrowOnError();
    NConcurrency::WaitFor(BIND([] {
    }).AsyncVia(queue->GetInvoker())
            .Run())
        .ThrowOnError();
    EXPECT_FALSE(futureSync.IsSet());
    EXPECT_TRUE(transaction->IsEmpty());
    granted.Set();
    NConcurrency::WaitFor(futureSync)
        .ThrowOnError();
    EXPECT_FALSE(transaction->IsEmpty());
    auto nextTransaction = CreateRetryableTransaction();
    Table_->Sync(nextTransaction);
    EXPECT_TRUE(nextTransaction->IsEmpty());
    queue->Shutdown();
}

TEST_W(TFailedMessagesStoreTest, EmptyCaptureDoesNotRequestQuota)
{
    auto transaction = CreateRetryableTransaction();
    Table_->Register(TComputationId("computation"), PartitionId_, BatchTimestamp_, {});
    Table_->Sync(transaction);
    EXPECT_TRUE(transaction->IsEmpty());
}

TEST_W(TFailedMessagesStoreTest, RetriesQuotaWithoutReacquiringGrantedPrefix)
{
    auto transaction = CreateRetryableTransaction();
    EXPECT_CALL(*WriteThrottler_, Throttle(1))
        .WillOnce(Return(OKFuture))
        .WillOnce(Return(MakeFuture<void>(TError("Controller channel is not available"))))
        .WillOnce([&] (i64) {
            EXPECT_EQ(StatusProfiler_->GetStatus().Errors.size(), 1u);
            EXPECT_TRUE(transaction->IsEmpty());
            return OKFuture;
        })
        .WillOnce(Return(OKFuture));
    Table_->Register(TComputationId("computation"), PartitionId_, BatchTimestamp_, {MakeFailure("first"), MakeFailure("second"), MakeFailure("third")});
    Table_->Sync(transaction);
    EXPECT_FALSE(transaction->IsEmpty());
    EXPECT_TRUE(StatusProfiler_->GetStatus().Errors.empty());
}

TEST_W(TFailedMessagesStoreTest, ThrottlingCancellationDoesNotPrepareWrites)
{
    auto transaction = CreateRetryableTransaction();
    EXPECT_CALL(*WriteThrottler_, Throttle(1))
        .WillOnce(Return(MakeFuture<void>(TError(NYT::EErrorCode::Canceled, "Capture throttler canceled"))));
    Table_->Register(TComputationId("computation"), PartitionId_, BatchTimestamp_, {MakeFailure()});
    EXPECT_THROW_WITH_SUBSTRING(
        Table_->Sync(transaction),
        "Capture throttler canceled");
    EXPECT_TRUE(transaction->IsEmpty());
}

} // namespace
} // namespace NYT::NFlow::NTables
