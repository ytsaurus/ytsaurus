#include <yt/yql/providers/ytflow/gateway/yql_ytflow_result_reader.h>

#include <yt/yql/providers/ytflow/provider/yql_ytflow_utils.h>

#include <yt/yt/client/api/rowset.h>
#include <yt/yt/client/table_client/name_table.h>
#include <yt/yt/client/table_client/schema.h>
#include <yt/yt/client/unittests/mock/client.h>

#include <yt/yt/core/actions/invoker_util.h>

#include <yql/essentials/minikql/mkql_node_serialization.h>
#include <yql/essentials/minikql/mkql_type_builder.h>

#include <library/cpp/testing/gtest/gtest.h>
#include <library/cpp/yson/node/node_io.h>


namespace NYql::NYtflow {

namespace {

using namespace NYT;
using namespace NYT::NApi;
using namespace NYT::NTableClient;
using namespace NKikimr::NMiniKQL;

using ::testing::_;
using ::testing::Return;

class TResultReaderTest
    : public ::testing::Test
{
protected:
    NYT::TIntrusivePtr<::testing::StrictMock<TMockClient>> Client = New<::testing::StrictMock<TMockClient>>();
    TCancelableContextPtr Context = New<TCancelableContext>();

    void TearDown() override
    {
        Context->Cancel(TError(NYT::EErrorCode::Canceled, "test finished"));
    }

    TResultReadDescriptor Descriptor(TString name, ui64 resultRowsLimit, bool truncateOnRowLimit = false)
    {
        TScopedAlloc alloc(__LOCATION__);
        TTypeEnvironment env(alloc);
        TTypeBuilder builder(env);
        auto* type = builder.NewStructType({{"value", builder.NewDataType(NUdf::EDataSlot::Int64)}});
        return {
            .OutputName = name,
            .Path = "//" + name,
            .ItemType = SerializeNode(type, env),
            .ResultReadMaxRowCount = 1024,
            .ResultReadMaxDataWeight = 4 * 1024 * 1024,
            .ResultRowsLimit = resultRowsLimit,
            .TruncateOnRowLimit = truncateOnRowLimit,
            .RpcTimeout = TDuration::Seconds(10),
            .PollInterval = TDuration::MilliSeconds(100),
        };
    }

    void Metadata(TString name, int tablets = 1)
    {
        EXPECT_CALL(*Client, GetNode("//" + name + "/@", _))
            .WillOnce([tablets] (const auto&, const auto& options) {
                EXPECT_EQ(options.Timeout, TDuration::Seconds(10));
                return MakeFuture(NYT::NYson::TYsonString(
                    "{schema=[{name=value;type_v3=int64;}];tablet_count=" + ToString(tablets) + ";}"));
            });
    }

    TPullQueueResult Batch(i64 offset, const TVector<i64>& values)
    {
        auto names = New<TNameTable>();
        names->RegisterName("$tablet_index");
        names->RegisterName("value");
        std::vector<TUnversionedOwningRow> rows;
        for (auto value : values) {
            rows.emplace_back(std::initializer_list<TUnversionedValue>{
                MakeUnversionedInt64Value(value, 1),
                MakeUnversionedInt64Value(0, 0)});
        }
        auto captured = CaptureRows<TResultReaderTest>(NYT::TRange<TUnversionedOwningRow>(rows)).first;
        return {NQueueClient::CreateQueueRowset(CreateRowset(names, captured), offset)};
    }

    auto Read(TVector<TResultReadDescriptor> descriptors)
    {
        return ReadResultOutputs(std::move(descriptors), Client, GetSyncInvoker(), Context);
    }
};

TEST_F(TResultReaderTest, ShortBatchesUseFinishOffsetsAndExactLimit)
{
    ::testing::InSequence sequence;
    Metadata("out");
    EXPECT_CALL(*Client, PullQueue(_, /*offset*/ 0, /*partitionIndex*/ 0, _, _))
        .WillOnce([&] (const auto&, auto, auto, const auto& batch, const auto& options) {
            EXPECT_EQ(options.Timeout, TDuration::Seconds(10));
            EXPECT_EQ(batch.MaxRowCount, 3);
            return MakeFuture(Batch(/*offset*/ 10, {1}));
        });

    EXPECT_CALL(*Client, PullQueue(_, /*offset*/ 11, /*partitionIndex*/ 0, _, _))
        .WillOnce(Return(MakeFuture(Batch(/*offset*/ 20, {2}))));

    EXPECT_CALL(*Client, PullQueue(_, /*offset*/ 21, /*partitionIndex*/ 0, _, _))
        .WillOnce([&] (const auto&, auto, auto, const auto& batch, const auto&) {
            EXPECT_EQ(batch.MaxRowCount, 1);
            return MakeFuture(Batch(/*offset*/ 21, {3}));
        });

    auto result = Read({Descriptor("out", /*resultRowsLimit*/ 3, /*truncateOnRowLimit*/ true)})
        .BlockingGet().ValueOrThrow();
    EXPECT_TRUE(result.Outputs.at("out").Truncated);
    EXPECT_EQ(NodeFromYsonString(result.Outputs.at("out").Data), NodeFromYsonString("[[\"1\"];[\"2\"];[\"3\"]]"));
}

TEST_F(TResultReaderTest, EmptyBatchIsRetried)
{
    Metadata("out");
    EXPECT_CALL(*Client, PullQueue(_, /*offset*/ 0, /*partitionIndex*/ 0, _, _))
        .WillOnce(Return(MakeFuture(Batch(/*offset*/ 0, {}))))
        .WillOnce(Return(MakeFuture(Batch(/*offset*/ 0, {42}))));

    auto result = Read({Descriptor("out", /*resultRowsLimit*/ 1)}).BlockingGet().ValueOrThrow();
    EXPECT_FALSE(result.Outputs.at("out").Truncated);
    EXPECT_EQ(NodeFromYsonString(result.Outputs.at("out").Data), NodeFromYsonString("[[\"42\"]]"));
}

TEST_F(TResultReaderTest, RejectsQueueWithoutTablets)
{
    Metadata("out", /*tablets*/ 0);
    EXPECT_CALL(*Client, PullQueue(_, _, _, _, _)).Times(0);

    const auto result = Read({Descriptor("out", /*resultRowsLimit*/ 1)}).BlockingGet();
    ASSERT_FALSE(result.IsOK());
    EXPECT_THAT(ToString(result), ::testing::HasSubstr("Result queue //out must have exactly one tablet, got 0"));
}

TEST_F(TResultReaderTest, RejectsQueueWithMultipleTablets)
{
    Metadata("out", /*tablets*/ 2);
    EXPECT_CALL(*Client, PullQueue(_, _, _, _, _)).Times(0);

    const auto result = Read({Descriptor("out", /*resultRowsLimit*/ 1)}).BlockingGet();
    ASSERT_FALSE(result.IsOK());
    EXPECT_THAT(ToString(result), ::testing::HasSubstr("Result queue //out must have exactly one tablet, got 2"));
}

TEST_F(TResultReaderTest, ZeroLimitDoesNotIssueRpc)
{
    auto result = Read({
        Descriptor("take_zero", /*resultRowsLimit*/ 0),
        Descriptor("cap_zero", /*resultRowsLimit*/ 0, /*truncateOnRowLimit*/ true),
    }).BlockingGet().ValueOrThrow();

    EXPECT_FALSE(result.Outputs.at("take_zero").Truncated);
    EXPECT_TRUE(result.Outputs.at("cap_zero").Truncated);
    EXPECT_EQ(result.Outputs.at("cap_zero").Data, "[]");
}

TEST_F(TResultReaderTest, OutputsReadIndependentlyWithOwnLimits)
{
    Metadata("first");
    Metadata("second");
    auto first = NewPromise<TPullQueueResult>();
    auto second = NewPromise<TPullQueueResult>();

    EXPECT_CALL(*Client, PullQueue(_, /*offset*/ 0, /*partitionIndex*/ 0, _, _))
        .Times(2)
        .WillRepeatedly([&] (const auto& path, auto, auto, const auto& batch, const auto&) {
            if (path.GetPath() == "//first") {
                EXPECT_EQ(batch.MaxRowCount, 1);
                return first.ToFuture();
            }
            EXPECT_EQ(batch.MaxRowCount, 3);
            return second.ToFuture();
        });

    auto future = Read({
        Descriptor("first", /*resultRowsLimit*/ 1),
        Descriptor("second", /*resultRowsLimit*/ 3, /*truncateOnRowLimit*/ true),
    });

    second.Set(Batch(/*offset*/ 0, {2, 3, 4}));
    EXPECT_FALSE(future.IsSet());

    first.Set(Batch(/*offset*/ 0, {1}));
    auto result = future.GetOrCrash().ValueOrThrow();
    EXPECT_FALSE(result.Outputs.at("first").Truncated);
    EXPECT_TRUE(result.Outputs.at("second").Truncated);
}

TEST_F(TResultReaderTest, CancellationInterruptsEmptyPolling)
{
    Metadata("out");
    auto called = NewPromise<void>();
    EXPECT_CALL(*Client, PullQueue(_, _, _, _, _)).WillRepeatedly([&] (const auto&, auto, auto, const auto&, const auto&) {
        called.TrySet();
        return MakeFuture(Batch(/*offset*/ 0, {}));
    });

    auto future = Read({Descriptor("out", /*resultRowsLimit*/ 3, /*truncateOnRowLimit*/ true)});
    called.ToFuture().BlockingGet().ThrowOnError();
    Context->Cancel(TError(NYT::EErrorCode::Canceled, "stop"));
    EXPECT_FALSE(future.BlockingGet().IsOK());
}

TEST_F(TResultReaderTest, CancellationInterruptsRpc)
{
    Metadata("out");
    auto pending = NewPromise<TPullQueueResult>();
    EXPECT_CALL(*Client, PullQueue(_, _, _, _, _)).WillOnce(Return(pending.ToFuture()));

    auto future = Read({Descriptor("out", /*resultRowsLimit*/ 3, /*truncateOnRowLimit*/ true)});
    Context->Cancel(TError(NYT::EErrorCode::Canceled, "stop"));
    EXPECT_FALSE(future.BlockingGet().IsOK());
}

TEST_F(TResultReaderTest, BatchesAreBoundedWithoutAnExtraDetectionRow)
{
    auto descriptor = Descriptor("out", /*resultRowsLimit*/ 3, /*truncateOnRowLimit*/ true);
    descriptor.ResultReadMaxRowCount = 2;
    descriptor.ResultReadMaxDataWeight = 512;
    descriptor.PollInterval = TDuration::MilliSeconds(1);

    ::testing::InSequence sequence;
    Metadata("out");

    EXPECT_CALL(*Client, PullQueue(_, /*offset*/ 0, /*partitionIndex*/ 0, _, _))
        .WillOnce([&] (const auto&, auto, auto, const auto& batch, const auto&) {
            EXPECT_EQ(batch.MaxRowCount, 2);
            EXPECT_EQ(batch.MaxDataWeight, 512);
            return MakeFuture(Batch(/*offset*/ 0, {1, 2}));
        });

    EXPECT_CALL(*Client, PullQueue(_, /*offset*/ 2, /*partitionIndex*/ 0, _, _))
        .WillOnce([&] (const auto&, auto, auto, const auto& batch, const auto&) {
            EXPECT_EQ(batch.MaxRowCount, 1);
            EXPECT_EQ(batch.MaxDataWeight, 512);
            return MakeFuture(Batch(/*offset*/ 2, {3}));
        });

    auto result = Read({descriptor}).BlockingGet().ValueOrThrow();
    EXPECT_EQ(NodeFromYsonString(result.Outputs.at("out").Data).AsList().size(), 3);
    EXPECT_TRUE(result.Outputs.at("out").Truncated);
}

TEST_F(TResultReaderTest, FailureCancelsAndDrainsSiblingRpc)
{
    Metadata("first");
    Metadata("second");
    auto pending = NewPromise<TPullQueueResult>();
    auto failed = NewPromise<TPullQueueResult>();

    EXPECT_CALL(*Client, PullQueue(_, _, _, _, _)).Times(2).WillRepeatedly([&] (const auto& path, auto, auto, const auto&, const auto&) {
        return path.GetPath() == "//first"
            ? pending.ToFuture().ToUncancelable()
            : failed.ToFuture();
    });

    auto future = Read({Descriptor("first", /*resultRowsLimit*/ 1), Descriptor("second", /*resultRowsLimit*/ 1)});
    failed.Set(TError("read failed"));
    EXPECT_FALSE(future.IsSet());

    pending.Set(Batch(/*offset*/ 0, {1}));
    EXPECT_FALSE(future.BlockingGet().IsOK());
    EXPECT_TRUE(Context->IsCanceled());
}

TEST_F(TResultReaderTest, CodecNormalizesColumnIdsSchemaOrderAndComplexValuesAcrossBatches)
{
    auto descriptor = Descriptor("out", /*resultRowsLimit*/ 2);
    descriptor.PollInterval = TDuration::MilliSeconds(1);
    {
        TScopedAlloc alloc(__LOCATION__);
        TTypeEnvironment env(alloc);
        TTypeBuilder builder(env);
        auto* type = builder.NewStructType({
            {"a", builder.NewDataType(NUdf::EDataSlot::Int64)},
            {"b", builder.NewOptionalType(builder.NewDataType(NUdf::EDataSlot::String))},
            {"c", builder.NewListType(builder.NewDataType(NUdf::EDataSlot::Int64))}
        });
        descriptor.ItemType = SerializeNode(type, env);
    }

    ::testing::InSequence sequence;
    EXPECT_CALL(*Client, GetNode("//out/@", _)).WillOnce(Return(MakeFuture(NYT::NYson::TYsonString(TString(
        "{tablet_count=1;schema=["
        "{name=c;type_v3={type_name=list;item=int64;};};"
        "{name=a;type_v3=int64;};"
        "{name=b;type=string;};]}")))));

    auto names = New<TNameTable>();
    names->RegisterName("$tablet_index");
    names->RegisterName("b");
    names->RegisterName("a");
    names->RegisterName("c");

    TVector<TUnversionedOwningRow> rows;
    rows.emplace_back(std::initializer_list<TUnversionedValue>{
        MakeUnversionedCompositeValue("[7;8]", /*id*/ 3),
        MakeUnversionedInt64Value(999, /*id*/ 0),
        MakeUnversionedStringValue("hello", /*id*/ 1),
        MakeUnversionedInt64Value(42, /*id*/ 2)});
    rows.emplace_back(std::initializer_list<TUnversionedValue>{
        MakeUnversionedInt64Value(-5, /*id*/ 2),
        MakeUnversionedNullValue(/*id*/ 1),
        MakeUnversionedCompositeValue("[]", /*id*/ 3)});

    for (size_t index = 0; index < rows.size(); ++index) {
        auto captured = CaptureRows<TResultReaderTest>(NYT::TRange<TUnversionedOwningRow>(&rows[index], /*size*/ 1)).first;
        auto rowset = NQueueClient::CreateQueueRowset(CreateRowset(names, captured), index);
        EXPECT_CALL(*Client, PullQueue(_, index, /*partitionIndex*/ 0, _, _))
            .WillOnce(Return(MakeFuture(TPullQueueResult{rowset})));
    }
    auto result = Read({descriptor}).BlockingGet().ValueOrThrow();
    EXPECT_EQ(NodeFromYsonString(result.Outputs.at("out").Data),
        NodeFromYsonString("[[\"42\";[\"hello\"];[\"7\";\"8\"]];[\"-5\";#;[]]]"));
}

} // anonymous namespace
} // namespace NYql::NYtflow
