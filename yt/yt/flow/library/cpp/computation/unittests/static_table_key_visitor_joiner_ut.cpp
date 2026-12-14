#include <yt/yt/core/test_framework/framework.h>

#include <yt/yt/flow/library/cpp/common/key.h>
#include <yt/yt/flow/library/cpp/common/payload.h>
#include <yt/yt/flow/library/cpp/common/spec.h>
#include <yt/yt/flow/library/cpp/common/state.h>
#include <yt/yt/flow/library/cpp/common/timestamp_filter.h>

#include <yt/yt/flow/library/cpp/computation/simple_external_state_manager.h>
#include <yt/yt/flow/library/cpp/computation/static_table_key_visitor_joiner.h>

#include <yt/yt/flow/library/cpp/status_profiler/status_profiler.h>

#include <yt/yt/client/cache/cache.h>

#include <yt/yt/client/unittests/mock/client.h>

#include <yt/yt/client/api/table_reader.h>

#include <yt/yt/client/chunk_client/read_limit.h>

#include <yt/yt/client/table_client/comparator.h>
#include <yt/yt/client/table_client/config.h>
#include <yt/yt/client/table_client/key_bound.h>
#include <yt/yt/client/table_client/name_table.h>
#include <yt/yt/client/table_client/row_batch.h>
#include <yt/yt/client/table_client/schema.h>
#include <yt/yt/client/table_client/unversioned_row.h>

#include <yt/yt/core/concurrency/action_queue.h>
#include <yt/yt/core/ytree/convert.h>

#include <deque>
#include <set>

namespace NYT::NFlow {
namespace {

using namespace NConcurrency;
using namespace NTableClient;
using namespace NYTree;

////////////////////////////////////////////////////////////////////////////////

class TStubClientsCache
    : public NClient::NCache::IClientsCache
{
public:
    NApi::IClientPtr GetClient(TStringBuf /*clusterUrl*/) override
    {
        return New<NApi::TMockClient>();
    }
};

////////////////////////////////////////////////////////////////////////////////

TTableSchemaPtr MakeKeySchema()
{
    return New<TTableSchema>(std::vector<TColumnSchema>{
        TColumnSchema("hash", EValueType::Uint64, ESortOrder::Ascending),
        TColumnSchema("key", EValueType::String, ESortOrder::Ascending),
    });
}

TTableSchemaPtr MakePayloadSchema()
{
    return New<TTableSchema>(std::vector<TColumnSchema>{
        TColumnSchema("a", EValueType::Int64),
        TColumnSchema("b", EValueType::String),
    });
}

TKey MakeRowKey(ui64 hash, TStringBuf key)
{
    return MakeKey(hash, key);
}

TPayload MakePayload(const TTableSchemaPtr& schema, i64 a, TStringBuf b)
{
    TPayloadBuilder builder(schema);
    builder.Set<i64>(a, "a");
    builder.Set<TStringBuf>(b, "b");
    return builder.Finish();
}

////////////////////////////////////////////////////////////////////////////////

class TFakeStaticTableKeyVisitorJoiner
    : public TStaticTableKeyVisitorJoiner
{
public:
    using TListedStates = TStaticTableKeyVisitorJoiner::TListedStates;

    TFakeStaticTableKeyVisitorJoiner(
        TExternalStateJoinerContextPtr context,
        TDynamicExternalStateJoinerContextPtr dynamicContext)
        : TStaticTableKeyVisitorJoiner(std::move(context), std::move(dynamicContext))
    { }

    void ScriptListResult(TListedStates result)
    {
        ScriptedResults_.push_back(std::move(result));
    }

    void ScriptListFailure(TError error)
    {
        ScriptedError_ = std::move(error);
    }

    int ListedSize() const
    {
        return std::ssize(Listed_);
    }

    int PendingScriptedResults() const
    {
        return std::ssize(ScriptedResults_);
    }

protected:
    TFuture<TListedStates> DoListStates(TFilter /*filter*/, i64 /*limit*/, std::optional<i64> /*rowIndex*/) override
    {
        if (!ScriptedError_.IsOK()) {
            return MakeFuture<TListedStates>(std::exchange(ScriptedError_, TError()));
        }
        YT_VERIFY(!ScriptedResults_.empty());
        auto result = std::move(ScriptedResults_.front());
        ScriptedResults_.pop_front();
        return MakeFuture(std::move(result));
    }

private:
    std::deque<TListedStates> ScriptedResults_;
    TError ScriptedError_;
};

DEFINE_REFCOUNTED_TYPE(TFakeStaticTableKeyVisitorJoiner);

////////////////////////////////////////////////////////////////////////////////

class TStaticTableKeyVisitorJoinerTest
    : public ::testing::Test
{
protected:
    const TTableSchemaPtr KeySchema_ = MakeKeySchema();
    const TTableSchemaPtr PayloadSchema_ = MakePayloadSchema();
    const TActionQueuePtr Queue_ = New<TActionQueue>("KeyVisitorJoinerTest");

    TExternalStateJoinerContextPtr MakeContext(EUnavailableSourcePolicy policy)
    {
        auto context = New<TExternalStateJoinerContext>();
        context->KeySchema = KeySchema_;
        context->ClientsCache = New<TStubClientsCache>();
        context->SerializedInvoker = Queue_->GetInvoker();
        context->StatusProfiler = CreateSyncStatusProfiler();
        context->PipelinePath = NYPath::TRichYPath("//pipeline");
        context->PipelinePath.SetCluster("test");
        context->Logger = NLogging::TLogger("Test");

        auto spec = New<TExternalStateJoinerSpec>();
        spec->ExternalStateJoinerClassName = "NYT::NFlow::TStaticTableKeyVisitorJoiner";
        spec->JoinOn = New<TStateJoinSpec>();
        spec->Parameters = BuildYsonNodeFluently()
            .BeginMap()
            .Item("path")
            .Value("//table")
            .Item("unavailable_source_policy")
            .Value(FormatEnum(policy))
            .EndMap()
            ->AsMap();
        context->ExternalStateJoinerSpec = std::move(spec);
        return context;
    }

    static TDynamicExternalStateJoinerContextPtr MakeDynamicContext()
    {
        auto dynamicContext = New<TDynamicExternalStateJoinerContext>();
        dynamicContext->DynamicExternalStateJoinerSpec = New<TDynamicExternalStateJoinerSpec>();
        return dynamicContext;
    }

    TIntrusivePtr<TFakeStaticTableKeyVisitorJoiner> MakeJoiner(
        EUnavailableSourcePolicy policy = EUnavailableSourcePolicy::Retry)
    {
        return New<TFakeStaticTableKeyVisitorJoiner>(MakeContext(policy), MakeDynamicContext());
    }

    TFakeStaticTableKeyVisitorJoiner::TListedStates MakeListedStates(
        std::vector<std::tuple<TKey, i64, TStringBuf>> rows)
    {
        TFakeStaticTableKeyVisitorJoiner::TListedStates listed;
        listed.StateSchema = PayloadSchema_;
        for (const auto& [key, a, b] : rows) {
            listed.Keys.push_back(key);
            listed.Payloads.push_back(MakePayload(PayloadSchema_, a, b));
        }
        return listed;
    }

    static const TSimpleExternalState& AsSimpleState(const IStateHolderPtr& holder)
    {
        auto typed = DynamicPointerCast<TStateHolder<TSimpleExternalState>>(holder);
        YT_VERIFY(typed);
        return typed->Get();
    }
};

////////////////////////////////////////////////////////////////////////////////

TEST_F(TStaticTableKeyVisitorJoinerTest, IsVisitorDriven)
{
    auto joiner = MakeJoiner();
    EXPECT_TRUE(joiner->IsVisitorDriven());
}

TEST_F(TStaticTableKeyVisitorJoinerTest, ListPopulatesListed)
{
    auto joiner = MakeJoiner();

    auto k1 = MakeRowKey(1, "a");
    auto k2 = MakeRowKey(1, "b");
    joiner->ScriptListResult(MakeListedStates({{k1, 10, "x"}, {k2, 20, "y"}}));

    auto result = WaitFor(joiner->List(/*filter*/ {}, /*limit*/ 100, /*offsetExclusive*/ std::nullopt))
        .ValueOrThrow();

    EXPECT_EQ(std::ssize(result.Keys), 2);
    EXPECT_EQ(joiner->ListedSize(), 2);
}

// Swept as a weak source, the joiner lists keys that get no visit and would never be consumed.
TEST_F(TStaticTableKeyVisitorJoinerTest, RetainListedDropsUnvisitedRowsOfTheRange)
{
    auto joiner = MakeJoiner();

    auto before = MakeRowKey(1, "a");
    auto lower = MakeRowKey(1, "b");
    auto visited = MakeRowKey(1, "c");
    auto upper = MakeRowKey(1, "d");
    joiner->ScriptListResult(MakeListedStates({
        {before, 10, "a"},
        {lower, 20, "b"},
        {visited, 30, "c"},
        {upper, 40, "d"},
    }));
    WaitFor(joiner->List({}, 100, std::nullopt))
        .ValueOrThrow();

    joiner->RetainListed({.Lower = lower, .Upper = upper}, {visited});
    EXPECT_EQ(joiner->ListedSize(), 3);

    WaitFor(joiner->PreloadKeyStates({before, visited, upper}))
        .ThrowOnError();
    EXPECT_EQ(AsSimpleState(joiner->GetState(before)).GetColumnValue<i64>("a"), 10);
    EXPECT_EQ(AsSimpleState(joiner->GetState(visited)).GetColumnValue<i64>("a"), 30);
    EXPECT_EQ(AsSimpleState(joiner->GetState(upper)).GetColumnValue<i64>("a"), 40);
    EXPECT_EQ(joiner->ListedSize(), 0);
}

TEST_F(TStaticTableKeyVisitorJoinerTest, PreloadPromotesPresentKey)
{
    auto joiner = MakeJoiner();

    auto k1 = MakeRowKey(1, "a");
    joiner->ScriptListResult(MakeListedStates({{k1, 10, "x"}}));
    WaitFor(joiner->List({}, 100, std::nullopt)).ValueOrThrow();

    WaitFor(joiner->PreloadKeyStates({k1})).ThrowOnError();

    auto holder = joiner->GetState(k1);
    EXPECT_FALSE(holder->IsEmpty());
    const auto& state = AsSimpleState(holder);
    EXPECT_EQ(state.GetColumnValue<i64>("a"), 10);
    EXPECT_EQ(state.GetColumnValue<std::string>("b"), "x");
}

TEST_F(TStaticTableKeyVisitorJoinerTest, ConsumeDropsListedRowKeepsReadAhead)
{
    auto joiner = MakeJoiner();

    auto consumed = MakeRowKey(1, "a");
    auto readAhead = MakeRowKey(1, "b");
    joiner->ScriptListResult(MakeListedStates({{consumed, 10, "x"}, {readAhead, 20, "y"}}));
    WaitFor(joiner->List({}, 100, std::nullopt)).ValueOrThrow();
    EXPECT_EQ(joiner->ListedSize(), 2);

    WaitFor(joiner->PreloadKeyStates({consumed})).ThrowOnError();
    EXPECT_EQ(joiner->ListedSize(), 1);

    joiner->Reset();

    EXPECT_EQ(joiner->ListedSize(), 1);

    WaitFor(joiner->PreloadKeyStates({readAhead})).ThrowOnError();
    EXPECT_FALSE(joiner->GetState(readAhead)->IsEmpty());
    EXPECT_EQ(AsSimpleState(joiner->GetState(readAhead)).GetColumnValue<i64>("a"), 20);
}

TEST_F(TStaticTableKeyVisitorJoinerTest, FailedListPropagatesUnderRetryPolicy)
{
    auto joiner = MakeJoiner(EUnavailableSourcePolicy::Retry);

    joiner->ScriptListFailure(TError("source cluster gone"));

    auto result = WaitFor(joiner->List({}, 100, std::nullopt));
    EXPECT_FALSE(result.IsOK());
}

TEST_F(TStaticTableKeyVisitorJoinerTest, FailedListSwallowedWhenMarkUnreadable)
{
    auto joiner = MakeJoiner(EUnavailableSourcePolicy::MarkUnreadable);

    auto unreadable = MakeRowKey(1, "a");
    joiner->ScriptListFailure(TError("source cluster gone"));

    auto result = WaitFor(joiner->List({}, 100, std::nullopt)).ValueOrThrow();
    EXPECT_TRUE(result.Keys.empty());
    EXPECT_FALSE(result.OffsetExclusive);

    WaitFor(joiner->PreloadKeyStates({unreadable})).ThrowOnError();
    EXPECT_EQ(joiner->GetState(unreadable), nullptr);
}

TEST_F(TStaticTableKeyVisitorJoinerTest, ListedRangeAbsentKeyIsEmptyNotUnreadable)
{
    auto joiner = MakeJoiner(EUnavailableSourcePolicy::MarkUnreadable);

    auto present = MakeRowKey(1, "a");
    auto absent = MakeRowKey(1, "z");
    joiner->ScriptListResult(MakeListedStates({{present, 10, "x"}}));
    WaitFor(joiner->List({}, 100, std::nullopt)).ValueOrThrow();

    WaitFor(joiner->PreloadKeyStates({present, absent})).ThrowOnError();

    EXPECT_NE(joiner->GetState(present), nullptr);
    EXPECT_FALSE(joiner->GetState(present)->IsEmpty());
    EXPECT_NE(joiner->GetState(absent), nullptr);
    EXPECT_TRUE(joiner->GetState(absent)->IsEmpty());
}

TEST_F(TStaticTableKeyVisitorJoinerTest, ResetKeepsKeyRelistedByNewerPass)
{
    auto joiner = MakeJoiner();

    auto k = MakeRowKey(1, "a");
    joiner->ScriptListResult(MakeListedStates({{k, 10, "v1"}}));
    WaitFor(joiner->List({}, 100, std::nullopt)).ValueOrThrow();
    WaitFor(joiner->PreloadKeyStates({k})).ThrowOnError();

    joiner->ScriptListResult(MakeListedStates({{k, 20, "v2"}}));
    WaitFor(joiner->List({}, 100, std::nullopt)).ValueOrThrow();

    joiner->Reset();

    EXPECT_EQ(joiner->ListedSize(), 1);
    WaitFor(joiner->PreloadKeyStates({k})).ThrowOnError();
    auto holder = joiner->GetState(k);
    EXPECT_FALSE(holder->IsEmpty());
    EXPECT_EQ(AsSimpleState(holder).GetColumnValue<i64>("a"), 20);
    EXPECT_EQ(AsSimpleState(holder).GetColumnValue<std::string>("b"), "v2");
}

TEST_F(TStaticTableKeyVisitorJoinerTest, GetStateThrowsForNonPreloadedKey)
{
    auto joiner = MakeJoiner();

    auto k = MakeRowKey(1, "a");
    joiner->ScriptListResult(MakeListedStates({{k, 10, "x"}}));
    WaitFor(joiner->List({}, 100, std::nullopt)).ValueOrThrow();

    auto other = MakeRowKey(2, "b");
    EXPECT_THROW(joiner->GetState(other), std::exception);
}

TEST_F(TStaticTableKeyVisitorJoinerTest, BackoffFailsFastWithoutTouchingSource)
{
    auto joiner = MakeJoiner(EUnavailableSourcePolicy::Retry);

    joiner->ScriptListFailure(TError("source cluster gone"));
    EXPECT_FALSE(WaitFor(joiner->List({}, 100, std::nullopt)).IsOK());

    auto k = MakeRowKey(1, "a");
    joiner->ScriptListResult(MakeListedStates({{k, 10, "x"}}));
    EXPECT_FALSE(WaitFor(joiner->List({}, 100, std::nullopt)).IsOK());
    EXPECT_EQ(joiner->PendingScriptedResults(), 1);
    EXPECT_EQ(joiner->ListedSize(), 0);
}

TEST_F(TStaticTableKeyVisitorJoinerTest, BackoffMarksRangeUnreadableWithoutTouchingSource)
{
    auto joiner = MakeJoiner(EUnavailableSourcePolicy::MarkUnreadable);

    auto key = MakeRowKey(1, "z");
    joiner->ScriptListFailure(TError("source cluster gone"));
    WaitFor(joiner->List({}, 100, std::nullopt)).ValueOrThrow();

    joiner->ScriptListResult(MakeListedStates({}));
    auto result = WaitFor(joiner->List({}, 100, std::nullopt)).ValueOrThrow();
    EXPECT_TRUE(result.Keys.empty());
    EXPECT_EQ(joiner->PendingScriptedResults(), 1);

    WaitFor(joiner->PreloadKeyStates({key})).ThrowOnError();
    EXPECT_EQ(joiner->GetState(key), nullptr);
}

TEST_F(TStaticTableKeyVisitorJoinerTest, CoverageSurvivesResetForLateVisits)
{
    auto joiner = MakeJoiner();

    auto consumed = MakeRowKey(1, "a");
    auto absentLate = MakeRowKey(1, "z");
    joiner->ScriptListResult(MakeListedStates({{consumed, 10, "x"}}));
    WaitFor(joiner->List({}, 100, std::nullopt)).ValueOrThrow();
    WaitFor(joiner->PreloadKeyStates({consumed})).ThrowOnError();

    joiner->Reset();

    WaitFor(joiner->PreloadKeyStates({absentLate})).ThrowOnError();
    EXPECT_NE(joiner->GetState(absentLate), nullptr);
    EXPECT_TRUE(joiner->GetState(absentLate)->IsEmpty());
}

TEST_F(TStaticTableKeyVisitorJoinerTest, FailedRelistRetractsCoverage)
{
    auto joiner = MakeJoiner(EUnavailableSourcePolicy::MarkUnreadable);

    auto key = MakeRowKey(1, "z");
    joiner->ScriptListResult(MakeListedStates({}));
    WaitFor(joiner->List({}, 100, std::nullopt)).ValueOrThrow();

    WaitFor(joiner->PreloadKeyStates({key})).ThrowOnError();
    EXPECT_NE(joiner->GetState(key), nullptr);
    EXPECT_TRUE(joiner->GetState(key)->IsEmpty());

    joiner->Reset();
    joiner->ScriptListFailure(TError("source cluster gone"));
    WaitFor(joiner->List({}, 100, std::nullopt)).ValueOrThrow();

    WaitFor(joiner->PreloadKeyStates({key})).ThrowOnError();
    EXPECT_EQ(joiner->GetState(key), nullptr);
}

TEST_F(TStaticTableKeyVisitorJoinerTest, CapTruncatedListLeavesTailUnreadable)
{
    auto joiner = MakeJoiner(EUnavailableSourcePolicy::MarkUnreadable);

    auto k1 = MakeRowKey(1, "a");
    auto k2 = MakeRowKey(1, "b");
    auto beyond = MakeRowKey(1, "c");
    joiner->ScriptListResult(MakeListedStates({{k1, 10, "x"}, {k2, 20, "y"}}));
    auto page = WaitFor(joiner->List({}, /*limit*/ 2, std::nullopt))
        .ValueOrThrow();

    WaitFor(joiner->PreloadKeyStates({k1, beyond})).ThrowOnError();

    EXPECT_FALSE(joiner->GetState(k1)->IsEmpty());
    EXPECT_EQ(joiner->GetState(beyond), nullptr);

    ASSERT_TRUE(page.OffsetExclusive);
    joiner->ScriptListFailure(TError("source unavailable"));
    auto failedPage = WaitFor(joiner->List({}, 2, page.OffsetExclusive))
        .ValueOrThrow();
    EXPECT_TRUE(failedPage.Keys.empty());
    EXPECT_FALSE(failedPage.OffsetExclusive);
    WaitFor(joiner->PreloadKeyStates({k2}))
        .ThrowOnError();
    EXPECT_EQ(joiner->GetState(k2), nullptr);
}

////////////////////////////////////////////////////////////////////////////////

//! Serves scripted rows through the ITableReader interface, mimicking a real forward reader:
//! rows come in ascending key order starting from the requested lower bound.
class TFakeTableReader
    : public NApi::ITableReader
{
public:
    TFakeTableReader(
        TNameTablePtr nameTable,
        TTableSchemaPtr schema,
        std::vector<TUnversionedOwningRow> rows,
        int leadingEmptyBatches)
        : NameTable_(std::move(nameTable))
        , Schema_(std::move(schema))
        , Rows_(std::move(rows))
        , LeadingEmptyBatches_(leadingEmptyBatches)
    { }

    IUnversionedRowBatchPtr Read(const TRowBatchReadOptions& options) override
    {
        if (LeadingEmptyBatches_ > 0) {
            --LeadingEmptyBatches_;
            return CreateEmptyUnversionedRowBatch();
        }
        if (Position_ >= std::ssize(Rows_)) {
            return nullptr;
        }
        auto count = std::min<i64>(options.MaxRowsPerRead, std::ssize(Rows_) - Position_);
        auto holder = std::make_shared<std::vector<TUnversionedOwningRow>>(
            Rows_.begin() + Position_,
            Rows_.begin() + Position_ + count);
        std::vector<TUnversionedRow> batchRows;
        batchRows.reserve(count);
        for (const auto& row : *holder) {
            batchRows.push_back(row);
        }
        Position_ += count;
        return CreateBatchFromUnversionedRows(MakeSharedRange(std::move(batchRows), std::move(holder)));
    }

    TFuture<void> GetReadyEvent() const override
    {
        return OKFuture;
    }

    const TNameTablePtr& GetNameTable() const override
    {
        return NameTable_;
    }

    i64 GetStartRowIndex() const override
    {
        return 0;
    }

    i64 GetTotalRowCount() const override
    {
        return std::ssize(Rows_);
    }

    NChunkClient::NProto::TDataStatistics GetDataStatistics() const override
    {
        return {};
    }

    NApi::TTableReaderTimingStatistics GetTimingStatistics() const override
    {
        return {};
    }

    const TTableSchemaPtr& GetTableSchema() const override
    {
        return Schema_;
    }

    const std::vector<std::string>& GetOmittedInaccessibleColumns() const override
    {
        static const std::vector<std::string> empty;
        return empty;
    }

private:
    const TNameTablePtr NameTable_;
    const TTableSchemaPtr Schema_;
    const std::vector<TUnversionedOwningRow> Rows_;
    int LeadingEmptyBatches_ = 0;
    i64 Position_ = 0;
};

////////////////////////////////////////////////////////////////////////////////

class TFixedClientsCache
    : public NClient::NCache::IClientsCache
{
public:
    explicit TFixedClientsCache(NApi::IClientPtr client)
        : Client_(std::move(client))
    { }

    NApi::IClientPtr GetClient(TStringBuf /*clusterUrl*/) override
    {
        return Client_;
    }

private:
    const NApi::IClientPtr Client_;
};

////////////////////////////////////////////////////////////////////////////////

//! Exercises the real #DoListStates forward cursor over a fake table reader.
class TStaticTableJoinerCursorTest
    : public ::testing::Test
{
protected:
    const TTableSchemaPtr KeySchema_ = MakeKeySchema();
    const TActionQueuePtr Queue_ = New<TActionQueue>("JoinerCursorTest");
    const TIntrusivePtr<NApi::TMockClient> Mock_ = New<NApi::TMockClient>();

    //! The reader name table deliberately scrambles the column order relative to the schema.
    const TNameTablePtr ReaderNameTable_ = New<TNameTable>();
    const int RowIndexId_ = ReaderNameTable_->RegisterName(RowIndexColumnName);
    const int BId_ = ReaderNameTable_->RegisterName("b");
    const int HashId_ = ReaderNameTable_->RegisterName("hash");
    const int AId_ = ReaderNameTable_->RegisterName("a");
    const int KeyId_ = ReaderNameTable_->RegisterName("key");

    const TTableSchemaPtr TableSchema_ = New<TTableSchema>(std::vector<TColumnSchema>{
        TColumnSchema("hash", EValueType::Uint64, ESortOrder::Ascending),
        TColumnSchema("key", EValueType::String, ESortOrder::Ascending),
        TColumnSchema("a", EValueType::Int64),
        TColumnSchema("b", EValueType::String),
    });

    struct TSourceRow
    {
        TKey Key;
        TUnversionedOwningRow Row;
    };

    std::vector<TSourceRow> SourceRows_;
    TExternalStateTimestampSpecPtr Timestamp_;
    int LeadingEmptyBatches_ = 0;
    std::vector<TKey> ReaderOpens_;
    TTableReaderConfigPtr DynamicTableReaderConfig_;
    std::vector<TTableReaderConfigPtr> ReaderConfigs_;

    void AddSourceRow(ui64 hash, TStringBuf key, i64 a, TStringBuf b)
    {
        TUnversionedOwningRowBuilder builder;
        builder.AddValue(MakeUnversionedInt64Value(std::ssize(SourceRows_), RowIndexId_));
        builder.AddValue(MakeUnversionedStringValue(b, BId_));
        builder.AddValue(MakeUnversionedUint64Value(hash, HashId_));
        builder.AddValue(MakeUnversionedInt64Value(a, AId_));
        builder.AddValue(MakeUnversionedStringValue(key, KeyId_));
        SourceRows_.push_back(TSourceRow{
            .Key = MakeKey(hash, key),
            .Row = builder.FinishRow(),
        });
    }

    TIntrusivePtr<TStaticTableKeyVisitorJoiner> MakeCursorJoiner(
        EUnavailableSourcePolicy policy = EUnavailableSourcePolicy::Retry)
    {
        using ::testing::_;

        EXPECT_CALL(*Mock_, GetNode(_, _))
            .WillRepeatedly([this] (const NYPath::TYPath& path, const NApi::TGetNodeOptions& options) {
                EXPECT_EQ(options.ReadFrom, NApi::EMasterChannelKind::Cache);
                if (path.EndsWith("/@dynamic")) {
                    return MakeFuture(NYson::ConvertToYsonString(false));
                }
                if (path.EndsWith("/@schema")) {
                    return MakeFuture(NYson::ConvertToYsonString(TableSchema_));
                }
                return MakeFuture<NYson::TYsonString>(TError("Unexpected GetNode of %v", path));
            });
        EXPECT_CALL(*Mock_, CreateTableReader(_, _))
            .WillRepeatedly([this] (const NYPath::TRichYPath& path, const NApi::TTableReaderOptions& options) {
                EXPECT_TRUE(options.EnableRowIndex);
                ReaderConfigs_.push_back(options.Config);
                auto lower = MinKey();
                auto ranges = path.GetNewRanges(
                    TComparator(std::vector<ESortOrder>{ESortOrder::Ascending, ESortOrder::Ascending}));
                if (!ranges.empty() && ranges[0].LowerLimit().KeyBound()) {
                    const auto& bound = ranges[0].LowerLimit().KeyBound();
                    lower = TKey(TKey::TUnderlying(KeyBoundToLegacyRow(bound)));
                }
                ReaderOpens_.push_back(lower);
                i64 startRowIndex = 0;
                if (!ranges.empty() && ranges[0].LowerLimit().GetRowIndex()) {
                    startRowIndex = *ranges[0].LowerLimit().GetRowIndex();
                } else {
                    while (startRowIndex < std::ssize(SourceRows_) && SourceRows_[startRowIndex].Key < lower) {
                        ++startRowIndex;
                    }
                }
                std::vector<TUnversionedOwningRow> rows;
                for (i64 index = startRowIndex; index < std::ssize(SourceRows_); ++index) {
                    rows.push_back(SourceRows_[index].Row);
                }
                return MakeFuture<NApi::ITableReaderPtr>(New<TFakeTableReader>(
                    ReaderNameTable_,
                    TableSchema_,
                    std::move(rows),
                    std::exchange(LeadingEmptyBatches_, 0)));
            });

        auto context = New<TExternalStateJoinerContext>();
        context->KeySchema = KeySchema_;
        context->ClientsCache = New<TFixedClientsCache>(Mock_);
        context->SerializedInvoker = Queue_->GetInvoker();
        context->StatusProfiler = CreateSyncStatusProfiler();
        context->PipelinePath = NYPath::TRichYPath("//pipeline");
        context->PipelinePath.SetCluster("test");
        context->Logger = NLogging::TLogger("Test");

        auto spec = New<TExternalStateJoinerSpec>();
        spec->ExternalStateJoinerClassName = "NYT::NFlow::TStaticTableKeyVisitorJoiner";
        spec->JoinOn = New<TStateJoinSpec>();
        spec->Parameters = BuildYsonNodeFluently()
            .BeginMap()
            .Item("path")
            .Value("//table")
            .EndMap()
            ->AsMap();
        spec->Parameters->AddChild("unavailable_source_policy", ConvertToNode(policy));
        spec->Timestamp = Timestamp_;
        context->ExternalStateJoinerSpec = std::move(spec);

        return New<TStaticTableKeyVisitorJoiner>(std::move(context), MakeDynamicContext());
    }

    TDynamicExternalStateJoinerContextPtr MakeDynamicContext() const
    {
        auto dynamicContext = New<TDynamicExternalStateJoinerContext>();
        dynamicContext->DynamicExternalStateJoinerSpec = New<TDynamicExternalStateJoinerSpec>();
        if (DynamicTableReaderConfig_) {
            auto parameters = New<TDynamicStaticTableKeyVisitorJoinerSpec>();
            parameters->TableReaderConfig = DynamicTableReaderConfig_;
            dynamicContext->DynamicExternalStateJoinerSpec->Parameters = ConvertToNode(parameters)->AsMap();
        }
        return dynamicContext;
    }

    static TTableReaderConfigPtr MakeTableReaderConfig(i64 maxBufferSize, i64 windowSize)
    {
        auto config = New<TTableReaderConfig>();
        config->MaxBufferSize = maxBufferSize;
        config->WindowSize = windowSize;
        config->GroupSize = windowSize;
        return config;
    }

    static IExternalStateJoiner::TFilter MakeFilter(std::optional<TKey> lower, std::optional<TKey> upper)
    {
        return {.LowerKey = std::move(lower), .UpperKey = std::move(upper)};
    }
};

////////////////////////////////////////////////////////////////////////////////

TEST_F(TStaticTableJoinerCursorTest, TimeFilterCapsRawRowsAndKeepsFreshPayload)
{
    AddSourceRow(1, "one", -1, "p");
    AddSourceRow(2, "two", 11, "p");
    AddSourceRow(3, "three", 10, "p");
    Timestamp_ = New<TExternalStateTimestampSpec>();
    Timestamp_->Column = "a";
    auto joiner = MakeCursorJoiner();
    auto filter = MakeFilter({}, {});
    filter.TimestampUpperBound = TSystemTimestamp(10);
    auto first = WaitFor(joiner->List(filter, 2, std::nullopt)).ValueOrThrow();
    auto freshKey = MakeKey(2u, "two");
    EXPECT_EQ(first.Keys, (std::vector<TKey>{MakeKey(1u, "one")}));
    EXPECT_EQ(first.LastScannedKey, freshKey);
    ASSERT_TRUE(first.OffsetExclusive);
    auto next = WaitFor(joiner->List(filter, 1, first.OffsetExclusive))
        .ValueOrThrow();
    EXPECT_EQ(next.LastScannedKey, MakeKey(3u, "three"));
    EXPECT_EQ(std::ssize(ReaderOpens_), 1);
    EXPECT_EQ(next.Keys, (std::vector<TKey>{MakeKey(3u, "three")}));
    joiner->RetainListed({.Lower = freshKey, .Upper = MaxKey()}, {freshKey});
    WaitFor(joiner->PreloadKeyStates({freshKey}))
        .ThrowOnError();
    EXPECT_EQ(joiner->GetState(freshKey)->GetTimestamp(), TSystemTimestamp(11));
}

TEST_F(TStaticTableJoinerCursorTest, ResumesInsideKeyGroupAfterReadingAnotherRange)
{
    AddSourceRow(1, "same", 11, "fresh");
    AddSourceRow(1, "same", 10, "old");
    AddSourceRow(2, "next", 5, "old");
    Timestamp_ = New<TExternalStateTimestampSpec>();
    Timestamp_->Column = "a";
    auto joiner = MakeCursorJoiner();
    const auto key = MakeKey(1u, "same");
    auto filter = MakeFilter({}, MakeKey(2u, ""));
    filter.TimestampUpperBound = TSystemTimestamp(10);
    auto first = WaitFor(joiner->List(filter, 1, std::nullopt))
        .ValueOrThrow();
    EXPECT_TRUE(first.Keys.empty());
    EXPECT_EQ(first.LastScannedKey, key);
    ASSERT_TRUE(first.OffsetExclusive);

    WaitFor(joiner->List(MakeFilter(filter.UpperKey, {}), 1, std::nullopt))
        .ValueOrThrow();
    auto second = WaitFor(joiner->List(filter, 1, first.OffsetExclusive))
        .ValueOrThrow();
    EXPECT_EQ(second.Keys, (std::vector{key}));
    ASSERT_TRUE(second.OffsetExclusive);
    EXPECT_NE(first.OffsetExclusive, second.OffsetExclusive);
    auto tail = WaitFor(joiner->List(filter, 1, second.OffsetExclusive))
        .ValueOrThrow();
    EXPECT_TRUE(tail.Keys.empty());
    EXPECT_FALSE(tail.OffsetExclusive);
}

TEST_F(TStaticTableJoinerCursorTest, TimeFilterValidationErrorsAreNotMarkedUnreadable)
{
    auto filter = MakeFilter({}, {});
    filter.TimestampUpperBound = InfinitySystemTimestamp;
    auto joiner = MakeCursorJoiner(EUnavailableSourcePolicy::MarkUnreadable);
    EXPECT_THROW(WaitFor(joiner->List(filter, 10, std::nullopt)).ValueOrThrow(), std::exception);
    Timestamp_ = New<TExternalStateTimestampSpec>();
    for (const auto& column : {"missing", "b"}) {
        Timestamp_->Column = column;
        joiner = MakeCursorJoiner(EUnavailableSourcePolicy::MarkUnreadable);
        EXPECT_THROW(WaitFor(joiner->List(filter, 10, std::nullopt)).ValueOrThrow(), std::exception);
    }
}

TEST_F(TStaticTableJoinerCursorTest, RetainsListedRowAfterTimestampBindingError)
{
    AddSourceRow(1, "one", 0, "data");
    Timestamp_ = New<TExternalStateTimestampSpec>();
    Timestamp_->Column = "b";
    auto joiner = MakeCursorJoiner();
    auto key = MakeKey(1u, "one");
    ASSERT_EQ(WaitFor(joiner->List(MakeFilter({}, {}), 10, std::nullopt)).ValueOrThrow().Keys, (std::vector<TKey>{key}));
    EXPECT_THROW_WITH_SUBSTRING(WaitFor(joiner->PreloadKeyStates({key})).ThrowOnError(), "integer");
    EXPECT_THROW_WITH_SUBSTRING(WaitFor(joiner->PreloadKeyStates({key})).ThrowOnError(), "integer");
}

TEST_F(TStaticTableJoinerCursorTest, ReusesReaderAcrossForwardLists)
{
    for (ui64 i = 1; i <= 10; ++i) {
        AddSourceRow(i, Format("k%v", i), static_cast<i64>(i), "p");
    }
    auto joiner = MakeCursorJoiner();

    auto first = WaitFor(joiner->List(MakeFilter({}, MakeKey(3u, "")), 100, std::nullopt))
        .ValueOrThrow();
    EXPECT_EQ(std::ssize(first.Keys), 2);

    auto second = WaitFor(joiner->List(MakeFilter(MakeKey(3u, ""), MakeKey(6u, "")), 100, std::nullopt))
        .ValueOrThrow();
    EXPECT_EQ(std::ssize(second.Keys), 3);

    EXPECT_EQ(std::ssize(ReaderOpens_), 1);

    WaitFor(joiner->PreloadKeyStates({MakeKey(ui64(5), "k5")})).ThrowOnError();
    EXPECT_FALSE(joiner->GetState(MakeKey(ui64(5), "k5"))->IsEmpty());
}

TEST_F(TStaticTableJoinerCursorTest, CapHitReReadsLastKeyViaReopen)
{
    for (ui64 i = 1; i <= 5; ++i) {
        AddSourceRow(i, Format("k%v", i), static_cast<i64>(i), "p");
    }
    auto joiner = MakeCursorJoiner();

    auto first = WaitFor(joiner->List(MakeFilter({}, {}), 2, std::nullopt))
        .ValueOrThrow();
    EXPECT_EQ(std::ssize(first.Keys), 2);

    // An explicitly inclusive request must replay the boundary row.
    auto second = WaitFor(joiner->List(MakeFilter(first.Keys.back(), {}), 100, std::nullopt))
        .ValueOrThrow();
    EXPECT_EQ(std::ssize(second.Keys), 4);
    EXPECT_EQ(std::ssize(ReaderOpens_), 2);

    WaitFor(joiner->PreloadKeyStates({MakeKey(ui64(2), "k2"), MakeKey(ui64(5), "k5")})).ThrowOnError();
    EXPECT_FALSE(joiner->GetState(MakeKey(ui64(2), "k2"))->IsEmpty());
    EXPECT_FALSE(joiner->GetState(MakeKey(ui64(5), "k5"))->IsEmpty());
}

TEST_F(TStaticTableJoinerCursorTest, BackwardJumpReopensForwardServesFromOvershoot)
{
    for (ui64 i = 1; i <= 10; ++i) {
        AddSourceRow(i, Format("k%v", i), static_cast<i64>(i), "p");
    }
    auto joiner = MakeCursorJoiner();

    WaitFor(joiner->List(MakeFilter(MakeKey(5u, ""), MakeKey(8u, "")), 100, std::nullopt))
        .ValueOrThrow();
    EXPECT_EQ(std::ssize(ReaderOpens_), 1);

    auto backward = WaitFor(joiner->List(MakeFilter({}, MakeKey(3u, "")), 100, std::nullopt))
        .ValueOrThrow();
    EXPECT_EQ(std::ssize(backward.Keys), 2);
    EXPECT_EQ(std::ssize(ReaderOpens_), 2);

    // The reopened reader has read ahead past the second range: the next forward List is
    // served from the overshoot without another open.
    auto forward = WaitFor(joiner->List(MakeFilter(MakeKey(3u, ""), MakeKey(5u, "")), 100, std::nullopt))
        .ValueOrThrow();
    EXPECT_EQ(std::ssize(forward.Keys), 2);
    EXPECT_EQ(std::ssize(ReaderOpens_), 2);
}

TEST_F(TStaticTableJoinerCursorTest, EmptyBatchIsRetriedViaReadyEvent)
{
    AddSourceRow(1, "k1", 1, "p");
    AddSourceRow(2, "k2", 2, "p");
    LeadingEmptyBatches_ = 2;
    auto joiner = MakeCursorJoiner();

    auto result = WaitFor(joiner->List(MakeFilter({}, {}), 100, std::nullopt))
        .ValueOrThrow();
    EXPECT_EQ(std::ssize(result.Keys), 2);
    EXPECT_EQ(std::ssize(ReaderOpens_), 1);
}

TEST_F(TStaticTableJoinerCursorTest, ExhaustionCoversRangeAndServesBeyondWithoutReopen)
{
    for (ui64 i = 1; i <= 3; ++i) {
        AddSourceRow(i, Format("k%v", i), static_cast<i64>(i), "p");
    }
    auto joiner = MakeCursorJoiner();

    auto first = WaitFor(joiner->List(MakeFilter({}, MakeKey(10u, "")), 100, std::nullopt))
        .ValueOrThrow();
    EXPECT_EQ(std::ssize(first.Keys), 3);

    // The reader is exhausted: a further range is served empty without a reopen, and its keys
    // classify as absent rather than unreadable.
    auto second = WaitFor(joiner->List(MakeFilter(MakeKey(10u, ""), {}), 100, std::nullopt))
        .ValueOrThrow();
    EXPECT_TRUE(second.Keys.empty());
    EXPECT_EQ(std::ssize(ReaderOpens_), 1);

    WaitFor(joiner->PreloadKeyStates({MakeKey(ui64(7), "k7"), MakeKey(ui64(11), "k11")})).ThrowOnError();
    EXPECT_NE(joiner->GetState(MakeKey(ui64(7), "k7")), nullptr);
    EXPECT_TRUE(joiner->GetState(MakeKey(ui64(7), "k7"))->IsEmpty());
    EXPECT_NE(joiner->GetState(MakeKey(ui64(11), "k11")), nullptr);
    EXPECT_TRUE(joiner->GetState(MakeKey(ui64(11), "k11"))->IsEmpty());
}

TEST_F(TStaticTableJoinerCursorTest, ReaderGetsNoConfigByDefault)
{
    AddSourceRow(1, "one", 1, "p");
    auto joiner = MakeCursorJoiner();
    WaitFor(joiner->List(MakeFilter({}, {}), 10, std::nullopt))
        .ThrowOnError();
    ASSERT_EQ(std::ssize(ReaderConfigs_), 1);
    EXPECT_EQ(ReaderConfigs_[0], nullptr);
}

TEST_F(TStaticTableJoinerCursorTest, ReaderGetsDynamicTableReaderConfig)
{
    AddSourceRow(1, "one", 1, "p");
    DynamicTableReaderConfig_ = MakeTableReaderConfig(8_MB, 2_MB);
    auto joiner = MakeCursorJoiner();
    WaitFor(joiner->List(MakeFilter({}, {}), 10, std::nullopt))
        .ThrowOnError();
    ASSERT_EQ(std::ssize(ReaderConfigs_), 1);
    ASSERT_NE(ReaderConfigs_[0], nullptr);
    EXPECT_EQ(ReaderConfigs_[0]->MaxBufferSize, 8_MB);
    EXPECT_EQ(ReaderConfigs_[0]->WindowSize, 2_MB);
}

TEST_F(TStaticTableJoinerCursorTest, ChangedTableReaderConfigReopensAtCursor)
{
    for (int index = 1; index <= 10; ++index) {
        AddSourceRow(static_cast<ui64>(index), Format("k%v", index), index, "p");
    }
    auto joiner = MakeCursorJoiner();
    auto first = WaitFor(joiner->List(MakeFilter({}, MakeKey(3u, "")), 100, std::nullopt))
        .ValueOrThrow();
    EXPECT_EQ(std::ssize(first.Keys), 2);

    DynamicTableReaderConfig_ = MakeTableReaderConfig(8_MB, 2_MB);
    joiner->Reconfigure(MakeDynamicContext());

    auto second = WaitFor(joiner->List(MakeFilter(MakeKey(3u, ""), MakeKey(6u, "")), 100, std::nullopt))
        .ValueOrThrow();
    EXPECT_EQ(std::ssize(second.Keys), 3);
    ASSERT_EQ(std::ssize(ReaderOpens_), 2);
    EXPECT_EQ(ReaderOpens_[1], MakeKey(3u, ""));
    ASSERT_EQ(std::ssize(ReaderConfigs_), 2);
    EXPECT_EQ(ReaderConfigs_[0], nullptr);
    ASSERT_NE(ReaderConfigs_[1], nullptr);
    EXPECT_EQ(ReaderConfigs_[1]->MaxBufferSize, 8_MB);

    WaitFor(joiner->PreloadKeyStates({MakeKey(ui64(5), "k5")}))
        .ThrowOnError();
    EXPECT_FALSE(joiner->GetState(MakeKey(ui64(5), "k5"))->IsEmpty());

    // Replacing one config with another reopens at the cursor with the new one.
    DynamicTableReaderConfig_ = MakeTableReaderConfig(4_MB, 1_MB);
    joiner->Reconfigure(MakeDynamicContext());
    auto third = WaitFor(joiner->List(MakeFilter(MakeKey(6u, ""), MakeKey(8u, "")), 100, std::nullopt))
        .ValueOrThrow();
    EXPECT_EQ(std::ssize(third.Keys), 2);
    ASSERT_EQ(std::ssize(ReaderOpens_), 3);
    EXPECT_EQ(ReaderOpens_[2], MakeKey(6u, ""));
    ASSERT_EQ(std::ssize(ReaderConfigs_), 3);
    ASSERT_NE(ReaderConfigs_[2], nullptr);
    EXPECT_EQ(ReaderConfigs_[2]->MaxBufferSize, 4_MB);

    // Dropping the config reopens with the default reader config.
    DynamicTableReaderConfig_.Reset();
    joiner->Reconfigure(MakeDynamicContext());
    WaitFor(joiner->List(MakeFilter(MakeKey(8u, ""), {}), 100, std::nullopt))
        .ThrowOnError();
    ASSERT_EQ(std::ssize(ReaderConfigs_), 4);
    EXPECT_EQ(ReaderConfigs_[3], nullptr);
}

TEST_F(TStaticTableJoinerCursorTest, EqualTableReaderConfigKeepsReader)
{
    for (int index = 1; index <= 10; ++index) {
        AddSourceRow(static_cast<ui64>(index), Format("k%v", index), index, "p");
    }
    DynamicTableReaderConfig_ = MakeTableReaderConfig(8_MB, 2_MB);
    auto joiner = MakeCursorJoiner();
    WaitFor(joiner->List(MakeFilter({}, MakeKey(3u, "")), 100, std::nullopt))
        .ThrowOnError();

    // A reconfigure re-parses the spec into a new but equal config object.
    joiner->Reconfigure(MakeDynamicContext());
    auto second = WaitFor(joiner->List(MakeFilter(MakeKey(3u, ""), MakeKey(6u, "")), 100, std::nullopt))
        .ValueOrThrow();
    EXPECT_EQ(std::ssize(second.Keys), 3);
    EXPECT_EQ(std::ssize(ReaderOpens_), 1);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace
} // namespace NYT::NFlow
