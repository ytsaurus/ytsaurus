#include <yt/yt/flow/library/cpp/common/key.h>
#include <yt/yt/flow/library/cpp/common/spec.h>

#include <yt/yt/flow/library/cpp/pipeline_tables/public.h>

#include <yt/yt/flow/library/cpp/tables/context.h>
#include <yt/yt/flow/library/cpp/tables/frontier_deduplication.h>

#include <yt/yt/flow/library/cpp/tables/tests/lib/helpers.h>

#include <yt/yt/flow/library/cpp/misc/load_throughput_throttler.h>

#include <yt/yt/core/test_framework/framework.h>

#include <yt/yt/core/concurrency/throughput_throttler.h>

#include <yt/yt/core/misc/finally.h>

#include <yt/yt/core/ypath/helpers.h>

#include <yt/yt/core/ytree/convert.h>

#include <yt/yt/client/api/client.h>
#include <yt/yt/client/api/transaction.h>

#include <yt/yt/client/cache/rpc.h>

#include <yt/yt/client/table_client/name_table.h>

#include <yt/yt/client/unittests/mock/client.h>

#include <yt/yt/ytlib/api/native/config.h>
#include <yt/yt/ytlib/api/native/connection.h>

#include <memory>

namespace NYT::NFlow {
namespace {

using namespace NApi;
using namespace NConcurrency;
using namespace NObjectClient;
using namespace NYPath;

using NTables::IFrontierDeduplicationTable;

////////////////////////////////////////////////////////////////////////////////

YT_DEFINE_LEAKY_GLOBAL(const NLogging::TLogger, Logger, "Test");

////////////////////////////////////////////////////////////////////////////////

class TMockThrottler
    : public IReconfigurableThroughputThrottler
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
    MOCK_METHOD(void, Reconfigure, (TThroughputThrottlerConfigPtr), (override));
    MOCK_METHOD(void, SetLimit, (std::optional<double>), (override));
    MOCK_METHOD(std::optional<double>, GetLimit, (), (const, override));
    MOCK_METHOD(TDuration, GetPeriod, (), (const, override));
    MOCK_METHOD(TFuture<void>, GetAvailableFuture, (), (override));
    MOCK_METHOD(TThroughputThrottlerConfigPtr, GetConfig, (), (const, override));
};

////////////////////////////////////////////////////////////////////////////////

class TFrontierDeduplicationTableTest
    : public ::testing::Test
{
protected:
    const TComputationId ComputationId_ = TComputationId("consumer");

    IClientPtr Client_;
    NTables::IFrontierDeduplicationTablePtr Table_;

    void SetUp() override
    {
        Client_ = NClient::NCache::CreateClient();

        // The pipeline node type handler of the recipe's prebuilt server may predate these tables, so they are
        // created from the shared definitions.
        WaitFor(Client_->CreateNode(GetPipelinePath(), EObjectType::MapNode))
            .ThrowOnError();
        const auto& definitions = GetPipelineTableDefinitions();
        for (const auto* name : {"frontier_deduplication", "frontier_deduplication_ranges"}) {
            auto it = definitions.Tables.find(name);
            ASSERT_NE(it, definitions.Tables.end()) << name;
            NTables::NTesting::CreatePipelineTable(Client_, GetPipelinePath(), name, it->second);
            NTables::NTesting::WaitUntilTableMounted(Client_, YPathJoin(GetPipelinePath(), name));
        }

        // One row per select, so reading the ranges always pages.
        auto tableRequest = New<TDynamicTableRequestSpec>();
        tableRequest->SelectMinLimit = NYTree::TSize(1);
        tableRequest->SelectLimitMultiplier = 1;
        tableRequest->SelectMaxLimit = NYTree::TSize(1);
        Table_ = NTables::CreateFrontierDeduplicationTable(PrepareTablesContext(), tableRequest);
    }

    void TearDown() override
    {
        auto tryRemove = [&] {
            return WaitFor(Client_->RemoveNode(GetPipelinePath(), TRemoveNodeOptions{.Recursive = true})).IsOK();
        };
        WaitForPredicate(tryRemove, /*iterationCount*/ 100, /*period*/ TDuration::MilliSeconds(200));
    }

    NTables::TContextPtr PrepareTablesContext()
    {
        return NTables::NTesting::CreateTablesContext(Client_, GetPipelinePath(), Logger());
    }

    static TYPath GetPipelinePath()
    {
        return "//pipeline_frontier_deduplication";
    }
};

////////////////////////////////////////////////////////////////////////////////

TEST_F(TFrontierDeduplicationTableTest, RoundTripsRangesAndStates)
{
    const auto unbounded = TPartitionId(TGuid(1, 1));
    const auto lowerBounded = TPartitionId(TGuid(2, 2));
    const auto bounded = TPartitionId(TGuid(3, 3));
    const auto foreign = TPartitionId(TGuid(4, 4));
    const auto multiColumnKey = MakeKey(ui64(70), std::string("tail"));
    NTables::NTesting::CommitTabletTransaction(Client_, [&] (const ITransactionPtr& transaction) {
        Table_->WriteRange(transaction, ComputationId_, {.PartitionId = unbounded});
        Table_->WriteRange(transaction, ComputationId_, {.PartitionId = lowerBounded, .LowerKey = MakeKey(ui64(50))});
        Table_->WriteRange(transaction, ComputationId_, {
                .PartitionId = bounded,
                .LowerKey = MakeKey(ui64(10)),
                .UpperKey = multiColumnKey,
                                                        });
        Table_->WriteRange(transaction, TComputationId("other"), {.PartitionId = foreign});
        Table_->WriteState(transaction, {
                .PartitionId = bounded,
                .MaxSystemTimestamp = TSystemTimestamp(100),
                .GcWatermark = TSystemTimestamp(90),
                .StateCodec = NCompression::ECodec::Zstd_1,
                .State = std::string("state\0bytes", 11),
                .References = std::string("refs\0bytes", 10),
                                        });
    });

    auto ranges = WaitFor(Table_->ReadRanges(ComputationId_))
        .ValueOrThrow();
    ASSERT_EQ(std::ssize(ranges), 3);
    THashMap<TPartitionId, IFrontierDeduplicationTable::TRangeRow> rangesById;
    for (auto& range : ranges) {
        rangesById.emplace(range.PartitionId, std::move(range));
    }
    for (auto partitionId : {unbounded, lowerBounded, bounded}) {
        ASSERT_TRUE(rangesById.contains(partitionId)) << ToString(partitionId);
    }
    EXPECT_EQ(rangesById.at(unbounded).LowerKey, std::nullopt);
    EXPECT_EQ(rangesById.at(unbounded).UpperKey, std::nullopt);
    EXPECT_EQ(rangesById.at(lowerBounded).LowerKey, MakeKey(ui64(50)));
    EXPECT_EQ(rangesById.at(lowerBounded).UpperKey, std::nullopt);
    EXPECT_EQ(rangesById.at(bounded).LowerKey, MakeKey(ui64(10)));
    EXPECT_EQ(rangesById.at(bounded).UpperKey, multiColumnKey);

    auto states = WaitFor(Table_->LookupParents({bounded, unbounded}))
        .ValueOrThrow();
    ASSERT_EQ(std::ssize(states), 1);
    EXPECT_EQ(states[0].PartitionId, bounded);
    EXPECT_EQ(states[0].MaxSystemTimestamp, TSystemTimestamp(100));
    EXPECT_EQ(states[0].GcWatermark, TSystemTimestamp(90));
    EXPECT_EQ(states[0].StateCodec, NCompression::ECodec::Zstd_1);
    EXPECT_EQ(states[0].State, std::string("state\0bytes", 11));
    EXPECT_FALSE(states[0].References);

    auto row = WaitFor(Table_->LookupState(bounded))
        .ValueOrThrow();
    ASSERT_TRUE(row);
    EXPECT_EQ(row->References, std::string("refs\0bytes", 10));

    NTables::NTesting::CommitTabletTransaction(Client_, [&] (const ITransactionPtr& transaction) {
        Table_->WriteState(transaction, {.PartitionId = bounded, .State = "new"});
    });
    row = WaitFor(Table_->LookupState(bounded))
        .ValueOrThrow();
    ASSERT_TRUE(row);
    EXPECT_EQ(row->State, "new");
    EXPECT_EQ(row->References, std::string("refs\0bytes", 10));

    NTables::NTesting::CommitTabletTransaction(Client_, [&] (const ITransactionPtr& transaction) {
        Table_->WriteState(transaction, {.PartitionId = bounded, .State = "new", .References = std::string()});
    });
    row = WaitFor(Table_->LookupState(bounded))
        .ValueOrThrow();
    ASSERT_TRUE(row);
    EXPECT_EQ(row->References, std::string());

    NTables::NTesting::CommitTabletTransaction(Client_, [&] (const ITransactionPtr& transaction) {
        Table_->Delete(transaction, ComputationId_, {bounded, unbounded});
    });
    EXPECT_FALSE(WaitFor(Table_->LookupState(bounded))
            .ValueOrThrow());
    ranges = WaitFor(Table_->ReadRanges(ComputationId_))
        .ValueOrThrow();
    ASSERT_EQ(std::ssize(ranges), 1);
    EXPECT_EQ(ranges[0].PartitionId, lowerBounded);
    EXPECT_EQ(std::ssize(WaitFor(Table_->ReadRanges(TComputationId("other"))).ValueOrThrow()), 1);
}

TEST_F(TFrontierDeduplicationTableTest, ThrottlesRangeSizeAndStateReadsSeparately)
{
    std::vector<TPartitionId> ids;
    NTables::NTesting::CommitTabletTransaction(Client_, [&] (const ITransactionPtr& transaction) {
        for (int index = 0; index < 4; ++index) {
            ids.emplace_back(TGuid::Create());
            Table_->WriteRange(transaction, ComputationId_, {.PartitionId = ids.back()});
            Table_->WriteState(transaction, {.PartitionId = ids.back(), .State = std::string(256, 'x'), .References = std::string(1'024, 'r')});
        }
    });

    auto underlying = New<::testing::NiceMock<TMockThrottler>>();
    auto context = PrepareTablesContext();
    context->LoadThroughputThrottler = New<TLoadThroughputThrottler>(underlying, Logger(), context->Profiler);
    auto loadSpec = New<TLoadThroughputThrottlerSpec>();
    loadSpec->Alpha = 0;
    loadSpec->InitialKeySize = 500;
    loadSpec->InitialRowSize = 1'000;
    context->LoadThroughputThrottler->Reconfigure(loadSpec);
    auto spec = New<TDynamicTableRequestSpec>();
    spec->SelectMaxLimit = NYTree::TSize(2);
    auto table = NTables::CreateFrontierDeduplicationTable(context, spec);

    // With alpha zero, the next page is charged at the last observed size of its kind.
    using namespace ::testing;
    InSequence sequence;
    EXPECT_CALL(*underlying, Throttle(1'000)).WillOnce(Return(OKFuture));
    EXPECT_CALL(*underlying, Throttle(::testing::AllOf(Gt(0), Lt(1'000)))).Times(2).WillRepeatedly(Return(OKFuture));
    EXPECT_CALL(*underlying, Throttle(1'000)).WillOnce(Return(OKFuture));
    EXPECT_CALL(*underlying, Throttle(2'000)).WillOnce(Return(OKFuture));
    EXPECT_CALL(*underlying, Throttle(::testing::AllOf(Gt(0), Lt(512)))).WillOnce(Return(OKFuture));
    EXPECT_CALL(*underlying, Throttle(::testing::AllOf(Gt(512), Lt(2'000)))).WillOnce(Return(OKFuture));
    EXPECT_CALL(*underlying, Throttle(::testing::AllOf(Gt(256), Lt(1'000)))).WillOnce(Return(OKFuture));
    EXPECT_CALL(*underlying, Throttle(Gt(1'024))).WillOnce(Return(OKFuture));

    EXPECT_EQ(WaitFor(table->ReadRanges(ComputationId_)).ValueOrThrow().size(), ids.size());
    EXPECT_EQ(WaitFor(table->LookupParents(ids))
            .ValueOrThrow()
            .size(),
        ids.size());
    EXPECT_TRUE(WaitFor(table->LookupState(ids.front()))
            .ValueOrThrow());
    EXPECT_TRUE(WaitFor(table->LookupState(ids.back()))
            .ValueOrThrow());
}

TEST_F(TFrontierDeduplicationTableTest, ReadRangesIgnoresDefaultRowLimits)
{
    NTables::NTesting::CommitTabletTransaction(Client_, [&] (const ITransactionPtr& transaction) {
        for (int index = 0; index < 7; ++index) {
            Table_->WriteRange(transaction, ComputationId_, {.PartitionId = TPartitionId(TGuid::Create())});
        }
    });

    auto config = NYTree::ConvertTo<NApi::NNative::TConnectionCompoundConfigPtr>(
        WaitFor(Client_->GetNode("//sys/@cluster_connection")).ValueOrThrow());
    config->Dynamic->DefaultInputRowLimit = 2;
    config->Dynamic->DefaultOutputRowLimit = 2;
    auto connection = NApi::NNative::CreateConnection(std::move(config));
    auto terminateConnection = Finally([&] {
        connection->Terminate();
    });
    auto context = PrepareTablesContext();
    context->Client = connection->CreateClient(TClientOptions::FromUser("root"));
    auto spec = New<TDynamicTableRequestSpec>();
    spec->SelectMaxLimit = NYTree::TSize(3);
    auto table = NTables::CreateFrontierDeduplicationTable(context, spec);
    auto rows = WaitFor(table->ReadRanges(ComputationId_)).ValueOrThrow();
    EXPECT_EQ(std::ssize(rows), 7);
}

TEST_F(TFrontierDeduplicationTableTest, LookupParentsProjectsOwnStateAndBoundsPagesByStoredSize)
{
    std::vector<TPartitionId> ids;
    const std::vector<std::string> states{"abc", "defgh", "ijkl", "oversized", "m"};
    NTables::NTesting::CommitTabletTransaction(Client_, [&] (const ITransactionPtr& transaction) {
        for (const auto& state : states) {
            ids.emplace_back(TGuid::Create());
            Table_->WriteState(transaction, {.PartitionId = ids.back(), .State = state, .References = std::string(256, 'r')});
        }
    });

    auto client = New<::testing::NiceMock<TMockClient>>();
    auto pageSizes = std::make_shared<std::vector<i64>>();
    ON_CALL(*client, LookupRows(::testing::_, ::testing::_, ::testing::_, ::testing::_))
        .WillByDefault([underlying = Client_, pageSizes] (const auto& path, const auto& names, const auto& keys, const TLookupRowsOptions& options) {
            EXPECT_FALSE(options.ColumnFilter.IsUniversal());
            if (!options.ColumnFilter.IsUniversal()) {
                std::vector<TStringBuf> columns;
                for (auto index : options.ColumnFilter.GetIndexes()) {
                    columns.push_back(names->GetName(index));
                }
                if (columns.size() == 1) {
                    EXPECT_EQ(columns.front(), "data_size");
                } else {
                    EXPECT_THAT(columns, ::testing::UnorderedElementsAre("partition_id", "max_system_timestamp", "gc_watermark", "state_codec", "state"));
                    pageSizes->push_back(std::ssize(keys));
                }
            }
            return underlying->LookupRows(path, names, keys, options);
        });
    auto context = PrepareTablesContext();
    context->Client = client;
    auto spec = New<TDynamicTableRequestSpec>();
    spec->SelectMaxDataWeight = NYTree::TSize(8);
    auto table = NTables::CreateFrontierDeduplicationTable(context, spec);
    auto rows = WaitFor(table->LookupParents(ids))
        .ValueOrThrow();
    ASSERT_EQ(rows.size(), ids.size());
    auto single = WaitFor(table->LookupParents({ids.front()}))
        .ValueOrThrow();
    ASSERT_EQ(single.size(), 1u);
    EXPECT_FALSE(single.front().References);
    EXPECT_EQ(*pageSizes, (std::vector<i64>{2, 1, 1, 1, 1}));
    THashMap<TPartitionId, std::string> byId;
    for (auto& row : rows) {
        EXPECT_FALSE(row.References);
        byId.emplace(row.PartitionId, std::move(row.State));
    }
    for (int index = 0; index < std::ssize(ids); ++index) {
        auto it = byId.find(ids[index]);
        ASSERT_NE(it, byId.end()) << ToString(ids[index]);
        EXPECT_EQ(it->second, states[index]);
    }
}

////////////////////////////////////////////////////////////////////////////////

} // namespace
} // namespace NYT::NFlow
