#include <yt/yt/flow/library/cpp/common/key.h>
#include <yt/yt/flow/library/cpp/common/public.h>
#include <yt/yt/flow/library/cpp/common/spec.h>

#include <yt/yt/flow/library/cpp/pipeline_tables/public.h>

#include <yt/yt/flow/library/cpp/tables/compact_output_messages.h>
#include <yt/yt/flow/library/cpp/tables/compact_partition_output_messages.h>
#include <yt/yt/flow/library/cpp/tables/context.h>

#include <yt/yt/flow/library/cpp/tables/tests/lib/helpers.h>

#include <yt/yt/flow/library/cpp/native_client/public.h>

#include <yt/yt/flow/library/cpp/misc/load_throughput_throttler.h>

#include <yt/yt/client/api/client.h>
#include <yt/yt/client/api/transaction.h>

#include <yt/yt/client/cache/rpc.h>

#include <yt/yt/client/table_client/helpers.h>
#include <yt/yt/client/table_client/name_table.h>
#include <yt/yt/client/table_client/schema.h>

#include <yt/yt/client/unittests/mock/client.h>

#include <yt/yt/core/test_framework/framework.h>

#include <yt/yt/core/concurrency/throughput_throttler.h>

#include <yt/yt/core/misc/finally.h>

#include <yt/yt/core/ypath/helpers.h>

#include <yt/yt/core/ytree/convert.h>

#include <yt/yt/ytlib/api/native/config.h>
#include <yt/yt/ytlib/api/native/connection.h>

#include <map>

namespace NYT::NFlow {
namespace {

using namespace NApi;
using namespace NConcurrency;
using namespace NObjectClient;
using namespace NYPath;

////////////////////////////////////////////////////////////////////////////////

YT_DEFINE_LEAKY_GLOBAL(const NLogging::TLogger, Logger, "Test");

////////////////////////////////////////////////////////////////////////////////

class TCompactOutputMessagesTest
    : public ::testing::Test
{
protected:
    IClientPtr Client_;
    NTables::TContextPtr Context_;
    TDynamicTableRequestSpecPtr RequestSpec_;
    std::vector<std::vector<std::string>> PayloadPages_;

    void SetUp() override
    {
        Client_ = NClient::NCache::CreateClient();

        WaitFor(Client_->CreateNode(GetPipelinePath(), EObjectType::MapNode))
            .ThrowOnError();
        Context_ = New<NTables::TContext>();
        Context_->Client = Client_;
        Context_->PipelinePath = GetPipelinePath();
        Context_->LoadThroughputThrottler = New<TLoadThroughputThrottler>(
            CreateNamedUnlimitedThroughputThrottler("test", NProfiling::TProfiler()),
            Logger(),
            NProfiling::TProfiler());
        Context_->Logger = Logger();
        Context_->Profiler = NProfiling::TProfiler();

        // Tiny select pages exercise the continuation of every paginated read.
        RequestSpec_ = New<TDynamicTableRequestSpec>();
        RequestSpec_->SelectMinLimit = NYTree::TSize(2);
        RequestSpec_->SelectLimitMultiplier = 2;
        RequestSpec_->SelectMaxLimit = NYTree::TSize(3);
        // Fits a couple of the test chunks, so byte-sized pages split as well.
        RequestSpec_->SelectMaxDataWeight = NYTree::TSize(64);
    }

    //! Creates both tables; without |withDataSize| they get the schema that predates the data_size column.
    void CreateTables(bool withDataSize = true)
    {
        const auto& definitions = GetPipelineTableDefinitions();
        for (const auto& name : {CompactPartitionOutputMessagesTableName, CompactOutputMessagesTableName}) {
            auto definition = GetOrCrash(definitions.Tables, std::string(name));
            if (!withDataSize) {
                std::vector<NTableClient::TColumnSchema> columns;
                for (const auto& column : definition.Schema->Columns()) {
                    if (column.Name() != "data_size") {
                        columns.push_back(column);
                    }
                }
                definition.Schema = New<NTableClient::TTableSchema>(std::move(columns), definition.Schema->IsStrict(), definition.Schema->IsUniqueKeys());
                definition.SchemaYson = NYson::ConvertToYsonString(definition.Schema);
            }
            NTables::NTesting::CreatePipelineTable(Client_, GetPipelinePath(), name, definition);
        }

        for (const auto& name : {CompactPartitionOutputMessagesTableName, CompactOutputMessagesTableName}) {
            NTables::NTesting::WaitUntilTableMounted(Client_, YPathJoin(GetPipelinePath(), name));
        }
    }

    i64 CountRowsWithoutDataSize(TStringBuf tableName)
    {
        auto rowset = WaitFor(Client_->SelectRows(Format("sum(1) as count from [%v] where is_null(data_size) group by 1", YPathJoin(GetPipelinePath(), tableName))))
            .ValueOrThrow()
            .Rowset;
        return rowset->GetRows().empty() ? 0 : NTableClient::FromUnversionedValue<i64>(rowset->GetRows()[0][0]);
    }

    void TearDown() override
    {
        WaitForPredicate(
            [&] {
                TRemoveNodeOptions options;
                options.Force = true;
                options.Recursive = true;
                return WaitFor(Client_->RemoveNode(GetPipelinePath(), options)).IsOK();
            },
            /*iterationCount*/ 100,
            /*period*/ TDuration::MilliSeconds(200));
    }

    //! Records select queries and their stored payload bytes while forwarding requests to the cluster.
    IClientPtr CreateRecordingClient(std::vector<std::string>* queries, IClientPtr selectClient = nullptr)
    {
        if (!selectClient) {
            selectClient = Client_;
        }
        auto client = New<::testing::NiceMock<TMockClient>>();
        client->SetTimestampProvider(Client_->GetTimestampProvider());
        client->SetTableMountCache(Client_->GetTableMountCache());
        ON_CALL(*client, GetNode(::testing::_, ::testing::_))
            .WillByDefault([client = Client_] (const TYPath& path, const TGetNodeOptions& options) {
                return client->GetNode(path, options);
            });
        ON_CALL(*client, SelectRows(::testing::_, ::testing::_))
            .WillByDefault([this, queries, selectClient] (const std::string& query, const TSelectRowsOptions& options) {
                queries->push_back(query);
                return selectClient->SelectRows(query, options).Apply(BIND([this] (const TSelectRowsResult& result) {
                    if (auto dataId = result.Rowset->GetNameTable()->FindId("data")) {
                        std::vector<std::string> payloads;
                        for (const auto& row : result.Rowset->GetRows()) {
                            payloads.push_back(NTableClient::FromUnversionedValue<std::string>(row[*dataId]));
                        }
                        PayloadPages_.push_back(std::move(payloads));
                    }
                    return result;
                }));
            });
        return client;
    }

    std::map<std::string, std::optional<i64>> GetStoredDataSizes(TStringBuf tableName)
    {
        auto rowset = WaitFor(Client_->SelectRows(Format("data, data_size from [%v]", YPathJoin(GetPipelinePath(), tableName))))
            .ValueOrThrow()
            .Rowset;
        std::map<std::string, std::optional<i64>> sizes;
        for (const auto& row : rowset->GetRows()) {
            auto data = NTableClient::FromUnversionedValue<std::string>(row[0]);
            auto size = NTableClient::FromUnversionedValue<std::optional<i64>>(row[1]);
            if (size) {
                EXPECT_EQ(*size, std::ssize(data));
            }
            EXPECT_TRUE(sizes.emplace(std::move(data), size).second);
        }
        return sizes;
    }

    void ExpectDataSizePages(const std::map<std::string, std::optional<i64>>& storedSizes)
    {
        i64 largestRegularSize = 0;
        int regularRowCount = 0;
        bool hasOversizedRow = false;
        for (const auto& [data, size] : storedSizes) {
            if (!size) {
                continue;
            }
            if (std::ssize(data) <= RequestSpec_->SelectMaxDataWeight) {
                largestRegularSize = std::max(largestRegularSize, static_cast<i64>(std::ssize(data)));
                ++regularRowCount;
            } else {
                hasOversizedRow = true;
            }
        }
        ASSERT_GE(regularRowCount, 2);
        ASSERT_LE(2 * largestRegularSize, RequestSpec_->SelectMaxDataWeight);
        ASSERT_TRUE(hasOversizedRow);
        ASSERT_GT(std::ssize(PayloadPages_), 1);
        bool sawNullSize = false;
        bool sawOversizedRow = false;
        bool sawMultipleRows = false;
        for (const auto& page : PayloadPages_) {
            ASSERT_FALSE(page.empty());
            EXPECT_LE(std::ssize(page), static_cast<i64>(RequestSpec_->SelectMaxLimit));
            i64 storedBytes = 0;
            i64 plannedBytes = 0;
            for (const auto& data : page) {
                storedBytes += std::ssize(data);
                auto size = GetOrCrash(storedSizes, data);
                plannedBytes += size.value_or(NTableClient::MaxStringValueLength);
                if (!size) {
                    sawNullSize = true;
                    // A legacy row consumes the conservative maximum, exceeding this test's budget.
                    EXPECT_EQ(std::ssize(page), 1);
                }
            }
            if (storedBytes > RequestSpec_->SelectMaxDataWeight) {
                EXPECT_EQ(std::ssize(page), 1);
                sawOversizedRow = true;
            }
            EXPECT_TRUE(plannedBytes <= RequestSpec_->SelectMaxDataWeight || std::ssize(page) == 1);
            sawMultipleRows |= std::ssize(page) > 1;
        }
        EXPECT_TRUE(sawNullSize);
        EXPECT_TRUE(sawOversizedRow);
        EXPECT_TRUE(sawMultipleRows);
    }

    static std::vector<i64> GetLimits(const std::vector<std::string>& queries)
    {
        std::vector<i64> limits;
        for (const auto& query : queries) {
            // Byte-sized pages are bounded by their key range instead.
            if (query.find(" limit ") == std::string::npos) {
                continue;
            }
            limits.push_back(FromString<i64>(query.substr(query.rfind(" limit ") + std::ssize(TStringBuf(" limit ")))));
        }
        return limits;
    }

    static TYPath GetPipelinePath()
    {
        return "//pipeline_compact_output_messages";
    }

    static TSharedRef MakeData(int index)
    {
        if (index == 6) {
            return TSharedRef::FromString(std::string("0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ!@#$%^&*()_+-=[]{};:,.<>/?"));
        }
        return TSharedRef::FromString(Format("data-%v", index));
    }
};

////////////////////////////////////////////////////////////////////////////////

TEST_F(TCompactOutputMessagesTest, PartitionLoadAllPages)
{
    CreateTables();
    std::vector<std::string> queries;
    Context_->Client = CreateRecordingClient(&queries);
    // Only a table that loaded its partition knows the column exists, so the other one writes rows
    // without data_size, as a binary that predates the column does.
    auto table = NTables::CreateCompactPartitionOutputMessages(Context_, RequestSpec_);
    auto unsizedTable = NTables::CreateCompactPartitionOutputMessages(Context_, RequestSpec_);
    using TChunk = NTables::ICompactPartitionOutputMessages::TChunk;

    const auto partitionId = TPartitionId(TGuid::Create());
    const auto otherPartitionId = TPartitionId(TGuid::Create());

    // Two streams make the continuation cross a stream boundary.
    std::vector<TChunk> expected;
    for (const auto& streamId : {TStreamId("a"), TStreamId("b")}) {
        for (int chunkId = 0; chunkId < 7; ++chunkId) {
            expected.push_back(TChunk{
                .Key = {.PartitionId = partitionId, .StreamId = streamId, .ChunkId = chunkId},
                .Data = MakeData(std::ssize(expected)),
                .ProcessedMask = Format("mask-%v", std::ssize(expected)),
            });
        }
    }

    std::vector<TChunk> other{
        TChunk{
            .Key = {.PartitionId = otherPartitionId, .StreamId = TStreamId("a"), .ChunkId = 0},
            .Data = MakeData(-1),
        },
    };
    WaitFor(table->LoadAll({.PartitionId = partitionId}))
        .ThrowOnError();
    std::vector<TChunk> unsized(expected.begin(), expected.begin() + 5);
    std::vector<TChunk> sized(expected.begin() + 5, expected.end());
    NTables::NTesting::CommitTabletTransaction(Client_, [&] (const auto& tx) {
        unsizedTable->Write(tx, unsized, NCompression::ECodec::Zstd_6);
        table->Write(tx, sized, NCompression::ECodec::Zstd_6);
        table->Write(tx, other, NCompression::ECodec::None);
    });
    EXPECT_EQ(CountRowsWithoutDataSize(CompactPartitionOutputMessagesTableName), std::ssize(unsized));

    auto storedSizes = GetStoredDataSizes(CompactPartitionOutputMessagesTableName);
    queries.clear();
    PayloadPages_.clear();
    auto loaded = WaitFor(table->LoadAll({.PartitionId = partitionId}))
        .ValueOrThrow();
    ASSERT_EQ(std::ssize(loaded), std::ssize(expected));

    for (int index = 0; index < std::ssize(expected); ++index) {
        EXPECT_EQ(loaded[index].Key.PartitionId, expected[index].Key.PartitionId);
        EXPECT_EQ(loaded[index].Key.StreamId, expected[index].Key.StreamId);
        EXPECT_EQ(loaded[index].Key.ChunkId, expected[index].Key.ChunkId);
        EXPECT_EQ(loaded[index].Data.ToStringBuf(), expected[index].Data.ToStringBuf());
        EXPECT_EQ(loaded[index].ProcessedMask, expected[index].ProcessedMask);
    }
    ExpectDataSizePages(storedSizes);
    auto limits = GetLimits(queries);
    ASSERT_GE(std::ssize(limits), 2);
    EXPECT_EQ(limits[0], 2);
    EXPECT_EQ(limits[1], 3);
    // The continuation must stay a literal key range: a function call there makes each page rescan the earlier ones.
    for (int index = 1; index < std::ssize(queries); ++index) {
        EXPECT_THAT(queries[index], ::testing::HasSubstr("(stream_id, chunk_id) "));
    }

    queries.clear();
    PayloadPages_.clear();
    auto all = WaitFor(table->LoadAll({}))
        .ValueOrThrow();
    EXPECT_EQ(std::ssize(all), std::ssize(expected) + 1);
    ExpectDataSizePages(storedSizes);
    ASSERT_GE(std::ssize(queries), 2);
    for (int index = 1; index < std::ssize(queries); ++index) {
        EXPECT_THAT(queries[index], ::testing::Not(::testing::HasSubstr("farm_hash")));
    }
}

TEST_F(TCompactOutputMessagesTest, KeyedLoadAllPages)
{
    CreateTables();
    std::vector<std::string> queries;
    Context_->Client = CreateRecordingClient(&queries);
    auto table = NTables::CreateCompactOutputMessages(Context_, RequestSpec_);
    auto unsizedTable = NTables::CreateCompactOutputMessages(Context_, RequestSpec_);
    using TChunk = NTables::ICompactOutputMessages::TChunk;

    const auto computationId = TComputationId("computation");

    // Several keys and streams make the continuation cross both key and stream boundaries.
    std::vector<TChunk> expected;
    for (int key = 1; key <= 3; ++key) {
        for (const auto& streamId : {TStreamId("a"), TStreamId("b")}) {
            for (int chunkId = 0; chunkId < 2; ++chunkId) {
                expected.push_back(TChunk{
                    .Key = {
                        .ComputationId = computationId,
                        .Key = MakeKey(static_cast<ui64>(key), "key"),
                        .StreamId = streamId,
                        .ChunkId = chunkId,
                    },
                    .Data = MakeData(std::ssize(expected)),
                });
            }
        }
    }

    std::vector<TChunk> outside{
        TChunk{
            .Key = {.ComputationId = computationId, .Key = MakeKey(static_cast<ui64>(4), "key"), .StreamId = TStreamId("a"), .ChunkId = 0},
            .Data = MakeData(-1),
        },
        TChunk{
            .Key = {.ComputationId = TComputationId("other"), .Key = MakeKey(static_cast<ui64>(2), "key"), .StreamId = TStreamId("a"), .ChunkId = 0},
            .Data = MakeData(-2),
        },
    };
    WaitFor(table->LoadAll({.ComputationId = computationId}))
        .ThrowOnError();
    NTables::NTesting::CommitTabletTransaction(Client_, [&] (const auto& tx) {
        unsizedTable->Write(tx, std::vector<TChunk>(expected.begin(), expected.begin() + 3), NCompression::ECodec::Zstd_6);
        table->Write(tx, std::vector<TChunk>(expected.begin() + 3, expected.end()), NCompression::ECodec::Zstd_6);
        table->Write(tx, outside, NCompression::ECodec::Zstd_6);
    });
    EXPECT_EQ(CountRowsWithoutDataSize(CompactOutputMessagesTableName), 3);
    auto storedSizes = GetStoredDataSizes(CompactOutputMessagesTableName);

    NTables::ICompactOutputMessages::TFilter filter{
        .ComputationId = computationId,
        .LowerKey = MakeKey(static_cast<ui64>(1), "key"),
        .UpperKey = MakeKey(static_cast<ui64>(4), "key"),
    };
    queries.clear();
    PayloadPages_.clear();
    auto loaded = WaitFor(table->LoadAll(filter))
        .ValueOrThrow();
    ASSERT_EQ(std::ssize(loaded), std::ssize(expected));

    for (int index = 0; index < std::ssize(expected); ++index) {
        EXPECT_EQ(loaded[index].Key.ComputationId, expected[index].Key.ComputationId);
        EXPECT_EQ(loaded[index].Key.Key, expected[index].Key.Key);
        EXPECT_EQ(loaded[index].Key.StreamId, expected[index].Key.StreamId);
        EXPECT_EQ(loaded[index].Key.ChunkId, expected[index].Key.ChunkId);
        EXPECT_EQ(loaded[index].Data.ToStringBuf(), expected[index].Data.ToStringBuf());
    }
    ExpectDataSizePages(storedSizes);
    auto limits = GetLimits(queries);
    ASSERT_GE(std::ssize(limits), 2);
    EXPECT_EQ(limits[0], 2);
    EXPECT_EQ(limits[1], 3);
}

TEST_F(TCompactOutputMessagesTest, PayloadPagesRespectRowLimit)
{
    CreateTables();
    // Every metadata page fits the server output row limit; a payload read merging two pages would not.
    auto config = NYTree::ConvertTo<NApi::NNative::TConnectionCompoundConfigPtr>(
        WaitFor(Client_->GetNode("//sys/@cluster_connection"))
            .ValueOrThrow());
    config->Dynamic->DefaultInputRowLimit = std::numeric_limits<i64>::max();
    config->Dynamic->DefaultOutputRowLimit = 2;
    auto connection = NApi::NNative::CreateConnection(std::move(config));
    auto terminateConnection = Finally([&] {
        connection->Terminate();
    });
    std::vector<std::string> queries;
    Context_->Client = CreateRecordingClient(&queries, connection->CreateClient(TClientOptions::FromUser("root")));
    // Small chunks fit the byte budget together, so only the row limits split their payload reads.
    RequestSpec_->SelectMaxDataWeight = NYTree::TSize::FromString("1M");
    auto partitionTable = NTables::CreateCompactPartitionOutputMessages(Context_, RequestSpec_);
    auto keyedTable = NTables::CreateCompactOutputMessages(Context_, RequestSpec_);

    const auto partitionId = TPartitionId(TGuid::Create());
    const auto computationId = TComputationId("computation");
    std::vector<NTables::ICompactPartitionOutputMessages::TChunk> partitionChunks;
    std::vector<NTables::ICompactOutputMessages::TChunk> keyedChunks;
    for (int chunkId = 0; chunkId < 3; ++chunkId) {
        partitionChunks.push_back({
            .Key = {.PartitionId = partitionId, .StreamId = TStreamId("a"), .ChunkId = chunkId},
            .Data = MakeData(chunkId),
        });
        keyedChunks.push_back({
            .Key = {.ComputationId = computationId, .Key = MakeKey(static_cast<ui64>(1), "key"), .StreamId = TStreamId("a"), .ChunkId = chunkId},
            .Data = MakeData(chunkId),
        });
    }

    // Loading first makes the writes record data_size.
    WaitFor(partitionTable->LoadAll({.PartitionId = partitionId}))
        .ThrowOnError();
    WaitFor(keyedTable->LoadAll({.ComputationId = computationId}))
        .ThrowOnError();
    NTables::NTesting::CommitTabletTransaction(Client_, [&] (const auto& tx) {
        partitionTable->Write(tx, partitionChunks, NCompression::ECodec::None);
        keyedTable->Write(tx, keyedChunks, NCompression::ECodec::None);
    });

    auto getPageSizes = [&] {
        std::vector<int> pageSizes;
        for (const auto& page : PayloadPages_) {
            pageSizes.push_back(std::ssize(page));
        }
        return pageSizes;
    };

    PayloadPages_.clear();
    auto partitionLoaded = WaitFor(partitionTable->LoadAll({.PartitionId = partitionId}))
        .ValueOrThrow();
    EXPECT_EQ(std::ssize(partitionLoaded), 3);
    EXPECT_EQ(getPageSizes(), (std::vector<int>{2, 1}));

    PayloadPages_.clear();
    auto keyedLoaded = WaitFor(keyedTable->LoadAll({.ComputationId = computationId}))
        .ValueOrThrow();
    EXPECT_EQ(std::ssize(keyedLoaded), 3);
    EXPECT_EQ(getPageSizes(), (std::vector<int>{2, 1}));
}

TEST_F(TCompactOutputMessagesTest, LoadAllWithoutDataSizeColumn)
{
    CreateTables(/*withDataSize*/ false);
    std::vector<std::string> queries;
    Context_->Client = CreateRecordingClient(&queries);
    auto partitionTable = NTables::CreateCompactPartitionOutputMessages(Context_, RequestSpec_);
    auto keyedTable = NTables::CreateCompactOutputMessages(Context_, RequestSpec_);

    const auto partitionId = TPartitionId(TGuid::Create());
    const auto computationId = TComputationId("computation");
    std::vector<NTables::ICompactPartitionOutputMessages::TChunk> partitionChunks;
    std::vector<NTables::ICompactOutputMessages::TChunk> keyedChunks;
    for (int chunkId = 0; chunkId < 7; ++chunkId) {
        partitionChunks.push_back({
            .Key = {.PartitionId = partitionId, .StreamId = TStreamId("a"), .ChunkId = chunkId},
            .Data = MakeData(chunkId),
        });
        keyedChunks.push_back({
            .Key = {.ComputationId = computationId, .Key = MakeKey(static_cast<ui64>(chunkId), "key"), .StreamId = TStreamId("a"), .ChunkId = 0},
            .Data = MakeData(chunkId),
        });
    }

    // A loaded table must not write data_size into a table that lacks the column.
    WaitFor(partitionTable->LoadAll({.PartitionId = partitionId}))
        .ThrowOnError();
    WaitFor(keyedTable->LoadAll({.ComputationId = computationId}))
        .ThrowOnError();
    NTables::NTesting::CommitTabletTransaction(Client_, [&] (const auto& tx) {
        partitionTable->Write(tx, partitionChunks, NCompression::ECodec::Zstd_6);
        keyedTable->Write(tx, keyedChunks, NCompression::ECodec::Zstd_6);
    });

    auto expectRowCountPages = [&] {
        EXPECT_EQ(GetLimits(queries), (std::vector<i64>{2, 3, 3}));
        ASSERT_EQ(std::ssize(PayloadPages_), 3);
        EXPECT_EQ(std::ssize(PayloadPages_[0]), 2);
        EXPECT_EQ(std::ssize(PayloadPages_[1]), 3);
        EXPECT_EQ(std::ssize(PayloadPages_[2]), 2);
    };

    queries.clear();
    PayloadPages_.clear();
    auto partitionLoaded = WaitFor(partitionTable->LoadAll({.PartitionId = partitionId}))
        .ValueOrThrow();
    ASSERT_EQ(std::ssize(partitionLoaded), std::ssize(partitionChunks));
    for (int index = 0; index < std::ssize(partitionChunks); ++index) {
        EXPECT_EQ(partitionLoaded[index].Key.ChunkId, partitionChunks[index].Key.ChunkId);
        EXPECT_EQ(partitionLoaded[index].Data.ToStringBuf(), partitionChunks[index].Data.ToStringBuf());
    }
    expectRowCountPages();

    queries.clear();
    PayloadPages_.clear();
    auto keyedLoaded = WaitFor(keyedTable->LoadAll({.ComputationId = computationId}))
        .ValueOrThrow();
    ASSERT_EQ(std::ssize(keyedLoaded), std::ssize(keyedChunks));
    for (int index = 0; index < std::ssize(keyedChunks); ++index) {
        EXPECT_EQ(keyedLoaded[index].Key.Key, keyedChunks[index].Key.Key);
        EXPECT_EQ(keyedLoaded[index].Data.ToStringBuf(), keyedChunks[index].Data.ToStringBuf());
    }
    expectRowCountPages();
}

////////////////////////////////////////////////////////////////////////////////

} // namespace
} // namespace NYT::NFlow
