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

#include <yt/yt/client/unittests/mock/client.h>

#include <yt/yt/core/test_framework/framework.h>

#include <yt/yt/core/concurrency/throughput_throttler.h>

#include <yt/yt/core/ypath/helpers.h>

#include <yt/yt/core/ytree/convert.h>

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

    void SetUp() override
    {
        Client_ = NClient::NCache::CreateClient();

        WaitFor(Client_->CreateNode(GetPipelinePath(), EObjectType::MapNode))
            .ThrowOnError();
        const auto& definitions = GetPipelineTableDefinitions();
        for (const auto& name : {CompactPartitionOutputMessagesTableName, CompactOutputMessagesTableName}) {
            NTables::NTesting::CreatePipelineTable(Client_, GetPipelinePath(), name, GetOrCrash(definitions.Tables, std::string(name)));
        }

        for (const auto& name : {CompactPartitionOutputMessagesTableName, CompactOutputMessagesTableName}) {
            NTables::NTesting::WaitUntilTableMounted(Client_, YPathJoin(GetPipelinePath(), name));
        }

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

    //! Forwards SelectRows to the cluster and records the issued queries.
    IClientPtr CreateRecordingClient(std::vector<std::string>* queries)
    {
        auto client = New<::testing::NiceMock<TMockClient>>();
        client->SetTimestampProvider(Client_->GetTimestampProvider());
        ON_CALL(*client, SelectRows(::testing::_, ::testing::_))
            .WillByDefault([this, queries] (const std::string& query, const TSelectRowsOptions& options) {
                queries->push_back(query);
                return Client_->SelectRows(query, options);
            });
        return client;
    }

    static std::vector<i64> GetLimits(const std::vector<std::string>& queries)
    {
        std::vector<i64> limits;
        for (const auto& query : queries) {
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
        return TSharedRef::FromString(Format("data-%v", index));
    }
};

////////////////////////////////////////////////////////////////////////////////

TEST_F(TCompactOutputMessagesTest, PartitionLoadAllPages)
{
    std::vector<std::string> queries;
    Context_->Client = CreateRecordingClient(&queries);
    auto table = NTables::CreateCompactPartitionOutputMessages(Context_, RequestSpec_);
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
    NTables::NTesting::CommitTabletTransaction(Client_, [&] (const auto& tx) {
        table->Write(tx, expected, NCompression::ECodec::Zstd_6);
        table->Write(tx, other, NCompression::ECodec::None);
    });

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
    auto limits = GetLimits(queries);
    ASSERT_GE(std::ssize(limits), 2);
    EXPECT_EQ(limits[0], 2);
    EXPECT_EQ(limits[1], 3);
    // The continuation must stay a literal key range: a function call there makes each page rescan the earlier ones.
    for (int index = 1; index < std::ssize(queries); ++index) {
        EXPECT_THAT(queries[index], ::testing::HasSubstr("(stream_id, chunk_id) > ("));
    }

    queries.clear();
    auto all = WaitFor(table->LoadAll({}))
        .ValueOrThrow();
    EXPECT_EQ(std::ssize(all), std::ssize(expected) + 1);
    ASSERT_GE(std::ssize(queries), 2);
    for (int index = 1; index < std::ssize(queries); ++index) {
        EXPECT_THAT(queries[index], ::testing::Not(::testing::HasSubstr("farm_hash")));
    }
}

TEST_F(TCompactOutputMessagesTest, KeyedLoadAllPages)
{
    std::vector<std::string> queries;
    Context_->Client = CreateRecordingClient(&queries);
    auto table = NTables::CreateCompactOutputMessages(Context_, RequestSpec_);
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
    NTables::NTesting::CommitTabletTransaction(Client_, [&] (const auto& tx) {
        table->Write(tx, expected, NCompression::ECodec::Zstd_6);
        table->Write(tx, outside, NCompression::ECodec::Zstd_6);
    });

    NTables::ICompactOutputMessages::TFilter filter{
        .ComputationId = computationId,
        .LowerKey = MakeKey(static_cast<ui64>(1), "key"),
        .UpperKey = MakeKey(static_cast<ui64>(4), "key"),
    };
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
    auto limits = GetLimits(queries);
    ASSERT_GE(std::ssize(limits), 2);
    EXPECT_EQ(limits[0], 2);
    EXPECT_EQ(limits[1], 3);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace
} // namespace NYT::NFlow
